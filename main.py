import asyncio
import signal
import sys
import os
import yaml
import concurrent.futures
from dotenv import load_dotenv
import logging

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[logging.FileHandler("bot_errors.log")]
)

from rich.live import Live
from rich.layout import Layout
from rich.panel import Panel
from rich.table import Table

from db import init_db, prune_stale_data
from ingestion import connect_kalshi_ws, connect_binance_ws, generate_kalshi_auth_headers, fetch_historical_returns, fetch_active_btc_market

# Global state dictionary for thread-safe memory sharing
global_state = {
    "kalshi_orderbook": None,
    "kalshi_cfbenchmarks": None,
    "binance_depth": None,
    "coinbase_spot": 0.0,
    "current_obi": 0.0,
    "NETWORK_OFFLINE": False,
    "target_ticker": "",
    "target_strike": 0.0,
    "kalshi_no_book": {}
}

async def internet_dropout_defender(global_state: dict, shutdown_event: asyncio.Event):
    import aiohttp
    while not shutdown_event.is_set():
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get("https://www.google.com", timeout=2.0) as resp:
                    if resp.status == 200:
                        global_state["NETWORK_OFFLINE"] = False
                    else:
                        global_state["NETWORK_OFFLINE"] = True
        except Exception as e:
            logging.error(f"Network dropout detected: {e}")
            global_state["NETWORK_OFFLINE"] = True
        await asyncio.sleep(5)

process_pool = None
config = {}
loop = None
shutdown_event = None

def init_system() -> dict:
    global process_pool
    load_dotenv()

    with open("config.yaml", "r") as f:
        config_data = yaml.safe_load(f)

    execution_mode = config_data.get("EXECUTION_MODE", "SIMULATION")
    config_data["EXECUTION_MODE"] = execution_mode

    process_pool = concurrent.futures.ProcessPoolExecutor(max_workers=2)

    return config_data

import engine
import executor

signal_queue = asyncio.Queue()

async def engine_loop(global_state: dict, config: dict, pool: concurrent.futures.ProcessPoolExecutor):
    """Engine loop which offloads math to the process pool."""
    loop = asyncio.get_running_loop()
    historical_log_returns = await fetch_historical_returns()

    while not shutdown_event.is_set():
        binance_data = global_state.get("binance_depth")
        kalshi_data = global_state.get("kalshi_orderbook")

        if binance_data and kalshi_data:
            bids = binance_data["bids"]
            asks = binance_data["asks"]

            # Derive Spot from Binance Top-of-Book
            if len(bids) > 0 and len(asks) > 0:
                spot = (bids[0][0] + asks[0][0]) / 2.0
                global_state["coinbase_spot"] = spot
            else:
                spot = 0.0

            if spot > 0.0:
                # Offload heavy math
                obi = await loop.run_in_executor(pool, engine.calculate_weighted_obi, bids, asks)
                global_state["current_obi"] = obi

                import numpy as np
                strike = global_state.get("target_strike", 100000.0)
                ticker = global_state.get("target_ticker", "DEFAULT")

                empirical_prob = await loop.run_in_executor(pool, engine.build_ecdf_distribution, historical_log_returns, spot, strike)

                # Use engine method for edge
                kalshi_ask = kalshi_data.get("yes_ask", 1.0)
                has_edge = engine.evaluate_entry_edge(empirical_prob, kalshi_ask, config, ticker)

                if has_edge and obi > config.get("BASE_OBI_THRESHOLD", 0.5):
                    await signal_queue.put({"type": "taker_ioc", "ticker": ticker, "prob": empirical_prob, "count": 1})

        await asyncio.sleep(0.05)

async def execution_router(global_state: dict, config: dict):
    """Simulated/live execution router."""
    execution_mode = config.get("EXECUTION_MODE", "SIMULATION")
    while not shutdown_event.is_set():
        try:
            signal = await asyncio.wait_for(signal_queue.get(), timeout=0.05)
            if signal["type"] == "taker_ioc":
                await executor.execute_taker_ioc(
                    ticker=signal["ticker"],
                    prob=signal["prob"],
                    count=signal["count"],
                    mode=execution_mode,
                    global_state=global_state
                )
        except asyncio.TimeoutError:
            pass
        except Exception as e:
            logging.error(f"Error in execution router: {e}", exc_info=True)

import aiosqlite

async def terminal_ui_loop(global_state: dict, config: dict):
    layout = Layout()
    layout.split_column(
        Layout(name="header", size=3),
        Layout(name="market_data", size=7),
        Layout(name="ledger")
    )

    with Live(layout, refresh_per_second=4) as live:
        last_db_query_time = 0
        gross_pnl = 0.0
        num_trades = 0

        while not shutdown_event.is_set():
            # 1. Header
            exec_mode = config.get("EXECUTION_MODE", "SIMULATION")
            network_offline = global_state.get("NETWORK_OFFLINE", False)
            network_status = "[red]OFFLINE[/red]" if network_offline else "[green]ONLINE[/green]"
            header_text = f"Mode: {exec_mode} | Network: {network_status}"
            layout["header"].update(Panel(header_text, title="Kalshi Trading Bot"))

            # 2. Market Data
            current_obi = global_state.get("current_obi", 0.0)
            coinbase_spot = global_state.get("coinbase_spot", 0.0)

            kalshi_ask = 0.0
            if global_state.get("kalshi_orderbook"):
                kalshi_ask = global_state["kalshi_orderbook"].get("yes_ask", 0.0)

            obi_color = "green" if current_obi >= 0 else "red"
            obi_text = f"[{obi_color}]{current_obi:.4f}[/{obi_color}]"

            ticker = global_state.get("target_ticker", "LOADING...")

            market_text = (
                f"Target Market: {ticker}\n"
                f"Current OBI: {obi_text}\n"
                f"Binance Spot: {coinbase_spot:.2f}\n"
                f"Kalshi YES Ask: {kalshi_ask:.4f}\n"
            )
            layout["market_data"].update(Panel(market_text, title="Live Market Data"))

            # 3. Performance Ledger
            current_time = asyncio.get_event_loop().time()
            if current_time - last_db_query_time >= 2.0:
                last_db_query_time = current_time
                try:
                    import aiosqlite
                    async with aiosqlite.connect("file:trade_log.db?mode=ro", uri=True) as db:
                        async with db.execute("SELECT sum(exit_price - entry_price), count(*) FROM trade_log WHERE environment = ?", (exec_mode,)) as cursor:
                            row = await cursor.fetchone()
                            if row and row[0] is not None:
                                gross_pnl = row[0]
                                num_trades = row[1]
                except Exception as e:
                    logging.error("Error querying trade_log.db for performance ledger", exc_info=True)

            table = Table(title="Performance Ledger")
            table.add_column("Metric", justify="right", style="cyan", no_wrap=True)
            table.add_column("Value", style="magenta")
            table.add_row("Gross PnL", f"${gross_pnl:.2f}")
            table.add_row("Executed Trades", str(num_trades))

            layout["ledger"].update(Panel(table, title="Ledger"))

            await asyncio.sleep(0.25)


async def graceful_shutdown():
# print("Initiating graceful shutdown...")

    # Send a batched cancellation REST command to Kalshi to clear the book
    import aiohttp
    import os
    kalshi_key_id = os.environ.get("KALSHI_KEY_ID")
    kalshi_private_key = os.environ.get("KALSHI_PRIVATE_KEY")
    if kalshi_key_id and kalshi_private_key:
        try:
            auth_headers = generate_kalshi_auth_headers("DELETE", "/trade-api/v2/portfolio/orders", kalshi_private_key, kalshi_key_id)
            async with aiohttp.ClientSession() as session:
                async with session.delete("https://external-api.kalshi.com/trade-api/v2/portfolio/orders", headers=auth_headers) as resp:
                    logging.info(f"Batched cancellation REST command sent to Kalshi. Status: {resp.status}")
        except Exception as e:
            logging.error(f"Failed to send cancellation request: {e}", exc_info=True)
    else:
        logging.info("No Kalshi keys found. Skipping batched cancellation.")

    if process_pool:
# print("Shutting down process pool...")
        # Cleanly join multiprocess workers without blocking the async event loop
        await asyncio.to_thread(process_pool.shutdown, wait=True)

    # Safely flush SQLite WAL queue
    try:
        async with aiosqlite.connect("trade_log.db") as db:
            await db.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            logging.info("Flushed SQLite WAL queue.")
    except Exception as e:
        logging.error(f"Error flushing WAL: {e}", exc_info=True)

    logging.info("Shutdown complete.")

def shutdown_handler(sig=None):
# print(f"Received signal {sig}. Flagging shutdown...")
    if shutdown_event:
        shutdown_event.set()

async def main():
    global loop, config, shutdown_event
    loop = asyncio.get_running_loop()
    shutdown_event = asyncio.Event()

    # Bind signals strictly for UNIX environments to prevent Windows crashes
    if sys.platform != 'win32':
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, lambda s=sig: shutdown_handler(s))

    config = init_system()

    await init_db()

    kalshi_key_id = os.environ.get("KALSHI_KEY_ID")
    kalshi_private_key = os.environ.get("KALSHI_PRIVATE_KEY")

    if kalshi_key_id and kalshi_private_key:
        ticker, strike = await fetch_active_btc_market(kalshi_private_key, kalshi_key_id)
        global_state["target_ticker"] = ticker
        global_state["target_strike"] = strike

    # Avoid crashing if keys are missing in test
    if kalshi_key_id and kalshi_private_key:
        auth_headers = generate_kalshi_auth_headers("GET", "/trade-api/ws/v2", kalshi_private_key, kalshi_key_id)
    else:
        auth_headers = {}

# print(f"Starting Kalshi trading bot in {config.get('EXECUTION_MODE')} mode...")

    # Start the core tasks
    try:
        await asyncio.gather(
            connect_kalshi_ws(auth_headers, global_state, shutdown_event),
            connect_binance_ws(global_state, shutdown_event),
            engine_loop(global_state, config, process_pool),
            execution_router(global_state, config),
            internet_dropout_defender(global_state, shutdown_event),
            prune_stale_data(24, shutdown_event),
            terminal_ui_loop(global_state, config)
        )
    except asyncio.CancelledError:
        pass

    await graceful_shutdown()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
