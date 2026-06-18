import asyncio
import signal
import sys
import os
import yaml
import concurrent.futures
from dotenv import load_dotenv
import uvloop

from db import init_db, prune_stale_data
from ingestion import connect_kalshi_ws, connect_binance_ws, generate_kalshi_auth_headers

# Global state dictionary for thread-safe memory sharing
global_state = {
    "kalshi_orderbook": None,
    "kalshi_cfbenchmarks": None,
    "binance_depth": None
}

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

    process_pool = concurrent.futures.ProcessPoolExecutor(max_workers=4)

    return config_data

async def engine_loop(global_state: dict, config: dict, pool: concurrent.futures.ProcessPoolExecutor):
    """Placeholder for engine loop which offloads math to the process pool."""
    while not shutdown_event.is_set():
        await asyncio.sleep(0.01)

async def execution_router(global_state: dict, config: dict):
    """Placeholder for the simulated/live execution router."""
    while not shutdown_event.is_set():
        await asyncio.sleep(0.01)

import aiosqlite

async def graceful_shutdown():
    print("Initiating graceful shutdown...")

    # Send a batched cancellation REST command to Kalshi to clear the book
    import aiohttp
    import os
    kalshi_key_id = os.environ.get("KALSHI_KEY_ID")
    kalshi_private_key = os.environ.get("KALSHI_PRIVATE_KEY")
    if kalshi_key_id and kalshi_private_key:
        try:
            auth_headers = generate_kalshi_auth_headers("DELETE", "/trade-api/v2/portfolio/orders", kalshi_private_key, kalshi_key_id)
            async with aiohttp.ClientSession() as session:
                async with session.delete("https://trading-api.kalshi.com/trade-api/v2/portfolio/orders", headers=auth_headers) as resp:
                    print(f"Batched cancellation REST command sent to Kalshi. Status: {resp.status}")
        except Exception as e:
            print(f"Failed to send cancellation request: {e}")
    else:
        print("No Kalshi keys found. Skipping batched cancellation.")

    if process_pool:
        print("Shutting down process pool...")
        # Cleanly join multiprocess workers without blocking the async event loop
        await asyncio.to_thread(process_pool.shutdown, wait=True)

    # Safely flush SQLite WAL queue
    try:
        async with aiosqlite.connect("trade_log.db") as db:
            await db.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            print("Flushed SQLite WAL queue.")
    except Exception as e:
        print(f"Error flushing WAL: {e}")

    print("Shutdown complete.")

def shutdown_handler(sig=None):
    print(f"Received signal {sig}. Flagging shutdown...")
    if shutdown_event:
        shutdown_event.set()

async def main():
    global loop, config, shutdown_event
    loop = asyncio.get_running_loop()
    shutdown_event = asyncio.Event()

    # Bind signals
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, lambda s=sig: shutdown_handler(s))

    config = init_system()

    await init_db()

    kalshi_key_id = os.environ.get("KALSHI_KEY_ID")
    kalshi_private_key = os.environ.get("KALSHI_PRIVATE_KEY")

    # Avoid crashing if keys are missing in test
    if kalshi_key_id and kalshi_private_key:
        auth_headers = generate_kalshi_auth_headers("GET", "/trade-api/ws/v2", kalshi_private_key, kalshi_key_id)
    else:
        auth_headers = {}

    print(f"Starting Kalshi trading bot in {config.get('EXECUTION_MODE')} mode...")

    # Start the core tasks
    try:
        await asyncio.gather(
            connect_kalshi_ws(auth_headers, global_state, shutdown_event),
            connect_binance_ws(global_state, shutdown_event),
            engine_loop(global_state, config, process_pool),
            execution_router(global_state, config),
            prune_stale_data(24, shutdown_event)
        )
    except asyncio.CancelledError:
        pass

    await graceful_shutdown()

if __name__ == "__main__":
    asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
