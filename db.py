import asyncio
import aiosqlite
import time

async def init_db() -> None:
    async with aiosqlite.connect("trade_log.db") as db:
        await db.execute("PRAGMA journal_mode=WAL;")
        await db.execute("""
            CREATE TABLE IF NOT EXISTS trade_log (
                environment TEXT,
                contract_ticker TEXT,
                entry_timestamp REAL,
                entry_price REAL,
                resting_exit_order_id TEXT,
                exit_timestamp REAL,
                exit_price REAL,
                status TEXT
            )
        """)
        await db.commit()

async def log_trade(trade_data: dict, config: dict = None) -> None:
    # Extract data, with defaults if needed
    # The system injects the active EXECUTION_MODE into the environment column to segregate paper-trading results from live PnL.
    environment = config.get("EXECUTION_MODE", "SIMULATION") if config else trade_data.get("environment", "SIMULATION")
    contract_ticker = trade_data.get("contract_ticker")
    entry_timestamp = trade_data.get("entry_timestamp")
    entry_price = trade_data.get("entry_price")
    resting_exit_order_id = trade_data.get("resting_exit_order_id")
    exit_timestamp = trade_data.get("exit_timestamp")
    exit_price = trade_data.get("exit_price")
    status = trade_data.get("status")

    async with aiosqlite.connect("trade_log.db") as db:
        await db.execute("""
            INSERT INTO trade_log (
                environment, contract_ticker, entry_timestamp, entry_price,
                resting_exit_order_id, exit_timestamp, exit_price, status
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            environment, contract_ticker, entry_timestamp, entry_price,
            resting_exit_order_id, exit_timestamp, exit_price, status
        ))
        await db.commit()

async def prune_stale_data(hours_lookback: int, shutdown_event: asyncio.Event) -> None:
    while not shutdown_event.is_set():
        cutoff_timestamp = time.time() - (hours_lookback * 3600)
        async with aiosqlite.connect("trade_log.db") as db:
            await db.execute("DELETE FROM trade_log WHERE entry_timestamp < ?", (cutoff_timestamp,))
            await db.commit()
        # Sleep for a short interval and check shutdown event repeatedly instead of 24h blocking sleep
        for _ in range(86400):
            if shutdown_event.is_set():
                break
            await asyncio.sleep(1)
