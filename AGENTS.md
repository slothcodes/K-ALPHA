# AGENTS.md: Kalshi 15-Minute Bitcoin Trading Architecture

## 1. Core System Directives & Invariants
You are building an institutional-grade, latency-optimized high-frequency trading bot for Kalshi's V2 API. The following constraints are absolute; under no circumstances should they be violated or substituted during code generation.

* **No SDKs:** Do not use any official Kalshi Python SDKs or wrappers. All network operations must execute via raw REST (`aiohttp`) and WebSockets (`websockets`).
* **Cryptographic Authentication:** Payload authentication must be handled manually. Use the `cryptography` library to generate RSA-PSS SHA-256 signatures for the `KALSHI-ACCESS-*` HTTP headers.
* **Concurrency Architecture:** Python 3.9+ is mandatory. The native `asyncio` event loop must be entirely overridden by `uvloop` at the start of the application for low-latency Cython execution.
* **JSON Serialization:** The native Python `json` library is prohibited. All serialization and deserialization—especially for the high-frequency Binance WebSocket—must strictly use `orjson`.
* **Data Types:** All price inputs and volumes transmitted to the Kalshi V2 API must strictly be formatted as fixed-point strings (e.g., `"0.5600"`, `"1.00"`).
* **Multiprocessing:** All intensive mathematical operations must be offloaded to a `ProcessPoolExecutor` to prevent blocking the `uvloop` I/O thread.

## 2. Project File Structure & Responsibilities
The codebase must be strictly modularized as follows:

* `main.py`: The `uvloop` entry point; manages the process pool, loads the `config.yaml`, handles graceful termination via `SIGINT`, and runs `asyncio.gather`.
* `db.py`: Manages local state using `aiosqlite`. It must explicitly enforce `PRAGMA journal_mode=WAL;` to allow concurrent Maker-Taker state modifications without locking.
* `ingestion.py`: Manages all WebSocket connections (`wss://external-api-ws.kalshi.com/trade-api/ws/v2` and `wss://stream.binance.com:9443/ws/btcusdt@depth@100ms`). It writes the parsed `orjson` payloads to thread-safe global memory dictionaries.
* `engine.py`: The vectorized mathematical core using `numpy` and `scipy`. Responsible for the Empirical CDF pricing, the distance-weighted Order Book Imbalance (OBI), and the final-minute Monte Carlo simulations.
* `executor.py`: Evaluates the `EXECUTION_MODE` (`"SIMULATION"` vs `"PRODUCTION"`). Routes live commands to Kalshi's REST endpoints or intercepts them for deterministic local paper trading. It also manages the high-frequency Smart-Pegging amend loop.
* `dashboard.py`: A completely decoupled `streamlit` application. It reads strictly from the SQLite database to plot PnL and the Binance $OBI_{weighted}$ metrics without impacting the bot's event loop.
* `config.yaml`: Stores `MINIMUM_ENTRY_EDGE_DOLLARS`, `MINIMUM_EXIT_EDGE_DOLLARS`, `BASE_OBI_THRESHOLD`, `MAX_INVENTORY_CONTRACTS`, and `EXECUTION_MODE`.

## 3. Mathematical & Quantitative Rules
When implementing the logic in `engine.py`, you must adhere to these specific formulas:

* **Reciprocal Order Book:** Kalshi's `orderbook_delta` only provides bids. The true YES Ask must be mathematically derived using the reciprocal formula: `1.00 - max(no_dollars)`.
* **Distance-Weighted OBI:** When parsing the Binance L2 feed, apply an exponential decay weight ($w_i$) to the top 10 levels based on their distance from the mid-price. The output must represent top-of-book momentum strictly bounded between -1.0 and 1.0.
* **Adaptive Thresholding:** The baseline $OBI$ threshold must be dynamically scaled by a volatility scalar; this scalar is derived from the standard deviation of the rolling 60-minute index prices.
* **Signal Persistence:** A calculated mathematical entry edge must exceed the threshold across three consecutive Kalshi WebSocket updates before validating an execution signal to prevent noise-driven entries.

## 4. Execution Mode Evasion
The bot utilizes a preemptive Alpha Trigger to dodge toxic flow.
* The system must constantly poll the Binance $OBI_{weighted}$ ratio. 
* The exact millisecond the ratio drops below the adaptive threshold, the bot must asynchronously fire `POST /trade-api/v2/portfolio/events/orders/{order_id}/amend` to cancel or reprice all resting Kalshi Maker limit orders *before* the CF Benchmarks index formally updates.
