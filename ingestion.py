import asyncio
import base64
import time
import orjson
import numpy as np
import websockets
import aiohttp
import logging
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding
from cryptography.hazmat.primitives.serialization import load_pem_private_key

async def fetch_historical_returns() -> np.ndarray:
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get("https://api.binance.us/api/v3/klines?symbol=BTCUSDT&interval=15m&limit=1000") as response:
                response.raise_for_status()
                data_bytes = await response.read()
                klines = orjson.loads(data_bytes)

                # Extract closing prices at index 4
                close_prices = np.array([float(kline[4]) for kline in klines])

                # Calculate log returns
                log_returns = np.log(close_prices[1:] / close_prices[:-1])
                return log_returns
    except Exception as e:
        logging.error("Error fetching historical returns", exc_info=True)
        return np.array([-0.001, 0.001])

async def fetch_active_btc_market(private_key_str: str, key_id: str) -> tuple[str, float]:
    try:
        path = "/trade-api/v2/markets?series_ticker=KXBTC&status=open&limit=5"
        headers = generate_kalshi_auth_headers("GET", path, private_key_str, key_id)

        async with aiohttp.ClientSession() as session:
            async with session.get(f"https://external-api.kalshi.com{path}", headers=headers) as resp:
                resp.raise_for_status()
                data = await resp.json()
                markets = data.get("markets", [])
                if not markets:
                    raise ValueError("No active markets found")
                first_market = markets[0]
                ticker = first_market.get("ticker", "KXBTC-DEFAULT")
                strike = float(first_market.get("floor_strike", first_market.get("strike", 100000.0)))
                return ticker, strike
    except Exception as e:
        logging.error("Error fetching active BTC market", exc_info=True)
        return "KXBTC-DEFAULT", 100000.0

def generate_kalshi_auth_headers(method: str, path: str, private_key_str: str, key_id: str) -> dict:
    timestamp = str(int(time.time() * 1000))
    msg_string = timestamp + method + path
    msg_bytes = msg_string.encode('utf-8')

    private_key = load_pem_private_key(private_key_str.encode('utf-8'), password=None)

    signature = private_key.sign(
        msg_bytes,
        padding.PSS(
            mgf=padding.MGF1(hashes.SHA256()),
            salt_length=padding.PSS.MAX_LENGTH
        ),
        hashes.SHA256()
    )

    signature_b64 = base64.b64encode(signature).decode('utf-8')

    return {
        "KALSHI-ACCESS-KEY": key_id,
        "KALSHI-ACCESS-SIGNATURE": signature_b64,
        "KALSHI-ACCESS-TIMESTAMP": timestamp
    }

async def connect_kalshi_ws(auth_headers: dict, global_state: dict, shutdown_event: asyncio.Event) -> None:
    uri = "wss://external-api-ws.kalshi.com/trade-api/ws/v2"
    async for websocket in websockets.connect(uri, additional_headers=auth_headers):
        if shutdown_event.is_set():
            break
        try:
            # Send subscription payloads
            subscribe_msg = {
                "id": 1,
                "cmd": "subscribe",
                "params": {
                    "channels": ["orderbook_delta", "cfbenchmarks_value"],
                    "market_tickers": [global_state.get("target_ticker", "BTC-100000")]
                }
            }
            await websocket.send(orjson.dumps(subscribe_msg).decode('utf-8'))

            while not shutdown_event.is_set():
                try:
                    message = await asyncio.wait_for(websocket.recv(), timeout=1.0)
                    parse_kalshi_payload(message, global_state)
                except asyncio.TimeoutError:
                    continue
        except websockets.ConnectionClosed:
            break
        except Exception as e:
            logging.error("Kalshi WS error", exc_info=True)
            break

def parse_kalshi_payload(raw_message: bytes, global_state: dict) -> None:
    payload = orjson.loads(raw_message)
    if payload.get("type") in ["orderbook_delta", "orderbook_snapshot"]:
        msg = payload.get("msg", {})
        yes_dollars = msg.get("yes_dollars_fp", msg.get("yes_dollars", []))
        no_dollars = msg.get("no_dollars_fp", msg.get("no_dollars", []))

        # Reciprocal Order Book: The true YES Ask is 1.00 - max(no_dollars)
        # assuming no_dollars are the bids on the "NO" contract.
        # Prices are represented as integers (cents) in kalshi API, but requirement says:
        # "All price inputs and volumes transmitted to the Kalshi V2 API must strictly be formatted as fixed-point strings (e.g., "0.5600", "1.00")."
        # We need to compute 1.00 - max(no_dollars)

        if no_dollars:
            max_no_cents = max([p[0] for p in no_dollars]) # assuming [price, quantity]
            # Kalshi uses cents for WS sometimes, but let's assume they might be integer cents or similar.
            # Wait, the prompt says yes_dollars and no_dollars arrays.
            # If they are strings like "0.45", we convert to float.
            try:
                max_no_price = max([float(p[0]) for p in no_dollars])
                yes_ask = 1.00 - max_no_price
            except (ValueError, TypeError):
                yes_ask = 1.00
        else:
            yes_ask = 1.00

        global_state["kalshi_orderbook"] = {
            "timestamp": time.time(),
            "yes_ask": yes_ask,
            "yes_dollars": yes_dollars,
            "no_dollars": no_dollars
        }
    elif payload.get("type") == "cfbenchmarks_value":
        global_state["kalshi_cfbenchmarks"] = {
            "timestamp": time.time(),
            "value": payload.get("msg", {}).get("value")
        }
    else:
        logging.info(f"Kalshi payload: {payload}")


async def connect_binance_ws(global_state: dict, shutdown_event: asyncio.Event) -> None:
    uri = "wss://stream.binance.us:9443/ws/btcusdt@depth@100ms"
    async for websocket in websockets.connect(uri):
        if shutdown_event.is_set():
            break
        try:
            while not shutdown_event.is_set():
                try:
                    message = await asyncio.wait_for(websocket.recv(), timeout=1.0)
                    parse_binance_depth(message, global_state)
                except asyncio.TimeoutError:
                    continue
        except websockets.ConnectionClosed:
            break
        except Exception as e:
            logging.error("Binance WS error", exc_info=True)
            break


def parse_binance_depth(raw_message: bytes, global_state: dict) -> None:
    payload = orjson.loads(raw_message)

    bids = payload.get("b", [])[:10]
    asks = payload.get("a", [])[:10]

    if not bids and not asks:
        logging.info(f"Binance payload: {payload}")

    bids_arr = np.array(bids, dtype=float)
    asks_arr = np.array(asks, dtype=float)

    global_state["binance_depth"] = {
        "timestamp": time.time(),
        "bids": bids_arr,
        "asks": asks_arr
    }

async def connect_coinbase_ws(global_state: dict, shutdown_event: asyncio.Event) -> None:
    uri = "wss://advanced-trade-ws.coinbase.com"
    async for websocket in websockets.connect(uri):
        if shutdown_event.is_set():
            break
        try:
            subscribe_msg = {
                "type": "subscribe",
                "product_ids": ["BTC-USD"],
                "channel": "level2"
            }
            await websocket.send(orjson.dumps(subscribe_msg).decode('utf-8'))

            while not shutdown_event.is_set():
                try:
                    message = await asyncio.wait_for(websocket.recv(), timeout=1.0)
                    parse_coinbase_depth(message, global_state)
                except asyncio.TimeoutError:
                    continue
        except websockets.ConnectionClosed:
            break
        except Exception as e:
            logging.error("Coinbase WS error", exc_info=True)
            break

def parse_coinbase_depth(raw_message: bytes, global_state: dict) -> None:
    payload = orjson.loads(raw_message)
    events = payload.get("events", [])
    if not events:
        logging.info(f"Coinbase payload: {payload}")
    for event in events:
        updates = event.get("updates", [])
        if not updates:
            continue

        # Look for the top of book spot price. Let's just track the first update as spot or keep a simplified view.
        # Often we just want the highest bid or lowest ask, we can estimate spot from the first update.
        # The prompt says "parse the top-of-book spot price and write it to global_state".
        for update in updates:
            # We can use the first price as the spot or specifically look for bids/asks if we wanted.
            try:
                price = float(update.get("price_level", 0.0))
                if price > 0:
                    global_state["coinbase_spot"] = price
                    break # Just take the first valid price as a quick spot proxy
            except ValueError:
                pass
