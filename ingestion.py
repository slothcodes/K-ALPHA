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
        # Fetch Spot from Binance
        async with aiohttp.ClientSession() as session:
            async with session.get("https://api.binance.us/api/v3/ticker/price?symbol=BTCUSDT") as resp:
                resp.raise_for_status()
                resp_json = await resp.json()
                spot = float(resp_json["price"])

        # Fetch all Kalshi Markets
        all_markets = []
        cursor = None

        async with aiohttp.ClientSession() as session:
            while True:
                path = "/trade-api/v2/markets?series_ticker=KXBTC&status=open&limit=100"
                if cursor:
                    path += f"&cursor={cursor}"

                headers = generate_kalshi_auth_headers("GET", path, private_key_str, key_id)
                async with session.get(f"https://external-api.kalshi.com{path}", headers=headers) as resp:
                    resp.raise_for_status()
                    resp_json = await resp.json()
                    all_markets.extend(resp_json.get("markets", []))

                    cursor = resp_json.get("cursor")
                    if not cursor:
                        break

        if not all_markets:
            raise ValueError("No active markets found")

        # Filter for strictly 15-minute/intraday contracts (date part > 7 characters)
        intraday_markets = []
        for m in all_markets:
            ticker = m.get("ticker", "")
            parts = ticker.split("-")
            # Example: KXBTC-26JUN1910-T...
            if len(parts) >= 2 and len(parts[1]) > 7:
                if m.get("close_time"):
                    intraday_markets.append(m)

        if not intraday_markets:
            intraday_markets = all_markets

        # Sort by close_time to find the FRONT-MOST expiry window
        intraday_markets.sort(key=lambda x: x.get("close_time", ""))
        earliest_close_time = intraday_markets[0].get("close_time")

        # Isolate only the contracts expiring in that exact active window
        front_markets = [m for m in intraday_markets if m.get("close_time") == earliest_close_time]

        # Find ATM match specifically among these highly active front-markets
        closest_market = None
        min_diff = float("inf")
        for m in front_markets:
            ticker = m.get("ticker", "")
            strike_val = m.get("floor_strike", m.get("strike"))

            if strike_val is None:
                parts = ticker.split("-T")
                if len(parts) == 2:
                    try:
                        strike_val = float(parts[1])
                    except ValueError:
                        continue
                else:
                    continue

            strike = float(strike_val)
            diff = abs(strike - spot)
            if diff < min_diff:
                min_diff = diff
                closest_market = (ticker, strike)

        if closest_market:
            return closest_market[0], closest_market[1]
        else:
            return "KXBTC-DEFAULT", 100000.0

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
    msg_type = payload.get("type")

    if msg_type in ["orderbook_delta", "orderbook_snapshot"]:
        msg = payload.get("msg", {})
        yes_dollars = msg.get("yes_dollars_fp", msg.get("yes_dollars", []))
        no_dollars = msg.get("no_dollars_fp", msg.get("no_dollars", []))

        if msg_type == "orderbook_snapshot":
            global_state["kalshi_no_book"].clear()
            for p in no_dollars:
                try:
                    price_float = float(p[0])
                    qty_float = float(p[1])
                    global_state["kalshi_no_book"][price_float] = qty_float
                except (ValueError, TypeError, IndexError):
                    continue

        elif msg_type == "orderbook_delta":
            for p in no_dollars:
                try:
                    price_float = float(p[0])
                    qty_float = float(p[1])
                    if qty_float == 0:
                        global_state["kalshi_no_book"].pop(price_float, None)
                    else:
                        global_state["kalshi_no_book"][price_float] = qty_float
                except (ValueError, TypeError, IndexError):
                    continue

        # Calculate YES Ask from resting NO Bids
        no_book = global_state.get("kalshi_no_book", {})
        if no_book:
            max_no_bid = max(no_book.keys())
            yes_ask = 1.00 - max_no_bid
        else:
            yes_ask = 1.00

        global_state["kalshi_orderbook"] = {
            "timestamp": time.time(),
            "yes_ask": yes_ask,
            "yes_dollars": yes_dollars,
            "no_dollars": no_dollars
        }
    elif msg_type == "cfbenchmarks_value":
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

