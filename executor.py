import aiohttp
import uuid
import random
import os
import orjson
import asyncio
import logging
from ingestion import generate_kalshi_auth_headers

async def execute_taker_ioc(ticker: str, prob: float, count: int, mode: str, global_state: dict = None) -> str:
    if global_state and global_state.get("NETWORK_OFFLINE", False):
        return ""

    if mode == "SIMULATION":
        if global_state is None:
            return ""
        # Route to simulate_taker_fill
        # Need price from prob
        success = await simulate_taker_fill(ticker, prob, count, global_state)
        if success:
            return str(uuid.uuid4())
        return ""
    else:
        # Live mode
        # Format prob to fixed point
        prob_str = f"{prob:.4f}"

        kalshi_key_id = os.environ.get("KALSHI_KEY_ID", "")
        kalshi_private_key = os.environ.get("KALSHI_PRIVATE_KEY", "")

        if not kalshi_key_id or not kalshi_private_key:
            return ""

        client_order_id = str(uuid.uuid4())

        payload = {
            "action": "buy",
            "client_order_id": client_order_id,
            "count": str(count),
            "side": "bid",
            "ticker": ticker,
            "time_in_force": "immediate_or_cancel",
            "type": "limit",
            "yes_price": prob_str
        }

        auth_headers = generate_kalshi_auth_headers("POST", "/trade-api/v2/portfolio/events/orders", kalshi_private_key, kalshi_key_id)
        auth_headers["Content-Type"] = "application/json"

        try:
            async with aiohttp.ClientSession() as session:
                async with session.post("https://external-api.kalshi.com/trade-api/v2/portfolio/events/orders", headers=auth_headers, data=orjson.dumps(payload)) as resp:
                    if resp.status in [200, 201]:
                        return client_order_id
        except Exception as e:
            logging.error("Error executing taker IOC", exc_info=True)

        return ""

async def post_maker_iceberg(ticker: str, prob: float, count: int, mode: str = "PRODUCTION", global_state: dict = None) -> list:
    # Slices total count into randomized batches
    batches = []
    remaining = count
    while remaining > 0:
        if remaining > 10:
            batch = random.randint(5, min(15, remaining))
        else:
            batch = remaining
        batches.append(batch)
        remaining -= batch

    order_ids = []

    if mode == "SIMULATION":
        for batch in batches:
            client_order_id = str(uuid.uuid4())
            order_ids.append(client_order_id)
            # You might trigger simulate_maker_fill asynchronously elsewhere
            # based on these order_ids.
        return order_ids

    kalshi_key_id = os.environ.get("KALSHI_KEY_ID", "")
    kalshi_private_key = os.environ.get("KALSHI_PRIVATE_KEY", "")

    if not kalshi_key_id or not kalshi_private_key:
        return []

    prob_str = f"{prob:.4f}"

    auth_headers = generate_kalshi_auth_headers("POST", "/trade-api/v2/portfolio/events/orders", kalshi_private_key, kalshi_key_id)
    auth_headers["Content-Type"] = "application/json"

    async with aiohttp.ClientSession() as session:
        for batch in batches:
            client_order_id = str(uuid.uuid4())
            payload = {
                "action": "sell",
                "client_order_id": client_order_id,
                "count": str(batch),
                "side": "ask",
                "ticker": ticker,
                "time_in_force": "good_till_canceled",
                "type": "limit",
                "yes_price": prob_str,
                "self_trade_prevention_type": "maker"
            }
            try:
                # Assuming same endpoint for iceberg / multiple orders
                # Note: auth headers might need to be regenerated per request to update timestamp,
                # but for simplicity we will generate per request.
                auth = generate_kalshi_auth_headers("POST", "/trade-api/v2/portfolio/events/orders", kalshi_private_key, kalshi_key_id)
                auth["Content-Type"] = "application/json"
                async with session.post("https://external-api.kalshi.com/trade-api/v2/portfolio/events/orders", headers=auth, data=orjson.dumps(payload)) as resp:
                    if resp.status in [200, 201]:
                        # Get order ID from response or use client ID
                        resp_data = await resp.json()
                        order_id = resp_data.get("order", {}).get("order_id", client_order_id)
                        order_ids.append(order_id)
            except Exception as e:
                logging.error("Error posting maker iceberg", exc_info=True)

    return order_ids

import time

class TokenBucketManager:
    def __init__(self, capacity: int, refill_rate: float):
        self.capacity = capacity
        self.tokens = capacity
        self.refill_rate = refill_rate
        self.last_refill = time.time()

    def consume(self, amount: int = 1) -> bool:
        now = time.time()
        elapsed = now - self.last_refill
        self.tokens = min(self.capacity, self.tokens + elapsed * self.refill_rate)
        self.last_refill = now

        if self.tokens >= amount:
            self.tokens -= amount
            return True
        return False

    def get_token_percentage(self) -> float:
        now = time.time()
        elapsed = now - self.last_refill
        current_tokens = min(self.capacity, self.tokens + elapsed * self.refill_rate)
        return current_tokens / self.capacity

# Example global manager
kalshi_token_bucket = TokenBucketManager(capacity=100, refill_rate=10.0)

async def batched_emergency_cancel():
    kalshi_key_id = os.environ.get("KALSHI_KEY_ID", "")
    kalshi_private_key = os.environ.get("KALSHI_PRIVATE_KEY", "")
    if not kalshi_key_id or not kalshi_private_key:
        return
    auth_headers = generate_kalshi_auth_headers("DELETE", "/trade-api/v2/portfolio/orders", kalshi_private_key, kalshi_key_id)
    try:
        async with aiohttp.ClientSession() as session:
            async with session.delete("https://external-api.kalshi.com/trade-api/v2/portfolio/orders", headers=auth_headers) as resp:
                pass
    except Exception as e:
        logging.error("Error in batched emergency cancel", exc_info=True)

async def amend_smart_peg(order_ids: list, new_prob: float, mode: str = "PRODUCTION") -> None:
    if mode == "SIMULATION":
        return

    if kalshi_token_bucket.get_token_percentage() < 0.30:
        await batched_emergency_cancel()
        return

    kalshi_key_id = os.environ.get("KALSHI_KEY_ID", "")
    kalshi_private_key = os.environ.get("KALSHI_PRIVATE_KEY", "")

    if not kalshi_key_id or not kalshi_private_key:
        return

    new_prob_str = f"{new_prob:.4f}"

    async with aiohttp.ClientSession() as session:
        for order_id in order_ids:
            if not kalshi_token_bucket.consume(1):
                # Rate limit hit during loop
                await batched_emergency_cancel()
                break

            path = f"/trade-api/v2/portfolio/events/orders/{order_id}/amend"
            auth_headers = generate_kalshi_auth_headers("POST", path, kalshi_private_key, kalshi_key_id)
            auth_headers["Content-Type"] = "application/json"

            payload = {
                "yes_price": new_prob_str
            }

            try:
                async with session.post(f"https://external-api.kalshi.com{path}", headers=auth_headers, data=orjson.dumps(payload)) as resp:
                    pass
            except Exception as e:
                logging.error(f"Error amending smart peg for order {order_id}", exc_info=True)

import asyncio

async def simulate_taker_fill(ticker: str, price: float, volume: int, global_state: dict) -> bool:
    kalshi_orderbook = global_state.get("kalshi_orderbook")
    if not kalshi_orderbook:
        return False

    no_dollars = kalshi_orderbook.get("no_dollars", [])

    total_volume = 0
    for p in no_dollars:
        try:
            no_price = float(p[0])
            qty = int(p[1])
            # The YES Ask is derived from 1.00 - no_price
            yes_ask = 1.00 - no_price
            # If the resting ask price is equal or lower than the price we're willing to pay
            if yes_ask <= price:
                total_volume += qty
        except (ValueError, TypeError):
            continue

    if total_volume >= volume:
# logging.info(f"Synthetic Taker Fill: {ticker} | Price: {price} | Volume: {volume}")
        return True

    return False

async def simulate_maker_fill(price: float, global_state: dict) -> bool:
    # Polling cfbenchmarks_value
    while True:
        cfbenchmarks = global_state.get("kalshi_cfbenchmarks")
        if cfbenchmarks:
            live_spot = cfbenchmarks.get("value")
            if live_spot is not None:
                # Strictly returns True only if the live spot index physically crosses the strike threshold.
                # Assuming `price` acts as the threshold or limit price equivalent
                if live_spot >= price:
                    return True
        await asyncio.sleep(0.1)
