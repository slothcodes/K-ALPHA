import numpy as np
import collections
from statsmodels.distributions.empirical_distribution import ECDF

def calculate_weighted_obi(bids: np.ndarray, asks: np.ndarray) -> float:
    """
    Calculates the distance-weighted Order Book Imbalance.
    bids and asks are arrays where the first element is price and second is quantity/volume.
    """
    if len(bids) == 0 or len(asks) == 0:
        return 0.0

    bid_0 = bids[0][0]
    ask_0 = asks[0][0]
    mid_price = (bid_0 + ask_0) / 2.0

    lambda_decay = 100.0  # decay constant, e.g., 100

    weighted_bid_vol = 0.0
    weighted_ask_vol = 0.0

    # Calculate for bids
    for idx in range(min(10, len(bids))):
        price = bids[idx][0]
        vol = bids[idx][1]
        dist = abs(price - mid_price) / mid_price
        weight = np.exp(-lambda_decay * dist)
        weighted_bid_vol += vol * weight

    # Calculate for asks
    for idx in range(min(10, len(asks))):
        price = asks[idx][0]
        vol = asks[idx][1]
        dist = abs(price - mid_price) / mid_price
        weight = np.exp(-lambda_decay * dist)
        weighted_ask_vol += vol * weight

    total_weighted_vol = weighted_bid_vol + weighted_ask_vol

    if total_weighted_vol == 0:
        return 0.0

    obi = (weighted_bid_vol - weighted_ask_vol) / total_weighted_vol
    return max(-1.0, min(1.0, obi))

def update_adaptive_threshold(historical_prices: collections.deque, base_threshold: float) -> float:
    """
    Calculates the new trigger threshold based on volatility scalar.
    historical_prices is a deque of the rolling 60-minute index prices.
    """
    if len(historical_prices) < 2:
        return base_threshold

    sigma = np.std(historical_prices)
    # Assuming baseline sigma is 1.0 for simplicity if not provided.
    # In a real scenario, this might be a configurable parameter.
    # We will assume a baseline of something non-zero, let's use the first calculated sigma or just a small number if 0.
    sigma_baseline = 1.0 # This might need to be refined based on deeper logic

    # We could also infer baseline as the initial standard deviation, but 1.0 is a safe placeholder.
    if sigma_baseline == 0:
         return base_threshold

    volatility_scalar = sigma / sigma_baseline
    return base_threshold * volatility_scalar

def build_ecdf_distribution(log_returns: np.ndarray, spot: float, strike: float) -> float:
    """
    Generates a step function from the trailing 30-day log-returns.
    """
    if len(log_returns) == 0:
        return 0.0

    ecdf = ECDF(log_returns)
    required_return = np.log(strike / spot)

    # Evaluate 1 - ECDF(R)
    prob = 1.0 - ecdf(required_return)
    return float(prob)

def monte_carlo_asian_sim(current_spot: float, strike: float, seconds_left: int, current_minute_ticks: list) -> float:
    """
    Generates 10,000 stochastic price paths for the remaining seconds.
    """
    if seconds_left > 60:
        # Fallback or error, this is only strictly triggered <= 60
        return 0.0

    num_paths = 10000

    if len(current_minute_ticks) > 1:
        # Calculate log returns of the current minute ticks to get empirical variance
        prices = np.array(current_minute_ticks)
        log_returns = np.log(prices[1:] / prices[:-1])
        variance = np.var(log_returns) if np.var(log_returns) > 0 else 0.0001
    else:
        variance = 0.0001

    std_dev = np.sqrt(variance)

    # Vectorized simulation
    # Generate matrix of steps: (num_paths, seconds_left)
    steps = np.random.normal(0, std_dev, size=(num_paths, seconds_left))

    # Calculate cumulative paths: spot * exp(cumsum(steps))
    paths = current_spot * np.exp(np.cumsum(steps, axis=1))

    # Sum of simulated ticks for each path
    simulated_sums = np.sum(paths, axis=1)

    # Sum of current minute ticks
    current_sum = sum(current_minute_ticks)

    # Combined averages for each path
    combined_averages = (current_sum + simulated_sums) / 60.0

    # Count hits
    hits = np.sum(combined_averages >= strike)

    return float(hits) / num_paths

# Maintain edge queue state globally since function signature restricts it
# or use an attribute on the function
def evaluate_entry_edge(calc_prob: float, kalshi_ask: float, config: dict, ticker: str = "default") -> bool:
    """
    Maintains a queue of edge states and returns True if exactly 3 Trues.
    Optionally pass ticker to maintain state per-ticker.
    """
    if not hasattr(evaluate_entry_edge, "edge_queues"):
        evaluate_entry_edge.edge_queues = collections.defaultdict(lambda: collections.deque(maxlen=3))

    min_entry_edge = config.get("MIN_ENTRY_EDGE", 0.05) # From config or default

    has_edge = calc_prob > (kalshi_ask + min_entry_edge)
    evaluate_entry_edge.edge_queues[ticker].append(has_edge)

    queue = evaluate_entry_edge.edge_queues[ticker]
    if len(queue) == 3 and all(queue):
        return True

    return False
