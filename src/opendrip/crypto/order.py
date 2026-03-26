import ccxt
import structlog

logger = structlog.get_logger()


def place_market_buy(exchange: ccxt.Exchange, pair: str, fiat_amount: float) -> dict:
    """
    Place a market buy order for a given fiat amount.

    Tries cost-based order first (exchange handles conversion),
    falls back to manual price fetch + amount calculation.

    Returns the ccxt order dict.
    """
    symbol_info = exchange.markets.get(pair)
    if symbol_info is None:
        raise ValueError(f"Trading pair '{pair}' not available on {exchange.id}")

    # Check minimum order size
    min_cost = symbol_info.get("limits", {}).get("cost", {}).get("min")
    if min_cost and fiat_amount < min_cost:
        raise ValueError(f"Order amount {fiat_amount} below exchange minimum {min_cost} for {pair}")

    # Strategy 1: Use cost-based order if the exchange supports it
    if exchange.has.get("createMarketBuyOrderWithCost"):
        logger.info("placing_cost_order", exchange=exchange.id, pair=pair, cost=fiat_amount)
        return exchange.create_market_buy_order_with_cost(pair, fiat_amount)

    # Strategy 2: Manual conversion via current price
    logger.info("placing_manual_conversion_order", exchange=exchange.id, pair=pair, cost=fiat_amount)
    ticker = exchange.fetch_ticker(pair)
    current_price = ticker["last"]

    if current_price is None or current_price <= 0:
        raise ValueError(f"Could not fetch valid price for {pair} on {exchange.id}")

    base_amount = fiat_amount / current_price
    base_amount = float(exchange.amount_to_precision(pair, base_amount))

    return exchange.create_market_buy_order(pair, base_amount)
