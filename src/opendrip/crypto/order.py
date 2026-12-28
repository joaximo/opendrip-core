from collections.abc import Callable

import ccxt
import structlog

from opendrip.crypto.client_order_id import client_order_params

logger = structlog.get_logger()


def _check_order(exchange: ccxt.Exchange, pair: str, fiat_amount: float) -> dict:
    """Return the market for a pair. Raises ValueError if the exchange would refuse the order."""
    if not exchange.markets:
        raise ValueError(f"Market data not available for {exchange.id}")

    symbol_info = exchange.markets.get(pair)
    if symbol_info is None:
        raise ValueError(f"Trading pair '{pair}' not available on {exchange.id}")

    # Check minimum order size
    min_cost = symbol_info.get("limits", {}).get("cost", {}).get("min")
    if min_cost and fiat_amount < min_cost:
        raise ValueError(f"Order amount {fiat_amount} below exchange minimum {min_cost} for {pair}")
    return symbol_info


def _convert_at_market_price(exchange: ccxt.Exchange, pair: str, fiat_amount: float) -> tuple[float, float]:
    """Return (current price, amount of crypto that fiat_amount buys at that price)."""
    ticker = exchange.fetch_ticker(pair)
    current_price = ticker.get("ask") or ticker.get("last")

    if current_price is None or current_price <= 0:
        raise ValueError(f"Could not fetch valid price for {pair} on {exchange.id}")

    base_amount = fiat_amount / current_price
    base_amount = float(exchange.amount_to_precision(pair, base_amount))

    if base_amount <= 0:
        raise ValueError(
            f"Amount {fiat_amount} too small for {pair} on {exchange.id} "
            f"— rounds to 0 after applying exchange precision rules"
        )
    return current_price, base_amount


def simulate_market_buy(exchange: ccxt.Exchange, pair: str, fiat_amount: float) -> dict:
    """Return the order a market buy would give at the current price, without sending anything.

    Only reads public data, so it can't check the balance or the API keys. The fee
    is the exchange's standard one, or None if ccxt doesn't know it.
    """
    symbol_info = _check_order(exchange, pair, fiat_amount)
    price, base_amount = _convert_at_market_price(exchange, pair, fiat_amount)
    cost = base_amount * price
    fee_rate = symbol_info.get("taker")
    return {
        "id": "dry-run",
        "filled": base_amount,
        "average": price,
        "cost": cost,
        "fee": None if fee_rate is None else {"cost": round(cost * fee_rate, 8), "currency": symbol_info.get("quote")},
        "status": "closed",
    }


def place_market_buy(
    exchange: ccxt.Exchange,
    pair: str,
    fiat_amount: float,
    max_slippage_percent: float = 2.0,
    before_submit: Callable[[], None] | None = None,
    client_order_id: str | None = None,
) -> dict:
    """
    Place a market buy order for a given fiat amount.

    Tries cost-based order first (exchange handles conversion),
    falls back to manual price fetch + amount calculation.

    before_submit is called immediately before the request that creates the order.
    Any error raised after it returns may mean the order exists on the exchange.
    If it raises, no order is sent.

    client_order_id tags the order so find_order() can look it up, where supported.

    Returns the ccxt order dict.
    """
    _check_order(exchange, pair, fiat_amount)

    params = client_order_params(exchange, client_order_id)

    # Strategy 1: Use cost-based order if the exchange supports it
    if (exchange.has or {}).get("createMarketBuyOrderWithCost"):
        logger.info("placing_cost_order", exchange=exchange.id, pair=pair, cost=fiat_amount)
        if before_submit is not None:
            before_submit()
        return exchange.create_market_buy_order_with_cost(pair, fiat_amount, params)

    # Strategy 2: Manual conversion via current price
    logger.info("placing_manual_conversion_order", exchange=exchange.id, pair=pair, cost=fiat_amount)
    current_price, base_amount = _convert_at_market_price(exchange, pair, fiat_amount)

    if before_submit is not None:
        before_submit()
    order = exchange.create_market_buy_order(pair, base_amount, params)

    # Post-fill slippage check — warn only, never reject.
    #
    # Slippage is the difference between the price fetched before placing the
    # order and the actual fill price. For DCA, slippage is expected and
    # acceptable: the strategy buys small fixed amounts at regular intervals
    # regardless of price, so a 1-2% slippage on a $100 weekly buy is $1-2
    # extra and averages out over time. Cancelling or rejecting a DCA buy
    # because of normal market slippage defeats the entire strategy.
    #
    # The threshold exists purely as an observability signal: unusually high
    # slippage (>2%) can indicate an illiquid market, a wrong trading pair,
    # or an exchange issue worth investigating — but the order is already
    # filled by the time we measure it, so rejection is not possible anyway.
    fill_price = order.get("average")
    if fill_price and current_price > 0:
        slippage_pct = round(abs(fill_price - current_price) / current_price * 100, 4)
        order["slippage_pct"] = slippage_pct
        if slippage_pct > max_slippage_percent:
            logger.warning(
                "slippage_exceeded",
                pair=pair,
                expected_price=current_price,
                actual_price=fill_price,
                slippage_pct=slippage_pct,
                max_slippage_pct=max_slippage_percent,
            )

    return order
