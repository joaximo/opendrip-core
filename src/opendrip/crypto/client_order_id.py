"""Client order IDs: tag an order before sending it, find it again if the response is lost.

The ID helps to find out what happened to an order. It does not prevent a second one:
most exchanges only enforce uniqueness among open orders, and market orders fill at once.
"""

import hashlib
import time
import uuid
from collections.abc import Callable

import ccxt
import structlog

logger = structlog.get_logger()

# A lookup must fit between the task's soft limit (90s) and hard limit (120s), because
# hitting the soft limit while sending is one of the reasons to look an order up.
LOOKUP_DELAYS = (1, 2, 3)  # seconds before each attempt; a new order may take a moment to appear
LOOKUP_BUDGET = 10  # seconds after which no further request is started
LOOKUP_TIMEOUT_MS = 3000  # per request


def _fetch_order(exchange: ccxt.Exchange, pair: str, client_order_id: str) -> list[dict]:
    return [exchange.fetch_order("", pair, {"clientOrderId": client_order_id})]


def _kraken_closed(exchange: ccxt.Exchange, pair: str, client_order_id: str) -> list[dict]:
    # ccxt's kraken.fetch_order() sends the ID as "userref", a different field.
    return exchange.fetch_closed_orders(None, None, None, {"clientOrderId": client_order_id})


def _kraken_open(exchange: ccxt.Exchange, pair: str, client_order_id: str) -> list[dict]:
    return exchange.fetch_open_orders(None, None, None, {"clientOrderId": client_order_id})


def _bybit_recent(exchange: ccxt.Exchange, pair: str, client_order_id: str) -> list[dict]:
    # Despite its name, this endpoint also returns the latest 500 closed orders.
    return exchange.fetch_open_orders(pair, None, None, {"orderLinkId": client_order_id})


def _bybit_history(exchange: ccxt.Exchange, pair: str, client_order_id: str) -> list[dict]:
    return exchange.fetch_canceled_and_closed_orders(pair, None, None, {"orderLinkId": client_order_id})


def _coinbase_recent(exchange: ccxt.Exchange, pair: str, client_order_id: str) -> list[dict]:
    # Coinbase cannot filter by client ID: read the latest orders and match below.
    return exchange.fetch_orders(pair, None, 100)


# Exchange ID -> (create-order parameter carrying the client order ID, ways to look it up).
# Only exchanges whose API and ccxt implementation were checked. On any other exchange no
# ID is sent, and an order with an unknown outcome has to be checked by hand.
_Lookup = Callable[[ccxt.Exchange, str, str], list[dict]]
_SUPPORTED: dict[str, tuple[str, tuple[_Lookup, ...]]] = {
    "binance": ("clientOrderId", (_fetch_order,)),
    "bybit": ("clientOrderId", (_bybit_recent, _bybit_history)),
    "coinbase": ("client_order_id", (_coinbase_recent,)),  # ccxt drops "clientOrderId" here
    "kraken": ("clientOrderId", (_kraken_closed, _kraken_open)),
    "kucoin": ("clientOrderId", (_fetch_order,)),
    "okx": ("clientOrderId", (_fetch_order,)),
}


def make_client_order_id(slot: str) -> str:
    """Return the client order ID for a slot: always the same for the same slot.

    32 lowercase hex characters (a UUID without dashes) fit every supported exchange.
    The strictest are OKX (32 alphanumerics) and Kraken (a UUID, or 18 characters).
    """
    return uuid.UUID(bytes=hashlib.sha256(slot.encode()).digest()[:16], version=4).hex


def client_order_params(exchange: ccxt.Exchange, client_order_id: str | None) -> dict:
    """Return the ccxt params that attach the ID to a new order, if the exchange supports it."""
    if client_order_id is None or exchange.id not in _SUPPORTED:
        return {}
    param, _ = _SUPPORTED[exchange.id]
    return {param: client_order_id}


def find_order(exchange: ccxt.Exchange, pair: str, client_order_id: str) -> dict | None:
    """Look up an order by client order ID. Read-only.

    Returns None if it was not found. That does not prove the order does not exist.
    """
    if exchange.id not in _SUPPORTED:
        return None
    _, lookups = _SUPPORTED[exchange.id]

    exchange.timeout = LOOKUP_TIMEOUT_MS
    deadline = time.monotonic() + LOOKUP_BUDGET
    found = None
    for delay in LOOKUP_DELAYS:
        time.sleep(delay)
        for lookup in lookups:
            if time.monotonic() >= deadline:
                return found
            try:
                orders = lookup(exchange, pair, client_order_id)
            except ccxt.BaseError as exc:
                logger.warning("order_lookup_failed", exchange=exchange.id, error=str(exc))
                continue
            # Never trust the exchange's filter: another order must not be taken for ours.
            match = next((o for o in orders if o.get("clientOrderId") == client_order_id), None)
            if match is not None:
                found = match
                if found.get("status") != "open":  # still filling: look again for the final amounts
                    return found
    return found
