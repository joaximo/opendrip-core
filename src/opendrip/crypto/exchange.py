import time

import ccxt
import structlog

logger = structlog.get_logger()

SUPPORTED_EXCHANGES: list[str] = ccxt.exchanges
MARKETS_RELOAD_INTERVAL = 86400  # 24 hours

# Exchange-level market data cache — keyed by "{exchange_name}:{live|sandbox}".
# Market data (trading pairs, precision, limits) is public and identical for all
# users of the same exchange. At most ~220 entries (110 exchange types × 2 modes).
# No per-user instance caching — credentials are used only for the duration of
# a single task and never stored beyond it.
_market_cache: dict[str, tuple[dict, float]] = {}


def _get_markets(exchange_name: str, exchange_class, sandbox: bool) -> dict:
    """Return cached market data for this exchange, refreshing every 24h.

    Uses a credential-free instance for the initial load — market data is a
    public endpoint on every exchange.
    """
    now = time.monotonic()
    cache_key = f"{exchange_name}:{'sandbox' if sandbox else 'live'}"
    cached = _market_cache.get(cache_key)

    if cached is not None:
        markets, loaded_at = cached
        if now - loaded_at < MARKETS_RELOAD_INTERVAL:
            return markets
        logger.info("reloading_markets", exchange=exchange_name, sandbox=sandbox)

    temp = exchange_class({"enableRateLimit": True})
    if sandbox:
        temp.set_sandbox_mode(True)
    markets = temp.load_markets()
    _market_cache[cache_key] = (markets, now)
    logger.info("markets_loaded", exchange=exchange_name, sandbox=sandbox, pairs=len(markets))
    return markets


def create_exchange(
    exchange_name: str, api_key: str, api_secret: str,
    passphrase: str | None = None, sandbox: bool = False,
) -> ccxt.Exchange:
    """Create a ccxt exchange instance with injected cached market data.

    Market data is cached per exchange for 24h and shared across all users.
    Each call returns a fresh authenticated instance — credentials are never
    stored beyond the task that calls this function.
    """
    exchange_class = getattr(ccxt, exchange_name, None)
    if exchange_class is None:
        raise ValueError(f"Exchange '{exchange_name}' is not supported by ccxt")

    config = {
        "apiKey": api_key,
        "secret": api_secret,
        "enableRateLimit": True,
    }
    if passphrase is not None:
        config["password"] = passphrase

    exchange = exchange_class(config)

    if sandbox:
        exchange.set_sandbox_mode(True)

    # Inject cached market data — no load_markets() network call on the
    # authenticated instance. The cache is warmed by a credential-free temp
    # instance inside _get_markets().
    exchange.markets = _get_markets(exchange_name, exchange_class, sandbox)

    return exchange


def get_balance(exchange: ccxt.Exchange, currency: str) -> dict:
    """Fetch balance for a specific currency."""
    balance = exchange.fetch_balance()
    return {
        "free": balance.get(currency, {}).get("free", 0),
        "used": balance.get(currency, {}).get("used", 0),
        "total": balance.get(currency, {}).get("total", 0),
    }
