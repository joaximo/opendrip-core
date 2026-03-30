import json

import ccxt
import redis as redis_lib
import structlog

from opendrip.config.settings import Settings

logger = structlog.get_logger()

SUPPORTED_EXCHANGES: list[str] = ccxt.exchanges
MARKETS_RELOAD_INTERVAL = 86400  # 24 hours

# Market data is stored in Redis so all worker processes share a single cache.
# Key: "markets:{exchange_name}:{live|sandbox}"  TTL: MARKETS_RELOAD_INTERVAL
_redis_client: redis_lib.Redis | None = None


def _get_redis() -> redis_lib.Redis:
    global _redis_client
    if _redis_client is None:
        _redis_client = redis_lib.Redis.from_url(Settings().redis_url, decode_responses=True)
    return _redis_client


def _get_markets(exchange_name: str, exchange_class, sandbox: bool) -> dict:
    """Return cached market data for this exchange, refreshing every 24h.

    Market data is shared in Redis across all worker processes — only one
    process needs to call load_markets() per exchange per 24h window.
    Uses a credential-free instance for the initial load.
    """
    r = _get_redis()
    cache_key = f"markets:{exchange_name}:{'sandbox' if sandbox else 'live'}"
    cached = r.get(cache_key)
    if cached is not None:
        return json.loads(cached)

    logger.info("loading_markets", exchange=exchange_name, sandbox=sandbox)
    temp = exchange_class({"enableRateLimit": True})
    if sandbox:
        temp.set_sandbox_mode(True)
    markets = temp.load_markets()
    r.setex(cache_key, MARKETS_RELOAD_INTERVAL, json.dumps(markets, default=str))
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
