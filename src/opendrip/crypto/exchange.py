import json
import threading
import time

import ccxt
import redis as redis_lib
import structlog

from opendrip.config.settings import settings
from opendrip.crypto.credentials import decrypt

logger = structlog.get_logger()

SUPPORTED_EXCHANGES: list[str] = ccxt.exchanges
MARKETS_RELOAD_INTERVAL = 86400  # 24 hours — normal refresh TTL
MARKETS_STALE_TTL = 86400 * 7  # 7 days — stale backup survives extended outages
MARKETS_RETRY_INTERVAL = 3600  # 1 hour — retry TTL when load_markets() fails
MARKETS_LOCK_TTL = 30  # seconds — lock expires if winner dies mid-load
MARKETS_NOTIFY_CHANNEL = "markets:notify"  # Redis list for BLPOP notification

# Redis keys used per exchange+mode:
#   markets:{exchange}:{mode}        — hot cache, TTL=24h (or 1h during outage)
#   markets:stale:{exchange}:{mode}  — long-lived backup, TTL=7d, written on every
#                                      successful load; never used for normal reads
#   markets:lock:{exchange}:{mode}   — SET NX mutex for stampede prevention
_redis_client: redis_lib.Redis | None = None
_redis_lock = threading.Lock()


def _get_redis() -> redis_lib.Redis:
    global _redis_client
    if _redis_client is None:
        with _redis_lock:
            if _redis_client is None:
                max_conn = settings.redis_max_connections
                if max_conn <= 0:
                    max_conn = max(settings.worker_concurrency * 6, 24)
                _redis_client = redis_lib.Redis.from_url(
                    settings.redis_url,
                    decode_responses=True,
                    max_connections=max_conn,
                )
    return _redis_client


def _get_markets(exchange_name: str, exchange_class, sandbox: bool) -> dict:
    """Return cached market data for this exchange, refreshing every 24h.

    Normal path: hot cache hit → return immediately.

    On cache miss: one worker wins the distributed lock and calls load_markets().
    Others block via BLPOP on a notification list, waking instantly when the
    loader finishes. Zero polling, zero Redis GETs while waiting.

    On load_markets() failure: serve stale data from the 7-day backup and
    re-populate the hot cache with a short 1h TTL so the next attempt retries
    in an hour rather than hammering the API on every task. This handles partial
    exchange outages where the public market-info endpoint is down but the
    trading endpoint is still functional.

    On lock timeout: fall back to stale data if available, otherwise raise.
    """
    r = _get_redis()
    mode = "sandbox" if sandbox else "live"
    cache_key = f"markets:{exchange_name}:{mode}"
    stale_key = f"markets:stale:{exchange_name}:{mode}"
    lock_key = f"markets:lock:{exchange_name}:{mode}"

    deadline = time.monotonic() + MARKETS_LOCK_TTL

    while True:
        # Hot cache hit — fast path
        cached = r.get(cache_key)
        if cached is not None:
            return json.loads(cached)

        # Cache miss — try to become the loader
        if r.set(lock_key, "1", nx=True, ex=MARKETS_LOCK_TTL):
            try:
                # Re-check after acquiring lock in case another worker just populated it
                cached = r.get(cache_key)
                if cached is not None:
                    return json.loads(cached)

                try:
                    logger.info("loading_markets", exchange=exchange_name, sandbox=sandbox)
                    temp = exchange_class({"enableRateLimit": True})
                    if sandbox:
                        temp.set_sandbox_mode(True)
                    markets = temp.load_markets()
                    serialized = json.dumps(markets, default=str)
                    # Hot cache (24h) + stale backup (7 days)
                    r.setex(cache_key, MARKETS_RELOAD_INTERVAL, serialized)
                    r.setex(stale_key, MARKETS_STALE_TTL, serialized)
                    logger.info("markets_loaded", exchange=exchange_name, sandbox=sandbox, pairs=len(markets))
                    return markets

                except Exception as load_exc:
                    stale = r.get(stale_key)
                    if stale is not None:
                        # Serve stale data; retry in 1h instead of blocking tasks
                        r.setex(cache_key, MARKETS_RETRY_INTERVAL, stale)
                        logger.warning(
                            "load_markets_failed_using_stale",
                            exchange=exchange_name,
                            error=str(load_exc),
                            retry_in_seconds=MARKETS_RETRY_INTERVAL,
                        )
                        return json.loads(stale)
                    raise  # no stale fallback — propagate so the task fails/retries
            finally:
                r.delete(lock_key)
                # Notify all waiting workers that cache is ready (or failed)
                r.lpush(MARKETS_NOTIFY_CHANNEL, exchange_name)

        # Another worker holds the lock — block via BLPOP instead of polling.
        # This uses zero Redis ops while waiting. The loader pushes to the
        # notify channel when done, waking us instantly.
        if time.monotonic() >= deadline:
            # Last resort: serve stale if available rather than failing the task
            stale = r.get(stale_key)
            if stale is not None:
                logger.warning("markets_lock_timeout_using_stale", exchange=exchange_name)
                return json.loads(stale)
            raise RuntimeError(
                f"Timed out waiting for market data for {exchange_name} — "
                f"loader may have crashed (lock TTL={MARKETS_LOCK_TTL}s)"
            )
        # Block until the loader notifies us, or timeout as a safety net
        r.blpop(MARKETS_NOTIFY_CHANNEL, timeout=MARKETS_LOCK_TTL)


def create_exchange(
    exchange_name: str,
    api_key: str,
    api_secret: str,
    passphrase: str | None = None,
    sandbox: bool = False,
) -> ccxt.Exchange:
    """Create a ccxt exchange instance with injected cached market data.

    Market data is cached per exchange for 24h and shared across all users.
    Each call returns a fresh authenticated instance — credentials are never
    stored beyond the task that calls this function.

    Credentials are decrypted if CREDENTIALS_MASTER_KEY is set (SaaS mode).
    In self-hosted mode (no master key) they pass through unchanged.

    Markets are injected after construction, which is the standard ccxt pattern
    (load_markets() also sets exchange.markets post-construction). The exchange
    instance is not returned or used until markets are fully populated.
    """
    exchange_class = getattr(ccxt, exchange_name, None)
    if exchange_class is None:
        raise ValueError(f"Exchange '{exchange_name}' is not supported by ccxt")

    config = {
        "apiKey": decrypt(api_key),
        "secret": decrypt(api_secret),
        "enableRateLimit": True,
    }
    if passphrase is not None:
        config["password"] = decrypt(passphrase)

    exchange = exchange_class(config)

    if sandbox:
        exchange.set_sandbox_mode(True)

    # Inject cached market data — no load_markets() network call on the
    # authenticated instance. The cache is warmed by a credential-free temp
    # instance inside _get_markets(). This is the standard ccxt pattern:
    # load_markets() also sets exchange.markets after construction.
    markets = _get_markets(exchange_name, exchange_class, sandbox)
    exchange.markets = markets

    return exchange


def get_balance(exchange: ccxt.Exchange, currency: str) -> dict:
    """Fetch balance for a specific currency."""
    balance = exchange.fetch_balance()
    return {
        "free": balance.get(currency, {}).get("free", 0),
        "used": balance.get(currency, {}).get("used", 0),
        "total": balance.get(currency, {}).get("total", 0),
    }
