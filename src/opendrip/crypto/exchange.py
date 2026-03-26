import ccxt
import structlog

logger = structlog.get_logger()

SUPPORTED_EXCHANGES: list[str] = ccxt.exchanges


def create_exchange(exchange_name: str, api_key: str, api_secret: str, sandbox: bool = False) -> ccxt.Exchange:
    """Create a ccxt exchange instance."""
    exchange_class = getattr(ccxt, exchange_name, None)
    if exchange_class is None:
        raise ValueError(f"Exchange '{exchange_name}' is not supported by ccxt")

    exchange = exchange_class({
        "apiKey": api_key,
        "secret": api_secret,
        "enableRateLimit": True,
    })

    if sandbox:
        exchange.set_sandbox_mode(True)

    exchange.load_markets()
    return exchange


def get_balance(exchange: ccxt.Exchange, currency: str) -> dict:
    """Fetch balance for a specific currency."""
    balance = exchange.fetch_balance()
    return {
        "free": balance.get(currency, {}).get("free", 0),
        "used": balance.get(currency, {}).get("used", 0),
        "total": balance.get(currency, {}).get("total", 0),
    }
