# OpenDrip Core

Open-source recurring cryptocurrency purchase scheduler. Set up automatic DCA (Dollar-Cost Averaging) buys on any exchange supported by [ccxt](https://github.com/ccxt/ccxt) (110+ exchanges), paying only the exchange's native trading fee (~0.1%) instead of the 1.5-4% that major platforms charge for recurring buys.

## How It Works

1. You define your exchanges and buy schedules in a single `config.yaml` file
2. Celery Beat reads the config and triggers buy tasks at the scheduled times
3. Celery Workers execute market buy orders via ccxt on your exchange
4. Every execution is logged to `history.jsonl` for full transparency

No API server, no database, no user management. Just a scheduler that buys crypto on your behalf.

## Quick Start

```bash
# 1. Clone and configure
git clone https://github.com/opendrip/opendrip-core.git
cd opendrip-core
cp config.example.yaml config.yaml
# Edit config.yaml with your exchange API keys and schedules

# 2. Start
docker compose up -d

# 3. Check it's working
docker compose logs -f worker
```

## Configuration

### config.yaml

This is the only file you need to edit. It defines your exchange connections and recurring buy schedules.

```yaml
exchanges:
  my-binance:
    exchange: binance          # ccxt exchange ID
    api_key: "your-api-key"
    api_secret: "your-api-secret"
    sandbox: false             # true for testnet

schedules:
  weekly-btc:
    exchange: my-binance       # References an exchange above
    pair: BTC/USDT             # Trading pair
    amount: 50                 # Amount in quote currency (e.g., 50 USDT)
    frequency: weekly          # daily | weekly | biweekly | monthly
    day_of_week: 0             # For weekly/biweekly. 0=Monday ... 6=Sunday
    time: "09:00"              # UTC time
    start_date: "2026-04-07"   # Optional. Only buy on/after this date (YYYY-MM-DD)

  daily-eth:
    exchange: my-binance
    pair: ETH/USDT
    amount: 25
    frequency: daily
    time: "09:00"

  monthly-btc:
    exchange: my-binance
    pair: BTC/USDT
    amount: 200
    frequency: monthly
    day_of_month: 1            # 1-28
    time: "09:00"
```

### Environment Variables (.env)

```bash
REDIS_URL=redis://redis:6379/0    # Celery broker
SENTRY_DSN=                       # Optional error tracking
LOG_LEVEL=INFO                    # DEBUG | INFO | WARNING | ERROR
HISTORY_FILE=/data/history.jsonl  # Execution log path
```

## Exchange API Key Permissions

Create API keys with **minimum permissions**:

| Permission | Required |
|---|---|
| Spot trading (buy) | Yes |
| Read balance | Yes |
| Withdrawal | **NEVER** |
| Margin / Futures | **NEVER** |

Protect your config file:

```bash
chmod 600 config.yaml
```

## Execution History

Every buy attempt is logged to `history.jsonl` (one JSON record per line):

```bash
# View all executions
cat data/history.jsonl

# Last 5 executions
tail -5 data/history.jsonl

# Pretty print last entry
tail -1 data/history.jsonl | jq .

# Filter failures
jq 'select(.status == "failed")' data/history.jsonl
```

## Architecture

OpenDrip Core runs as 3 Docker containers:

- **Redis** — message broker for Celery
- **Celery Beat** — reads `config.yaml`, enqueues buy tasks at scheduled times
- **Celery Worker** — picks up tasks, executes buys via ccxt, logs results

Each buy task: connects to exchange, validates balance, places a market buy order, and appends the result to `history.jsonl`. Exchange instances are created per-task with no shared state between workers.

### Limitations

- **Adding a new exchange type requires a worker restart.** The worker derives its queue list from `config.yaml` at startup. If you add a new exchange to your config, restart the worker so it begins listening on the new `buys.<exchange>` queue. Tasks dispatched before the restart will sit in Redis until the worker restarts.

### Error Handling

- **Transient errors** (rate limits, network issues, exchange downtime): retried up to 3 times with exponential backoff (60s, 120s, 240s)
- **Permanent errors** (bad API keys, insufficient funds): logged as failed, no retry
- Failed buys never block future scheduled buys

## Development

```bash
# Install with dev dependencies
pip install -e ".[dev]"

# Run tests
pytest -v

# Lint
ruff check src/ tests/
```

## License

AGPLv3
