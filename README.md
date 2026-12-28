# OpenDrip Core

[![CI](https://github.com/joaximo/opendrip-core/actions/workflows/ci.yml/badge.svg)](https://github.com/joaximo/opendrip-core/actions/workflows/ci.yml)

Self-hosted recurring crypto buys (DCA) on any exchange supported by [ccxt](https://github.com/ccxt/ccxt) (100+). You pay your exchange's normal trading fee, for example 0.1% on Binance, instead of the 1.5-4% that major platforms charge for recurring buys.

See what it would do right now, with live prices, no API keys and no orders:

```bash
docker run --rm ghcr.io/joaximo/opendrip-core:1 python -m opendrip preview
```

![The preview command listing each schedule, what it would buy, the fee and the next buy time](docs/preview.gif)

## How It Works

1. You define your exchanges and buy schedules in a single `config.json` file
2. Celery Beat triggers a dispatcher every minute, which checks which schedules are due
3. Celery workers place market buy orders on your exchange via ccxt
4. Every attempt is logged to `history.jsonl`

No API server, no database, no user management. Just a scheduler that buys crypto on your behalf.

## Quick Start

Requires Docker with Docker Compose. It starts in **dry-run mode**: buys are simulated with live prices, and no order is ever sent.

```bash
# 1. Download the three files you need
mkdir opendrip && cd opendrip
url=https://raw.githubusercontent.com/joaximo/opendrip-core/main
curl -fsSL -O $url/docker-compose.yml
curl -fsSL -o config.json $url/config.example.json
curl -fsSL -o .env $url/.env.example

# 2. Set a random Redis password
sed -i.bak "s/change-me-generate-a-random-password/$(openssl rand -hex 24)/" .env && rm .env.bak

# 3. Edit the schedules in config.json, then check them
docker run --rm -v "$PWD/config.json:/app/config.json:ro" ghcr.io/joaximo/opendrip-core:1 python -m opendrip preview

# 4. Start
docker compose up -d
docker compose logs -f beat worker
```

### Going live

> **This places real orders with real money.** Start with small amounts and check the first buys on your exchange.

1. In `config.json`, add your [API keys](#exchange-api-key-permissions) and remove every example schedule you don't want.
2. In `.env`, set `DRY_RUN=false`.
3. Run `docker compose up -d --force-recreate`.

A dry run can't check your API keys or your balance, so watch the first real buy.

## Configuration

### config.json

Defines your exchange connections and recurring buys:

```json
{
  "uuid": "default",
  "buy_time": "09:14",
  "exchanges": [
    { "id": "binance", "api_key": "your-api-key", "api_secret": "your-api-secret" }
  ],
  "schedules": [
    { "exchange_id": "binance", "pair": "BTC/USDT", "amount": 50, "every": 1, "unit": "weeks", "day_of_week": 0 },
    { "exchange_id": "binance", "pair": "ETH/USDT", "amount": 25, "every": 1, "unit": "days" }
  ]
}
```

`buy_time` is in UTC, and `amount` is in the quote currency (50 USDT for `BTC/USDT`). See [config.example.md](config.example.md) for every field and schedule type.

### Environment variables (.env)

| Variable | Default | Description |
|---|---|---|
| `DRY_RUN` | `false` (`true` in `.env.example`) | Simulate buys and never send an order |
| `REDIS_PASSWORD` | *(required)* | Password Docker Compose sets on Redis |
| `REDIS_URL` | *(set it in `.env`)* | Redis connection, including the same password |
| `REDIS_BROKER_URL` | `REDIS_URL` | Optional separate Redis for the Celery broker |
| `HISTORY_FILE` | `/data/history.jsonl` | Execution log path |
| `WORKER_CONCURRENCY` | `4` | Worker processes |
| `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING` or `ERROR` |
| `SENTRY_DSN` | *(empty)* | Optional error tracking |

See [.env.example](.env.example) for the circuit breaker, slippage and health check settings.

## Exchange API Key Permissions

Create API keys with **minimum permissions**:

| Permission | Required |
|---|---|
| Spot trading (buy) | Yes |
| Withdrawal | **NEVER** |
| Margin / Futures | **NEVER** |

`config.json` and `.env` hold secrets. Both are in `.gitignore`: never commit them.

## Execution History

Every buy attempt is logged as one JSON record per line, in a Docker volume:

```json
{
  "schedule": "binance:BTC-USDT:4:hours",
  "pair": "BTC/USDT",
  "amount_fiat": 20.0,
  "amount_crypto": 0.00041,
  "price": 48432.13,
  "fee_amount": 0.01985717,
  "fee_currency": "USDT",
  "status": "simulated",
  "order_id": "dry-run",
  "executed_at": "2026-12-28T18:58:51.829945+00:00"
}
```

This one is from a dry run (some fields left out). Real buys have the status `success` and the exchange's order ID.

```bash
# Last 5 executions
docker compose exec worker tail -n 5 /data/history.jsonl

# Failures only (needs jq on your machine)
docker compose exec -T worker cat /data/history.jsonl | jq 'select(.status == "failed")'
```

## Architecture

OpenDrip Core runs as 3 Docker containers:

- **Redis**: Celery broker, plus locks, duplicate-buy protection and circuit breaker state
- **Celery Beat**: triggers the dispatcher every minute
- **Celery worker**: runs the dispatcher, places the orders and logs the results

Buys are routed to one queue per exchange (`buys.<exchange>`), so you can run dedicated workers for a slow exchange. Beat and the worker each serve `/healthz` and Prometheus metrics on `/metrics`.

### Error handling

- **Network errors and exchange downtime**: retried up to 3 times, 60 seconds apart, if they happen before the order is sent
- **Lost responses**: if the connection fails while an order is being sent, the order is looked up on the exchange instead of being sent again
- **Rate limits**: retried up to 3 times, after 5, 10 and 10 minutes
- **Insufficient funds**: skipped until the next scheduled buy
- **Invalid API keys and rejected orders**: logged as failed, no retry
- **Repeated failures**: a circuit breaker pauses buys on that exchange for 5 minutes by default

### Limitations

- **A buy can be missed in rare cases.** If the connection fails while an order is being sent, OpenDrip looks the order up on Binance, Bybit, Coinbase, Kraken, KuCoin and OKX. If it can't find it, or on any other exchange, it doesn't send it again, because missing a buy is better than buying twice. The history then shows "Order status unknown, check the exchange".
- **Adding a new exchange requires a worker restart**, because workers read their queue list from `config.json` at startup.

## Development

Requires Python 3.14+. The integration tests also need Docker, and are skipped without it. No test connects to an exchange.

```bash
python3.14 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

pytest                        # all tests
pytest -m "not integration"   # without Docker
```

To run your local code in Docker instead of the published image:

```bash
docker compose -f docker-compose.yml -f docker-compose.dev.yml up -d --build
```

See [CONTRIBUTING.md](CONTRIBUTING.md) before opening a pull request, and [SECURITY.md](SECURITY.md) to report a security problem.

If you store other people's API keys in a database, see [credential encryption](docs/credential-encryption.md).

## License

[AGPL-3.0-or-later](LICENSE)

## Disclaimer

This software is provided without warranty and is not financial advice. You are responsible for your API keys and for every order it places.
