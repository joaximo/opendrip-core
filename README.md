# OpenDrip Core

Open-source recurring cryptocurrency purchase scheduler. Set up automatic DCA (Dollar-Cost Averaging) buys on any exchange supported by [ccxt](https://github.com/ccxt/ccxt) (110+ exchanges), paying only the exchange's native trading fee (~0.1%) instead of the 1.5-4% that major platforms charge for recurring buys.

## How It Works

1. You define your exchanges and buy schedules in a single `config.json` file
2. Celery Beat triggers a dispatcher every minute, which checks which schedules are due
3. Celery workers place market buy orders on your exchange via ccxt
4. Every attempt is logged to `history.jsonl`

No API server, no database, no user management. Just a scheduler that buys crypto on your behalf.

## Quick Start

Requires Docker with Docker Compose.

```bash
# 1. Clone and create your config files
git clone https://github.com/joaximo/opendrip-core.git
cd opendrip-core
cp config.example.json config.json
cp .env.example .env

# 2. Edit both files:
#    config.json  your exchange API keys and schedules (remove the examples you don't need)
#    .env         set the same password in REDIS_PASSWORD and REDIS_URL
#                 (generate one with: openssl rand -hex 24)

# 3. Start
docker compose up -d --build

# 4. Check it's working
docker compose logs -f beat worker
```

> **This places real orders with real money.** Start with small amounts and check the first buys on your exchange.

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

## Credential Encryption (SaaS mode)

> Self-hosted users can skip this section. If you run OpenDrip on your own machine, your API keys live in `config.json` and never leave your infrastructure.

When running as a SaaS with user API keys stored in a database, OpenDrip uses **envelope encryption** to protect credentials at rest. Even if your database is fully compromised, an attacker cannot use the API keys without also obtaining your encryption key — which never touches the database.

### How it works

Encryption uses two layers of keys:

```
KEK (Key Encryption Key)
 └── lives only in your workers' environment variables
 └── used to encrypt/decrypt DEKs

    DEK (Data Encryption Key)
     └── a fresh random key generated per credential
     └── stored encrypted (by the KEK) in the database

        Credential (api_key / api_secret / passphrase)
         └── stored encrypted (by the DEK) in the database
```

When a worker needs a user's API key to place a buy order:
1. It fetches the encrypted credential + its encrypted DEK from the database.
2. It decrypts the DEK in memory using the KEK.
3. It decrypts the credential in memory using the DEK.
4. It uses the plaintext key to authenticate with the exchange.
5. Both keys are discarded when the task finishes. Nothing is written back.

### Why two layers instead of one master key?

With a single master key, rotating it means re-encrypting every credential in the database — a potentially slow, high-risk migration at scale.

With envelope encryption:
- **Rotating the KEK** only re-encrypts the DEKs — small blobs that take milliseconds each. The actual credentials are never touched.
- **If one user's DEK leaks**, only that user's credentials are exposed. Every other user's data is unaffected, because each credential has its own unique DEK.

### Setup

**1. Generate a key:**
```bash
python -m opendrip.crypto.credentials generate
# outputs: gAAAAAB... (your KEK)
```

**2. Set environment variables on your workers:**
```bash
CREDENTIALS_KEK_V1=gAAAAAB...         # your generated key
CREDENTIALS_ACTIVE_KEK_VERSION=v1     # which version encrypts new data
```

**3. Encrypt credentials before storing in the database:**
```python
from opendrip.crypto.credentials import encrypt
encrypted_api_key = encrypt("user_plaintext_api_key")
# store this in the database, e.g.: env:v1:gAAAAAB...:gAAAAAB...
```

Workers decrypt automatically when building exchange connections. No other code changes are needed.

### Rotating the KEK (zero downtime)

**Step 1 — Introduce the new key alongside the old one:**
```bash
CREDENTIALS_KEK_V1=<old_key>         # keep the old key
CREDENTIALS_KEK_V2=<new_key>         # add the new key
CREDENTIALS_ACTIVE_KEK_VERSION=v2    # new credentials use v2
```
Deploy workers. They can now decrypt both v1 and v2 credentials. Users see nothing.

**Step 2 — Re-encrypt all v1 DEKs with v2 (migration script):**

Workers stay fully live during this. Each row is migrated atomically. Only the tiny DEK blobs change — the actual encrypted credentials are untouched.

**Step 3 — Remove the old key:**
```bash
# Remove CREDENTIALS_KEK_V1 from workers, redeploy.
```
Done. v1 is fully retired.

### What lives where

| Data | Location | Encrypted? |
|---|---|---|
| User's API key | Database | Yes (with DEK) |
| DEK for that key | Database | Yes (with KEK) |
| KEK | Workers env only | Never stored |

The KEK never touches the database. The plaintext API key never touches disk.

## License

[AGPL-3.0-or-later](LICENSE)

## Disclaimer

This software is provided without warranty and is not financial advice. You are responsible for your API keys and for every order it places.
