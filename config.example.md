# config.json reference

OpenDrip reads a single `config.json` file at startup. Copy `config.example.json`
to `config.json` and fill in your API keys before running.

The file has three top-level fields: `uuid`, `buy_time`, and two lists:
`exchanges` (your API credentials) and `schedules` (what to buy, when, and how much).

---

## Top-level fields

### `uuid`
A unique identifier for this configuration.

In self-hosted mode set it to any string — `"default"` is fine.
In the SaaS version this will be your account UUID assigned at registration.

```json
"uuid": "default"
```

---

### `buy_time`
The time of day (UTC, `HH:MM`) at which non-hourly schedules execute their buy.

All daily, weekly, and monthly schedules fire at exactly this minute.
Hourly schedules ignore `buy_time` and fire at this minute within each
interval hour (e.g., `"09:14"` with `every: 4, unit: "hours"` fires at
`:14` past every 4th hour).

If omitted, a random time is assigned automatically on first start and
logged as a warning. Set it explicitly so it does not change on config reload.

```json
"buy_time": "09:14"
```

---

## `exchanges`

A list of exchange connections. Each entry holds the credentials for one
exchange account. You can have multiple entries for different exchanges, but
not more than one entry per exchange account (having two entries with the same
`id` is a config error).

**API key permissions**: create keys with **spot trading (buy) only**.
Do not grant withdrawal, margin, futures, or any other permissions.

```json
"exchanges": [
  {
    "id": "binance",
    "api_key": "your-api-key",
    "api_secret": "your-api-secret"
  }
]
```

### Exchange fields

| Field | Required | Description |
|---|---|---|
| `id` | yes | The ccxt exchange ID (see below). Must exactly match a ccxt-supported exchange ID. |
| `api_key` | yes | Your API key for this exchange. |
| `api_secret` | yes | Your API secret for this exchange. |
| `passphrase` | no | Required by some exchanges (KuCoin, Coinbase, etc.). Leave it out if your exchange does not use one. |

### Finding your exchange's `id`

The `id` must exactly match a ccxt exchange identifier. Common ones:

| Exchange | `id` |
|---|---|
| Binance | `binance` |
| Kraken | `kraken` |
| KuCoin | `kucoin` |
| Coinbase Advanced | `coinbase` |
| Bybit | `bybit` |
| OKX | `okx` |

```bash
python -c "import ccxt; print(*sorted(ccxt.exchanges), sep=',')"
```

---

## `schedules`

A list of recurring buy orders. Each entry defines what to buy, on which
exchange, how much, and how often. There is no limit to the number of schedules.

There are two mutually exclusive scheduling modes: **interval** and **days of week**.
You must use exactly one per schedule entry.

### Common fields (all schedules)

| Field | Required | Description |
|---|---|---|
| `exchange_id` | yes | Must match the `id` of an entry in `exchanges`. |
| `pair` | yes | The trading pair in ccxt format, e.g. `"BTC/USDT"`, `"ETH/EUR"`. |
| `amount` | yes | How much to spend in the quote currency (the right side of the pair). `20` on `BTC/USDT` spends 20 USDT. |

---

### Mode 1 — interval (`every` + `unit`)

Buy every N hours, days, weeks, or months.

| Field | Required | Description |
|---|---|---|
| `every` | yes | How many units between buys. Must be ≥ 1. |
| `unit` | yes | `"hours"`, `"days"`, `"weeks"`, or `"months"`. |
| `start_date` | no | `YYYY-MM-DD`. The reference date used to anchor the interval. Buys only happen on dates that fall on the interval from this date. Not allowed with `days_of_week`. |
| `day_of_week` | no | Only for `unit: "weeks"`. Which weekday to buy on. `0` = Monday … `6` = Sunday. Defaults to `0` (Monday). |
| `day_of_month` | no | Only for `unit: "months"`. Which day of the month to buy on. `1`–`31`. Months that do not have that day are skipped. Defaults to `1`. |

#### Examples

Every 4 hours (fires at `:14` past hours 1, 5, 9, 13, 17, 21 if `buy_time` is `09:14`):
```json
{ "exchange_id": "binance", "pair": "BTC/USDT", "amount": 20, "every": 4, "unit": "hours" }
```

Every day:
```json
{ "exchange_id": "binance", "pair": "ETH/USDT", "amount": 25, "every": 1, "unit": "days" }
```

Every 3 days starting from a reference date (only fires on days that are
exactly 3-day multiples from `2026-04-01`):
```json
{ "exchange_id": "binance", "pair": "ETH/USDT", "amount": 30, "every": 3, "unit": "days", "start_date": "2026-04-01" }
```

Every Monday (`day_of_week: 0`):
```json
{ "exchange_id": "binance", "pair": "BTC/USDT", "amount": 50, "every": 1, "unit": "weeks", "day_of_week": 0 }
```

Every other Monday, starting the week of April 7 2026:
```json
{ "exchange_id": "binance", "pair": "BTC/USDT", "amount": 100, "every": 2, "unit": "weeks", "day_of_week": 0, "start_date": "2026-04-07" }
```

On the 1st of every month:
```json
{ "exchange_id": "kraken", "pair": "BTC/EUR", "amount": 100, "every": 1, "unit": "months", "day_of_month": 1 }
```

---

### Mode 2 — days of week (`days_of_week`)

Buy on specific weekdays every week. Cannot be combined with `every`, `unit`, or `start_date`.

| Field | Required | Description |
|---|---|---|
| `days_of_week` | yes | A non-empty list of weekday numbers. `0` = Monday … `6` = Sunday. |

#### Example

Every Monday, Wednesday, and Friday:
```json
{ "exchange_id": "binance", "pair": "ETH/USDT", "amount": 10, "days_of_week": [0, 2, 4] }
```

---

## Full example

```json
{
  "uuid": "default",
  "buy_time": "09:14",
  "exchanges": [
    {
      "id": "binance",
      "api_key": "your-api-key",
      "api_secret": "your-api-secret"
    },
    {
      "id": "kraken",
      "api_key": "your-api-key",
      "api_secret": "your-api-secret"
    },
    {
      "id": "kucoin",
      "api_key": "your-api-key",
      "api_secret": "your-api-secret",
      "passphrase": "your-passphrase"
    }
  ],
  "schedules": [
    { "exchange_id": "binance", "pair": "BTC/USDT", "amount": 20,  "every": 4, "unit": "hours" },
    { "exchange_id": "binance", "pair": "ETH/USDT", "amount": 25,  "every": 1, "unit": "days" },
    { "exchange_id": "binance", "pair": "ETH/USDT", "amount": 30,  "every": 3, "unit": "days",   "start_date": "2026-04-01" },
    { "exchange_id": "binance", "pair": "BTC/USDT", "amount": 50,  "every": 1, "unit": "weeks",  "day_of_week": 0 },
    { "exchange_id": "binance", "pair": "BTC/USDT", "amount": 100, "every": 2, "unit": "weeks",  "day_of_week": 0, "start_date": "2026-04-07" },
    { "exchange_id": "kraken",  "pair": "BTC/EUR",  "amount": 100, "every": 1, "unit": "months", "day_of_month": 1 },
    { "exchange_id": "binance", "pair": "ETH/USDT", "amount": 10,  "days_of_week": [0, 2, 4] }
  ]
}
```
