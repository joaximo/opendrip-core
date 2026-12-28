# OpenDrip Core — Complete Technical Reference

This document describes every component, decision, and behavior of `opendrip-core` as of March 2026. It is meant to serve as a living reference for anyone who needs to understand, modify, or extend the system.

> **Historical design notes.** Parts of this document are out of date: for example, configuration now lives in `config.json`, not `config.yaml`. For current setup and behaviour, see [README.md](README.md) and [config.example.md](config.example.md).

---

## Table of Contents

1. [What This System Does](#1-what-this-system-does)
2. [Architecture Overview](#2-architecture-overview)
3. [Project Structure](#3-project-structure)
4. [Dependencies](#4-dependencies)
5. [Configuration Layer](#5-configuration-layer)
   - 5.1 [Environment Variables (Settings)](#51-environment-variables-settings)
   - 5.2 [YAML Config (Exchanges & Schedules)](#52-yaml-config-exchanges--schedules)
   - 5.3 [Data Models](#53-data-models)
   - 5.4 [Validation Rules](#54-validation-rules)
   - 5.5 [Global Buy Time](#55-global-buy-time)
6. [Scheduling Layer](#6-scheduling-layer)
   - 6.1 [Celery App Configuration](#61-celery-app-configuration)
   - 6.2 [Worker Init & Health Check Signals](#62-worker-init--health-check-signals)
   - 6.3 [Beat Scheduler & Dispatcher](#63-beat-scheduler--dispatcher)
   - 6.4 [Schedule Firing Logic (should_fire)](#64-schedule-firing-logic-should_fire)
7. [Task Execution Layer](#7-task-execution-layer)
   - 7.1 [Config Hot-Reload](#71-config-hot-reload)
   - 7.2 [Redis Connection](#72-redis-connection)
   - 7.3 [Idempotency System](#73-idempotency-system)
   - 7.4 [Start Date Gating](#74-start-date-gating)
   - 7.6 [Pre-Order Validation](#76-pre-order-validation)
   - 7.7 [Order Placement](#77-order-placement)
   - 7.8 [Error Handling & Retry Strategy](#78-error-handling--retry-strategy)
   - 7.9 [Execution Recording](#79-execution-recording)
8. [Crypto Layer](#8-crypto-layer)
   - 8.1 [Exchange Connection & Caching](#81-exchange-connection--caching)
   - 8.2 [Balance Fetching](#82-balance-fetching)
   - 8.3 [Market Buy Logic](#83-market-buy-logic)
   - 8.4 [Slippage Detection](#84-slippage-detection)
9. [Health Check Layer](#9-health-check-layer)
10. [History Layer](#10-history-layer)
11. [Logging & Monitoring](#11-logging--monitoring)
12. [Entry Point](#12-entry-point)
13. [Docker & Deployment](#13-docker--deployment)
14. [Test Suite](#14-test-suite)
15. [Known Limitations & Future Considerations](#15-known-limitations--future-considerations)
16. [Scaling Considerations for SaaS (10k+ Users)](#16-scaling-considerations-for-saas-10k-users)
   - 16.1–16.4 [Critical (P0) — Original](#critical-p0--must-fix-before-saas-launch)
   - 16.5–16.9 [High Priority (P1) — Original](#high-priority-p1--required-for-stable-10k-operation)
   - 16.10–16.14 [Medium Priority (P2) — Original](#medium-priority-p2--improves-reliability-at-scale)
   - 16.15–16.18 [Architecture — Original (all fixed)](#architecture-decisions-for-saas)
   - 16.19 [Critical (P0) — Redis Key Namespace](#critical-p0--additional-issues-found)
   - 16.20–16.22 [High Priority (P1) — Additional](#high-priority-p1--additional-issues-found)
   - 16.23–16.25 [Medium Priority (P2) — Additional](#medium-priority-p2--additional-issues-found)
   - 16.26–16.27 [Architecture — Additional](#architecture-decisions-for-saas-additional)

---

## 1. What This System Does

OpenDrip Core is a **recurring cryptocurrency purchase engine**. It automates Dollar-Cost Averaging (DCA) — the strategy of buying a fixed fiat amount of crypto at regular intervals regardless of price.

A user defines:
- One or more **exchange connections** (Binance, Kraken, KuCoin, etc.) with API credentials.
- One or more **schedules** — each specifying which exchange, which trading pair (e.g. BTC/USDT), how much fiat to spend, and how often.

The engine then:
1. Wakes up at the configured time via Celery Beat.
2. Connects to the exchange via CCXT.
3. Validates the pair exists, the order meets minimums, and the user has sufficient balance.
4. Places a market buy order.
5. Records the result (success or failure) to a JSONL history file.

This repository is the **core engine only**. It reads configuration from a YAML file and writes history to a JSONL file. The SaaS version wraps this core with a web frontend and database for multi-user operation.

---

## 2. Architecture Overview

```
                    +---------------------+
                    |   config.yaml       |
                    | (exchanges +        |
                    |  schedules)         |
                    +--------+------------+
                             | loaded at startup
                    +--------v------------+
                    |   Celery Beat       |
                    | (single process)    |
                    | reads config,       |
                    | builds crontab      |
                    | schedule, emits     |
                    | tasks on time       |
                    +--------+------------+
                             | enqueues "execute_buy" tasks
                    +--------v------------+
                    |   Redis             |
                    | (broker + backend   |
                    |  + idempotency)     |
                    +--------+------------+
                             | workers pull tasks
              +--------------v-----------------+
              |   Celery Workers (N processes)  |
              |                                 |
              |  execute_buy(schedule_name)      |
              |   +- load config (cached, hot-  |
              |   |   reloaded on file change)  |
              |   +- idempotency check (Redis)  |
              |   +- connect to exchange (CCXT) |
              |   +- validate pair, min, balance|
              |   +- place market buy order     |
              |   +- slippage detection         |
              |   +- record to history.jsonl    |
              +--------------+-----------------+
                             |
              +--------------v-----------------+
              |  Exchange API (Binance, etc.)   |
              |  via CCXT library               |
              +--------------------------------+
```

**Key design decisions:**
- By default, a single Redis serves as Celery broker, result backend, and idempotency store. For production, a separate broker Redis can be configured via `REDIS_BROKER_URL` (see §5.1).
- Workers use the **prefork** model (separate OS processes), not threads. This matters because the exchange cache and config cache are per-process.
- Beat is a single process. It is not horizontally scalable. It is a single point of failure but is the standard Celery pattern.
- Celery signals (`worker_init`, `worker_ready`) ensure structured logging, Sentry, and health checks are initialized regardless of how the worker is started.

---

## 3. Project Structure

```
src/opendrip/
  __main__.py              Entry point (beat / worker / help)
  __init__.py              Empty
  logging.py               Structured logging setup
  health.py                Lightweight HTTP health check server (/healthz + /metrics)
  metrics.py               Prometheus metric definitions (Counter, Histogram, Gauge)
  config/
    __init__.py            Empty
    settings.py            Environment-based settings (Pydantic Settings)
    models.py              Data models: ExchangeConfig, ScheduleConfig, AppConfig
    yaml_config.py         YAML loader + cross-reference validation
  scheduling/
    __init__.py            Empty
    app.py                 Celery app instance + configuration + worker signals
    beat.py                Converts schedules into Celery Beat crontab entries
    tasks.py               The execute_buy task (main business logic)
  crypto/
    __init__.py            Empty
    exchange.py            CCXT exchange creation, caching, balance fetching
    order.py               Market buy order placement (two strategies) + slippage detection
    client_order_id.py     Client order IDs and order lookup after a lost response
  history/
    __init__.py            Empty
    writer.py              Append-only JSONL history writer + reader

tests/
  conftest.py              Shared fixtures (sample_config, mock_exchange)
  test_health.py           Health check endpoint tests (/healthz, /metrics, 404)
  test_config/
    test_yaml_config.py    Config loading, validation, edge cases
  test_crypto/
    test_exchange.py       Exchange creation, caching, passphrase, balance
    test_order.py          Market buy (cost-based, fallback, validation, slippage)
    test_client_order_id.py  Client order IDs against the real ccxt classes, without network
  test_history/
    test_writer.py         JSONL write, read, ordering, directory creation
  test_scheduling/
    test_beat.py           should_fire logic for all modes (hours, days, weeks, months, days_of_week)
    test_tasks.py          Full task lifecycle (success, errors, retries, idempotency, circuit breaker, dispatch routing)
  integration/
    conftest.py            Session-scoped Redis container via testcontainers
    test_idempotency_redis.py  SET NX, TTL expiry, key isolation with real Redis
    test_health_integration.py Health endpoint with real/unreachable Redis
    test_no_double_buy.py  A lost response never causes a second order
```

---

## 4. Dependencies

Defined in `pyproject.toml`. The project requires **Python >= 3.14** and uses `hatchling` as the build backend.

| Package | Version Constraint | Role |
|---|---|---|
| `celery[redis]` | >=5.6.0,<6.0 | Distributed task queue. The `[redis]` extra installs the Redis transport. |
| `redis` | >=5.1.0,<6.5 | Redis client used directly for idempotency keys (separate from Celery's internal usage). |
| `ccxt` | >=4.5.0,<5.0 | Unified API for 100+ cryptocurrency exchanges. Handles authentication, rate limiting, order placement. |
| `pydantic` | >=2.12.0,<3.0 | Data validation for config models. |
| `pydantic-settings` | >=2.13.0,<3.0 | Loads settings from `.env` files and environment variables. |
| `pyyaml` | >=6.0.0,<7.0 | Parses `config.yaml`. Uses `safe_load` (no arbitrary code execution). |
| `structlog` | >=25.0.0,<26.0 | Structured logging. Outputs JSON in production, human-readable in DEBUG. |
| `sentry-sdk[celery]` | >=2.56.0,<3.0 | Error tracking. The `[celery]` extra adds Celery-specific instrumentation. |
| `prometheus_client` | >=0.22.0,<1.0 | Prometheus metrics collection and exposition. Exposes counters, histograms, and gauges via `/metrics`. |

**Dev dependencies:** pytest, pytest-mock, ruff (linter), testcontainers[redis] (integration tests).

---

## 5. Configuration Layer

Configuration comes from two sources: environment variables (`.env`) for infrastructure settings, and a YAML file (`config.yaml`) for exchange credentials and DCA schedules.

### 5.1 Environment Variables (Settings)

**File:** `src/opendrip/config/settings.py`

Uses Pydantic Settings (`BaseSettings`) which reads from a `.env` file and/or OS environment. Environment variables override `.env` values.

| Variable | Default | Purpose |
|---|---|---|
| `REDIS_URL` | `redis://redis:6379/0` | Redis connection string for application state (idempotency keys, direct Redis operations). |
| `REDIS_BROKER_URL` | `""` (defaults to `REDIS_URL`) | Redis connection string for Celery broker and result backend. Set to a different URL to separate broker traffic from application state. |
| `SENTRY_DSN` | `""` (disabled) | Sentry Data Source Name. If non-empty, Sentry error tracking is initialized with 10% trace sampling. |
| `LOG_LEVEL` | `INFO` | Controls structlog filtering. Also passed to Celery workers/beat as `--loglevel`. In `DEBUG` mode, logs render as human-readable console output instead of JSON. |
| `HISTORY_FILE` | `/data/history.jsonl` | Absolute path where execution records are appended. Parent directories are created automatically. |
| `WORKER_CONCURRENCY` | `4` | Number of Celery worker child processes. Each process handles one task at a time (`prefetch_multiplier=1`). |
| `MAX_SLIPPAGE_PERCENT` | `2.0` | Maximum acceptable slippage percentage for fallback (Strategy 2) orders. If the fill price deviates more than this from the quoted price, a warning is logged. |
| `DRY_RUN` | `false` | Simulate buys with live public prices and never send an order. History records get `status: "simulated"` and `dry_run: true`. |
| `HEALTH_CHECK_PORT` | `8080` | Port for the HTTP health check server (`/healthz`). |
| `HEALTH_CHECK_ENABLED` | `True` | Whether to start the health check server. |

**Key decision:** `Settings()` is instantiated at module level in `app.py`, `writer.py`, and `logging.py`. This means the `.env` is read during import. If environment variables change after startup, they won't be picked up until the process restarts.

### 5.2 YAML Config (Exchanges & Schedules)

**File:** `src/opendrip/config/yaml_config.py`

The `load_config()` function:
1. Checks the file exists (raises `FileNotFoundError` if not).
2. Parses with `yaml.safe_load()` — this prevents arbitrary code execution from malicious YAML.
3. Passes the raw dict to `AppConfig(**raw)`, triggering all Pydantic validators.
4. **Cross-reference validation:** iterates all schedules and checks that each schedule's `exchange` field references a key that exists in the `exchanges` dict. Raises `ValueError` if not.

**Key decision:** Validation that a trading pair actually exists on the exchange is deferred to runtime (inside `execute_buy`). This is intentional — markets change, and the config shouldn't need to hit exchange APIs at load time.

### 5.3 Data Models

**File:** `src/opendrip/config/models.py`

#### ExchangeConfig

| Field | Type | Default | Description |
|---|---|---|---|
| `exchange` | `str` | required | CCXT exchange ID (e.g., `"binance"`, `"kraken"`, `"kucoin"`). Must match a class name in the ccxt library. |
| `api_key` | `str` | required | Exchange API key. |
| `api_secret` | `str` | required | Exchange API secret. |
| `passphrase` | `str \| None` | `None` | Required by some exchanges (KuCoin, Coinbase). Passed to CCXT as `"password"`. |
| `sandbox` | `bool` | `False` | If `True`, connects to the exchange's testnet/sandbox environment. |

#### ScheduleConfig

Two mutually exclusive schedule modes. Must set exactly one:

**Mode 1 — Interval:** `every` + `unit`. Examples: every 4 hours, every 3 days, every 2 weeks, every 2 months.

**Mode 2 — Days of week:** `days_of_week`. Examples: `[0, 2, 4]` for Mon/Wed/Fri.

| Field | Type | Default | Description |
|---|---|---|---|
| `exchange` | `str` | required | References a key in the `exchanges` dict. |
| `pair` | `str` | required | Trading pair in `BASE/QUOTE` format (e.g., `"BTC/USDT"`). |
| `amount` | `float` | required | Amount to spend in the quote currency per execution. Must be > 0. |
| `every` | `int \| None` | `None` | Interval count (≥ 1). Required when using interval mode. |
| `unit` | `str \| None` | `None` | Interval unit: `hours`, `days`, `weeks`, or `months`. Required with `every`. |
| `days_of_week` | `list[int] \| None` | `None` | List of weekdays to fire on: 0=Monday, 6=Sunday. Non-empty. |
| `day_of_week` | `int` | `0` | 0=Monday through 6=Sunday. Used when `unit=weeks`. |
| `day_of_month` | `int` | `1` | 1-31. Used when `unit=months`. Months that don't have the specified day are simply skipped. |
| `start_date` | `date \| None` | `None` | Reference date for interval math (see §6.4). Also gates execution — schedule is skipped until this date. |

#### AppConfig

Top-level container:
- `buy_time: str | None` — Global buy time in `HH:MM` (UTC). All non-hourly schedules execute at this time. **Auto-assigned randomly if omitted** (see §5.5).
- `exchanges: dict[str, ExchangeConfig]` — keyed by a user-chosen name (e.g., `"my-binance"`).
- `schedules: dict[str, ScheduleConfig]` — keyed by a user-chosen name (e.g., `"weekly-btc"`).

### 5.4 Validation Rules

Validators run at model instantiation via Pydantic `@field_validator` and `@model_validator` decorators:

**ScheduleConfig field validators:**

| Field | Rule | Error |
|---|---|---|
| `amount` | Must be > 0 | `"amount must be greater than 0"` |
| `every` | If set, must be ≥ 1 | `"every must be >= 1"` |
| `unit` | If set, must be in `{"hours", "days", "weeks", "months"}` | `"unit must be one of {…}"` |
| `days_of_week` | If set, list must be non-empty; each element 0–6 | `"must not be empty"` / `"must be between 0 and 6"` |
| `day_of_week` | 0 <= v <= 6 | `"day_of_week must be between 0 (Monday) and 6 (Sunday)"` |
| `day_of_month` | 1 <= v <= 31 | `"day_of_month must be between 1 and 31 (months without that day are skipped)"` |

**ScheduleConfig model validator (mutual exclusivity):**
- Must set exactly one of: (`every` + `unit`) or `days_of_week`.
- `every` and `unit` must always be set together.

**AppConfig field validator:**

| Field | Rule |
|---|---|
| `buy_time` | If provided, must be `HH:MM` with 0 <= hour <= 23, 0 <= minute <= 59. If omitted, auto-assigned (see §5.5). |

**What is NOT validated at config time:**
- Whether the exchange ID exists in CCXT (validated at connection time).
- Whether the trading pair exists on the exchange (validated at task execution time).
- Whether the amount meets the exchange's minimum order size (validated at task execution time).
- Whether the API key/secret are valid (discovered at first API call).

### 5.5 Global Buy Time

`buy_time` is a single `HH:MM` (UTC) value on `AppConfig` that controls when all non-hourly buys execute. It is **per-user** — each user's `config.yaml` has their own value. In the future SaaS version, it will be stored per-user in the database.

**Why a global time instead of per-schedule:** Simplicity of configuration. A user doesn't need to coordinate multiple schedules — they set one time and all their buys happen then.

**For sub-daily intervals (`unit=hours`):** Only the minute component of `buy_time` is used. The hour component anchors which hours fire (see §6.4).

**Auto-assignment:** If `buy_time` is omitted from config, `AppConfig.assign_buy_time()` (a Pydantic `model_validator(mode='after')`) assigns a random `HH:MM` uniformly distributed across the 24-hour day. This spreads users across the full day, avoiding thundering-herd clustering on exchange APIs.

**Scale math (Binance, 1 weight per buy, 30% of users on Binance):**

| Users | Distribution | Buys/min | IP budget used |
|---|---|---|---|
| 100k | Uniform (random times) | 21/min | 1.7% |
| 1M | Uniform (random times) | 208/min | 17% |
| 10M | Uniform (random times) | 2,083/min | 2× budget — needs 2 IPs |

A single server IP handles up to ~5M users comfortably. Beyond that, horizontal scaling (multiple IPs) is the solution — no code changes needed.

---

## 6. Scheduling Layer

### 6.1 Celery App Configuration

**File:** `src/opendrip/scheduling/app.py`

The Celery app is created as a module-level singleton named `"opendrip"`. Both broker and backend point to `settings.redis_broker_url` (defaults to `settings.redis_url` if not set separately). Task routing is configured via `task_routes` — the `dispatch_schedules` task is routed to the `dispatcher` queue.

**Configuration values and why each was chosen:**

| Setting | Value | Reason |
|---|---|---|
| `task_serializer` | `"json"` | Interoperable, human-readable, no pickle security risk. |
| `result_serializer` | `"json"` | Matches task serializer. |
| `accept_content` | `["json"]` | Rejects non-JSON payloads (security). |
| `timezone` | `"UTC"` | All times are UTC. Avoids DST confusion. |
| `enable_utc` | `True` | Ensures Celery internally uses UTC. |
| `worker_prefetch_multiplier` | `1` | Each worker process fetches only 1 task at a time. This prevents a single worker from hoarding tasks and ensures fair distribution. Critical for buy operations that shouldn't overlap. |
| `worker_max_memory_per_child` | `524288` (512MB) | Child processes are recycled when RSS exceeds 512MB. Memory-based recycling auto-scales with load: workers that handle the same few exchanges stay alive (preserving the exchange cache); workers that accumulate many unique exchange instances recycle when memory warrants it. No tuning needed from 10k to 1M users. |
| `worker_concurrency` | From `settings` | Defaults to 4. Controls how many parallel worker processes exist. |
| `task_acks_late` | `True` | Tasks are acknowledged **after** completion, not when received. If a worker crashes mid-task, the task is re-queued by Redis. |
| `task_reject_on_worker_lost` | `True` | If a worker process is killed (OOM, SIGKILL), the task is rejected and re-queued rather than silently lost. |
| `result_expires` | `3600` | Task results (the return dict) are kept in Redis for 1 hour, then auto-deleted. This is just for debugging — no code reads results from the backend. |

### 6.2 Worker Init & Health Check Signals

**File:** `src/opendrip/scheduling/app.py`

Two Celery signals ensure proper initialization regardless of how the worker is started (via `python -m opendrip worker` or directly via `celery -A ...`):

- **`@worker_init.connect` (`on_worker_init`):** Called when a worker process initializes. Calls `setup_logging()` to configure structlog and initializes Sentry if `SENTRY_DSN` is set. This solves the problem of workers bypassing `__main__.py` — even if started directly via `celery`, they still get structured logging and Sentry.

- **`@worker_ready.connect` (`on_worker_ready`):** Called when a worker is fully ready to accept tasks. Starts the health check HTTP server on the configured port if `HEALTH_CHECK_ENABLED` is `True`.

### 6.3 Beat Scheduler & Dispatcher

**File:** `src/opendrip/scheduling/beat.py`

Beat owns a single static entry (`BEAT_SCHEDULE`) — a `dispatch_schedules` task that fires every 60 seconds. This is the **only** Beat entry, regardless of how many schedules are configured.

```python
BEAT_SCHEDULE = {
    "dispatcher": {
        "task": "opendrip.scheduling.tasks.dispatch_schedules",
        "schedule": 60.0,
    }
}
```

**Key design decision:** Beat never needs to be restarted when schedules change. Because the schedule list is evaluated dynamically each minute inside `dispatch_schedules`, adding or editing a schedule in `config.yaml` takes effect immediately — the next dispatcher tick will pick it up via config hot-reload (see §7.1).

The `dispatch_schedules` task (in `tasks.py`) runs every minute on the `dispatcher` queue:
1. Loads config (hot-reloaded if file changed).
2. Iterates all schedules, calls `should_fire(schedule, now, config.buy_time)`.
3. For each matching schedule, calls `execute_buy.apply_async(args=[user_id, name, scheduled_at], queue=f"buys.{exchange_name}")`.

Tasks are routed to per-exchange queues (`buys.binance`, `buys.kraken`, etc.) so buy task backlogs on one exchange can't starve the dispatcher or other exchanges.

### 6.4 Schedule Firing Logic (should_fire)

**File:** `src/opendrip/scheduling/beat.py`

`should_fire(schedule, now, buy_time)` returns `True` if the schedule should fire in the current minute. It uses `buy_time` (from `AppConfig`) to determine what time to fire.

All day/week/month calculations use a **reference date** (`ref`): `schedule.start_date` if set, else `date(2024, 1, 1)` (a Monday). For `every=1` with any unit, `x % 1 == 0` is always true, so the reference is irrelevant.

| Mode | Condition |
|---|---|
| `days_of_week` | `hour == buy_hour AND minute == buy_minute AND weekday in days_of_week` |
| `unit=hours` | `minute == buy_minute AND (hour - buy_hour) % every == 0` |
| `unit=days` | `hour+minute match AND (today - ref).days % every == 0` |
| `unit=weeks` | `hour+minute match AND weekday == day_of_week AND ((today - ref).days // 7) % every == 0` |
| `unit=months` | `hour+minute match AND day == day_of_month AND ((year - ref.year)*12 + (month - ref.month)) % every == 0` |

**Hours behavior note:** For `unit=hours`, `buy_hour` anchors which hours fire. For `every=4` and `buy_hour=9`: fires at hours where `(hour - 9) % 4 == 0`, i.e., 1, 5, 9, 13, 17, 21. For non-divisors of 24 (e.g., every 5h), the overnight gap may be longer than the intra-day interval — this is documented behavior.

**Day-of-week convention:** Throughout the codebase, 0=Monday through 6=Sunday (Python's `weekday()` convention). No conversion is needed — the config and `datetime.weekday()` use the same convention.

---

## 7. Task Execution Layer

**File:** `src/opendrip/scheduling/tasks.py`

The `execute_buy` task is the core business logic. It is a Celery task decorated with retry configuration.

### Task Decorator Configuration

```python
@celery_app.task(
    bind=True,           # Gives access to self (Task instance) for retries
    max_retries=3,       # Up to 3 retry attempts
    default_retry_delay=60,   # 60 seconds before first retry
    retry_backoff=True,       # Exponential backoff: ~60s, ~120s, ~240s
    retry_backoff_max=600,    # Never wait more than 10 minutes between retries
    retry_jitter=True,        # Add randomness to prevent thundering herd
    acks_late=True,           # Ack after completion (redundant with app-level, but explicit)
)
```

### 7.1 Config Hot-Reload

The `_get_config()` function caches the parsed config in a module-level global `_config`. It also stores the file's `st_mtime` (last modification timestamp). On each call:

- If `_config` is `None` (first call), it loads from `config.yaml`.
- If the file's mtime has changed since last load, it reloads.
- If the file hasn't changed, it returns the cached config.

**Key decision:** This allows you to edit `config.yaml` without restarting workers. The next task execution will pick up the new config. However, this only affects workers — Beat needs a restart to pick up new schedules (since it builds the beat_schedule once at startup).

### 7.2 Redis Connection

`_get_redis()` creates a single Redis connection per worker process, lazily initialized on first use. The connection is separate from Celery's internal Redis connections. It uses `decode_responses=True` so all values are returned as strings, not bytes.

### 7.3 Idempotency System

**Purpose:** Prevent the same buy from executing twice. This can happen if:
- Celery delivers the same task twice (at-least-once delivery).
- Beat fires overlapping dispatches.
- A task is retried and the original also completes.

**Rule:** missing a buy is better than buying twice.

**How it works:** each slot has three Redis keys, `slot:{user_id}:{schedule_name}:{time_slot}:{claim|submitting|done}`. The time slot is the hour (`2026-03-26T14`) for `unit=hours` and the day (`2026-03-26`) for all other modes.

| Key | Set | Removed | Meaning |
|---|---|---|---|
| `claim` | At the start (`SET NX`) | At the end of an attempt, or after 180 seconds | One worker at a time |
| `submitting` | Right before the request that creates the order (`SET NX`) | Only if the exchange definitely refused the order. Expires with `done`, but never before 24 hours | An order may exist |
| `done` | After a confirmed order | Expires around the next slot | The buy is complete |

A run that finds `done` skips the slot. A run that finds `submitting` without `done` never places an order: it only looks up the one that was sent.

**Lost responses:** a timeout does not tell whether the order was accepted. Every order therefore carries a client order ID derived from the slot (`crypto/client_order_id.py`), and the task uses it to look the order up. If it is found, the buy is recorded as a success. If not, it is recorded as failed with "Order status unknown, check the exchange", and is not retried. Lookups work on Binance, Bybit, Coinbase, Kraken, KuCoin and OKX.

The client order ID alone would not prevent a second buy: most exchanges only require it to be unique among open orders, and market orders fill at once.

### 7.4 Start Date Gating

If `schedule.start_date` is set, the task compares today's UTC date against it. If today is before the start date, the task returns `{"status": "skipped"}` without recording to history or touching the slot keys (see 7.3).

### 7.5 Pre-Order Validation

Before placing an order, the task performs two checks:

1. **Trading pair exists:** Checks `exchange.markets.get(schedule.pair)`. Markets data is cached and refreshed every 24 hours (see 8.1). If the pair doesn't exist, the buy fails.

2. **Minimum order size:** Gets `limits.cost.min` from the market info. If the configured `amount` is below the exchange's minimum, the buy fails. This prevents wasted API calls that would be rejected by the exchange anyway.

**No balance pre-check.** A balance fetch costs 10 weight on Binance (vs. 1 for the order itself), and the result can change between check and order placement anyway. Insufficient funds are handled by the `ccxt.InsufficientFunds` exception caught in the error handler, which provides the same failure recording without the extra API call. This keeps the per-buy cost at 1 weight, which is essential for operating within exchange IP rate limits at scale (see §5.5 scale math).

### 7.6 Order Placement

Calls `place_market_buy()` from the crypto layer (see 8.3), which sets the `submitting` key right before sending the order (see 7.3). The `max_slippage_percent` is read from `Settings()`. On success, the order dict from CCXT is captured and recorded, including any `slippage_pct` field added by the slippage detection system.

### 7.7 Error Handling & Retry Strategy

The task has a tiered error handling system:

| Exception | While preparing the order | While sending it |
|---|---|---|
| `RateLimitExceeded` | Retried | Retried (definite refusal) |
| `InvalidNonce` | Retried | Retried (definite refusal) |
| Other `NetworkError`, including `RequestTimeout` and `ExchangeNotAvailable` | Retried | Looked up, never retried |
| `SoftTimeLimitExceeded` | Retried | Looked up, never retried |
| `InsufficientFunds` | Skipped, no retry | Skipped, no retry |
| `AuthenticationError`, `InvalidOrder` | Failed, no retry | Failed, no retry |
| Other `ExchangeError` or `BaseError` | Failed, no retry | Looked up, never retried |
| Any other `Exception` | Retried | Looked up, never retried |

Only the errors listed as refusals prove that no order exists. ccxt reports some unknown outcomes with classes that look like refusals, so messages mentioning a timeout or a duplicate order are looked up too.

**Retry timing:** up to 3 retries. Rate limits wait 5, 10 and 10 minutes, everything else 60 seconds.

### 7.8 Execution Recording

Every task outcome is recorded via `_record_execution()`, which calls `append_execution()` from the history layer. The record includes:

| Field | Source | Notes |
|---|---|---|
| `schedule` | Task argument | Schedule name (e.g., `"weekly-btc"`) |
| `exchange` | Config | Exchange name (e.g., `"my-binance"`) |
| `pair` | Config | Trading pair (e.g., `"BTC/USDT"`) |
| `amount_fiat` | Config | Configured amount in quote currency |
| `amount_crypto` | Order response | `order["filled"]` — actual amount of base currency received |
| `price` | Order response | `order["average"]` — volume-weighted average price |
| `fee_amount` | Order response | `order["fee"]["cost"]` — fee charged by exchange |
| `fee_percentage` | Calculated | `(fee_amount / order["cost"]) * 100`, guarded against division by zero and missing/zero cost |
| `fee_currency` | Order response | `order["fee"]["currency"]` — usually the quote currency |
| `slippage_pct` | Order response | Slippage percentage from fallback (Strategy 2) orders. `None` for cost-based (Strategy 1) orders or on failure. |
| `status` | Task logic | `"success"`, `"failed"`, `"retrying"`, or `"skipped"` |
| `error` | Exception message | `None` on success |
| `order_id` | Order response | Exchange-assigned order ID |
| `executed_at` | Task | ISO 8601 UTC timestamp |

---

## 8. Crypto Layer

### 8.1 Exchange Connection & Caching

**File:** `src/opendrip/crypto/exchange.py`

#### Cache Design

Market data (trading pairs, limits, precision rules) is cached in **Redis**, shared across all worker processes. The cache key is `markets:{exchange_name}:{live|sandbox}` — at most ~220 entries (110 exchange types × 2 modes). TTL is 24 hours (`MARKETS_RELOAD_INTERVAL = 86400`), enforced by Redis `SETEX`.

Each call to `create_exchange()` returns a **fresh authenticated instance** scoped to the calling task. Credentials are never stored beyond the task execution. The `exchange.markets` attribute is populated from the Redis cache, bypassing `load_markets()` on the authenticated instance.

#### Markets Reload

Market data is loaded by a **credential-free temporary instance** (`exchange_class({"enableRateLimit": True})`). This means the public markets endpoint is called without exposing any user credentials. The result is serialized as JSON and stored in Redis with a 24h TTL. The next process to need market data after TTL expiry calls `load_markets()` again and refreshes the cache.

**Cache staleness:** `time.time()` (wall clock) is used as the baseline via Redis TTL — immune to worker recycle and process restart, unlike `time.monotonic()` which resets per-process.

#### Exchange Creation Flow

1. Look up the exchange class in CCXT via `getattr(ccxt, exchange_name)`. Raise `ValueError` if not found.
2. Create a fresh authenticated instance with `apiKey`, `secret`, `enableRateLimit: True`.
3. If `passphrase` is provided, add `"password": passphrase`.
4. If `sandbox` is True, call `exchange.set_sandbox_mode(True)`.
5. Fetch market data from Redis cache via `_get_markets()`. If cache miss or TTL expired, call `load_markets()` on a credential-free temp instance, store result in Redis, return it.
6. Inject into `exchange.markets` — no network call on the authenticated instance.
7. Return the exchange instance (not stored, scoped to caller).

#### Rate Limiting

`enableRateLimit: True` tells CCXT to automatically respect each exchange's rate limits within a single instance. CCXT will sleep between successive calls on the same instance based on the exchange's documented `rateLimit` value.

**Cross-user rate limiting** is handled by architecture rather than code: each user is assigned a random `buy_time` at config creation (see §5.5), spreading requests uniformly across the 24-hour day. This eliminates thundering-herd clustering without any runtime coordination overhead. At the scale where multiple IPs are needed, the solution is horizontal scaling — not a shared rate-limiter.

### 8.2 Balance Fetching

`get_balance(exchange, currency)` calls `exchange.fetch_balance()` and extracts the `free`, `used`, and `total` amounts for the requested currency. If the currency isn't in the response (e.g., user has no USDT), all values default to 0.

### 8.3 Market Buy Logic

**File:** `src/opendrip/crypto/order.py`

`place_market_buy()` implements a **two-strategy approach**:

#### Strategy 1: Cost-Based Order (Preferred)

If the exchange supports `createMarketBuyOrderWithCost` (checked via `exchange.has`), the function calls `exchange.create_market_buy_order_with_cost(pair, fiat_amount)`. This tells the exchange "buy me X dollars worth of BTC" — the exchange handles the price lookup and amount conversion atomically.

**Why this is preferred:** No race condition between price lookup and order placement. The exchange resolves the current price and fills the order in one step.

#### Strategy 2: Manual Conversion (Fallback)

If cost-based orders aren't supported:
1. Fetch current ticker: `exchange.fetch_ticker(pair)`.
2. Get last price: `ticker["last"]`.
3. Validate price is not None and > 0.
4. Calculate base amount: `fiat_amount / current_price`.
5. Normalize precision: `exchange.amount_to_precision(pair, base_amount)` — each exchange has different decimal precision rules.
6. Place order: `exchange.create_market_buy_order(pair, base_amount)`.
7. Post-fill slippage detection (see 8.4).

#### Pre-Order Validation

Before either strategy:
1. Verify the pair exists in `exchange.markets`.
2. Check `limits.cost.min` — if the fiat amount is below the exchange's minimum order size, raise `ValueError`.

### 8.4 Slippage Detection

**File:** `src/opendrip/crypto/order.py`

After a Strategy 2 (fallback) order fills, the function compares the actual fill price (`order["average"]`) against the quoted price (`ticker["last"]`):

1. Calculates `slippage_pct = abs(fill_price - current_price) / current_price * 100`.
2. Attaches `slippage_pct` to the returned order dict (always, for history recording).
3. If `slippage_pct > max_slippage_percent` (default 2.0%), logs a structured warning with `expected_price`, `actual_price`, `slippage_pct`, and `max_slippage_pct`.

The order is NOT cancelled or rolled back — it already filled. The warning enables alerting via Sentry or log aggregation. The `slippage_pct` is recorded in the execution history for audit purposes.

Strategy 1 (cost-based) orders do not have slippage detection because the exchange handles everything atomically.

---

## 9. Health Check Layer

**File:** `src/opendrip/health.py`

A lightweight HTTP health check server using Python's built-in `http.server` module (`ThreadingHTTPServer`). Runs in a daemon thread to avoid interfering with Celery's event loop. Each request is handled in its own thread, so a slow Redis ping on one request does not block subsequent health checks.

### Endpoints

**`GET /healthz`** — Returns JSON with Redis connectivity status.

- **200 OK:** `{"status": "healthy", "checks": {"redis": "ok"}}` (also includes `"redis_broker": "ok"` if broker URL differs from state URL)
- **503 Service Unavailable:** `{"status": "unhealthy", "checks": {"redis": "<error message>"}}`
- **404 Not Found:** For any other path.

**`GET /metrics`** — Returns Prometheus metrics in text exposition format. Includes all `opendrip_*` metrics (see §16.18) plus default Python process metrics from `prometheus_client`.

Redis connections are cached in a dict keyed by URL (`_redis_clients`). Access is protected by a `threading.Lock` with double-checked locking to avoid connection leaks under concurrent requests. Connections are removed from cache on failure and recreated on the next request.

### How It Starts

- **Workers:** Started via `@worker_ready.connect` signal in `app.py`. Runs in each worker's main process.
- **Beat:** Started in `_start_beat()` in `__main__.py`, before `Beat().run()` is called. Beat runs in-process, so the daemon thread persists.

### Docker Integration

Both worker and beat services in `docker-compose.yml` have health checks:
```yaml
healthcheck:
  test: ["CMD", "python", "-c", "import urllib.request; urllib.request.urlopen('http://localhost:8080/healthz')"]
  interval: 30s
  timeout: 5s
  retries: 3
```

Uses Python's `urllib` since `curl` is not available in `python:3.14-slim`.

---

## 10. History Layer

**File:** `src/opendrip/history/writer.py`

### Write Path

`append_execution(record)`:
1. Adds a `logged_at` UTC ISO timestamp to the record.
2. Ensures the parent directory exists (`mkdir -p` equivalent).
3. Serializes the record to JSON (one line per record — JSONL format).
4. Opens the file in append mode.
5. Acquires an exclusive file lock via `fcntl.flock(f, LOCK_EX)`.
6. Writes the line and flushes.
7. Releases the lock in a `finally` block.

**Why file locking:** Celery workers use the prefork model — multiple OS processes writing to the same file simultaneously. Without locking, lines could interleave and corrupt the JSON. `fcntl.flock()` provides OS-level mutual exclusion.

**Platform note:** `fcntl` is Unix/Linux only. This code will not work on Windows. Since the deployment target is Docker (Linux), this is acceptable.

### Read Path

`read_history(limit=50)`:
1. Returns `[]` if the file doesn't exist.
2. Reads all lines from the file.
3. Parses each non-empty line as JSON.
4. Returns the last `limit` records in **reverse chronological order** (most recent first).

**Known limitation:** This reads the entire file into memory. For a long-running system with tens of thousands of records, this could be slow and memory-intensive. For the core engine, this is acceptable — the SaaS version will use a database.

---

## 11. Logging & Monitoring

**File:** `src/opendrip/logging.py`

### Structured Logging

Uses `structlog` with the following processor pipeline:

1. **`merge_contextvars`** — Merges thread-local context variables (allows `structlog.contextvars.bind_contextvars()` to inject fields into all log lines within a scope).
2. **`add_log_level`** — Adds the `level` field (info, warning, error, etc.).
3. **`TimeStamper(fmt="iso")`** — Adds ISO 8601 timestamp.
4. **Renderer** — In `DEBUG` mode: `ConsoleRenderer` (colored, human-readable). In all other modes: `JSONRenderer` (machine-parseable, suitable for log aggregation tools like ELK, Datadog, etc.).

### Sentry Integration

If `SENTRY_DSN` is set, Sentry is initialized in two places:
- **Beat:** In `__main__.py` `main()`, before starting beat.
- **Workers:** Via the `@worker_init.connect` signal in `app.py`, ensuring Sentry is initialized regardless of how the worker is started.

Configuration: `traces_sample_rate=0.1` — 10% of transactions are traced for performance monitoring. The `[celery]` extra in `sentry-sdk` automatically instruments Celery tasks, capturing errors, retries, and task metadata.

### Logging Patterns in the Code

The task uses `logger.bind(schedule=schedule_name, task_id=self.request.id)` to create a contextualized logger. Every log line from that task automatically includes the schedule name and task ID, making it easy to filter logs for a specific schedule or trace a single task execution.

Log events follow a structured naming convention:
- `execute_buy_started` — task begins
- `config_loaded` — config was (re)loaded
- `start_date_not_reached` — schedule skipped due to future start date
- `idempotency_skip` — duplicate prevented
- `pair_not_found` — trading pair doesn't exist on exchange
- `below_min_order` — amount below exchange minimum
- `insufficient_balance` — not enough quote currency
- `placing_cost_order` — Strategy 1 order being placed
- `placing_manual_conversion_order` — Strategy 2 order being placed
- `slippage_exceeded` — fill price deviated beyond threshold (Strategy 2 only)
- `order_placed` — order successfully placed
- `transient_error_retrying` — retrying after network/rate limit error
- `max_retries_exceeded` — all retries exhausted
- `insufficient_funds` — exchange rejected due to funds
- `authentication_failed` — invalid API credentials
- `exchange_error` — generic exchange error
- `unexpected_error` — unhandled exception
- `health_server_started` — health check HTTP server started

---

## 12. Entry Point

**File:** `src/opendrip/__main__.py`

Invoked as `python -m opendrip <command>`. The `main()` function:

1. Calls `setup_logging()` to configure structlog.
2. Loads `Settings()` from `.env` / environment.
3. If `SENTRY_DSN` is set, initializes Sentry.
4. Routes based on `sys.argv[1]`:

### `beat` Command

Calls `_start_beat()`, which:
1. Loads config from `config.yaml`.
2. Builds the beat schedule (all schedule configs into crontab entries).
3. Sets `celery_app.conf.beat_schedule`.
4. Starts the health check server if enabled.
5. Starts Beat **in-process** via `celery_app.Beat(...).run()`.

**Key decision:** Beat runs in-process (not as a subprocess) because the beat schedule was set on the app object in Python memory. If Beat ran as a separate process, it wouldn't have access to the schedule we configured. The `schedule="/data/celerybeat-schedule"` parameter tells Beat where to persist its state (last-run timestamps).

### `worker` Command

Uses `os.execvp()` to replace the current process with the Celery worker CLI:
```
celery -A opendrip.scheduling.app worker --loglevel=<level> --concurrency=<N> -Q dispatcher,buys.binance,...
```

The queue list is auto-derived from `config.yaml` — `_derive_queues()` reads the config, collects unique exchange names, and builds `dispatcher,buys.<exchange1>,buys.<exchange2>,...`. If config loading fails, falls back to `dispatcher,celery`. An optional `--queues` CLI flag allows manual override.

**Key decision:** `execvp` replaces the process entirely (no parent process left behind). This is cleaner than `subprocess.Popen` and ensures signal handling works correctly (SIGTERM goes directly to the Celery worker). Since `execvp` replaces the process, `setup_logging()` and Sentry init from `main()` are discarded — but the `@worker_init.connect` signal in `app.py` re-initializes them inside the Celery worker process.

### Default (help)

Prints usage instructions.

---

## 13. Docker & Deployment

### Dockerfile

- **`python:3.14-slim`** — minimal image, no unnecessary packages.
- **Non-root user** (`appuser`) — security best practice.
- **`/data` directory** — created with correct ownership for history file and beat schedule.
- **Default CMD** — `python -m opendrip worker`. Overridden per-service in docker-compose.yml.

### docker-compose.yml

Three services:

#### `redis`
- Image: `redis:7-alpine` (lightweight).
- Health check: `redis-cli ping` every 5s. Workers/beat won't start until Redis is healthy.
- No port mapping — only accessible within the Docker network.

#### `worker`
- Builds from Dockerfile.
- Command: `python -m opendrip worker`.
- Mounts `config.yaml` as read-only.
- Uses `history_data` named volume for persistent history.
- Depends on Redis health check.
- Health check: HTTP GET to `/healthz` every 30s.

#### `beat`
- Builds from same Dockerfile.
- Command: `python -m opendrip beat` (goes through `__main__.py`).
- Mounts `config.yaml` as read-only.
- Uses `beat_data` named volume for Beat scheduler state persistence.
- Depends on Redis health check.
- Health check: HTTP GET to `/healthz` every 30s.

### Named Volumes

| Volume | Mount Point | Purpose |
|---|---|---|
| `history_data` | `/data` (worker) | Persists `history.jsonl` across container restarts. |
| `beat_data` | `/data` (beat) | Persists `celerybeat-schedule` (Beat's last-run state). |

---

## 14. Test Suite

**103 tests** across 9 test files. 96 unit tests using mocks + 7 integration tests using real Redis via testcontainers.

### Test Infrastructure

**`tests/conftest.py`** provides two shared fixtures:

1. **`sample_config`** — A raw dict matching the YAML config structure. One Binance exchange (sandbox) + one daily BTC schedule.

2. **`mock_exchange`** — A `MagicMock` mimicking a CCXT exchange object with BTC/USDT market, cost-based ordering, and 1000 USDT balance.

### Test Coverage Summary

#### `test_yaml_config.py` (18 tests)
- Valid config loads successfully.
- Missing file raises `FileNotFoundError`.
- Invalid exchange reference raises `ValueError`.
- Invalid unit raises exception.
- Invalid day_of_month (32) raises exception.
- Valid day_of_month values 29, 30, 31 are accepted.
- Mutual exclusivity: must have `every`+`unit` or `days_of_week`.
- Cannot set both `every` and `days_of_week`.
- `every` requires `unit` and vice versa.
- `every` must be positive.
- `days_of_week` empty list rejected.
- `days_of_week` invalid day rejected.
- Valid `days_of_week`.
- `buy_time` auto-assigned when omitted.
- Explicit `buy_time` preserved.
- Invalid `buy_time` rejected.
- `is_sub_daily` property for hours/days/days_of_week.

#### `test_exchange.py` (8 tests)
- Invalid exchange name raises `ValueError`.
- Valid exchange is created with correct CCXT config.
- Sandbox mode calls `set_sandbox_mode(True)`.
- Passphrase is passed as `"password"` in CCXT config.
- Cache isolation: two different API keys produce separate instances.
- Cache reuse: same API key returns the cached instance.
- Balance fetching returns correct values.
- Missing currency returns zeros.

#### `test_order.py` (7 tests)
- Cost-based order (Strategy 1) is used when supported.
- Manual fallback (Strategy 2) is used when cost-based is unavailable.
- Invalid pair raises `ValueError`.
- Amount below minimum raises `ValueError`.
- Invalid price (None) raises `ValueError`.
- Slippage warning logged when fill price exceeds threshold (5.25% vs 2.0% tolerance).
- No slippage warning when fill price is within tolerance (0.24% vs 2.0% tolerance).

#### `test_health.py` (4 tests)
- Returns 200 with healthy status when Redis is reachable.
- Returns 503 with unhealthy status when Redis is down.
- `/metrics` returns 200 with Prometheus output.
- Returns 404 for non-`/healthz` paths.

#### `test_writer.py` (6 tests)
- Append adds `logged_at` timestamp.
- Multiple appends create multiple JSONL lines.
- Empty history returns `[]`.
- Read returns records in reverse order.
- Read respects `limit` parameter.
- Parent directories are created automatically.

#### `test_beat.py` (22 tests)
- Beat schedule has single dispatcher entry.
- Dispatcher points to correct task.
- Hourly fires at correct minute, not at wrong minute.
- Every 4 hours fires at correct/incorrect hours.
- Daily fires at correct time, not at wrong hour/minute.
- Every 3 days fires on correct/incorrect days, with custom start_date.
- Weekly fires on correct weekday, not wrong day, not wrong time.
- Biweekly (every=2 weeks) fires on correct weeks.
- Monthly fires on correct day, not wrong day/time.
- Every 2 months fires correctly.
- Days of week fires on listed days, not unlisted, not wrong time.
- Unknown unit returns false.

#### `test_tasks.py` (25 tests)
- Success path: order placed, history recorded.
- Schedule not found: skipped.
- Auth error: failed, idempotency key deleted.
- Before start date: skipped.
- On start date: executes normally.
- Idempotency skip: different task ID skips.
- Idempotency key kept on success.
- Max retries exceeded: failed, history recorded.
- Idempotency allows retry with same task ID.
- Missing cost in order: no crash, fee_percentage is None.
- Zero cost in order: no crash, fee_percentage is None.
- Dispatch enqueues matching schedules via `apply_async` to per-exchange queue.
- Dispatch skips non-matching schedules.
- Dispatch fires multiple schedules.
- Dispatch handles empty config.
- History records include user_id.
- Idempotency keys namespaced by user.
- Sub-daily TTL for hourly intervals.
- Circuit breaker: skips when open, opens after threshold, resets after success, half-open after timeout.
- Auth errors don't trip circuit.

#### Integration Tests (7 tests, marked `@pytest.mark.integration`)

**`test_idempotency_redis.py`** (5 tests) — real Redis via testcontainers:
- SET NX succeeds first time, fails second time.
- TTL expiry allows re-execution.
- Different users get different keys.
- Delete releases key.

**`test_health_integration.py`** (2 tests):
- Health returns 200 with real Redis.
- Health returns 503 with unreachable Redis URL.

---

## 15. Known Limitations & Future Considerations

### Current Limitations (by design for the core engine)

1. **Single-process Beat.** No high availability. If Beat crashes, no schedules fire until it restarts. Docker's `restart: unless-stopped` mitigates this.

2. **JSONL history grows unbounded.** No rotation or cleanup. The SaaS version will use a database.

3. **`fcntl` is Unix-only.** History writer won't work on Windows. Deployment is Docker (Linux), so this is fine.

4. **`read_history()` loads entire file.** For very large history files, this is slow. Fine for the core engine.

5. **Balance check is best-effort.** Balance can change between check and order placement. The exchange's own `InsufficientFunds` error is the true guard. Documented with an inline comment in `tasks.py`.

6. ~~**Beat schedule is static.**~~ — Fixed. Dispatcher pattern replaces static Beat entries. Beat now owns a single `dispatcher` task that fires every minute, reads config, and enqueues `execute_buy` for matching schedules. No Beat restart needed when config changes. (`beat.py`, `tasks.py`)

7. ~~**`config.yaml` path is always relative to CWD.**~~ — Fixed. `Settings.config_path` (env `OPENDRIP_CONFIG_PATH`, default `"config.yaml"`) is now used by `_get_config()`. Set an absolute path via env var for non-Docker deployments. (`config/settings.py`, `scheduling/tasks.py`)

### Resolved Limitations (previously listed, now fixed)

- ~~No health check endpoint~~ — Workers and Beat now expose `GET /healthz` via a lightweight HTTP server started through Celery signals and `_start_beat()`.
- ~~Docker worker bypasses `__main__.py`~~ — Celery signals in `app.py` (`worker_init`, `worker_ready`) now ensure structured logging, Sentry, and health checks are initialized regardless of how the worker is started. Docker-compose also updated to use `python -m opendrip worker`.
- ~~Price slippage on fallback orders~~ — Strategy 2 orders now include post-fill slippage detection with configurable threshold (`MAX_SLIPPAGE_PERCENT`). Slippage percentage is logged and recorded in execution history.
- ~~`day_of_month` capped at 28~~ — Now accepts 1-31. Months without the specified day are skipped by Celery's crontab.
- ~~`read_history()` crashes on malformed JSON~~ — Each line is now parsed inside a `try/except json.JSONDecodeError`. Malformed lines (e.g., from a mid-write crash) are logged as a warning and skipped; the rest of the history is unaffected. (`writer.py`)
- ~~`fee_percentage` is `None` when fee is 0.0~~ — Fixed `if fee_amount` → `if fee_amount is not None` so zero-fee trades record `0.0` instead of `null`. (`tasks.py`)
- ~~`amount_to_precision()` can round to zero with no error~~ — Strategy 2 now raises a clear `ValueError` if precision rounding produces `<= 0`, instead of forwarding an amount of `0` to the exchange. (`order.py`)
- ~~Strategy 2 uses `ticker["last"]` instead of ask price~~ — Now uses `ticker.get("ask") or ticker.get("last")` for amount calculation and slippage baseline, which is economically correct for buy orders. (`order.py`)
- ~~Exchange cache key uses truncated 12-char hash~~ — Full 64-char SHA256 digest used as cache key, eliminating collision risk at scale. (`exchange.py`)
- ~~Health check creates new Redis connection per request~~ — Connections are cached in a dict keyed by URL (`_redis_clients`); reset on failure and re-created on next request. (`health.py`)
- ~~`worker_max_tasks_per_child=100` causes market reload storms~~ — Replaced with `worker_max_memory_per_child=524288` (512MB). Workers now recycle based on actual memory pressure rather than an arbitrary task count, preserving the exchange cache across high-volume bursts. (`app.py`)
- ~~Beat schedule is static~~ — Dispatcher pattern: single `dispatcher` task fires every 60s, reads config, enqueues `execute_buy` for matching schedules. No Beat restart needed. (`beat.py`, `tasks.py`)
- ~~config.yaml path relative to CWD~~ — `Settings.config_path` (env `OPENDRIP_CONFIG_PATH`) used by `_get_config()`. (`settings.py`, `tasks.py`)
- ~~Idempotency key uses wall clock~~ — `dispatch_schedules` passes `scheduled_at` ISO string to `execute_buy`; `_idempotency_key` uses it instead of `datetime.now()`. (`tasks.py`)
- ~~Biweekly race condition~~ — Eliminated entirely. Biweekly replaced by `every: 2, unit: weeks` using pure `should_fire()` math. No Redis state needed. (`tasks.py`, `beat.py`)
- ~~No task timeout~~ — `time_limit=600`, `soft_time_limit=540` with `SoftTimeLimitExceeded` handler. (`tasks.py`)
- ~~Config reload not thread-safe~~ — `threading.RLock` wraps the reload check. (`tasks.py`)
- ~~Result backend overhead~~ — `result_expires` reduced from 3600s to 300s. (`app.py`)
- ~~Rate-limit-aware retry backoff~~ — `RateLimitExceeded` backs off 300s/600s/600s; network errors keep 60s exponential. (`tasks.py`)
- ~~Redis keys not namespaced by user~~ — All keys prefixed with `user_id`; history records include `user_id`. `Settings.user_id` defaults to `"default"`. (`tasks.py`, `settings.py`)
- ~~`execute_buy` lacks user identity~~ — Signature is now `execute_buy(user_id, schedule_name, scheduled_at)`. (`tasks.py`)

---

## 16. Scaling Considerations for SaaS (10k+ Users)

This section documents architectural issues that are acceptable for the core engine (single user, small scale) but become critical when scaling to 10k+ concurrent users in a SaaS environment. These must be addressed before or during the SaaS build.

### Critical (P0) — Must Fix Before SaaS Launch

#### ~~16.1 Idempotency Key Uses Wall Clock, Not Execution Time~~ ✅ Fixed

`dispatch_schedules` now captures `now = datetime.now(timezone.utc)` and passes it as `scheduled_at: str` to `execute_buy`. `_idempotency_key` uses `datetime.fromisoformat(scheduled_at)` instead of `datetime.now()`. The key is now stable regardless of queue delay. (`tasks.py`)

#### ~~16.2 Exchange Cache is Unbounded~~ ✅ RESOLVED

`exchange.py` no longer caches per-user exchange instances. Market data (`_market_cache`) is keyed by `"{exchange_name}:{live|sandbox}"` — at most ~220 entries (110 exchange types × 2 modes), shared across all users of the same exchange. Each `create_exchange()` call returns a **fresh authenticated instance** scoped to the task; credentials are never stored beyond the call. Market data is refreshed every 24h via a credential-free temp instance.

#### ~~16.3 Biweekly Skip Logic Has a Race Condition~~ ✅ Fixed

After checking `last_exec`, the task now atomically claims the biweekly execution slot via `SET NX` on a `biweekly_claim:{user_id}:{schedule_name}` key (TTL 1h). If the claim fails, the task skips immediately. On success, `last_exec` is written and the claim is deleted. All failure paths release the claim via `_release_task_keys()`. (`tasks.py`)

#### ~~16.4 No Task Timeout~~ ✅ Fixed

`execute_buy` now declares `time_limit=600` (hard kill) and `soft_time_limit=540` (graceful). A `SoftTimeLimitExceeded` handler records the failure and returns `{"status": "failed", "reason": "task timed out"}`. (`tasks.py`)

**Key behavior:** The idempotency key is intentionally **kept** on timeout. The order may have been submitted before the timeout fired (e.g., during the history write step), so releasing the key could allow a retry to submit a duplicate order. Missing the slot is preferable to buying twice.

### High Priority (P1) — Required for Stable 10k Operation

#### ~~16.5 Thundering Herd at Popular Execution Times~~ ✅ RESOLVED

**Resolution:** Execution times are now randomly assigned per schedule at config load time (see §5.5). Users no longer pick a clock time — the system assigns one. This spreads requests uniformly across the hour (hourly) or day (daily and longer), eliminating clustering at the source without any runtime coordination. The `every_minute` frequency was also removed; the minimum frequency is now `hourly`.

#### ~~16.6 No Cross-User Exchange API Rate Limiting~~ ✅ RESOLVED

**Resolution:** By removing the balance pre-check (10 weight on Binance) and assigning random execution times, the per-buy API cost drops to 1 weight and requests are spread uniformly across the day. A single IP handles ~5M users comfortably at 1 weight per buy. See §5.5 for the full rate limit math. When horizontal scaling beyond a single IP is needed, adding more workers on different IPs is sufficient — no shared rate-limiter code required.

#### ~~16.7 JSONL File Lock Becomes a Serialization Bottleneck~~ ✅ RESOLVED (by design)

**Resolution:** `history.jsonl` is only used in the self-hosted version, where a single user generates at most a handful of buys per day — lock contention is zero. The SaaS version will use a proper database with connection pooling, which removes the bottleneck entirely. No code change needed.

#### ~~16.9 Config Reload is Not Thread-Safe~~ ✅ Fixed

`_get_config()` wraps the reload check in `_config_lock`, a `threading.RLock` initialized at module level. Module-level initialization eliminates the TOCTOU race in the previous lazy-init helper (`_get_config_lock()`), which could have produced two separate lock objects if two threads called it simultaneously. Safe for both prefork (each process has its own lock instance) and any future thread-based workers. (`tasks.py`)

### Medium Priority (P2) — Improves Reliability at Scale

#### ~~16.10 No Circuit Breaker for Exchange Outages~~ ✅ RESOLVED

A **Redis-backed** circuit breaker is implemented per exchange (`tasks.py`). All worker processes share a consistent view of exchange health. After **5 cumulative transient failures** (`NetworkError`, `ExchangeNotAvailable`, `RateLimitExceeded`), the circuit opens and tasks for that exchange **fast-fail immediately** — the buy is skipped and recorded. After **5 minutes** the Redis key expires, the circuit transitions to half-open, and the next task acts as a probe. A successful order closes the circuit fully.

**Redis keys:**
- `cb:failures:{exchange}` — INCR counter, TTL = `CIRCUIT_TIMEOUT × 2`. Auto-expires to prevent unbounded growth.
- `cb:opened:{exchange}` — timestamp string, TTL = `CIRCUIT_TIMEOUT`. Expiry IS the half-open transition.

**Design decisions:**
- **Skip, not re-queue.** DCA is long-term; missing one buy is acceptable. Re-queuing risks pile-up and doesn't help if the exchange is still down.
- **Idempotency key kept on circuit-open.** The slot is permanently marked as skipped. This prevents a duplicate buy if Beat restarts and re-fires for the same minute. Missing a buy is preferable to buying twice.
- **Transient errors only** count toward the circuit. User/config errors (`InsufficientFunds`, `AuthenticationError`) do not trip it.

**Constants** (tunable in `tasks.py`): `CIRCUIT_THRESHOLD = 5`, `CIRCUIT_TIMEOUT = 300` seconds.

**Skipped buys** are recorded in history with `status="skipped"` and `error="circuit open — exchange unavailable"` for auditability.

#### ~~16.11 Celery Result Backend is Unnecessary Overhead~~ ✅ Fixed

`result_expires` reduced from 3600s to 300s (5 minutes). Results are kept only long enough for ad-hoc debugging via Celery inspect tools. (`app.py`)

#### ~~16.14 No Rate-Limit-Aware Retry Backoff~~ ✅ Fixed

`ccxt.RateLimitExceeded` now has its own handler with aggressive backoff: `min(300 × 2ⁿ, 600)` seconds (300s, 600s, 600s). `ccxt.NetworkError` / `ccxt.ExchangeNotAvailable` keep the original 60s exponential backoff. (`tasks.py`)

### Architecture Decisions for SaaS

#### ~~16.15 Beat Must Become Dynamic~~ ✅ Fixed

Implemented dispatcher pattern. Beat owns one static entry (`dispatcher` every 60s). Dispatcher reads config (mtime-cached), calls `should_fire()` per schedule, and enqueues `execute_buy(user_id, schedule_name, scheduled_at)`. For SaaS: replace `_get_config()` with a DB query — all downstream code is unchanged. (`beat.py`, `tasks.py`)

#### ~~16.16 Task Routing and Priority Queues~~ ✅ Fixed

Tasks are now routed to per-exchange queues. The `dispatcher` task runs on the `dispatcher` queue (configured via `task_routes` in `app.py`). Each `execute_buy` is dispatched to `buys.{exchange_name}` (e.g., `buys.binance`, `buys.kraken`) via `apply_async(queue=...)`. The worker CLI (`python -m opendrip worker`) auto-derives the queue list from `config.yaml` and passes it via `-Q`. An optional `--queues` CLI flag allows override. This prevents buy task backlogs from starving the dispatcher. (`app.py`, `tasks.py`, `__main__.py`)

#### ~~16.17 Redis Separation~~ ✅ Fixed

`Settings` now has a `redis_broker_url` field (env `REDIS_BROKER_URL`). When empty, a `model_validator` defaults it to `redis_url`. Celery's broker and backend use `redis_broker_url`; direct Redis operations (idempotency keys) use `redis_url`. The health endpoint checks both Redis instances (only reports `redis_broker` separately if the URLs differ). `docker-compose.yml` includes a commented-out `redis-broker` service block. (`settings.py`, `app.py`, `health.py`, `docker-compose.yml`, `.env.example`)

#### ~~16.18 Observability Infrastructure~~ ✅ Fixed

Prometheus metrics are exposed via a new `src/opendrip/metrics.py` module and a `/metrics` endpoint on the health server.

**Metrics defined:**
| Metric | Type | Labels | Description |
|---|---|---|---|
| `opendrip_buy_total` | Counter | exchange, frequency_type, status | Total buy task executions |
| `opendrip_buy_duration_seconds` | Histogram | exchange | Time spent executing a buy order |
| `opendrip_dispatch_total` | Counter | — | Total dispatcher ticks |
| `opendrip_dispatch_schedules_fired` | Counter | exchange, frequency_type | Schedules fired per dispatch |
| `opendrip_circuit_breaker_state` | Gauge | exchange | 0=closed, 1=open |

**Label cardinality:** All labels are bounded by design. `frequency_type` is one of `hours | days | weeks | months | days_of_week` (5 values). `exchange` is a ccxt exchange ID (~10 in practice). `status` is `success | failed | skipped | retrying` (4 values). Max cardinality for `BUY_TOTAL`: 10 × 5 × 4 = 200 time series. The `schedule` label was explicitly removed to prevent cardinality explosion at SaaS scale (10k users × 50 schedules = 500k+ label combinations).

Instrumented in `tasks.py`: dispatcher increments `DISPATCH_TOTAL` and `DISPATCH_SCHEDULES_FIRED`; `execute_buy` records `BUY_TOTAL` (success/skipped), `BUY_DURATION_SECONDS` (around order placement), and circuit breaker state changes update `CIRCUIT_BREAKER_STATE`. (`metrics.py`, `tasks.py`, `health.py`)

---

### Critical (P0) — Additional Issues Found

#### ~~16.19 Redis Keys Have No User/Tenant Namespace~~ ✅ Fixed

All Redis keys now include `user_id`:
- `idem:{user_id}:{schedule_name}:{slot}:{buy_time}` (idempotency)

History records now include `"user_id"` field. `Settings.user_id` defaults to `"default"` (env `OPENDRIP_USER_ID`). (`tasks.py`, `config/settings.py`)

---

### ~~High Priority (P1) — Additional Issues Found~~ ✅ All Fixed

#### ~~16.20 `execute_buy` Task Signature Lacks User Identity~~ ✅ Fixed

Task signature is now `execute_buy(user_id: str, schedule_name: str, scheduled_at: str)`. Dispatcher passes `user_id` from Settings. All config lookups, Redis keys, and history records are scoped by `user_id`. (`tasks.py`, `beat.py`)

---

### ~~Medium Priority (P2) — Additional Issues Found~~ ✅ All Fixed

#### ~~16.24 Beat Schedule Entry Names Collide Between Users~~ ✅ Fixed (moot)

Beat no longer has per-schedule entries. The single `dispatcher` entry dispatches all schedules dynamically. Entry name collision is structurally impossible. (`beat.py`)

---

### Architecture Decisions for SaaS (Additional)

#### 16.26 API Credential Security Model Must Change for SaaS

Currently, `api_key` and `api_secret` are stored in plaintext in `config.yaml` and loaded directly into `ExchangeConfig` Pydantic models. For SaaS:

- Credentials must be **encrypted at rest** in the database (e.g., with application-level envelope encryption, not just DB-at-rest encryption).
- Workers must receive credentials via a secrets injection mechanism (e.g., fetched from the DB with access control, not stored in task arguments).
- Task arguments (`execute_buy(user_id, schedule_id)`) must never contain raw API keys — credentials are resolved inside the worker by looking up the database, scoped to the authenticated user.
- Consider **per-user API key validation** at schedule-creation time (attempt a balance fetch) to detect invalid keys before the first scheduled execution.

#### 16.27 No Integration or End-to-End Test Layer

All 95 tests are unit tests with mocked Redis and mocked CCXT. There are no:
- Integration tests that exercise real Redis (test idempotency, atomic operations, TTL semantics)
- Contract tests for CCXT exchange behavior
- End-to-end smoke tests that start Beat + Worker + Redis in a container and verify a task fires and records correctly

At scale, the gap between unit-test behavior and real-system behavior becomes increasingly risky. In particular, idempotency TTL semantics and Redis connection pooling behavior can only be validated with a real Redis instance.

**Fix:** Add a `tests/integration/` layer using `pytest-docker` or a test Docker Compose that spins up Redis for integration tests. Mark them `@pytest.mark.integration` to keep the default test run fast.

---

## 17. Fixes Applied — March 2026 Session

The following issues were identified by deep analysis and fixed in a single session. All changes are in the `main` branch.

### 17.1 Dispatcher Exchange Lookup Crash (P0)
**File:** `tasks.py` — `dispatch_schedules()`

The dispatcher used `config.exchanges[schedule.exchange]` (dict access), which raised `KeyError` if a schedule referenced a non-existent exchange, crashing the entire dispatcher tick for all users. Changed to `.get()` with a structured `log.error` + `continue`. Only the affected schedule is skipped; other schedules fire normally.

### 17.2 Idempotency Key Released on Circuit-Open (P1)
**File:** `tasks.py` — `execute_buy()`

Previously, when the circuit breaker was open, the idempotency key was deleted (`_release_task_keys()`). This created a window for a duplicate buy if Beat restarted mid-minute and re-fired for the same schedule. Key is now intentionally kept, permanently marking the slot as skipped. **Design decision: missing a buy is preferable to buying twice.**

### 17.3 SoftTimeLimitExceeded Key Behavior (P1)
**File:** `tasks.py` — `execute_buy()`

Previously, the `SoftTimeLimitExceeded` handler released the idempotency key. Since the timeout can fire at any point — including after the exchange order was submitted — releasing the key could allow a retry to submit a duplicate order. Key is now kept on timeout, consistent with the "miss over duplicate" policy.

### 17.4 Silent Worker Queue Fallback (P0)
**File:** `__main__.py` — `_derive_queues()`

If `config.yaml` failed to load at worker startup, the worker silently fell back to listening on `"dispatcher,celery"` instead of the exchange-specific queues (`buys.binance`, etc.). All buy tasks would queue up with no worker listening. The silent `except Exception` block was removed — config errors now fail loudly, crashing the worker at startup.

### 17.5 Market Cache Clock Bug (P0)
**File:** `exchange.py` — `_get_markets()`

The market cache used `time.monotonic()` as the TTL baseline. `monotonic()` is relative to process start and resets to ~0 when Celery recycles a worker. The recycled process inherits the parent's `loaded_at` timestamps (which could be hours old) but its own `monotonic()` starts at zero, making the cache appear perpetually fresh. Fixed by switching to `time.time()` (wall clock). Subsequently superseded by the Redis cache migration (§17.6).

### 17.6 Market Cache → Redis (SaaS-ready)
**File:** `exchange.py`

The in-process `_market_cache` dict was replaced with Redis storage (`markets:{exchange_name}:{live|sandbox}`, JSON, 24h TTL via `SETEX`). All worker processes now share a single market data cache. Only one process performs the `load_markets()` network call per 24h window per exchange. Memory duplication (~10MB/exchange × N workers) eliminated. Credential-free temp instances are used for all market loading.

### 17.7 Circuit Breaker → Redis (SaaS-ready)
**File:** `tasks.py`

The in-process circuit breaker dicts (`_cb_failures`, `_cb_opened_at`) were replaced with Redis keys:
- `cb:failures:{exchange}` — INCR with TTL, shared counter across all workers
- `cb:opened:{exchange}` — timestamp SET with TTL = `CIRCUIT_TIMEOUT`; key expiry IS the half-open transition

All workers now share a consistent circuit state. The threshold (5 failures) is cumulative across workers, not per-worker.

### 17.8 Config Reload Lock Race (P2)
**File:** `tasks.py`

The `_get_config_lock()` lazy-init helper had a TOCTOU race: two threads could both see `_config_lock is None` and create separate lock objects, breaking mutual exclusion. Replaced with module-level `_config_lock = threading.RLock()` (initialized at import time, always safe).

### 17.9 Health Server Threading (P2)
**File:** `health.py`

Changed from `HTTPServer` (single-threaded, queues requests) to `ThreadingHTTPServer` (handles each request in a new thread). A slow Redis ping on one request no longer blocks subsequent health checks, preventing cascading Docker healthcheck timeouts.

### 17.10 Health Redis Client Thread Safety (P2)
**File:** `health.py`

The `_get_redis()` helper used a check-then-set pattern on a shared dict that could race under concurrent requests (the health server now spawns threads per request). Replaced with double-checked locking using a `threading.Lock`.

### 17.11 Pydantic Extra Fields (P2)
**File:** `config/models.py`

Added `model_config = ConfigDict(extra="forbid")` to `ExchangeConfig`, `ScheduleConfig`, and `AppConfig`. Typos in config.yaml field names now raise a validation error instead of being silently ignored.

### 17.12 AuthenticationError Credential Leak (P2)
**File:** `tasks.py`

The `ccxt.AuthenticationError` handler logged `str(exc)`, which can contain request headers echoed back by some exchanges (potentially including the API key). Changed to log a generic message without the exception body.

### 17.13 Non-Deterministic buy_time (P2)
**File:** `config/models.py`

When `buy_time` is omitted from `config.yaml`, the auto-assignment validator now emits a structured `log.warning` with the assigned time and a hint to set it explicitly. Previously, the silent random assignment could cause schedules to drift to different times on every config reload.

### 17.14 Prometheus Metrics Cardinality (SaaS-critical)
**File:** `metrics.py`, `tasks.py`

The `schedule` label was removed from `opendrip_buy_total` and `opendrip_dispatch_schedules_fired`. At SaaS scale (10k users × 50 schedules), this label would generate 500k+ Prometheus time series, causing scrape failures. Replaced with `frequency_type` (one of `hours | days | weeks | months | days_of_week`), keeping cardinality bounded at ~200 time series for `BUY_TOTAL`.
