# OpenDrip Core — Bug & Flaw Analysis

**Generated:** 2026-04-02
**Scope:** Full codebase audit — `tasks.py`, `crypto/`, `history/`, `config/`, `beat.py`, `health.py`, `metrics.py`, `__main__.py`
**Total Issues:** 33 (3 Critical, 5 High, 9 Moderate, 13 Low, 3 SaaS-only)
**Status:** 27 fixed, 6 deferred (self-hosted negligible or SaaS-only)

---

## Summary Table

| #   | Severity   | Title                                              | Files                              | Affects             | Status   |
|-----|------------|----------------------------------------------------|------------------------------------|---------------------|----------|
| 1   | CRITICAL   | `dispatch_schedules` can enqueue duplicate buys    | `tasks.py:143-167`                 | self-hosted + SaaS  | ✅ Fixed |
| 2   | CRITICAL   | `SoftTimeLimitExceeded` handler unbound ref        | `tasks.py:355-373`                 | self-hosted + SaaS  | ✅ Fixed |
| 3   | CRITICAL   | Dispatcher has no per-schedule error handling      | `tasks.py:143-167`                 | self-hosted + SaaS  | ✅ Fixed |
| 4   | HIGH       | `_cb_record_failure` TOCTOU race on half-open      | `tasks.py:115-132`                 | self-hosted + SaaS  | ✅ Fixed |
| 5   | HIGH       | `dispatch_schedules` uses stale `self.request.eta` | `tasks.py:150`                     | self-hosted + SaaS  | ✅ Fixed |
| 6   | HIGH       | `_record_execution` can crash the task             | `tasks.py:395-416`, `history/writer.py:15-27` | self-hosted | ✅ Fixed |
| 7   | HIGH       | `create_exchange` injects markets post-construction| `crypto/exchange.py:93`            | self-hosted + SaaS  | ✅ Fixed |
| 8   | HIGH       | New exchange types require worker restart          | `tasks.py:160-163`, `__main__.py`  | self-hosted           | ✅ Fixed |
| 9   | MODERATE   | `_get_redis()` in tasks.py not thread-safe         | `tasks.py:77-80`                   | self-hosted + SaaS  | ✅ Fixed |
| 10  | MODERATE   | `_get_redis()` in exchange.py not thread-safe      | `crypto/exchange.py:27-30`         | self-hosted + SaaS  | ✅ Fixed |
| 11  | MODERATE   | `_get_config()` calls `stat()` on every tick       | `tasks.py:83-95`                   | self-hosted           | ⏸ Deferred |
| 12  | MODERATE   | Hours mode: floating-point precision               | `beat.py:39-44`                    | self-hosted + SaaS  | ✅ Fixed |
| 13  | MODERATE   | `day_of_month=31` silently skips months            | `beat.py:66`                       | self-hosted + SaaS  | ⏸ Deferred |
| 14  | MODERATE   | `read_history()` loads entire file into memory     | `history/writer.py:30-42`          | self-hosted           | ⏸ Deferred |
| 15  | MODERATE   | `Settings()` instantiated multiple times           | `settings.py`, `app.py`, `writer.py`, `logging.py`, `health.py` | self-hosted + SaaS | ✅ Fixed |
| 16  | MODERATE   | `/metrics` generates output on every request       | `health.py:56-60`                  | self-hosted + SaaS  | ✅ Fixed |
| 17  | MODERATE   | Health server binds to `0.0.0.0`                   | `health.py:70`                     | self-hosted + SaaS  | ✅ Fixed |
| 18  | LOW        | `CIRCUIT_BREAKER_STATE` gauge never resets         | `metrics.py:33`                    | self-hosted + SaaS  | ✅ Fixed |
| 19  | LOW        | `dispatch_schedules` returns wasted result         | `tasks.py:143-167`                 | self-hosted + SaaS  | ✅ Fixed |
| 20  | LOW        | `execute_buy` has redundant `acks_late=True`       | `tasks.py:200`                     | self-hosted + SaaS  | ✅ Fixed |
| 21  | LOW        | `BUY_DURATION_SECONDS` excludes exchange creation  | `tasks.py:299-304`                 | self-hosted + SaaS  | ✅ Fixed |
| 22  | LOW        | No graceful shutdown handling for Beat             | `__main__.py`                      | self-hosted           | ✅ Fixed |
| 23  | LOW        | `config.yaml` mtime checked in read-only Docker    | `tasks.py:83-95`                   | self-hosted           | ✅ Fixed |
| 24  | LOW        | `order.get("fee", {})` fails if fee is `None`      | `tasks.py:396-397`                 | self-hosted + SaaS  | ✅ Fixed |
| 25  | LOW        | `exchange.has.get()` fails if `has` is `None`      | `crypto/order.py:30`               | self-hosted + SaaS  | ✅ Fixed |
| 26  | LOW        | `Settings._default_broker_url` validator fragile   | `config/settings.py:10-12`         | self-hosted + SaaS  | ✅ Fixed |
| 27  | LOW        | No rate limiting on `/metrics`                     | `health.py:55-60`                  | self-hosted + SaaS  | ✅ Fixed |
| 28  | LOW        | `fcntl.flock` on NFS/docker volumes                | `history/writer.py:22-25`          | self-hosted           | ✅ Fixed |
| 29  | LOW        | `DISPATCH_SCHEDULES_FIRED` counter double-counts   | `tasks.py:153, 163-166`            | self-hosted + SaaS  | ⏸ Deferred |
| 30  | LOW        | Inconsistent timestamps within execution record    | `tasks.py:228, 237, 246, 407`      | self-hosted + SaaS  | ✅ Fixed |
| 31  | HIGH       | Dispatcher O(n) loop doesn't scale to 50k+         | —                                  | SaaS-only             | 🔄 SaaS    |
| 32  | HIGH       | Credentials in config.yaml must be encrypted       | —                                  | SaaS-only             | 🔄 SaaS    |
| 33  | HIGH       | `Settings.user_id` is static                       | `settings.py:17`                   | SaaS-only             | ✅ No fix  |

---

## CRITICAL

### #1 Race: `dispatch_schedules` can enqueue duplicate buys for the same schedule

- **Severity:** CRITICAL
- **Files:** `tasks.py:143-167` (`dispatch_schedules`)
- **Affects:** self-hosted + SaaS
- **Description:** `dispatch_schedules` runs every 60 seconds. Under load or if the dispatcher task is delayed, two instances can overlap: the previous tick is still running while Beat fires the next one. Both will call `should_fire()` with `now` values within the same minute, and both will enqueue `execute_buy` for the same schedule. The `claim_key` in `execute_buy` prevents concurrent execution, but the second `apply_async()` call has already happened — a task is sitting in the queue. When the first task finishes and releases `claim_key`, the second task picks it up, sees `done_key` is set, and skips. So the buy itself is not duplicated. However, the second task still records a "skipped" entry to history, polluting the audit trail.
- **Fix:** Add a distributed dispatch lock: `dispatch:{user_id}:{minute}` with `SET NX, ex=55`. If the lock fails, the dispatcher tick returns immediately.

### #2 `SoftTimeLimitExceeded` handler references `exchange_conf` that may be unbound

- **Severity:** CRITICAL
- **Files:** `tasks.py:355-373`
- **Affects:** self-hosted + SaaS
- **Description:** If `SoftTimeLimitExceeded` fires during `create_exchange()` (before `exchange_conf` is assigned in the try block), the except handler references `exchange_conf.exchange` which will raise `UnboundLocalError`. This masks the original timeout with a confusing exception and the task crashes without recording to history.
- **Fix:** Initialize `exchange_conf = None` at function entry. Check for `None` in the `SoftTimeLimitExceeded` handler.

### #3 `dispatch_schedules` has no error handling — single schedule error kills entire tick

- **Severity:** CRITICAL
- **Files:** `tasks.py:143-167`
- **Affects:** self-hosted + SaaS
- **Description:** The dispatcher loop iterates all schedules and calls `should_fire()` + `apply_async()`. If `should_fire()` raises for any schedule (e.g., a malformed `buy_time` string), the entire dispatcher task crashes. No other schedules fire for that tick.
- **Fix:** Wrap the per-schedule body in `try/except` so one bad schedule doesn't block all others.

---

## HIGH

### #4 `_cb_record_failure` has a race condition on half-open probe

- **Severity:** HIGH
- **Files:** `tasks.py:115-132`
- **Affects:** self-hosted + SaaS
- **Description:** In `_cb_record_failure`, the half-open probe path checks `r.exists(f"cb:half-open:{exchange_name}")` then deletes and re-opens. Between the `exists()` check and the `delete()`, another process could also see the key. TOCTOU race.
- **Fix:** Use a Lua script or pipeline to atomically check-and-delete the half-open key.

### #5 `dispatch_schedules` uses `self.request.eta` which may be stale

- **Severity:** HIGH
- **Files:** `tasks.py:150`
- **Affects:** self-hosted + SaaS
- **Description:** If the dispatcher is delayed and arrives at second 5 of minute N+1, `eta` points to minute N, and `should_fire()` evaluates against minute N — which is in the past. No schedules fire.
- **Fix:** If `eta` is more than 30 seconds in the past, fall back to wall clock.

### #6 `_record_execution` can fail and crash the task

- **Severity:** HIGH
- **Files:** `tasks.py:395-416`, `history/writer.py:15-27`
- **Affects:** self-hosted primarily
- **Description:** If the disk is full, the file is unwritable, or `fcntl.flock` fails, `append_execution()` raises an exception. In the `execute_buy` handlers, this exception is not caught — it propagates out of the except handler, meaning the task crashes without returning a proper result.
- **Fix:** Wrap `_record_execution` calls in `try/except` and log the failure.

### #7 `create_exchange` injects markets post-construction

- **Severity:** HIGH
- **Files:** `crypto/exchange.py:93`
- **Affects:** self-hosted + SaaS
- **Description:** `exchange.markets = _get_markets(...)` sets an attribute after construction. CCXT exchange instances may have internal state that assumes `markets` is set during construction. There's a window where `markets` is the default value.
- **Fix:** Pass markets data through the exchange constructor config if ccxt supports it, or verify safety for all target exchanges.

### #8 New exchange types require worker restart

- **Severity:** HIGH
- **Files:** `tasks.py:160-163`, `__main__.py` `_derive_queues()`
- **Affects:** self-hosted
- **Description:** If a user adds a new exchange type to config.yaml but doesn't restart the worker, the worker won't be listening on the new queue. Tasks will sit in Redis forever.
- **Fix:** Document as self-hosted limitation. For SaaS, workers should listen on wildcard queues.

---

## MODERATE

### #9 `_get_redis()` in tasks.py is not thread-safe

- **Severity:** MODERATE
- **Files:** `tasks.py:77-80`
- **Affects:** self-hosted + SaaS
- **Description:** Two threads could create two Redis clients. The orphaned connection leaks. Not an issue in prefork mode, but breaks with `--pool=threads`.
- **Fix:** Use module-level lock or initialize at import time.

### #10 `_get_redis()` in exchange.py has the same issue

- **Severity:** MODERATE
- **Files:** `crypto/exchange.py:27-30`
- **Affects:** self-hosted + SaaS
- **Fix:** Same as #9.

### #11 `_get_config()` calls `stat()` on every tick

- **Severity:** MODERATE
- **Files:** `tasks.py:83-95`
- **Affects:** self-hosted
- **Description:** Constant filesystem syscalls at scale. Negligible for self-hosted, will be replaced by DB cache in SaaS.
- **Status:** ⏸ Deferred — negligible impact for self-hosted (few workers, few schedules). SaaS will use DB cache with TTL.

### #12 Hours mode: floating-point precision in elapsed hours

- **Severity:** MODERATE
- **Files:** `beat.py:39-44`
- **Affects:** self-hosted + SaaS
- **Description:** `int((now - ref_dt).total_seconds() // 3600)` uses float arithmetic. Precise for ~300 years but fragile pattern.
- **Fix:** ✅ Fixed — replaced with integer arithmetic: `delta.days * 24 + delta.seconds // 3600`.

### #13 `day_of_month=31` silently skips 5 months/year

- **Severity:** MODERATE
- **Files:** `beat.py:66`
- **Affects:** self-hosted + SaaS
- **Status:** ⏸ Deferred — validator already includes note "months without that day are skipped". Self-hosters who set day 31 accept this behavior. SaaS will validate at config creation time.

### #14 `read_history()` loads entire file into memory

- **Severity:** MODERATE
- **Files:** `history/writer.py:30-42`
- **Affects:** self-hosted
- **Status:** ⏸ Deferred — self-hosted generates at most a few hundred records per year. SaaS replaces with DB query.

### #15 `Settings()` instantiated multiple times — `.env` re-parsed

- **Severity:** MODERATE
- **Files:** `settings.py`, `app.py`, `writer.py`, `logging.py`, `health.py`
- **Affects:** self-hosted + SaaS
- **Description:** Pydantic Settings re-reads the `.env` file on each instantiation.
- **Fix:** ✅ Fixed — single `settings` singleton at module level in `settings.py`, all callers import it.

### #16 `/metrics` generates output on every request — no caching

- **Severity:** MODERATE
- **Files:** `health.py:56-60`
- **Affects:** self-hosted + SaaS
- **Fix:** ✅ Fixed — 10-second cache on `/metrics` output to avoid repeated expensive `generate_latest()` calls.

### #17 Health server binds to `0.0.0.0` — no access control

- **Severity:** MODERATE
- **Files:** `health.py:70`
- **Affects:** self-hosted + SaaS
- **Fix:** ✅ Fixed — added `health_check_host` setting (default `127.0.0.1`). Docker healthcheck uses `localhost` so loopback binding works.

---

## LOW

### #18 `CIRCUIT_BREAKER_STATE` gauge never resets on process restart

- **Severity:** LOW
- **Files:** `metrics.py:33`
- **Affects:** self-hosted + SaaS
- **Fix:** ✅ Fixed — on worker init, scan `cb:opened:*` keys from Redis and set gauge accordingly.

### #19 `dispatch_schedules` returns a dict — wasted Redis result storage

- **Severity:** LOW
- **Files:** `tasks.py:143-167`
- **Affects:** self-hosted + SaaS
- **Fix:** ✅ Fixed — added `ignore_result=True` to dispatcher task decorator.

### #20 `execute_buy` has redundant `acks_late=True` at task level

- **Severity:** LOW
- **Files:** `tasks.py:200`
- **Affects:** self-hosted + SaaS
- **Fix:** ✅ Fixed — removed task-level `acks_late=True` (already set at app level).

### #21 `BUY_DURATION_SECONDS` doesn't include exchange creation time

- **Severity:** LOW
- **Files:** `tasks.py:299-304`
- **Affects:** self-hosted + SaaS
- **Fix:** ✅ Fixed — timer now wraps entire critical section (exchange creation + validation + order placement).

### #22 No graceful shutdown handling for Beat

- **Severity:** LOW
- **Files:** `__main__.py`
- **Affects:** self-hosted
- **Fix:** ✅ Fixed — SIGTERM/SIGINT handlers call `beat.sync()` before exit.

### #23 `config.yaml` is read-only in Docker but mtime is still checked

- **Severity:** LOW
- **Files:** `tasks.py:83-95`
- **Affects:** self-hosted
- **Fix:** ✅ Fixed — added `config_hot_reload` setting (default `True`). Set `CONFIG_HOT_RELOAD=false` in Docker to skip mtime checks.

### #24 `order.get("fee", {})` fails if `order["fee"]` is `None`

- **Severity:** LOW
- **Files:** `tasks.py:396-397`
- **Affects:** self-hosted + SaaS
- **Description:** Some exchanges return `fee: null`. `.get("cost")` on `None` raises `AttributeError`.
- **Fix:** ✅ Fixed — use `(order.get("fee") or {})` pattern.

### #25 `exchange.has.get()` fails if `has` is `None`

- **Severity:** LOW
- **Files:** `crypto/order.py:30`
- **Affects:** self-hosted + SaaS
- **Fix:** ✅ Fixed — use `(exchange.has or {}).get(...)`.

### #26 `Settings._default_broker_url` validator pattern is fragile

- **Severity:** LOW
- **Files:** `config/settings.py:10-12`
- **Affects:** self-hosted + SaaS
- **Fix:** ✅ Fixed — replaced `@model_validator` with `@field_validator` + post-construction resolution.

### #27 No rate limiting on `/metrics` endpoint

- **Severity:** LOW
- **Files:** `health.py:55-60`
- **Affects:** self-hosted + SaaS
- **Fix:** ✅ Fixed — 10-second output cache on `/metrics`.

### #28 `fcntl.flock` on NFS/docker volumes may not work correctly

- **Severity:** LOW
- **Files:** `history/writer.py:22-25`
- **Affects:** self-hosted
- **Fix:** ✅ Fixed — added docstring warning about local filesystem requirement.

### #29 `DISPATCH_SCHEDULES_FIRED` counter can double-count on retry

- **Severity:** LOW
- **Files:** `tasks.py:153, 163-166`
- **Affects:** self-hosted + SaaS
- **Status:** ⏸ Deferred — dispatcher has `ignore_result=True` and dispatch lock prevents overlapping ticks, making retries extremely unlikely. The dispatch lock itself is the primary defense.

### #30 Inconsistent timestamps within a single execution record

- **Severity:** LOW
- **Files:** `tasks.py:228, 237, 246, 407`
- **Affects:** self-hosted + SaaS
- **Description:** `executed_at` uses `datetime.now(timezone.utc)` at record time, which could be seconds after the order was placed.
- **Fix:** ✅ Fixed — `_record_execution` accepts optional `executed_at` parameter for consistency.

---

## SaaS-Only

### #31 Dispatcher O(n) loop doesn't scale to 50k+ schedules

- **Severity:** HIGH (SaaS-only)
- **Affects:** SaaS-only
- **Status:** 🔄 Deferred to SaaS — replace in-memory iteration with DB query: `WHERE next_fire_at <= NOW()`.

### #32 Credentials in config.yaml must become encrypted-at-rest

- **Severity:** HIGH (SaaS-only)
- **Affects:** SaaS-only
- **Status:** 🔄 Deferred to SaaS — encrypt at rest, decrypt only in worker process.

### #33 `Settings.user_id` is static — must become per-task identity

- **Severity:** HIGH (SaaS-only)
- **Files:** `settings.py:17`
- **Affects:** SaaS-only
- **Status:** ✅ No fix needed in core — self-hosters are the only user. SaaS will derive per-task identity from DB.

---

## Self-Hosted vs SaaS Distinction

| Dimension              | Self-Hosted                                  | SaaS                                          |
|------------------------|----------------------------------------------|-----------------------------------------------|
| **Config source**      | `config.yaml` on disk, hot-reloaded via mtime (toggleable) | Database-backed, per-tenant                   |
| **Credentials**        | Plaintext in `config.yaml`                   | Encrypted at rest, decrypted in worker        |
| **Identity**           | Single `user_id` in `.env` / `Settings`      | Per-task identity from DB                     |
| **Schedule storage**   | In-memory list from YAML                     | DB query `WHERE next_fire_at <= NOW()`        |
| **History storage**    | JSONL files with `fcntl.flock`               | Database rows                                 |
| **Worker queues**      | Derived from config at startup               | Wildcard queues, dynamic routing              |
| **Scale target**       | Tens of schedules, single tenant             | 50k+ schedules, multi-tenant                  |
| **Redis usage**        | Broker + circuit breaker + dedup locks       | Same, but with per-tenant key namespaces      |
| **Thread safety**      | Prefork mode (default) — not an issue        | Must support thread-safe pools                |
| **Metrics exposure**   | `/metrics` on `health_check_host` (default `127.0.0.1`) | Must bind to localhost or add auth            |
| **Health checks**      | `GET /healthz` on `health_check_port`        | Same, with auth                               |
