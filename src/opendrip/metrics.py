"""Prometheus metrics for OpenDrip."""

from prometheus_client import Counter, Gauge, Histogram

# Labels are bounded by design:
#   exchange       — ccxt exchange ID (binance, kraken, etc.) — ~10 values
#   frequency_type — daily | weekly | monthly | sub_daily     — 4 values
#   status         — success | failed | skipped | retrying | simulated — 5 values
# Total max cardinality: 10 × 4 × 5 = 200 time series for BUY_TOTAL.

BUY_TOTAL = Counter(
    "opendrip_buy_total",
    "Total buy task executions",
    ["exchange", "frequency_type", "status"],
)

BUY_DURATION_SECONDS = Histogram(
    "opendrip_buy_duration_seconds",
    "Time spent executing a buy order (exchange creation + validation + order placement)",
    ["exchange"],
    buckets=(0.1, 0.2, 0.3, 0.5, 1, 2, 5, 10, 30, 60, 120, 300),
)

DISPATCH_TOTAL = Counter(
    "opendrip_dispatch_total",
    "Total dispatcher ticks",
)

DISPATCH_SCHEDULES_FIRED = Counter(
    "opendrip_dispatch_schedules_fired",
    "Schedules fired per dispatch tick",
    ["exchange", "frequency_type"],
)

CIRCUIT_BREAKER_STATE = Gauge(
    "opendrip_circuit_breaker_state",
    "Circuit breaker state: 0=closed, 1=open",
    ["exchange"],
)

HISTORY_WRITE_FAILED = Counter(
    "opendrip_history_write_failed_total",
    "Total history write failures (buy succeeded but audit trail was not recorded)",
)

DLQ_TOTAL = Counter(
    "opendrip_dlq_total",
    "Tasks sent to dead-letter queue (permanent failures after max retries)",
    ["exchange", "reason"],
)
