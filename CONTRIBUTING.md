# Contributing

Bug reports, fixes and reports of how an exchange behaves are all welcome. For a bigger change, open an issue first so we can agree on the approach.

## Set up

You need Python 3.14+, and Docker for the integration tests.

```bash
git clone https://github.com/joaximo/opendrip-core.git
cd opendrip-core
python3.14 -m venv .venv && source .venv/bin/activate
pip install --require-hashes -r requirements.lock
pip install -e ".[dev]"
```

Before opening a pull request:

```bash
ruff check src tests
pytest                        # or: pytest -m "not integration"
python -m opendrip preview    # simulates the schedules, sends no orders
```

## Rules for code that buys

1. **Missing a buy is better than buying twice.** Once an order may have been sent, never send it again unless the exchange clearly refused it.
2. **Tests never reach a real exchange.** `tests/conftest.py` blocks it. Fake the HTTP layer instead.
3. **Dry-run mode never uses API keys.**
4. A change to how orders are sent needs a test that counts the orders.

## Where things are

| Path | What it does |
|---|---|
| `src/opendrip/scheduling/beat.py` | Decides when a schedule is due |
| `src/opendrip/scheduling/tasks.py` | Dispatches and executes buys: duplicate protection, retries, circuit breaker |
| `src/opendrip/crypto/order.py` | Places or simulates an order |
| `src/opendrip/crypto/client_order_id.py` | Finds an order again when the response is lost |
| `src/opendrip/config/` | `config.json` and environment variables |
| `src/opendrip/adapters/` | Where configuration comes from and history goes |

## Changing dependencies

Edit `pyproject.toml`, then rebuild the lock file with the command in the `Dockerfile`. It skips releases less than a week old, in case a bad one gets published.

## License

Contributions are licensed under [AGPL-3.0-or-later](LICENSE), like the rest of the project.
