import json
from datetime import datetime, timezone
from pathlib import Path
from threading import Lock

import structlog

from opendrip.config.settings import Settings

logger = structlog.get_logger()
settings = Settings()

_write_lock = Lock()


def append_execution(record: dict) -> None:
    """
    Append an execution record to the JSONL history file.

    Each line is a self-contained JSON object. Thread-safe via lock.
    """
    record["logged_at"] = datetime.now(timezone.utc).isoformat()

    path = Path(settings.history_file)
    path.parent.mkdir(parents=True, exist_ok=True)

    with _write_lock:
        with open(path, "a") as f:
            f.write(json.dumps(record, default=str) + "\n")


def read_history(limit: int = 50) -> list[dict]:
    """Read the last N execution records from history (most recent first)."""
    path = Path(settings.history_file)
    if not path.exists():
        return []

    with open(path) as f:
        lines = f.readlines()

    records = [json.loads(line) for line in lines if line.strip()]
    return list(reversed(records[-limit:]))
