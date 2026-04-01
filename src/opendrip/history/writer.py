import fcntl
import json
from datetime import datetime, timezone
from pathlib import Path

import structlog

from opendrip.config.settings import settings

logger = structlog.get_logger()


def append_execution(record: dict) -> None:
    """
    Append an execution record to the JSONL history file.

    Each line is a self-contained JSON object. Uses fcntl.flock for
    cross-process safety (Celery prefork workers are separate processes).

    NOTE: fcntl.flock requires a local filesystem. It may not provide
    reliable locking on NFS mounts or some Docker volume drivers.
    Self-hosters using network-attached storage should ensure their
    history_file path is on a local disk.
    """
    record["logged_at"] = datetime.now(timezone.utc).isoformat()

    path = Path(settings.history_file)
    path.parent.mkdir(parents=True, exist_ok=True)

    line = json.dumps(record, default=str) + "\n"
    with open(path, "a") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        try:
            f.write(line)
            f.flush()
        finally:
            fcntl.flock(f, fcntl.LOCK_UN)


def read_history(limit: int = 50) -> list[dict]:
    """Read the last N execution records from history (most recent first)."""
    path = Path(settings.history_file)
    if not path.exists():
        return []

    with open(path) as f:
        lines = f.readlines()

    records = []
    for line in lines:
        if not line.strip():
            continue
        try:
            records.append(json.loads(line))
        except json.JSONDecodeError:
            logger.warning("skipping_malformed_history_line", line=line.strip()[:200])
    return list(reversed(records[-limit:]))
