import fcntl
import json
import os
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

    Falls back to atomic append via O_APPEND if fcntl.flock fails
    (e.g., on NFS mounts or some Docker volume drivers).
    """
    record["logged_at"] = datetime.now(timezone.utc).isoformat()

    path = Path(settings.history_file)
    path.parent.mkdir(parents=True, exist_ok=True)

    line = json.dumps(record, default=str) + "\n"
    _write_line(path, line)


def _write_line(path: Path, line: str) -> None:
    """Write a line to the history file with locking or atomic fallback."""
    try:
        with open(path, "a") as f:
            fcntl.flock(f, fcntl.LOCK_EX)
            try:
                f.write(line)
                f.flush()
                os.fsync(f.fileno())
            finally:
                fcntl.flock(f, fcntl.LOCK_UN)
    except OSError:
        # fcntl.flock doesn't work on NFS or some network filesystems.
        # Fallback: open with O_APPEND (atomic on POSIX for writes < PIPE_BUF).
        # Each line is well under PIPE_BUF (4096 bytes), so this is safe.
        logger.warning("fcntl_flock_failed_falling_back_to_atomic_append", path=str(path))
        fd = os.open(str(path), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
        try:
            os.write(fd, line.encode("utf-8"))
        finally:
            os.close(fd)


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
