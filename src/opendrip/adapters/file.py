"""
File-based adapter implementations — the default for self-hosted deployments.

FileConfigProvider  — reads config.json with mtime-based hot-reload
FileHistoryWriter   — appends to history.jsonl (delegates to history.writer)
SingleUserSource    — always returns [settings.user_id]
"""

from __future__ import annotations

import json
import threading
from pathlib import Path

import structlog

from opendrip.config.models import AppConfig
from opendrip.config.settings import settings

logger = structlog.get_logger()


class FileConfigProvider:
    """Loads AppConfig from a JSON file.

    Caches the parsed config in-process and reloads it when the file's
    mtime changes (hot-reload mode) or loads it once and never re-reads
    (static mode, used in Docker with a read-only config mount).

    This is the exact logic that previously lived in tasks._get_config().
    Moving it here keeps tasks.py free of file-system concerns and makes
    the loading behavior replaceable for SaaS without touching core logic.
    """

    def __init__(self) -> None:
        self._config: AppConfig | None = None
        self._config_mtime: float | None = None
        self._lock = threading.RLock()

    def load(self, user_id: str) -> AppConfig:  # noqa: ARG002 (user_id unused in self-hosted)
        """Return the current AppConfig, reloading from disk if changed."""
        if not settings.config_hot_reload:
            return self._load_once()
        return self._load_with_hot_reload()

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _load_once(self) -> AppConfig:
        """Load config once and cache it forever (Docker / read-only mount)."""
        with self._lock:
            if self._config is None:
                config_path = Path(settings.config_path)
                from opendrip.config.json_config import load_config
                self._config = load_config(str(config_path))
                self._config_mtime = None
                logger.info("config_loaded", path=str(config_path))
        return self._config  # type: ignore[return-value]

    def _load_with_hot_reload(self) -> AppConfig:
        """Load config and reload when the file's mtime changes."""
        config_path = Path(settings.config_path)
        try:
            current_mtime = config_path.stat().st_mtime
        except FileNotFoundError:
            current_mtime = None

        with self._lock:
            if self._config is None or current_mtime != self._config_mtime:
                try:
                    old_buy_time = self._config.buy_time if self._config else None
                    with open(config_path) as f:
                        raw = json.load(f)
                    new_config = AppConfig(**raw)
                    # Preserve auto-assigned buy_time across reloads so the
                    # fire time doesn't silently shift every time the file changes.
                    if old_buy_time is not None and raw.get("buy_time") is None:
                        new_config.buy_time = old_buy_time
                    self._config = new_config
                    self._config_mtime = current_mtime
                    logger.info("config_loaded", path=str(config_path), mtime=current_mtime)
                except Exception:
                    if self._config is None:
                        # No previous config to fall back to — propagate so
                        # the task fails with a clear error.
                        raise
                    logger.exception("config_reload_failed", path=str(config_path))
                    # Keep last known good config rather than crashing in-flight tasks.

        return self._config  # type: ignore[return-value]


class FileHistoryWriter:
    """Writes execution records to a local JSONL file.

    Delegates to opendrip.history.writer, which handles locking and
    atomic-append fallback. This class exists purely as the adapter
    wrapper so the registry can hold a swappable reference.
    """

    def append(self, record: dict) -> None:
        from opendrip.history.writer import append_execution
        append_execution(record)


class SingleUserSource:
    """Active-user source for self-hosted (single-user) deployments.

    Always returns the single user_id configured via the USER_ID env var
    (defaulting to "default"). No DB queries, no caching needed.
    """

    def get_active_users(self, hour: int, minute: int) -> list[str]:  # noqa: ARG002
        return [settings.user_id]
