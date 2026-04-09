"""
Adapter registry for opendrip-core.

At startup, call configure() with your implementations. If configure() is
never called, each accessor lazily falls back to the file-based defaults
shipped in opendrip.adapters.file — so self-hosted deployments require
zero startup changes.

Example (opendrip-saas private repo):

    import opendrip.adapters as adapters
    from opendrip_saas.adapters.db import DBConfigProvider, DBHistoryWriter, DBActiveUserSource

    adapters.configure(
        config=DBConfigProvider(...),
        history=DBHistoryWriter(...),
        users=DBActiveUserSource(...),
    )
"""

from __future__ import annotations

import threading

from opendrip.ports import ActiveUserSource, ConfigProvider, HistoryWriter

_lock = threading.Lock()
_config_provider: ConfigProvider | None = None
_history_writer: HistoryWriter | None = None
_user_source: ActiveUserSource | None = None


def configure(
    config: ConfigProvider | None = None,
    history: HistoryWriter | None = None,
    users: ActiveUserSource | None = None,
) -> None:
    """Register adapter implementations. Call once before workers start.

    Only non-None arguments are registered — you can override a subset.
    Subsequent calls to configure() overwrite previous registrations.
    """
    global _config_provider, _history_writer, _user_source
    with _lock:
        if config is not None:
            _config_provider = config
        if history is not None:
            _history_writer = history
        if users is not None:
            _user_source = users


def reset() -> None:
    """Reset all adapters to None (file-based defaults will re-initialize lazily).

    Intended for use in tests to prevent adapter state from leaking between cases.
    """
    global _config_provider, _history_writer, _user_source
    with _lock:
        _config_provider = None
        _history_writer = None
        _user_source = None


def get_config_provider() -> ConfigProvider:
    global _config_provider
    if _config_provider is None:
        with _lock:
            if _config_provider is None:
                from opendrip.adapters.file import FileConfigProvider
                _config_provider = FileConfigProvider()
    return _config_provider


def get_history_writer() -> HistoryWriter:
    global _history_writer
    if _history_writer is None:
        with _lock:
            if _history_writer is None:
                from opendrip.adapters.file import FileHistoryWriter
                _history_writer = FileHistoryWriter()
    return _history_writer


def get_user_source() -> ActiveUserSource:
    global _user_source
    if _user_source is None:
        with _lock:
            if _user_source is None:
                from opendrip.adapters.file import SingleUserSource
                _user_source = SingleUserSource()
    return _user_source
