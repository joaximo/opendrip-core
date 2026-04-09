"""
Public adapter contracts for opendrip-core.

These Protocol classes define the three integration points where self-hosted
and SaaS deployments differ. opendrip-core ships file-based implementations
of all three. A private SaaS layer can replace any or all of them by calling
``opendrip.adapters.configure()`` before workers start — without modifying
or forking this repo.

Self-hosters never need to know these exist.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol, runtime_checkable

if TYPE_CHECKING:
    from opendrip.config.models import AppConfig


@runtime_checkable
class ConfigProvider(Protocol):
    """Loads and caches user configuration.

    The implementation owns all caching logic (mtime tracking, TTL, etc.).
    Callers just call load() and get back a fresh-or-cached AppConfig.
    """

    def load(self, user_id: str) -> AppConfig:
        """Return AppConfig for this user_id."""


@runtime_checkable
class HistoryWriter(Protocol):
    """Records execution history.

    append() must never raise — history write failures are non-fatal and
    are handled internally (logged + metrics incremented).
    """

    def append(self, record: dict) -> None:
        """Durably record one execution event."""


@runtime_checkable
class ActiveUserSource(Protocol):
    """Returns which users have schedules due in a given minute.

    Self-hosted: always returns [settings.user_id] (one user, no DB).
    SaaS: queries the schedule table for users with fire_hour/fire_minute
    matching the current tick, with a Redis-backed cache.
    """

    def get_active_users(self, hour: int, minute: int) -> list[str]:
        """Return user IDs with at least one schedule due at (hour, minute)."""
