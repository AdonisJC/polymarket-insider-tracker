"""SQLite runtime safety policy for the multi-process WAL deployment."""

from __future__ import annotations

import sqlite3


def _version_tuple(value: str) -> tuple[int, int, int]:
    parts = value.split(".")
    try:
        parsed = tuple(int(part) for part in parts[:3])
    except ValueError:
        return (0, 0, 0)
    return (parsed + (0, 0, 0))[:3]


def wal_reset_safe(version: str | None = None) -> bool:
    """Return whether this SQLite includes the 2026 WAL-reset race fix."""

    current = _version_tuple(version or sqlite3.sqlite_version)
    if current >= (3, 51, 3):
        return True
    if (3, 50, 7) <= current < (3, 51, 0):
        return True
    return (3, 44, 6) <= current < (3, 45, 0)


def runtime_report() -> dict[str, object]:
    version = sqlite3.sqlite_version
    return {
        "version": version,
        "wal_reset_safe": wal_reset_safe(version),
        "minimum": "3.51.3+ (or fixed backport 3.50.7 / 3.44.6)",
    }
