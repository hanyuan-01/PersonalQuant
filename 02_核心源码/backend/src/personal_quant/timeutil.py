from __future__ import annotations

import time
from datetime import UTC, datetime


def utc_now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="microseconds")


def utc_from_ns(ns: int) -> str:
    return datetime.fromtimestamp(ns / 1_000_000_000, tz=UTC).isoformat(timespec="microseconds")


def now_ns() -> int:
    return time.time_ns()


def iso_after_ms(ms: int) -> str:
    return utc_from_ns(time.time_ns() + ms * 1_000_000)


def iso_after_seconds(seconds: float) -> str:
    return utc_from_ns(time.time_ns() + int(seconds * 1_000_000_000))
