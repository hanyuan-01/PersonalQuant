"""Provider-neutral A-share daily bar contract.

All prices are CNY per share, volume is in shares (not lots), amount is in CNY and
turnover is percent.  ``adjust_mode`` is one of ``none``, ``qfq`` or ``hfq``.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Protocol

import pandas as pd

ADJUST_MODES = ("none", "qfq", "hfq")
NORMALIZED_COLUMNS = [
    "symbol",
    "date",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "amount",
    "turnover",
    "adjust_mode",
    "source",
]
NUMERIC_COLUMNS = ["open", "high", "low", "close", "volume", "amount", "turnover"]


class ProviderError(RuntimeError):
    """A provider call failed. ``retryable`` drives bounded retries and fallback."""

    def __init__(self, code: str, detail: str, *, retryable: bool = True) -> None:
        self.code = code
        self.detail = detail
        self.retryable = retryable
        super().__init__(f"{code}: {detail}")


def canonical_json_bytes(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")


def sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def jsonable_records(frame: pd.DataFrame) -> list[dict[str, Any]]:
    """Convert provider raw rows into JSON-safe records without losing timestamps/dates."""
    text = frame.to_json(orient="records", force_ascii=False, date_format="iso")
    records = json.loads(text)
    assert isinstance(records, list)
    return records


@dataclass(frozen=True)
class RawRecord:
    """Original provider response retained for provenance and quarantine."""

    kind: str
    symbol: str | None
    provider: str
    version: str
    function: str
    params: dict[str, str]
    fetched_at: str
    license: str
    source_url: str
    adjust_mode: str | None
    rows: list[Any] = field(default_factory=list)

    @property
    def content_sha256(self) -> str:
        return sha256_bytes(canonical_json_bytes({"kind": self.kind, "rows": self.rows}))

    def to_json_obj(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "symbol": self.symbol,
            "provider": self.provider,
            "version": self.version,
            "function": self.function,
            "params": self.params,
            "fetched_at": self.fetched_at,
            "license": self.license,
            "source_url": self.source_url,
            "adjust_mode": self.adjust_mode,
            "sha256": self.content_sha256,
            "rows": self.rows,
        }


@dataclass
class ProviderBatch:
    rows: pd.DataFrame
    raw: list[RawRecord]


@dataclass
class CalendarBatch:
    dates: list[str]
    raw: list[RawRecord]


class MarketDataProvider(Protocol):
    name: str
    version: str
    license: str

    def fetch_daily(
        self,
        symbols: list[str],
        start_date: str,
        end_date: str,
        adjust_mode: str,
        *,
        sleep_fn: Callable[[float], None] = ...,
        min_interval_s: float = 0.0,
        cancel_check: Callable[[], bool] | None = None,
    ) -> ProviderBatch: ...

    def fetch_calendar(
        self,
        start_date: str,
        end_date: str,
        *,
        cancel_check: Callable[[], bool] | None = None,
    ) -> CalendarBatch: ...


def empty_normalized_frame() -> pd.DataFrame:
    return pd.DataFrame({column: pd.Series(dtype="object" if column in {"symbol", "date", "adjust_mode", "source"}
                                             else "float64") for column in NORMALIZED_COLUMNS})
