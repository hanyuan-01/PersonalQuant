"""Point-in-time read-only data access for strategy research."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date, datetime
from zoneinfo import ZoneInfo

import pandas as pd

from .contract import (
    SYMBOL_PATTERN,
    HistorySpec,
    StrategyContractError,
    StrategyDataError,
)

MARKET_TZ = ZoneInfo("Asia/Shanghai")
MARKET_CLOSE_HOUR = 15
DEFAULT_HISTORY_FIELDS = (
    "symbol",
    "date",
    "bar_close_ts",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "amount",
    "turnover",
)
_BASE_COLUMNS = (
    "symbol",
    "date",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "amount",
    "turnover",
)


def normalize_as_of(value: str) -> tuple[str, datetime]:
    """Normalize an as-of value to Asia/Shanghai; reject naive datetimes.

    A date-only value means the A-share close (15:00 Asia/Shanghai) on that day.
    A timestamp before 15:00 therefore cannot see that day's daily bar.
    """
    if not isinstance(value, str) or not value.strip():
        raise StrategyContractError("INVALID_AS_OF", "as_of must be a non-empty ISO date/timestamp")
    text = value.strip()
    try:
        if len(text) == 10 and text[4] == "-" and text[7] == "-":
            day = date.fromisoformat(text)
            moment = datetime(day.year, day.month, day.day, MARKET_CLOSE_HOUR, 0, 0, tzinfo=MARKET_TZ)
        else:
            moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
            if moment.tzinfo is None:
                raise StrategyContractError("INVALID_AS_OF", "as_of timestamp must include a timezone")
            moment = moment.astimezone(MARKET_TZ)
    except ValueError as exc:
        raise StrategyContractError("INVALID_AS_OF", f"invalid ISO date/timestamp: {value!r}") from exc
    return moment.isoformat(timespec="seconds"), moment


def bar_close_timestamp(day: str) -> str:
    """Return the canonical close timestamp for one A-share daily bar."""
    try:
        date.fromisoformat(day)
    except ValueError as exc:
        raise StrategyDataError("INVALID_BAR_DATE", f"invalid bar date: {day!r}") from exc
    return f"{day}T{MARKET_CLOSE_HOUR:02d}:00:00+08:00"


def _empty_frame() -> pd.DataFrame:
    return pd.DataFrame(columns=list(_BASE_COLUMNS))


def _normalize_frame(symbol: str, frame: pd.DataFrame) -> pd.DataFrame:
    if frame is None or frame.empty:
        return _empty_frame()
    missing = [column for column in _BASE_COLUMNS if column not in frame.columns]
    if missing:
        raise StrategyDataError("INVALID_MARKET_FRAME", f"missing columns: {', '.join(missing)}")
    out = frame.copy()
    try:
        out["date"] = pd.to_datetime(out["date"]).dt.strftime("%Y-%m-%d")
    except Exception as exc:
        raise StrategyDataError("INVALID_BAR_DATE", f"{symbol}: cannot parse date column: {exc}") from exc
    if out["date"].isna().any():
        raise StrategyDataError("INVALID_BAR_DATE", f"{symbol}: date column contains missing/invalid dates")
    out["symbol"] = symbol
    for column in ("open", "high", "low", "close", "volume", "amount", "turnover"):
        out[column] = pd.to_numeric(out[column], errors="coerce")
        if out[column].isna().any():
            raise StrategyDataError("INVALID_MARKET_FRAME", f"{symbol}: {column} contains non-numeric values")
    return out[list(_BASE_COLUMNS)].sort_values("date", kind="stable").reset_index(drop=True)


class AsOfDataView:
    """Immutable, already-filtered frames indexed by symbol.

    Frames are filtered once at construction and only eligible rows are retained; the
    strategy-facing context never receives a reference to the original frames.
    """

    def __init__(
        self,
        frames: Mapping[str, pd.DataFrame],
        *,
        as_of: str,
        requested_symbols: Sequence[str],
        dataset_version: str | None = None,
        source_kind: str = "synthetic",
    ) -> None:
        self._as_of_text, self._as_of_dt = normalize_as_of(as_of)
        self.dataset_version = dataset_version
        self.source_kind = source_kind
        symbols = tuple(sorted(dict.fromkeys(str(item) for item in requested_symbols)))
        if not symbols:
            raise StrategyDataError("EMPTY_UNIVERSE", "at least one symbol is required")
        bad = [symbol for symbol in symbols if not SYMBOL_PATTERN.fullmatch(symbol)]
        if bad:
            raise StrategyDataError("INVALID_SYMBOL", f"symbols must be 6 digits: {', '.join(bad)}")
        self._requested = symbols
        eligible: dict[str, pd.DataFrame] = {}
        for symbol in symbols:
            normalized = _normalize_frame(symbol, frames.get(symbol, _empty_frame()))
            if normalized.empty:
                eligible[symbol] = normalized
                continue
            close_moments = [
                datetime.fromisoformat(f"{day}T{MARKET_CLOSE_HOUR:02d}:00:00+08:00")
                for day in normalized["date"]
            ]
            mask = [moment <= self._as_of_dt for moment in close_moments]
            eligible[symbol] = normalized.loc[mask].reset_index(drop=True)
        self._eligible = eligible
        dates = sorted({str(day) for frame in eligible.values() for day in frame["date"].tolist()})
        self._calendar = tuple(dates)

    @property
    def as_of(self) -> str:
        return self._as_of_text

    def universe(self) -> tuple[str, ...]:
        return self._requested

    def calendar(self) -> tuple[str, ...]:
        return self._calendar

    def history(
        self,
        symbol: str,
        *,
        lookback: int | None = None,
        fields: tuple[str, ...] | None = None,
    ) -> pd.DataFrame:
        if symbol not in self._eligible:
            raise StrategyDataError("UNKNOWN_SYMBOL", f"{symbol!r} is not in the requested universe")
        frame = self._eligible[symbol]
        if lookback is not None:
            if isinstance(lookback, bool) or not isinstance(lookback, int) or lookback < 1:
                raise StrategyContractError("INVALID_LOOKBACK", "lookback must be a positive integer")
            frame = frame.tail(lookback)
        out = frame.copy()
        out["bar_close_ts"] = out["date"].map(bar_close_timestamp) if not out.empty else pd.Series(dtype=str)
        selected = DEFAULT_HISTORY_FIELDS if fields is None else tuple(fields)
        unknown = [column for column in selected if column not in DEFAULT_HISTORY_FIELDS]
        if unknown:
            raise StrategyDataError("UNKNOWN_FIELD", f"unknown history field(s): {', '.join(unknown)}")
        return out[list(selected)].reset_index(drop=True)


class StrategyContext:
    """Read-only strategy context that enforces the strategy's HistorySpec."""

    __slots__ = ("_history_spec", "_view")

    def __init__(self, view: AsOfDataView, history_spec: HistorySpec) -> None:
        self._view = view
        self._history_spec = history_spec

    @property
    def as_of(self) -> str:
        return self._view.as_of

    @property
    def dataset_version(self) -> str | None:
        return self._view.dataset_version

    @property
    def source_kind(self) -> str:
        return self._view.source_kind

    @property
    def history_spec(self) -> HistorySpec:
        return self._history_spec

    def history(
        self,
        symbol: str,
        lookback: int | None = None,
        fields: tuple[str, ...] | None = None,
    ) -> pd.DataFrame:
        limit = self._history_spec.lookback_bars if lookback is None else lookback
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise StrategyContractError("INVALID_LOOKBACK", "lookback must be a positive integer")
        if limit > self._history_spec.lookback_bars:
            raise StrategyContractError(
                "LOOKBACK_EXCEEDS_CONTRACT",
                f"requested lookback {limit} exceeds {self._history_spec.lookback_bars}",
            )
        return self._view.history(symbol, lookback=limit, fields=fields)

    def calendar(self) -> tuple[str, ...]:
        return self._view.calendar()

    def universe(self) -> tuple[str, ...]:
        return self._view.universe()
