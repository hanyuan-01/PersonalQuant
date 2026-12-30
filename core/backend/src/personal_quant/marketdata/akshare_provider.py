"""AKShare adapter for A-share daily bars (fixed package version).

The default endpoint is AKShare's Sina history interface. It is stable in the
pinned AKShare release and returns volume in shares plus turnover as a ratio;
the adapter normalizes both explicitly. The Eastmoney endpoint is kept as an
opt-in alternative and returns volume in lots and turnover in percent.
"""

from __future__ import annotations

import importlib
import time
from collections.abc import Callable
from typing import Any

import pandas as pd

from ..timeutil import utc_now_iso
from .contract import (
    NORMALIZED_COLUMNS,
    CalendarBatch,
    ProviderBatch,
    ProviderError,
    RawRecord,
    jsonable_records,
)

AKSHARE_VERSION = "1.20.88"
AKSHARE_URL = "https://akshare.akfamily.xyz/data/stock/stock.html"
AKSHARE_LICENSE = "MIT"

_EM_COLUMN_MAP = {
    "日期": "date",
    "开盘": "open",
    "最高": "high",
    "最低": "low",
    "收盘": "close",
    "成交量": "volume",
    "成交额": "amount",
    "换手率": "turnover",
}

_SINA_COLUMN_MAP = {
    "date": "date",
    "open": "open",
    "high": "high",
    "low": "low",
    "close": "close",
    "volume": "volume",
    "amount": "amount",
    "turnover": "turnover",
}


def to_sina_symbol(symbol: str) -> str:
    """Map a six-digit A-share code to the Sina ``sh``/``sz`` symbol form."""
    if len(symbol) != 6 or not symbol.isdigit():
        raise ProviderError("AKSHARE_UNSUPPORTED_SYMBOL", f"invalid A-share symbol: {symbol!r}", retryable=False)
    if symbol[0] in {"6", "9"}:
        return f"sh{symbol}"
    if symbol[0] in {"0", "2", "3"}:
        return f"sz{symbol}"
    raise ProviderError(
        "AKSHARE_UNSUPPORTED_EXCHANGE", f"Sina daily history is not wired for symbol {symbol}", retryable=False
    )


class AKShareProvider:
    name = "akshare"
    version = AKSHARE_VERSION
    license = AKSHARE_LICENSE

    def __init__(
        self,
        *,
        history_fn: Callable[..., pd.DataFrame] | None = None,
        calendar_fn: Callable[..., pd.DataFrame] | None = None,
        endpoint: str = "sina",
    ) -> None:
        if endpoint not in {"sina", "eastmoney"}:
            raise ValueError(f"unknown AKShare endpoint: {endpoint!r}")
        self.endpoint = endpoint
        self.history_function = "stock_zh_a_hist_sina" if endpoint == "sina" else "stock_zh_a_hist_em"
        self.calendar_function = "calendar_trade_date_hist_sina"
        self._history_fn = history_fn
        self._calendar_fn = calendar_fn

    def _ak(self) -> Any:
        try:
            return importlib.import_module("akshare")
        except Exception as exc:  # pragma: no cover - exercised only in a broken installation
            raise ProviderError("AKSHARE_IMPORT_FAILED", str(exc), retryable=False) from exc

    def _raw_history(self, symbol: str, start_date: str, end_date: str, adjust_mode: str) -> pd.DataFrame:
        adjust = "" if adjust_mode == "none" else adjust_mode
        try:
            if self.endpoint == "sina":
                fn = self._history_fn or self._ak().stock_zh_a_hist_sina
                params: dict[str, Any] = {
                    "symbol": to_sina_symbol(symbol), "period": "daily",
                    "start_date": start_date.replace("-", ""), "end_date": end_date.replace("-", ""),
                    "adjust": adjust,
                }
            else:
                fn = self._history_fn or self._ak().stock_zh_a_hist_em
                params = {
                    "symbol": symbol, "period": "daily",
                    "start_date": start_date.replace("-", ""), "end_date": end_date.replace("-", ""),
                    "adjust": adjust,
                }
            frame = fn(**params)
        except ProviderError:
            raise
        except Exception as exc:
            raise ProviderError("AKSHARE_FETCH_FAILED", f"{symbol}: {exc}") from exc
        if not isinstance(frame, pd.DataFrame):
            raise ProviderError("AKSHARE_BAD_RESPONSE", f"{symbol}: response is not a DataFrame")
        return frame

    def fetch_daily(
        self,
        symbols: list[str],
        start_date: str,
        end_date: str,
        adjust_mode: str,
        *,
        sleep_fn: Callable[[float], None] = time.sleep,
        min_interval_s: float = 0.0,
        cancel_check: Callable[[], bool] | None = None,
    ) -> ProviderBatch:
        """Fetch and normalize bars; output volume is always shares and turnover percent."""
        frames: list[pd.DataFrame] = []
        raw: list[RawRecord] = []
        for index, symbol in enumerate(symbols):
            if cancel_check is not None and cancel_check():
                raise ProviderError("CANCELLED", "cancelled before fetch", retryable=False)
            if index and min_interval_s > 0:
                sleep_fn(min_interval_s)
            fetched_at = utc_now_iso()
            frame = self._raw_history(symbol, start_date, end_date, adjust_mode)
            params: dict[str, Any] = {
                "symbol": to_sina_symbol(symbol) if self.endpoint == "sina" else symbol,
                "period": "daily",
                "start_date": start_date.replace("-", ""),
                "end_date": end_date.replace("-", ""),
                "adjust": "" if adjust_mode == "none" else adjust_mode,
            }
            raw.append(
                RawRecord(
                    kind="bars",
                    symbol=symbol,
                    provider=self.name,
                    version=self.version,
                    function=self.history_function,
                    params=params,
                    fetched_at=fetched_at,
                    license=self.license,
                    source_url=AKSHARE_URL,
                    adjust_mode=adjust_mode,
                    rows=jsonable_records(frame),
                )
            )
            column_map = _SINA_COLUMN_MAP if self.endpoint == "sina" else _EM_COLUMN_MAP
            missing = [label for label in column_map if label not in frame.columns]
            if missing:
                raise ProviderError("AKSHARE_SCHEMA_CHANGED", f"{symbol}: missing columns {missing}", retryable=False)
            normalized = frame[list(column_map)].rename(columns=column_map).copy()
            normalized["symbol"] = symbol
            normalized["date"] = pd.to_datetime(normalized["date"], errors="coerce").dt.strftime("%Y-%m-%d")
            for column in ("open", "high", "low", "close", "volume", "amount", "turnover"):
                normalized[column] = pd.to_numeric(normalized[column], errors="coerce")
            # Unit conversion is endpoint-specific. Sina reports shares and turnover as a
            # ratio; Eastmoney reports lots and turnover in percent.
            if self.endpoint == "eastmoney":
                normalized["volume"] = normalized["volume"] * 100.0
            else:
                normalized["turnover"] = normalized["turnover"] * 100.0
            normalized["adjust_mode"] = adjust_mode
            normalized["source"] = self.name
            frames.append(normalized[NORMALIZED_COLUMNS])
        empty = pd.DataFrame([{c: None for c in NORMALIZED_COLUMNS}]).iloc[0:0]
        combined = pd.concat(frames, ignore_index=True) if frames else empty
        return ProviderBatch(rows=combined, raw=raw)

    def fetch_calendar(
        self, start_date: str, end_date: str, *, cancel_check: Callable[[], bool] | None = None
    ) -> CalendarBatch:
        if cancel_check is not None and cancel_check():
            raise ProviderError("CANCELLED", "cancelled before calendar fetch", retryable=False)
        fn = self._calendar_fn or self._ak().calendar_trade_date_hist_sina
        fetched_at = utc_now_iso()
        try:
            frame = fn()
        except Exception as exc:
            raise ProviderError("AKSHARE_CALENDAR_FAILED", str(exc)) from exc
        if not isinstance(frame, pd.DataFrame) or "trade_date" not in frame.columns:
            raise ProviderError("AKSHARE_CALENDAR_SCHEMA_CHANGED", "missing trade_date column", retryable=False)
        raw = RawRecord(
            kind="calendar",
            symbol=None,
            provider=self.name,
            version=self.version,
            function=self.calendar_function,
            params={"start_date": start_date, "end_date": end_date},
            fetched_at=fetched_at,
            license=self.license,
            source_url=AKSHARE_URL,
            adjust_mode=None,
            rows=jsonable_records(frame),
        )
        dates = pd.to_datetime(frame["trade_date"], errors="coerce").dt.strftime("%Y-%m-%d")
        selected = sorted({
            str(value) for value in dates.dropna().tolist() if start_date <= str(value) <= end_date
        })
        return CalendarBatch(dates=selected, raw=[raw])


def make_akshare_provider() -> AKShareProvider:
    return AKShareProvider()
