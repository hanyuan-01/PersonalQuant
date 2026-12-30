"""baostock fallback/cross-check adapter for A-share daily bars (fixed package version)."""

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

BAOSTOCK_VERSION = "0.9.4"
BAOSTOCK_URL = "http://baostock.com/baostock/index.php/%E9%A6%96%E9%A1%B5"
BAOSTOCK_LICENSE = "BSD-3-Clause"
_FIELDS = "date,code,open,high,low,close,preclose,volume,amount,adjustflag,turn,tradestatus,isST"
_ADJUST_FLAG = {"hfq": "1", "qfq": "2", "none": "3"}


def to_baostock_code(symbol: str) -> str:
    if len(symbol) != 6 or not symbol.isdigit():
        raise ValueError("symbol must be a six-digit A-share code")
    if symbol[0] in {"6", "9"}:
        return f"sh.{symbol}"
    if symbol[0] in {"0", "2", "3"}:
        return f"sz.{symbol}"
    raise ProviderError("BAOSTOCK_UNSUPPORTED_EXCHANGE", f"{symbol}: baostock has no BJ/special-prefix feed")


class BaostockProvider:
    name = "baostock"
    version = BAOSTOCK_VERSION
    license = BAOSTOCK_LICENSE

    def __init__(self, *, module: Any | None = None, sleep_fn: Callable[[float], None] = time.sleep) -> None:
        self._module = module
        self._sleep = sleep_fn

    def _bs(self) -> Any:
        if self._module is not None:
            return self._module
        try:
            return importlib.import_module("baostock")
        except Exception as exc:  # pragma: no cover - broken install only
            raise ProviderError("BAOSTOCK_IMPORT_FAILED", str(exc), retryable=False) from exc

    @staticmethod
    def _check_login(result: Any) -> None:
        if str(getattr(result, "error_code", "1")) != "0":
            raise ProviderError("BAOSTOCK_LOGIN_FAILED", str(getattr(result, "error_msg", result)))

    @staticmethod
    def _collect_result(result: Any) -> list[list[str]]:
        if str(getattr(result, "error_code", "1")) != "0":
            raise ProviderError("BAOSTOCK_QUERY_FAILED", str(getattr(result, "error_msg", result)))
        rows: list[list[str]] = []
        while result.next():
            rows.append(list(result.get_row_data()))
        if str(getattr(result, "error_code", "1")) != "0":
            raise ProviderError("BAOSTOCK_QUERY_FAILED", str(getattr(result, "error_msg", result)))
        return rows

    def fetch_daily(
        self,
        symbols: list[str],
        start_date: str,
        end_date: str,
        adjust_mode: str,
        *,
        sleep_fn: Callable[[float], None] | None = None,
        min_interval_s: float = 0.0,
        cancel_check: Callable[[], bool] | None = None,
    ) -> ProviderBatch:
        sleep = sleep_fn or self._sleep
        bs = self._bs()
        frames: list[pd.DataFrame] = []
        raw: list[RawRecord] = []
        logged_in = False
        try:
            login = bs.login()
            self._check_login(login)
            logged_in = True
            for index, symbol in enumerate(symbols):
                if cancel_check is not None and cancel_check():
                    raise ProviderError("CANCELLED", "cancelled before fetch", retryable=False)
                if index and min_interval_s > 0:
                    sleep(min_interval_s)
                code = to_baostock_code(symbol)
                fetched_at = utc_now_iso()
                query = bs.query_history_k_data_plus(
                    code,
                    _FIELDS,
                    start_date=start_date,
                    end_date=end_date,
                    frequency="d",
                    adjustflag=_ADJUST_FLAG[adjust_mode],
                )
                result_rows = self._collect_result(query)
                raw_frame = pd.DataFrame(result_rows, columns=query.fields)
                params = {
                    "code": code,
                    "fields": _FIELDS,
                    "start_date": start_date,
                    "end_date": end_date,
                    "frequency": "d",
                    "adjustflag": _ADJUST_FLAG[adjust_mode],
                }
                raw.append(
                    RawRecord(
                        kind="bars",
                        symbol=symbol,
                        provider=self.name,
                        version=self.version,
                        function="query_history_k_data_plus",
                        params=params,
                        fetched_at=fetched_at,
                        license=self.license,
                        source_url=BAOSTOCK_URL,
                        adjust_mode=adjust_mode,
                        rows=jsonable_records(raw_frame),
                    )
                )
                if raw_frame.empty:
                    normalized = pd.DataFrame(columns=NORMALIZED_COLUMNS)
                else:
                    normalized = raw_frame.copy()
                    # Suspended rows are represented by empty OHLC fields; remove only rows whose
                    # numeric fields are all blank, and keep any partial/malformed row for the gate.
                    numeric_text = normalized[["open", "high", "low", "close", "volume"]].apply(
                        lambda col: col.astype(str).str.strip()
                    )
                    all_blank = numeric_text.eq("").all(axis=1)
                    normalized = normalized.loc[~all_blank].copy()
                    normalized["symbol"] = symbol
                    for column in ("open", "high", "low", "close", "volume", "amount", "turn"):
                        normalized[column] = pd.to_numeric(normalized[column], errors="coerce")
                    normalized = normalized.rename(columns={"turn": "turnover"})
                    normalized["adjust_mode"] = adjust_mode
                    normalized["source"] = self.name
                    normalized = normalized[NORMALIZED_COLUMNS]
                frames.append(normalized)
        except ProviderError:
            raise
        except Exception as exc:
            raise ProviderError("BAOSTOCK_FETCH_FAILED", str(exc)) from exc
        finally:
            if logged_in:
                try:
                    bs.logout()
                except Exception:
                    pass
        empty = pd.DataFrame([{c: None for c in NORMALIZED_COLUMNS}]).iloc[0:0]
        combined = pd.concat(frames, ignore_index=True) if frames else empty
        return ProviderBatch(rows=combined, raw=raw)

    def fetch_calendar(
        self, start_date: str, end_date: str, *, cancel_check: Callable[[], bool] | None = None
    ) -> CalendarBatch:
        if cancel_check is not None and cancel_check():
            raise ProviderError("CANCELLED", "cancelled before calendar fetch", retryable=False)
        bs = self._bs()
        try:
            login = bs.login()
            self._check_login(login)
            try:
                result = bs.query_trade_dates(start_date=start_date, end_date=end_date)
                rows = self._collect_result(result)
            finally:
                try:
                    bs.logout()
                except Exception:
                    pass
        except ProviderError:
            raise
        except Exception as exc:
            raise ProviderError("BAOSTOCK_CALENDAR_FAILED", str(exc)) from exc
        raw = RawRecord(
            kind="calendar",
            symbol=None,
            provider=self.name,
            version=self.version,
            function="query_trade_dates",
            params={"start_date": start_date, "end_date": end_date},
            fetched_at=utc_now_iso(),
            license=self.license,
            source_url=BAOSTOCK_URL,
            adjust_mode=None,
            rows=rows,
        )
        dates: list[str] = []
        for row in rows:
            # query_trade_dates fields: calendar_date, is_trading_day
            if len(row) >= 2 and str(row[1]).strip() == "1":
                dates.append(str(row[0]))
        return CalendarBatch(dates=sorted(set(dates)), raw=[raw])
