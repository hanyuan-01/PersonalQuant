"""Offline M1 contract, provider, quality, storage and collector regression tests.

The single real-network smoke test is marked ``network`` and excluded by the default
``pytest`` addopts; run it explicitly with ``pytest -m network``.
"""

from __future__ import annotations

import json
from collections import deque
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from personal_quant.marketdata.akshare_provider import AKShareProvider, to_sina_symbol
from personal_quant.marketdata.baostock_provider import BaostockProvider, to_baostock_code
from personal_quant.marketdata.collector import run_collection_task
from personal_quant.marketdata.contract import (
    NORMALIZED_COLUMNS,
    CalendarBatch,
    ProviderBatch,
    ProviderError,
    RawRecord,
    jsonable_records,
)
from personal_quant.marketdata.crosscheck import compare_batches
from personal_quant.marketdata.quality import validate_frame
from personal_quant.marketdata.store import (
    DatasetIntegrityError,
    DatasetStore,
    dataset_identity_hash,
    dataset_version_from_hash,
    raw_index_sha256,
)

DATES = ["2024-01-02", "2024-01-03", "2024-01-04"]
SIX_DATES = ["2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05", "2024-01-08", "2024-01-09"]
SYMBOLS = ["600519"]


def make_frame(
    *,
    dates: list[str] | None = None,
    symbols: list[str] | None = None,
    source: str = "akshare",
    adjust_mode: str = "none",
) -> pd.DataFrame:
    dates = dates or DATES
    symbols = symbols or SYMBOLS
    rows: list[dict[str, Any]] = []
    for symbol in symbols:
        for index, day in enumerate(dates):
            price = 10.0 + index * 0.1
            volume = 10000.0
            rows.append(
                {
                    "symbol": symbol,
                    "date": day,
                    "open": price - 0.05,
                    "high": price + 0.10,
                    "low": price - 0.15,
                    "close": price,
                    "volume": volume,
                    "amount": price * volume,
                    "turnover": 1.0,
                    "adjust_mode": adjust_mode,
                    "source": source,
                }
            )
    return pd.DataFrame(rows, columns=NORMALIZED_COLUMNS)


class FakeProvider:
    def __init__(
        self,
        name: str,
        frame: pd.DataFrame,
        calendar: list[str] | None = None,
        *,
        daily_errors: list[ProviderError | None] | None = None,
        calendar_errors: list[ProviderError | None] | None = None,
    ) -> None:
        self.name = name
        self.version = f"{name}-fixture-1"
        self.license = "TEST-ONLY"
        self.frame = frame.copy()
        self.calendar = list(DATES if calendar is None else calendar)
        self.daily_errors = deque(daily_errors or [])
        self.calendar_errors = deque(calendar_errors or [])
        self.daily_calls: list[dict[str, Any]] = []
        self.calendar_calls = 0

    def _err(self, queue: deque[ProviderError | None]) -> ProviderError | None:
        if queue:
            return queue.popleft()
        return None

    def fetch_daily(
        self,
        symbols: list[str],
        start_date: str,
        end_date: str,
        adjust_mode: str,
        *,
        sleep_fn: Any = None,
        min_interval_s: float = 0.0,
        cancel_check: Any = None,
    ) -> ProviderBatch:
        self.daily_calls.append(
            {
                "symbols": list(symbols),
                "start_date": start_date,
                "end_date": end_date,
                "adjust_mode": adjust_mode,
                "min_interval_s": min_interval_s,
            }
        )
        if cancel_check is not None and cancel_check():
            raise ProviderError("CANCELLED", "cancelled before fake daily fetch", retryable=False)
        error = self._err(self.daily_errors)
        if error is not None:
            raise error
        rows = self.frame.copy()
        rows["source"] = self.name
        record = RawRecord(
            kind="bars",
            symbol=None,
            provider=self.name,
            version=self.version,
            function="fixture_daily",
            params={"symbols": ",".join(symbols), "adjust": adjust_mode},
            fetched_at="2024-01-05T00:00:00+00:00",
            license=self.license,
            source_url="https://example.invalid/fixture",
            adjust_mode=adjust_mode,
            rows=jsonable_records(rows),
        )
        return ProviderBatch(rows=rows, raw=[record])

    def fetch_calendar(
        self, start_date: str, end_date: str, *, cancel_check: Any = None
    ) -> CalendarBatch:
        self.calendar_calls += 1
        if cancel_check is not None and cancel_check():
            raise ProviderError("CANCELLED", "cancelled before fake calendar fetch", retryable=False)
        error = self._err(self.calendar_errors)
        if error is not None:
            raise error
        dates = [day for day in self.calendar if start_date <= day <= end_date]
        record = RawRecord(
            kind="calendar",
            symbol=None,
            provider=self.name,
            version=self.version,
            function="fixture_calendar",
            params={"start_date": start_date, "end_date": end_date},
            fetched_at="2024-01-05T00:00:00+00:00",
            license=self.license,
            source_url="https://example.invalid/fixture",
            adjust_mode=None,
            rows=[{"trade_date": day} for day in dates],
        )
        return CalendarBatch(dates=dates, raw=[record])


def quality(
    frame: pd.DataFrame,
    *,
    calendar: list[str] | None = None,
    symbols: list[str] | None = None,
    missing_evidence: list[dict[str, Any]] | None = None,
) -> Any:
    sessions = list(DATES if calendar is None else calendar)
    return validate_frame(
        frame,
        symbols=list(SYMBOLS if symbols is None else symbols),
        start_date=DATES[0],
        end_date=sessions[-1] if sessions else DATES[-1],
        adjust_mode="none",
        trading_calendar=sessions,
        missing_evidence=missing_evidence,
    )


def make_task(
    tmp_path: Path,
    *,
    request_id: str = "req-data-1",
    run_id: str = "run-data-1",
    job_id: int = 1,
    primary: str = "akshare",
    fallback: str | None = "baostock",
    cross_check: bool = False,
    max_attempts: int = 2,
    retry_base_s: float = 0.25,
    max_job_attempts: int = 2,
    cancel: bool = False,
) -> dict[str, Any]:
    cancel_file = tmp_path / "cancel.json"
    if cancel:
        cancel_file.write_text("{}", encoding="utf-8")
    return {
        "request_id": request_id,
        "run_id": run_id,
        "job_id": job_id,
        "data_dir": str(tmp_path / "marketdata"),
        "cancel_file": str(cancel_file),
        "collect": {
            "symbols": list(SYMBOLS),
            "start_date": DATES[0],
            "end_date": DATES[-1],
            "adjust": "none",
            "primary": primary,
            "fallback": fallback,
            "cross_check": cross_check,
            "min_interval_s": 0.0,
            "max_attempts": max_attempts,
            "retry_base_s": retry_base_s,
            "max_job_attempts": max_job_attempts,
        },
    }


def error(code: str = "TEMPORARY", *, retryable: bool = True) -> ProviderError:
    return ProviderError(code, f"{code} fixture", retryable=retryable)


# --------------------------------------------------------------------------- providers


def test_akshare_adapter_normalizes_units_and_calls() -> None:
    calls: list[dict[str, Any]] = []

    def history(**kwargs: Any) -> pd.DataFrame:
        calls.append(kwargs)
        return pd.DataFrame(
            {
                "日期": ["2024-01-02"],
                "开盘": [10.0],
                "最高": [10.5],
                "最低": [9.8],
                "收盘": [10.2],
                "成交量": [123],  # lots (手)
                "成交额": [125000.0],
                "换手率": [1.2],
            }
        )

    def calendar() -> pd.DataFrame:
        return pd.DataFrame({"trade_date": ["2024-01-01", "2024-01-02", "2024-01-03", "2025-01-01"]})

    provider = AKShareProvider(history_fn=history, calendar_fn=calendar, endpoint="eastmoney")
    batch = provider.fetch_daily(["600519"], "2024-01-02", "2024-01-03", "qfq")
    assert calls[0]["adjust"] == "qfq"
    assert calls[0]["start_date"] == "20240102"
    row = batch.rows.iloc[0]
    assert row["symbol"] == "600519"
    assert row["date"] == "2024-01-02"
    assert row["volume"] == 12300.0  # shares, not lots
    assert row["source"] == "akshare"
    assert row["adjust_mode"] == "qfq"
    assert batch.raw[0].license == "MIT"
    assert batch.raw[0].rows[0]["收盘"] == 10.2  # original provider fields are retained
    cal = provider.fetch_calendar("2024-01-01", "2024-01-02")
    assert cal.dates == ["2024-01-01", "2024-01-02"]
    assert cal.raw[0].kind == "calendar"
    assert cal.raw[0].function == "calendar_trade_date_hist_sina"
    assert batch.raw[0].function == "stock_zh_a_hist_em"

    provider.fetch_daily(["600519"], "2024-01-02", "2024-01-02", "none")
    assert calls[-1]["adjust"] == ""


def test_akshare_sina_default_normalizes_shares_and_ratio_turnover() -> None:
    calls: list[dict[str, Any]] = []

    def history(**kwargs: Any) -> pd.DataFrame:
        calls.append(kwargs)
        return pd.DataFrame(
            {
                "date": ["2024-01-02"],
                "open": [10.0],
                "high": [10.5],
                "low": [9.8],
                "close": [10.2],
                "volume": [12300.0],  # Sina reports shares
                "amount": [125000.0],
                "turnover": [0.012],  # Sina reports a ratio
                "outstanding_share": [1_000_000.0],
            }
        )

    def calendar() -> pd.DataFrame:
        return pd.DataFrame({"trade_date": ["2024-01-01", "2024-01-02", "2024-01-03"]})

    provider = AKShareProvider(history_fn=history, calendar_fn=calendar)
    batch = provider.fetch_daily(["600519"], "2024-01-02", "2024-01-03", "qfq")
    assert calls[0]["symbol"] == "sh600519"
    assert calls[0]["adjust"] == "qfq"
    assert calls[0]["start_date"] == "20240102"
    row = batch.rows.iloc[0]
    assert row["symbol"] == "600519"
    assert row["volume"] == 12300.0
    assert row["turnover"] == pytest.approx(1.2)
    assert row["adjust_mode"] == "qfq"
    assert batch.raw[0].function == "stock_zh_a_hist_sina"
    assert batch.raw[0].params["symbol"] == "sh600519"
    assert batch.raw[0].rows[0]["outstanding_share"] == 1_000_000.0
    assert to_sina_symbol("000001") == "sz000001"
    cal = provider.fetch_calendar("2024-01-01", "2024-01-02")
    assert cal.dates == ["2024-01-01", "2024-01-02"]
    assert cal.raw[0].function == "calendar_trade_date_hist_sina"


def test_akshare_schema_change_is_non_retryable() -> None:
    provider = AKShareProvider(history_fn=lambda **_: pd.DataFrame({"date": ["2024-01-02"]}))
    with pytest.raises(ProviderError) as info:
        provider.fetch_daily(["600519"], "2024-01-02", "2024-01-02", "none")
    assert info.value.code == "AKSHARE_SCHEMA_CHANGED"
    assert info.value.retryable is False


class FakeBSResult:
    def __init__(self, rows: list[list[str]], fields: list[str] | None = None, error_code: str = "0") -> None:
        self._rows = deque(rows)
        self.fields = fields or []
        self.error_code = error_code
        self.error_msg = "fixture error" if error_code != "0" else ""
        self._current: list[str] = []

    def next(self) -> bool:
        if not self._rows:
            return False
        self._current = self._rows.popleft()
        return True

    def get_row_data(self) -> list[str]:
        return list(self._current)


class FakeBaostockModule:
    def __init__(self) -> None:
        self.logins = 0
        self.logouts = 0
        self.history_args: list[dict[str, Any]] = []
        self.fail_query = False
        self.rows = [
            ["2024-01-02", "sh.600519", "10", "10.5", "9.8", "10.2", "10", "12300", "125000", "3", "1.2", "1", "0"],
            # Suspended provider row: all OHLCV fields blank -> omitted, not silently treated as a valid bar.
            ["2024-01-03", "sh.600519", "", "", "", "", "", "", "", "3", "", "0", "0"],
        ]

    def login(self) -> Any:
        self.logins += 1
        return FakeBSResult([], error_code="0")

    def logout(self) -> Any:
        self.logouts += 1
        return None

    def query_history_k_data_plus(self, code: str, fields: str, **kwargs: Any) -> FakeBSResult:
        self.history_args.append({"code": code, "fields": fields, **kwargs})
        if self.fail_query:
            return FakeBSResult([], fields=list(fields.split(",")), error_code="10001")
        return FakeBSResult(self.rows, fields=list(fields.split(",")))

    def query_trade_dates(self, **kwargs: Any) -> FakeBSResult:
        return FakeBSResult(
            [["2024-01-02", "1"], ["2024-01-03", "1"], ["2024-01-06", "0"]],
            fields=["calendar_date", "is_trading_day"],
        )


def test_baostock_adapter_normalizes_and_logs_out() -> None:
    bs = FakeBaostockModule()
    provider = BaostockProvider(module=bs)
    batch = provider.fetch_daily(["600519"], "2024-01-02", "2024-01-03", "qfq", min_interval_s=0.5)
    assert bs.history_args[0]["code"] == "sh.600519"
    assert bs.history_args[0]["adjustflag"] == "2"
    assert bs.history_args[0]["frequency"] == "d"
    assert len(batch.rows) == 1  # all-blank suspended row omitted
    row = batch.rows.iloc[0]
    assert row["symbol"] == "600519"
    assert row["source"] == "baostock"
    assert row["turnover"] == pytest.approx(1.2)
    assert row["volume"] == pytest.approx(12300.0)
    assert batch.raw[0].license == "BSD-3-Clause"
    assert batch.raw[0].rows[0]["code"] == "sh.600519"
    assert bs.logins == 1 and bs.logouts == 1
    cal = provider.fetch_calendar("2024-01-02", "2024-01-03")
    assert cal.dates == ["2024-01-02", "2024-01-03"]
    assert bs.logouts == 2


def test_baostock_code_mapping_and_failure_paths() -> None:
    assert to_baostock_code("600519") == "sh.600519"
    assert to_baostock_code("000001") == "sz.000001"
    with pytest.raises(ProviderError) as info:
        to_baostock_code("830799")
    assert info.value.code == "BAOSTOCK_UNSUPPORTED_EXCHANGE"

    bs = FakeBaostockModule()
    bs.fail_query = True
    provider = BaostockProvider(module=bs)
    with pytest.raises(ProviderError) as info:
        provider.fetch_daily(["600519"], "2024-01-02", "2024-01-03", "none")
    assert info.value.code == "BAOSTOCK_QUERY_FAILED"
    assert bs.logouts == 1  # logout in finally even if query fails

    class LoginFailure:
        def login(self) -> Any:
            return FakeBSResult([], error_code="10000")

    with pytest.raises(ProviderError) as info:
        BaostockProvider(module=LoginFailure()).fetch_calendar("2024-01-02", "2024-01-03")
    assert info.value.code == "BAOSTOCK_LOGIN_FAILED"


# --------------------------------------------------------------------------- quality


def test_quality_accepts_clean_batch_and_point_in_time_missing_warning() -> None:
    result = quality(make_frame())
    assert result.passed and result.status == "PASSED"
    assert result.stats["row_count"] == 3

    gap = make_frame(dates=[day for day in SIX_DATES if day != "2024-01-05"])
    evidence = [
        {
            "symbol": "600519",
            "date": "2024-01-05",
            "reason": "suspended",
            "source": "exchange_announcement",
            "reference": "ANN-2024-0105",
            "source_version": "notice-2024-01-05-v2",
        }
    ]
    result = quality(gap, calendar=SIX_DATES, missing_evidence=evidence)
    assert result.passed and result.status == "PASSED_WITH_WARNINGS"
    assert result.stats["missing_bars"] == {"600519": 1}
    assert result.stats["evidenced_missing_bars"] == {"600519": ["2024-01-05"]}
    assert result.stats["unverified_missing_bars"] == {}
    assert result.stats["missing_evidence"][0]["reference"] == "ANN-2024-0105"
    assert result.stats["missing_evidence"][0]["source_version"] == "notice-2024-01-05-v2"
    assert any(item["code"] == "MISSING_BARS" for item in result.warnings)


@pytest.mark.parametrize(
    ("frame_dates", "missing"),
    [
        (SIX_DATES[1:], ["2024-01-02"]),
        (SIX_DATES[:-1], ["2024-01-09"]),
        ([day for day in SIX_DATES if day != "2024-01-04"], ["2024-01-04"]),
        (["2024-01-02"], SIX_DATES[1:]),
    ],
)
def test_quality_checks_first_middle_last_missing_over_whole_request_range(
    frame_dates: list[str], missing: list[str]
) -> None:
    frame = make_frame(dates=frame_dates)
    result = quality(frame, calendar=SIX_DATES)
    assert not result.passed
    codes = [item["code"] for item in result.errors]
    assert "UNVERIFIED_MISSING_BARS" in codes
    assert result.stats["unverified_missing_bars"]["600519"] == missing
    assert result.stats["missing_bars"]["600519"] == len(missing)
    assert result.stats["expected_sessions"] == len(SIX_DATES)


@pytest.mark.parametrize(
    ("frame_dates", "missing"),
    [
        (SIX_DATES[1:], ["2024-01-02"]),
        (SIX_DATES[:-1], ["2024-01-09"]),
        ([day for day in SIX_DATES if day != "2024-01-04"], ["2024-01-04"]),
    ],
)
def test_quality_accepts_evidenced_first_middle_last_missing(
    frame_dates: list[str], missing: list[str]
) -> None:
    evidence = [
        {
            "symbol": "600519",
            "start_date": missing[0],
            "end_date": missing[0],
            "reason": "suspended",
            "source": "exchange_announcement",
            "reference": f"ANN-{missing[0]}",
        }
    ]
    result = quality(make_frame(dates=frame_dates), calendar=SIX_DATES, missing_evidence=evidence)
    assert result.passed
    assert result.status == "PASSED_WITH_WARNINGS"
    assert result.stats["evidenced_missing_bars"] == {"600519": missing}
    assert result.stats["unverified_missing_bars"] == {}


def test_quality_missing_evidence_requires_traceable_provenance_and_supported_reason() -> None:
    frame = make_frame(dates=SIX_DATES[1:])
    missing_day = "2024-01-02"
    no_reference = [{"symbol": "600519", "date": missing_day, "reason": "suspended", "source": "exchange"}]
    result = quality(frame, calendar=SIX_DATES, missing_evidence=no_reference)
    assert not result.passed
    assert "MISSING_EVIDENCE_PROVENANCE" in [item["code"] for item in result.errors]
    assert result.stats["unverified_missing_bars"] == {"600519": [missing_day]}

    bad_reason = [
        {"symbol": "600519", "date": missing_day, "reason": "data_loss", "source": "exchange", "reference": "ANN-1"}
    ]
    result = quality(frame, calendar=SIX_DATES, missing_evidence=bad_reason)
    assert not result.passed
    assert "INVALID_MISSING_EVIDENCE" in [item["code"] for item in result.errors]
    assert result.stats["unverified_missing_bars"] == {"600519": [missing_day]}


def test_quality_accepts_evidenced_pre_listing_and_rejects_contradictory_boundary() -> None:
    frame = make_frame(symbols=["000001"])
    evidence = [
        {
            "symbol": "600519",
            "reason": "pre_listing",
            "listing_date": "2024-01-05",
            "source": "exchange_listing_notice",
            "reference": "IPO-600519",
        }
    ]
    result = quality(frame, symbols=["600519", "000001"], missing_evidence=evidence)
    assert result.passed
    assert result.status == "PASSED_WITH_WARNINGS"
    assert result.stats["evidenced_missing_bars"]["600519"] == ["2024-01-02", "2024-01-03", "2024-01-04"]
    assert "MISSING_SYMBOL" not in [item["code"] for item in result.errors]
    assert result.stats["missing_evidence"][0]["listing_date"] == "2024-01-05"

    contradictory = [{**evidence[0], "date": "2024-01-02", "listing_date": "2024-01-02"}]
    result = quality(frame, symbols=["600519", "000001"], missing_evidence=contradictory)
    assert not result.passed
    assert "INVALID_MISSING_EVIDENCE" in [item["code"] for item in result.errors]


def test_quality_accepts_evidenced_post_delisting_and_rejects_contradictory_boundary() -> None:
    frame = make_frame(dates=SIX_DATES[:3])
    evidence = [
        {
            "symbol": "600519",
            "reason": "post_delisting",
            "delisting_date": "2024-01-04",
            "source": "exchange_delisting_notice",
            "reference": "DELIST-600519",
        }
    ]
    result = quality(frame, calendar=SIX_DATES, missing_evidence=evidence)
    assert result.passed
    assert result.status == "PASSED_WITH_WARNINGS"
    assert result.stats["evidenced_missing_bars"]["600519"] == ["2024-01-05", "2024-01-08", "2024-01-09"]
    assert result.stats["unverified_missing_bars"] == {}

    contradictory = [{**evidence[0], "date": "2024-01-04", "delisting_date": "2024-01-04"}]
    result = quality(frame, calendar=SIX_DATES, missing_evidence=contradictory)
    assert not result.passed
    assert "INVALID_MISSING_EVIDENCE" in [item["code"] for item in result.errors]
    assert result.stats["unverified_missing_bars"] == {"600519": ["2024-01-05", "2024-01-08", "2024-01-09"]}

    # A requested symbol delisted before the whole request range may legitimately have
    # no rows at all, but only when every requested session carries explicit evidence.
    empty_frame = make_frame(dates=SIX_DATES, symbols=["000001"])
    whole_range = [
        {
            "symbol": "600519",
            "reason": "post_delisting",
            "delisting_date": "2024-01-01",
            "source": "exchange_delisting_notice",
            "reference": "DELIST-600519",
        }
    ]
    result = quality(empty_frame, symbols=["600519", "000001"], calendar=SIX_DATES, missing_evidence=whole_range)
    assert result.passed
    assert result.stats["evidenced_missing_bars"]["600519"] == SIX_DATES
    assert "MISSING_SYMBOL" not in [item["code"] for item in result.errors]


def test_quality_rejects_pre_listing_evidence_contradicted_by_observed_bars() -> None:
    # 600519 has real bars on 2024-01-02..04; claiming it was not listed until
    # 2024-01-05 is contradictory even though every requested session has a row.
    evidence = [
        {
            "symbol": "600519",
            "reason": "pre_listing",
            "listing_date": "2024-01-05",
            "source": "TEST exchange listing fixture",
            "reference": "IPO-600519",
        }
    ]
    result = quality(make_frame(dates=DATES), calendar=DATES, missing_evidence=evidence)
    assert not result.passed
    assert "EVIDENCE_CONTRADICTS_OBSERVED_DATA" in [item["code"] for item in result.errors]

    # A session before listing is covered, while bars on the listing date itself
    # are not before listing and therefore do not contradict the boundary.
    frame = make_frame(dates=DATES[1:])
    boundary_evidence = [
        {
            **evidence[0],
            "listing_date": DATES[1],
        }
    ]
    result = quality(frame, calendar=DATES, missing_evidence=boundary_evidence)
    assert result.passed
    assert result.stats["evidenced_missing_bars"]["600519"] == [DATES[0]]
    assert result.stats["unverified_missing_bars"] == {}

    result = quality(frame, calendar=DATES, missing_evidence=evidence)
    assert not result.passed
    assert "EVIDENCE_CONTRADICTS_OBSERVED_DATA" in [item["code"] for item in result.errors]


def test_quality_rejects_post_delisting_evidence_contradicted_by_observed_bars() -> None:
    evidence = [
        {
            "symbol": "600519",
            "reason": "post_delisting",
            "delisting_date": "2024-01-03",
            "source": "TEST exchange delisting fixture",
            "reference": "DELIST-600519",
        }
    ]
    result = quality(make_frame(dates=DATES), calendar=DATES, missing_evidence=evidence)
    assert not result.passed
    assert "EVIDENCE_CONTRADICTS_OBSERVED_DATA" in [item["code"] for item in result.errors]

    # A bar on the delisting date is still inside the listing period and allowed.
    frame = make_frame(dates=DATES[:2])
    boundary_evidence = [{**evidence[0], "delisting_date": DATES[1]}]
    result = quality(frame, calendar=DATES, missing_evidence=boundary_evidence)
    assert result.passed
    assert result.stats["evidenced_missing_bars"]["600519"] == [DATES[2]]
    assert result.stats["unverified_missing_bars"] == {}
    assert result.stats["missing_evidence"][0]["delisting_date"] == DATES[1]

    contradictory_boundary = [{**evidence[0], "delisting_date": DATES[0]}]
    result = quality(frame, calendar=DATES, missing_evidence=contradictory_boundary)
    assert not result.passed
    assert "EVIDENCE_CONTRADICTS_OBSERVED_DATA" in [item["code"] for item in result.errors]


def test_quality_requires_explicit_listing_and_delisting_boundaries() -> None:
    frame = make_frame(symbols=["000001"])
    for reason, field in (("pre_listing", "listing_date"), ("post_delisting", "delisting_date")):
        evidence = [
            {
                "symbol": "600519",
                "reason": reason,
                "source": "TEST exchange fixture",
                "reference": f"REF-{reason}",
            }
        ]
        result = quality(
            frame, symbols=["000001", "600519"], calendar=DATES, missing_evidence=evidence
        )
        assert not result.passed
        assert "MISSING_EVIDENCE_BOUNDARY" in [item["code"] for item in result.errors]
        assert any(field in item["detail"] for item in result.errors)
        assert result.stats["unverified_missing_bars"]["600519"] == DATES


@pytest.mark.parametrize(
    ("mutate", "code"),
    [
        (lambda f: f.assign(open=0.0), "NON_POSITIVE_PRICE"),
        (lambda f: f.assign(volume=-1.0), "NEGATIVE_VOLUME_OR_AMOUNT"),
        (lambda f: f.assign(amount=1.0), "UNIT_OR_AMOUNT_MISMATCH"),
        (lambda f: f.assign(open=f["close"], high=f["close"] - 1, low=f["close"] - 2), "INVALID_OHLC"),
        (lambda f: f.assign(adjust_mode="qfq"), "ADJUST_MODE_MISMATCH"),
        (lambda f: f.assign(source=" "), "MISSING_SOURCE"),
        (lambda f: f.assign(volume="not-a-number"), "NON_FINITE_OR_NON_NUMERIC_VALUE"),
    ],
)
def test_quality_rejects_invalid_values(mutate: Any, code: str) -> None:
    frame = make_frame()
    frame.loc[frame.index[0], "high"] = 10.0
    frame = mutate(frame)
    result = quality(frame)
    assert not result.passed
    assert code in [item["code"] for item in result.errors]


def test_quality_rejects_bad_dates_duplicates_and_non_trading_days() -> None:
    frame = make_frame()
    frame.loc[0, "date"] = "2024/01/02"
    result = quality(frame)
    assert not result.passed
    assert "INVALID_DATE" in [item["code"] for item in result.errors]

    duplicate = pd.concat([make_frame(), make_frame().iloc[[0]]], ignore_index=True)
    result = quality(duplicate)
    assert "DUPLICATE_BAR" in [item["code"] for item in result.errors]

    frame = make_frame()
    frame.loc[0, "date"] = "2024-01-06"
    result = quality(frame)
    assert "NON_TRADING_DAY" in [item["code"] for item in result.errors]
    assert "DATE_OUT_OF_RANGE" in [item["code"] for item in result.errors]

    result = quality(make_frame(), calendar=[])
    assert "MISSING_TRADING_CALENDAR" in [item["code"] for item in result.errors]

    result = quality(make_frame(symbols=["600519", "000001"]), symbols=["600519"])
    codes = [item["code"] for item in result.errors]
    assert "UNKNOWN_SYMBOL" in codes
    result = quality(make_frame(symbols=["000001"]), symbols=["600519"])
    assert "MISSING_SYMBOL" in [item["code"] for item in result.errors]

    bad = make_frame()
    bad.loc[0, "open"] = 0.0
    assert "NON_POSITIVE_PRICE" in [item["code"] for item in quality(bad).errors]


def test_quality_excessive_missing_bars_rejected_and_adjusted_prices_skip_unit_heuristic() -> None:
    frame = make_frame(dates=["2024-01-02", "2024-01-04"])
    # One of three sessions missing is 33.3% > 20% -> rejected.
    result = quality(frame)
    assert not result.passed
    assert "EXCESSIVE_MISSING_BARS" in [item["code"] for item in result.errors]

    adjusted = make_frame(adjust_mode="qfq")
    adjusted["amount"] = 1.0  # adjusted prices do not match unadjusted turnover amount
    result = validate_frame(
        adjusted, symbols=SYMBOLS, start_date=DATES[0], end_date=DATES[-1], adjust_mode="qfq",
        trading_calendar=DATES,
    )
    assert result.passed


# --------------------------------------------------------------------------- storage


def _metadata(*, symbols: list[str] | None = None) -> dict[str, Any]:
    return {
        "market": "CN", "asset": "a_share", "timeframe": "1d", "adjust_mode": "none",
        "start_date": DATES[0], "end_date": DATES[-1], "symbols": symbols or SYMBOLS,
        "request_id": "req-1", "fetched_at": "2024-01-05T00:00:00+00:00",
        "created_at": "2024-01-05T00:00:00+00:00",
        "quality": {"status": "PASSED", "errors": [], "warnings": []},
    }


def test_store_publish_verify_read_and_reproducible_version(tmp_path: Path) -> None:
    store = DatasetStore(tmp_path / "data")
    frame = make_frame(symbols=["600519", "000001"])
    metadata = _metadata(symbols=["600519", "000001"])
    published = store.publish_dataset(run_id="run-1", frame=frame, metadata=metadata)
    version = published["dataset_version"]
    assert version == dataset_version_from_hash(dataset_identity_hash(
        published["manifest"]["content_hash"], published["manifest"]["provenance_hash"]
    ))
    assert published["created"] is True
    manifest_path = Path(published["manifest_path"])
    original_bytes = manifest_path.read_bytes()
    manifest = store.verify_dataset(version)
    assert manifest["row_count"] == 6 and manifest["symbol_count"] == 2
    assert manifest["data_file"] == "data.parquet"
    assert (Path(tmp_path / "data") / "datasets" / version / "dataset.duckdb").exists()
    read = store.read_dataset(version, symbols=["000001"], start_date="2024-01-03", end_date=DATES[-1])
    assert len(read) == 2 and set(read["symbol"]) == {"000001"}
    assert list(store.read_dataset(version)["date"].unique()) == DATES
    listed = store.list_datasets()
    assert [item["dataset_version"] for item in listed] == [version]

    # Same normalized content with different request timestamps keeps the same version and
    # never overwrites the immutable manifest/bytes of the first publisher.
    again = store.publish_dataset(
        run_id="run-2", frame=frame.sample(frac=1.0, random_state=7),
        metadata={**metadata, "request_id": "req-2", "fetched_at": "2024-01-06T00:00:00+00:00",
                  "created_at": "2024-01-06T00:00:00+00:00", "quality": {"status": "PASSED_WITH_WARNINGS"}},
    )
    assert again["created"] is False and again["dataset_version"] == version
    assert again["manifest_sha256"] == published["manifest_sha256"]
    assert manifest_path.read_bytes() == original_bytes
    assert store.verify_dataset(version)["request_id"] == "req-1"


def test_store_provenance_identity_separates_evidence_versions(tmp_path: Path) -> None:
    """Same bars/request with different missing evidence must not reuse an old manifest."""
    store = DatasetStore(tmp_path / "data")
    frame = make_frame(symbols=["600519", "000001"])

    def metadata_for(source_version: str) -> dict[str, Any]:
        metadata = _metadata(symbols=["600519", "000001"])
        metadata["sources"] = [{"provider": "fixture", "version": "1.0", "role": "actual"}]
        metadata["quality"] = {
            "status": "PASSED_WITH_WARNINGS",
            "errors": [],
            "warnings": [{"code": "MISSING_BARS_EVIDENCED", "count": 1, "detail": "fixture"}],
            "stats": {
                "missing_evidence": [{
                    "symbol": "600519", "reason": "suspension", "start_date": DATES[1],
                    "end_date": DATES[1], "source": "exchange-notice", "reference": "ANN-1",
                    "source_version": source_version,
                }],
            },
        }
        return metadata

    first = store.publish_dataset(run_id="run-a", frame=frame, metadata=metadata_for("notice-v1"))
    second = store.publish_dataset(run_id="run-b", frame=frame, metadata=metadata_for("notice-v2"))
    assert first["dataset_version"] != second["dataset_version"]
    assert first["manifest"]["content_hash"] == second["manifest"]["content_hash"]
    assert first["manifest"]["provenance_hash"] != second["manifest"]["provenance_hash"]
    assert first["manifest"]["provenance"]["missing_evidence"][0]["source_version"] == "notice-v1"
    assert second["manifest"]["provenance"]["missing_evidence"][0]["source_version"] == "notice-v2"
    assert store.verify_dataset(first["dataset_version"])["provenance_hash"] == first["manifest"]["provenance_hash"]
    assert store.verify_dataset(second["dataset_version"])["provenance_hash"] == second["manifest"]["provenance_hash"]

    replay = store.publish_dataset(run_id="run-c", frame=frame, metadata=metadata_for("notice-v1"))
    assert replay["created"] is False
    assert replay["dataset_version"] == first["dataset_version"]

    manifest_path = Path(second["manifest_path"])
    tampered = json.loads(manifest_path.read_text(encoding="utf-8"))
    tampered["quality"]["stats"]["missing_evidence"][0]["source_version"] = "notice-v3"
    manifest_path.write_text(json.dumps(tampered), encoding="utf-8")
    with pytest.raises(DatasetIntegrityError, match="provenance"):
        store.verify_dataset(second["dataset_version"])


def test_store_detects_parquet_manifest_and_duckdb_tampering(tmp_path: Path) -> None:
    store = DatasetStore(tmp_path / "data")
    frame = make_frame()
    version = store.publish_dataset(run_id="run-1", frame=frame, metadata=_metadata())["dataset_version"]
    directory = tmp_path / "data" / "datasets" / version
    parquet = directory / "data.parquet"
    original = parquet.read_bytes()
    parquet.write_bytes(original + b"tampered")
    with pytest.raises(DatasetIntegrityError):
        store.verify_dataset(version)
    parquet.write_bytes(original)

    manifest_path = directory / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["row_count"] = 99
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(DatasetIntegrityError):
        store.verify_dataset(version)


def test_store_rejects_corrupted_duckdb_mirror(tmp_path: Path) -> None:
    import duckdb

    store = DatasetStore(tmp_path / "data")
    version = store.publish_dataset(run_id="run-1", frame=make_frame(), metadata=_metadata())["dataset_version"]
    db_path = tmp_path / "data" / "datasets" / version / "dataset.duckdb"
    con = duckdb.connect(str(db_path))
    try:
        con.execute("UPDATE bars SET close = close + 1")
    finally:
        con.close()
    with pytest.raises(DatasetIntegrityError, match="DuckDB bars content"):
        store.verify_dataset(version)


def test_store_verify_rejects_deleted_files(tmp_path: Path) -> None:
    store = DatasetStore(tmp_path / "data")
    version = store.publish_dataset(run_id="run-1", frame=make_frame(), metadata=_metadata())["dataset_version"]
    directory = tmp_path / "data" / "datasets" / version

    for name, pattern in (
        ("data.parquet", "missing data.parquet"),
        ("dataset.duckdb", "missing dataset.duckdb"),
        ("manifest.json", "not registered on disk"),
    ):
        path = directory / name
        original = path.read_bytes()
        path.unlink()
        with pytest.raises(DatasetIntegrityError, match=pattern):
            store.verify_dataset(version)
        path.write_bytes(original)
        store.verify_dataset(version)


def test_store_verify_checks_raw_files_and_index_hash(tmp_path: Path) -> None:
    store = DatasetStore(tmp_path / "data")
    raw = RawRecord(
        kind="bars", symbol="600519", provider="fixture", version="1", function="bar",
        params={"symbol": "600519"}, fetched_at="2024-01-05T00:00:00+00:00", license="TEST",
        source_url="https://example.invalid", adjust_mode="none", rows=[{"date": DATES[0], "close": 10.0}],
    )
    raw_files = store.write_raw("run-raw", [raw])
    metadata = {
        **_metadata(),
        "raw_files": raw_files,
        "raw_index_sha256": raw_index_sha256(raw_files),
    }
    version = store.publish_dataset(run_id="run-raw", frame=make_frame(), metadata=metadata)["dataset_version"]
    raw_path = tmp_path / "data" / raw_files[0]["path"]
    original_raw = raw_path.read_bytes()
    assert store.verify_dataset(version)["raw_index_sha256"] == raw_index_sha256(raw_files)

    raw_path.write_bytes(original_raw + b"tampered")
    with pytest.raises(DatasetIntegrityError, match="raw file hash mismatch"):
        store.verify_dataset(version)
    raw_path.write_bytes(original_raw)
    store.verify_dataset(version)

    raw_path.unlink()
    with pytest.raises(DatasetIntegrityError, match="missing raw file"):
        store.verify_dataset(version)
    raw_path.write_bytes(original_raw)

    manifest_path = tmp_path / "data" / "datasets" / version / "manifest.json"
    original_manifest = manifest_path.read_bytes()
    manifest = json.loads(original_manifest)
    manifest["raw_index_sha256"] = "0" * 64
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(DatasetIntegrityError, match="raw index hash"):
        store.verify_dataset(version)
    manifest_path.write_bytes(original_manifest)
    store.verify_dataset(version)


def test_store_verify_rejects_forged_quality_and_missing_manifest_fields(tmp_path: Path) -> None:
    store = DatasetStore(tmp_path / "data")
    version = store.publish_dataset(run_id="run-1", frame=make_frame(), metadata=_metadata())["dataset_version"]
    manifest_path = tmp_path / "data" / "datasets" / version / "manifest.json"
    original = json.loads(manifest_path.read_text(encoding="utf-8"))

    forged = json.loads(json.dumps(original))
    forged["quality"]["status"] = "PASSED_WITH_WARNINGS"
    manifest_path.write_text(json.dumps(forged), encoding="utf-8")
    with pytest.raises(DatasetIntegrityError, match="inconsistent with warnings"):
        store.verify_dataset(version)

    forged = json.loads(json.dumps(original))
    forged["quality"]["errors"] = [{"code": "FORGED", "count": 1, "detail": "x"}]
    manifest_path.write_text(json.dumps(forged), encoding="utf-8")
    with pytest.raises(DatasetIntegrityError, match="quality errors must be empty"):
        store.verify_dataset(version)

    forged = json.loads(json.dumps(original))
    forged["quality"]["stats"]["row_count"] = 99
    manifest_path.write_text(json.dumps(forged), encoding="utf-8")
    with pytest.raises(DatasetIntegrityError, match="quality stats row_count"):
        store.verify_dataset(version)

    for field in ("quality", "row_count", "symbols", "raw_files", "raw_index_sha256"):
        forged = json.loads(json.dumps(original))
        forged.pop(field)
        manifest_path.write_text(json.dumps(forged), encoding="utf-8")
        with pytest.raises(DatasetIntegrityError, match="missing required fields"):
            store.verify_dataset(version)
    manifest_path.write_bytes(json.dumps(original).encode("utf-8"))
    store.verify_dataset(version)


def test_store_verify_rejects_path_replacement_and_registered_manifest_hash(tmp_path: Path) -> None:
    store = DatasetStore(tmp_path / "data")
    published = store.publish_dataset(run_id="run-1", frame=make_frame(), metadata=_metadata())
    version = published["dataset_version"]
    directory = tmp_path / "data" / "datasets" / version
    manifest_path = directory / "manifest.json"
    original_bytes = manifest_path.read_bytes()
    original = json.loads(original_bytes)
    (directory / "other.parquet").write_bytes((directory / "data.parquet").read_bytes())

    for replacement in ("other.parquet", "../other/data.parquet", "dataset.duckdb", "C:/outside.parquet"):
        manifest = json.loads(json.dumps(original))
        manifest["data_file"] = replacement
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
        with pytest.raises(DatasetIntegrityError, match="data_file must be exactly"):
            store.verify_dataset(version)

    manifest = json.loads(json.dumps(original))
    manifest["duckdb_file"] = "data.parquet"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(DatasetIntegrityError, match="duckdb_file must be exactly"):
        store.verify_dataset(version)

    # A harmless manifest edit still passes the structural verifier, but the production
    # read path supplies the manifest hash registered in SQLite and rejects it.
    manifest = json.loads(json.dumps(original))
    manifest["request_id"] = "forged-request"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    store.verify_dataset(version)
    with pytest.raises(DatasetIntegrityError, match="registered manifest_sha256"):
        store.verify_dataset(version, expected_manifest_sha256=published["manifest_sha256"])
    with pytest.raises(DatasetIntegrityError, match="registered manifest_sha256"):
        store.read_dataset(version, expected_manifest_sha256=published["manifest_sha256"])
    manifest_path.write_bytes(original_bytes)
    assert store.read_dataset(version, expected_manifest_sha256=published["manifest_sha256"]).shape[0] == 3


def test_store_raw_and_quarantine_artifacts(tmp_path: Path) -> None:
    store = DatasetStore(tmp_path / "data")
    raw = RawRecord(
        kind="bars", symbol="600519", provider="fixture", version="1", function="bar",
        params={"symbol": "600519"}, fetched_at="2024-01-05T00:00:00+00:00", license="TEST",
        source_url="https://example.invalid", adjust_mode="none", rows=[{"date": DATES[0], "close": 10.0}],
    )
    index = store.write_raw("run-1", [raw])
    assert len(index) == 1
    raw_path = tmp_path / "data" / index[0]["path"]
    assert raw_path.exists()
    saved = json.loads(raw_path.read_text(encoding="utf-8"))
    assert saved["rows"] == raw.rows and saved["license"] == "TEST"
    assert store.raw_index_sha256 if hasattr(store, "raw_index_sha256") else True

    frame = make_frame()
    frame.loc[0, "high"] = 1.0
    quarantine = store.write_quarantine(
        "run-1", request_id="req-1", reason="QUALITY", report={"error": "INVALID_OHLC"},
        frame=frame, raw_files=index,
    )
    assert Path(quarantine["quarantine_path"]).exists()
    assert quarantine["normalized_parquet"]
    document = json.loads(Path(quarantine["quarantine_path"]).read_text(encoding="utf-8"))
    assert document["reason"] == "QUALITY" and document["raw_files"][0]["path"] == index[0]["path"]
    assert store.list_datasets() == []
    assert not (tmp_path / "data" / "datasets").exists()


# --------------------------------------------------------------------------- collector


def test_collector_publishes_immutable_dataset_with_provenance(tmp_path: Path) -> None:
    frame = make_frame()
    task = make_task(tmp_path, fallback=None)
    provider = FakeProvider("akshare", frame)
    result = run_collection_task(task, providers={"akshare": provider}, sleep_fn=lambda _: None)
    assert result["status"] == "succeeded", result
    assert result["dataset_created"] is True
    assert result["quality_status"] == "PASSED"
    store = DatasetStore(tmp_path / "marketdata")
    manifest = store.verify_dataset(result["dataset_version"])
    assert manifest["actual_source"] == "akshare"
    assert manifest["primary_provider"] == "akshare"
    assert manifest["sources"][0]["provider"] == "akshare"
    assert manifest["sources"][0]["license"] == "TEST-ONLY"
    assert manifest["raw_files"] and manifest["raw_index_sha256"]
    assert manifest["raw_files"][0]["license"] == "TEST-ONLY"
    assert manifest["fetched_at"] and manifest["request_id"] == "req-data-1"
    assert manifest["value_units"]["volume"] == "shares"
    assert manifest["coverage_gaps"]
    assert result["manifest_sha256"] == __import__("hashlib").sha256(
        Path(result["manifest_path"]).read_bytes()
    ).hexdigest()
    assert len(store.read_dataset(result["dataset_version"])) == 3
    # Each raw record is retained on disk.
    for entry in manifest["raw_files"]:
        assert (tmp_path / "marketdata" / entry["path"]).exists()
    # Re-running with a new run id reproduces the same version without rewriting it.
    second = run_collection_task(
        {**task, "run_id": "run-data-2"}, providers={"akshare": FakeProvider("akshare", frame)},
        sleep_fn=lambda _: None,
    )
    assert second["status"] == "succeeded" and second["dataset_created"] is False
    assert second["dataset_version"] == result["dataset_version"]
    assert len(store.list_datasets()) == 1


def test_collector_requires_and_records_explicit_missing_bar_evidence(tmp_path: Path) -> None:
    frame = make_frame(dates=DATES[1:])
    rejected = run_collection_task(
        make_task(tmp_path, fallback=None),
        providers={"akshare": FakeProvider("akshare", frame)}, sleep_fn=lambda _: None,
    )
    assert rejected["status"] == "failed"
    assert rejected["error_code"] == "DATA_QUALITY_REJECTED"
    assert any(error["code"] == "UNVERIFIED_MISSING_BARS" for error in rejected["quality"]["errors"])
    assert DatasetStore(tmp_path / "marketdata").list_datasets() == []

    evidence = [
        {
            "symbol": "600519",
            "reason": "suspended",
            "date": "2024-01-02",
            "source": "TEST exchange announcement fixture",
            "reference": "ANN-2024-0102",
        }
    ]
    task = make_task(
        tmp_path, request_id="req-data-evidence", run_id="run-data-evidence", fallback=None,
    )
    task["collect"]["missing_evidence"] = evidence
    result = run_collection_task(
        task, providers={"akshare": FakeProvider("akshare", frame)}, sleep_fn=lambda _: None,
    )
    assert result["status"] == "succeeded", result
    assert result["quality_status"] == "PASSED_WITH_WARNINGS"
    manifest = DatasetStore(tmp_path / "marketdata").verify_dataset(result["dataset_version"])
    assert manifest["quality"]["stats"]["evidenced_missing_bars"] == {"600519": ["2024-01-02"]}
    assert manifest["quality"]["stats"]["unverified_missing_bars"] == {}
    assert manifest["quality"]["stats"]["missing_evidence"][0]["reference"] == "ANN-2024-0102"


def test_collector_different_evidence_for_same_bars_and_request_keeps_both_manifests(tmp_path: Path) -> None:
    frame = make_frame(dates=DATES[1:])
    base_evidence = {
        "symbol": "600519",
        "reason": "suspended",
        "date": "2024-01-02",
        "source": "TEST exchange announcement fixture",
        "reference": "ANN-2024-0102",
    }
    task = make_task(
        tmp_path, request_id="req-same", run_id="run-evidence-v1", fallback=None,
    )
    task["collect"]["missing_evidence"] = [{**base_evidence, "source_version": "notice-v1"}]
    first = run_collection_task(
        task, providers={"akshare": FakeProvider("akshare", frame)}, sleep_fn=lambda _: None,
    )
    second_task = {
        **task,
        "run_id": "run-evidence-v2",
        "collect": {
            **task["collect"],
            "missing_evidence": [{**base_evidence, "source_version": "notice-v2"}],
        },
    }
    second = run_collection_task(
        second_task, providers={"akshare": FakeProvider("akshare", frame)}, sleep_fn=lambda _: None,
    )
    assert first["status"] == second["status"] == "succeeded"
    assert first["dataset_version"] != second["dataset_version"]
    store = DatasetStore(tmp_path / "marketdata")
    first_manifest = store.verify_dataset(first["dataset_version"])
    second_manifest = store.verify_dataset(second["dataset_version"])
    assert first_manifest["content_hash"] == second_manifest["content_hash"]
    assert first_manifest["request_id"] == second_manifest["request_id"] == "req-same"
    assert first_manifest["provenance"]["missing_evidence"][0]["source_version"] == "notice-v1"
    assert second_manifest["provenance"]["missing_evidence"][0]["source_version"] == "notice-v2"
    assert len(store.list_datasets()) == 2
    replay = run_collection_task(
        {**task, "run_id": "run-evidence-v1-replay"},
        providers={"akshare": FakeProvider("akshare", frame)}, sleep_fn=lambda _: None,
    )
    assert replay["dataset_created"] is False
    assert replay["dataset_version"] == first["dataset_version"]


def test_collector_publish_verify_read_supports_fully_evidenced_absent_symbol(tmp_path: Path) -> None:
    # Only 000001 has rows. 600519 is requested but was not listed during the
    # entire request range, backed by a complete listing-date evidence record.
    frame = make_frame(symbols=["000001"], dates=DATES)
    task = make_task(
        tmp_path, request_id="req-absent-symbol", run_id="run-absent-symbol", fallback=None,
    )
    task["collect"]["symbols"] = ["000001", "600519"]
    task["collect"]["missing_evidence"] = [
        {
            "symbol": "600519",
            "reason": "pre_listing",
            "listing_date": "2024-01-05",
            "source": "TEST exchange listing fixture",
            "reference": "IPO-600519",
        }
    ]
    result = run_collection_task(
        task, providers={"akshare": FakeProvider("akshare", frame)}, sleep_fn=lambda _: None,
    )
    assert result["status"] == "succeeded", result
    assert result["quality_status"] == "PASSED_WITH_WARNINGS"
    assert result["row_count"] == 3 and result["symbol_count"] == 1
    store = DatasetStore(tmp_path / "marketdata")
    manifest = store.verify_dataset(result["dataset_version"])
    assert manifest["symbols"] == ["000001"]
    assert manifest["requested_symbols"] == ["000001", "600519"]
    assert manifest["symbol_count"] == 1
    stats = manifest["quality"]["stats"]
    assert stats["requested_symbols"] == ["000001", "600519"]
    assert stats["observed_symbols"] == ["000001"]
    assert stats["requested_symbol_count"] == 2
    assert stats["symbol_count"] == 1
    assert stats["expected_sessions"] == 3
    assert stats["missing_bars"]["600519"] == 3
    assert stats["evidenced_missing_bars"]["600519"] == DATES
    assert stats["unverified_missing_bars"] == {}
    assert stats["missing_evidence"][0]["listing_date"] == "2024-01-05"
    read_all = store.read_dataset(result["dataset_version"])
    assert set(read_all["symbol"]) == {"000001"}
    assert len(read_all) == 3
    assert store.read_dataset(result["dataset_version"], symbols=["600519"]).empty

    # The manifest hash binds requested symbols; quality stats are also verified so
    # a forged or incomplete absent-symbol evidence record is rejected fail-closed.
    manifest_path = Path(result["manifest_path"])
    original_manifest = manifest_path.read_bytes()
    original = json.loads(original_manifest)
    mutations = (
        (
            lambda doc: doc["quality"]["stats"].update({"requested_symbols": ["000001"]}),
            "requested_symbols does not match",
        ),
        (
            lambda doc: doc["quality"]["stats"].update({"observed_symbols": ["600519"]}),
            "observed_symbols does not match",
        ),
        (
            lambda doc: doc["quality"]["stats"]["evidenced_missing_bars"].update({"600519": DATES[:2]}),
            "complete evidenced missing-bar coverage",
        ),
        (
            lambda doc: doc["quality"]["stats"]["missing_evidence"][0].update({"reference": ""}),
            "traceable missing_evidence provenance",
        ),
    )
    for mutate, pattern in mutations:
        forged = json.loads(json.dumps(original))
        mutate(forged)
        manifest_path.write_text(json.dumps(forged), encoding="utf-8")
        with pytest.raises(DatasetIntegrityError, match=pattern):
            store.verify_dataset(result["dataset_version"])
    manifest_path.write_bytes(original_manifest)
    store.verify_dataset(result["dataset_version"])

    # Re-running the same request is reproducible and does not create another dataset.
    second = run_collection_task(
        {**task, "run_id": "run-absent-symbol-2"},
        providers={"akshare": FakeProvider("akshare", frame)}, sleep_fn=lambda _: None,
    )
    assert second["status"] == "succeeded"
    assert second["dataset_created"] is False
    assert second["dataset_version"] == result["dataset_version"]
    assert len(store.list_datasets()) == 1


def test_collector_rejects_evidence_contradicted_by_observed_bars(tmp_path: Path) -> None:
    frame = make_frame(dates=DATES)
    task = make_task(tmp_path, request_id="req-contradiction", run_id="run-contradiction", fallback=None)
    task["collect"]["missing_evidence"] = [
        {
            "symbol": "600519",
            "reason": "pre_listing",
            "listing_date": "2024-01-05",
            "source": "TEST exchange listing fixture",
            "reference": "IPO-600519",
        }
    ]
    result = run_collection_task(
        task, providers={"akshare": FakeProvider("akshare", frame)}, sleep_fn=lambda _: None,
    )
    assert result["status"] == "failed"
    assert result["error_code"] == "DATA_QUALITY_REJECTED"
    assert any(
        error_item["code"] == "EVIDENCE_CONTRADICTS_OBSERVED_DATA"
        for error_item in result["quality"]["errors"]
    )
    assert DatasetStore(tmp_path / "marketdata").list_datasets() == []


def test_collector_retries_transient_error_then_succeeds(tmp_path: Path) -> None:
    provider = FakeProvider("akshare", make_frame(), daily_errors=[error("TEMPORARY")])
    sleeps: list[float] = []
    result = run_collection_task(
        make_task(tmp_path, fallback=None, max_attempts=2, retry_base_s=0.25),
        providers={"akshare": provider}, sleep_fn=sleeps.append,
    )
    assert result["status"] == "succeeded" and result["degraded"] is False
    assert sleeps == [0.25]
    assert [entry["outcome"] for entry in result.get("provider_attempts", [])] == []  # not part of success payload
    manifest = DatasetStore(tmp_path / "marketdata").verify_dataset(result["dataset_version"])
    assert [(a["stage"], a["attempt"], a["outcome"]) for a in manifest["provider_attempts"]] == [
        ("akshare_bars", 1, "error"), ("akshare_bars", 2, "ok"),
        ("akshare_calendar", 1, "ok"),
    ]


def test_collector_non_retryable_error_skips_retry_but_can_degrade(tmp_path: Path) -> None:
    provider = FakeProvider("akshare", make_frame(), daily_errors=[error("FATAL", retryable=False)])
    sleeps: list[float] = []
    result = run_collection_task(
        make_task(tmp_path, fallback="baostock", max_attempts=3, retry_base_s=1.0),
        providers={"akshare": provider, "baostock": FakeProvider("baostock", make_frame())},
        sleep_fn=sleeps.append,
    )
    assert result["status"] == "succeeded" and result["degraded"] is True
    assert result["actual_source"] == "baostock"
    assert sleeps == []
    assert len(provider.daily_calls) == 1
    manifest = DatasetStore(tmp_path / "marketdata").verify_dataset(result["dataset_version"])
    assert [(a["stage"], a["attempt"], a["outcome"]) for a in manifest["provider_attempts"]] == [
        ("akshare_bars", 1, "error"), ("baostock_bars", 1, "ok"), ("baostock_calendar", 1, "ok"),
    ]
    assert manifest["primary_failure"]["retryable"] is False
    assert manifest["primary_failure"]["attempts"] == 1


def test_collector_degrades_to_fallback_and_records_actual_source(tmp_path: Path) -> None:
    primary = FakeProvider("akshare", make_frame(), daily_errors=[error(), error()])
    fallback = FakeProvider("baostock", make_frame(source="baostock"))
    sleeps: list[float] = []
    result = run_collection_task(
        make_task(tmp_path, cross_check=True, max_attempts=2, retry_base_s=0.5),
        providers={"akshare": primary, "baostock": fallback}, sleep_fn=sleeps.append,
    )
    assert result["status"] == "succeeded", result
    assert result["degraded"] is True and result["actual_source"] == "baostock"
    assert result["quality_status"] == "PASSED_WITH_WARNINGS"
    assert result["cross_check_status"] == "primary_unavailable"
    assert sleeps == [0.5]
    assert len(primary.daily_calls) == 2
    assert fallback.daily_calls[0]["adjust_mode"] == "none"
    store = DatasetStore(tmp_path / "marketdata")
    manifest = store.verify_dataset(result["dataset_version"])
    assert manifest["degraded"] is True and manifest["actual_source"] == "baostock"
    assert manifest["primary_failure"]["stage"] == "akshare_bars"
    assert manifest["primary_failure"]["attempts"] == 2
    assert [entry["provider"] for entry in manifest["sources"]] == ["baostock"]
    assert any(w["code"] == "DEGRADED_TO_FALLBACK" for w in manifest["quality"]["warnings"])
    assert len(manifest["raw_files"]) == 2  # fallback daily + calendar
    assert all("baostock__" in entry["path"] for entry in manifest["raw_files"])
    assert manifest["coverage_gaps"]


def test_collector_crosscheck_matches_and_records_secondary_provenance(tmp_path: Path) -> None:
    primary = FakeProvider("akshare", make_frame())
    secondary = FakeProvider("baostock", make_frame(source="baostock"))
    result = run_collection_task(
        make_task(tmp_path, cross_check=True),
        providers={"akshare": primary, "baostock": secondary}, sleep_fn=lambda _: None,
    )
    assert result["status"] == "succeeded" and result["degraded"] is False
    assert result["cross_check_status"] == "matched"
    assert result["quality_status"] == "PASSED"
    manifest = DatasetStore(tmp_path / "marketdata").verify_dataset(result["dataset_version"])
    assert manifest["cross_check"]["status"] == "matched"
    assert manifest["cross_check"]["secondary_provider"] == "baostock"
    assert [(s["provider"], s["role"]) for s in manifest["sources"]] == [
        ("akshare", "actual"), ("baostock", "cross_check"),
    ]
    assert manifest["sources"][1]["row_count"] == 3
    assert len(manifest["raw_files"]) == 4
    assert len(secondary.daily_calls) == 1


def test_collector_crosscheck_small_difference_warns_and_large_difference_quarantines(tmp_path: Path) -> None:
    primary_frame = make_frame()
    small = make_frame(source="baostock")
    small["close"] = small["close"] * 1.005  # beyond 0.1% tolerance, below 2% blocking threshold
    result = run_collection_task(
        make_task(tmp_path / "small", cross_check=True),
        providers={
            "akshare": FakeProvider("akshare", primary_frame),
            "baostock": FakeProvider("baostock", small),
        },
        sleep_fn=lambda _: None,
    )
    assert result["status"] == "succeeded", result
    assert result["quality_status"] == "PASSED_WITH_WARNINGS"
    assert result["cross_check_status"] == "differences"
    manifest = DatasetStore(tmp_path / "small" / "marketdata").verify_dataset(result["dataset_version"])
    assert any(w["code"] == "CROSS_CHECK_DIFFERENCES" for w in manifest["quality"]["warnings"])

    large = make_frame(source="baostock")
    large["close"] = large["close"] * 1.5
    result = run_collection_task(
        make_task(tmp_path / "large", cross_check=True),
        providers={
            "akshare": FakeProvider("akshare", primary_frame),
            "baostock": FakeProvider("baostock", large),
        },
        sleep_fn=lambda _: None,
    )
    assert result["status"] == "failed"
    assert result["error_code"] == "DATA_QUALITY_REJECTED" and not result["retryable"]
    assert any(e["code"] == "LARGE_PRICE_DIFFERENCES" for e in result["quality"]["errors"])
    assert DatasetStore(tmp_path / "large" / "marketdata").list_datasets() == []
    assert Path(result["quarantine"]["quarantine_path"]).exists()


def test_collector_crosscheck_transient_failure_quarantines_retryable(tmp_path: Path) -> None:
    result = run_collection_task(
        make_task(tmp_path, cross_check=True, max_attempts=1, max_job_attempts=3),
        providers={
            "akshare": FakeProvider("akshare", make_frame()),
            "baostock": FakeProvider("baostock", make_frame(source="baostock"),
                                     daily_errors=[error("TEMPORARY")]),
        },
        sleep_fn=lambda _: None,
    )
    assert result["status"] == "failed"
    assert result["error_code"] == "CROSS_CHECK_UNAVAILABLE"
    assert result["retryable"] is True
    assert result["cross_check"]["status"] == "unavailable"
    assert result["raw_files_count"] == 2  # primary bars/calendar retained; secondary failed
    assert Path(result["quarantine"]["quarantine_path"]).exists()


def test_collector_quarantines_bad_data_and_keeps_raw_and_normalized_copy(tmp_path: Path) -> None:
    bad = make_frame()
    bad.loc[1, "low"] = 100.0  # violates low <= open/close
    result = run_collection_task(
        make_task(tmp_path, fallback=None),
        providers={"akshare": FakeProvider("akshare", bad)}, sleep_fn=lambda _: None,
    )
    assert result["status"] == "failed"
    assert result["error_code"] == "DATA_QUALITY_REJECTED"
    assert result["quality"]["status"] == "REJECTED"
    assert any(e["code"] == "INVALID_OHLC" for e in result["quality"]["errors"])
    quarantine = result["quarantine"]
    assert Path(quarantine["quarantine_path"]).exists()
    assert (tmp_path / "marketdata" / quarantine["normalized_parquet"]).exists()
    assert len(quarantine["raw_files"]) == 2
    for entry in quarantine["raw_files"]:
        assert (tmp_path / "marketdata" / entry["path"]).exists()
    assert DatasetStore(tmp_path / "marketdata").list_datasets() == []


def test_collector_failed_calendar_still_preserves_successful_primary_raw(tmp_path: Path) -> None:
    provider = FakeProvider("akshare", make_frame(), calendar_errors=[error("CALENDAR_DOWN")])
    result = run_collection_task(
        make_task(tmp_path, fallback=None, max_attempts=1),
        providers={"akshare": provider}, sleep_fn=lambda _: None,
    )
    assert result["status"] == "failed" and result["error_code"] == "PROVIDER_UNAVAILABLE"
    assert result["primary_failure"]["stage"] == "akshare_calendar"
    assert len(result["raw_files"]) == 1
    entry = result["raw_files"][0]
    assert entry["kind"] == "bars"
    raw_path = tmp_path / "marketdata" / entry["path"]
    assert raw_path.exists()
    saved = json.loads(raw_path.read_text(encoding="utf-8"))
    assert saved["provider"] == "akshare" and len(saved["rows"]) == 3
    assert DatasetStore(tmp_path / "marketdata").list_datasets() == []


def test_collector_cancel_is_honoured_before_provider_call(tmp_path: Path) -> None:
    provider = FakeProvider("akshare", make_frame())
    result = run_collection_task(
        make_task(tmp_path, cancel=True), providers={"akshare": provider}, sleep_fn=lambda _: None,
    )
    assert result["status"] == "cancelled"
    assert provider.daily_calls == [] and provider.calendar_calls == 0
    assert DatasetStore(tmp_path / "marketdata").list_datasets() == []


def test_collector_unknown_provider_fails_closed(tmp_path: Path) -> None:
    result = run_collection_task(make_task(tmp_path, primary="unknown"), sleep_fn=lambda _: None)
    assert result["status"] == "failed" and result["error_code"] == "UNKNOWN_PROVIDER"
    assert result["retryable"] is False


def test_compare_batches_reports_blocking_price_and_date_differences() -> None:
    primary = make_frame()
    secondary = make_frame(source="baostock")
    secondary["close"] = secondary["close"] * 1.5
    report = compare_batches(primary, secondary)
    assert report["status"] == "blocking_differences"
    assert report["large_price_diff_rows"] == 3
    assert {e["code"] for e in report["errors"]} == {"LARGE_PRICE_DIFFERENCES"}
    assert report["price_rel_tol"] == 0.001
    assert report["large_price_tol"] == 0.02

    no_overlap = compare_batches(primary, make_frame(dates=["2024-02-01", "2024-02-02"], source="baostock"))
    assert "NO_MATCHED_DATES" in {e["code"] for e in no_overlap["errors"]}


# --------------------------------------------------------------------------- real network


@pytest.mark.network
def test_real_network_small_akshare_and_baostock_collection(tmp_path: Path) -> None:
    result = run_collection_task(
        make_task(
            tmp_path, request_id="req-network-smoke", run_id="run-network-smoke",
            fallback="baostock", cross_check=True, max_attempts=2, max_job_attempts=1,
        ),
        sleep_fn=lambda _: None,
    )
    assert result["status"] == "succeeded", result
    assert result["row_count"] >= 1
    store = DatasetStore(tmp_path / "marketdata")
    manifest = store.verify_dataset(result["dataset_version"])
    assert manifest["actual_source"] in {"akshare", "baostock"}
    assert manifest["raw_files"]
    assert result["cross_check_status"] in {"matched", "differences"}, result.get("cross_check")
