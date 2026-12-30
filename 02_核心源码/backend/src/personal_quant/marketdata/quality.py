"""Deterministic quality gate for normalized A-share daily bars."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any

import numpy as np
import pandas as pd

from .contract import ADJUST_MODES, NORMALIZED_COLUMNS, NUMERIC_COLUMNS


@dataclass
class QualityResult:
    errors: list[dict[str, Any]] = field(default_factory=list)
    warnings: list[dict[str, Any]] = field(default_factory=list)
    stats: dict[str, Any] = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        return not self.errors and self.stats.get("row_count", 0) > 0

    @property
    def status(self) -> str:
        if not self.passed:
            return "REJECTED"
        return "PASSED_WITH_WARNINGS" if self.warnings else "PASSED"

    def issue(self, severity: str, code: str, count: int, detail: str) -> None:
        target = self.errors if severity == "error" else self.warnings
        target.append({"code": code, "count": int(count), "detail": detail})

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "errors": self.errors,
            "warnings": self.warnings,
            "stats": self.stats,
        }


def validate_frame(
    frame: pd.DataFrame,
    *,
    symbols: list[str],
    start_date: str,
    end_date: str,
    adjust_mode: str,
    trading_calendar: list[str],
    max_missing_ratio: float = 0.2,
    missing_evidence: list[dict[str, Any]] | None = None,
) -> QualityResult:
    """Check schema, dates, duplicates, OHLC, units, adjustment and missing sessions.

    Every requested symbol is checked against the exchange calendar over the **whole
    requested range**, not merely its first/last returned row.  A missing session is allowed
    only when an explicit, traceable evidence record covers it (suspension, pre-listing or
    post-delisting).  Any unexplained gap rejects the batch; ``max_missing_ratio`` remains
    an additional guard for unexplained gaps.  Dates outside the supplied calendar are
    never allowed.
    """
    result = QualityResult()
    if list(frame.columns) != NORMALIZED_COLUMNS and not set(NORMALIZED_COLUMNS).issubset(frame.columns):
        result.issue("error", "INVALID_SCHEMA", 1, f"missing/extra columns: {list(frame.columns)}")
        return result
    data = frame[NORMALIZED_COLUMNS].copy().reset_index(drop=True)
    row_count = len(data)
    result.stats.update({"row_count": row_count, "symbol_count": int(data["symbol"].nunique()) if row_count else 0})
    if row_count == 0:
        result.issue("error", "EMPTY_DATASET", 1, "no rows were returned")
        return result
    if adjust_mode not in ADJUST_MODES:
        result.issue("error", "INVALID_ADJUST_MODE", 1, f"unsupported adjust mode {adjust_mode!r}")
        return result

    # Normalize types in a working copy but never drop a malformed row silently.
    numeric: dict[str, pd.Series] = {}
    invalid_numeric = pd.Series(False, index=data.index)
    for column in NUMERIC_COLUMNS:
        converted = pd.to_numeric(data[column], errors="coerce")
        numeric[column] = converted
        invalid_numeric |= ~np.isfinite(converted.to_numpy(dtype=float))
    invalid_numeric_count = int(invalid_numeric.sum())
    if invalid_numeric_count:
        result.issue("error", "NON_FINITE_OR_NON_NUMERIC_VALUE", invalid_numeric_count,
                     "one or more numeric OHLC/volume/amount/turnover fields are invalid")

    # Date format is part of the normalized contract.  Do not let pandas silently
    # normalize locale-dependent forms such as ``2024/01/02`` into an ISO date.
    raw_dates = data["date"].astype("string")
    format_ok = raw_dates.str.fullmatch(r"\d{4}-\d{2}-\d{2}", na=False)
    parsed_dates = pd.to_datetime(raw_dates.where(format_ok), format="%Y-%m-%d", errors="coerce")
    invalid_dates = ~format_ok | parsed_dates.isna()
    invalid_date_count = int(invalid_dates.sum())
    if invalid_date_count:
        result.issue("error", "INVALID_DATE", invalid_date_count, "date must be YYYY-MM-DD")
    dates = parsed_dates.dt.strftime("%Y-%m-%d")
    symbols_present = {str(value) for value in data["symbol"].dropna().tolist()}
    requested = set(symbols)
    missing_symbols = sorted(requested - symbols_present)
    unknown_symbols = sorted(symbols_present - requested)
    observed_dates_by_symbol: dict[str, set[str]] = {}
    for symbol_value, day in zip(data["symbol"].astype(str), dates, strict=False):
        if isinstance(day, str) and day:
            observed_dates_by_symbol.setdefault(symbol_value, set()).add(day)
    # MISSING_SYMBOL is emitted below after evidence evaluation: a symbol that is
    # pre-listing/post-delisting for the entire request range may legitimately have no rows
    # when every requested session is covered by explicit evidence.
    if unknown_symbols:
        result.issue("error", "UNKNOWN_SYMBOL", len(unknown_symbols), f"rows for unrequested symbols: {unknown_symbols}")

    pair_table = pd.DataFrame({"symbol": data["symbol"].astype(str), "date": dates})
    valid_pairs = pair_table.loc[~invalid_dates & data["symbol"].notna()]
    duplicate_count = int(valid_pairs.duplicated(keep=False).sum())
    if duplicate_count:
        result.issue("error", "DUPLICATE_BAR", duplicate_count, "duplicate (symbol, date) rows")

    bad_adjust = data["adjust_mode"].astype(str) != adjust_mode
    if int(bad_adjust.sum()):
        result.issue("error", "ADJUST_MODE_MISMATCH", int(bad_adjust.sum()),
                     f"all rows must declare adjust_mode={adjust_mode}")
    bad_source = data["source"].isna() | (data["source"].astype(str).str.strip() == "")
    if int(bad_source.sum()):
        result.issue("error", "MISSING_SOURCE", int(bad_source.sum()), "source is required on every row")

    in_range = (dates >= start_date) & (dates <= end_date)
    out_of_range = ~in_range & ~invalid_dates
    if int(out_of_range.sum()):
        result.issue("error", "DATE_OUT_OF_RANGE", int(out_of_range.sum()),
                     f"dates must fall in [{start_date}, {end_date}]")
    calendar = sorted({str(value) for value in trading_calendar})
    if not calendar:
        result.issue("error", "MISSING_TRADING_CALENDAR", 1, "a verified exchange calendar is required")
    calendar_set = set(calendar)
    non_trading = ~dates.isin(calendar_set) & ~invalid_dates
    if int(non_trading.sum()):
        result.issue("error", "NON_TRADING_DAY", int(non_trading.sum()),
                     "rows contain dates that are not open trading days in the supplied calendar")

    # OHLC/volume consistency only on rows whose numbers are finite.
    acceptable = ~invalid_numeric
    prices = pd.DataFrame({column: numeric[column] for column in ("open", "high", "low", "close")})
    non_positive = (prices <= 0).any(axis=1) & acceptable
    if int(non_positive.sum()):
        result.issue("error", "NON_POSITIVE_PRICE", int(non_positive.sum()), "OHLC prices must be > 0")
    high_low_bad = (prices["high"] + 1e-9 < prices["low"]) & acceptable
    envelope_bad = (
        (prices["high"] + 1e-9 < prices[["open", "close", "low"]].max(axis=1))
        | (prices["low"] - 1e-9 > prices[["open", "close", "high"]].min(axis=1))
    ) & acceptable
    ohlc_bad = high_low_bad | envelope_bad
    if int(ohlc_bad.sum()):
        result.issue("error", "INVALID_OHLC", int(ohlc_bad.sum()),
                     "OHLC must satisfy low <= open, close <= high and high >= low")
    neg_flow = ((numeric["volume"] < 0) | (numeric["amount"] < 0) | (numeric["turnover"] < 0)) & acceptable
    if int(neg_flow.sum()):
        result.issue("error", "NEGATIVE_VOLUME_OR_AMOUNT", int(neg_flow.sum()),
                     "volume, amount and turnover must be non-negative")

    # Unit heuristic for unadjusted prices: amount / volume should be near the traded price.
    # (Skip adjusted series: amount is unadjusted CNY while prices are adjusted.)
    if adjust_mode == "none":
        flow_ok = acceptable & (numeric["volume"] > 0) & (numeric["amount"] > 0) & (prices["close"] > 0)
        avg_price = numeric["amount"] / numeric["volume"].where(numeric["volume"] > 0)
        unit_bad = flow_ok & (
            (avg_price < prices["low"] * 0.25) | (avg_price > prices["high"] * 4.0)
        )
        if int(unit_bad.sum()):
            result.issue("error", "UNIT_OR_AMOUNT_MISMATCH", int(unit_bad.sum()),
                         "amount/volume is not on the same order as price; check volume (shares vs lots) units")

    # Missing sessions are measured against the exchange calendar for the full request
    # range, for every requested symbol.  A row span that starts late or ends early can no
    # longer hide a missing first or last trading day.
    missing_by_symbol: dict[str, int] = {}
    unverified_missing_bars: dict[str, list[str]] = {}
    evidenced_missing_bars: dict[str, list[str]] = {}
    applied_evidence: list[dict[str, Any]] = []
    request_start: date | None = None
    request_end: date | None = None
    try:
        request_start = date.fromisoformat(str(start_date))
        request_end = date.fromisoformat(str(end_date))
    except ValueError:
        result.issue("error", "INVALID_REQUEST_RANGE", 1, f"request range must be ISO dates: [{start_date}, {end_date}]")
    if request_start is not None and request_end is not None and request_start > request_end:
        result.issue("error", "INVALID_REQUEST_RANGE", 1, f"start_date {start_date} is after end_date {end_date}")

    if request_start is not None and request_end is not None and request_start <= request_end:
        requested_sessions = sorted(day for day in calendar if start_date <= day <= end_date)
        if calendar and not requested_sessions:
            result.issue("error", "MISSING_TRADING_CALENDAR", 1,
                         f"calendar has no verified sessions in [{start_date}, {end_date}]")
        covered, applied_evidence = _normalise_missing_evidence(
            missing_evidence,
            requested_symbols=requested,
            request_sessions=requested_sessions,
            observed_dates_by_symbol=observed_dates_by_symbol,
            result=result,
        )
        if calendar and requested_sessions and not invalid_dates.any():
            by_symbol: dict[str, set[str]] = {symbol: set() for symbol in requested}
            for symbol, day in zip(data["symbol"].astype(str), dates, strict=False):
                if symbol in by_symbol and isinstance(day, str) and day:
                    by_symbol[symbol].add(day)
            for symbol in sorted(requested):
                expected = set(requested_sessions)
                missing = sorted(expected - by_symbol[symbol])
                if not missing:
                    continue
                missing_by_symbol[symbol] = len(missing)
                covered_dates = covered.get(symbol, set())
                evidenced = [day for day in missing if day in covered_dates]
                unverified = [day for day in missing if day not in covered_dates]
                if evidenced:
                    evidenced_missing_bars[symbol] = evidenced
                if unverified:
                    unverified_missing_bars[symbol] = unverified
            result.stats.update(
                {
                    "expected_sessions": len(requested_sessions),
                    "requested_sessions": requested_sessions,
                    "missing_bars": missing_by_symbol,
                    "evidenced_missing_bars": evidenced_missing_bars,
                    "unverified_missing_bars": unverified_missing_bars,
                    "missing_evidence": applied_evidence,
                }
            )
            total_evidenced = sum(len(v) for v in evidenced_missing_bars.values())
            total_unverified = sum(len(v) for v in unverified_missing_bars.values())
            if missing_by_symbol:
                _worst_symbol, worst_missing = max(missing_by_symbol.items(), key=lambda kv: kv[1])
                ratio = worst_missing / max(1, len(requested_sessions))
                result.stats["max_missing_ratio"] = ratio
            if total_unverified:
                sample = {symbol: days[:10] for symbol, days in sorted(unverified_missing_bars.items())}
                result.issue(
                    "error",
                    "UNVERIFIED_MISSING_BARS",
                    total_unverified,
                    f"missing requested sessions without explicit evidence (showing at most 10 dates per symbol): {sample}",
                )
                worst_unverified_symbol, worst_unverified = max(
                    unverified_missing_bars.items(), key=lambda kv: len(kv[1])
                )
                unverified_ratio = len(worst_unverified) / max(1, len(requested_sessions))
                if unverified_ratio > max_missing_ratio:
                    result.issue(
                        "error",
                        "EXCESSIVE_MISSING_BARS",
                        total_unverified,
                        f"{worst_unverified_symbol} misses {len(worst_unverified)}/{len(requested_sessions)} sessions without evidence "
                        f"({unverified_ratio:.1%} > {max_missing_ratio:.0%}); missing by symbol: {missing_by_symbol}",
                    )
            if total_evidenced:
                result.issue(
                    "warning",
                    "MISSING_BARS",
                    total_evidenced,
                    f"missing requested sessions covered by explicit evidence: {evidenced_missing_bars}",
                )
        if missing_symbols:
            # Entirely absent symbols are an error unless the full request range is
            # explained by evidence; in that case there is no observed row span at all.
            unexplained = [
                symbol
                for symbol in missing_symbols
                if not requested_sessions
                or symbol not in requested
                or any(
                    day not in covered.get(symbol, set())
                    for day in requested_sessions
                )
            ]
            if unexplained:
                result.issue("error", "MISSING_SYMBOL", len(unexplained), f"no rows for requested symbols: {unexplained}")
    result.stats.update(
        {
            "adjust_mode": adjust_mode,
            "start_date": start_date,
            "end_date": end_date,
            "requested_symbols": list(symbols),
            "requested_symbol_count": len(requested),
            "observed_symbols": sorted(symbols_present),
            "row_count": row_count,
            "symbol_count": len(symbols_present),
        }
    )
    return result


_EVIDENCE_REASON_ALIASES = {
    "suspended": "suspended",
    "suspension": "suspended",
    "suspend": "suspended",
    "pre_listing": "pre_listing",
    "pre-listing": "pre_listing",
    "prelisting": "pre_listing",
    "before_listing": "pre_listing",
    "post_delisting": "post_delisting",
    "post-delisting": "post_delisting",
    "postdelisting": "post_delisting",
    "after_delisting": "post_delisting",
}
_EVIDENCE_REFERENCE_KEYS = ("reference", "evidence", "evidence_ref", "source_url", "url", "announcement_id")


def _iso_date(value: Any) -> date | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = date.fromisoformat(value.strip())
    except ValueError:
        return None
    return parsed if parsed.isoformat() == value.strip() else None


def _text(value: Any) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _normalise_missing_evidence(
    records: list[dict[str, Any]] | None,
    *,
    requested_symbols: set[str],
    request_sessions: list[str],
    observed_dates_by_symbol: dict[str, set[str]],
    result: QualityResult,
) -> tuple[dict[str, set[str]], list[dict[str, Any]]]:
    """Validate explicit missing-bar evidence and return covered requested sessions.

    Each record must name a requested symbol, a supported reason, a non-empty source and a
    traceable reference (announcement/evidence id/url).  Either ``date`` or
    ``start_date``/``end_date`` gives the covered range.  For ``pre_listing`` and
    ``post_delisting``, ``listing_date``/``delisting_date`` is mandatory and defines the
    open-ended period before listing / after delisting within the request range.  Observed
    bars before ``listing_date`` or after ``delisting_date`` contradict that boundary and
    are rejected.  Malformed records are reported as errors and never excuse a gap.
    """
    covered: dict[str, set[str]] = {}
    applied: list[dict[str, Any]] = []
    if records is None:
        return covered, applied
    if not isinstance(records, list):
        result.issue("error", "INVALID_MISSING_EVIDENCE", 1, "missing_evidence must be a list of objects")
        return covered, applied
    for index, raw in enumerate(records):
        if not isinstance(raw, dict):
            result.issue("error", "INVALID_MISSING_EVIDENCE", 1, f"missing_evidence[{index}] must be an object")
            continue
        symbol = _text(raw.get("symbol"))
        reason = _text(raw.get("reason") or raw.get("kind") or raw.get("type")).lower()
        canonical_reason = _EVIDENCE_REASON_ALIASES.get(reason)
        source = _text(raw.get("source"))
        reference = next((_text(raw.get(key)) for key in _EVIDENCE_REFERENCE_KEYS if _text(raw.get(key))), "")
        if symbol not in requested_symbols:
            result.issue("error", "INVALID_MISSING_EVIDENCE", 1,
                         f"missing_evidence[{index}] refers to unknown/missing symbol {symbol!r}")
            continue
        if canonical_reason is None:
            result.issue("error", "INVALID_MISSING_EVIDENCE", 1,
                         f"missing_evidence[{index}] has unsupported reason {reason!r}")
            continue
        if not source or not reference:
            result.issue("error", "MISSING_EVIDENCE_PROVENANCE", 1,
                         f"missing_evidence[{index}] for {symbol} requires non-empty source and reference/evidence")
            continue
        start_raw = raw.get("start_date") or raw.get("date")
        end_raw = raw.get("end_date") or raw.get("date")
        listing_boundary: date | None = None
        delisting_boundary: date | None = None
        if canonical_reason == "pre_listing":
            if raw.get("listing_date") is None:
                result.issue("error", "MISSING_EVIDENCE_BOUNDARY", 1,
                             f"missing_evidence[{index}] for {symbol}: pre_listing requires listing_date")
                continue
            listing_boundary = _iso_date(raw.get("listing_date"))
            if listing_boundary is None:
                result.issue("error", "INVALID_MISSING_EVIDENCE", 1,
                             f"missing_evidence[{index}] for {symbol}: listing_date must be an ISO date")
                continue
        if canonical_reason == "post_delisting":
            if raw.get("delisting_date") is None:
                result.issue("error", "MISSING_EVIDENCE_BOUNDARY", 1,
                             f"missing_evidence[{index}] for {symbol}: post_delisting requires delisting_date")
                continue
            delisting_boundary = _iso_date(raw.get("delisting_date"))
            if delisting_boundary is None:
                result.issue("error", "INVALID_MISSING_EVIDENCE", 1,
                             f"missing_evidence[{index}] for {symbol}: delisting_date must be an ISO date")
                continue
        if start_raw is None and end_raw is None:
            if canonical_reason == "pre_listing" and listing_boundary is not None:
                start_raw = "0001-01-01"
                end_raw = (listing_boundary - timedelta(days=1)).isoformat()
            elif canonical_reason == "post_delisting" and delisting_boundary is not None:
                start_raw = (delisting_boundary + timedelta(days=1)).isoformat()
                end_raw = "9999-12-31"
        start = _iso_date(start_raw)
        end = _iso_date(end_raw)
        if start is None or end is None or start > end:
            result.issue("error", "INVALID_MISSING_EVIDENCE", 1,
                         f"missing_evidence[{index}] for {symbol} needs a valid date range (ISO dates, start <= end)")
            continue
        # A pre-listing/post-delisting boundary must not contradict the claimed interval.
        if canonical_reason == "pre_listing" and listing_boundary is not None and end >= listing_boundary:
            result.issue("error", "INVALID_MISSING_EVIDENCE", 1,
                         f"missing_evidence[{index}] for {symbol}: pre_listing interval reaches listing_date")
            continue
        if canonical_reason == "post_delisting" and delisting_boundary is not None and start <= delisting_boundary:
            result.issue("error", "INVALID_MISSING_EVIDENCE", 1,
                         f"missing_evidence[{index}] for {symbol}: post_delisting interval starts on/before delisting_date")
            continue
        observed_days = observed_dates_by_symbol.get(symbol, set())
        if canonical_reason == "pre_listing" and listing_boundary is not None:
            contradictory = sorted(day for day in observed_days if day < listing_boundary.isoformat())
            if contradictory:
                result.issue(
                    "error", "EVIDENCE_CONTRADICTS_OBSERVED_DATA", len(contradictory),
                    f"pre_listing evidence for {symbol} (listing_date={listing_boundary.isoformat()}) "
                    f"contradicts observed bars before listing: {contradictory[:10]}",
                )
                continue
        elif canonical_reason == "post_delisting" and delisting_boundary is not None:
            contradictory = sorted(day for day in observed_days if day > delisting_boundary.isoformat())
            if contradictory:
                result.issue(
                    "error", "EVIDENCE_CONTRADICTS_OBSERVED_DATA", len(contradictory),
                    f"post_delisting evidence for {symbol} (delisting_date={delisting_boundary.isoformat()}) "
                    f"contradicts observed bars after delisting: {contradictory[:10]}",
                )
                continue
        covered_dates = [day for day in request_sessions if start.isoformat() <= day <= end.isoformat()]
        if not covered_dates:
            continue
        covered.setdefault(symbol, set()).update(covered_dates)
        applied_record: dict[str, Any] = {
            "symbol": symbol,
            "reason": canonical_reason,
            "start_date": start.isoformat(),
            "end_date": end.isoformat(),
            "source": source,
            "reference": reference,
        }
        # Optional version fields are part of the evidence identity.  They must be
        # preserved verbatim in the manifest; otherwise two different evidence
        # versions could collapse to the same normalized record and dataset.
        for key in ("source_version", "provenance_version", "evidence_version", "provider_version"):
            value = _text(raw.get(key))
            if value:
                applied_record[key] = value[:200]
        if listing_boundary is not None:
            applied_record["listing_date"] = listing_boundary.isoformat()
        if delisting_boundary is not None:
            applied_record["delisting_date"] = delisting_boundary.isoformat()
        applied.append(applied_record)
    return covered, applied
