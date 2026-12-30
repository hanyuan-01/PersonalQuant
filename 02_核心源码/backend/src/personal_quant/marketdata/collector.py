"""Worker-side child collection orchestration: fetch, retry, validate, quarantine, publish.

The collector runs only inside ``quant-compute``. It never opens the SQLite database
and never touches broker/account modules; it writes immutable data artifacts and one
atomic result file for the single worker to register.
"""

from __future__ import annotations

import time
import traceback
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pandas as pd

from ..timeutil import utc_now_iso
from .akshare_provider import AKShareProvider
from .baostock_provider import BaostockProvider
from .contract import NORMALIZED_COLUMNS, MarketDataProvider, ProviderBatch, ProviderError, RawRecord
from .crosscheck import compare_batches
from .quality import QualityResult, validate_frame
from .store import DatasetStore, raw_index_sha256

ProviderMap = dict[str, MarketDataProvider]


class CollectionCancelled(RuntimeError):
    pass


class FetchExhausted(RuntimeError):
    def __init__(self, stage: str, error_code: str, detail: str, *, retryable: bool, attempts: int) -> None:
        self.stage = stage
        self.error_code = error_code
        self.detail = detail
        self.retryable = retryable
        self.attempts = attempts
        super().__init__(f"{stage}: {error_code}: {detail}")


def default_providers() -> ProviderMap:
    return {"akshare": AKShareProvider(), "baostock": BaostockProvider()}


def _fetch_with_retry(
    call: Callable[[], Any],
    *,
    stage: str,
    max_attempts: int,
    retry_base_s: float,
    sleep_fn: Callable[[float], None],
    cancel_check: Callable[[], bool],
    attempts_log: list[dict[str, Any]],
) -> Any:
    last: ProviderError | None = None
    for attempt in range(1, max_attempts + 1):
        if cancel_check():
            raise CollectionCancelled("cancel requested before provider call")
        try:
            value = call()
            attempts_log.append({"stage": stage, "attempt": attempt, "outcome": "ok"})
            return value
        except ProviderError as exc:
            last = exc
            attempts_log.append({
                "stage": stage, "attempt": attempt, "outcome": "error",
                "error_code": exc.code, "detail": exc.detail, "retryable": exc.retryable,
            })
            if exc.code == "CANCELLED" or cancel_check():
                raise CollectionCancelled(str(exc)) from exc
            if not exc.retryable or attempt == max_attempts:
                break
            delay = max(0.0, retry_base_s * (2 ** (attempt - 1)))
            if delay:
                sleep_fn(delay)
    assert last is not None
    raise FetchExhausted(stage, last.code, last.detail, retryable=last.retryable, attempts=attempt)


def _provider_fetch(
    provider: MarketDataProvider,
    payload: dict[str, Any],
    *,
    raw_sink: list[RawRecord],
    max_attempts: int,
    retry_base_s: float,
    sleep_fn: Callable[[float], None],
    cancel_check: Callable[[], bool],
    attempts_log: list[dict[str, Any]],
) -> tuple[ProviderBatch, list[str]]:
    batch: ProviderBatch = _fetch_with_retry(
        lambda: provider.fetch_daily(
            list(payload["symbols"]),
            str(payload["start_date"]),
            str(payload["end_date"]),
            str(payload["adjust"]),
            sleep_fn=sleep_fn,
            min_interval_s=float(payload["min_interval_s"]),
            cancel_check=cancel_check,
        ),
        stage=f"{provider.name}_bars",
        max_attempts=max_attempts,
        retry_base_s=retry_base_s,
        sleep_fn=sleep_fn,
        cancel_check=cancel_check,
        attempts_log=attempts_log,
    )
    # Retain raw bars even if the calendar request subsequently fails or is cancelled:
    # provenance of a partial collection must survive for quarantine and incident review.
    raw_sink.extend(batch.raw)
    calendar = _fetch_with_retry(
        lambda: provider.fetch_calendar(
            str(payload["start_date"]), str(payload["end_date"]), cancel_check=cancel_check
        ),
        stage=f"{provider.name}_calendar",
        max_attempts=max_attempts,
        retry_base_s=retry_base_s,
        sleep_fn=sleep_fn,
        cancel_check=cancel_check,
        attempts_log=attempts_log,
    )
    raw_sink.extend(calendar.raw)
    return batch, list(calendar.dates)


def _source_entry(provider: MarketDataProvider, role: str, batch: ProviderBatch, stages: list[str]) -> dict[str, Any]:
    return {
        "provider": provider.name,
        "version": provider.version,
        "license": provider.license,
        "role": role,
        "functions": stages,
        "row_count": len(batch.rows),
    }


def run_collection_task(
    task: dict[str, Any],
    *,
    providers: ProviderMap | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Execute one data collection inside a compute child process.

    Returns the result payload (the compute entry point atomically writes it).  Tests may
    inject deterministic providers; the production path uses AKShare + baostock.
    """
    started_at = utc_now_iso()
    started_mono = time.monotonic()
    request_id = str(task.get("request_id", "unknown"))
    run_id = str(task.get("run_id", "run"))
    payload = task["collect"]
    data_dir = Path(task["data_dir"])
    cancel_path = Path(task["cancel_file"])
    cancel_check = lambda: cancel_path.exists()  # noqa: E731
    store = DatasetStore(data_dir)
    attempts_log: list[dict[str, Any]] = []
    raw_records: list[RawRecord] = []
    raw_files: list[dict[str, Any]] = []
    cross_report: dict[str, Any] = {"status": "not_requested"}
    degraded = False
    primary_failure: dict[str, Any] | None = None
    used_provider: MarketDataProvider | None = None
    used_batch: ProviderBatch | None = None
    calendar: list[str] = []
    quality: QualityResult | None = None
    frame: pd.DataFrame | None = None
    try:
        registry: ProviderMap = default_providers()
        if providers:
            registry.update(providers)
        primary_name = str(payload["primary"])
        fallback_name = payload.get("fallback")
        primary = registry.get(primary_name)
        if primary is None:
            return {"status": "failed", "mode": "market_collect", "error_code": "UNKNOWN_PROVIDER",
                    "detail": primary_name, "retryable": False, "request_id": request_id,
                    "started_at": started_at, "ended_at": utc_now_iso()}
        max_attempts = int(payload["max_attempts"])
        retry_base_s = float(payload["retry_base_s"])
        try:
            used_batch, calendar = _provider_fetch(
                primary, payload, max_attempts=max_attempts, retry_base_s=retry_base_s,
                sleep_fn=sleep_fn, cancel_check=cancel_check, attempts_log=attempts_log, raw_sink=raw_records,
            )
            used_provider = primary
        except FetchExhausted as exc:
            primary_failure = {
                "stage": exc.stage, "error_code": exc.error_code, "detail": exc.detail,
                "retryable": exc.retryable, "attempts": exc.attempts,
            }
            used_provider = None
        if used_provider is None:
            if fallback_name is None:
                if raw_records:
                    raw_files = store.write_raw(run_id, raw_records)
                return {
                    "status": "failed", "mode": "market_collect", "error_code": "PROVIDER_UNAVAILABLE",
                    "detail": "primary provider failed and no fallback is configured",
                    "retryable": bool(primary_failure and primary_failure["retryable"]),
                    "request_id": request_id, "provider_attempts": attempts_log,
                    "primary_failure": primary_failure, "degraded": True,
                    "raw_files": raw_files,
                    "started_at": started_at, "ended_at": utc_now_iso(),
                }
            fallback = registry.get(str(fallback_name))
            if fallback is None:
                return {
                    "status": "failed", "mode": "market_collect", "error_code": "UNKNOWN_PROVIDER",
                    "detail": str(fallback_name), "retryable": False, "request_id": request_id,
                    "started_at": started_at, "ended_at": utc_now_iso(),
                }
            try:
                used_batch, calendar = _provider_fetch(
                    fallback, payload, max_attempts=max_attempts, retry_base_s=retry_base_s,
                    sleep_fn=sleep_fn, cancel_check=cancel_check, attempts_log=attempts_log, raw_sink=raw_records,
                )
                used_provider = fallback
                degraded = True
            except FetchExhausted as exc:
                if raw_records:
                    raw_files = store.write_raw(run_id, raw_records)
                return {
                    "status": "failed", "mode": "market_collect", "error_code": "PROVIDER_UNAVAILABLE",
                    "detail": f"primary failed ({primary_failure}) and fallback failed ({exc.stage}: {exc.error_code}: {exc.detail})",
                    "retryable": bool((primary_failure and primary_failure["retryable"]) or exc.retryable),
                    "request_id": request_id, "provider_attempts": attempts_log,
                    "primary_failure": primary_failure, "degraded": True,
                    "raw_files": raw_files,
                    "started_at": started_at, "ended_at": utc_now_iso(),
                }
        assert used_provider is not None and used_batch is not None
        frame = used_batch.rows[NORMALIZED_COLUMNS].copy() if hasattr(used_batch.rows, "columns") else used_batch.rows
        if payload["cross_check"] and not degraded:
            fallback_name = payload.get("fallback")
            cross_provider = registry.get(str(fallback_name)) if fallback_name else None
            if cross_provider is None:
                cross_report = {"status": "unavailable", "errors": [{
                    "code": "CROSS_CHECK_PROVIDER_MISSING", "detail": f"fallback {fallback_name!r} is unavailable"}]}
            else:
                try:
                    cross_batch, _cross_calendar = _provider_fetch(
                        cross_provider, payload, max_attempts=max_attempts, retry_base_s=retry_base_s,
                        sleep_fn=sleep_fn, cancel_check=cancel_check, attempts_log=attempts_log,
                        raw_sink=raw_records,
                    )
                    cross_report = compare_batches(used_batch.rows, cross_batch.rows)
                    cross_report["secondary_provider"] = cross_provider.name
                    cross_report["secondary_version"] = cross_provider.version
                except FetchExhausted as exc:
                    cross_report = {"status": "unavailable", "errors": [{
                        "code": "CROSS_CHECK_UNAVAILABLE",
                        "detail": f"{exc.stage}: {exc.error_code}: {exc.detail}",
                    }], "retryable": exc.retryable}
        elif payload["cross_check"] and degraded:
            cross_report = {"status": "primary_unavailable", "primary_failure": primary_failure}

        raw_files = store.write_raw(run_id, raw_records) if raw_records else []
        quality = validate_frame(
            frame,
            symbols=list(payload["symbols"]),
            start_date=str(payload["start_date"]),
            end_date=str(payload["end_date"]),
            adjust_mode=str(payload["adjust"]),
            trading_calendar=calendar,
            missing_evidence=payload.get("missing_evidence"),
        )
        if cross_report.get("errors"):
            retryable = bool(cross_report.get("retryable", False))
            for error in cross_report["errors"]:
                quality.issue(
                    "warning" if retryable else "error",
                    "CROSS_CHECK_UNAVAILABLE" if retryable else str(error.get("code", "CROSS_CHECK_ERROR")),
                    int(cross_report.get("large_price_diff_rows", 0)
                        or cross_report.get("large_volume_diff_rows", 0)
                        or cross_report.get("only_primary_rows", 0) + cross_report.get("only_secondary_rows", 0)
                        or 1),
                    str(error.get("detail", "cross-check failed")),
                )
            if retryable:
                # A transient secondary outage is retryable at the job level and never
                # silently downgrades a requested cross-check to "passed".
                return _quarantine_result(
                    store, run_id, request_id, frame, quality, cross_report, raw_files, payload,
                    attempts_log, degraded, primary_failure, started_at, started_mono,
                    error_code="CROSS_CHECK_UNAVAILABLE", retryable=True,
                    detail="cross-check provider unavailable",
                )
        elif cross_report.get("status") == "differences":
            quality.issue(
                "warning", "CROSS_CHECK_DIFFERENCES",
                max(1, int(cross_report.get("price_diff_rows", 0)) + int(cross_report.get("volume_diff_rows", 0))
                    + int(cross_report.get("only_primary_rows", 0)) + int(cross_report.get("only_secondary_rows", 0))),
                f"price_diff_rows={cross_report.get('price_diff_rows')}, "
                f"volume_diff_rows={cross_report.get('volume_diff_rows')}, "
                f"only_primary_rows={cross_report.get('only_primary_rows')}, "
                f"only_secondary_rows={cross_report.get('only_secondary_rows')}",
            )
        if degraded:
            quality.issue("warning", "DEGRADED_TO_FALLBACK", 1,
                          f"primary {primary.name} failed; actual source is {used_provider.name}")
        if not quality.passed:
            return _quarantine_result(
                store, run_id, request_id, frame, quality, cross_report, raw_files, payload,
                attempts_log, degraded, primary_failure, started_at, started_mono,
                error_code="DATA_QUALITY_REJECTED", retryable=False,
                detail="quality gate rejected the batch",
            )
        assert quality.status in {"PASSED", "PASSED_WITH_WARNINGS"}
        if used_provider.name == "akshare":
            source_stages = [
                getattr(used_provider, "history_function", "stock_zh_a_hist_sina"),
                getattr(used_provider, "calendar_function", "calendar_trade_date_hist_sina"),
            ]
        else:
            source_stages = ["query_history_k_data_plus", "query_trade_dates"]
        sources = [_source_entry(used_provider, "actual", used_batch, source_stages)]
        if not degraded and payload["cross_check"]:
            sec = registry.get(str(payload.get("fallback")))
            if sec is not None:
                sources.append({
                    "provider": sec.name, "version": sec.version, "license": sec.license,
                    "role": "cross_check", "functions": source_stages, "row_count": int(cross_report.get("matched_rows", 0)),
                })
        observed_symbols = sorted({str(value) for value in frame["symbol"].dropna().unique()})
        requested_symbols = sorted(str(value) for value in payload["symbols"])
        manifest_metadata: dict[str, Any] = {
            "market": "CN",
            "asset": "a_share",
            "timeframe": "1d",
            "adjust_mode": str(payload["adjust"]),
            "start_date": str(payload["start_date"]),
            "end_date": str(payload["end_date"]),
            "symbols": observed_symbols,
            "requested_symbols": requested_symbols,
            "request_id": request_id,
            "run_id": run_id,
            "ingest_job_id": task.get("job_id"),
            "primary_provider": primary.name,
            "actual_source": used_provider.name,
            "degraded": degraded,
            "primary_failure": primary_failure,
            "sources": sources,
            "provider_attempts": attempts_log,
            "cross_check": cross_report,
            "quality": quality.to_dict(),
            "raw_files": raw_files,
            "raw_index_sha256": raw_index_sha256(raw_files),
            "value_units": {
                "price": "CNY_per_share", "volume": "shares", "amount": "CNY", "turnover": "percent",
            },
            "fetched_at": utc_now_iso(),
            "created_at": utc_now_iso(),
            "coverage_gaps": _coverage_gaps(used_provider.name, payload),
        }
        published = store.publish_dataset(run_id=run_id, frame=frame, metadata=manifest_metadata)
        ended_at = utc_now_iso()
        return {
            "status": "succeeded",
            "mode": "market_collect",
            "request_id": request_id,
            "dataset_version": published["dataset_version"],
            "manifest_path": published["manifest_path"],
            "manifest_sha256": published["manifest_sha256"],
            "dataset_created": published["created"],
            "degraded": degraded,
            "quality_status": quality.status,
            "row_count": len(frame),
            "symbol_count": int(frame["symbol"].nunique()),
            "actual_source": used_provider.name,
            "cross_check_status": cross_report.get("status"),
            "cross_check": cross_report,
            "raw_files_count": len(raw_files),
            "started_at": started_at,
            "ended_at": ended_at,
            "elapsed_s": round(time.monotonic() - started_mono, 4),
            "pid": task.get("_pid"),
        }
    except CollectionCancelled as exc:
        if raw_records and not raw_files:
            try:
                raw_files = store.write_raw(run_id, raw_records)
            except Exception:
                pass
        return {
            "status": "cancelled", "mode": "market_collect", "request_id": request_id,
            "detail": str(exc), "raw_files": raw_files, "raw_files_count": len(raw_files),
            "started_at": started_at,
            "ended_at": utc_now_iso(), "elapsed_s": round(time.monotonic() - started_mono, 4),
        }
    except Exception as exc:
        if raw_records and not raw_files:
            try:
                raw_files = store.write_raw(run_id, raw_records)
            except Exception:
                pass
        return {
            "status": "failed", "mode": "market_collect", "request_id": request_id,
            "error_code": "COLLECT_INTERNAL_ERROR", "detail": f"{type(exc).__name__}: {exc}",
            "traceback_tail": traceback.format_exc()[-2000:], "retryable": False,
            "raw_files": raw_files, "raw_files_count": len(raw_files), "started_at": started_at,
            "ended_at": utc_now_iso(), "elapsed_s": round(time.monotonic() - started_mono, 4),
        }


def _coverage_gaps(provider: str, payload: dict[str, Any]) -> list[str]:
    gaps: list[str] = []
    if provider == "baostock":
        bj = [s for s in payload["symbols"] if s[0] in {"4", "8"}]
        if bj:
            gaps.append(f"baostock has no Beijing exchange feed for symbols: {bj}")
    if payload["adjust"] != "none":
        gaps.append("adjusted prices are provider-computed and may differ from official corporate-action factors")
    gaps.append("provider snapshot is not a substitute for M1-07 historical coverage verification")
    return gaps


def _quarantine_result(
    store: DatasetStore,
    run_id: str,
    request_id: str,
    frame: pd.DataFrame | None,
    quality: QualityResult,
    cross_report: dict[str, Any],
    raw_files: list[dict[str, Any]],
    payload: dict[str, Any],
    attempts_log: list[dict[str, Any]],
    degraded: bool,
    primary_failure: dict[str, Any] | None,
    started_at: str,
    started_mono: float,
    *,
    error_code: str,
    retryable: bool,
    detail: str,
) -> dict[str, Any]:
    report = {
        "request_id": request_id,
        "payload": payload,
        "quality": quality.to_dict(),
        "cross_check": cross_report,
        "provider_attempts": attempts_log,
        "degraded": degraded,
        "primary_failure": primary_failure,
        "errors": [error_code] + ([str(item["code"]) for item in cross_report.get("errors", [])]
                                 if cross_report.get("errors") else []),
    }
    quarantine = store.write_quarantine(
        run_id, request_id=request_id, reason=error_code, report=report, frame=frame, raw_files=raw_files
    )
    return {
        "status": "failed",
        "mode": "market_collect",
        "request_id": request_id,
        "error_code": error_code,
        "detail": detail,
        "retryable": retryable,
        "quality": quality.to_dict(),
        "cross_check": cross_report,
        "provider_attempts": attempts_log,
        "degraded": degraded,
        "primary_failure": primary_failure,
        "quarantine": quarantine,
        "raw_files_count": len(raw_files),
        "started_at": started_at,
        "ended_at": utc_now_iso(),
        "elapsed_s": round(time.monotonic() - started_mono, 4),
    }
