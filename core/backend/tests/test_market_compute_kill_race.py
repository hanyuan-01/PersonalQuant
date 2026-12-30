"""Deterministic kill-switch commit races for market-data registration."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pandas as pd
import pytest

from personal_quant.compute import ComputeRun
from personal_quant.config import Settings
from personal_quant.db import connect_rw, utc_now_iso
from personal_quant.marketdata.store import DatasetStore
from personal_quant.worker import Worker

DATES = ["2024-01-02", "2024-01-03", "2024-01-04"]
SYMBOLS = ["600519"]


def _frame() -> pd.DataFrame:
    rows = []
    for index, day in enumerate(DATES):
        price = 20.0 + index * 0.1
        rows.append(
            {
                "symbol": "600519", "date": day, "open": price, "high": price + 0.2,
                "low": price - 0.2, "close": price + 0.05, "volume": 5000.0,
                "amount": (price + 0.05) * 5000.0, "turnover": 1.0, "adjust_mode": "none",
                "source": "fixture",
            }
        )
    return pd.DataFrame(rows)


def _read(settings: Settings, sql: str, params: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
    con = sqlite3.connect(settings.db_path)
    con.row_factory = sqlite3.Row
    try:
        return con.execute(sql, params).fetchall()
    finally:
        con.close()


def _publish(settings: Settings, run_id: str, request_id: str) -> tuple[str, str, str]:
    store = DatasetStore(settings.data_dir)
    frame = _frame()
    now = utc_now_iso()
    metadata: dict[str, Any] = {
        "market": "CN", "asset": "a_share", "timeframe": "1d", "adjust_mode": "none",
        "start_date": DATES[0], "end_date": DATES[-1], "symbols": SYMBOLS,
        "request_id": request_id, "run_id": run_id, "created_at": now,
        "primary_provider": "fixture", "actual_source": "fixture", "degraded": False,
        "sources": [{"provider": "fixture", "role": "actual", "version": "fixture-1", "license": "TEST-ONLY"}],
        "quality": {"status": "PASSED", "errors": [], "warnings": [], "stats": {"row_count": len(frame)}},
        "coverage_gaps": ["TEST fixture only, not a market-coverage audit"],
        "value_units": {"price": "CNY_per_share", "volume": "shares", "amount": "CNY", "turnover": "percent"},
    }
    published = store.publish_dataset(run_id=run_id, frame=frame, metadata=metadata)
    manifest_path = store._manifest_path(published["dataset_version"])
    return published["dataset_version"], str(manifest_path), hashlib.sha256(manifest_path.read_bytes()).hexdigest()


def _seed_running_market_job(settings: Settings, *, request_id: str) -> int:
    now = utc_now_iso()
    payload = {
        "request_id": request_id, "mode": "market_collect", "seconds": 0.0, "ignore_cancel": False,
        "collect": {
            "symbols": SYMBOLS, "start_date": DATES[0], "end_date": DATES[-1], "adjust": "none",
            "primary": "fixture", "fallback": None, "cross_check": False, "min_interval_s": 0.0,
            "max_attempts": 1, "retry_base_s": 0.25, "max_job_attempts": 2,
        },
    }
    con = connect_rw(settings.db_path)
    try:
        cursor = con.execute(
            """INSERT INTO jobs(job_type, idempotency_key, status, payload_json, attempts, created_at, updated_at)
               VALUES ('market_collect', ?, 'RUNNING', ?, 1, ?, ?)""",
            (f"market_collect:{request_id}", json.dumps(payload), now, now),
        )
        assert cursor.lastrowid is not None
        job_id = int(cursor.lastrowid)
        con.execute(
            """INSERT INTO ingest_runs(request_id, job_id, dataset_version, status, error_code,
                                       detail_json, manifest_path, created_at, updated_at)
               VALUES (?, ?, NULL, 'RUNNING', NULL, ?, NULL, ?, ?)""",
            (request_id, job_id, json.dumps({"attempted": 1}), now, now),
        )
        con.execute(
            """INSERT INTO compute_runs(request_id, job_id, status, pid, heartbeat_at, started_at)
               VALUES (?, ?, 'RUNNING', 0, ?, ?)""",
            (request_id, job_id, now, now),
        )
        return job_id
    finally:
        con.close()


def _run(tmp_path: Path, request_id: str, run_id: str, job_id: int) -> ComputeRun:
    return ComputeRun(
        request_id=request_id, run_id=run_id, run_dir=tmp_path / "compute" / run_id, job_id=job_id,
        proc=SimpleNamespace(pid=0), task_file=tmp_path / "task.json",
        result_file=tmp_path / "result.json", cancel_file=tmp_path / "cancel.json",
        scratch_file=tmp_path / "scratch.bin", started_at_ns=0, started_at=utc_now_iso(),
        seconds=0.0, mode="market_collect", ignore_cancel=False,
    )


def _success_result(request_id: str, version: str, manifest_path: str, manifest_sha: str) -> dict[str, Any]:
    return {
        "status": "succeeded", "mode": "market_collect", "request_id": request_id,
        "dataset_version": version, "manifest_path": manifest_path, "manifest_sha256": manifest_sha,
        "row_count": 3, "symbol_count": 1, "quality_status": "PASSED", "elapsed_s": 0.01,
    }


def _assert_cancelled_and_quarantined(
    settings: Settings, request_id: str, job_id: int, version: str, manifest_path: str,
) -> None:
    job = _read(settings, "SELECT status, result_json FROM jobs WHERE id=?", (job_id,))[0]
    assert job["status"] == "CANCELLED"
    job_result = json.loads(job["result_json"])
    assert job_result["status"] == "cancelled"
    assert job_result["error_code"] == "KILL_SWITCH_ACTIVE"
    assert "quarantined_path" in job_result

    run_row = _read(settings, "SELECT status FROM compute_runs WHERE request_id=?", (request_id,))[0]
    assert run_row["status"] == "CANCELLED"
    ingest = _read(
        settings,
        "SELECT status, dataset_version, manifest_path, error_code FROM ingest_runs WHERE request_id=?",
        (request_id,),
    )[0]
    assert ingest["status"] == "CANCELLED"
    assert ingest["error_code"] == "KILL_SWITCH_ACTIVE"
    assert ingest["dataset_version"] is None and ingest["manifest_path"] is None

    # The successful-registration transaction was rolled back and the published bytes
    # were moved out of datasets/ so no unregistered manifest remains visible/readable.
    assert _read(settings, "SELECT COUNT(*) AS n FROM datasets WHERE dataset_version=?", (version,))[0]["n"] == 0
    store = DatasetStore(settings.data_dir)
    assert store.list_datasets() == []
    assert not Path(manifest_path).exists()
    quarantine_root = settings.data_dir / "quarantine" / "unregistered"
    moved = list(quarantine_root.iterdir())
    assert len(moved) == 1
    assert (moved[0] / "manifest.json").is_file() and (moved[0] / "data.parquet").is_file()
    assert (moved[0] / "unregistered.json").is_file()
    assert str(moved[0]) == job_result["quarantined_path"]

    events = {
        row["event_type"]
        for row in _read(settings, "SELECT event_type FROM audit_log WHERE request_id=?", (request_id,))
    }
    assert "COMPUTE_CANCELLED" in events
    assert "UNREGISTERED_DATASET_QUARANTINED" in events
    assert "DATASET_REGISTERED" not in events
    assert "COMPUTE_FINISHED" not in events


def test_finish_compute_kill_prelatched_never_registers_or_leaves_visible_dataset(
    worker: Worker, settings: Settings, tmp_path: Path,
) -> None:
    request_id, run_id = "kill-pre-request", "kill-pre-run"
    job_id = _seed_running_market_job(settings, request_id=request_id)
    version, manifest_path, manifest_sha = _publish(settings, run_id, request_id)
    worker.gate.arm_kill({"request_id": "kill-pre", "reason": "pre-latched regression"})

    worker._finish_compute(
        _run(tmp_path, request_id, run_id, job_id),
        _success_result(request_id, version, manifest_path, manifest_sha),
    )

    _assert_cancelled_and_quarantined(settings, request_id, job_id, version, manifest_path)


@pytest.mark.parametrize("kill_point", ["after_compute_finish_check", "before_compute_finish_commit"])
def test_finish_compute_kill_between_check_and_commit_rolls_back_success(
    worker: Worker, settings: Settings, tmp_path: Path, kill_point: str,
) -> None:
    request_id, run_id = f"kill-race-{kill_point}", f"run-kill-race-{kill_point}"
    job_id = _seed_running_market_job(settings, request_id=request_id)
    version, manifest_path, manifest_sha = _publish(settings, run_id, request_id)

    entered = threading.Event()
    release = threading.Event()
    errors: list[BaseException] = []

    def hook(point: str) -> None:
        if point == kill_point:
            entered.set()
            assert release.wait(timeout=10), "test did not release paused compute transaction"

    worker.fault_hook = hook

    def finish() -> None:
        try:
            worker._finish_compute(
                _run(tmp_path, request_id, run_id, job_id),
                _success_result(request_id, version, manifest_path, manifest_sha),
            )
        except BaseException as exc:  # keep thread failures visible to the assertion below
            errors.append(exc)

    thread = threading.Thread(target=finish, daemon=True)
    thread.start()
    try:
        assert entered.wait(timeout=10), f"worker never reached {kill_point}"
        assert worker.gate.is_latched() is False
        # The kill wins after the internal check and after the uncommitted writes at the
        # second point. No SQLite work is needed to arm the latch; the worker's final
        # check under gate.mu must reject COMMIT and roll back the whole transaction.
        worker.gate.arm_kill({"request_id": f"kill-{kill_point}", "reason": "commit race regression"})
        release.set()
        thread.join(timeout=10)
        assert not thread.is_alive(), "compute finish thread did not exit"
        assert errors == []
    finally:
        release.set()
        worker.fault_hook = None

    _assert_cancelled_and_quarantined(settings, request_id, job_id, version, manifest_path)


def test_finish_compute_ordinary_cancellation_quarantines_unregistered_dataset(
    worker: Worker, settings: Settings, tmp_path: Path,
) -> None:
    """A cancel that races with a succeeded collector result never registers or leaks files."""
    request_id, run_id = "cancel-ordinary-request", "cancel-ordinary-run"
    job_id = _seed_running_market_job(settings, request_id=request_id)
    version, manifest_path, manifest_sha = _publish(settings, run_id, request_id)

    worker._finish_compute(
        _run(tmp_path, request_id, run_id, job_id),
        _success_result(request_id, version, manifest_path, manifest_sha),
        cancelled_by="cancel_requested",
    )

    job = _read(settings, "SELECT status, result_json FROM jobs WHERE id=?", (job_id,))[0]
    assert job["status"] == "CANCELLED"
    job_result = json.loads(job["result_json"])
    assert job_result["status"] == "cancelled"
    assert job_result["error_code"] == "CANCELLED"
    assert "quarantined_path" in job_result
    run_row = _read(settings, "SELECT status FROM compute_runs WHERE request_id=?", (request_id,))[0]
    assert run_row["status"] == "CANCELLED"
    ingest = _read(
        settings,
        "SELECT status, dataset_version, manifest_path, error_code FROM ingest_runs WHERE request_id=?",
        (request_id,),
    )[0]
    assert ingest["status"] == "CANCELLED"
    assert ingest["error_code"] == "CANCELLED"
    assert ingest["dataset_version"] is None and ingest["manifest_path"] is None
    assert _read(settings, "SELECT COUNT(*) AS n FROM datasets WHERE dataset_version=?", (version,))[0]["n"] == 0
    assert DatasetStore(settings.data_dir).list_datasets() == []
    assert not Path(manifest_path).exists()
    moved = list((settings.data_dir / "quarantine" / "unregistered").iterdir())
    assert len(moved) == 1 and str(moved[0]) == job_result["quarantined_path"]
    events = {
        row["event_type"]
        for row in _read(settings, "SELECT event_type FROM audit_log WHERE request_id=?", (request_id,))
    }
    assert "COMPUTE_CANCELLED" in events
    assert "UNREGISTERED_DATASET_QUARANTINED" in events
    assert "DATASET_REGISTERED" not in events and "COMPUTE_FINISHED" not in events
