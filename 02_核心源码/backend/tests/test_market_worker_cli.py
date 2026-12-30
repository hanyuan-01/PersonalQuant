"""M1 worker registration, CLI, point-in-time rules and coverage hard-gate tests."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pandas as pd
import pytest
from fastapi.testclient import TestClient

from conftest import command, tick_until, wait_command_via_ticks
from personal_quant import data_cli
from personal_quant.compute import ComputeRun
from personal_quant.config import Settings
from personal_quant.db import connect_rw, utc_now_iso
from personal_quant.marketdata.coverage import COVERAGE_ITEMS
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


def _read(settings: Settings, sql: str, params: tuple[Any, ...] = ()) -> list[Any]:
    import sqlite3

    con = sqlite3.connect(settings.db_path)
    con.row_factory = sqlite3.Row
    try:
        return con.execute(sql, params).fetchall()
    finally:
        con.close()


def _cli(capsys: pytest.CaptureFixture[str], settings: Settings, *argv: str) -> tuple[int, Any, Any]:
    code = data_cli.main(list(argv), settings=settings)
    captured = capsys.readouterr()
    out = json.loads(captured.out) if captured.out.strip() else None
    err = json.loads(captured.err) if captured.err.strip() else None
    return code, out, err


def _rule_payload(version: int, *, effective: str, published: str, description: str) -> dict[str, Any]:
    return {
        "rule_set_id": "cn-a-share-daily", "version": version, "name": "A-share daily rule fixture",
        "scope": "A-share daily rule fixture", "effective_from": effective,
        "published_at": published, "source": "TEST fixture only (not production rules)",
        "source_url": "https://example.invalid/rules", "description": description,
        "rules": {
            "price_limit_pct": 10 if version == 1 else 20,
            "lot_size": 100,
            "settlement": "T+1",
        },
    }


def _universe_payload(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "universe_name": "cn-all-a-share", "asof_date": "2024-02-01", "published_at": "2024-02-02",
        "rule_set_id": "cn-a-share-daily", "rule_set_version": 1,
        "source": "TEST fixture only (not historical coverage)", "source_url": "https://example.invalid/universe",
        "description": "two-security universe fixture", "constituents": ["600519", "000001"],
    }
    payload.update(overrides)
    return payload


def _import_via_cli(
    worker: Worker, client: TestClient, settings: Settings, capsys: pytest.CaptureFixture[str],
    tmp_path: Path, name: str, command_name: str, payload: dict[str, Any], request_id: str,
) -> tuple[dict[str, Any], dict[str, Any]]:
    path = tmp_path / f"{name}.json"
    path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    code, accepted, error = _cli(
        capsys, settings, command_name, "--file", str(path), "--request-id", request_id,
    )
    assert code == 0, (accepted, error)
    assert accepted["accepted"] is True and accepted["request_id"] == request_id
    status = wait_command_via_ticks(worker, client, request_id)
    return accepted, status


def test_cli_point_in_time_rules_and_universe_fail_closed(
    worker: Worker, client: TestClient, settings: Settings,
    capsys: pytest.CaptureFixture[str], tmp_path: Path,
) -> None:
    _, status_v1 = _import_via_cli(
        worker, client, settings, capsys, tmp_path, "rule-v1", "rules-import",
        _rule_payload(1, effective="2024-01-01", published="2024-01-15", description="fixture v1"),
        "rule-import-v1",
    )
    assert status_v1["status"] == "done" and status_v1["result"]["created"] is True

    # Publication date is a knowledge cutoff: effective but not yet published must not resolve.
    code, out, err = _cli(
        capsys, settings, "rules", "--rule-set-id", "cn-a-share-daily",
        "--as-of", "2024-01-10", "--known-by", "2024-01-10",
    )
    assert code == 2 and out is None and err["error"] == "RuleNotFound"
    code, rules_v1, _ = _cli(
        capsys, settings, "rules", "--rule-set-id", "cn-a-share-daily",
        "--as-of", "2024-01-20", "--known-by", "2024-01-20",
    )
    assert code == 0 and rules_v1["version"] == 1 and rules_v1["rules"]["price_limit_pct"] == 10

    _, status_v2 = _import_via_cli(
        worker, client, settings, capsys, tmp_path, "rule-v2", "rules-import",
        _rule_payload(2, effective="2024-03-01", published="2024-03-05", description="fixture v2"),
        "rule-import-v2",
    )
    assert status_v2["status"] == "done"
    code, rules_v1_known, _ = _cli(
        capsys, settings, "rules", "--rule-set-id", "cn-a-share-daily",
        "--as-of", "2024-03-01", "--known-by", "2024-03-01",
    )
    assert code == 0 and rules_v1_known["version"] == 1
    code, rules_v2, _ = _cli(
        capsys, settings, "rules", "--rule-set-id", "cn-a-share-daily",
        "--as-of", "2024-03-01", "--known-by", "2024-03-10",
    )
    assert code == 0 and rules_v2["version"] == 2 and rules_v2["rules"]["price_limit_pct"] == 20
    code, _, err = _cli(
        capsys, settings, "rules", "--rule-set-id", "cn-a-share-daily",
        "--as-of", "2023-12-31", "--known-by", "2024-03-10",
    )
    assert code == 2 and err["error"] == "RuleNotFound"

    # Same rule_set_id/version with different content is rejected, not overwritten.
    _, conflict = _import_via_cli(
        worker, client, settings, capsys, tmp_path, "rule-v1-conflict", "rules-import",
        _rule_payload(1, effective="2024-01-01", published="2024-01-15", description="changed"),
        "rule-import-v1-conflict",
    )
    assert conflict["status"] == "rejected" and conflict["error"] == "RULE_SET_CONFLICT"
    assert _read(settings, "SELECT COUNT(*) AS n FROM rule_sets WHERE rule_set_id=? AND version=1",
                 ("cn-a-share-daily",))[0]["n"] == 1

    _, snap_status = _import_via_cli(
        worker, client, settings, capsys, tmp_path, "universe", "universe-import",
        _universe_payload(), "universe-import-1",
    )
    assert snap_status["status"] == "done" and snap_status["result"]["created"] is True
    # The snapshot exists, but its publication is after the caller's knowledge cutoff.
    code, _, err = _cli(
        capsys, settings, "universe", "--name", "cn-all-a-share",
        "--as-of", "2024-02-01", "--known-by", "2024-02-01",
    )
    assert code == 2 and err["error"] == "UniverseNotFound"
    code, universe, _ = _cli(
        capsys, settings, "universe", "--name", "cn-all-a-share",
        "--as-of", "2024-02-01", "--known-by", "2024-02-03",
    )
    assert code == 0 and universe["constituents"] == ["000001", "600519"]
    assert universe["rule_set_version"] == 1 and universe["snapshot_id"].startswith("snap-")

    # A missing rule or a rule not effective yet must reject the snapshot import.
    _, missing = _import_via_cli(
        worker, client, settings, capsys, tmp_path, "universe-missing-rule", "universe-import",
        _universe_payload(rule_set_version=99), "universe-missing-rule",
    )
    assert missing["status"] == "rejected" and missing["error"] == "UNIVERSE_RULE_NOT_FOUND"
    _, early = _import_via_cli(
        worker, client, settings, capsys, tmp_path, "universe-early", "universe-import",
        _universe_payload(asof_date="2023-12-31", published_at="2024-01-02"),
        "universe-early",
    )
    assert early["status"] == "rejected" and early["error"] == "UNIVERSE_RULE_NOT_EFFECTIVE"


def test_cli_coverage_hard_gate_requires_all_nine_verified(
    settings: Settings, capsys: pytest.CaptureFixture[str], tmp_path: Path,
) -> None:
    incomplete = tmp_path / "coverage-incomplete.json"
    incomplete.write_text(json.dumps({"status": "passed", "items": {}}), encoding="utf-8")
    code, result, _ = _cli(capsys, settings, "coverage-check", "--audit-file", str(incomplete))
    assert code == 1 and result["m3_allowed"] is False
    assert len(result["blocking_items"]) == len(COVERAGE_ITEMS)

    items = {
        key: {
            "status": "verified", "source": "TEST-ONLY explicit source",
            "scope": "A-share 2000-2025, documented scope", "gaps": ["known gap documented"],
            "bias": ["known bias documented"],
        }
        for key in COVERAGE_ITEMS
    }
    complete = tmp_path / "coverage-complete.json"
    complete.write_text(
        json.dumps({"status": "verified", "items": items}, ensure_ascii=False), encoding="utf-8",
    )
    code, result, _ = _cli(capsys, settings, "coverage-check", "--audit-file", str(complete))
    assert code == 0 and result["m3_allowed"] is True and result["errors"] == []

    items["historical_st"] = {
        "status": "partial", "source": "TEST-ONLY explicit source",
        "scope": "A-share ST history", "gaps": ["pre-2000 missing"], "bias": ["survivorship"],
    }
    partial = tmp_path / "coverage-partial.json"
    partial.write_text(
        json.dumps({"status": "verified", "items": items}, ensure_ascii=False), encoding="utf-8",
    )
    code, result, _ = _cli(capsys, settings, "coverage-check", "--audit-file", str(partial))
    assert code == 1 and result["m3_allowed"] is False
    assert result["blocking_items"] == ["historical_st"]


def test_cli_collect_cannot_bypass_kill_switch_and_deduplicates_file_submission(
    worker: Worker, client: TestClient, settings: Settings,
    capsys: pytest.CaptureFixture[str],
) -> None:
    kill = client.post("/api/v1/control/kill-switch", json={"reason": "stop data collection test"})
    assert kill.status_code == 202
    kill_id = kill.json()["request_id"]
    tick_until(worker, lambda: command(client, kill_id)["status"] == "active")

    argv = (
        "collect", "--symbols", "600519", "--start-date", "2024-01-02", "--end-date", "2024-01-03",
        "--fallback", "none", "--request-id", "cli-collect-1", "--idempotency-key", "cli-collect-idem-1",
    )
    code, first, _ = _cli(capsys, settings, *argv)
    assert code == 0 and first["accepted"] is True and first["deduplicated"] is False
    code, second, _ = _cli(capsys, settings, *argv)
    assert code == 0 and second["deduplicated"] is True and second["request_id"] == "cli-collect-1"

    rejected = wait_command_via_ticks(worker, client, "cli-collect-1", terminal=("rejected", "done", "failed"))
    assert rejected["status"] == "rejected" and rejected["error"] == "KILL_SWITCH_ACTIVE"
    assert _read(settings, "SELECT COUNT(*) AS n FROM jobs WHERE job_type='market_collect'")[0]["n"] == 0
    assert _read(settings, "SELECT COUNT(*) AS n FROM ingest_runs")[0]["n"] == 0
    store = DatasetStore(settings.data_dir)
    assert store.list_datasets() == []


def test_cli_collect_missing_evidence_file_is_hashed_into_command(
    settings: Settings, capsys: pytest.CaptureFixture[str], tmp_path: Path,
) -> None:
    evidence = [
        {
            "symbol": "600519",
            "reason": "pre_listing",
            "listing_date": "2024-01-03",
            "source": "TEST exchange listing fixture",
            "reference": "LISTING-2024-0103",
        }
    ]
    evidence_path = tmp_path / "missing-evidence.json"
    evidence_path.write_text(json.dumps(evidence), encoding="utf-8")
    argv = (
        "collect", "--symbols", "600519", "--start-date", "2024-01-02", "--end-date", "2024-01-03",
        "--fallback", "none", "--missing-evidence-file", str(evidence_path),
        "--request-id", "cli-evidence-1", "--idempotency-key", "cli-evidence-idem-1",
    )
    code, accepted, error = _cli(capsys, settings, *argv)
    assert code == 0 and error is None and accepted["accepted"] is True
    envelope = json.loads(Path(accepted["command_file"]).read_text(encoding="utf-8"))
    assert envelope["payload"]["missing_evidence"] == evidence

    bad_path = tmp_path / "bad-missing-evidence.json"
    bad_path.write_text(json.dumps({"not": "a list"}), encoding="utf-8")
    code, out, error = _cli(
        capsys, settings, "collect", "--symbols", "600519", "--start-date", "2024-01-02",
        "--end-date", "2024-01-03", "--fallback", "none", "--missing-evidence-file", str(bad_path),
        "--request-id", "cli-evidence-bad", "--idempotency-key", "cli-evidence-bad-idem",
    )
    assert code == 2 and out is None and error["error"] == "CommandError"
    assert "missing evidence file must contain a JSON list" in error["detail"]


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


def _seed_running_market_job(
    settings: Settings, *, request_id: str, attempts: int = 1, max_job_attempts: int = 2,
) -> int:
    now = utc_now_iso()
    payload = {
        "request_id": request_id, "mode": "market_collect", "seconds": 0.0, "ignore_cancel": False,
        "collect": {
            "symbols": SYMBOLS, "start_date": DATES[0], "end_date": DATES[-1], "adjust": "none",
            "primary": "fixture", "fallback": None, "cross_check": False, "min_interval_s": 0.0,
            "max_attempts": 1, "retry_base_s": 0.25, "max_job_attempts": max_job_attempts,
        },
    }
    con = connect_rw(settings.db_path)
    try:
        cursor = con.execute(
            """INSERT INTO jobs(job_type, idempotency_key, status, payload_json, attempts, created_at, updated_at)
               VALUES ('market_collect', ?, 'RUNNING', ?, ?, ?, ?)""",
            (f"market_collect:{request_id}", json.dumps(payload), attempts, now, now),
        )
        assert cursor.lastrowid is not None
        job_id = int(cursor.lastrowid)
        con.execute(
            """INSERT INTO ingest_runs(request_id, job_id, dataset_version, status, error_code,
                                       detail_json, manifest_path, created_at, updated_at)
               VALUES (?, ?, NULL, 'RUNNING', NULL, ?, NULL, ?, ?)""",
            (request_id, job_id, json.dumps({"attempted": attempts}), now, now),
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


def test_worker_finish_compute_registers_catalogue_and_cli_reads_verified_dataset(
    worker: Worker, client: TestClient, settings: Settings,
    capsys: pytest.CaptureFixture[str], tmp_path: Path,
) -> None:
    request_id, run_id = "worker-market-ok", "run-worker-market-ok"
    job_id = _seed_running_market_job(settings, request_id=request_id)
    version, manifest_path, manifest_sha = _publish(settings, run_id, request_id)
    result = {
        "status": "succeeded", "mode": "market_collect", "request_id": request_id,
        "dataset_version": version, "manifest_path": manifest_path, "manifest_sha256": manifest_sha,
        "row_count": 3, "symbol_count": 1, "quality_status": "PASSED", "elapsed_s": 0.01,
    }
    worker._finish_compute(_run(tmp_path, request_id, run_id, job_id), result)

    job = _read(settings, "SELECT status, result_json FROM jobs WHERE id=?", (job_id,))[0]
    assert job["status"] == "SUCCEEDED"
    assert "manifest_verified" in json.loads(job["result_json"])
    ingest = _read(settings, "SELECT status, dataset_version, manifest_path, error_code FROM ingest_runs WHERE request_id=?",
                   (request_id,))[0]
    assert ingest["status"] == "SUCCEEDED" and ingest["dataset_version"] == version
    assert ingest["manifest_path"] == manifest_path and ingest["error_code"] is None
    assert _read(settings, "SELECT dataset_version, quality_status FROM datasets")[0]["dataset_version"] == version
    events = {row["event_type"] for row in _read(settings, "SELECT event_type FROM audit_log WHERE request_id=?", (request_id,))}
    assert {"DATASET_REGISTERED", "COMPUTE_FINISHED"} <= events
    assert _read(settings, "SELECT status FROM compute_runs WHERE request_id=?", (request_id,))[0]["status"] == "SUCCEEDED"

    code, listed, _ = _cli(capsys, settings, "datasets", "list")
    assert code == 0 and listed["count"] == 1 and listed["datasets"][0]["dataset_version"] == version
    code, shown, _ = _cli(capsys, settings, "datasets", "verify", "--version", version)
    assert code == 0 and shown["dataset_version"] == version and shown["row_count"] == 3
    code, read, _ = _cli(
        capsys, settings, "datasets", "read", "--version", version, "--symbols", "600519",
        "--start-date", "2024-01-03", "--end-date", DATES[-1],
    )
    assert code == 0 and read["rows"] == 2
    code, status, _ = _cli(capsys, settings, "status", "--request-id", request_id)
    assert code == 0 and status["status"] == "SUCCEEDED" and status["job"]["status"] == "SUCCEEDED"

    # A tampered immutable dataset is reported by the CLI as an integrity error (exit 2).
    parquet = Path(manifest_path).parent / "data.parquet"
    parquet.write_bytes(parquet.read_bytes() + b"tamper")
    code, _, error = _cli(capsys, settings, "datasets", "verify", "--version", version)
    assert code == 2 and error["error"] == "DatasetIntegrityError"


def test_worker_finish_compute_rejects_tampered_manifest_and_retries_with_cap(
    worker: Worker, settings: Settings, tmp_path: Path,
) -> None:
    # Result claims a manifest hash that does not match disk: no catalogue registration.
    request_bad, run_bad = "worker-market-tamper", "run-worker-market-tamper"
    bad_job = _seed_running_market_job(settings, request_id=request_bad)
    version, manifest_path, _ = _publish(settings, run_bad, request_bad)
    worker._finish_compute(
        _run(tmp_path, request_bad, run_bad, bad_job),
        {
            "status": "succeeded", "mode": "market_collect", "request_id": request_bad,
            "dataset_version": version, "manifest_path": manifest_path,
            "manifest_sha256": "0" * 64, "row_count": 3,
        },
    )
    assert _read(settings, "SELECT status FROM jobs WHERE id=?", (bad_job,))[0]["status"] == "FAILED"
    bad_ingest = _read(settings, "SELECT status, error_code FROM ingest_runs WHERE request_id=?", (request_bad,))[0]
    assert bad_ingest["status"] == "FAILED" and bad_ingest["error_code"] == "DATASET_INTEGRITY_FAILED"
    assert _read(settings, "SELECT COUNT(*) AS n FROM datasets")[0]["n"] == 0
    result = json.loads(_read(settings, "SELECT result_json FROM jobs WHERE id=?", (bad_job,))[0]["result_json"])
    assert result["retryable"] is False

    # A retryable collector failure is requeued without incrementing attempts here; the next
    # claim consumes attempt 2 and an exhausted retry becomes FAILED/FAILED.
    request_retry, run_retry = "worker-market-retry", "run-worker-market-retry"
    retry_job = _seed_running_market_job(
        settings, request_id=request_retry, attempts=1, max_job_attempts=2,
    )
    worker._finish_compute(
        _run(tmp_path, request_retry, run_retry, retry_job),
        {
            "status": "failed", "mode": "market_collect", "request_id": request_retry,
            "error_code": "CROSS_CHECK_UNAVAILABLE", "retryable": True,
        },
    )
    row = _read(settings, "SELECT status, attempts FROM jobs WHERE id=?", (retry_job,))[0]
    assert row["status"] == "PENDING" and row["attempts"] == 1
    ingest = _read(settings, "SELECT status, error_code FROM ingest_runs WHERE request_id=?", (request_retry,))[0]
    assert ingest["status"] == "RUNNING" and ingest["error_code"] is None
    retry_result = json.loads(_read(settings, "SELECT result_json FROM jobs WHERE id=?", (retry_job,))[0]["result_json"])
    assert retry_result["retry_scheduled"] is True

    claimed = worker._claim_next_job()
    assert claimed is not None and claimed["id"] == retry_job and claimed["attempts"] == 2
    worker._finish_compute(
        _run(tmp_path, request_retry, run_retry, retry_job),
        {
            "status": "failed", "mode": "market_collect", "request_id": request_retry,
            "error_code": "CROSS_CHECK_UNAVAILABLE", "retryable": True,
        },
    )
    assert _read(settings, "SELECT status, attempts FROM jobs WHERE id=?", (retry_job,))[0]["status"] == "FAILED"
    final = _read(settings, "SELECT status, error_code FROM ingest_runs WHERE request_id=?", (request_retry,))[0]
    assert final["status"] == "FAILED" and final["error_code"] == "CROSS_CHECK_UNAVAILABLE"
    assert _read(settings, "SELECT COUNT(*) AS n FROM datasets")[0]["n"] == 0
