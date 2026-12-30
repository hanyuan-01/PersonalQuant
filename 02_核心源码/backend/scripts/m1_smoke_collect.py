"""M1 live smoke: small public collection, rerun, integrity isolation and version reproduction.

Runs the real single-writer Worker in this process and drives the same ``quant-data``
CLI entry functions used by Windows operators.  Live network calls are limited to one
A-share symbol and one week of daily bars (unadjusted + QFQ), with a baostock cross-check.
The default runtime directory is dedicated to this smoke and is safe to recreate; the
immutable datasets remain in the configured project data directory.

Run from the backend directory:

    .\.venv\Scripts\python.exe scripts\m1_smoke_collect.py

Exit code 0 only if every assertion succeeds.  A JSON summary is written to
``07_测试验收/_evidence/m1/live_smoke_summary.json`` unless --summary is supplied.
"""

from __future__ import annotations

import argparse
import contextlib
import io
import json
import os
import shutil
import sys
import threading
import time
from pathlib import Path
from typing import Any

from personal_quant import data_cli
from personal_quant.config import ensure_dirs, load_settings, project_root
from personal_quant.marketdata.store import DatasetIntegrityError, DatasetStore
from personal_quant.worker import Worker


def _cli(argv: list[str], settings: Any) -> tuple[int, dict[str, Any]]:
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        code = data_cli.main(argv, settings=settings)
    text = buf.getvalue().strip()
    start = text.find("{")
    if start < 0:
        raise RuntimeError(f"CLI emitted no JSON: {text!r}")
    return code, json.loads(text[start:])


def _wait_result(settings: Any, request_id: str, timeout: float = 240.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    last: dict[str, Any] | None = None
    while time.monotonic() < deadline:
        code, last = _cli(["status", "--request-id", request_id], settings)
        if code == 0 and last.get("status") in {"SUCCEEDED", "FAILED", "CANCELLED"}:
            return last
        time.sleep(0.5)
    raise TimeoutError(f"request {request_id} did not settle: {last}")


def _collect(
    settings: Any,
    *,
    tag: str,
    symbol: str,
    start: str,
    end: str,
    adjust: str,
) -> dict[str, Any]:
    request_id = f"m1-smoke-{tag}"
    args = [
        "collect", "--symbols", symbol, "--start-date", start, "--end-date", end,
        "--adjust", adjust, "--fallback", "baostock", "--cross-check",
        "--min-interval", "0.5", "--max-attempts", "2", "--retry-base", "0.5",
        "--max-job-attempts", "2", "--request-id", request_id,
        "--idempotency-key", f"m1-smoke-key-{tag}", "--wait", "--timeout", "240",
    ]
    started = time.monotonic()
    code, payload = _cli(args, settings)
    if code != 0 or not payload.get("run"):
        raise RuntimeError(f"collect {tag} failed: code={code} payload={payload}")
    run = payload["run"]
    if run.get("timed_out") or run.get("status") != "SUCCEEDED":
        raise RuntimeError(f"collect {tag} did not succeed: {json.dumps(run, ensure_ascii=False)[:2000]}")
    job_result = run.get("job", {}).get("result") or {}
    return {
        "request_id": request_id,
        "status": run.get("status"),
        "dataset_version": run.get("dataset_version"),
        "job_id": run.get("job_id"),
        "elapsed_s": round(time.monotonic() - started, 3),
        "job_result": job_result,
    }


def _expect_integrity_failure(store: DatasetStore, version: str, target: Path) -> str:
    backup = target.with_name(f"{target.name}.smoke-backup-{os.getpid()}")
    shutil.copytree(target, backup)
    try:
        parquet = target / "data.parquet"
        original = parquet.read_bytes()
        parquet.write_bytes(original[:-1] + bytes([original[-1] ^ 0xFF]))
        try:
            store.verify_dataset(version)
        except DatasetIntegrityError as exc:
            message = str(exc)
        else:
            raise AssertionError("tampered dataset unexpectedly passed verification")
    finally:
        shutil.rmtree(target)
        backup.rename(target)
    # The immutable original is restored byte-for-byte and must still verify.
    store.verify_dataset(version)
    return message


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--symbol", default="000001")
    parser.add_argument("--start-date", default="2024-12-02")
    parser.add_argument("--end-date", default="2024-12-06")
    parser.add_argument("--runtime-root", default="runtime/m1_smoke")
    parser.add_argument("--data-dir", default="runtime/m1_smoke/data")
    parser.add_argument("--summary", default=None)
    args = parser.parse_args(argv)

    root = project_root()
    runtime_dir = (root / args.runtime_root).resolve()
    allowed = (root / "runtime").resolve()
    if runtime_dir == allowed or allowed not in runtime_dir.parents or not runtime_dir.name.startswith("m1_smoke"):
        raise SystemExit(f"refusing to recreate unsafe runtime directory: {runtime_dir}")
    if runtime_dir.exists():
        shutil.rmtree(runtime_dir)

    data_dir = (root / args.data_dir).resolve()
    log_dir = runtime_dir / "logs"
    os.environ["PQ_RUNTIME_DIR"] = str(runtime_dir)
    os.environ["PQ_DB_PATH"] = str(runtime_dir / "personal_quant.sqlite3")
    os.environ["PQ_DATA_DIR"] = str(data_dir)
    os.environ["PQ_LOG_DIR"] = str(log_dir)
    settings = load_settings()
    ensure_dirs(settings)
    store = DatasetStore(data_dir)

    worker = Worker(settings, worker_id="m1-smoke-worker")
    worker.start()
    thread = threading.Thread(target=worker.run_forever, name="m1-smoke-worker", daemon=True)
    thread.start()
    summary: dict[str, Any] = {
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "symbol": args.symbol,
        "range": [args.start_date, args.end_date],
        "runtime_dir": str(runtime_dir),
        "data_dir": str(data_dir),
        "checks": {},
    }
    try:
        none_first = _collect(
            settings, tag="none-1", symbol=args.symbol, start=args.start_date,
            end=args.end_date, adjust="none",
        )
        none_rerun = _collect(
            settings, tag="none-2", symbol=args.symbol, start=args.start_date,
            end=args.end_date, adjust="none",
        )
        qfq = _collect(
            settings, tag="qfq-1", symbol=args.symbol, start=args.start_date,
            end=args.end_date, adjust="qfq",
        )
        for item in (none_first, none_rerun, qfq):
            item["dataset_created"] = bool(item["job_result"].get("dataset_created"))
            item["actual_source"] = item["job_result"].get("actual_source")
            item["cross_check_status"] = item["job_result"].get("cross_check_status")
            item["quality_status"] = item["job_result"].get("quality_status")
            item["row_count"] = item["job_result"].get("row_count")
            item["degraded"] = item["job_result"].get("degraded")

        v_none = str(none_first["dataset_version"])
        v_qfq = str(qfq["dataset_version"])
        assert v_none == none_rerun["dataset_version"], "same content must yield the same dataset_version"
        assert v_none != v_qfq, "unadjusted and QFQ content must not collide"
        assert none_first["dataset_created"] is True
        assert none_rerun["dataset_created"] is False
        assert none_first["quality_status"] == "PASSED", none_first["quality_status"]
        assert none_first["actual_source"] == "akshare"
        assert none_first["cross_check_status"] == "matched", none_first["cross_check_status"]
        assert none_first["row_count"] == 5, none_first["row_count"]
        assert none_first["job_result"].get("degraded") is False
        assert qfq["row_count"] == 5 and qfq["quality_status"] == "PASSED"
        assert qfq["actual_source"] == "akshare"

        manifest_none = store.verify_dataset(v_none)
        manifest_qfq = store.verify_dataset(v_qfq)
        history = store.read_dataset(v_none, symbols=[args.symbol], start_date=args.start_date, end_date=args.end_date)
        assert len(history) == 5
        assert sorted(history["date"].tolist()) == [
            "2024-12-02", "2024-12-03", "2024-12-04", "2024-12-05", "2024-12-06",
        ]
        assert float(history.loc[history["date"] == "2024-12-02", "volume"].iloc[0]) == 97543366.0
        assert manifest_none["actual_source"] == "akshare"
        assert manifest_none["adjust_mode"] == "none"
        assert manifest_qfq["adjust_mode"] == "qfq"
        assert manifest_none["raw_files"], "raw source snapshots must be retained"
        for raw in manifest_none["raw_files"]:
            # Manifest raw paths are portable, data-dir-relative paths.
            assert (store.data_dir / raw["path"]).is_file(), raw

        tampered_target = store.datasets_dir / v_none
        integrity_error = _expect_integrity_failure(store, v_none, tampered_target)

        summary["collections"] = {
            "unadjusted": none_first,
            "unadjusted_rerun": none_rerun,
            "qfq": qfq,
        }
        summary["checks"] = {
            "network_collection_succeeded": True,
            "row_count": 5,
            "dataset_versions": {"none": v_none, "qfq": v_qfq},
            "rerun_same_version_and_deduped": True,
            "cross_check_status": none_first["cross_check_status"],
            "actual_source": none_first["actual_source"],
            "raw_files_retained": len(manifest_none["raw_files"]),
            "integrity_tamper_rejected": integrity_error,
            "integrity_restored_and_verified": True,
            "duckdb_read_verified": True,
            "manifest_none_sha256": manifest_none["parquet_sha256"],
            "manifest_qfq_sha256": manifest_qfq["parquet_sha256"],
            "raw_index_sha256": manifest_none["raw_index_sha256"],
            "content_hash_none": manifest_none["content_hash"],
        }
        summary["ok"] = True
        summary["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    finally:
        worker.stop()
        thread.join(timeout=15)
        if thread.is_alive():
            worker.shutdown()

    output = Path(args.summary) if args.summary else (
        root / "07_测试验收" / "_evidence" / "m1" / "live_smoke_summary.json"
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(summary["checks"], ensure_ascii=False, indent=2))
    print(f"LIVE SMOKE PASS -> {output}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
