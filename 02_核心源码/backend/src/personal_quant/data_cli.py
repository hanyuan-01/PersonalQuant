"""Windows-friendly M1 data commands: submit inbox work, query catalog, import rules.

The CLI is a read-only observer of SQLite. Collection and rule imports are submitted as
file-inbox commands and applied only by the single worker writer.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import time
from typing import Any

from .commands import (
    DATA_COLLECT,
    RULE_SET_IMPORT,
    UNIVERSE_SNAPSHOT_IMPORT,
    CommandError,
    CommandStore,
    make_envelope,
)
from .config import Settings, load_settings
from .db import connect_ro
from .fsutil import read_json
from .marketdata.coverage import evaluate_coverage_audit, load_coverage_audit
from .marketdata.rules import RuleNotFound, UniverseNotFound, resolve_rule_set, resolve_universe
from .marketdata.store import DatasetIntegrityError, DatasetStore
from .timeutil import utc_now_iso


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="quant-data", description="M1 market data commands")
    parser.add_argument("--db", default=None, help="override SQLite path (default: settings.db_path)")
    sub = parser.add_subparsers(dest="command", required=True)

    collect = sub.add_parser("collect", help="submit an idempotent AKShare/baostock collection command")
    collect.add_argument("--symbols", required=True, help="comma-separated six-digit A-share codes")
    collect.add_argument("--start-date", required=True)
    collect.add_argument("--end-date", required=True)
    collect.add_argument("--adjust", choices=["none", "qfq", "hfq"], default="none")
    collect.add_argument("--fallback", choices=["baostock", "none"], default="baostock")
    collect.add_argument("--cross-check", action="store_true")
    collect.add_argument("--min-interval", type=float, default=0.5)
    collect.add_argument("--max-attempts", type=int, default=3)
    collect.add_argument("--retry-base", type=float, default=0.5)
    collect.add_argument("--max-job-attempts", type=int, default=2)
    collect.add_argument(
        "--missing-evidence-file", default=None,
        help="optional JSON list of explicit evidence records for legitimate missing bars",
    )
    collect.add_argument("--request-id", default=None)
    collect.add_argument("--idempotency-key", default=None)
    collect.add_argument("--wait", action="store_true")
    collect.add_argument("--timeout", type=float, default=300.0)
    collect.add_argument("--json", action="store_true")

    for name, label in (("rules-import", "rule set"), ("universe-import", "universe snapshot")):
        item = sub.add_parser(name, help=f"submit a {label} JSON payload file")
        item.add_argument("--file", required=True)
        item.add_argument("--request-id", default=None)
        item.add_argument("--idempotency-key", default=None)
        item.add_argument("--json", action="store_true")

    rules = sub.add_parser("rules", help="resolve a point-in-time rule set (read-only)")
    rules.add_argument("--rule-set-id", required=True)
    rules.add_argument("--as-of", required=True, help="effective date YYYY-MM-DD")
    rules.add_argument("--known-by", default=None, help="publication knowledge cutoff YYYY-MM-DD")

    universe = sub.add_parser("universe", help="resolve a point-in-time historical universe (read-only)")
    universe.add_argument("--name", required=True)
    universe.add_argument("--as-of", required=True)
    universe.add_argument("--known-by", default=None)

    datasets = sub.add_parser("datasets", help="list/show/verify/read immutable datasets")
    datasets.add_argument("action", choices=["list", "show", "verify", "read"])
    datasets.add_argument("--version", default=None)
    datasets.add_argument("--symbols", default=None)
    datasets.add_argument("--start-date", default=None)
    datasets.add_argument("--end-date", default=None)

    status = sub.add_parser("status", help="read a data collection/import job status (read-only)")
    status.add_argument("--request-id", required=True)

    coverage = sub.add_parser("coverage-check", help="evaluate the M1-07 coverage audit hard gate")
    coverage.add_argument("--audit-file", required=True)
    return parser


def _emit(value: Any) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, default=str))


def _submit(store: CommandStore, kind: str, payload: dict[str, Any], *, request_id: str | None,
            idempotency_key: str | None) -> dict[str, Any]:
    envelope = make_envelope(kind, payload, request_id=request_id, idempotency_key=idempotency_key)
    path, deduplicated, primary_request_id = store.submit_checked(envelope)
    return {
        "accepted": True, "request_id": envelope["request_id"], "idempotency_key": envelope["idempotency_key"],
        "kind": kind, "deduplicated": deduplicated, "primary_request_id": primary_request_id,
        "command_file": str(path), "submitted_at": utc_now_iso(),
    }


def _status_row(con: sqlite3.Connection, request_id: str) -> dict[str, Any]:
    row = con.execute("SELECT * FROM ingest_runs WHERE request_id=?", (request_id,)).fetchone()
    if row is None:
        raise LookupError(f"no ingest run for request_id {request_id!r}")
    item = dict(row)
    for key in ("detail_json",):
        if item.get(key):
            try:
                item[key] = json.loads(item[key])
            except ValueError:
                pass
    job = con.execute("SELECT * FROM jobs WHERE id=?", (item.get("job_id"),)).fetchone()
    if job is not None:
        j = dict(job)
        item["job"] = {
            "id": j["id"], "status": j["status"], "attempts": j["attempts"],
            "result": json.loads(j["result_json"]) if j.get("result_json") else None,
        }
    return item


def _wait_for(settings: Settings, db_override: str | None, request_id: str, timeout: float) -> dict[str, Any]:
    deadline = time.monotonic() + max(0.0, timeout)
    last: dict[str, Any] | None = None
    while True:
        try:
            con = connect_ro(db_override or settings.db_path)
            try:
                last = _status_row(con, request_id)
            except (LookupError, sqlite3.Error):
                last = {"request_id": request_id, "status": "QUEUED", "detail_json": "not yet visible"}
            finally:
                con.close()
        except sqlite3.Error:
            last = {"request_id": request_id, "status": "QUEUED", "detail_json": "not yet visible"}
        if last.get("status") in {"SUCCEEDED", "FAILED", "CANCELLED"}:
            return last
        if time.monotonic() >= deadline:
            return {"timed_out": True, "request_id": request_id, "last_status": last}
        time.sleep(0.25)


def _symbols(value: str) -> list[str]:
    return [part.strip() for part in value.split(",") if part.strip()]


def _registered_manifest_sha256(settings: Settings, db_override: str | None, version: str) -> str:
    con = connect_ro(db_override or settings.db_path)
    try:
        row = con.execute(
            "SELECT manifest_sha256 FROM datasets WHERE dataset_version=?", (version,)
        ).fetchone()
    finally:
        con.close()
    if row is None:
        raise DatasetIntegrityError(f"dataset {version} is not registered in the SQLite catalogue")
    return str(row["manifest_sha256"])


def _datasets_command(args: argparse.Namespace, settings: Settings, store_cli: CommandStore) -> int:
    del store_cli
    store = DatasetStore(settings.data_dir)
    if args.action == "list":
        con = connect_ro(args.db or settings.db_path)
        try:
            rows = [dict(row) for row in con.execute("SELECT dataset_version, market, asset, timeframe, adjust_mode, "
                                                     "start_date, end_date, row_count, symbol_count, quality_status, "
                                                     "created_at FROM datasets ORDER BY created_at, dataset_version").fetchall()]
        finally:
            con.close()
        _emit({"datasets": rows, "count": len(rows)})
        return 0
    if not args.version:
        raise CommandError(f"datasets {args.action} requires --version")
    expected_manifest_sha256 = _registered_manifest_sha256(settings, args.db, args.version)
    if args.action == "verify":
        _emit(store.verify_dataset(args.version, expected_manifest_sha256=expected_manifest_sha256))
        return 0
    if args.action == "show":
        _emit(store.verify_dataset(args.version, expected_manifest_sha256=expected_manifest_sha256))
        return 0
    frame = store.read_dataset(
        args.version, symbols=_symbols(args.symbols) if args.symbols else None,
        start_date=args.start_date, end_date=args.end_date,
        expected_manifest_sha256=expected_manifest_sha256,
    )
    _emit({"dataset_version": args.version, "rows": len(frame), "data": frame.to_dict(orient="records")})
    return 0


def main(argv: list[str] | None = None, *, settings: Settings | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    try:
        cfg = settings or load_settings()
        if args.command == "collect":
            missing_evidence: list[dict[str, Any]] = []
            if args.missing_evidence_file:
                loaded = read_json(args.missing_evidence_file)
                if not isinstance(loaded, list):
                    raise CommandError("missing evidence file must contain a JSON list")
                missing_evidence = loaded
            payload = {
                "symbols": _symbols(args.symbols), "start_date": args.start_date, "end_date": args.end_date,
                "adjust": args.adjust, "primary": "akshare",
                "fallback": None if args.fallback == "none" else args.fallback,
                "cross_check": args.cross_check, "min_interval_s": args.min_interval,
                "max_attempts": args.max_attempts, "retry_base_s": args.retry_base,
                "max_job_attempts": args.max_job_attempts,
                "missing_evidence": missing_evidence,
            }
            store_cli = CommandStore(cfg.runtime_dir)
            result = _submit(store_cli, DATA_COLLECT, payload, request_id=args.request_id,
                             idempotency_key=args.idempotency_key)
            if args.wait:
                result["run"] = _wait_for(cfg, args.db, result["request_id"], args.timeout)
            _emit(result)
            return 0
        if args.command in {"rules-import", "universe-import"}:
            payload = read_json(args.file)
            if not isinstance(payload, dict):
                raise CommandError("payload file must contain a JSON object")
            kind = RULE_SET_IMPORT if args.command == "rules-import" else UNIVERSE_SNAPSHOT_IMPORT
            result = _submit(CommandStore(cfg.runtime_dir), kind, payload, request_id=args.request_id,
                             idempotency_key=args.idempotency_key)
            _emit(result)
            return 0
        if args.command == "coverage-check":
            audit = load_coverage_audit(args.audit_file)
            result = evaluate_coverage_audit(audit)
            _emit(result)
            return 0 if result["m3_allowed"] else 1
        if args.command in {"rules", "universe", "status"}:
            con = connect_ro(args.db or cfg.db_path)
            try:
                if args.command == "rules":
                    _emit(resolve_rule_set(con, args.rule_set_id, effective_date=args.as_of, known_by=args.known_by))
                elif args.command == "universe":
                    _emit(resolve_universe(con, args.name, asof_date=args.as_of, known_by=args.known_by))
                else:
                    _emit(_status_row(con, args.request_id))
            finally:
                con.close()
            return 0
        if args.command == "datasets":
            return _datasets_command(args, cfg, CommandStore(cfg.runtime_dir))
        parser.error("unknown command")
    except (CommandError, RuleNotFound, UniverseNotFound, DatasetIntegrityError, LookupError,
            FileNotFoundError, OSError, sqlite3.Error, ValueError) as exc:
        print(json.dumps({"error": type(exc).__name__, "detail": str(exc),
                          "code": getattr(exc, "code", None)}, ensure_ascii=False), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
