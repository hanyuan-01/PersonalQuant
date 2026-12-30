"""Windows-friendly M2 strategy research CLI.

The CLI only submits commands through the durable file inbox or reads SQLite; the
single worker remains the only writer of strategy run records.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import time
from typing import Any

from .commands import STRATEGY_RUN, CommandConflict, CommandError, CommandStore, make_envelope
from .config import Settings, load_settings
from .db import connect_ro
from .fsutil import read_json
from .strategy.engine import get_strategy_run, list_strategy_runs
from .strategy.registry import default_registry


def _emit(value: Any) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, default=str))


def _json_arg(value: str, label: str) -> dict[str, Any]:
    text = value
    if value.startswith("@"):
        loaded = read_json(value[1:])
        if not isinstance(loaded, dict):
            raise CommandError(f"{label} file must contain a JSON object")
        return loaded
    try:
        loaded = json.loads(text)
    except ValueError as exc:
        raise CommandError(f"{label} must be a JSON object or @file") from exc
    if not isinstance(loaded, dict):
        raise CommandError(f"{label} must be a JSON object")
    return loaded


def _symbols(value: str) -> list[str]:
    return [part.strip() for part in value.split(",") if part.strip()]


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="quant-strategy", description="M2 research strategy commands")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("list", help="list registered strategies, versions, schemas and lifecycle")
    show = sub.add_parser("show", help="show one strategy definition")
    show.add_argument("strategy_id")
    show.add_argument("--version", default=None)

    run = sub.add_parser("run", help="submit a research strategy run through the durable inbox")
    run.add_argument("strategy_id")
    run.add_argument("--version", default=None)
    run.add_argument("--params", default="{}", help="JSON object or @file")
    run.add_argument("--input", default=None, help="JSON input object or @file (synthetic/dataset)")
    run.add_argument("--symbols", default=None, help="synthetic shorthand: comma-separated six-digit codes")
    run.add_argument("--start-date", default=None)
    run.add_argument("--end-date", default=None)
    run.add_argument("--seed", type=int, default=0)
    run.add_argument("--as-of", default=None)
    run.add_argument("--request-id", default=None)
    run.add_argument("--idempotency-key", default=None)
    run.add_argument("--wait", action="store_true")
    run.add_argument("--timeout", type=float, default=30.0)
    run.add_argument("--db", default=None)

    runs = sub.add_parser("runs", help="list recorded strategy runs")
    runs.add_argument("--limit", type=int, default=20)
    runs.add_argument("--strategy-id", default=None, help="filter by strategy id")
    runs.add_argument("--status", default=None, help="filter by SUCCEEDED / FAILED / CANCELLED")
    runs.add_argument("--created-from", default=None, help="ISO date/time lower bound (UTC)")
    runs.add_argument("--created-to", default=None, help="ISO date/time upper bound (UTC)")
    runs.add_argument("--db", default=None)
    run_show = sub.add_parser("run-show", help="show one recorded strategy run")
    run_show.add_argument("request_id")
    run_show.add_argument("--db", default=None)
    return parser


def _wait_for(settings: Settings, db_override: str | None, request_id: str, timeout: float) -> tuple[int, dict[str, Any]]:
    deadline = time.monotonic() + max(0.0, timeout)
    last: dict[str, Any] = {"request_id": request_id, "status": "QUEUED"}
    while True:
        try:
            con = connect_ro(db_override or settings.db_path)
            try:
                run = get_strategy_run(con, request_id)
                if run is not None:
                    return 0, {"accepted": True, "run": run}
                row = con.execute(
                    "SELECT status, error FROM command_log WHERE request_id=?", (request_id,)
                ).fetchone()
                if row is not None:
                    last = {"request_id": request_id, "status": row["status"], "error": row["error"]}
                    if row["status"] in {"FAILED", "REJECTED"}:
                        return 1, {"accepted": False, "command": last}
                    if row["status"] == "APPLIED":
                        return 1, {"accepted": False, "command": last,
                                   "detail": "command applied without a strategy_runs row"}
            finally:
                con.close()
        except sqlite3.Error:
            last = {"request_id": request_id, "status": "QUEUED"}
        if time.monotonic() >= deadline:
            return 2, {"timed_out": True, "request_id": request_id, "last_status": last}
        time.sleep(0.2)


def main(argv: list[str] | None = None, *, settings: Settings | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)
    try:
        cfg = settings or load_settings()
        if args.command == "list":
            _emit({"strategies": default_registry().list_metadata()})
            return 0
        if args.command == "show":
            items = [
                item
                for item in default_registry().list_metadata()
                if item["strategy_id"] == args.strategy_id and (args.version is None or item["version"] == args.version)
            ]
            if not items:
                _emit({"error": "STRATEGY_NOT_FOUND", "strategy_id": args.strategy_id})
                return 1
            _emit(items[-1])
            return 0
        if args.command in {"runs", "run-show"}:
            con = connect_ro(args.db or cfg.db_path)
            try:
                if args.command == "runs":
                    _emit(
                        {
                            "runs": list_strategy_runs(
                                con,
                                limit=args.limit,
                                strategy_id=args.strategy_id,
                                status=args.status,
                                created_from=args.created_from,
                                created_to=args.created_to,
                            )
                        }
                    )
                    return 0
                run = get_strategy_run(con, args.request_id)
            finally:
                con.close()
            if run is None:
                _emit({"error": "NOT_FOUND", "request_id": args.request_id})
                return 1
            _emit(run)
            return 0
        if args.command == "run":
            parameters = _json_arg(args.params, "--params")
            if args.input is not None:
                input_spec = _json_arg(args.input, "--input")
            else:
                if not args.symbols or not args.start_date or not args.end_date:
                    raise CommandError("provide --input JSON or --symbols/--start-date/--end-date")
                input_spec = {
                    "kind": "synthetic",
                    "symbols": _symbols(args.symbols),
                    "start_date": args.start_date,
                    "end_date": args.end_date,
                    "seed": args.seed,
                }
                if args.as_of is not None:
                    input_spec["as_of"] = args.as_of
            payload = {
                "strategy_id": args.strategy_id,
                "strategy_version": args.version,
                "parameters": parameters,
                "input": input_spec,
            }
            store = CommandStore(cfg.runtime_dir)
            envelope = make_envelope(
                STRATEGY_RUN, payload, request_id=args.request_id, idempotency_key=args.idempotency_key
            )
            path, deduplicated, primary_request_id = store.submit_checked(envelope)
            result: dict[str, Any] = {
                "accepted": True,
                "request_id": envelope["request_id"],
                "idempotency_key": envelope["idempotency_key"],
                "kind": STRATEGY_RUN,
                "deduplicated": deduplicated,
                "primary_request_id": primary_request_id,
                "command_file": str(path),
            }
            if args.wait:
                code, waited = _wait_for(cfg, args.db, result["request_id"], args.timeout)
                result["wait"] = waited
                _emit(result)
                return code
            _emit(result)
            return 0
    except CommandConflict as exc:
        _emit({"error": exc.code, "detail": str(exc), "existing_request_id": exc.existing_request_id})
        return 1
    except CommandError as exc:
        _emit({"error": "INVALID_COMMAND", "detail": str(exc)})
        return 2
    except ValueError as exc:
        _emit({"error": "INVALID_FILTER", "detail": str(exc)})
        return 2
    except sqlite3.Error as exc:
        _emit({"error": "DB_UNAVAILABLE", "detail": str(exc)})
        return 2
    parser.error("unsupported command")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
