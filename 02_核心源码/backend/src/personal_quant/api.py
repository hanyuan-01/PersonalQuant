"""Read-only local FastAPI surface for the M0 prototype (no business order endpoints beyond simulation)."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from fastapi import Body, FastAPI, Header, HTTPException, Query
from fastapi.responses import JSONResponse

from . import __version__
from .commands import (
    REQUEST_ID_RE,
    CommandConflict,
    CommandError,
    CommandStore,
    canonical_payload_hash,
    make_envelope,
    new_request_id,
    record_audit_request,
)
from .config import Settings, ensure_dirs, load_settings
from .control import ControlPaths, read_kill_status, request_status
from .db import connect_ro
from .strategy.engine import get_strategy_run, list_strategy_runs
from .strategy.registry import default_registry


def _json_error(status_code: int, code: str, detail: str | None = None) -> HTTPException:
    return HTTPException(status_code=status_code, detail={"code": code, **({"detail": detail} if detail else {})})


def _control_fingerprint(kind: str, request: dict[str, Any]) -> str:
    """Semantic control request identity; worker-derived reset targets are excluded."""
    body: dict[str, Any] = {"kind": kind, "reason": str(request.get("reason", "")).strip()}
    if kind == "control.reset":
        body["confirm"] = request.get("confirm") is True
    return hashlib.sha256(json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()


def _find_control_request(paths: ControlPaths, request_id: str, idempotency_key: str) -> tuple[str, dict[str, Any]] | None:
    """Find a durable control request by request_id or idempotency_key in active/processed dirs."""
    for kind, dirs in (("control.kill", (paths.kill_dir, paths.kill_processed)),
                       ("control.reset", (paths.reset_dir, paths.reset_processed))):
        for directory in dirs:
            for path in sorted(directory.glob("*.json")):
                try:
                    request = json.loads(path.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    continue
                if not isinstance(request, dict):
                    continue
                if request.get("request_id") == request_id or request.get("idempotency_key") == idempotency_key:
                    return kind, request
    return None


def _precheck_command(con: sqlite3.Connection, env: dict[str, Any]) -> tuple[str, str, str | None] | None:
    """Read-only identity check. Returns (outcome, code_or_primary_rid, existing_rid)."""
    rid = str(env["request_id"])
    idem = str(env["idempotency_key"])
    kind = str(env["kind"])
    phash = canonical_payload_hash(kind, env["payload"])
    alias = con.execute("SELECT primary_request_id FROM request_aliases WHERE request_id=?", (rid,)).fetchone()
    row = con.execute("SELECT * FROM command_log WHERE request_id=?", (rid,)).fetchone()
    rid_match = row is not None
    if row is None and alias is not None:
        row = con.execute("SELECT * FROM command_log WHERE request_id=?", (alias["primary_request_id"],)).fetchone()
        rid_match = row is not None
    if row is not None:
        if row["kind"] == kind and row["payload_hash"] == phash and row["idempotency_key"] == idem:
            return "dedup", str(row["request_id"]), str(row["request_id"])
        code = "REQUEST_ID_CONFLICT" if rid_match else "IDEMPOTENCY_CONFLICT"
        return "conflict", code, str(row["request_id"])
    row = con.execute("SELECT * FROM command_log WHERE idempotency_key=?", (idem,)).fetchone()
    if row is not None:
        if row["kind"] == kind and row["payload_hash"] == phash:
            return "dedup", str(row["request_id"]), str(row["request_id"])
        return "conflict", "IDEMPOTENCY_CONFLICT", str(row["request_id"])
    conflict = con.execute(
        "SELECT * FROM command_conflicts WHERE request_id=? OR idempotency_key=? ORDER BY updated_at DESC LIMIT 1",
        (rid, idem),
    ).fetchone()
    if conflict is not None:
        return "conflict", str(conflict["error"]), str(conflict["existing_request_id"]) if conflict["existing_request_id"] else None
    return None


def create_app(settings: Settings | None = None) -> FastAPI:
    cfg = settings or load_settings()
    ensure_dirs(cfg)
    paths = ControlPaths(cfg.runtime_dir)
    store = CommandStore(cfg.runtime_dir)
    app = FastAPI(title="Personal Quant M0 prototype", version=__version__,
                  description="Local read-only prototype API; all writes are files processed by quant-worker.")

    @contextmanager
    def ro() -> Iterator[sqlite3.Connection]:
        try:
            con = connect_ro(cfg.db_path, busy_timeout_ms=cfg.busy_timeout_ms)
        except FileNotFoundError:
            raise _json_error(503, "DB_NOT_READY", "database not initialized yet; start quant-worker") from None
        except sqlite3.Error as exc:
            raise _json_error(503, "DB_UNAVAILABLE", str(exc)) from exc
        try:
            yield con
        except sqlite3.Error as exc:
            raise _json_error(503, "DB_READ_FAILED", str(exc)) from exc
        finally:
            con.close()

    @app.get("/")
    def root() -> dict[str, Any]:
        return {"name": "personal-quant", "version": __version__, "environment": cfg.environment,
                "mode": "M0-prototype", "api": "/api/v1", "docs": "/docs"}

    @app.get("/api/v1/health")
    def health() -> dict[str, Any]:
        try:
            with ro() as con:
                con.execute("SELECT 1").fetchone()
                state = read_kill_status(con)
            return {"status": "ok", "version": __version__, "environment": cfg.environment, "db_ok": True,
                    "kill_switch_active": state["active"], "prototype_api_enabled": cfg.prototype_api_enabled}
        except HTTPException:
            return {"status": "degraded", "version": __version__, "environment": cfg.environment, "db_ok": False,
                    "kill_switch_active": None, "prototype_api_enabled": cfg.prototype_api_enabled}

    @app.post("/api/v1/commands", status_code=202)
    def submit_command(body: dict[str, Any] = Body(...), idempotency_key_header: str | None = Header(default=None, alias="Idempotency-Key")) -> JSONResponse:
        if not cfg.prototype_api_enabled:
            raise _json_error(503, "PROTOTYPE_API_DISABLED")
        kind = body.get("kind")
        if not isinstance(kind, str) or not kind:
            raise _json_error(422, "MISSING_KIND")
        payload = body.get("payload", {})
        rid = body.get("request_id") or new_request_id()
        body_idem = body.get("idempotency_key")
        if body_idem is not None and idempotency_key_header is not None and body_idem != idempotency_key_header:
            raise _json_error(422, "IDEMPOTENCY_KEY_MISMATCH")
        idem = idempotency_key_header or body_idem or rid
        try:
            env = make_envelope(kind, payload, request_id=rid, idempotency_key=idem)
        except CommandError as exc:
            raise _json_error(422, "INVALID_COMMAND", str(exc)) from exc
        # Best-effort read-only pre-check for retries when the worker already recorded the identity.
        # A conflict detected here is handed to the single worker writer as a durable audit event.
        pre: tuple[str, str, str | None] | None = None
        try:
            with ro() as con:
                pre = _precheck_command(con, env)
        except HTTPException as exc:
            if exc.status_code != 503:
                raise
        if pre is not None:
            outcome, code_or_primary, existing = pre
            if outcome == "dedup":
                return JSONResponse(status_code=202, content={"request_id": code_or_primary, "kind": env["kind"],
                                                              "status": "accepted", "deduplicated": True})
            self_conflict = code_or_primary
            record_audit_request(cfg.runtime_dir, event_type="IDEMPOTENCY_CONFLICT", request_id=env["request_id"],
                                 payload={"code": self_conflict, "kind": env["kind"],
                                          "idempotency_key": env["idempotency_key"],
                                          "existing_request_id": existing, "stage": "api_precheck"},
                                 conflict={"request_id": env["request_id"], "idempotency_key": env["idempotency_key"],
                                           "kind": env["kind"],
                                           "payload_hash": canonical_payload_hash(env["kind"], env["payload"]),
                                           "error": self_conflict, "existing_request_id": existing})
            raise _json_error(409, self_conflict)
        try:
            _, deduplicated, primary_request_id = store.submit_checked(env)
        except CommandConflict as exc:
            record_audit_request(cfg.runtime_dir, event_type="IDEMPOTENCY_CONFLICT", request_id=env["request_id"],
                                 payload={"code": exc.code, "kind": env["kind"],
                                          "idempotency_key": env["idempotency_key"],
                                          "existing_request_id": exc.existing_request_id, "stage": "inbox_create"},
                                 conflict={"request_id": env["request_id"], "idempotency_key": env["idempotency_key"],
                                           "kind": env["kind"],
                                           "payload_hash": canonical_payload_hash(env["kind"], env["payload"]),
                                           "error": exc.code, "existing_request_id": exc.existing_request_id})
            raise _json_error(409, exc.code) from exc
        return JSONResponse(status_code=202, content={"request_id": primary_request_id, "kind": env["kind"],
                                                      "status": "accepted", "deduplicated": deduplicated})

    @app.get("/api/v1/commands/{request_id}")
    def get_command(request_id: str) -> dict[str, Any]:
        if not REQUEST_ID_RE.match(request_id):
            raise _json_error(404, "NOT_FOUND")
        with ro() as con:
            result = request_status(con, paths, request_id)
        if result is None:
            raise _json_error(404, "NOT_FOUND")
        return result

    @app.get("/api/v1/control/kill-switch/status")
    def kill_status() -> dict[str, Any]:
        with ro() as con:
            return read_kill_status(con)

    @app.post("/api/v1/control/kill-switch", status_code=202)
    def submit_kill(body: dict[str, Any] = Body(...), idempotency_key_header: str | None = Header(default=None, alias="Idempotency-Key")) -> JSONResponse:
        reason = body.get("reason")
        rid = body.get("request_id") or new_request_id()
        if not isinstance(rid, str) or not REQUEST_ID_RE.match(rid):
            raise _json_error(422, "INVALID_REQUEST_ID")
        if not isinstance(reason, str) or not reason.strip():
            raise _json_error(422, "REASON_REQUIRED")
        idem = idempotency_key_header or body.get("idempotency_key") or rid
        try:
            if body.get("idempotency_key") is not None and idempotency_key_header is not None and body["idempotency_key"] != idempotency_key_header:
                raise _json_error(422, "IDEMPOTENCY_KEY_MISMATCH")
            existing_control = _find_control_request(paths, rid, str(idem))
            if existing_control is not None:
                existing_kind, existing_request = existing_control
                incoming_fp = _control_fingerprint("control.kill", {"reason": reason})
                if existing_kind == "control.kill" and _control_fingerprint(existing_kind, existing_request) == incoming_fp:
                    return JSONResponse(status_code=202, content={
                        "request_id": existing_request.get("request_id"), "kind": "control.kill",
                        "status": "accepted", "deduplicated": True})
                conflict_code = "REQUEST_ID_CONFLICT" if existing_request.get("request_id") == rid else "IDEMPOTENCY_CONFLICT"
                record_audit_request(cfg.runtime_dir, event_type="IDEMPOTENCY_CONFLICT", request_id=rid,
                                     payload={"code": conflict_code, "scope": "control", "control_kind": "control.kill",
                                              "idempotency_key": str(idem),
                                              "existing_request_id": existing_request.get("request_id")})
                raise _json_error(409, conflict_code)
            try:
                paths.submit_kill(reason=reason, request_id=rid, idempotency_key=str(idem))
            except CommandConflict as exc:
                if exc.code == "DUPLICATE_CONTROL_REQUEST":
                    return JSONResponse(status_code=202, content={
                        "request_id": exc.existing_request_id or rid, "kind": "control.kill",
                        "status": "accepted", "deduplicated": True})
                record_audit_request(cfg.runtime_dir, event_type="IDEMPOTENCY_CONFLICT", request_id=rid,
                                     payload={"code": exc.code, "scope": "control", "control_kind": "control.kill",
                                              "idempotency_key": str(idem),
                                              "existing_request_id": exc.existing_request_id})
                raise _json_error(409, exc.code) from exc
        except ValueError as exc:
            raise _json_error(422, "INVALID_KILL_REQUEST", str(exc)) from exc
        return JSONResponse(status_code=202, content={"request_id": rid, "kind": "control.kill", "status": "accepted"})

    @app.post("/api/v1/control/kill-switch/reset", status_code=202)
    def reset_kill(body: dict[str, Any] = Body(...), idempotency_key_header: str | None = Header(default=None, alias="Idempotency-Key")) -> JSONResponse:
        reason = body.get("reason")
        confirm = body.get("confirm")
        if confirm is not True:
            raise _json_error(422, "CONFIRM_REQUIRED", "reset requires confirm=true")
        if not isinstance(reason, str) or not reason.strip():
            raise _json_error(422, "REASON_REQUIRED")
        rid = body.get("request_id") or new_request_id()
        if not isinstance(rid, str) or not REQUEST_ID_RE.match(rid):
            raise _json_error(422, "INVALID_REQUEST_ID")
        idem = idempotency_key_header or body.get("idempotency_key") or rid
        try:
            if body.get("idempotency_key") is not None and idempotency_key_header is not None and body["idempotency_key"] != idempotency_key_header:
                raise _json_error(422, "IDEMPOTENCY_KEY_MISMATCH")
            existing_control = _find_control_request(paths, rid, str(idem))
            if existing_control is not None:
                existing_kind, existing_request = existing_control
                incoming_fp = _control_fingerprint("control.reset", {"reason": reason, "confirm": True})
                if existing_kind == "control.reset" and _control_fingerprint(existing_kind, existing_request) == incoming_fp:
                    return JSONResponse(status_code=202, content={
                        "request_id": existing_request.get("request_id"), "kind": "control.reset",
                        "status": "accepted", "deduplicated": True})
                conflict_code = "REQUEST_ID_CONFLICT" if existing_request.get("request_id") == rid else "IDEMPOTENCY_CONFLICT"
                record_audit_request(cfg.runtime_dir, event_type="IDEMPOTENCY_CONFLICT", request_id=rid,
                                     payload={"code": conflict_code, "scope": "control", "control_kind": "control.reset",
                                              "idempotency_key": str(idem),
                                              "existing_request_id": existing_request.get("request_id")})
                raise _json_error(409, conflict_code)
            # Bind this reset to the exact kill it was issued against. A kill that becomes
            # durable after this snapshot increments generation and makes this reset stale.
            with ro() as con:
                state = read_kill_status(con)
            target_generation = int(state["generation"])
            target_kill_request_id = state["request_id"]
            try:
                paths.submit_reset(reason=reason, confirm=True, request_id=rid, idempotency_key=str(idem),
                                   target_generation=target_generation, target_kill_request_id=target_kill_request_id)
            except CommandConflict as exc:
                if exc.code == "DUPLICATE_CONTROL_REQUEST":
                    return JSONResponse(status_code=202, content={
                        "request_id": exc.existing_request_id or rid, "kind": "control.reset",
                        "status": "accepted", "deduplicated": True})
                record_audit_request(cfg.runtime_dir, event_type="IDEMPOTENCY_CONFLICT", request_id=rid,
                                     payload={"code": exc.code, "scope": "control", "control_kind": "control.reset",
                                              "idempotency_key": str(idem),
                                              "existing_request_id": exc.existing_request_id})
                raise _json_error(409, exc.code) from exc
        except ValueError as exc:
            raise _json_error(422, "INVALID_RESET_REQUEST", str(exc)) from exc
        return JSONResponse(status_code=202, content={
            "request_id": rid, "kind": "control.reset", "status": "accepted",
            "target_generation": target_generation, "target_kill_request_id": target_kill_request_id})

    @app.get("/api/v1/runtime/status")
    def runtime_status() -> dict[str, Any]:
        with ro() as con:
            state = read_kill_status(con)
            jobs = [dict(r) for r in con.execute("SELECT status, COUNT(*) AS count FROM jobs GROUP BY status")]
            commands = [dict(r) for r in con.execute("SELECT status, COUNT(*) AS count FROM command_log GROUP BY status")]
            computes = [dict(r) for r in con.execute(
                "SELECT request_id, job_id, status, pid, heartbeat_at, started_at, ended_at FROM compute_runs ORDER BY started_at DESC LIMIT 10"
            )]
            orders = con.execute("SELECT COUNT(*) AS count FROM orders").fetchone()["count"]
            order_status = [dict(r) for r in con.execute("SELECT status, COUNT(*) AS count FROM orders GROUP BY status")]
        return {"kill_switch": state, "jobs": jobs, "commands": commands, "compute_runs": computes,
                "orders_total": int(orders), "orders_by_status": order_status}

    @app.get("/api/v1/jobs/{job_id}")
    def get_job(job_id: int) -> dict[str, Any]:
        with ro() as con:
            row = con.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            if row is None:
                raise _json_error(404, "NOT_FOUND")
            out = dict(row)
            if out.get("result_json"):
                out["result"] = json.loads(out.pop("result_json"))
            out.pop("payload_json", None)
            run = con.execute(
                "SELECT request_id, status, pid, heartbeat_at, started_at, ended_at FROM compute_runs WHERE job_id=? ORDER BY started_at DESC LIMIT 1",
                (job_id,),
            ).fetchone()
            out["compute_run"] = dict(run) if run is not None else None
            return out

    @app.get("/api/v1/paper/accounts/{account_id}")
    def get_account(account_id: str) -> dict[str, Any]:
        if not REQUEST_ID_RE.match(account_id):
            raise _json_error(404, "NOT_FOUND")
        with ro() as con:
            acct = con.execute("SELECT * FROM accounts WHERE id=?", (account_id,)).fetchone()
            if acct is None:
                raise _json_error(404, "NOT_FOUND")
            positions = [dict(r) for r in con.execute("SELECT * FROM positions WHERE account_id=? ORDER BY symbol", (account_id,))]
            out = dict(acct)
            out["positions"] = positions
            return out

    @app.get("/api/v1/paper/orders")
    def list_orders(limit: int = Query(default=50, ge=1, le=1000)) -> dict[str, Any]:
        with ro() as con:
            rows = con.execute("SELECT * FROM orders ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
            total = con.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
        return {"total": int(total), "orders": [dict(r) for r in rows]}

    @app.get("/api/v1/strategies")
    def list_strategies() -> dict[str, Any]:
        return {"strategies": default_registry().list_metadata()}

    @app.get("/api/v1/strategies/{strategy_id}")
    def get_strategy(strategy_id: str, version: str | None = Query(default=None)) -> dict[str, Any]:
        metadata = [
            item
            for item in default_registry().list_metadata()
            if item["strategy_id"] == strategy_id and (version is None or item["version"] == version)
        ]
        if not metadata:
            raise _json_error(404, "STRATEGY_NOT_FOUND")
        return metadata[-1]

    @app.get("/api/v1/strategy-runs")
    def list_strategy_run_records(
        limit: int = Query(default=50, ge=1, le=200),
        strategy_id: str | None = Query(default=None),
        status: str | None = Query(default=None, description="SUCCEEDED, FAILED or CANCELLED"),
        created_from: str | None = Query(default=None, description="ISO date/time, inclusive"),
        created_to: str | None = Query(default=None, description="ISO date/time, inclusive"),
    ) -> dict[str, Any]:
        with ro() as con:
            try:
                runs = list_strategy_runs(
                    con,
                    limit=limit,
                    strategy_id=strategy_id,
                    status=status,
                    created_from=created_from,
                    created_to=created_to,
                )
            except ValueError as exc:
                raise _json_error(422, "INVALID_RUN_FILTER", str(exc)) from exc
        return {"runs": runs}

    @app.get("/api/v1/strategy-runs/{request_id}")
    def get_strategy_run_record(request_id: str) -> dict[str, Any]:
        if not REQUEST_ID_RE.match(request_id):
            raise _json_error(404, "NOT_FOUND")
        with ro() as con:
            run = get_strategy_run(con, request_id)
        if run is None:
            raise _json_error(404, "NOT_FOUND")
        return run

    return app


def main() -> int:
    from .cli import api_main
    return api_main()


if __name__ == "__main__":
    raise SystemExit(main())
