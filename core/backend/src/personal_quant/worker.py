"""Single-worker reliability prototype: one writer, inbox processing, jobs, recovery and control watch."""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

from .commands import (
    COMPUTE_SLEEP,
    DATA_COLLECT,
    DEMO_ECHO,
    ORDER_SUBMIT,
    PROTO_SEED_PENDING,
    RULE_SET_IMPORT,
    STRATEGY_RUN,
    UNIVERSE_SNAPSHOT_IMPORT,
    CommandStore,
    canonical_payload_hash,
)
from .compute import ComputeManager, ComputeRun
from .config import Settings, ensure_dirs
from .control import (
    ControlPaths,
    ControlWatcher,
    EmergencyGate,
    KillSwitchActive,
    apply_kill,
    apply_reset,
    read_kill_status,
)
from .db import RetryExhausted, connect_rw, init_schema, quick_check, write_transaction
from .fsutil import read_json
from .gateway import OrderGateway, OrderRejected
from .logging_setup import configure_logging
from .marketdata.rules import apply_rule_set_import_in_tx, apply_universe_import_in_tx
from .marketdata.store import DatasetIntegrityError, DatasetStore, sha256_bytes
from .strategy.engine import execute_strategy_run, persist_strategy_run_failure
from .timeutil import iso_after_seconds, utc_now_iso


def _active_check(con: sqlite3.Connection) -> bool:
    """Read the kill-switch latch inside the caller's current transaction."""
    row = con.execute("SELECT active FROM kill_switch_state WHERE id=1").fetchone()
    return bool(row and row[0] == 1)


class WorkerAlreadyRunning(RuntimeError):
    pass


class SimulatedWorkerCrash(BaseException):
    """Test-only process-crash stand-in that bypasses normal Exception handling."""


class WorkerInstanceLock:
    """OS-level single-instance lock on runtime/worker.lock (released by OS if process is killed)."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self._fh: Any = None

    def acquire(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fh = self.path.open("a+b")
        try:
            fh.seek(0, os.SEEK_END)
            if fh.tell() == 0:
                fh.write(b"\0")
                fh.flush()
            fh.seek(0)
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)  # type: ignore[attr-defined]
        except OSError as exc:
            fh.close()
            raise WorkerAlreadyRunning(f"another quant-worker holds {self.path}") from exc
        self._fh = fh

    def release(self) -> None:
        fh, self._fh = self._fh, None
        if fh is None:
            return
        try:
            fh.seek(0)
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)  # type: ignore[attr-defined]
        except OSError:
            pass
        finally:
            fh.close()


class Worker:
    def __init__(self, settings: Settings, *, log_stream: Any | None = None, worker_id: str | None = None) -> None:
        self.settings = settings
        self.worker_id = worker_id or f"{os.getpid()}-{uuid.uuid4().hex[:8]}"
        self.log = configure_logging(settings.log_level, stream=log_stream, name="personal_quant.worker")
        self.gate = EmergencyGate()
        self.paths = ControlPaths(settings.runtime_dir)
        self.store = CommandStore(settings.runtime_dir)
        self.con: sqlite3.Connection | None = None
        self.gateway: OrderGateway | None = None
        self.compute: ComputeManager | None = None
        self._instance_lock = WorkerInstanceLock(settings.runtime_dir / "worker.lock")
        self._watcher: ControlWatcher | None = None
        self._stop = threading.Event()
        self._started = False
        self._last_heartbeat = 0.0
        # Test hook: called at named transaction boundaries; raising SimulatedWorkerCrash
        # models losing the process at that exact point.
        self.fault_hook: Callable[[str], None] | None = None

    # ------------------------------------------------------------------ lifecycle
    def start(self) -> Worker:
        if self._started:
            return self
        ensure_dirs(self.settings)
        self._instance_lock.acquire()
        try:
            self.con = connect_rw(self.settings.db_path, busy_timeout_ms=self.settings.busy_timeout_ms)
            quick_check(self.con)
            init_schema(self.con)
            self.gateway = OrderGateway(self.con, self.gate, max_retries=self.settings.max_retries,
                                        retry_base_ms=self.settings.retry_base_ms)
            self.compute = ComputeManager(self.settings, self.gate, self._active_db)
            state = read_kill_status(self.con)
            if state["active"]:
                self.gate.restore_latched(state["request_id"])
            # Recover control requests that were durably written but never applied before a crash.
            for p in self.paths.list_kill_files():
                try:
                    req = read_json(p)
                    if isinstance(req, dict) and req.get("request_id"):
                        self.gate.arm_kill(req)
                    else:
                        self.paths.archive_kill(p)
                        self.log.error("invalid_kill_request", extra={"file": p.name})
                except Exception as exc:
                    self.log.error("unreadable_kill_request", extra={"file": p.name, "error": str(exc)})
            for p in self.paths.list_reset_files():
                try:
                    req = read_json(p)
                    if isinstance(req, dict) and req.get("request_id"):
                        self.gate.queue_reset(req)
                    else:
                        self.paths.archive_reset(p)
                except Exception as exc:
                    self.log.error("unreadable_reset_request", extra={"file": p.name, "error": str(exc)})
            self._drain_kill_requests()
            self._drain_reset_requests()
            self._recover_after_restart()
            self.store.requeue_processing()
            self._stop.clear()
            self._watcher = ControlWatcher(self.paths, self.gate, self._stop,
                                           interval_ms=self.settings.watch_interval_ms)
            self._watcher.start()
            self._started = True
            self.log.info("worker_started", extra={"worker_id": self.worker_id, "pid": os.getpid(),
                                                   "kill_active": self._active_db()})
            return self
        except BaseException:
            try:
                if self.compute is not None:
                    for run in list(self.compute.active_runs()):
                        self.compute.cancel(run, grace_ms=100)
                if self.con is not None:
                    self.con.close()
                    self.con = None
            finally:
                self._instance_lock.release()
            raise

    def stop(self) -> None:
        self._stop.set()
        watcher = self._watcher
        if watcher is not None and watcher.is_alive() and watcher is not threading.current_thread():
            watcher.join(timeout=1.0)

    def shutdown(self) -> None:
        if not self._started:
            return
        self._stop.set()
        try:
            if self.compute is not None:
                for run in list(self.compute.active_runs()):
                    result = self.compute.cancel(run, grace_ms=200)
                    self._finish_compute(run, result)
            if self._watcher is not None:
                self._watcher.join(timeout=1.0)
                self._watcher = None
        finally:
            if self.con is not None:
                try:
                    self.con.close()
                finally:
                    self.con = None
            self._instance_lock.release()
            self._started = False
            self.log.info("worker_stopped", extra={"worker_id": self.worker_id})

    def run_forever(self) -> None:
        if not self._started:
            raise RuntimeError("Worker.start() must be called before run_forever()")
        try:
            while not self._stop.is_set():
                try:
                    self.tick()
                except Exception:
                    self.log.exception("worker_tick_failed")
                self._stop.wait(self.settings.loop_sleep_ms / 1000.0)
        finally:
            self.shutdown()

    # ------------------------------------------------------------------ helpers
    def _active_db(self) -> bool:
        if self.con is None:
            return False
        row = self.con.execute("SELECT active FROM kill_switch_state WHERE id=1").fetchone()
        return bool(row and row[0] == 1)

    def _tx(self, fn: Any) -> Any:
        assert self.con is not None
        return write_transaction(self.con, fn, max_retries=self.settings.max_retries,
                                 retry_base_ms=self.settings.retry_base_ms)

    def _apply_tx(self, fn: Any) -> Any:
        """Run a business transaction with a final latch check atomic with COMMIT.

        SQLite's write lock is acquired first (BUSY waits stay outside gate.mu). Business
        writes run without holding gate.mu so control_watch can arm the latch immediately;
        gate.mu then covers the final latch/DB re-check and COMMIT. If the latch was armed
        while this transaction was uncommitted, the whole transaction rolls back.
        """
        assert self.con is not None

        def final_gate_check(con: sqlite3.Connection) -> None:
            if self.gate.is_latched() or _active_check(con):
                raise KillSwitchActive()

        return write_transaction(
            self.con,
            fn,
            max_retries=self.settings.max_retries,
            retry_base_ms=self.settings.retry_base_ms,
            gate_mu=self.gate.mu,
            hold_gate_during_fn=False,
            before_commit=final_gate_check,
        )

    def _fault(self, point: str) -> None:
        if self.fault_hook is not None:
            self.fault_hook(point)

    def _drain_audit_inbox(self) -> None:
        """Persist audit-only events (e.g. API-detected idempotency conflicts) via the single writer."""
        assert self.con is not None
        base = self.settings.runtime_dir / "audit_inbox"
        processed = base / "processed"
        processed.mkdir(parents=True, exist_ok=True)
        for path in sorted(base.glob("*.json")):
            try:
                entry = read_json(path)
                if not isinstance(entry, dict) or not entry.get("event_type"):
                    raise ValueError("invalid audit event")

                def op(con: sqlite3.Connection, entry: dict[str, Any] = entry) -> None:
                    now = str(entry.get("created_at") or utc_now_iso())
                    payload = entry.get("payload") if isinstance(entry.get("payload"), dict) else {}
                    con.execute(
                        "INSERT INTO audit_log(event_type, actor, request_id, payload_json, created_at) VALUES (?,?,?,?,?)",
                        (str(entry["event_type"]), str(entry.get("actor") or "api"),
                         entry.get("request_id"), json.dumps(payload, ensure_ascii=False, sort_keys=True), now),
                    )
                    conflict = entry.get("conflict")
                    if isinstance(conflict, dict) and conflict.get("request_id"):
                        con.execute(
                            """INSERT INTO command_conflicts(request_id, idempotency_key, kind, payload_hash, error,
                                                             existing_request_id, created_at, updated_at)
                               VALUES (?,?,?,?,?,?,?,?)
                               ON CONFLICT(request_id) DO UPDATE SET
                                 error=excluded.error, existing_request_id=excluded.existing_request_id,
                                 updated_at=excluded.updated_at""",
                            (str(conflict["request_id"]), str(conflict.get("idempotency_key") or ""),
                             str(conflict.get("kind") or ""), str(conflict.get("payload_hash") or ""),
                             str(conflict.get("error") or "IDEMPOTENCY_CONFLICT"),
                             conflict.get("existing_request_id"), now, now),
                        )

                self._tx(op)
                path.replace(processed / path.name)
            except Exception as exc:
                self.log.error("audit_event_failed", extra={"file": path.name, "error": str(exc)})

    # ------------------------------------------------------------------ control plane
    def _drain_kill_requests(self) -> None:
        assert self.con is not None
        # The snapshot does not clear pending kills: the gate must keep treating a
        # kill as pending while apply_kill is in flight (including SQLite BUSY waits)
        # until its after-commit callback records that the state is durable.
        for req in self.gate.pending_kills_snapshot():
            rid = req.get("request_id")
            try:
                result = apply_kill(self.con, self.gate, req, max_retries=self.settings.max_retries,
                                    retry_base_ms=self.settings.retry_base_ms)
            except Exception as exc:
                self.gate.arm_kill(req)
                self.log.error("kill_activation_retry", extra={"request_id": rid, "error": str(exc)})
                continue
            if isinstance(req, dict) and isinstance(rid, str):
                p = self.paths.kill_dir / f"{rid}.json"
                if p.exists():
                    self.paths.archive_kill(p)
            self.log.info("kill_switch_state_written", extra=result)
            self._cancel_active_compute()

    def _drain_reset_requests(self) -> None:
        assert self.con is not None
        for req in self.gate.pop_pending_resets():
            # A kill that became durable after this reset was issued must win even if the
            # watcher thread has not polled it yet: arm/drain it before evaluating the reset.
            watcher = self._watcher
            if watcher is not None and watcher.is_alive() and watcher is not threading.current_thread():
                watcher.poll_once()
            self._drain_kill_requests()
            rid = req.get("request_id")
            p = self.paths.reset_dir / f"{rid}.json" if isinstance(rid, str) else None
            try:
                self._fault("before_reset_apply")
                result = apply_reset(self.con, self.gate, req, max_retries=self.settings.max_retries,
                                     retry_base_ms=self.settings.retry_base_ms,
                                     pending_kill_check=lambda: bool(self.paths.list_kill_files()))
            except RetryExhausted as exc:
                self.gate.queue_reset(req)
                self.log.error("reset_retry", extra={"request_id": rid, "error": str(exc)})
                continue
            except Exception as exc:  # invalid reset (confirm/reason) is rejected and archived
                self.log.error("reset_rejected", extra={"request_id": rid, "error": str(exc)})
                if p is not None and p.exists():
                    self.paths.archive_reset(p)
                continue
            if p is not None and p.exists():
                self.paths.archive_reset(p)
            if result.get("stale"):
                self.log.warning("kill_switch_reset_stale", extra={"request_id": rid, "result": result})
            else:
                self.log.info("kill_switch_reset", extra={"request_id": rid, "result": result})

    def _cancel_active_compute(self) -> None:
        if self.compute is None:
            return
        for run in list(self.compute.active_runs()):
            result = self.compute.cancel(run, grace_ms=self.settings.cancel_grace_ms)
            self._finish_compute(run, result, cancelled_by="KILL_SWITCH_ACTIVE")
            self.log.info("compute_cancelled", extra={"request_id": run.request_id, "result": result})

    # ------------------------------------------------------------------ command inbox
    def _process_inbox(self, limit: int = 200) -> None:
        for path in self.store.list_inbox()[:limit]:
            try:
                env = self.store.read(path)
            except Exception as exc:
                try:
                    self.store.finish(path, ok=False)
                except OSError:
                    pass
                self.log.error("invalid_command_file", extra={"file": path.name, "error": str(exc)})
                continue
            working = self.store.claim(path, env["request_id"])
            self._fault("after_claim")
            try:
                self._process_envelope(working, env)
            except Exception as exc:
                self.log.error("command_processing_unexpected", extra={"request_id": env["request_id"], "error": str(exc)})
                try:
                    if working.exists():
                        working.replace(self.store.inbox / working.name)
                except OSError:
                    pass

    def _process_envelope(self, working: Path, env: dict[str, Any]) -> bool:
        rid = env["request_id"]
        kind = env["kind"]
        idem = env["idempotency_key"]
        payload = env["payload"]
        phash = canonical_payload_hash(kind, payload)

        def record_conflict(con: sqlite3.Connection, code: str, existing_request_id: str | None, detail: str) -> None:
            now = utc_now_iso()
            event = {
                "code": code, "kind": kind, "idempotency_key": idem,
                "existing_request_id": existing_request_id, "detail": detail,
            }
            con.execute(
                "INSERT INTO audit_log(event_type, actor, request_id, payload_json, created_at) VALUES (?,?,?,?,?)",
                ("IDEMPOTENCY_CONFLICT", "worker", rid, json.dumps(event, ensure_ascii=False, sort_keys=True), now),
            )
            con.execute(
                """INSERT INTO command_conflicts(request_id, idempotency_key, kind, payload_hash, error,
                                                 existing_request_id, created_at, updated_at)
                   VALUES (?,?,?,?,?,?,?,?)
                   ON CONFLICT(request_id) DO UPDATE SET
                     error=excluded.error, existing_request_id=excluded.existing_request_id,
                     updated_at=excluded.updated_at""",
                (rid, idem, kind, phash, code, existing_request_id, now, now),
            )

        def prepare(con: sqlite3.Connection) -> dict[str, Any]:
            now = utc_now_iso()
            # request_id is checked first: it is the primary command identity and may
            # never be reused for a different kind, payload, or idempotency key.
            row = con.execute("SELECT * FROM command_log WHERE request_id=?", (rid,)).fetchone()
            if row is not None:
                if row["kind"] != kind or row["payload_hash"] != phash or row["idempotency_key"] != idem:
                    record_conflict(con, "REQUEST_ID_CONFLICT", row["request_id"],
                                    "request_id already belongs to a different command")
                    return {"path": "conflict", "code": "REQUEST_ID_CONFLICT", "existing_request_id": row["request_id"]}
                if row["status"] == "ACCEPTED":
                    # Crash-recovery path: ACCEPTED has no business effects yet (they commit
                    # atomically with APPLIED), so replaying it is safe and exactly-once.
                    return {"path": "resume", "status": "ACCEPTED"}
                return {"path": "existing", "status": row["status"]}
            # A rejected duplicate may have been recorded against this request_id while the
            # valid primary command was still waiting in the inbox. The command_log lookup
            # above therefore wins; only a request_id with no valid command is poisoned.
            prior_conflict = con.execute("SELECT * FROM command_conflicts WHERE request_id=?", (rid,)).fetchone()
            if prior_conflict is not None:
                return {"path": "conflict", "code": prior_conflict["error"],
                        "existing_request_id": prior_conflict["existing_request_id"]}
            row = con.execute("SELECT * FROM command_log WHERE idempotency_key=?", (idem,)).fetchone()
            if row is not None:
                if row["kind"] != kind or row["payload_hash"] != phash:
                    record_conflict(con, "IDEMPOTENCY_CONFLICT", row["request_id"],
                                    "idempotency_key already belongs to different content")
                    return {"path": "conflict", "code": "IDEMPOTENCY_CONFLICT",
                            "existing_request_id": row["request_id"]}
                # Same idempotency key + same payload, new request id: alias for status, no second effect.
                con.execute(
                    "INSERT OR IGNORE INTO request_aliases(request_id, primary_request_id, created_at) VALUES (?,?,?)",
                    (rid, row["request_id"], now),
                )
                return {"path": "alias", "existing_request_id": row["request_id"], "existing_status": row["status"]}
            con.execute(
                """INSERT INTO command_log(request_id, idempotency_key, kind, payload_hash, status, attempts,
                                           created_at, updated_at) VALUES (?,?,?,?, 'ACCEPTED', 0, ?, ?)""",
                (rid, idem, kind, phash, now, now),
            )
            self._fault("before_accept_commit")
            return {"path": "new"}

        prep = self._tx(prepare)
        self._fault("after_accept_commit")
        path_kind = prep["path"]
        if path_kind == "conflict":
            self.store.finish(working, ok=False)
            self._fault("after_archive")
            self.log.error("idempotency_conflict", extra={"request_id": rid, "code": prep["code"],
                                                           "existing_request_id": prep["existing_request_id"]})
            return False
        if path_kind == "alias":
            status = prep.get("existing_status")
            if status == "ACCEPTED":
                # Primary is still in-flight; keep the alias durable for a later tick.
                if working.exists():
                    working.replace(self.store.inbox / working.name)
                return False
            self.store.finish(working, ok=(status == "APPLIED"))
            self._fault("after_archive")
            self.log.info("duplicate_command", extra={"request_id": rid, "status": status,
                                                      "primary_request_id": prep.get("existing_request_id")})
            return status == "APPLIED"
        if path_kind == "existing":
            status = prep.get("status")
            self.store.finish(working, ok=(status == "APPLIED"))
            self._fault("after_archive")
            self.log.info("duplicate_command", extra={"request_id": rid, "status": status, "primary_request_id": rid})
            return status == "APPLIED"

        # path_kind is "new" or "resume": business mutation, command completion and audit
        # commit in one IMMEDIATE transaction. A crash before COMMIT leaves only ACCEPTED
        # (replayed); a crash after COMMIT leaves APPLIED (never re-executed).
        def apply_and_finalize(con: sqlite3.Connection) -> tuple[str, dict[str, Any] | None, str | None]:
            row = con.execute("SELECT * FROM command_log WHERE request_id=?", (rid,)).fetchone()
            if row is None:
                raise RuntimeError("command_log row missing during apply")
            if row["status"] != "ACCEPTED":
                return str(row["status"]), None, None
            if self.gate.is_latched() or _active_check(con):
                raise KillSwitchActive()
            con.execute(
                "UPDATE command_log SET attempts=attempts+1, updated_at=? WHERE request_id=? AND status='ACCEPTED'",
                (utc_now_iso(), rid),
            )
            result = self._execute_in_tx(con, env)
            self._fault("before_business_commit")
            now = utc_now_iso()
            con.execute(
                "UPDATE command_log SET status='APPLIED', result_json=?, error=NULL, updated_at=? WHERE request_id=? AND status='ACCEPTED'",
                (json.dumps(result, ensure_ascii=False, sort_keys=True), now, rid),
            )
            con.execute(
                "INSERT INTO audit_log(event_type, actor, request_id, payload_json, created_at) VALUES (?,?,?,?,?)",
                ("COMMAND_APPLIED", "worker", rid, json.dumps({"kind": kind, "error": None}, ensure_ascii=False), now),
            )
            return "APPLIED", result, None

        final_status: str
        result: dict[str, Any] | None
        error: str | None = None
        try:
            final_status, result, error = self._apply_tx(apply_and_finalize)
            self._fault("after_business_commit")
        except (KillSwitchActive, OrderRejected) as exc:
            if isinstance(exc, KillSwitchActive):
                error = "KILL_SWITCH_ACTIVE"
                result = {"reason_code": error}
            else:
                error = exc.code
                result = {"reason_code": error, "detail": str(exc)}
            error_detail = str(exc)

            def reject(con: sqlite3.Connection) -> str:
                row = con.execute("SELECT * FROM command_log WHERE request_id=?", (rid,)).fetchone()
                if row is None or row["status"] != "ACCEPTED":
                    return str(row["status"]) if row is not None else "REJECTED"
                now = utc_now_iso()
                con.execute(
                    "UPDATE command_log SET status='REJECTED', attempts=attempts+1, result_json=?, error=?, updated_at=? WHERE request_id=? AND status='ACCEPTED'",
                    (json.dumps(result, ensure_ascii=False, sort_keys=True), error, now, rid),
                )
                con.execute(
                    "INSERT INTO audit_log(event_type, actor, request_id, payload_json, created_at) VALUES (?,?,?,?,?)",
                    ("COMMAND_REJECTED", "worker", rid, json.dumps({"kind": kind, "error": error}, ensure_ascii=False), now),
                )
                if kind == STRATEGY_RUN:
                    run_status = "CANCELLED" if error == "KILL_SWITCH_ACTIVE" else "FAILED"
                    reject_code = error or "STRATEGY_RUN_FAILED"
                    persist_strategy_run_failure(
                        con,
                        request_id=rid,
                        payload=payload,
                        status=run_status,
                        error_code=reject_code,
                        error_detail=error_detail,
                    )
                if error == "CLIENT_ORDER_ID_CONFLICT":
                    con.execute(
                        "INSERT INTO audit_log(event_type, actor, request_id, payload_json, created_at) VALUES (?,?,?,?,?)",
                        ("IDEMPOTENCY_CONFLICT", "worker", rid, json.dumps({
                            "code": error, "scope": "client_order_id", "kind": kind,
                            "client_order_id": payload.get("client_order_id"), "detail": error_detail,
                        }, ensure_ascii=False, sort_keys=True), now),
                    )
                self._fault("before_reject_commit")
                return "REJECTED"

            final_status = self._tx(reject)
            self._fault("after_reject_commit")
        except RetryExhausted as exc:
            # The transaction was rolled back and the command remains ACCEPTED. Return the
            # durable file to the inbox; the next tick (or restart) replays it safely.
            self.log.error("command_db_busy_requeued", extra={"request_id": rid, "attempts": exc.attempts})
            if working.exists():
                working.replace(self.store.inbox / working.name)
            return False
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
            result = {"error": "COMMAND_FAILED", "detail": error}
            final_status = "FAILED"
            failure_code = getattr(exc, "code", None)
            strategy_error_code = failure_code if isinstance(failure_code, str) and failure_code else "STRATEGY_RUN_FAILED"

            def fail(con: sqlite3.Connection) -> str:
                row = con.execute("SELECT * FROM command_log WHERE request_id=?", (rid,)).fetchone()
                if row is None or row["status"] != "ACCEPTED":
                    return str(row["status"]) if row is not None else "FAILED"
                now = utc_now_iso()
                con.execute(
                    "UPDATE command_log SET status='FAILED', attempts=attempts+1, result_json=?, error=?, updated_at=? WHERE request_id=? AND status='ACCEPTED'",
                    (json.dumps(result, ensure_ascii=False, sort_keys=True), error, now, rid),
                )
                con.execute(
                    "INSERT INTO audit_log(event_type, actor, request_id, payload_json, created_at) VALUES (?,?,?,?,?)",
                    ("COMMAND_FAILED", "worker", rid, json.dumps({"kind": kind, "error": error}, ensure_ascii=False), now),
                )
                if kind == STRATEGY_RUN:
                    persist_strategy_run_failure(
                        con,
                        request_id=rid,
                        payload=payload,
                        status="FAILED",
                        error_code=strategy_error_code,
                        error_detail=error,
                    )
                self._fault("before_failed_commit")
                return "FAILED"

            try:
                final_status = self._tx(fail)
                self._fault("after_failed_commit")
            except RetryExhausted as busy:
                self.log.error("command_failure_record_requeued", extra={"request_id": rid, "attempts": busy.attempts})
                if working.exists():
                    working.replace(self.store.inbox / working.name)
                return False
            self.log.exception("command_failed", extra={"request_id": rid})

        self._fault("before_archive")
        self.store.finish(working, ok=(final_status == "APPLIED"))
        self._fault("after_archive")
        self.log.info("command_finished", extra={"request_id": rid, "kind": kind, "status": final_status, "error": error})
        return final_status == "APPLIED"

    def _execute_in_tx(self, con: sqlite3.Connection, env: dict[str, Any]) -> dict[str, Any]:
        """Apply business effects using the caller's already-open transaction (no nested commit)."""
        kind = env["kind"]
        rid = env["request_id"]
        payload = env["payload"]
        if kind == ORDER_SUBMIT:
            assert self.gateway is not None
            return self.gateway.apply_in_transaction(con, rid, env["idempotency_key"], payload)
        if kind == DEMO_ECHO:
            if self.gate.is_latched() or _active_check(con):
                raise KillSwitchActive()
            return {"value": payload["value"], "request_id": rid, "echoed_at": utc_now_iso()}
        if kind == COMPUTE_SLEEP:
            if self.gate.is_latched() or _active_check(con):
                raise KillSwitchActive()
            job_key = f"compute:{rid}"
            existing = con.execute("SELECT * FROM jobs WHERE idempotency_key=?", (job_key,)).fetchone()
            if existing is not None:
                return {"job_id": int(existing["id"]), "status": existing["status"], "created": False}
            now = utc_now_iso()
            job_payload = {"request_id": rid, "seconds": payload["seconds"], "mode": payload["mode"],
                           "ignore_cancel": payload["ignore_cancel"]}
            cur = con.execute(
                """INSERT INTO jobs(job_type, idempotency_key, status, payload_json, attempts, created_at, updated_at)
                   VALUES ('compute', ?, 'PENDING', ?, 0, ?, ?)""",
                (job_key, json.dumps(job_payload, ensure_ascii=False), now, now),
            )
            assert cur.lastrowid is not None
            return {"job_id": int(cur.lastrowid), "status": "PENDING", "created": True}
        if kind == PROTO_SEED_PENDING:
            if self.gate.is_latched() or _active_check(con):
                raise KillSwitchActive()
            prefix = str(payload["prefix"])
            count = int(payload["count"])
            account_id = str(payload["account_id"])
            now = utc_now_iso()
            before = int(con.execute("SELECT COUNT(*) FROM orders").fetchone()[0])
            rows = [
                (account_id, f"{prefix}-{i}", rid, "M0BENCH", "BUY", 100, 100, "PENDING",
                 "M0_PROTOTYPE_BENCHMARK_ONLY", now)
                for i in range(count)
            ]
            con.executemany(
                """INSERT OR IGNORE INTO orders(account_id, client_order_id, request_id, symbol, side,
                       quantity, limit_price_cents, status, reason, created_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?)""",
                rows,
            )
            after = int(con.execute("SELECT COUNT(*) FROM orders").fetchone()[0])
            return {"requested": count, "inserted": after - before, "pending": after - before}
        if kind == DATA_COLLECT:
            if self.gate.is_latched() or _active_check(con):
                raise KillSwitchActive()
            job_key = f"market_collect:{rid}"
            existing = con.execute("SELECT * FROM jobs WHERE idempotency_key=?", (job_key,)).fetchone()
            if existing is not None:
                return {"job_id": int(existing["id"]), "status": existing["status"], "created": False}
            now = utc_now_iso()
            job_payload = {
                "request_id": rid,
                "mode": "market_collect",
                "seconds": 0.0,
                "ignore_cancel": False,
                "collect": payload,
            }
            cur = con.execute(
                """INSERT INTO jobs(job_type, idempotency_key, status, payload_json, attempts, created_at, updated_at)
                   VALUES ('market_collect', ?, 'PENDING', ?, 0, ?, ?)""",
                (job_key, json.dumps(job_payload, ensure_ascii=False), now, now),
            )
            assert cur.lastrowid is not None
            job_id = int(cur.lastrowid)
            con.execute(
                """INSERT INTO ingest_runs(request_id, job_id, dataset_version, status, error_code,
                                           detail_json, manifest_path, created_at, updated_at)
                   VALUES (?, ?, NULL, 'RUNNING', NULL, ?, NULL, ?, ?)""",
                (rid, job_id, json.dumps({"requested": payload, "attempts": 0}, ensure_ascii=False), now, now),
            )
            return {"job_id": job_id, "status": "PENDING", "created": True}
        if kind == RULE_SET_IMPORT:
            if self.gate.is_latched() or _active_check(con):
                raise KillSwitchActive()
            return apply_rule_set_import_in_tx(con, payload, request_id=rid)
        if kind == UNIVERSE_SNAPSHOT_IMPORT:
            if self.gate.is_latched() or _active_check(con):
                raise KillSwitchActive()
            return apply_universe_import_in_tx(con, payload, request_id=rid)
        if kind == STRATEGY_RUN:
            if self.gate.is_latched() or _active_check(con):
                raise KillSwitchActive()
            return execute_strategy_run(con, request_id=rid, payload=payload, data_dir=self.settings.data_dir)
        raise ValueError(f"unsupported kind {kind}")

    # ------------------------------------------------------------------ compute jobs
    def _claim_next_job(self) -> dict[str, Any] | None:
        def op(con: sqlite3.Connection) -> dict[str, Any] | None:
            row = con.execute("SELECT * FROM jobs WHERE status='PENDING' ORDER BY id LIMIT 1").fetchone()
            if row is None:
                return None
            now = utc_now_iso()
            lease_until = iso_after_seconds(self.settings.jobs_lease_seconds)
            con.execute(
                "UPDATE jobs SET status='RUNNING', lease_owner=?, lease_expires_at=?, attempts=attempts+1, updated_at=? WHERE id=? AND status='PENDING'",
                (self.worker_id, lease_until, now, int(row["id"])),
            )
            result = dict(row)
            result["status"] = "RUNNING"
            result["attempts"] = int(row["attempts"]) + 1
            return result
        return self._tx(op)

    def _start_jobs(self) -> None:
        if self.compute is None:
            return
        while len(self.compute.active_runs()) < self.settings.max_concurrent:
            if self.gate.is_latched() or self._active_db():
                break
            job = self._claim_next_job()
            if job is None:
                break
            payload = json.loads(job["payload_json"])
            req_id = str(payload.get("request_id") or f"job-{job['id']}")
            try:
                mode = str(payload.get("mode", "cpu_io"))
                extra_task = None
                if mode == "market_collect":
                    extra_task = {
                        "collect": payload["collect"],
                        "data_dir": str(self.settings.data_dir),
                    }
                run = self.compute.start(req_id, seconds=float(payload.get("seconds", 0.0)), mode=mode,
                                         ignore_cancel=bool(payload.get("ignore_cancel", False)),
                                         job_id=int(job["id"]), extra_task=extra_task)
            except KillSwitchActive:
                self._mark_job(job, "CANCELLED", {"error": "KILL_SWITCH_ACTIVE"})
                continue
            except Exception as exc:
                self.log.exception("compute_start_failed", extra={"job_id": job["id"]})
                self._mark_job(job, "FAILED", {"error": f"COMPUTE_START_FAILED: {exc}"})
                continue
            now = utc_now_iso()
            def registered(con: sqlite3.Connection) -> None:
                con.execute(
                    """INSERT OR REPLACE INTO compute_runs(request_id, job_id, status, pid, heartbeat_at, started_at)
                       VALUES (?,?, 'RUNNING', ?, ?, ?)""",
                    (req_id, int(job["id"]), run.proc.pid, now, run.started_at),
                )
                con.execute(
                    "INSERT INTO audit_log(event_type, actor, request_id, payload_json, created_at) VALUES (?,?,?,?,?)",
                    ("COMPUTE_STARTED", "worker", req_id, json.dumps({"job_id": int(job["id"]), "pid": run.proc.pid}), now),
                )
            try:
                self._tx(registered)
            except Exception as exc:
                self.compute.cancel(run, grace_ms=100)
                self._mark_job(job, "FAILED", {"error": f"COMPUTE_REGISTER_FAILED: {exc}"})
                continue
            self.log.info("compute_started", extra={"request_id": req_id, "job_id": int(job["id"]), "pid": run.proc.pid})

    def _mark_job(self, job: dict[str, Any], status: str, result: dict[str, Any]) -> None:
        now = utc_now_iso()
        request_id: str | None = None
        if job.get("job_type") == "market_collect":
            try:
                parsed = json.loads(str(job.get("payload_json", "{}")))
                if isinstance(parsed, dict):
                    request_id = str(parsed.get("request_id") or "") or None
            except (ValueError, TypeError):
                request_id = None
        def op(con: sqlite3.Connection) -> None:
            con.execute("UPDATE jobs SET status=?, result_json=?, lease_owner=NULL, lease_expires_at=NULL, updated_at=? WHERE id=?",
                        (status, json.dumps(result, ensure_ascii=False), now, int(job["id"])))
            if request_id is not None:
                ingest_status = "CANCELLED" if status == "CANCELLED" else "FAILED"
                con.execute(
                    "UPDATE ingest_runs SET status=?, error_code=?, detail_json=?, updated_at=? WHERE request_id=?",
                    (ingest_status, result.get("error", "JOB_" + status),
                     json.dumps(result, ensure_ascii=False), now, request_id),
                )
            con.execute("INSERT INTO audit_log(event_type, actor, request_id, payload_json, created_at) VALUES (?,?,?,?,?)",
                        ("JOB_" + status, "worker", str(job["id"]), json.dumps(result, ensure_ascii=False), now))
        try:
            self._tx(op)
        except Exception:
            self.log.exception("mark_job_failed", extra={"job_id": job.get("id"), "status": status})

    def _verified_market_manifest(self, run: ComputeRun, result: dict[str, Any]) -> tuple[dict[str, Any], str]:
        """Verify child-published artifacts before the worker may register/catalogue them."""
        version = str(result.get("dataset_version") or "")
        if not version:
            raise DatasetIntegrityError("market_collect result has no dataset_version")
        store = DatasetStore(self.settings.data_dir)
        manifest = store.verify_dataset(version)
        manifest_path = store._manifest_path(version)
        if result.get("manifest_path") and str(result["manifest_path"]) != str(manifest_path):
            raise DatasetIntegrityError("manifest path is outside the configured data directory")
        actual_sha = sha256_bytes(manifest_path.read_bytes())
        if actual_sha != str(result.get("manifest_sha256") or ""):
            raise DatasetIntegrityError("manifest hash does not match child result")
        return manifest, actual_sha

    def _register_dataset_in_tx(
        self, con: sqlite3.Connection, manifest: dict[str, Any], manifest_sha: str, *, now: str
    ) -> None:
        version = str(manifest["dataset_version"])
        existing = con.execute("SELECT * FROM datasets WHERE dataset_version=?", (version,)).fetchone()
        if existing is not None:
            if existing["manifest_sha256"] != manifest_sha or existing["content_hash"] != manifest["content_hash"]:
                raise DatasetIntegrityError("registered dataset identity conflict")
            return
        quality = manifest.get("quality") or {}
        con.execute(
            """INSERT INTO datasets(dataset_version, market, asset, timeframe, adjust_mode,
                                     start_date, end_date, row_count, symbol_count, content_hash,
                                     quality_status, manifest_path, manifest_sha256,
                                     source_summary_json, coverage_json, created_at, registered_at)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                version, str(manifest["market"]), str(manifest["asset"]), str(manifest["timeframe"]),
                str(manifest["adjust_mode"]), str(manifest["start_date"]), str(manifest["end_date"]),
                int(manifest["row_count"]), int(manifest["symbol_count"]), str(manifest["content_hash"]),
                str(quality["status"]), str(manifest["manifest_path"]) if "manifest_path" in manifest else str(
                    self.settings.data_dir / "datasets" / version / "manifest.json"
                ),
                manifest_sha,
                json.dumps({
                    "sources": manifest.get("sources", []),
                    "primary_provider": manifest.get("primary_provider"),
                    "actual_source": manifest.get("actual_source"),
                    "degraded": bool(manifest.get("degraded")),
                    "cross_check": manifest.get("cross_check"),
                }, ensure_ascii=False, sort_keys=True),
                json.dumps({
                    "coverage_gaps": manifest.get("coverage_gaps", []),
                    "value_units": manifest.get("value_units", {}),
                    "quality_warnings": quality.get("warnings", []),
                }, ensure_ascii=False, sort_keys=True),
                str(manifest.get("created_at") or now), now,
            ),
        )

    def _finish_compute(self, run: ComputeRun, result: dict[str, Any], *, cancelled_by: str | None = None) -> None:
        is_market = run.mode == "market_collect"
        status_raw = str(result.get("status", "failed"))
        cancelled = status_raw in {"cancelled", "terminated"} or run.cancel_requested_at is not None or cancelled_by
        # Verify a published result even when cancellation raced with it: the worker
        # still needs the verified manifest identity so the unregistered directory can
        # be quarantined after the CANCELLED transaction commits.
        if is_market and status_raw == "succeeded":
            try:
                manifest, manifest_sha = self._verified_market_manifest(run, result)
                result = dict(result)
                result["manifest_verified"] = True
            except DatasetIntegrityError as exc:
                manifest, manifest_sha = None, None
                if not cancelled:
                    result = {
                        "status": "failed", "mode": "market_collect", "request_id": run.request_id,
                        "error_code": "DATASET_INTEGRITY_FAILED", "detail": str(exc), "retryable": False,
                    }
                    status_raw = "failed"
        else:
            manifest, manifest_sha = None, None
        if status_raw == "succeeded":
            job_status, run_status, event = "SUCCEEDED", "SUCCEEDED", "COMPUTE_FINISHED"
        elif cancelled:
            job_status, run_status, event = "CANCELLED", "CANCELLED", "COMPUTE_CANCELLED"
        else:
            job_status, run_status, event = "FAILED", "FAILED", "COMPUTE_FAILED"
        retry_scheduled = False
        ingest_status: str | None = None
        ingest_error: str | None = None
        if is_market:
            ingest_status = "SUCCEEDED" if job_status == "SUCCEEDED" else (
                "CANCELLED" if job_status == "CANCELLED" else "FAILED"
            )
            ingest_error = None if job_status == "SUCCEEDED" else str(
                result.get("error_code") or ("CANCELLED" if job_status == "CANCELLED" else "COLLECT_FAILED")
            )
        out = dict(result)
        if cancelled_by:
            out["cancelled_by"] = cancelled_by
        now = utc_now_iso()
        def op(con: sqlite3.Connection) -> None:
            nonlocal job_status, run_status, ingest_status, ingest_error, retry_scheduled
            final_job_status = job_status
            final_run_status = run_status
            final_event = event
            kill_wins = self.gate.is_latched() or _active_check(con)
            if is_market and (kill_wins or run.cancel_requested_at is not None or cancelled_by):
                # Kill/sweep/cancel wins over a result that raced with it: never register the
                # dataset in the catalogue in that case.
                final_job_status, final_run_status, final_event = "CANCELLED", "CANCELLED", "COMPUTE_CANCELLED"
                ingest_status = "CANCELLED"
                ingest_error = "KILL_SWITCH_ACTIVE" if kill_wins else "CANCELLED"
                out["status"] = "cancelled"
                out["error_code"] = ingest_error
                out["cancelled_by"] = cancelled_by or ("KILL_SWITCH_ACTIVE" if kill_wins else "cancel_requested")
            job_status = final_job_status
            run_status = final_run_status
            self._fault("after_compute_finish_check")
            if is_market and final_job_status == "FAILED" and bool(result.get("retryable")):
                job_row = con.execute("SELECT attempts, payload_json FROM jobs WHERE id=?", (run.job_id,)).fetchone()
                if job_row is not None:
                    job_payload = json.loads(job_row["payload_json"])
                    max_attempts = int(job_payload.get("collect", {}).get("max_job_attempts", 1))
                    if int(job_row["attempts"]) < max_attempts:
                        retry_scheduled = True
                        ingest_status = "RUNNING"
                        ingest_error = None
                        out["retry_scheduled"] = True
                        out["attempts_used"] = int(job_row["attempts"])
                        now_retry = utc_now_iso()
                        con.execute(
                            """UPDATE jobs SET status='PENDING', result_json=?, lease_owner=NULL,
                                               lease_expires_at=NULL, updated_at=? WHERE id=? AND status='RUNNING'""",
                            (json.dumps(out, ensure_ascii=False), now_retry, run.job_id),
                        )
                    else:
                        ingest_status = "FAILED"
            if not retry_scheduled and run.job_id is not None:
                if is_market and final_job_status == "SUCCEEDED" and manifest is not None and manifest_sha is not None:
                    self._register_dataset_in_tx(con, manifest, manifest_sha, now=now)
                    con.execute(
                        "INSERT INTO audit_log(event_type, actor, request_id, payload_json, created_at) VALUES (?,?,?,?,?)",
                        ("DATASET_REGISTERED", "worker", run.request_id, json.dumps({
                            "dataset_version": manifest["dataset_version"],
                            "manifest_sha256": manifest_sha,
                            "row_count": manifest["row_count"],
                        }, ensure_ascii=False), now),
                    )
                con.execute(
                    "UPDATE jobs SET status=?, result_json=?, lease_owner=NULL, lease_expires_at=NULL, updated_at=? WHERE id=? AND status IN ('RUNNING','PENDING')",
                    (final_job_status, json.dumps(out, ensure_ascii=False), now, run.job_id),
                )
            con.execute("UPDATE compute_runs SET status=?, ended_at=?, detail=? WHERE request_id=?",
                        (final_run_status, now, json.dumps(out, ensure_ascii=False), run.request_id))
            if is_market:
                if final_job_status == "SUCCEEDED" and manifest is not None:
                    ingest_status = "SUCCEEDED"
                manifest_path = None
                dataset_version = None
                if manifest is not None and ingest_status == "SUCCEEDED":
                    manifest_path = str(self.settings.data_dir / "datasets" / manifest["dataset_version"] / "manifest.json")
                    dataset_version = str(manifest["dataset_version"])
                con.execute(
                    """INSERT INTO ingest_runs(request_id, job_id, dataset_version, status, error_code,
                                               detail_json, manifest_path, created_at, updated_at)
                       VALUES (?,?,?,?,?,?,?,?,?)
                       ON CONFLICT(request_id) DO UPDATE SET
                         job_id=excluded.job_id, dataset_version=excluded.dataset_version,
                         status=excluded.status, error_code=excluded.error_code,
                         detail_json=excluded.detail_json, manifest_path=excluded.manifest_path,
                         updated_at=excluded.updated_at""",
                    (run.request_id, run.job_id, dataset_version, ingest_status or "FAILED", ingest_error,
                     json.dumps(out, ensure_ascii=False), manifest_path, now, now),
                )
            con.execute("INSERT INTO audit_log(event_type, actor, request_id, payload_json, created_at) VALUES (?,?,?,?,?)",
                        (final_event, "worker", run.request_id, json.dumps(out, ensure_ascii=False), now))
            # This hook runs after the latch check and all uncommitted writes, but before
            # write_transaction's gate.mu-protected before_commit check and COMMIT.
            self._fault("before_compute_finish_commit")
        committed = False
        try:
            self._apply_tx(op)
            committed = True
        except KillSwitchActive:
            # The successful registration transaction was rolled back under gate.mu.
            # Record cancellation without any dataset/catalogue writes. The original
            # transaction may have inserted a datasets row, so it is gone now; the
            # published directory, if unregistered, is moved to quarantine in this
            # cancellation transaction.
            try:
                self._record_compute_cancelled_after_kill(run, out, manifest=manifest, is_market=is_market)
            except Exception:
                self.log.exception("finish_compute_cancel_failed", extra={"request_id": run.request_id})
        except Exception:
            self.log.exception("finish_compute_failed", extra={"request_id": run.request_id})
        if committed and is_market and job_status == "CANCELLED" and manifest is not None:
            # Ordinary cancellation (not the kill-latch path above) also leaves a
            # collector-published directory that was never registered. Quarantine it
            # after the cancellation commit; the dataset remains absent from the catalogue.
            try:
                self._quarantine_cancelled_dataset(run, manifest)
            except Exception:
                self.log.exception("cancelled_dataset_quarantine_failed", extra={"request_id": run.request_id})
        self.log.info("compute_finished", extra={"request_id": run.request_id, "status": job_status,
                                                 "retry_scheduled": retry_scheduled, "elapsed_s": out.get("elapsed_s")})

    def _record_compute_cancelled_after_kill(
        self, run: ComputeRun, out: dict[str, Any], *, manifest: dict[str, Any] | None, is_market: bool,
    ) -> None:
        """Durably cancel a compute run whose success commit lost to the kill latch."""
        cancelled_out = dict(out)
        cancelled_out.update({
            "status": "cancelled",
            "error_code": "KILL_SWITCH_ACTIVE",
            "cancelled_by": "KILL_SWITCH_ACTIVE",
        })
        store = DatasetStore(self.settings.data_dir)
        now = utc_now_iso()

        def op(con: sqlite3.Connection) -> None:
            quarantined_path: str | None = None
            quarantine_error: str | None = None
            if is_market and manifest is not None:
                version = str(manifest["dataset_version"])
                registered = con.execute(
                    "SELECT 1 FROM datasets WHERE dataset_version=?", (version,)
                ).fetchone()
                if registered is None:
                    try:
                        quarantined_path = store.quarantine_unregistered_dataset(
                            version, reason="KILL_SWITCH_ACTIVE"
                        )
                    except Exception as exc:
                        quarantine_error = f"{type(exc).__name__}: {exc}"
                        self.log.exception(
                            "unregistered_dataset_quarantine_failed",
                            extra={"request_id": run.request_id, "dataset_version": version},
                        )
                    if quarantined_path is not None:
                        cancelled_out["quarantined_path"] = quarantined_path
                    if quarantine_error is not None:
                        cancelled_out["quarantine_error"] = quarantine_error
            if run.job_id is not None:
                con.execute(
                    """UPDATE jobs SET status='CANCELLED', result_json=?, lease_owner=NULL,
                                       lease_expires_at=NULL, updated_at=?
                       WHERE id=? AND status IN ('RUNNING','PENDING')""",
                    (json.dumps(cancelled_out, ensure_ascii=False), now, run.job_id),
                )
            con.execute(
                "UPDATE compute_runs SET status='CANCELLED', ended_at=?, detail=? WHERE request_id=?",
                (now, json.dumps(cancelled_out, ensure_ascii=False), run.request_id),
            )
            if is_market:
                con.execute(
                    """INSERT INTO ingest_runs(request_id, job_id, dataset_version, status, error_code,
                                               detail_json, manifest_path, created_at, updated_at)
                       VALUES (?,?,?,?,?,?,?,?,?)
                       ON CONFLICT(request_id) DO UPDATE SET
                         job_id=excluded.job_id, dataset_version=NULL,
                         status='CANCELLED', error_code=excluded.error_code,
                         detail_json=excluded.detail_json, manifest_path=NULL,
                         updated_at=excluded.updated_at""",
                    (run.request_id, run.job_id, None, "CANCELLED", "KILL_SWITCH_ACTIVE",
                     json.dumps(cancelled_out, ensure_ascii=False), None, now, now),
                )
            con.execute(
                "INSERT INTO audit_log(event_type, actor, request_id, payload_json, created_at) VALUES (?,?,?,?,?)",
                ("COMPUTE_CANCELLED", "worker", run.request_id, json.dumps(cancelled_out, ensure_ascii=False), now),
            )
            if quarantined_path is not None and manifest is not None:
                con.execute(
                    "INSERT INTO audit_log(event_type, actor, request_id, payload_json, created_at) VALUES (?,?,?,?,?)",
                    ("UNREGISTERED_DATASET_QUARANTINED", "worker", run.request_id, json.dumps({
                        "dataset_version": manifest["dataset_version"],
                        "quarantined_path": quarantined_path,
                        "reason": "KILL_SWITCH_ACTIVE",
                    }, ensure_ascii=False), now),
                )
            if quarantine_error is not None:
                con.execute(
                    "INSERT INTO audit_log(event_type, actor, request_id, payload_json, created_at) VALUES (?,?,?,?,?)",
                    ("UNREGISTERED_DATASET_QUARANTINE_FAILED", "worker", run.request_id, json.dumps({
                        "dataset_version": manifest["dataset_version"] if manifest is not None else None,
                        "error": quarantine_error,
                    }, ensure_ascii=False), now),
                )

        self._tx(op)

    def _quarantine_cancelled_dataset(self, run: ComputeRun, manifest: dict[str, Any]) -> None:
        """Move an unregistered artifact of an ordinarily cancelled compute run aside."""
        store = DatasetStore(self.settings.data_dir)
        version = str(manifest["dataset_version"])
        now = utc_now_iso()

        def op(con: sqlite3.Connection) -> None:
            registered = con.execute(
                "SELECT 1 FROM datasets WHERE dataset_version=?", (version,)
            ).fetchone()
            if registered is not None:
                return
            quarantined_path = store.quarantine_unregistered_dataset(
                version, reason="COMPUTE_CANCELLED"
            )
            if quarantined_path is None:
                return
            if run.job_id is not None:
                row = con.execute("SELECT result_json FROM jobs WHERE id=?", (run.job_id,)).fetchone()
                if row is not None and row["result_json"]:
                    try:
                        result = json.loads(row["result_json"])
                    except ValueError:
                        result = None
                    if isinstance(result, dict):
                        result["quarantined_path"] = quarantined_path
                        con.execute(
                            "UPDATE jobs SET result_json=?, updated_at=? WHERE id=?",
                            (json.dumps(result, ensure_ascii=False), now, run.job_id),
                        )
            row = con.execute(
                "SELECT detail FROM compute_runs WHERE request_id=?", (run.request_id,)
            ).fetchone()
            if row is not None and row["detail"]:
                try:
                    detail = json.loads(row["detail"])
                except ValueError:
                    detail = None
                if isinstance(detail, dict):
                    detail["quarantined_path"] = quarantined_path
                    con.execute(
                        "UPDATE compute_runs SET detail=? WHERE request_id=?",
                        (json.dumps(detail, ensure_ascii=False), run.request_id),
                    )
            con.execute(
                "INSERT INTO audit_log(event_type, actor, request_id, payload_json, created_at) VALUES (?,?,?,?,?)",
                ("UNREGISTERED_DATASET_QUARANTINED", "worker", run.request_id, json.dumps({
                    "dataset_version": version,
                    "quarantined_path": quarantined_path,
                    "reason": "COMPUTE_CANCELLED",
                }, ensure_ascii=False), now),
            )

        self._tx(op)

    def _poll_jobs(self) -> None:
        if self.compute is None:
            return
        for run in list(self.compute.runs.values()):
            result = self.compute.poll(run)
            if result is not None:
                self._finish_compute(run, result)
        # Renew leases and heartbeats about once a second while long compute is alive.
        now_mono = time.monotonic()
        if now_mono - self._last_heartbeat >= 1.0 and self.compute.active_runs():
            self._last_heartbeat = now_mono
            now = utc_now_iso()
            lease = iso_after_seconds(self.settings.jobs_lease_seconds)
            active_ids = {r.job_id: r for r in self.compute.active_runs()}
            def op(con: sqlite3.Connection) -> None:
                for jid, run in active_ids.items():
                    if jid is not None:
                        con.execute("UPDATE jobs SET lease_expires_at=?, updated_at=? WHERE id=? AND status='RUNNING'",
                                    (lease, now, jid))
                        con.execute("UPDATE compute_runs SET heartbeat_at=? WHERE request_id=?", (now, run.request_id))
            try:
                self._tx(op)
            except Exception:
                self.log.exception("heartbeat_failed")

    # ------------------------------------------------------------------ recovery
    def _recover_after_restart(self) -> None:
        now = utc_now_iso()
        active = self.gate.is_latched() or self._active_db()
        def op(con: sqlite3.Connection) -> dict[str, int]:
            orphaned = con.execute("UPDATE compute_runs SET status='ORPHANED', ended_at=? WHERE status='RUNNING'", (now,)).rowcount
            if active:
                jobs = con.execute("UPDATE jobs SET status='CANCELLED', result_json=?, lease_owner=NULL, lease_expires_at=NULL, updated_at=? WHERE status='RUNNING'",
                                   (json.dumps({"error": "KILL_SWITCH_ACTIVE"}), now)).rowcount
                pending_jobs = con.execute("UPDATE jobs SET status='CANCELLED', result_json=?, updated_at=? WHERE status='PENDING'",
                                           (json.dumps({"error": "KILL_SWITCH_ACTIVE"}), now)).rowcount
            else:
                jobs = con.execute("UPDATE jobs SET status='PENDING', lease_owner=NULL, lease_expires_at=NULL, updated_at=? WHERE status='RUNNING'",
                                   (now,)).rowcount
                pending_jobs = 0
            if active:
                con.execute(
                    """UPDATE ingest_runs SET status='CANCELLED', error_code='KILL_SWITCH_ACTIVE', updated_at=?
                       WHERE status='RUNNING'""",
                    (now,),
                )
            con.execute("INSERT INTO audit_log(event_type, actor, request_id, payload_json, created_at) VALUES (?,?,?,?,?)",
                        ("WORKER_RECOVERED", "worker", self.worker_id,
                         json.dumps({"orphaned_compute_runs": orphaned, "requeued_or_cancelled_jobs": jobs, "kill_active": active}), now))
            return {"orphaned_compute_runs": int(orphaned), "jobs_recovered": int(jobs) + int(pending_jobs)}
        result = self._tx(op)
        self.log.info("worker_recovered", extra=result)

    # ------------------------------------------------------------------ tick
    def tick(self) -> None:
        # The watcher thread normally arms controls; also poll once inline so a tick is
        # self-contained even if the watcher has not been scheduled yet (or in tests).
        if self._watcher is not None:
            self._watcher.poll_once()
        self._drain_kill_requests()
        self._drain_reset_requests()
        self._process_inbox()
        # Drain API conflict audits only after accepted inbox commands have established
        # their command_log identity, so a same-request-id conflict cannot poison the
        # valid primary that was accepted just before it.
        self._drain_audit_inbox()
        self._start_jobs()
        self._poll_jobs()
