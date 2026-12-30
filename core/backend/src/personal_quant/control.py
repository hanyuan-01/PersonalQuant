"""Kill Switch independent control plane (ADR-024): request files, watch thread, latch, state helpers."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
from collections import OrderedDict
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from .commands import CommandConflict
from .db import write_transaction
from .fsutil import atomic_create_json, read_json
from .timeutil import utc_now_iso


class KillSwitchActive(RuntimeError):
    """All new simulated order submissions / compute entries are rejected while latched."""

    reason_code = "KILL_SWITCH_ACTIVE"

    def __init__(self, request_id: str | None = None) -> None:
        self.request_id = request_id
        super().__init__(self.reason_code)


class EmergencyGate:
    """In-memory latch guarded by one mutex shared by OrderGateway.submit() and enter_compute()."""

    def __init__(self) -> None:
        self._mu = threading.RLock()
        self._latch = False
        self._active_request_id: str | None = None
        self._pending_kills: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._pending_resets: OrderedDict[str, dict[str, Any]] = OrderedDict()

    @property
    def mu(self) -> threading.RLock:
        return self._mu

    def is_latched(self) -> bool:
        with self._mu:
            return self._latch

    def arm_kill(self, request: dict[str, Any]) -> None:
        with self._mu:
            if not self._latch:
                self._latch = True
                self._active_request_id = request["request_id"]
            self._pending_kills[request["request_id"]] = request

    def restore_latched(self, request_id: str | None) -> None:
        with self._mu:
            self._latch = True
            self._active_request_id = request_id

    def mark_kill_persisted(self, request_id: str) -> None:
        """Keep the latch armed and stop tracking this kill as not-yet-persisted."""
        with self._mu:
            self._latch = True
            self._active_request_id = request_id
            self._pending_kills.pop(request_id, None)

    def release_latch(self) -> None:
        with self._mu:
            self._latch = False
            self._active_request_id = None

    def pending_kills_snapshot(self) -> list[dict[str, Any]]:
        """Return kills that have not been durably applied yet.

        Entries stay pending while a worker is applying them, until
        :meth:`mark_kill_persisted` runs inside the transaction's after-commit
        callback. A reset that is serialized after the DB work but before this
        acknowledgement must still treat the kill as pending.
        """
        with self._mu:
            return list(self._pending_kills.values())

    def has_pending_kills(self) -> bool:
        with self._mu:
            return bool(self._pending_kills)

    def release_latch_after_reset(
        self,
        *,
        target_kill_request_id: str | None,
        pending_kill_check: Callable[[], bool] | None = None,
    ) -> bool:
        """Atomically release the latch only for a committed reset of the active kill.

        The reset caller holds the gate mutex across its COMMIT and its
        ``after_commit`` callback, so no watcher can arm a kill between the DB
        check and this release. Pending (armed but not yet persisted) kills and
        a durable but not-yet-armed kill file both veto the release.
        """
        with self._mu:
            if not self._latch:
                return False
            if self._pending_kills:
                return False
            if pending_kill_check is not None and pending_kill_check():
                return False
            if self._active_request_id != target_kill_request_id:
                return False
            self._latch = False
            self._active_request_id = None
            return True

    def queue_reset(self, request: dict[str, Any]) -> None:
        with self._mu:
            self._pending_resets[request["request_id"]] = request

    def pop_pending_resets(self) -> list[dict[str, Any]]:
        with self._mu:
            items = list(self._pending_resets.values())
            self._pending_resets.clear()
            return items

    @contextmanager
    def enter_compute(self, active_check: Callable[[], bool] | None = None) -> Iterator[None]:
        """Hold the mutex across the latch re-check and the caller's short child-start action."""
        with self._mu:
            if self._latch or (active_check is not None and active_check()):
                raise KillSwitchActive(self._active_request_id)
            yield


def _active_check(con: sqlite3.Connection) -> bool:
    row = con.execute("SELECT active FROM kill_switch_state WHERE id=1").fetchone()
    return bool(row and row[0] == 1)


def read_kill_status(con: sqlite3.Connection) -> dict[str, Any]:
    row = con.execute("SELECT * FROM kill_switch_state WHERE id=1").fetchone()
    if row is None:
        raise RuntimeError("kill_switch_state is not initialized")
    d = dict(row)
    d["active"] = bool(d["active"])
    return d


class ControlPaths:
    def __init__(self, runtime_dir: str | Path) -> None:
        base = Path(runtime_dir) / "control"
        self.base = base
        self.idempotency_dir = base / "idempotency"
        self.kill_dir = base / "kill"
        self.kill_processed = self.kill_dir / "processed"
        self.reset_dir = base / "reset"
        self.reset_processed = self.reset_dir / "processed"
        for d in (self.idempotency_dir, self.kill_dir, self.kill_processed, self.reset_dir, self.reset_processed):
            d.mkdir(parents=True, exist_ok=True)

    @staticmethod
    def _semantic_fingerprint(kind: str, reason: str, confirm: bool | None = None) -> str:
        body: dict[str, Any] = {"kind": kind, "reason": reason.strip()}
        if kind == "control.reset":
            body["confirm"] = confirm is True
        return hashlib.sha256(
            json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()

    def _create_control(self, directory: Path, kind: str, envelope: dict[str, Any],
                        fingerprint: str) -> Path:
        """Create a control request without exposing losing concurrent requests.

        The idempotency marker is claimed BEFORE the watched control file is published.
        A losing request therefore never appears in the worker's kill/reset directory,
        even for a few milliseconds, and cannot be armed by the watcher thread.
        """
        rid = str(envelope["request_id"])
        idem = str(envelope["idempotency_key"])
        marker = self.idempotency_dir / f"{hashlib.sha256(idem.encode('utf-8')).hexdigest()}.json"
        marker_body = {"kind": kind, "request_id": rid, "idempotency_key": idem, "fingerprint": fingerprint}
        try:
            atomic_create_json(marker, marker_body)
        except FileExistsError:
            try:
                prior = read_json(marker)
            except Exception:
                prior = {}
            prior_rid = str(prior.get("request_id")) if isinstance(prior, dict) else ""
            same = (
                isinstance(prior, dict)
                and prior.get("kind") == kind
                and prior.get("fingerprint") == fingerprint
            )
            if not same or not prior_rid:
                code = "REQUEST_ID_CONFLICT" if prior_rid == rid else "IDEMPOTENCY_CONFLICT"
                raise CommandConflict(code,
                                      "idempotency_key already belongs to different control content",
                                      existing_request_id=prior_rid or None) from None
            if prior_rid != rid:
                # Heal a crash between marker claim and control-file publication, then
                # report the duplicate with the winning request_id for API deduplication.
                primary = directory / f"{prior_rid}.json"
                self._ensure_control_target(primary, dict(envelope, request_id=prior_rid), kind, fingerprint)
                raise CommandConflict("DUPLICATE_CONTROL_REQUEST", "same control request already exists",
                                      existing_request_id=prior_rid or None) from None
            # Same request raced with itself (or retried after a crash): fall through and
            # ensure its control file exists and matches this exact request.

        target = directory / f"{rid}.json"
        try:
            self._ensure_control_target(target, envelope, kind, fingerprint)
        except BaseException:
            try:
                marker.unlink(missing_ok=True)
            except OSError:
                pass
            raise
        return target

    def _ensure_control_target(self, target: Path, envelope: dict[str, Any], kind: str,
                               fingerprint: str) -> bool:
        """Publish a control file once; return True if created, False if identical existing."""
        rid = str(envelope["request_id"])
        idem = str(envelope["idempotency_key"])
        try:
            atomic_create_json(target, envelope)
            return True
        except FileExistsError:
            try:
                existing = read_json(target)
            except Exception as exc:
                raise CommandConflict("REQUEST_ID_CONFLICT", f"existing control request is unreadable: {exc}",
                                      existing_request_id=rid) from exc
            same = (
                isinstance(existing, dict)
                and existing.get("kind", kind) == kind
                and existing.get("request_id") == rid
                and existing.get("idempotency_key") == idem
                and self._semantic_fingerprint(kind, str(existing.get("reason", "")),
                                               existing.get("confirm")) == fingerprint
            )
            if not same:
                raise CommandConflict("REQUEST_ID_CONFLICT",
                                      "request_id already belongs to a different control request",
                                      existing_request_id=rid) from None
            return False

    def submit_kill(self, *, reason: str, request_id: str, idempotency_key: str, actor: str = "api") -> Path:
        if not isinstance(reason, str) or not reason.strip() or len(reason) > 500:
            raise ValueError("reason must be 1..500 characters")
        envelope = {
            "schema_version": 1,
            "request_id": request_id,
            "idempotency_key": idempotency_key,
            "reason": reason.strip(),
            "requested_at": utc_now_iso(),
            "actor": actor,
        }
        fingerprint = self._semantic_fingerprint("control.kill", reason)
        return self._create_control(self.kill_dir, "control.kill", envelope, fingerprint)

    def submit_reset(self, *, reason: str, confirm: bool, request_id: str, idempotency_key: str,
                     target_generation: int, target_kill_request_id: str | None, actor: str = "api") -> Path:
        if confirm is not True:
            raise ValueError("reset requires confirm=true")
        if not isinstance(reason, str) or not reason.strip() or len(reason) > 500:
            raise ValueError("reset reason must be 1..500 characters")
        if isinstance(target_generation, bool) or not isinstance(target_generation, int) or target_generation < 0:
            raise ValueError("reset target_generation must be a non-negative integer")
        if target_kill_request_id is not None and not isinstance(target_kill_request_id, str):
            raise ValueError("reset target_kill_request_id must be a string or null")
        envelope = {
            "schema_version": 1,
            "request_id": request_id,
            "idempotency_key": idempotency_key,
            "reason": reason.strip(),
            "confirm": True,
            "target_generation": target_generation,
            "target_kill_request_id": target_kill_request_id,
            "requested_at": utc_now_iso(),
            "actor": actor,
        }
        fingerprint = self._semantic_fingerprint("control.reset", reason, True)
        return self._create_control(self.reset_dir, "control.reset", envelope, fingerprint)

    def list_kill_files(self) -> list[Path]:
        return sorted(p for p in self.kill_dir.glob("*.json") if p.is_file())

    def list_reset_files(self) -> list[Path]:
        return sorted(p for p in self.reset_dir.glob("*.json") if p.is_file())

    def archive_kill(self, path: Path) -> Path:
        dest = self.kill_processed / path.name
        path.replace(dest)
        return dest

    def archive_reset(self, path: Path) -> Path:
        dest = self.reset_processed / path.name
        path.replace(dest)
        return dest


class ControlWatcher(threading.Thread):
    """Daemon thread that owns no DB connection: arms latch / queues resets from control files."""

    def __init__(self, paths: ControlPaths, gate: EmergencyGate, stop_event: threading.Event,
                 *, interval_ms: int = 20) -> None:
        super().__init__(name="control_watch", daemon=True)
        self.paths = paths
        self.gate = gate
        self.stop_event = stop_event
        # tick() calls poll_once() inline while the watcher thread may also be polling.
        # Serialize both callers so a name can never be marked "seen" before it is armed.
        self._poll_lock = threading.Lock()
        self.interval_s = max(0.001, interval_ms / 1000.0)
        self._seen_kills: set[str] = set()
        self._seen_resets: set[str] = set()
        self.errors: list[str] = []
        self.polls = 0

    def poll_once(self) -> None:
        with self._poll_lock:
            self.polls += 1
            for path in self.paths.list_kill_files():
                if path.name in self._seen_kills:
                    continue
                self._seen_kills.add(path.name)
                try:
                    req = read_json(path)
                    self.gate.arm_kill(req)
                except Exception as exc:
                    self.errors.append(f"kill {path.name}: {exc}")
            for path in self.paths.list_reset_files():
                if path.name in self._seen_resets:
                    continue
                self._seen_resets.add(path.name)
                try:
                    req = read_json(path)
                    self.gate.queue_reset(req)
                except Exception as exc:
                    self.errors.append(f"reset {path.name}: {exc}")

    def run(self) -> None:
        while not self.stop_event.is_set():
            self.poll_once()
            self.stop_event.wait(self.interval_s)


def _audit(con: sqlite3.Connection, event_type: str, request_id: str | None, payload: dict[str, Any],
           *, actor: str = "worker", created_at: str | None = None) -> None:
    con.execute(
        "INSERT INTO audit_log(event_type, actor, request_id, payload_json, created_at) VALUES (?,?,?,?,?)",
        (event_type, actor, request_id, json.dumps(payload, ensure_ascii=False, sort_keys=True), created_at or utc_now_iso()),
    )


def apply_kill(conn: sqlite3.Connection, gate: EmergencyGate, request: dict[str, Any], *,
               max_retries: int = 5, retry_base_ms: int = 50) -> dict[str, Any]:
    """Worker-side activation: write state active=1 and cancel PENDING orders in one transaction."""
    request_id = request["request_id"]
    reason = str(request.get("reason", ""))[:500]

    def op(con: sqlite3.Connection) -> dict[str, Any]:
        row = con.execute("SELECT * FROM kill_switch_state WHERE id=1").fetchone()
        now = utc_now_iso()
        if row["active"] == 1 and row["request_id"] == request_id:
            # Duplicate delivery of the same durable kill file (e.g. crash before archive).
            _audit(con, "KILL_REQUEST_DUPLICATE", request_id, {"generation": row["generation"], "reason": reason}, created_at=now)
            return {"active": True, "generation": row["generation"], "coalesced": True, "duplicate": True,
                    "cancelled_pending_orders": 0, "request_id": row["request_id"]}
        was_active = row["active"] == 1
        previous_generation = int(row["generation"])
        previous_request_id = row["request_id"]
        generation = int(row["generation"]) + 1
        con.execute(
            """UPDATE kill_switch_state
               SET active=1, generation=?, request_id=?, reason=?, activated_at=?, reset_at=NULL,
                   reset_reason=NULL, updated_at=? WHERE id=1""",
            (generation, request_id, reason, now, now),
        )
        cur = con.execute(
            "UPDATE orders SET status='CANCELLED', closed_at=?, reason='KILL_SWITCH_ACTIVE' WHERE status='PENDING'",
            (now,),
        )
        cancelled = int(cur.rowcount if cur.rowcount >= 0 else 0)
        cur_jobs = con.execute(
            "UPDATE jobs SET status='CANCELLED', result_json=?, updated_at=? WHERE status='PENDING'",
            (json.dumps({"error": "KILL_SWITCH_ACTIVE"}), now),
        )
        cancelled_jobs = int(cur_jobs.rowcount if cur_jobs.rowcount >= 0 else 0)
        if was_active:
            _audit(con, "KILL_SUPERSEDED", previous_request_id or request_id, {
                "previous_generation": previous_generation, "previous_request_id": previous_request_id,
                "new_generation": generation, "new_request_id": request_id, "reason": reason,
            }, created_at=now)
        _audit(con, "KILL_ACTIVATED", request_id, {
            "generation": generation, "reason": reason, "requested_at": request.get("requested_at"),
            "cancelled_pending_orders": cancelled, "cancelled_pending_jobs": cancelled_jobs,
            "superseded_active_kill": was_active, "previous_request_id": previous_request_id,
        }, created_at=now)
        return {"active": True, "generation": generation, "coalesced": False,
                "cancelled_pending_orders": cancelled, "cancelled_pending_jobs": cancelled_jobs,
                "request_id": request_id, "activated_at": now, "superseded": was_active,
                "previous_request_id": previous_request_id, "previous_generation": previous_generation}

    # Lock order: SQLite BEGIN IMMEDIATE (BUSY waits outside gate.mu) -> gate.mu.
    # The gate covers the state update + audit + COMMIT; the latch is restored before
    # releasing gate.mu, so a concurrent order can never observe inactive DB with no latch.
    return write_transaction(
        conn,
        op,
        max_retries=max_retries,
        retry_base_ms=retry_base_ms,
        gate_mu=gate.mu,
        after_commit=lambda result: gate.mark_kill_persisted(result.get("request_id") or request_id),
    )


def apply_reset(conn: sqlite3.Connection, gate: EmergencyGate, request: dict[str, Any], *,
                max_retries: int = 5, retry_base_ms: int = 50,
                pending_kill_check: Callable[[], bool] | None = None) -> dict[str, Any]:
    """Clear only the exact kill generation/request targeted by this reset.

    A newer kill always increments generation and replaces request_id, so an older reset
    can never release it. Stale resets are durably audited and leave the latch armed.
    A no-op reset (already inactive) never releases the latch; only a committed reset
    of the currently active kill may release it, under the gate mutex, and only if no
    new kill is pending.
    """
    if request.get("confirm") is not True:
        raise ValueError("reset rejected: confirm=true is required")
    reason = request.get("reason")
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError("reset rejected: reason is required")
    request_id = request["request_id"]
    target_generation = request.get("target_generation")
    target_kill_request_id = request.get("target_kill_request_id")
    target_valid = (
        "target_generation" in request
        and "target_kill_request_id" in request
        and not isinstance(target_generation, bool)
        and isinstance(target_generation, int)
        and target_generation >= 0
        and (target_kill_request_id is None or isinstance(target_kill_request_id, str))
    )
    if not target_valid:
        now = utc_now_iso()

        def audit_invalid(con: sqlite3.Connection) -> None:
            _audit(con, "KILL_RESET_REJECTED", request_id, {
                "error": "RESET_TARGET_REQUIRED", "confirm": True,
                "target_generation": target_generation, "target_kill_request_id": target_kill_request_id,
            }, created_at=now)

        # Audit-only path: never hold gate.mu while waiting for the SQLite write lock.
        try:
            write_transaction(conn, audit_invalid, max_retries=max_retries, retry_base_ms=retry_base_ms)
        except Exception:
            pass
        raise ValueError("reset rejected: target_generation and target_kill_request_id are required")

    def op(con: sqlite3.Connection) -> dict[str, Any]:
        row = con.execute("SELECT * FROM kill_switch_state WHERE id=1").fetchone()
        now = utc_now_iso()
        if row["active"] == 0:
            _audit(con, "KILL_RESET_NOOP", request_id, {
                "generation": row["generation"], "current_request_id": row["request_id"],
                "target_generation": target_generation, "target_kill_request_id": target_kill_request_id,
            }, created_at=now)
            return {"active": False, "generation": row["generation"], "already_inactive": True,
                    "stale": False, "reset_applied": False, "request_id": request_id,
                    "current_request_id": row["request_id"]}
        stale_reason: str | None = None
        if gate.has_pending_kills() or (pending_kill_check is not None and pending_kill_check()):
            stale_reason = "NEW_KILL_PENDING"
        elif int(row["generation"]) != target_generation or row["request_id"] != target_kill_request_id:
            stale_reason = "TARGET_MISMATCH"
        if stale_reason is not None:
            _audit(con, "KILL_RESET_STALE", request_id, {
                "error": "RESET_TARGET_STALE", "stale_reason": stale_reason,
                "target_generation": target_generation, "target_kill_request_id": target_kill_request_id,
                "current_generation": row["generation"], "current_request_id": row["request_id"],
                "active": bool(row["active"]), "reason": reason.strip()[:500],
            }, created_at=now)
            return {"active": bool(row["active"]), "generation": int(row["generation"]), "stale": True,
                    "error": "RESET_TARGET_STALE", "stale_reason": stale_reason, "reset_applied": False,
                    "request_id": request_id, "current_request_id": row["request_id"],
                    "target_generation": target_generation, "target_kill_request_id": target_kill_request_id}
        cur = con.execute(
            """UPDATE kill_switch_state SET active=0, reset_at=?, reset_reason=?, updated_at=?
               WHERE id=1 AND active=1 AND generation=? AND request_id=?""",
            (now, reason.strip()[:500], now, target_generation, target_kill_request_id),
        )
        if cur.rowcount != 1:
            _audit(con, "KILL_RESET_STALE", request_id, {
                "error": "RESET_TARGET_STALE", "stale_reason": "CAS_MISMATCH",
                "target_generation": target_generation, "target_kill_request_id": target_kill_request_id,
                "current_generation": row["generation"], "current_request_id": row["request_id"],
            }, created_at=now)
            return {"active": bool(row["active"]), "generation": int(row["generation"]), "stale": True,
                    "error": "RESET_TARGET_STALE", "stale_reason": "CAS_MISMATCH", "reset_applied": False,
                    "request_id": request_id, "current_request_id": row["request_id"]}
        _audit(con, "KILL_RESET", request_id, {
            "generation": row["generation"], "confirm": True, "reason": reason.strip()[:500],
            "target_generation": target_generation, "target_kill_request_id": target_kill_request_id,
        }, created_at=now)
        return {"active": False, "generation": row["generation"], "already_inactive": False,
                "stale": False, "reset_applied": True, "request_id": request_id, "reset_at": now,
                "target_generation": target_generation, "target_kill_request_id": target_kill_request_id}

    def after_commit(result: dict[str, Any]) -> None:
        released = False
        if result.get("reset_applied") is True:
            released = gate.release_latch_after_reset(
                target_kill_request_id=target_kill_request_id,
                pending_kill_check=pending_kill_check,
            )
        result["latch_released"] = released

    # Lock order: SQLite BEGIN IMMEDIATE (BUSY waits outside gate.mu) -> gate.mu.
    # op checks pending kills/new generation under gate.mu; the conditional release
    # runs in after_commit while gate.mu is still held. A no-op/stale reset never
    # releases the latch, even when the DB is already inactive.
    return write_transaction(
        conn,
        op,
        max_retries=max_retries,
        retry_base_ms=retry_base_ms,
        gate_mu=gate.mu,
        after_commit=after_commit,
    )


def request_status(conn_ro: sqlite3.Connection, paths: ControlPaths, request_id: str) -> dict[str, Any] | None:
    """Unified status for normal commands and control-plane requests (read-only connection)."""
    row = conn_ro.execute("SELECT * FROM command_log WHERE request_id=?", (request_id,)).fetchone()
    alias_of: str | None = None
    if row is None:
        alias = conn_ro.execute("SELECT primary_request_id FROM request_aliases WHERE request_id=?", (request_id,)).fetchone()
        if alias is not None:
            alias_of = str(alias["primary_request_id"])
            row = conn_ro.execute("SELECT * FROM command_log WHERE request_id=?", (alias_of,)).fetchone()
    if row is not None:
        status_map = {"APPLIED": "done", "FAILED": "failed", "REJECTED": "rejected", "ACCEPTED": "accepted"}
        out: dict[str, Any] = {"request_id": request_id, "kind": row["kind"], "status": status_map[row["status"]],
                               "attempts": row["attempts"], "error": row["error"]}
        if alias_of is not None:
            out["alias_of"] = alias_of
        if row["result_json"]:
            try:
                out["result"] = json.loads(row["result_json"])
            except json.JSONDecodeError:
                out["result"] = row["result_json"]
        return out
    conflict = conn_ro.execute("SELECT * FROM command_conflicts WHERE request_id=?", (request_id,)).fetchone()
    if conflict is not None:
        return {"request_id": request_id, "kind": conflict["kind"], "status": "rejected",
                "error": conflict["error"], "attempts": 0,
                "result": {"error": conflict["error"], "existing_request_id": conflict["existing_request_id"]}}
    for path in (paths.kill_dir / f"{request_id}.json", paths.kill_processed / f"{request_id}.json"):
        if path.exists():
            try:
                req = read_json(path)
            except Exception:
                req = {}
            audit = conn_ro.execute(
                "SELECT * FROM audit_log WHERE request_id=? AND event_type='KILL_ACTIVATED' ORDER BY id DESC LIMIT 1",
                (request_id,),
            ).fetchone()
            state = read_kill_status(conn_ro)
            if audit is not None:
                active_for_this = state["active"] and state["request_id"] == request_id
                try:
                    detail = json.loads(audit["payload_json"] or "{}")
                except json.JSONDecodeError:
                    detail = {}
                return {"request_id": request_id, "kind": "control.kill", "status": "active" if active_for_this else "reset",
                        "result": {"generation": state["generation"], "active": state["active"], "activated_at": state["activated_at"],
                                   "reset_at": state["reset_at"], "reset_reason": state["reset_reason"],
                                   "cancelled_pending_orders": detail.get("cancelled_pending_orders"),
                                   "cancelled_pending_jobs": detail.get("cancelled_pending_jobs")}}
            return {"request_id": request_id, "kind": "control.kill", "status": "accepted",
                    "reason": req.get("reason") if isinstance(req, dict) else None}
    for path in (paths.reset_dir / f"{request_id}.json", paths.reset_processed / f"{request_id}.json"):
        if path.exists():
            audit_rows = conn_ro.execute(
                """SELECT * FROM audit_log WHERE request_id=? AND event_type IN
                   ('KILL_RESET', 'KILL_RESET_STALE', 'KILL_RESET_REJECTED', 'KILL_RESET_NOOP')
                   ORDER BY id DESC LIMIT 1""",
                (request_id,),
            ).fetchone()
            state = read_kill_status(conn_ro)
            result: dict[str, Any] = {"active": state["active"], "generation": state["generation"],
                                      "request_id": state["request_id"], "reset_at": state["reset_at"]}
            if audit_rows is None:
                return {"request_id": request_id, "kind": "control.reset", "status": "accepted", "result": result}
            event = str(audit_rows["event_type"])
            try:
                detail = json.loads(audit_rows["payload_json"] or "{}")
            except json.JSONDecodeError:
                detail = {}
            if event in {"KILL_RESET_STALE", "KILL_RESET_REJECTED"}:
                result.update(detail)
                return {"request_id": request_id, "kind": "control.reset", "status": "rejected",
                        "error": detail.get("error", "RESET_TARGET_STALE"), "result": result}
            result.update(detail)
            return {"request_id": request_id, "kind": "control.reset", "status": "done", "result": result}
    return None
