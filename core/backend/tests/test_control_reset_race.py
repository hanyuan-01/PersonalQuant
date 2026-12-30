"""Reset must target one exact kill generation; newer kills and concurrent resets are safe."""

from __future__ import annotations

import io
import json
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from conftest import submit, wait_until
from conftest import test_settings as make_settings
from personal_quant.api import create_app
from personal_quant.commands import CommandConflict
from personal_quant.config import Settings
from personal_quant.control import (
    ControlPaths,
    EmergencyGate,
    apply_kill,
    apply_reset,
    read_kill_status,
)
from personal_quant.db import connect_rw, init_schema
from personal_quant.worker import Worker


def _read(settings: Settings, sql: str, params: tuple[object, ...] = ()) -> list[sqlite3.Row]:
    con = sqlite3.connect(settings.db_path)
    con.row_factory = sqlite3.Row
    try:
        return con.execute(sql, params).fetchall()
    finally:
        con.close()


def _kill(client: TestClient, rid: str, reason: str = "emergency") -> dict[str, Any]:
    r = client.post("/api/v1/control/kill-switch", json={"reason": reason, "request_id": rid})
    assert r.status_code == 202, r.text
    return r.json()


def _reset(client: TestClient, rid: str, reason: str = "manual resume") -> dict[str, Any]:
    r = client.post(
        "/api/v1/control/kill-switch/reset",
        json={"reason": reason, "confirm": True, "request_id": rid},
        headers={"Idempotency-Key": f"idem-{rid}"},
    )
    assert r.status_code == 202, r.text
    return r.json()


def _order_payload(client_order_id: str) -> dict[str, object]:
    return {
        "client_order_id": client_order_id,
        "symbol": "600000",
        "side": "BUY",
        "quantity": 100,
        "limit_price_cents": 1000,
    }


def test_reset_is_bound_to_exact_kill_generation(worker: Worker, client: TestClient, settings: Settings) -> None:
    _kill(client, "kill-exact")
    worker.tick()
    assert worker.gate.is_latched() is True
    state = client.get("/api/v1/control/kill-switch/status").json()
    assert state["active"] is True and state["generation"] == 1 and state["request_id"] == "kill-exact"

    accepted = _reset(client, "reset-exact")
    assert accepted["target_generation"] == 1
    assert accepted["target_kill_request_id"] == "kill-exact"
    reset_file = json.loads((worker.paths.reset_dir / "reset-exact.json").read_text(encoding="utf-8"))
    assert reset_file["target_generation"] == 1
    assert reset_file["target_kill_request_id"] == "kill-exact"

    worker.tick()
    assert worker.gate.is_latched() is False
    state = client.get("/api/v1/control/kill-switch/status").json()
    assert state["active"] is False and state["generation"] == 1
    assert state["request_id"] == "kill-exact" and state["reset_reason"] == "manual resume"
    audits = _read(settings, "SELECT * FROM audit_log WHERE event_type='KILL_RESET' AND request_id='reset-exact'")
    assert len(audits) == 1
    detail = json.loads(audits[0]["payload_json"])
    assert detail["target_generation"] == 1 and detail["target_kill_request_id"] == "kill-exact"
    assert client.get("/api/v1/commands/reset-exact").json()["status"] == "done"


def test_newer_kill_wins_and_stale_reset_is_rejected_with_audit(
    worker: Worker, client: TestClient, settings: Settings
) -> None:
    _kill(client, "kill-old")
    worker.tick()
    old_reset = _reset(client, "reset-old")
    assert old_reset["target_generation"] == 1 and old_reset["target_kill_request_id"] == "kill-old"

    # Both the old reset and the new emergency kill are durable before the worker polls.
    _kill(client, "kill-new", "second emergency")
    worker.tick()

    state = client.get("/api/v1/control/kill-switch/status").json()
    assert state["active"] is True
    assert state["generation"] == 2 and state["request_id"] == "kill-new"
    status = client.get("/api/v1/commands/reset-old").json()
    assert status["status"] == "rejected" and status["error"] == "RESET_TARGET_STALE"
    assert status["result"]["stale_reason"] == "TARGET_MISMATCH"
    assert status["result"]["target_generation"] == 1
    assert status["result"]["target_kill_request_id"] == "kill-old"
    assert status["result"]["current_generation"] == 2
    assert status["result"]["current_request_id"] == "kill-new"

    stale = _read(settings, "SELECT * FROM audit_log WHERE event_type='KILL_RESET_STALE' AND request_id='reset-old'")
    assert len(stale) == 1
    payload = json.loads(stale[0]["payload_json"])
    assert payload["error"] == "RESET_TARGET_STALE" and payload["stale_reason"] == "TARGET_MISMATCH"
    assert payload["target_generation"] == 1 and payload["target_kill_request_id"] == "kill-old"
    assert payload["current_generation"] == 2 and payload["current_request_id"] == "kill-new"
    assert _read(settings, "SELECT * FROM audit_log WHERE event_type='KILL_RESET' AND request_id='reset-old'") == []

    new_reset = _reset(client, "reset-new")
    assert new_reset["target_generation"] == 2 and new_reset["target_kill_request_id"] == "kill-new"
    worker.tick()
    state = client.get("/api/v1/control/kill-switch/status").json()
    assert state["active"] is False and state["generation"] == 2


def test_restart_keeps_newer_kill_over_persisted_old_reset(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    client = TestClient(create_app(settings))
    first = Worker(settings, log_stream=io.StringIO()).start()
    try:
        _kill(client, "kill-before-crash")
        first.tick()
        _reset(client, "reset-before-crash")
        _kill(client, "kill-during-crash", "new kill persisted before crash")
        # Shut down without processing the pending reset or the newer kill.
    finally:
        first.shutdown()

    second = Worker(settings, log_stream=io.StringIO()).start()
    try:
        assert second.gate.is_latched() is True
        state = read_kill_status(second.con)
        assert state["active"] is True
        assert state["generation"] == 2 and state["request_id"] == "kill-during-crash"
        status = client.get("/api/v1/commands/reset-before-crash").json()
        assert status["status"] == "rejected" and status["error"] == "RESET_TARGET_STALE"
        assert status["result"]["stale_reason"] == "TARGET_MISMATCH"
        stale = _read(
            settings,
            "SELECT * FROM audit_log WHERE event_type='KILL_RESET_STALE' AND request_id='reset-before-crash'",
        )
        assert len(stale) == 1
        detail = json.loads(stale[0]["payload_json"])
        assert detail["current_generation"] == 2 and detail["current_request_id"] == "kill-during-crash"
        second.tick()
        assert read_kill_status(second.con)["active"] is True

        _reset(client, "reset-after-restart")
        second.tick()
        assert second.gate.is_latched() is False
        assert read_kill_status(second.con)["active"] is False
    finally:
        second.shutdown()


def test_concurrent_new_kill_and_old_reset_final_state_is_new_kill_active(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    worker = Worker(settings, log_stream=io.StringIO()).start()
    try:
        gate = EmergencyGate()
        con = connect_rw(settings.db_path)
        try:
            apply_kill(con, gate, {"request_id": "kill-base", "reason": "base"})
        finally:
            con.close()
        worker.gate = gate

        barrier = threading.Barrier(2)
        reset_request = {
            "request_id": "reset-race",
            "reason": "old reset",
            "confirm": True,
            "target_generation": 1,
            "target_kill_request_id": "kill-base",
        }
        kill_request = {"request_id": "kill-race", "reason": "new emergency"}

        def run_kill() -> dict[str, Any]:
            conn = connect_rw(settings.db_path)
            try:
                barrier.wait(timeout=5)
                return apply_kill(conn, gate, kill_request, max_retries=30, retry_base_ms=10)
            finally:
                conn.close()

        def run_reset() -> dict[str, Any]:
            conn = connect_rw(settings.db_path)
            try:
                barrier.wait(timeout=5)
                return apply_reset(conn, gate, reset_request, max_retries=30, retry_base_ms=10)
            finally:
                conn.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            kill_future = pool.submit(run_kill)
            reset_future = pool.submit(run_reset)
            kill_result = kill_future.result(timeout=15)
            reset_result = reset_future.result(timeout=15)

        assert kill_result["generation"] == 2 and kill_result["active"] is True
        final_con = connect_rw(settings.db_path)
        try:
            state = read_kill_status(final_con)
        finally:
            final_con.close()
        assert state["active"] is True and state["generation"] == 2
        assert state["request_id"] == "kill-race"
        assert gate.is_latched() is True
        if reset_result.get("stale"):
            assert reset_result["stale_reason"] == "TARGET_MISMATCH"
            stale = _read(settings, "SELECT * FROM audit_log WHERE event_type='KILL_RESET_STALE' AND request_id='reset-race'")
            assert len(stale) == 1
        else:
            # The reset was serialized before the new kill: it may release the old kill, but
            # the new kill must still be the final active generation.
            assert reset_result["active"] is False and reset_result["generation"] == 1
            assert _read(settings, "SELECT * FROM audit_log WHERE event_type='KILL_RESET' AND request_id='reset-race'")
    finally:
        worker.shutdown()


def test_concurrent_duplicate_reset_requests_are_deduplicated(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    client = TestClient(create_app(settings))
    worker = Worker(settings, log_stream=io.StringIO()).start()
    try:
        _kill(client, "kill-dup-reset")
        worker.tick()
        paths = ControlPaths(settings.runtime_dir)
        workers = 8
        barrier = threading.Barrier(workers)

        def submit(index: int) -> tuple[str, str, str | None]:
            barrier.wait(timeout=10)
            try:
                paths.submit_reset(
                    reason="same resume",
                    confirm=True,
                    request_id=f"dup-reset-{index}",
                    idempotency_key="same-reset-idem",
                    target_generation=1,
                    target_kill_request_id="kill-dup-reset",
                )
                return ("ok", f"dup-reset-{index}", None)
            except CommandConflict as exc:
                return (exc.code, f"dup-reset-{index}", exc.existing_request_id)

        with ThreadPoolExecutor(max_workers=workers) as pool:
            outcomes = list(pool.map(submit, range(workers)))

        winners = [o for o in outcomes if o[0] == "ok"]
        assert len(winners) == 1, outcomes
        winning_rid = winners[0][1]
        assert all(o[0] == "DUPLICATE_CONTROL_REQUEST" for o in outcomes if o[0] != "ok")
        assert all(o[2] == winning_rid for o in outcomes if o[0] != "ok")
        assert [p.name for p in paths.list_reset_files()] == [f"{winning_rid}.json"]

        # The same request id/body is idempotent at the API as well.
        replay = client.post(
            "/api/v1/control/kill-switch/reset",
            json={"reason": "same resume", "confirm": True, "request_id": winning_rid},
            headers={"Idempotency-Key": "same-reset-idem"},
        )
        assert replay.status_code == 202, replay.text
        assert replay.json()["deduplicated"] is True
        assert replay.json()["request_id"] == winning_rid
        assert len(paths.list_reset_files()) == 1

        worker.tick()
        state = client.get("/api/v1/control/kill-switch/status").json()
        assert state["active"] is False and state["generation"] == 1
        resets = _read(settings, "SELECT * FROM audit_log WHERE event_type='KILL_RESET'")
        assert len(resets) == 1 and resets[0]["request_id"] == winning_rid
    finally:
        worker.shutdown()


def test_concurrent_distinct_resets_apply_once_and_rest_are_noop(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    client = TestClient(create_app(settings))
    worker = Worker(settings, log_stream=io.StringIO()).start()
    try:
        _kill(client, "kill-many-resets")
        worker.tick()
        paths = ControlPaths(settings.runtime_dir)

        def submit(index: int) -> str:
            path = paths.submit_reset(
                reason=f"resume-{index}",
                confirm=True,
                request_id=f"many-reset-{index}",
                idempotency_key=f"many-reset-idem-{index}",
                target_generation=1,
                target_kill_request_id="kill-many-resets",
            )
            return path.stem

        with ThreadPoolExecutor(max_workers=4) as pool:
            ids = list(pool.map(submit, range(4)))
        assert sorted(ids) == [f"many-reset-{i}" for i in range(4)]
        assert len(paths.list_reset_files()) == 4

        worker.tick()
        state = client.get("/api/v1/control/kill-switch/status").json()
        assert state["active"] is False and state["generation"] == 1
        applied = _read(settings, "SELECT * FROM audit_log WHERE event_type='KILL_RESET'")
        noops = _read(settings, "SELECT * FROM audit_log WHERE event_type='KILL_RESET_NOOP'")
        stale = _read(settings, "SELECT * FROM audit_log WHERE event_type='KILL_RESET_STALE'")
        assert len(applied) == 1 and len(noops) == 3 and stale == []
        for rid in ids:
            status = client.get(f"/api/v1/commands/{rid}").json()
            assert status["status"] == "done", status
    finally:
        worker.shutdown()


def test_reset_missing_or_wrong_target_is_rejected_and_audited(
    worker: Worker, client: TestClient, settings: Settings
) -> None:
    _kill(client, "kill-target")
    worker.tick()
    paths = ControlPaths(settings.runtime_dir)

    forged = {
        "schema_version": 1,
        "request_id": "reset-forged",
        "idempotency_key": "forged-idem",
        "reason": "tampered",
        "confirm": True,
        "requested_at": "2026-01-01T00:00:00Z",
        "actor": "test",
    }
    (paths.reset_dir / "reset-forged.json").write_text(json.dumps(forged), encoding="utf-8")
    worker.tick()
    assert read_kill_status(worker.con)["active"] is True
    rejected = client.get("/api/v1/commands/reset-forged").json()
    assert rejected["status"] == "rejected" and rejected["error"] == "RESET_TARGET_REQUIRED"
    audit = _read(settings, "SELECT * FROM audit_log WHERE event_type='KILL_RESET_REJECTED' AND request_id='reset-forged'")
    assert len(audit) == 1

    paths.submit_reset(
        reason="wrong kill id",
        confirm=True,
        request_id="reset-wrong-id",
        idempotency_key="wrong-id-idem",
        target_generation=1,
        target_kill_request_id="some-other-kill",
    )
    paths.submit_reset(
        reason="wrong generation",
        confirm=True,
        request_id="reset-wrong-gen",
        idempotency_key="wrong-gen-idem",
        target_generation=0,
        target_kill_request_id="kill-target",
    )
    worker.tick()
    state = read_kill_status(worker.con)
    assert state["active"] is True and state["generation"] == 1 and state["request_id"] == "kill-target"
    for rid in ("reset-wrong-id", "reset-wrong-gen"):
        status = client.get(f"/api/v1/commands/{rid}").json()
        assert status["status"] == "rejected" and status["error"] == "RESET_TARGET_STALE", status
        stale = _read(settings, "SELECT * FROM audit_log WHERE event_type='KILL_RESET_STALE' AND request_id=?", (rid,))
        assert len(stale) == 1
        detail = json.loads(stale[0]["payload_json"])
        assert detail["stale_reason"] == "TARGET_MISMATCH"
        assert detail["current_generation"] == 1 and detail["current_request_id"] == "kill-target"

    _reset(client, "reset-valid-after-rejections")
    worker.tick()
    state = read_kill_status(worker.con)
    assert state["active"] is False and state["generation"] == 1


def test_noop_reset_does_not_release_latch_while_new_kill_is_pending(tmp_path: Path) -> None:
    """An already-inactive no-op must not clear the latch of an armed newer kill."""
    settings = make_settings(tmp_path)
    con = connect_rw(settings.db_path)
    try:
        init_schema(con)
        gate = EmergencyGate()
        apply_kill(con, gate, {"request_id": "noop-kill-old", "reason": "base emergency"})
        old_reset = {
            "request_id": "noop-reset-old",
            "reason": "old resume",
            "confirm": True,
            "target_generation": 1,
            "target_kill_request_id": "noop-kill-old",
        }
        first = apply_reset(con, gate, old_reset)
        assert first["reset_applied"] is True and first["latch_released"] is True
        assert gate.is_latched() is False

        # New kill is locked in memory by the watcher, but not yet persisted.
        gate.arm_kill({"request_id": "noop-kill-new", "reason": "new emergency"})
        assert gate.is_latched() is True and gate.has_pending_kills() is True
        noop = apply_reset(con, gate, old_reset)
        assert noop["already_inactive"] is True
        assert noop["reset_applied"] is False and noop["latch_released"] is False
        assert gate.is_latched() is True
        assert gate.has_pending_kills() is True
        state = read_kill_status(con)
        assert state["active"] is False and state["generation"] == 1
        assert _read(
            settings, "SELECT * FROM audit_log WHERE event_type='KILL_RESET_NOOP' AND request_id='noop-reset-old'"
        )

        persisted = apply_kill(con, gate, {"request_id": "noop-kill-new", "reason": "new emergency"})
        assert persisted["active"] is True and persisted["generation"] == 2
        assert gate.is_latched() is True and gate.has_pending_kills() is False
        assert read_kill_status(con)["request_id"] == "noop-kill-new"

        new_reset = {
            "request_id": "noop-reset-new",
            "reason": "resume new emergency",
            "confirm": True,
            "target_generation": 2,
            "target_kill_request_id": "noop-kill-new",
        }
        final = apply_reset(con, gate, new_reset)
        assert final["reset_applied"] is True and final["latch_released"] is True
        assert gate.is_latched() is False
        assert read_kill_status(con)["active"] is False
    finally:
        con.close()


def test_active_reset_stays_stale_while_new_kill_is_in_flight(tmp_path: Path) -> None:
    """A kill remains pending after the worker snapshots it, until DB after-commit."""
    settings = make_settings(tmp_path)
    con = connect_rw(settings.db_path)
    try:
        init_schema(con)
        gate = EmergencyGate()
        apply_kill(con, gate, {"request_id": "inflight-kill-old", "reason": "base emergency"})
        gate.arm_kill({"request_id": "inflight-kill-new", "reason": "new emergency"})
        in_flight = gate.pending_kills_snapshot()
        assert [req["request_id"] for req in in_flight] == ["inflight-kill-new"]
        assert gate.has_pending_kills() is True

        stale = apply_reset(con, gate, {
            "request_id": "inflight-reset-old",
            "reason": "old resume while new kill is in flight",
            "confirm": True,
            "target_generation": 1,
            "target_kill_request_id": "inflight-kill-old",
        })
        assert stale["stale"] is True and stale["stale_reason"] == "NEW_KILL_PENDING"
        assert stale["reset_applied"] is False and stale["latch_released"] is False
        assert gate.is_latched() is True and gate.has_pending_kills() is True
        state = read_kill_status(con)
        assert state["active"] is True and state["generation"] == 1
        assert _read(
            settings,
            "SELECT * FROM audit_log WHERE event_type='KILL_RESET_STALE' AND request_id='inflight-reset-old'",
        )

        # Only after the in-flight kill commits may the gate stop tracking it as pending.
        result = apply_kill(con, gate, in_flight[0])
        assert result["generation"] == 2 and result["active"] is True
        assert gate.is_latched() is True and gate.has_pending_kills() is False
        assert read_kill_status(con)["request_id"] == "inflight-kill-new"
    finally:
        con.close()


def test_multiple_armed_kills_clear_pending_only_after_each_is_persisted(tmp_path: Path) -> None:
    """Draining the snapshot must not leave a successfully persisted kill stuck as pending."""
    settings = make_settings(tmp_path)
    client = TestClient(create_app(settings))
    worker = Worker(settings, log_stream=io.StringIO()).start()
    try:
        _kill(client, "multi-kill-1")
        _kill(client, "multi-kill-2", "second emergency")
        wait_until(lambda: len(worker.gate.pending_kills_snapshot()) == 2, timeout=10)
        assert worker.gate.is_latched() is True

        worker.tick()
        state = read_kill_status(worker.con)
        assert state["active"] is True and state["generation"] == 2
        assert state["request_id"] == "multi-kill-2"
        assert worker.gate.is_latched() is True
        assert worker.gate.has_pending_kills() is False
        assert worker.gate.pending_kills_snapshot() == []

        _reset(client, "multi-reset")
        worker.tick()
        state = read_kill_status(worker.con)
        assert state["active"] is False and state["generation"] == 2
        assert worker.gate.is_latched() is False
        assert worker.gate.has_pending_kills() is False
        assert _read(
            settings, "SELECT * FROM audit_log WHERE event_type='KILL_RESET' AND request_id='multi-reset'"
        )
    finally:
        worker.shutdown()


def test_real_worker_new_kill_during_noop_reset_blocks_fill(tmp_path: Path) -> None:
    """Real Worker + watcher: a newer latched kill survives an old no-op reset.

    The worker is paused after it has selected the old reset but before apply_reset.
    The watcher arms the new kill while it is still unpersisted; the same worker tick
    then runs the queued order before the next control-plane drain.
    """
    settings = make_settings(tmp_path)
    client = TestClient(create_app(settings))
    worker = Worker(settings, log_stream=io.StringIO()).start()
    entered = threading.Event()
    release = threading.Event()
    tick_thread: threading.Thread | None = None

    def pause_before_old_reset(boundary: str) -> None:
        if boundary == "before_reset_apply":
            entered.set()
            assert release.wait(timeout=10), "test did not release the paused old reset"

    try:
        _kill(client, "live-kill-old")
        worker.tick()
        _reset(client, "live-reset-first")
        worker.tick()
        assert read_kill_status(worker.con)["active"] is False
        assert worker.gate.is_latched() is False

        # Issued against the now-inactive generation: this becomes a NOOP when applied.
        _reset(client, "live-reset-noop")
        worker.fault_hook = pause_before_old_reset
        tick_thread = threading.Thread(target=worker.tick, daemon=True)
        tick_thread.start()
        assert entered.wait(timeout=10), "worker never paused before the old reset"

        # The old reset is in progress; a new emergency kill is accepted and latched
        # by the real watcher thread, but its state has not been persisted yet.
        _kill(client, "live-kill-new", "new emergency during old reset")
        wait_until(lambda: worker.gate.is_latched(), timeout=10)
        state_while_paused = read_kill_status(worker.con)
        assert state_while_paused["active"] is False and state_while_paused["generation"] == 1
        assert worker.gate.has_pending_kills() is True

        # Queue a real order while the gate holds the newer kill.
        submit(
            client,
            "paper.order.submit",
            _order_payload("live-race-client"),
            request_id="live-race-order",
            idempotency_key="live-race-order-idem",
        )
        release.set()
        tick_thread.join(timeout=10)
        assert not tick_thread.is_alive(), "paused worker tick did not finish"

        # The NOOP reset must leave the newer kill latched; the very next business
        # command in that tick is rejected (no fill, debit, trade or position).
        assert worker.gate.is_latched() is True
        assert worker.gate.has_pending_kills() is True
        state_before_kill_commit = read_kill_status(worker.con)
        assert state_before_kill_commit["active"] is False and state_before_kill_commit["generation"] == 1
        blocked = client.get("/api/v1/commands/live-race-order").json()
        assert blocked["status"] == "rejected", blocked
        assert blocked["error"] == "KILL_SWITCH_ACTIVE"
        for table in ("orders", "trades", "risk_decisions", "cash_ledger", "positions"):
            assert _read(settings, f"SELECT * FROM {table}") == [], table
        initial_cash = int(_read(settings, "SELECT * FROM accounts WHERE id='paper-default'")[0]["cash_cents"])
        acct = client.get("/api/v1/paper/accounts/paper-default").json()
        assert acct["cash_cents"] == initial_cash and acct["positions"] == []

        # The next worker tick persists the new kill. The already-rejected order
        # stays rejected and no business mutation exists.
        worker.tick()
        state = read_kill_status(worker.con)
        assert state["active"] is True and state["generation"] == 2
        assert state["request_id"] == "live-kill-new"
        assert worker.gate.is_latched() is True and worker.gate.has_pending_kills() is False
        assert client.get("/api/v1/control/kill-switch/status").json()["active"] is True

        submit(
            client,
            "paper.order.submit",
            _order_payload("live-after-kill-client"),
            request_id="live-after-kill-order",
            idempotency_key="live-after-kill-order-idem",
        )
        worker.tick()
        after_kill = client.get("/api/v1/commands/live-after-kill-order").json()
        assert after_kill["status"] == "rejected" and after_kill["error"] == "KILL_SWITCH_ACTIVE"
        for table in ("orders", "trades", "risk_decisions", "cash_ledger", "positions"):
            assert _read(settings, f"SELECT * FROM {table}") == [], table
        account = _read(settings, "SELECT * FROM accounts WHERE id='paper-default'")[0]
        assert int(account["cash_cents"]) == int(account["initial_cash_cents"])
        assert _read(
            settings, "SELECT * FROM audit_log WHERE event_type='COMMAND_REJECTED' AND request_id='live-race-order'"
        )
        assert _read(
            settings, "SELECT * FROM audit_log WHERE event_type='KILL_RESET_NOOP' AND request_id='live-reset-noop'"
        )
        assert _read(
            settings, "SELECT * FROM audit_log WHERE event_type='KILL_RESET' AND request_id='live-reset-noop'"
        ) == []
        assert _read(
            settings, "SELECT * FROM audit_log WHERE event_type='KILL_ACTIVATED' AND request_id='live-kill-new'"
        )
    finally:
        release.set()
        worker.fault_hook = None
        if tick_thread is not None:
            tick_thread.join(timeout=10)
        worker.shutdown()


def test_restart_keeps_new_kill_over_pending_noop_reset_and_manual_reset_recovers(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    client = TestClient(create_app(settings))
    first = Worker(settings, log_stream=io.StringIO()).start()
    try:
        _kill(client, "restart-kill-old")
        first.tick()
        _reset(client, "restart-reset-first")
        first.tick()
        assert read_kill_status(first.con)["active"] is False
        assert first.gate.is_latched() is False

        # Both durable control files exist while the DB is inactive; crash before
        # the worker processes either the old NOOP reset or the new kill.
        _reset(client, "restart-reset-noop-old")
        _kill(client, "restart-kill-new", "new emergency before restart")
        wait_until(lambda: first.gate.has_pending_kills(), timeout=10)
        assert read_kill_status(first.con)["active"] is False
    finally:
        first.shutdown()

    # Restart recovers the new kill first. The old reset is stale and cannot release
    # the restored latch, and trading remains rejected.
    second = Worker(settings, log_stream=io.StringIO()).start()
    try:
        state = read_kill_status(second.con)
        assert state["active"] is True and state["generation"] == 2
        assert state["request_id"] == "restart-kill-new"
        assert second.gate.is_latched() is True and second.gate.has_pending_kills() is False
        old_status = client.get("/api/v1/commands/restart-reset-noop-old").json()
        assert old_status["status"] == "rejected" and old_status["error"] == "RESET_TARGET_STALE", old_status
        assert old_status["result"]["stale_reason"] == "TARGET_MISMATCH"
        assert old_status["result"]["target_generation"] == 1
        assert old_status["result"]["target_kill_request_id"] == "restart-kill-old"
        assert old_status["result"]["current_generation"] == 2
        assert old_status["result"]["current_request_id"] == "restart-kill-new"
        assert _read(
            settings,
            "SELECT * FROM audit_log WHERE event_type='KILL_RESET_STALE' AND request_id='restart-reset-noop-old'",
        )

        submit(
            client,
            "paper.order.submit",
            _order_payload("restart-blocked-client"),
            request_id="restart-blocked-order",
            idempotency_key="restart-blocked-order-idem",
        )
        second.tick()
        blocked = client.get("/api/v1/commands/restart-blocked-order").json()
        assert blocked["status"] == "rejected" and blocked["error"] == "KILL_SWITCH_ACTIVE", blocked
        for table in ("orders", "trades", "risk_decisions", "cash_ledger", "positions"):
            assert _read(settings, f"SELECT * FROM {table}") == [], table
        account = _read(settings, "SELECT * FROM accounts WHERE id='paper-default'")[0]
        assert int(account["cash_cents"]) == int(account["initial_cash_cents"])

        # A normal manual reset bound to the recovered kill still works and restores
        # trading through the ordinary gateway/worker path.
        _reset(client, "restart-reset-new")
        second.tick()
        state = read_kill_status(second.con)
        assert state["active"] is False and state["generation"] == 2
        assert state["request_id"] == "restart-kill-new"
        assert state["reset_reason"] == "manual resume"
        assert second.gate.is_latched() is False and second.gate.has_pending_kills() is False
        assert _read(
            settings, "SELECT * FROM audit_log WHERE event_type='KILL_RESET' AND request_id='restart-reset-new'"
        )

        submit(
            client,
            "paper.order.submit",
            _order_payload("restart-after-reset-client"),
            request_id="restart-after-reset-order",
            idempotency_key="restart-after-reset-order-idem",
        )
        second.tick()
        done = client.get("/api/v1/commands/restart-after-reset-order").json()
        assert done["status"] == "done", done
        orders = _read(settings, "SELECT * FROM orders")
        assert len(orders) == 1 and orders[0]["status"] == "FILLED"
        assert len(_read(settings, "SELECT * FROM trades")) == 1
        account = _read(settings, "SELECT * FROM accounts WHERE id='paper-default'")[0]
        assert int(account["cash_cents"]) == int(account["initial_cash_cents"]) - 100 * 1000
        positions = _read(settings, "SELECT * FROM positions WHERE account_id='paper-default' AND symbol='600000'")
        assert len(positions) == 1 and int(positions[0]["quantity"]) == 100
    finally:
        second.shutdown()
