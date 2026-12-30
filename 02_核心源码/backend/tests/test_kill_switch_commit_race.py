"""Real API + Worker + watcher regression for the kill-switch COMMIT race.

The order transaction has already written its uncommitted business rows when the
kill file is accepted. The watcher must be able to arm the latch immediately; after
the paused transaction resumes, the final latch check under gate.mu must roll the
whole transaction back instead of committing a fill after the gate was locked.
"""

from __future__ import annotations

import io
import sqlite3
import threading
import time
from pathlib import Path

from fastapi.testclient import TestClient

from conftest import RunningWorker, submit, wait_command_via_ticks, wait_until
from conftest import test_settings as make_settings
from personal_quant.api import create_app
from personal_quant.config import Settings
from personal_quant.control import EmergencyGate, apply_kill
from personal_quant.db import connect_rw, init_schema
from personal_quant.worker import SimulatedWorkerCrash, Worker


def _rows(settings: Settings, sql: str, params: tuple[object, ...] = ()) -> list[sqlite3.Row]:
    con = sqlite3.connect(settings.db_path)
    con.row_factory = sqlite3.Row
    try:
        return con.execute(sql, params).fetchall()
    finally:
        con.close()


def _order_payload(client_order_id: str) -> dict[str, object]:
    return {
        "client_order_id": client_order_id,
        "symbol": "600000",
        "side": "BUY",
        "quantity": 100,
        "limit_price_cents": 1000,
    }


def _terminal_command(client: TestClient, request_id: str) -> dict[str, object] | None:
    response = client.get(f"/api/v1/commands/{request_id}")
    if response.status_code == 404:
        return None
    assert response.status_code == 200, response.text
    payload = response.json()
    return payload if payload.get("status") in ("done", "rejected", "failed") else None


def test_kill_latched_after_business_write_rolls_back_commit_and_blocks_new_fills(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    client = TestClient(create_app(settings))
    worker = Worker(settings, log_stream=io.StringIO()).start()
    entered = threading.Event()
    release = threading.Event()

    def pause_before_business_commit(boundary: str) -> None:
        if boundary == "before_business_commit":
            entered.set()
            assert release.wait(timeout=10), "test did not release the paused transaction"

    worker.fault_hook = pause_before_business_commit
    try:
        with RunningWorker(worker):
            submit(
                client,
                "paper.order.submit",
                _order_payload("race-order-client"),
                request_id="race-order",
                idempotency_key="race-order-idem",
            )
            assert entered.wait(timeout=10), "worker never reached before_business_commit"

            # Business rows exist only inside the worker's uncommitted transaction here.
            # A real watcher must be able to latch the gate without waiting for SQLite.
            kill_response = client.post(
                "/api/v1/control/kill-switch",
                json={
                    "reason": "race regression kill",
                    "request_id": "race-kill",
                    "idempotency_key": "race-kill-idem",
                },
            )
            assert kill_response.status_code == 202, kill_response.text
            wait_until(lambda: worker.gate.is_latched(), timeout=10)
            assert worker.gate.is_latched() is True

            # Resume the uncommitted order. The final check under gate.mu must reject
            # and roll back the already-written order/trade/cash/position mutations.
            release.set()
            result = wait_until(lambda: _terminal_command(client, "race-order"), timeout=10)
            assert result["status"] == "rejected", result
            assert result["error"] == "KILL_SWITCH_ACTIVE"

            # The worker's next tick applies the durable kill and records its audit.
            wait_until(
                lambda: client.get("/api/v1/control/kill-switch/status").json().get("active") is True,
                timeout=10,
            )
            for table in ("orders", "trades", "risk_decisions", "cash_ledger", "positions"):
                assert _rows(settings, f"SELECT * FROM {table}") == [], table
            account = _rows(settings, "SELECT * FROM accounts WHERE id='paper-default'")[0]
            assert int(account["cash_cents"]) == int(account["initial_cash_cents"])
            log_row = _rows(settings, "SELECT * FROM command_log WHERE request_id='race-order'")[0]
            assert log_row["status"] == "REJECTED"
            assert log_row["error"] == "KILL_SWITCH_ACTIVE"
            assert int(log_row["attempts"]) == 1
            assert _rows(
                settings,
                "SELECT * FROM audit_log WHERE event_type='COMMAND_APPLIED' AND request_id='race-order'",
            ) == []
            assert len(
                _rows(
                    settings,
                    "SELECT * FROM audit_log WHERE event_type='COMMAND_REJECTED' AND request_id='race-order'",
                )
            ) == 1
            assert len(
                _rows(settings, "SELECT * FROM audit_log WHERE event_type='KILL_ACTIVATED' AND request_id='race-kill'")
            ) == 1

            # A new order arriving after the latch is locked must also have no business effect.
            submit(
                client,
                "paper.order.submit",
                _order_payload("after-kill-client"),
                request_id="after-kill-order",
                idempotency_key="after-kill-order-idem",
            )
            after_kill = wait_until(lambda: _terminal_command(client, "after-kill-order"), timeout=10)
            assert after_kill["status"] == "rejected", after_kill
            assert after_kill["error"] == "KILL_SWITCH_ACTIVE"
            for table in ("orders", "trades", "risk_decisions", "cash_ledger", "positions"):
                assert _rows(settings, f"SELECT * FROM {table}") == [], table
            account = _rows(settings, "SELECT * FROM accounts WHERE id='paper-default'")[0]
            assert int(account["cash_cents"]) == int(account["initial_cash_cents"])
            acct = client.get("/api/v1/paper/accounts/paper-default").json()
            assert acct["cash_cents"] == int(account["cash_cents"])
            assert acct["positions"] == []
            assert client.get("/api/v1/paper/orders").json()["orders"] == []
    finally:
        release.set()
        worker.fault_hook = None
        worker.stop()


def test_kill_latched_then_crash_before_commit_restart_rejects_without_fill(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    client = TestClient(create_app(settings))
    first = Worker(settings, log_stream=io.StringIO()).start()
    entered = threading.Event()
    release = threading.Event()
    errors: list[BaseException] = []

    def crash_before_business_commit(boundary: str) -> None:
        if boundary == "before_business_commit":
            entered.set()
            assert release.wait(timeout=10), "test did not release the paused transaction"
            raise SimulatedWorkerCrash(boundary)

    first.fault_hook = crash_before_business_commit
    try:
        submit(
            client,
            "paper.order.submit",
            _order_payload("restart-race-client"),
            request_id="restart-race-order",
            idempotency_key="restart-race-idem",
        )

        def run_tick() -> None:
            try:
                first.tick()
            except BaseException as exc:  # SimulatedWorkerCrash is a BaseException
                errors.append(exc)

        tick_thread = threading.Thread(target=run_tick, daemon=True)
        tick_thread.start()
        assert entered.wait(timeout=10), "worker never reached before_business_commit"
        kill_response = client.post(
            "/api/v1/control/kill-switch",
            json={
                "reason": "crash after kill race",
                "request_id": "restart-race-kill",
                "idempotency_key": "restart-race-kill-idem",
            },
        )
        assert kill_response.status_code == 202, kill_response.text
        wait_until(lambda: first.gate.is_latched(), timeout=10)
        release.set()
        tick_thread.join(timeout=10)
        assert not tick_thread.is_alive()
        assert any(isinstance(exc, SimulatedWorkerCrash) for exc in errors), errors
    finally:
        release.set()
        first.fault_hook = None
        first.shutdown()

    # The crash happened before COMMIT, so only the durable ACCEPTED command and the
    # pending kill file survive. No business row or cash movement may be visible.
    for table in ("orders", "trades", "risk_decisions", "cash_ledger", "positions"):
        assert _rows(settings, f"SELECT * FROM {table}") == [], table
    pending = _rows(settings, "SELECT * FROM command_log WHERE request_id='restart-race-order'")[0]
    assert pending["status"] == "ACCEPTED" and int(pending["attempts"]) == 0
    account = _rows(settings, "SELECT * FROM accounts WHERE id='paper-default'")[0]
    assert int(account["cash_cents"]) == int(account["initial_cash_cents"])

    second = Worker(settings, log_stream=io.StringIO()).start()
    try:
        result = wait_command_via_ticks(second, client, "restart-race-order", timeout=10)
    finally:
        second.shutdown()

    assert result["status"] == "rejected", result
    assert result["error"] == "KILL_SWITCH_ACTIVE"
    for table in ("orders", "trades", "risk_decisions", "cash_ledger", "positions"):
        assert _rows(settings, f"SELECT * FROM {table}") == [], table
    account = _rows(settings, "SELECT * FROM accounts WHERE id='paper-default'")[0]
    assert int(account["cash_cents"]) == int(account["initial_cash_cents"])
    log_row = _rows(settings, "SELECT * FROM command_log WHERE request_id='restart-race-order'")[0]
    assert log_row["status"] == "REJECTED" and log_row["error"] == "KILL_SWITCH_ACTIVE"
    assert int(log_row["attempts"]) == 1
    assert len(
        _rows(settings, "SELECT * FROM audit_log WHERE event_type='COMMAND_REJECTED' AND request_id='restart-race-order'")
    ) == 1
    assert _rows(
        settings,
        "SELECT * FROM audit_log WHERE event_type='COMMAND_APPLIED' AND request_id='restart-race-order'",
    ) == []
    assert len(
        _rows(
            settings,
            "SELECT * FROM audit_log WHERE event_type='KILL_ACTIVATED' AND request_id='restart-race-kill'",
        )
    ) == 1


def test_sqlite_write_contention_does_not_block_emergency_latch(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    settings.runtime_dir.mkdir(parents=True, exist_ok=True)
    gate = EmergencyGate()
    writer = connect_rw(settings.db_path, busy_timeout_ms=50)
    init_schema(writer)
    holder = connect_rw(settings.db_path, busy_timeout_ms=50)
    holder.execute("BEGIN IMMEDIATE")
    apply_started = threading.Event()
    apply_errors: list[BaseException] = []

    def apply_in_background() -> None:
        apply_started.set()
        try:
            apply_kill(
                writer,
                gate,
                {"request_id": "busy-kill", "reason": "db contention"},
                max_retries=20,
                retry_base_ms=10,
            )
        except BaseException as exc:
            apply_errors.append(exc)

    apply_thread = threading.Thread(target=apply_in_background, daemon=True)
    arm_done = threading.Event()
    try:
        apply_thread.start()
        assert apply_started.wait(timeout=5)
        time.sleep(0.05)  # let apply_kill enter its BEGIN IMMEDIATE wait

        def arm_in_background() -> None:
            gate.arm_kill({"request_id": "urgent-kill", "reason": "must latch while DB is busy"})
            arm_done.set()

        threading.Thread(target=arm_in_background, daemon=True).start()
        # Old code held gate.mu while waiting for BEGIN IMMEDIATE, so this would block
        # until the external writer released the database.
        assert arm_done.wait(timeout=0.5), "emergency latch was blocked by SQLite contention"
        assert gate.is_latched() is True
    finally:
        holder.execute("ROLLBACK")
        holder.close()
        apply_thread.join(timeout=10)
        assert not apply_thread.is_alive()
        writer.close()
    assert apply_errors == []
