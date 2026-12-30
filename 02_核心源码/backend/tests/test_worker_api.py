"""Worker/API integration tests: idempotency, orders, Kill Switch, restart recovery."""

from __future__ import annotations

import io
import sqlite3

import pytest
from fastapi.testclient import TestClient

from conftest import command, submit, tick_until, wait_command_via_ticks
from personal_quant.api import create_app
from personal_quant.commands import DEMO_ECHO, CommandStore, make_envelope
from personal_quant.config import Settings
from personal_quant.control import ControlPaths
from personal_quant.db import connect_rw, utc_now_iso
from personal_quant.worker import Worker, WorkerAlreadyRunning


def _read(settings: Settings, sql: str, params: tuple[object, ...] = ()) -> list[sqlite3.Row]:
    con = sqlite3.connect(settings.db_path)
    con.row_factory = sqlite3.Row
    try:
        return con.execute(sql, params).fetchall()
    finally:
        con.close()


def test_echo_roundtrip_and_duplicate_delivery(worker: Worker, client: TestClient, settings: Settings) -> None:
    body = {"kind": DEMO_ECHO, "payload": {"value": {"x": 1}}, "request_id": "echo-001",
            "idempotency_key": "idem-echo-1"}
    r = client.post("/api/v1/commands", json=body)
    assert r.status_code == 202
    rid = r.json()["request_id"]
    c = wait_command_via_ticks(worker, client, rid)
    assert c["status"] == "done" and c["error"] is None
    assert c["result"]["value"] == {"x": 1}
    # API-level retry of the same command is deduplicated and does not execute again.
    r2 = client.post("/api/v1/commands", json=body)
    assert r2.status_code == 202 and r2.json()["deduplicated"] is True
    assert r2.json()["request_id"] == rid
    # Simulate an at-least-once delivery of the same envelope after the original was applied.
    store = CommandStore(settings.runtime_dir)
    store.submit(make_envelope(DEMO_ECHO, {"value": {"x": 1}}, request_id=rid, idempotency_key="idem-echo-1"))
    worker.tick()
    rows = _read(settings, "SELECT * FROM command_log WHERE request_id=?", (rid,))
    assert len(rows) == 1
    assert rows[0]["attempts"] == 1 and rows[0]["status"] == "APPLIED"
    assert not list(store.inbox.glob("*.json"))
    assert len(list(store.done.glob("*.json"))) >= 1


def test_order_idempotency_and_ledger_consistency(worker: Worker, client: TestClient, settings: Settings) -> None:
    payload = {"client_order_id": "client-001", "symbol": "600000", "side": "BUY", "quantity": 100,
               "limit_price_cents": 1000}
    headers = {"Idempotency-Key": "idem-order-1"}
    r = client.post("/api/v1/commands", json={"kind": "paper.order.submit", "payload": payload}, headers=headers)
    assert r.status_code == 202, r.text
    rid = r.json()["request_id"]
    c = wait_command_via_ticks(worker, client, rid)
    assert c["status"] == "done", c
    order = c["result"]
    assert order["amount_cents"] == 100_000
    assert order["status"] == "FILLED" and order["idempotent_replay"] is False

    # Re-send with the same Idempotency-Key and payload, even with a new request_id.
    r2 = client.post("/api/v1/commands",
                     json={"kind": "paper.order.submit", "payload": payload, "request_id": "another-rid"},
                     headers=headers)
    assert r2.status_code == 202, r2.text
    assert r2.json()["deduplicated"] is True and r2.json()["request_id"] == rid
    assert not [p for p in CommandStore(settings.runtime_dir).list_inbox() if p.name == "another-rid.json"]

    # Same key with a different payload is an explicit 409, not silently accepted.
    conflict = dict(payload, quantity=200)
    r3 = client.post("/api/v1/commands", json={"kind": "paper.order.submit", "payload": conflict}, headers=headers)
    assert r3.status_code == 409
    assert r3.json()["detail"]["code"] == "IDEMPOTENCY_CONFLICT"

    # Replaying an already applied envelope file must not double-fill.
    store = CommandStore(settings.runtime_dir)
    env = make_envelope("paper.order.submit", {**payload, "account_id": "paper-default"},
                        request_id="replay-" + rid, idempotency_key="idem-order-1")
    store.submit(env)
    worker.tick()
    acct = client.get("/api/v1/paper/accounts/paper-default").json()
    assert acct["cash_cents"] == acct["initial_cash_cents"] - 100_000
    pos = acct["positions"][0]
    assert pos["quantity"] == 100 and pos["cost_cents"] == 100_000
    assert len(_read(settings, "SELECT * FROM orders")) == 1
    assert len(_read(settings, "SELECT * FROM trades")) == 1
    assert len(_read(settings, "SELECT * FROM risk_decisions")) == 1
    ledger = _read(settings, "SELECT * FROM cash_ledger")
    assert len(ledger) == 1
    assert sum(int(x["delta_cents"]) for x in ledger) == acct["cash_cents"] - acct["initial_cash_cents"]
    assert len(_read(settings, "SELECT * FROM command_log")) == 1
    assert _read(settings, "SELECT attempts FROM command_log")[0]["attempts"] == 1


def test_second_worker_instance_is_rejected(worker: Worker, client: TestClient, settings: Settings) -> None:
    second = Worker(settings, log_stream=io.StringIO())
    with pytest.raises(WorkerAlreadyRunning):
        second.start()
    # The running worker must still work after the failed second start.
    rid = submit(client, DEMO_ECHO, {"value": "still alive"})
    c = wait_command_via_ticks(worker, client, rid)
    assert c["status"] == "done" and c["result"]["value"] == "still alive"


def test_kill_blocks_orders_and_reset_requires_confirmation(worker: Worker, client: TestClient, settings: Settings) -> None:
    # Seed a couple of pending simulated orders; the kill transaction should cancel them.
    con = connect_rw(settings.db_path)
    now = utc_now_iso()
    for i in range(2):
        con.execute(
            "INSERT INTO orders(account_id, client_order_id, request_id, symbol, side, quantity, limit_price_cents, status, reason, created_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
            ("paper-default", f"pending-{i}", f"seed-{i}", "600000", "BUY", 100, 1000, "PENDING", None, now),
        )
    con.close()

    r = client.post("/api/v1/control/kill-switch", json={"reason": "manual test"})
    assert r.status_code == 202, r.text
    kid = r.json()["request_id"]
    # Before the worker processes it, the unified status is accepted, never active.
    pre = client.get(f"/api/v1/commands/{kid}")
    assert pre.status_code == 200 and pre.json()["status"] == "accepted"
    c = tick_until(worker, lambda: (lambda x: x if x["status"] in {"active", "failed", "rejected"} else None)(command(client, kid)))
    assert c["status"] == "active"
    st = client.get("/api/v1/control/kill-switch/status").json()
    assert st["active"] is True and st["generation"] == 1 and st["reason"] == "manual test"
    assert _read(settings, "SELECT COUNT(*) AS n FROM orders WHERE status='CANCELLED' AND reason='KILL_SWITCH_ACTIVE'")[0]["n"] == 2

    # A new order is accepted at the file level (202) but rejected by the single worker with the gate code.
    rid_order = submit(client, "paper.order.submit", {"client_order_id": "blocked-1", "symbol": "600000", "side": "BUY",
                                                      "quantity": 100, "limit_price_cents": 1000})
    rejected = wait_command_via_ticks(worker, client, rid_order, terminal=("rejected", "done", "failed"))
    assert rejected["status"] == "rejected" and rejected["error"] == "KILL_SWITCH_ACTIVE"
    assert _read(settings, "SELECT COUNT(*) AS n FROM orders")[0]["n"] == 2

    # Reset is refused unless confirm is literally true and a reason is supplied.
    assert client.post("/api/v1/control/kill-switch/reset", json={"reason": "x"}).status_code == 422
    assert client.post("/api/v1/control/kill-switch/reset", json={"reason": "x", "confirm": False}).status_code == 422
    assert client.post("/api/v1/control/kill-switch/reset", json={"confirm": True}).status_code == 422
    assert client.post("/api/v1/control/kill-switch/reset", json={"reason": " ", "confirm": True}).status_code == 422
    rr = client.post("/api/v1/control/kill-switch/reset", json={"reason": "incident reviewed", "confirm": True})
    assert rr.status_code == 202
    reset_id = rr.json()["request_id"]
    tick_until(worker, lambda: client.get("/api/v1/control/kill-switch/status").json()["active"] is False)
    st2 = client.get("/api/v1/control/kill-switch/status").json()
    assert st2["active"] is False and st2["reset_reason"] == "incident reviewed" and st2["reset_at"]
    reset_status = command(client, reset_id)
    assert reset_status["status"] == "done"

    # After reset, normal commands work again; the rejected order is never replayed.
    rid_new = submit(client, "paper.order.submit", {"client_order_id": "after-reset", "symbol": "600000", "side": "BUY",
                                                    "quantity": 100, "limit_price_cents": 1000})
    done = wait_command_via_ticks(worker, client, rid_new)
    assert done["status"] == "done" and done["result"]["order_id"] >= 1
    assert command(client, rid_order)["status"] == "rejected"
    assert _read(settings, "SELECT COUNT(*) AS n FROM orders")[0]["n"] == 3
    assert len([p for p in CommandStore(settings.runtime_dir).failed.glob("*.json")]) == 1


def test_pending_kill_survives_restart_and_active_requires_explicit_reset(settings: Settings) -> None:
    client = TestClient(create_app(settings))
    paths = ControlPaths(settings.runtime_dir)
    # A durable kill request exists before any worker tick. Starting the worker must process it first.
    paths.submit_kill(reason="crash before processing", request_id="pending-kill-001", idempotency_key="kill-idem-1")
    w = Worker(settings, log_stream=io.StringIO()).start()
    try:
        st = client.get("/api/v1/control/kill-switch/status").json()
        assert st["active"] is True and st["request_id"] == "pending-kill-001"
        assert command(client, "pending-kill-001")["status"] == "active"
        blocked = submit(client, "paper.order.submit", {"client_order_id": "blocked-after-restart", "symbol": "600000",
                                                        "side": "BUY", "quantity": 100, "limit_price_cents": 1000})
        c = wait_command_via_ticks(w, client, blocked)
        assert c["status"] == "rejected" and c["error"] == "KILL_SWITCH_ACTIVE"
    finally:
        w.shutdown()
    # Simulated crash/restart: active flag is durable, a new worker starts latched, no auto-reset.
    w2 = Worker(settings, log_stream=io.StringIO()).start()
    try:
        assert w2.gate.is_latched()
        st2 = client.get("/api/v1/control/kill-switch/status").json()
        assert st2["active"] is True and st2["generation"] == st["generation"]
        blocked2 = submit(client, "paper.order.submit", {"client_order_id": "blocked-again", "symbol": "600000",
                                                         "side": "BUY", "quantity": 100, "limit_price_cents": 1000})
        c2 = wait_command_via_ticks(w2, client, blocked2)
        assert c2["status"] == "rejected" and c2["error"] == "KILL_SWITCH_ACTIVE"
        rr = client.post("/api/v1/control/kill-switch/reset", json={"reason": "operator reset", "confirm": True})
        assert rr.status_code == 202
        tick_until(w2, lambda: client.get("/api/v1/control/kill-switch/status").json()["active"] is False)
        assert w2.gate.is_latched() is False
        ok = submit(client, "paper.order.submit", {"client_order_id": "after-crash-reset", "symbol": "600000",
                                                   "side": "BUY", "quantity": 100, "limit_price_cents": 1000})
        done = wait_command_via_ticks(w2, client, ok)
        assert done["status"] == "done"
        # No previously rejected order is replayed on reset.
        assert len(_read(settings, "SELECT * FROM orders")) == 1
        assert command(client, blocked)["status"] == "rejected"
        assert command(client, blocked2)["status"] == "rejected"
    finally:
        w2.shutdown()


def test_restart_orphans_running_compute_and_requeues_job(settings: Settings) -> None:
    w = Worker(settings, log_stream=io.StringIO()).start()
    con = w.con
    assert con is not None
    now = utc_now_iso()
    cur = con.execute(
        "INSERT INTO jobs(job_type, idempotency_key, status, payload_json, attempts, created_at, updated_at) VALUES ('compute','crash-test-job','RUNNING',?,1,?,?)",
        ('{"seconds": 60, "mode": "cpu"}', now, now),
    )
    job_id = int(cur.lastrowid)
    con.execute(
        "INSERT INTO compute_runs(request_id, job_id, status, pid, heartbeat_at, started_at) VALUES ('crash-test-run',?,'RUNNING',999999,?,?)",
        (job_id, now, now),
    )
    w.shutdown()
    w2 = Worker(settings, log_stream=io.StringIO()).start()
    try:
        run = _read(settings, "SELECT * FROM compute_runs WHERE request_id='crash-test-run'")[0]
        job = _read(settings, "SELECT * FROM jobs WHERE id=?", (job_id,))[0]
        assert run["status"] == "ORPHANED" and run["ended_at"]
        assert job["status"] == "PENDING" and job["lease_owner"] is None
        audit = _read(settings, "SELECT * FROM audit_log WHERE event_type='WORKER_RECOVERED' ORDER BY id DESC LIMIT 1")
        assert audit and '"kill_active": false' in audit[0]["payload_json"]
    finally:
        w2.shutdown()
