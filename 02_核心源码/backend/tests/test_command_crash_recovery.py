"""Crash recovery at every durable transaction boundary of command processing."""

from __future__ import annotations

import io
import sqlite3
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from conftest import command, wait_command_via_ticks
from conftest import test_settings as make_settings
from personal_quant.api import create_app
from personal_quant.config import Settings
from personal_quant.worker import SimulatedWorkerCrash, Worker

ORDER_PAYLOAD = {
    "client_order_id": "crash-order",
    "symbol": "600000",
    "side": "BUY",
    "quantity": 100,
    "limit_price_cents": 1000,
}


def _read(settings: Settings, sql: str, params: tuple[object, ...] = ()) -> list[sqlite3.Row]:
    con = sqlite3.connect(settings.db_path)
    con.row_factory = sqlite3.Row
    try:
        return con.execute(sql, params).fetchall()
    finally:
        con.close()


def _crash_at(point: str) -> Callable[[str], None]:
    def hook(boundary: str) -> None:
        if boundary == point:
            raise SimulatedWorkerCrash(boundary)

    return hook


def _submit_order(client: TestClient, rid: str, payload: dict[str, Any]) -> None:
    r = client.post(
        "/api/v1/commands",
        json={"kind": "paper.order.submit", "payload": payload, "request_id": rid},
        headers={"Idempotency-Key": f"idem-{rid}"},
    )
    assert r.status_code == 202, r.text


@pytest.mark.parametrize(
    "point",
    [
        "after_claim",
        "before_accept_commit",
        "after_accept_commit",
        "before_business_commit",
        "after_business_commit",
        "before_archive",
        "after_archive",
    ],
)
def test_accepted_order_survives_crash_at_each_boundary(tmp_path: Path, point: str) -> None:
    settings = make_settings(tmp_path)
    client = TestClient(create_app(settings))
    rid = f"crash-{point}"
    payload = dict(ORDER_PAYLOAD, client_order_id=f"client-{point}")
    _submit_order(client, rid, payload)

    first = Worker(settings, log_stream=io.StringIO()).start()
    try:
        first.fault_hook = _crash_at(point)
        with pytest.raises(SimulatedWorkerCrash):
            first.tick()
    finally:
        first.shutdown()

    # A restarted worker must either replay the durably ACCEPTED command or archive the
    # already-committed APPLIED command; either way the business effect happens exactly once.
    second = Worker(settings, log_stream=io.StringIO()).start()
    try:
        result = wait_command_via_ticks(second, client, rid)
    finally:
        second.shutdown()

    assert result["status"] == "done", result
    assert result["error"] is None
    assert result["result"]["status"] == "FILLED"
    assert result["result"]["reason"] == "M0_IMMEDIATE_SIMULATED_FILL"

    orders = _read(settings, "SELECT * FROM orders")
    assert len(orders) == 1 and orders[0]["status"] == "FILLED"
    trades = _read(settings, "SELECT * FROM trades")
    assert len(trades) == 1
    assert int(trades[0]["quantity"]) == 100 and int(trades[0]["notional_cents"]) == 100_000
    ledger = _read(settings, "SELECT * FROM cash_ledger")
    assert len(ledger) == 1 and int(ledger[0]["delta_cents"]) == -100_000
    positions = _read(settings, "SELECT * FROM positions WHERE account_id='paper-default'")
    assert len(positions) == 1 and int(positions[0]["quantity"]) == 100
    account = _read(settings, "SELECT * FROM accounts WHERE id='paper-default'")[0]
    assert int(account["cash_cents"]) == int(account["initial_cash_cents"]) - 100_000
    log = _read(settings, "SELECT * FROM command_log WHERE request_id=?", (rid,))
    assert len(log) == 1 and log[0]["status"] == "APPLIED" and int(log[0]["attempts"]) == 1
    assert len(_read(settings, "SELECT * FROM audit_log WHERE event_type='COMMAND_APPLIED' AND request_id=?", (rid,))) == 1


@pytest.mark.parametrize("point", ["before_reject_commit", "after_reject_commit"])
def test_rejected_order_crash_recovery(tmp_path: Path, point: str) -> None:
    settings = make_settings(tmp_path)
    client = TestClient(create_app(settings))
    rid = f"reject-{point}"
    payload = dict(ORDER_PAYLOAD, client_order_id=f"client-{rid}", quantity=1_000_001)
    _submit_order(client, rid, payload)

    first = Worker(settings, log_stream=io.StringIO()).start()
    try:
        first.fault_hook = _crash_at(point)
        with pytest.raises(SimulatedWorkerCrash):
            first.tick()
    finally:
        first.shutdown()

    second = Worker(settings, log_stream=io.StringIO()).start()
    try:
        result = wait_command_via_ticks(second, client, rid)
    finally:
        second.shutdown()

    assert result["status"] == "rejected", result
    assert result["error"] == "INSUFFICIENT_CASH"
    assert _read(settings, "SELECT * FROM orders") == []
    assert _read(settings, "SELECT * FROM trades") == []
    assert _read(settings, "SELECT * FROM cash_ledger") == []
    assert _read(settings, "SELECT * FROM positions") == []
    account = _read(settings, "SELECT * FROM accounts WHERE id='paper-default'")[0]
    assert int(account["cash_cents"]) == int(account["initial_cash_cents"])
    log = _read(settings, "SELECT * FROM command_log WHERE request_id=?", (rid,))
    assert len(log) == 1 and log[0]["status"] == "REJECTED" and int(log[0]["attempts"]) == 1
    assert len(_read(settings, "SELECT * FROM audit_log WHERE event_type='COMMAND_REJECTED' AND request_id=?", (rid,))) == 1


class _ExplodingWorker(Worker):
    def _execute_in_tx(self, con: sqlite3.Connection, env: dict[str, Any]) -> dict[str, Any]:
        raise RuntimeError("injected business failure")


@pytest.mark.parametrize("point", ["before_failed_commit", "after_failed_commit"])
def test_failed_command_crash_recovery(tmp_path: Path, point: str) -> None:
    settings = make_settings(tmp_path)
    client = TestClient(create_app(settings))
    rid = f"failed-{point}"
    payload = dict(ORDER_PAYLOAD, client_order_id=f"client-{rid}")
    _submit_order(client, rid, payload)

    first = _ExplodingWorker(settings, log_stream=io.StringIO()).start()
    try:
        first.fault_hook = _crash_at(point)
        with pytest.raises(SimulatedWorkerCrash):
            first.tick()
    finally:
        first.shutdown()

    # A normal worker replays a rolled-back FAILED transition; a committed FAILED command
    # is archived as failed and is never executed later.
    second = Worker(settings, log_stream=io.StringIO()).start()
    try:
        result = wait_command_via_ticks(second, client, rid)
    finally:
        second.shutdown()

    log = _read(settings, "SELECT * FROM command_log WHERE request_id=?", (rid,))
    assert len(log) == 1 and int(log[0]["attempts"]) == 1
    if point == "before_failed_commit":
        assert result["status"] == "done", result
        assert len(_read(settings, "SELECT * FROM orders")) == 1
        assert len(_read(settings, "SELECT * FROM audit_log WHERE event_type='COMMAND_APPLIED' AND request_id=?", (rid,))) == 1
        assert _read(settings, "SELECT * FROM audit_log WHERE event_type='COMMAND_FAILED'") == []
    else:
        assert result["status"] == "failed", result
        assert result["error"].startswith("RuntimeError: injected business failure")
        assert _read(settings, "SELECT * FROM orders") == []
        assert _read(settings, "SELECT * FROM trades") == []
        assert _read(settings, "SELECT * FROM cash_ledger") == []
        assert len(_read(settings, "SELECT * FROM audit_log WHERE event_type='COMMAND_FAILED' AND request_id=?", (rid,))) == 1
        assert _read(settings, "SELECT * FROM audit_log WHERE event_type='COMMAND_APPLIED'") == []

    # The API status matches the durable command row after recovery.
    assert command(client, rid)["status"] == result["status"]
