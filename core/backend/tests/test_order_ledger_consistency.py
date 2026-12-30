"""Order status, trade, cash, position and command-log transaction consistency."""

from __future__ import annotations

import io
import sqlite3
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from conftest import submit, wait_command_via_ticks
from conftest import test_settings as make_settings
from personal_quant.api import create_app
from personal_quant.config import Settings
from personal_quant.worker import SimulatedWorkerCrash, Worker


def _rows(settings: Settings, sql: str, params: tuple[object, ...] = ()) -> list[sqlite3.Row]:
    con = sqlite3.connect(settings.db_path)
    con.row_factory = sqlite3.Row
    try:
        return con.execute(sql, params).fetchall()
    finally:
        con.close()


def _order_payload(client_order_id: str, side: str = "BUY", quantity: int = 100) -> dict[str, object]:
    return {
        "client_order_id": client_order_id,
        "symbol": "600000",
        "side": side,
        "quantity": quantity,
        "limit_price_cents": 1000,
    }


def _submit_order(client: TestClient, rid: str, payload: dict[str, object]) -> None:
    submit(client, "paper.order.submit", payload, request_id=rid, idempotency_key=f"idem-{rid}")


def test_buy_immediate_fill_is_visible_with_trade_cash_position_and_audit(
    worker: Worker, client: TestClient, settings: Settings
) -> None:
    _submit_order(client, "fill-buy", _order_payload("fill-buy-client"))
    result = wait_command_via_ticks(worker, client, "fill-buy")
    assert result["status"] == "done", result
    order_view = result["result"]
    assert order_view["status"] == "FILLED"
    assert order_view["reason"] == "M0_IMMEDIATE_SIMULATED_FILL"
    assert order_view["submitted_at"] and order_view["closed_at"]
    assert order_view["idempotent_replay"] is False

    orders = _rows(settings, "SELECT * FROM orders")
    assert len(orders) == 1
    order = orders[0]
    assert order["status"] == "FILLED"
    assert order["reason"] == "M0_IMMEDIATE_SIMULATED_FILL"
    assert order["submitted_at"] is not None and order["closed_at"] is not None

    trades = _rows(settings, "SELECT * FROM trades")
    assert len(trades) == 1
    assert int(trades[0]["order_id"]) == int(order["id"])
    assert int(trades[0]["quantity"]) == 100
    assert int(trades[0]["price_cents"]) == 1000
    assert int(trades[0]["notional_cents"]) == 100_000

    decisions = _rows(settings, "SELECT * FROM risk_decisions")
    assert len(decisions) == 1
    assert int(decisions[0]["order_id"]) == int(order["id"])
    assert decisions[0]["decision"] == "ALLOW"
    assert decisions[0]["reason"] == "M0_PROTOTYPE_PRECHECK_OK"

    account = _rows(settings, "SELECT * FROM accounts WHERE id='paper-default'")[0]
    ledger = _rows(settings, "SELECT * FROM cash_ledger")
    positions = _rows(settings, "SELECT * FROM positions WHERE account_id='paper-default'")
    assert len(ledger) == 1 and len(positions) == 1
    assert int(ledger[0]["delta_cents"]) == -100_000
    assert int(ledger[0]["balance_cents"]) == int(account["cash_cents"])
    assert int(account["cash_cents"]) == int(account["initial_cash_cents"]) - 100_000
    assert int(positions[0]["quantity"]) == 100 and int(positions[0]["cost_cents"]) == 100_000
    assert sum(int(row["delta_cents"]) for row in ledger) == (
        int(account["cash_cents"]) - int(account["initial_cash_cents"])
    )

    command_log = _rows(settings, "SELECT * FROM command_log WHERE request_id='fill-buy'")
    assert len(command_log) == 1 and command_log[0]["status"] == "APPLIED"
    assert int(command_log[0]["attempts"]) == 1
    assert len(_rows(settings, "SELECT * FROM audit_log WHERE event_type='COMMAND_APPLIED' "
                              "AND request_id='fill-buy'")) == 1

    # The read API reflects the same committed state as the ledger rows.
    acct = client.get("/api/v1/paper/accounts/paper-default").json()
    assert acct["cash_cents"] == int(account["cash_cents"])
    assert len(acct["positions"]) == 1
    assert acct["positions"][0]["symbol"] == "600000"
    assert acct["positions"][0]["quantity"] == 100
    assert acct["positions"][0]["cost_cents"] == 100_000
    orders_api = client.get("/api/v1/paper/orders").json()["orders"]
    assert orders_api[0]["status"] == "FILLED"
    assert orders_api[0]["closed_at"] is not None


def test_sell_immediate_fill_updates_position_cost_and_ledger_atomically(
    worker: Worker, client: TestClient, settings: Settings
) -> None:
    _submit_order(client, "fill-buy-200", _order_payload("fill-buy-200-client", quantity=200))
    first = wait_command_via_ticks(worker, client, "fill-buy-200")
    assert first["status"] == "done" and first["result"]["status"] == "FILLED"

    _submit_order(client, "fill-sell-100", _order_payload("fill-sell-100-client", "SELL", 100))
    second = wait_command_via_ticks(worker, client, "fill-sell-100")
    assert second["status"] == "done", second
    assert second["result"]["status"] == "FILLED"
    assert second["result"]["reason"] == "M0_IMMEDIATE_SIMULATED_FILL"

    orders = _rows(settings, "SELECT * FROM orders ORDER BY id")
    assert [row["status"] for row in orders] == ["FILLED", "FILLED"]
    trades = _rows(settings, "SELECT * FROM trades ORDER BY id")
    assert [(row["side"], int(row["quantity"])) for row in trades] == [("BUY", 200), ("SELL", 100)]
    assert len(_rows(settings, "SELECT * FROM risk_decisions")) == 2

    account = _rows(settings, "SELECT * FROM accounts WHERE id='paper-default'")[0]
    positions = _rows(settings, "SELECT * FROM positions WHERE account_id='paper-default'")
    ledger = _rows(settings, "SELECT * FROM cash_ledger ORDER BY id")
    assert len(positions) == 1
    assert int(positions[0]["quantity"]) == 100 and int(positions[0]["cost_cents"]) == 100_000
    assert [row["kind"] for row in ledger] == ["BUY_SETTLEMENT", "SELL_SETTLEMENT"]
    assert [int(row["delta_cents"]) for row in ledger] == [-200_000, 100_000]
    assert int(ledger[-1]["balance_cents"]) == int(account["cash_cents"])
    assert int(account["cash_cents"]) == int(account["initial_cash_cents"]) - 100_000
    assert sum(int(row["delta_cents"]) for row in ledger) == (
        int(account["cash_cents"]) - int(account["initial_cash_cents"])
    )
    assert len(_rows(settings, "SELECT * FROM command_log WHERE status='APPLIED'")) == 2


def test_crash_before_business_commit_leaves_no_partial_rows_and_replays_once(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    client = TestClient(create_app(settings))
    _submit_order(client, "atomic-before-commit", _order_payload("atomic-before-commit-client"))

    first = Worker(settings, log_stream=io.StringIO()).start()
    try:
        def crash(boundary: str) -> None:
            if boundary == "before_business_commit":
                raise SimulatedWorkerCrash(boundary)

        first.fault_hook = crash
        with pytest.raises(SimulatedWorkerCrash):
            first.tick()
    finally:
        first.shutdown()

    # The fault is after _execute_in_tx wrote the order/trade/cash/position rows but before
    # COMMIT, so none of them may be visible yet.
    for table in ("orders", "trades", "risk_decisions", "cash_ledger", "positions"):
        assert _rows(settings, f"SELECT * FROM {table}") == [], table
    account = _rows(settings, "SELECT * FROM accounts WHERE id='paper-default'")[0]
    assert int(account["cash_cents"]) == int(account["initial_cash_cents"])
    pending = _rows(settings, "SELECT * FROM command_log WHERE request_id='atomic-before-commit'")
    assert len(pending) == 1 and pending[0]["status"] == "ACCEPTED" and int(pending[0]["attempts"]) == 0
    assert _rows(settings, "SELECT * FROM audit_log WHERE event_type='COMMAND_APPLIED'") == []

    second = Worker(settings, log_stream=io.StringIO()).start()
    try:
        result = wait_command_via_ticks(second, client, "atomic-before-commit")
    finally:
        second.shutdown()

    assert result["status"] == "done" and result["result"]["status"] == "FILLED"
    assert len(_rows(settings, "SELECT * FROM orders")) == 1
    assert len(_rows(settings, "SELECT * FROM trades")) == 1
    assert len(_rows(settings, "SELECT * FROM cash_ledger")) == 1
    assert len(_rows(settings, "SELECT * FROM positions")) == 1
    log = _rows(settings, "SELECT * FROM command_log WHERE request_id='atomic-before-commit'")[0]
    assert log["status"] == "APPLIED" and int(log["attempts"]) == 1
    assert len(_rows(settings, "SELECT * FROM audit_log WHERE event_type='COMMAND_APPLIED' "
                              "AND request_id='atomic-before-commit'")) == 1


def test_crash_after_business_commit_keeps_one_complete_fill_after_restart(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    client = TestClient(create_app(settings))
    _submit_order(client, "atomic-after-commit", _order_payload("atomic-after-commit-client"))

    first = Worker(settings, log_stream=io.StringIO()).start()
    try:
        def crash(boundary: str) -> None:
            if boundary == "after_business_commit":
                raise SimulatedWorkerCrash(boundary)

        first.fault_hook = crash
        with pytest.raises(SimulatedWorkerCrash):
            first.tick()
    finally:
        first.shutdown()

    # The order, trade, cash/position/ledger rows, command completion and audit are already
    # one committed unit; only the command file archive is still pending.
    assert len(_rows(settings, "SELECT * FROM orders WHERE status='FILLED'")) == 1
    assert len(_rows(settings, "SELECT * FROM trades")) == 1
    assert len(_rows(settings, "SELECT * FROM cash_ledger")) == 1
    assert len(_rows(settings, "SELECT * FROM positions")) == 1
    log = _rows(settings, "SELECT * FROM command_log WHERE request_id='atomic-after-commit'")[0]
    assert log["status"] == "APPLIED" and int(log["attempts"]) == 1
    assert len(_rows(settings, "SELECT * FROM audit_log WHERE event_type='COMMAND_APPLIED' "
                              "AND request_id='atomic-after-commit'")) == 1

    second = Worker(settings, log_stream=io.StringIO()).start()
    try:
        result = wait_command_via_ticks(second, client, "atomic-after-commit")
    finally:
        second.shutdown()

    assert result["status"] == "done" and result["result"]["status"] == "FILLED"
    assert len(_rows(settings, "SELECT * FROM orders")) == 1
    assert len(_rows(settings, "SELECT * FROM trades")) == 1
    assert len(_rows(settings, "SELECT * FROM cash_ledger")) == 1
    assert len(_rows(settings, "SELECT * FROM positions")) == 1
    account = _rows(settings, "SELECT * FROM accounts WHERE id='paper-default'")[0]
    assert int(account["cash_cents"]) == int(account["initial_cash_cents"]) - 100_000
    assert len(_rows(settings, "SELECT * FROM command_log WHERE status='APPLIED'")) == 1


def test_rejected_order_has_no_business_rows_and_only_one_rejection_audit(
    worker: Worker, client: TestClient, settings: Settings
) -> None:
    payload = _order_payload("reject-cash", quantity=1_000_001)
    _submit_order(client, "reject-cash-rid", payload)
    result = wait_command_via_ticks(worker, client, "reject-cash-rid")
    assert result["status"] == "rejected"
    assert result["error"] == "INSUFFICIENT_CASH"

    for table in ("orders", "trades", "risk_decisions", "cash_ledger", "positions"):
        assert _rows(settings, f"SELECT * FROM {table}") == [], table
    account = _rows(settings, "SELECT * FROM accounts WHERE id='paper-default'")[0]
    assert int(account["cash_cents"]) == int(account["initial_cash_cents"])
    log = _rows(settings, "SELECT * FROM command_log WHERE request_id='reject-cash-rid'")[0]
    assert log["status"] == "REJECTED" and log["error"] == "INSUFFICIENT_CASH"
    assert int(log["attempts"]) == 1
    audits = _rows(settings, "SELECT * FROM audit_log WHERE request_id='reject-cash-rid' "
                             "AND event_type='COMMAND_REJECTED'")
    assert len(audits) == 1
