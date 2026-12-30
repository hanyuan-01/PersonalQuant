"""Idempotency identity conflicts: order client ids, request ids, keys, and concurrency."""

from __future__ import annotations

import json
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest
from fastapi.testclient import TestClient

from conftest import tick_until, wait_command_via_ticks
from personal_quant.api import create_app
from personal_quant.commands import DEMO_ECHO, ORDER_SUBMIT, CommandConflict, CommandStore, make_envelope
from personal_quant.config import Settings
from personal_quant.worker import Worker


def _rows(settings: Settings, sql: str, params: tuple[object, ...] = ()) -> list[sqlite3.Row]:
    con = sqlite3.connect(settings.db_path)
    con.row_factory = sqlite3.Row
    try:
        return con.execute(sql, params).fetchall()
    finally:
        con.close()


def _order_payload(client_order_id: str, *, quantity: int = 100, price: int = 1000) -> dict[str, Any]:
    return {"client_order_id": client_order_id, "symbol": "600000", "side": "BUY",
            "quantity": quantity, "limit_price_cents": price}


def _parallel_posts(settings: Settings, bodies: list[dict[str, Any]]) -> list[tuple[int, dict[str, Any], int]]:
    barrier = threading.Barrier(len(bodies))

    def one(index: int) -> tuple[int, dict[str, Any], int]:
        with TestClient(create_app(settings)) as client:
            barrier.wait(timeout=10)
            response = client.post("/api/v1/commands", json=bodies[index])
            return response.status_code, response.json(), index

    with ThreadPoolExecutor(max_workers=len(bodies)) as pool:
        return list(pool.map(one, range(len(bodies))))


def test_request_id_conflict_keeps_original_command_and_audits(
    worker: Worker, client: TestClient, settings: Settings
) -> None:
    first = {"kind": DEMO_ECHO, "payload": {"value": "original"},
             "request_id": "fixed-request-id", "idempotency_key": "request-id-idem-a"}
    r = client.post("/api/v1/commands", json=first)
    assert r.status_code == 202, r.text

    second = {"kind": DEMO_ECHO, "payload": {"value": "replacement"},
              "request_id": "fixed-request-id", "idempotency_key": "request-id-idem-b"}
    conflict = client.post("/api/v1/commands", json=second)
    assert conflict.status_code == 409
    assert conflict.json()["detail"]["code"] == "REQUEST_ID_CONFLICT"

    store = CommandStore(settings.runtime_dir)
    inbox_files = store.list_inbox()
    assert len(inbox_files) == 1
    assert json.loads(inbox_files[0].read_text(encoding="utf-8"))["payload"]["value"] == "original"

    done = wait_command_via_ticks(worker, client, "fixed-request-id")
    assert done["status"] == "done" and done["result"]["value"] == "original"
    tick_until(worker, lambda: len(_rows(
        settings, "SELECT * FROM audit_log WHERE event_type='IDEMPOTENCY_CONFLICT'")) == 1)
    audits = _rows(settings, "SELECT * FROM audit_log WHERE event_type='IDEMPOTENCY_CONFLICT'")
    payload = json.loads(audits[0]["payload_json"])
    assert payload["code"] == "REQUEST_ID_CONFLICT"
    assert payload["existing_request_id"] == "fixed-request-id"
    assert payload["stage"] == "inbox_create"
    assert len(_rows(settings, "SELECT * FROM command_log")) == 1
    assert _rows(settings, "SELECT status FROM command_log")[0]["status"] == "APPLIED"


def test_same_idempotency_key_different_content_sequential_is_audited(
    worker: Worker, client: TestClient, settings: Settings
) -> None:
    first = {"kind": DEMO_ECHO, "payload": {"value": "one"},
             "request_id": "idem-seq-1", "idempotency_key": "shared-key"}
    assert client.post("/api/v1/commands", json=first).status_code == 202
    second = {"kind": DEMO_ECHO, "payload": {"value": "two"},
              "request_id": "idem-seq-2", "idempotency_key": "shared-key"}
    conflict = client.post("/api/v1/commands", json=second)
    assert conflict.status_code == 409
    assert conflict.json()["detail"]["code"] == "IDEMPOTENCY_CONFLICT"
    done = wait_command_via_ticks(worker, client, "idem-seq-1")
    assert done["status"] == "done" and done["result"]["value"] == "one"
    tick_until(worker, lambda: len(_rows(
        settings, "SELECT * FROM audit_log WHERE event_type='IDEMPOTENCY_CONFLICT'")) == 1)
    audit = _rows(settings, "SELECT * FROM audit_log WHERE event_type='IDEMPOTENCY_CONFLICT'")[0]
    payload = json.loads(audit["payload_json"])
    assert payload["code"] == "IDEMPOTENCY_CONFLICT"
    assert payload["existing_request_id"] == "idem-seq-1"
    assert len(_rows(settings, "SELECT * FROM command_conflicts")) == 1
    assert len(_rows(settings, "SELECT * FROM command_log")) == 1


def test_concurrent_same_idempotency_key_different_content_has_one_winner(
    worker: Worker, settings: Settings
) -> None:
    bodies = [
        {"kind": ORDER_SUBMIT, "payload": _order_payload(f"idem-race-client-{i}", quantity=100 + i),
         "request_id": f"idem-race-rid-{i}", "idempotency_key": "idem-race-key"}
        for i in range(8)
    ]
    results = _parallel_posts(settings, bodies)
    assert sum(status == 202 for status, _, _ in results) == 1
    conflicts = [response for status, response, _ in results if status == 409]
    assert len(conflicts) == 7
    for response in conflicts:
        assert response["detail"]["code"] == "IDEMPOTENCY_CONFLICT"

    store = CommandStore(settings.runtime_dir)
    assert len(store.list_inbox()) == 1
    winner_index = next(index for status, _, index in results if status == 202)
    winner_file = store.list_inbox()[0]
    stored = json.loads(winner_file.read_text(encoding="utf-8"))
    assert stored["request_id"] == f"idem-race-rid-{winner_index}"
    assert stored["payload"]["quantity"] == 100 + winner_index

    tick_until(worker, lambda: len(_rows(
        settings, "SELECT * FROM audit_log WHERE event_type='IDEMPOTENCY_CONFLICT'")) == 7)
    assert len(_rows(settings, "SELECT * FROM orders")) == 1
    assert len(_rows(settings, "SELECT * FROM trades")) == 1
    assert len(_rows(settings, "SELECT * FROM cash_ledger")) == 1
    assert len(_rows(settings, "SELECT * FROM command_log WHERE status='APPLIED'")) == 1
    assert len(_rows(settings, "SELECT * FROM command_conflicts")) == 7
    audits = _rows(settings, "SELECT * FROM audit_log WHERE event_type='IDEMPOTENCY_CONFLICT'")
    assert all(json.loads(row["payload_json"])["code"] == "IDEMPOTENCY_CONFLICT" for row in audits)
    assert all(json.loads(row["payload_json"])["existing_request_id"] == f"idem-race-rid-{winner_index}"
               for row in audits)


def test_concurrent_same_request_id_different_commands_has_one_winner(
    worker: Worker, settings: Settings
) -> None:
    bodies = [
        {"kind": DEMO_ECHO, "payload": {"value": i},
         "request_id": "shared-request-id", "idempotency_key": f"shared-rid-idem-{i}"}
        for i in range(8)
    ]
    results = _parallel_posts(settings, bodies)
    assert sum(status == 202 for status, _, _ in results) == 1
    conflicts = [response for status, response, _ in results if status == 409]
    assert len(conflicts) == 7
    assert all(response["detail"]["code"] == "REQUEST_ID_CONFLICT" for response in conflicts)

    store = CommandStore(settings.runtime_dir)
    assert len(store.list_inbox()) == 1
    winner_index = next(index for status, _, index in results if status == 202)
    stored = json.loads(store.list_inbox()[0].read_text(encoding="utf-8"))
    assert stored["payload"]["value"] == winner_index
    assert stored["idempotency_key"] == f"shared-rid-idem-{winner_index}"
    assert len(list(store.idempotency.glob("*.json"))) == 1

    tick_until(worker, lambda: len(_rows(
        settings, "SELECT * FROM audit_log WHERE event_type='IDEMPOTENCY_CONFLICT'")) == 7)
    rows = _rows(settings, "SELECT * FROM command_log")
    assert len(rows) == 1 and rows[0]["status"] == "APPLIED"
    assert json.loads(rows[0]["result_json"])["value"] == winner_index
    # command_conflicts is keyed by request_id, so all seven same-rid conflicts collapse
    # into one latest-conflict row; every individual rejection is still in audit_log.
    conflict_rows = _rows(settings, "SELECT * FROM command_conflicts")
    assert len(conflict_rows) == 1 and conflict_rows[0]["error"] == "REQUEST_ID_CONFLICT"
    audits = _rows(settings, "SELECT * FROM audit_log WHERE event_type='IDEMPOTENCY_CONFLICT'")
    assert all(json.loads(row["payload_json"])["code"] == "REQUEST_ID_CONFLICT" for row in audits)


def test_concurrent_identical_commands_deduplicate_to_one_primary(
    worker: Worker, settings: Settings
) -> None:
    bodies = [
        {"kind": DEMO_ECHO, "payload": {"value": "same"}, "request_id": f"same-content-rid-{i}",
         "idempotency_key": "same-content-key"}
        for i in range(8)
    ]
    results = _parallel_posts(settings, bodies)
    assert all(status == 202 for status, _, _ in results)
    primary_ids = {response["request_id"] for _, response, _ in results}
    assert len(primary_ids) == 1
    store = CommandStore(settings.runtime_dir)
    assert len(store.list_inbox()) == 1
    assert store.list_inbox()[0].name == f"{next(iter(primary_ids))}.json"

    wait_command_via_ticks(worker, TestClient(create_app(settings)), next(iter(primary_ids)))
    assert len(_rows(settings, "SELECT * FROM command_log WHERE status='APPLIED'")) == 1
    assert len(_rows(settings, "SELECT * FROM audit_log WHERE event_type='IDEMPOTENCY_CONFLICT'")) == 0
    assert len(_rows(settings, "SELECT * FROM command_conflicts")) == 0


def test_concurrent_same_client_order_id_different_content_rejects_all_but_one(
    worker: Worker, settings: Settings
) -> None:
    bodies = [
        {"kind": ORDER_SUBMIT, "payload": _order_payload("same-client-order", quantity=100 + i),
         "request_id": f"client-race-rid-{i}", "idempotency_key": f"client-race-idem-{i}"}
        for i in range(8)
    ]
    results = _parallel_posts(settings, bodies)
    assert all(status == 202 for status, _, _ in results)
    tick_until(worker, lambda: len(_rows(
        settings, "SELECT * FROM command_log WHERE status IN ('APPLIED','REJECTED')")) == 8)

    rows = {row["request_id"]: row for row in _rows(settings, "SELECT * FROM command_log")}
    assert len([row for row in rows.values() if row["status"] == "APPLIED"]) == 1
    rejected = [row for row in rows.values() if row["status"] == "REJECTED"]
    assert len(rejected) == 7
    assert all(row["error"] == "CLIENT_ORDER_ID_CONFLICT" for row in rejected)
    assert len(_rows(settings, "SELECT * FROM orders")) == 1
    assert len(_rows(settings, "SELECT * FROM trades")) == 1
    assert len(_rows(settings, "SELECT * FROM cash_ledger")) == 1
    acct = _rows(settings, "SELECT * FROM accounts WHERE id='paper-default'")[0]
    assert int(acct["cash_cents"]) == int(acct["initial_cash_cents"]) - 100 * 1000
    audits = _rows(settings, "SELECT * FROM audit_log WHERE event_type='IDEMPOTENCY_CONFLICT'")
    assert len(audits) == 7
    assert all(json.loads(row["payload_json"])["code"] == "CLIENT_ORDER_ID_CONFLICT" for row in audits)
    assert all(json.loads(row["payload_json"])["client_order_id"] == "same-client-order" for row in audits)


def test_store_submit_conflict_does_not_overwrite_target(tmp_path: Any) -> None:
    # Direct store-level identity check (the API path is covered above).
    store = CommandStore(tmp_path / "runtime")
    original = make_envelope(DEMO_ECHO, {"value": "keep"}, request_id="store-fixed", idempotency_key="store-key-a")
    store.submit(original)
    replacement = make_envelope(DEMO_ECHO, {"value": "overwrite"}, request_id="store-fixed", idempotency_key="store-key-b")
    with pytest.raises(CommandConflict) as excinfo:
        store.submit(replacement)
    assert excinfo.value.code == "REQUEST_ID_CONFLICT"
    files = store.list_inbox()
    assert len(files) == 1
    assert json.loads(files[0].read_text(encoding="utf-8"))["payload"]["value"] == "keep"
    assert len(list(store.idempotency.glob("*.json"))) == 1
