"""Unit tests for settings, command envelopes, storage primitives and transactions."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from personal_quant.commands import (
    COMPUTE_SLEEP,
    DEMO_ECHO,
    ORDER_SUBMIT,
    CommandError,
    CommandStore,
    canonical_payload_hash,
    make_envelope,
)
from personal_quant.config import load_settings
from personal_quant.db import (
    RetryExhausted,
    connect_ro,
    connect_rw,
    init_schema,
    quick_check,
    write_transaction,
)
from personal_quant.fsutil import atomic_write_json


def test_env_overrides_runtime_and_derived_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    runtime = tmp_path / "env runtime"
    monkeypatch.setenv("PQ_RUNTIME_DIR", str(runtime))
    s = load_settings()
    assert s.runtime_dir == runtime
    assert s.db_path == runtime / "personal_quant.sqlite3"
    assert s.environment == "m0"
    assert s.max_concurrent == 2
    assert s.commands_dir == runtime / "commands"


def test_atomic_json_roundtrip(tmp_path: Path) -> None:
    p = tmp_path / "nested" / "x.json"
    p.parent.mkdir()
    atomic_write_json(p, {"中文": [1, 2, 3], "ok": True})
    assert p.exists()
    assert not list(p.parent.glob("*.tmp"))
    assert p.read_text(encoding="utf-8").startswith("{")


def test_command_validation_and_hash_stability() -> None:
    env = make_envelope(DEMO_ECHO, {"value": {"b": 1, "a": [1, 2]}}, request_id="req-1", idempotency_key="idem-1")
    assert env["request_id"] == "req-1"
    assert env["idempotency_key"] == "idem-1"
    assert canonical_payload_hash(DEMO_ECHO, env["payload"]) == canonical_payload_hash(DEMO_ECHO, env["payload"])
    order = make_envelope(ORDER_SUBMIT, {"client_order_id": "c1", "symbol": "600000", "side": "BUY",
                                         "quantity": 100, "limit_price_cents": 1000})
    assert order["payload"]["account_id"] == "paper-default"
    assert order["payload"]["symbol"] == "600000"
    for bad in (
        {"client_order_id": "c1", "symbol": "600000", "side": "HOLD", "quantity": 100, "limit_price_cents": 1000},
        {"client_order_id": "c1", "symbol": "600000", "side": "BUY", "quantity": 0, "limit_price_cents": 1000},
        {"client_order_id": "c1", "symbol": "600000", "side": "BUY", "quantity": 100, "limit_price_cents": True},
    ):
        with pytest.raises(CommandError):
            make_envelope(ORDER_SUBMIT, bad)
    with pytest.raises(CommandError):
        make_envelope(COMPUTE_SLEEP, {"seconds": 0})
    with pytest.raises(CommandError):
        make_envelope(COMPUTE_SLEEP, {"seconds": 3601})
    with pytest.raises(CommandError):
        make_envelope("unknown.kind", {})


def test_command_store_claims_and_archives(tmp_path: Path) -> None:
    store = CommandStore(tmp_path / "runtime")
    env = make_envelope(DEMO_ECHO, {"value": "hello"}, request_id="req-store-1", idempotency_key="idem-store-1")
    p = store.submit(env)
    assert list(store.list_inbox()) == [p]
    working = store.claim(p, env["request_id"])
    assert not p.exists()
    assert working.parent == store.processing
    assert working.name.startswith(env["request_id"] + ".") and working != store.processing / f"{env['request_id']}.json"
    store.finish(working, ok=True)
    assert (store.done / working.name).exists()
    assert list(store.list_inbox()) == []


def test_schema_ro_query_only_and_rw_transaction_rollback(tmp_path: Path) -> None:
    db = tmp_path / "db.sqlite3"
    con = connect_rw(db, busy_timeout_ms=100)
    init_schema(con)
    assert quick_check(con) is None  # raises sqlite3.DatabaseError unless PRAGMA quick_check == ok
    before = con.execute("SELECT cash_cents FROM accounts WHERE id='paper-default'").fetchone()["cash_cents"]
    assert isinstance(before, int)
    with pytest.raises(ValueError):
        def boom(c: sqlite3.Connection) -> None:
            c.execute("UPDATE accounts SET cash_cents=? WHERE id='paper-default'", (before - 1,))
            raise ValueError("rollback me")
        write_transaction(con, boom, max_retries=0)
    assert con.execute("SELECT cash_cents FROM accounts WHERE id='paper-default'").fetchone()["cash_cents"] == before

    ro = connect_ro(db, busy_timeout_ms=100)
    try:
        with pytest.raises(sqlite3.OperationalError):
            ro.execute("UPDATE accounts SET cash_cents=1 WHERE id='paper-default'")
        with pytest.raises(sqlite3.OperationalError):
            ro.execute("CREATE TABLE should_not_exist(x)")
    finally:
        ro.close()
        con.close()


def test_write_transaction_busy_retry_is_bounded(tmp_path: Path) -> None:
    db = tmp_path / "busy.sqlite3"
    holder = connect_rw(db, busy_timeout_ms=50)
    init_schema(holder)
    holder.execute("BEGIN IMMEDIATE")
    try:
        contender = connect_rw(db, busy_timeout_ms=10)
        try:
            with pytest.raises(RetryExhausted) as info:
                def noop(c: sqlite3.Connection) -> None:
                    c.execute("UPDATE accounts SET cash_cents=cash_cents WHERE id='paper-default'")
                write_transaction(contender, noop, max_retries=1, retry_base_ms=2, sleep_fn=lambda _: None)
            assert info.value.attempts == 2
            assert info.value.retryable is True
        finally:
            contender.close()
    finally:
        holder.execute("ROLLBACK")
        holder.close()
