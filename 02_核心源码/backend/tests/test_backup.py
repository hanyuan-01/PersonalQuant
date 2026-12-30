"""M0-06 acceptance: online SQLite backup with a read-only source connection and quick_check."""

from __future__ import annotations

import sqlite3

import pytest
from fastapi.testclient import TestClient

from conftest import submit, wait_command_via_ticks
from personal_quant.backup import backup_database
from personal_quant.config import Settings
from personal_quant.worker import Worker


def test_online_backup_is_quick_check_clean_and_restorable(
    worker: Worker, client: TestClient, settings: Settings
) -> None:
    # Create a little durable state first (a submitted paper order and its cash ledger).
    rid = submit(
        client,
        "paper.order.submit",
        {"client_order_id": "backup-seed", "symbol": "600000", "side": "BUY", "quantity": 100,
         "limit_price_cents": 1000},
        idempotency_key="backup-seed-idem",
    )
    c = wait_command_via_ticks(worker, client, rid)
    assert c["status"] == "done", c

    dest = settings.runtime_dir / "backups" / "m0-online.sqlite3"
    result = backup_database(settings.db_path, dest)
    assert result["quick_check"] == "ok"
    assert dest.exists() and result["bytes"] > 0
    assert len(result["sha256"]) == 64

    con = sqlite3.connect(str(dest))
    try:
        assert con.execute("PRAGMA quick_check").fetchone()[0] == "ok"
        assert con.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 1
        assert con.execute("SELECT COUNT(*) FROM cash_ledger").fetchone()[0] == 1
        assert con.execute("SELECT status FROM orders").fetchone()[0] == "FILLED"
    finally:
        con.close()

    with pytest.raises(FileExistsError):
        backup_database(settings.db_path, dest)
