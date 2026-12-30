"""Simulated OrderGateway: the only prototype path that mutates paper orders/cash/positions."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable
from typing import Any

from .control import EmergencyGate, KillSwitchActive, _active_check
from .db import write_transaction
from .timeutil import utc_now_iso


class OrderRejected(RuntimeError):
    """Deterministic risk/validation rejection; no partial mutation is committed."""

    def __init__(self, code: str, detail: str = "") -> None:
        self.code = code
        super().__init__(code if not detail else f"{code}: {detail}")


def _order_view(row: sqlite3.Row, *, replay: bool = False) -> dict[str, Any]:
    return {
        "order_id": int(row["id"]),
        "account_id": row["account_id"],
        "client_order_id": row["client_order_id"],
        "symbol": row["symbol"],
        "side": row["side"],
        "quantity": int(row["quantity"]),
        "limit_price_cents": int(row["limit_price_cents"]),
        "status": row["status"],
        "reason": row["reason"],
        "submitted_at": row["submitted_at"],
        "closed_at": row["closed_at"],
        "amount_cents": int(row["quantity"]) * int(row["limit_price_cents"]),
        "idempotent_replay": replay,
    }


class OrderGateway:
    """All submit() calls re-check the latch under the same mutex used by control_watch."""

    def __init__(self, con: sqlite3.Connection, gate: EmergencyGate, *, max_retries: int = 5,
                 retry_base_ms: int = 50) -> None:
        self.con = con
        self.gate = gate
        self.max_retries = max_retries
        self.retry_base_ms = retry_base_ms

    def _assert_allowed(self) -> None:
        if self.gate.is_latched() or _active_check(self.con):
            raise KillSwitchActive()

    def _apply_order(self, con: sqlite3.Connection, request_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        account = con.execute("SELECT * FROM accounts WHERE id=?", (payload["account_id"],)).fetchone()
        if account is None:
            raise OrderRejected("ACCOUNT_NOT_FOUND")
        account_id = payload["account_id"]
        symbol = payload["symbol"]
        side = payload["side"]
        quantity = int(payload["quantity"])
        price = int(payload["limit_price_cents"])
        amount = quantity * price
        now = utc_now_iso()
        if side == "BUY":
            if amount > int(account["cash_cents"]):
                raise OrderRejected("INSUFFICIENT_CASH")
        else:
            position = con.execute(
                "SELECT * FROM positions WHERE account_id=? AND symbol=?", (account_id, symbol)
            ).fetchone()
            if position is None or int(position["quantity"]) < quantity:
                raise OrderRejected("INSUFFICIENT_POSITION")
        cur = con.execute(
            """INSERT INTO orders(account_id, client_order_id, request_id, symbol, side, quantity,
                                  limit_price_cents, status, reason, created_at, submitted_at, closed_at)
               VALUES (?,?,?,?,?,?,?,'FILLED','M0_IMMEDIATE_SIMULATED_FILL',?,?,?)""",
            (account_id, payload["client_order_id"], request_id, symbol, side, quantity, price, now, now, now),
        )
        assert cur.lastrowid is not None
        order_id = int(cur.lastrowid)
        con.execute(
            "INSERT INTO risk_decisions(order_id, request_id, decision, reason, created_at) VALUES (?,?,?,?,?)",
            (order_id, request_id, "ALLOW", "M0_PROTOTYPE_PRECHECK_OK", now),
        )
        con.execute(
            """INSERT INTO trades(order_id, account_id, symbol, side, quantity, price_cents, notional_cents, created_at)
               VALUES (?,?,?,?,?,?,?,?)""",
            (order_id, account_id, symbol, side, quantity, price, amount, now),
        )
        if side == "BUY":
            new_balance = int(account["cash_cents"]) - amount
            con.execute("UPDATE accounts SET cash_cents=? WHERE id=?", (new_balance, account_id))
            con.execute(
                "INSERT INTO cash_ledger(account_id, request_id, delta_cents, balance_cents, kind, created_at) VALUES (?,?,?,?,?,?)",
                (account_id, request_id, -amount, new_balance, "BUY_SETTLEMENT", now),
            )
            con.execute(
                """INSERT INTO positions(account_id, symbol, quantity, cost_cents, updated_at) VALUES (?,?,?,?,?)
                   ON CONFLICT(account_id, symbol) DO UPDATE SET
                     quantity = positions.quantity + excluded.quantity,
                     cost_cents = positions.cost_cents + excluded.cost_cents,
                     updated_at = excluded.updated_at""",
                (account_id, symbol, quantity, amount, now),
            )
        else:
            position = con.execute(
                "SELECT * FROM positions WHERE account_id=? AND symbol=?", (account_id, symbol)
            ).fetchone()
            assert position is not None
            old_qty = int(position["quantity"])
            new_qty = old_qty - quantity
            new_cost = 0 if new_qty == 0 else int(int(position["cost_cents"]) * new_qty / old_qty)
            con.execute(
                "UPDATE positions SET quantity=?, cost_cents=?, updated_at=? WHERE account_id=? AND symbol=?",
                (new_qty, new_cost, now, account_id, symbol),
            )
            new_balance = int(account["cash_cents"]) + amount
            con.execute("UPDATE accounts SET cash_cents=? WHERE id=?", (new_balance, account_id))
            con.execute(
                "INSERT INTO cash_ledger(account_id, request_id, delta_cents, balance_cents, kind, created_at) VALUES (?,?,?,?,?,?)",
                (account_id, request_id, amount, new_balance, "SELL_SETTLEMENT", now),
            )
        row = con.execute("SELECT * FROM orders WHERE id=?", (order_id,)).fetchone()
        assert row is not None
        return _order_view(row)

    def apply_in_transaction(self, con: sqlite3.Connection, request_id: str, idempotency_key: str,
                             payload: dict[str, Any]) -> dict[str, Any]:
        """Apply one simulated order inside a caller-owned transaction.

        The worker uses this path so the order, trade, cash/position/ledger mutation,
        command completion row and audit row share one COMMIT. No nested transaction is
        opened here; any exception is rolled back by the caller.
        """
        del idempotency_key  # command identity is checked by the worker/command log
        existing = con.execute(
            "SELECT * FROM orders WHERE account_id=? AND client_order_id=?",
            (payload["account_id"], payload["client_order_id"]),
        ).fetchone()
        if existing is not None:
            expected = {
                "symbol": payload["symbol"],
                "side": payload["side"],
                "quantity": int(payload["quantity"]),
                "limit_price_cents": int(payload["limit_price_cents"]),
            }
            mismatched = [key for key, value in expected.items() if existing[key] != value]
            if mismatched:
                raise OrderRejected(
                    "CLIENT_ORDER_ID_CONFLICT",
                    f"existing order {int(existing['id'])} differs in {', '.join(mismatched)}",
                )
            return _order_view(existing, replay=True)
        if self.gate.is_latched() or _active_check(con):
            raise KillSwitchActive()
        return self._apply_order(con, request_id, payload)

    def _record_conflict_audit(self, request_id: str, payload: dict[str, Any], detail: str) -> None:
        now = utc_now_iso()
        event = {
            "code": "CLIENT_ORDER_ID_CONFLICT",
            "scope": "client_order_id",
            "account_id": payload["account_id"],
            "client_order_id": payload["client_order_id"],
            "detail": detail,
        }

        def op(con: sqlite3.Connection) -> None:
            con.execute(
                "INSERT INTO audit_log(event_type, actor, request_id, payload_json, created_at) VALUES (?,?,?,?,?)",
                ("IDEMPOTENCY_CONFLICT", "gateway", request_id, json.dumps(event, ensure_ascii=False, sort_keys=True), now),
            )

        try:
            write_transaction(self.con, op, max_retries=self.max_retries, retry_base_ms=self.retry_base_ms)
        except sqlite3.Error:
            # The deterministic rejection still stands; worker paths persist the audit in
            # their own command-rejection transaction instead of relying on this helper.
            pass

    def submit(self, request_id: str, idempotency_key: str, payload: dict[str, Any], *,
               pre_submit_hook: Callable[[], None] | None = None) -> dict[str, Any]:
        # Test-only hook used by the M0 T-K2 concurrency proof. A real caller never passes it.
        # The pre-check below runs before the pause; the latch is checked again under gate.mu
        # after the hook returns, so a kill that arrives while the caller is paused still wins.
        if pre_submit_hook is not None:
            self._assert_allowed()
            pre_submit_hook()
        # Lock order: BEGIN IMMEDIATE (BUSY waits/retries outside gate.mu) -> gate.mu.
        # The gate covers the final latch re-check, business mutations and COMMIT, so
        # control_watch can arm immediately during DB contention but no fill can commit
        # after the latch is visible.
        def apply(con: sqlite3.Connection) -> dict[str, Any]:
            return self.apply_in_transaction(con, request_id, idempotency_key, payload)

        try:
            return write_transaction(
                self.con,
                apply,
                max_retries=self.max_retries,
                retry_base_ms=self.retry_base_ms,
                gate_mu=self.gate.mu,
            )
        except OrderRejected as exc:
            if exc.code == "CLIENT_ORDER_ID_CONFLICT":
                self._record_conflict_audit(request_id, payload, str(exc))
            raise
