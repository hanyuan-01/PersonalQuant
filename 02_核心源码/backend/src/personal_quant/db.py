"""SQLite connections, schema bootstrap, bounded busy retries and read-only helpers."""

from __future__ import annotations

import random
import sqlite3
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, TypeVar

from .schema import (
    DEFAULT_ACCOUNT_ID,
    DEFAULT_ACCOUNT_NAME,
    DEFAULT_INITIAL_CASH_CENTS,
    SCHEMA_SQL,
    SCHEMA_VERSION,
)
from .timeutil import utc_now_iso

T = TypeVar("T")


class RetryExhausted(RuntimeError):
    """A write transaction stayed BUSY/LOCKED across every bounded retry."""

    retryable = True

    def __init__(self, attempts: int, last_error: str, *, retriable: bool = True) -> None:
        self.attempts = attempts
        self.last_error = last_error
        self.retryable = retriable
        super().__init__(f"SQLite busy after {attempts} attempts: {last_error}")


def _is_busy(exc: sqlite3.Error) -> bool:
    text = str(exc).lower()
    code = getattr(exc, "sqlite_errorcode", None)
    return ("locked" in text or "busy" in text) or code in {5, 6}


def connect_rw(path: str | Path, *, busy_timeout_ms: int = 5000) -> sqlite3.Connection:
    """Worker-side connection. Callers own single-writer discipline."""
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(p), timeout=busy_timeout_ms / 1000.0, isolation_level=None, check_same_thread=False)
    con.row_factory = sqlite3.Row
    con.execute(f"PRAGMA busy_timeout={int(busy_timeout_ms)}")
    con.execute("PRAGMA foreign_keys=ON")
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=FULL")
    return con


def _ro_uri(path: Path) -> str:
    # pathlib.as_uri() yields file:///D:/... (properly percent-encoded); SQLite accepts it with uri=True.
    return path.resolve().as_uri() + "?mode=ro"


def connect_ro(path: str | Path, *, busy_timeout_ms: int = 5000) -> sqlite3.Connection:
    """API/readers: open mode=ro AND PRAGMA query_only=ON, so writes fail structurally."""
    p = Path(path)
    if not p.exists():
        raise FileNotFoundError(f"database does not exist: {p}")
    con = sqlite3.connect(_ro_uri(p), uri=True, timeout=busy_timeout_ms / 1000.0, isolation_level=None,
                          check_same_thread=False)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA query_only=ON")
    con.execute(f"PRAGMA busy_timeout={int(busy_timeout_ms)}")
    con.execute("PRAGMA foreign_keys=ON")
    return con


def quick_check(con: sqlite3.Connection) -> None:
    rows = con.execute("PRAGMA quick_check").fetchall()
    result = rows[0][0] if rows else None
    if result != "ok":
        raise sqlite3.DatabaseError(f"PRAGMA quick_check failed: {result!r}")


def _ensure_column(con: sqlite3.Connection, table: str, column: str, definition: str) -> None:
    """Additive migration for existing local databases; never drops legacy rows."""
    existing = {row[1] for row in con.execute(f"PRAGMA table_info({table})").fetchall()}
    if column not in existing:
        con.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")


def init_schema(con: sqlite3.Connection) -> None:
    """Create M0 tables / seed the demo account and inactive kill switch (idempotent)."""
    con.executescript(SCHEMA_SQL)
    # v5 added implementation identity; v6 adds the complete execution identity,
    # runtime hashes and failure/cancel display fields. Older rows keep NULL for
    # columns that were never observed, so we do not fabricate a fingerprint or
    # use legacy NULL rows to reject a newly recorded implementation.
    for column in (
        "implementation_fingerprint",
        "build_git_commit",
        "implementation_fingerprint_algorithm",
        "execution_identity_json",
        "execution_identity_hash",
        "runtime_identity_hash",
        "error_category",
        "error_summary",
        "cancel_reason",
    ):
        _ensure_column(con, "strategy_runs", column, "TEXT")
    # Create after the additive migration: on an old table the new columns do not
    # exist until above, and SCHEMA_SQL's CREATE TABLE IF NOT EXISTS is a no-op.
    con.execute("CREATE INDEX IF NOT EXISTS idx_strategy_runs_status ON strategy_runs(status, created_at)")
    now = utc_now_iso()
    con.execute(
        "INSERT OR IGNORE INTO accounts(id, name, initial_cash_cents, cash_cents, created_at) VALUES (?,?,?,?,?)",
        (DEFAULT_ACCOUNT_ID, DEFAULT_ACCOUNT_NAME, DEFAULT_INITIAL_CASH_CENTS, DEFAULT_INITIAL_CASH_CENTS, now),
    )
    con.execute(
        "INSERT OR IGNORE INTO kill_switch_state(id, active, generation, updated_at) VALUES (1, 0, 0, ?)",
        (now,),
    )
    con.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
    quick_check(con)


def retry_delay_seconds(retry_number: int, base_ms: int = 50, rng: random.Random | None = None) -> float:
    """retry_number starts at 1 for the first retry; full-jitter +/-10% around exponential delay."""
    jitter = (rng or random).uniform(-0.1, 0.1)
    return max(0.0, (base_ms * (2 ** (retry_number - 1))) / 1000.0 * (1.0 + jitter))


def write_transaction(
    con: sqlite3.Connection,
    fn: Callable[[sqlite3.Connection], T],
    *,
    max_retries: int = 5,
    retry_base_ms: int = 50,
    sleep_fn: Callable[[float], None] = time.sleep,
    rng: random.Random | None = None,
    gate_mu: Any | None = None,
    hold_gate_during_fn: bool = True,
    before_commit: Callable[[sqlite3.Connection], None] | None = None,
    after_commit: Callable[[T], None] | None = None,
) -> T:
    """Run fn under BEGIN IMMEDIATE; rollback whole transaction and retry only BUSY/LOCKED.

    Total attempts = 1 initial + max_retries. Delays default to 50/100/200/400/800 ms with jitter.
    Other exceptions (constraints, validation, application errors) are re-raised immediately.

    Lock order is always SQLite write lock first, optional emergency ``gate_mu`` second.
    BUSY waits and retry sleeps happen outside ``gate_mu`` so database contention can never
    block the emergency latch. With ``hold_gate_during_fn=False`` the gate covers only
    ``before_commit`` + COMMIT + ``after_commit``; the worker uses this to re-check the
    emergency latch atomically with COMMIT after its uncommitted business writes.
    """
    attempts = 0
    max_attempts = 1 + max_retries
    while True:
        attempts += 1
        try:
            con.execute("BEGIN IMMEDIATE")
            try:
                if gate_mu is not None and hold_gate_during_fn:
                    with gate_mu:
                        result = fn(con)
                        if before_commit is not None:
                            before_commit(con)
                        con.execute("COMMIT")
                        if after_commit is not None:
                            after_commit(result)
                        return result

                result = fn(con)
                if gate_mu is not None:
                    with gate_mu:
                        if before_commit is not None:
                            before_commit(con)
                        con.execute("COMMIT")
                        if after_commit is not None:
                            after_commit(result)
                        return result

                if before_commit is not None:
                    before_commit(con)
                con.execute("COMMIT")
                if after_commit is not None:
                    after_commit(result)
                return result
            except BaseException:
                if con.in_transaction:
                    try:
                        con.execute("ROLLBACK")
                    except sqlite3.Error:
                        pass
                raise
        except sqlite3.OperationalError as exc:
            if con.in_transaction:
                try:
                    con.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
            if not _is_busy(exc):
                raise
            if attempts >= max_attempts:
                raise RetryExhausted(attempts, str(exc), retriable=True) from exc
            sleep_fn(retry_delay_seconds(attempts, retry_base_ms, rng))


def row_to_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
    return dict(row) if row is not None else None
