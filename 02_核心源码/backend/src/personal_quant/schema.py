"""Minimal M0 SQLite schema for the reliability / kill-switch prototype.

This is deliberately narrower than the full logical schema in ARCHITECTURE §5.2.
All money is stored as integer cents; quantities are integer shares (A-share lots).
"""

from __future__ import annotations

SCHEMA_VERSION = 6

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS accounts (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    initial_cash_cents INTEGER NOT NULL CHECK(initial_cash_cents >= 0),
    cash_cents INTEGER NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id TEXT NOT NULL REFERENCES accounts(id),
    client_order_id TEXT NOT NULL,
    request_id TEXT,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL CHECK(side IN ('BUY', 'SELL')),
    quantity INTEGER NOT NULL CHECK(quantity > 0),
    limit_price_cents INTEGER NOT NULL CHECK(limit_price_cents > 0),
    status TEXT NOT NULL CHECK(status IN ('PENDING', 'SUBMITTED', 'FILLED', 'CANCELLED', 'REJECTED')),
    reason TEXT,
    created_at TEXT NOT NULL,
    submitted_at TEXT,
    closed_at TEXT,
    UNIQUE(account_id, client_order_id)
);

CREATE TABLE IF NOT EXISTS trades (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id INTEGER NOT NULL REFERENCES orders(id),
    account_id TEXT NOT NULL REFERENCES accounts(id),
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    price_cents INTEGER NOT NULL,
    notional_cents INTEGER NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS positions (
    account_id TEXT NOT NULL REFERENCES accounts(id),
    symbol TEXT NOT NULL,
    quantity INTEGER NOT NULL CHECK(quantity >= 0),
    cost_cents INTEGER NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY(account_id, symbol)
);

CREATE TABLE IF NOT EXISTS cash_ledger (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id TEXT NOT NULL REFERENCES accounts(id),
    request_id TEXT,
    delta_cents INTEGER NOT NULL,
    balance_cents INTEGER NOT NULL,
    kind TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS risk_decisions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id INTEGER NOT NULL REFERENCES orders(id),
    request_id TEXT,
    decision TEXT NOT NULL CHECK(decision IN ('ALLOW', 'REJECT')),
    reason TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS command_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id TEXT NOT NULL UNIQUE,
    idempotency_key TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('ACCEPTED', 'APPLIED', 'FAILED', 'REJECTED')),
    attempts INTEGER NOT NULL DEFAULT 0,
    result_json TEXT,
    error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_type TEXT NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL CHECK(status IN ('PENDING', 'RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELLED')),
    payload_json TEXT NOT NULL,
    lease_owner TEXT,
    lease_expires_at TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    result_json TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS request_aliases (
    request_id TEXT PRIMARY KEY,
    primary_request_id TEXT NOT NULL,
    created_at TEXT NOT NULL
);

-- Rejected duplicate identities (same request_id/idempotency key/client_order_id with
-- different content). They never receive business effects but remain queryable.
CREATE TABLE IF NOT EXISTS command_conflicts (
    request_id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL,
    kind TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    error TEXT NOT NULL,
    existing_request_id TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS kill_switch_state (
    id INTEGER PRIMARY KEY CHECK(id = 1),
    active INTEGER NOT NULL CHECK(active IN (0, 1)),
    generation INTEGER NOT NULL DEFAULT 0,
    request_id TEXT,
    reason TEXT,
    activated_at TEXT,
    reset_at TEXT,
    reset_reason TEXT,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS audit_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_type TEXT NOT NULL,
    actor TEXT NOT NULL,
    request_id TEXT,
    payload_json TEXT,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS compute_runs (
    request_id TEXT PRIMARY KEY,
    job_id INTEGER,
    status TEXT NOT NULL CHECK(status IN ('RUNNING', 'CANCELLED', 'SUCCEEDED', 'FAILED', 'ORPHANED')),
    pid INTEGER,
    heartbeat_at TEXT,
    started_at TEXT NOT NULL,
    ended_at TEXT,
    detail TEXT
);

-- M1: research market-data catalogue. Only the worker writes these tables; ingestion
-- workers may produce quarantined artifacts, but only the worker registers a dataset.
CREATE TABLE IF NOT EXISTS datasets (
    dataset_version TEXT PRIMARY KEY,
    market TEXT NOT NULL,
    asset TEXT NOT NULL,
    timeframe TEXT NOT NULL,
    adjust_mode TEXT NOT NULL CHECK(adjust_mode IN ('none', 'qfq', 'hfq')),
    start_date TEXT NOT NULL,
    end_date TEXT NOT NULL,
    row_count INTEGER NOT NULL CHECK(row_count > 0),
    symbol_count INTEGER NOT NULL CHECK(symbol_count > 0),
    content_hash TEXT NOT NULL,
    quality_status TEXT NOT NULL CHECK(quality_status IN ('PASSED', 'PASSED_WITH_WARNINGS')),
    manifest_path TEXT NOT NULL,
    manifest_sha256 TEXT NOT NULL,
    source_summary_json TEXT NOT NULL,
    coverage_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    registered_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS ingest_runs (
    request_id TEXT PRIMARY KEY,
    job_id INTEGER,
    dataset_version TEXT REFERENCES datasets(dataset_version),
    status TEXT NOT NULL CHECK(status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELLED')),
    error_code TEXT,
    detail_json TEXT,
    manifest_path TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

-- M1-08: point-in-time rule sets. A version has both an effective date (when it applies)
-- and a publication date (when it became known); queries filter on both.
CREATE TABLE IF NOT EXISTS rule_sets (
    rule_set_id TEXT NOT NULL,
    version INTEGER NOT NULL CHECK(version >= 1),
    name TEXT NOT NULL,
    scope TEXT NOT NULL,
    effective_from TEXT NOT NULL,
    published_at TEXT NOT NULL,
    source TEXT NOT NULL,
    source_url TEXT,
    description TEXT,
    rules_json TEXT NOT NULL,
    rules_hash TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY(rule_set_id, version)
);

CREATE TABLE IF NOT EXISTS universe_snapshots (
    snapshot_id TEXT PRIMARY KEY,
    universe_name TEXT NOT NULL,
    asof_date TEXT NOT NULL,
    published_at TEXT NOT NULL,
    rule_set_id TEXT NOT NULL,
    rule_set_version INTEGER NOT NULL,
    source TEXT NOT NULL,
    source_url TEXT,
    description TEXT,
    constituents_json TEXT NOT NULL,
    constituents_hash TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(rule_set_id, rule_set_version) REFERENCES rule_sets(rule_set_id, version)
);

-- M2: research strategy runs. These records are declarative outputs only; no row in
-- orders/trades/positions/cash_ledger is written by a strategy run.
CREATE TABLE IF NOT EXISTS strategy_runs (
    request_id TEXT PRIMARY KEY,
    strategy_id TEXT NOT NULL,
    strategy_version TEXT NOT NULL,
    lifecycle TEXT NOT NULL CHECK(lifecycle = 'research'),
    parameters_json TEXT NOT NULL,
    parameters_hash TEXT NOT NULL,
    input_kind TEXT NOT NULL CHECK(input_kind IN ('synthetic', 'dataset')),
    dataset_version TEXT,
    input_spec_json TEXT NOT NULL,
    input_hash TEXT NOT NULL,
    as_of TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('SUCCEEDED', 'FAILED', 'CANCELLED')),
    result_json TEXT,
    signals_hash TEXT,
    error_code TEXT,
    error_detail TEXT,
    implementation_fingerprint TEXT,
    implementation_fingerprint_algorithm TEXT,
    build_git_commit TEXT,
    execution_identity_json TEXT,
    execution_identity_hash TEXT,
    runtime_identity_hash TEXT,
    error_category TEXT,
    error_summary TEXT,
    cancel_reason TEXT,
    created_at TEXT NOT NULL,
    completed_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_orders_account_status ON orders(account_id, status);
CREATE INDEX IF NOT EXISTS idx_orders_request ON orders(request_id);
CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status, lease_expires_at);
CREATE INDEX IF NOT EXISTS idx_trades_account ON trades(account_id);
CREATE INDEX IF NOT EXISTS idx_datasets_created ON datasets(created_at);
CREATE INDEX IF NOT EXISTS idx_rule_sets_effective ON rule_sets(rule_set_id, effective_from, published_at);
CREATE INDEX IF NOT EXISTS idx_universe_name_asof ON universe_snapshots(universe_name, asof_date, published_at);
CREATE INDEX IF NOT EXISTS idx_strategy_runs_created ON strategy_runs(created_at);
CREATE INDEX IF NOT EXISTS idx_strategy_runs_strategy ON strategy_runs(strategy_id, strategy_version, created_at);
"""

PRAGMA_SETUP_SQL = (
    "PRAGMA journal_mode=WAL",
    "PRAGMA synchronous=FULL",
    "PRAGMA foreign_keys=ON",
)

DEFAULT_ACCOUNT_ID = "paper-default"
DEFAULT_ACCOUNT_NAME = "M0 模拟演示账户 (虚拟资金)"
DEFAULT_INITIAL_CASH_CENTS = 1_000_000_000  # ¥10,000,000.00 — virtual only
