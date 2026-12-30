"""Offline M2 strategy contract, as-of data, synthetic data, worker and CLI tests."""

from __future__ import annotations

import importlib.metadata
import io
import json
import math
import platform
import sqlite3
import sys
from collections.abc import Mapping
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pandas as pd
import pytest
from fastapi.testclient import TestClient

from conftest import submit, tick_until, wait_command_via_ticks
from personal_quant.api import create_app
from personal_quant.commands import STRATEGY_RUN
from personal_quant.config import Settings
from personal_quant.db import connect_ro, connect_rw, init_schema
from personal_quant.marketdata.contract import NORMALIZED_COLUMNS
from personal_quant.marketdata.store import DatasetStore
from personal_quant.strategy.builtin import (
    BollingerRsiMeanReversionStrategy,
    DualMovingAverageStrategy,
    _rsi,
)
from personal_quant.strategy.contract import (
    HistorySpec,
    Lifecycle,
    ParamSpec,
    Signal,
    StrategyContractError,
    StrategyError,
    StrategyLifecycleError,
    StrategyOutput,
    StrategyParameterError,
    StrategyRegistrationError,
    StrategyRunError,
    intents_from_signals,
    is_runnable_lifecycle,
    validate_lifecycle_transition,
    validate_params,
)
from personal_quant.strategy.data import AsOfDataView, StrategyContext, normalize_as_of
from personal_quant.strategy.engine import execute_strategy_run, run_strategy, strategy_run_from_row
from personal_quant.strategy.identity import (
    FINGERPRINT_ALGORITHM,
    UV_LOCK_PATH_ENV,
    build_git_commit,
    core_dependency_versions,
    execution_identity_hash,
    legacy_strategy_implementation_fingerprint,
    runtime_identity_hash,
    strategy_execution_identity,
    strategy_implementation_fingerprint,
    uv_lock_sha256,
)
from personal_quant.strategy.registry import StrategyRegistry, default_registry
from personal_quant.strategy.synthetic import SyntheticSpec, generate_synthetic_market
from personal_quant.strategy_cli import main as strategy_cli_main
from personal_quant.timeutil import utc_now_iso
from personal_quant.worker import SimulatedWorkerCrash, Worker

SYNTHETIC = {
    "kind": "synthetic",
    "symbols": ["600519", "000001", "300750"],
    "start_date": "2024-01-02",
    "end_date": "2024-03-29",
    "seed": 7,
}


def _params(**overrides: Any) -> dict[str, Any]:
    return {**overrides}


def _run_payload(strategy_id: str = "dual_ma", **overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "strategy_id": strategy_id,
        "parameters": {"short_window": 3, "long_window": 8},
        "input": SYNTHETIC,
    }
    payload.update(overrides)
    return payload


def test_parameter_contract_rejects_invalid_and_unknown_values() -> None:
    schema = {
        "window": ParamSpec("int", 5, minimum=2, maximum=20),
        "weight": ParamSpec("float", 0.5, minimum=0.0, maximum=1.0),
        "enabled": ParamSpec("bool", True),
        "mode": ParamSpec("str", "fast", choices=("fast", "slow")),
    }
    assert validate_params(schema, {}) == {"window": 5, "weight": 0.5, "enabled": True, "mode": "fast"}
    assert validate_params(schema, {"weight": 1}) == {"window": 5, "weight": 1.0, "enabled": True, "mode": "fast"}
    for bad in (
        {"unknown": 1},
        {"window": True},
        {"window": 2.0},
        {"window": 1},
        {"window": 21},
        {"weight": True},
        {"weight": float("nan")},
        {"weight": 1.1},
        {"enabled": 1},
        {"mode": "other"},
        "not-an-object",
    ):
        with pytest.raises(StrategyParameterError):
            validate_params(schema, bad)

    dual = DualMovingAverageStrategy()
    assert dual.validate_parameters({}) == {"short_window": 5, "long_window": 20, "target_weight": 0.5}
    with pytest.raises(StrategyParameterError):
        dual.validate_parameters({"short_window": 20, "long_window": 20})
    with pytest.raises(StrategyParameterError):
        BollingerRsiMeanReversionStrategy().validate_parameters({"entry_z": 1.0, "exit_z": 1.0})


def test_lifecycle_is_explicit_and_only_research_is_runnable() -> None:
    assert validate_lifecycle_transition("research", "backtested") is Lifecycle.BACKTESTED
    assert validate_lifecycle_transition(Lifecycle.BACKTESTED, Lifecycle.CANDIDATE) is Lifecycle.CANDIDATE
    with pytest.raises(StrategyLifecycleError):
        validate_lifecycle_transition(Lifecycle.RESEARCH, Lifecycle.LIVE)
    with pytest.raises(StrategyLifecycleError):
        validate_lifecycle_transition(Lifecycle.DISABLED, Lifecycle.RESEARCH)
    with pytest.raises(StrategyLifecycleError):
        validate_lifecycle_transition("unknown", "research")
    assert is_runnable_lifecycle(Lifecycle.RESEARCH) is True
    assert is_runnable_lifecycle(Lifecycle.PAPER) is False
    assert is_runnable_lifecycle("not-a-lifecycle") is False


def test_signal_and_output_contract() -> None:
    signal = Signal("600519", "2024-01-02T15:00:00+08:00", "BUY", 0.5, 0.1, "test")
    assert signal.to_dict()["target_weight"] == 0.5
    with pytest.raises(StrategyContractError):
        Signal("600519", "2024-01-02T15:00:00+08:00", "BUY", 1.1, 0.1, "bad")
    with pytest.raises(StrategyContractError):
        Signal("600519", "2024-01-02T15:00:00+08:00", "BUY", 0.5, float("inf"), "bad")
    with pytest.raises(StrategyContractError):
        Signal("600519", "2024-01-02T15:00:00+08:00", "BUY", 0.5, 0.1, " ")
    with pytest.raises(StrategyContractError):
        Signal("600519", "2024-01-02T15:00:00+08:00", "WAIT", 0.5, 0.1, "bad")  # type: ignore[arg-type]

    hold = Signal("000001", "2024-01-02T15:00:00+08:00", "HOLD", 0.0, 0.0, "hold")
    intents = intents_from_signals(signal.as_of, (signal, hold))
    assert len(intents) == 1 and intents[0].side == "BUY"
    with pytest.raises(StrategyContractError):
        StrategyOutput(as_of="2024-01-02T15:00:00+08:00", signals=(signal, signal))
    with pytest.raises(StrategyContractError):
        StrategyOutput(as_of="2024-01-03T15:00:00+08:00", signals=(signal,))


def test_registry_versions_duplicate_and_research_only() -> None:
    registry = default_registry()
    ids = [item["strategy_id"] for item in registry.list_metadata()]
    assert ids == sorted(ids)
    assert {"dual_ma", "cross_sectional_momentum", "bollinger_rsi_reversion"} <= set(ids)
    assert all(item["lifecycle"] == "research" and item["runnable"] for item in registry.list_metadata())
    with pytest.raises(StrategyRegistrationError):
        registry.register(registry.get("dual_ma"))
    with pytest.raises(StrategyRegistrationError):
        registry.register(SimpleNamespace(
            strategy_id="bad_version",
            version="1.0",
            name="bad",
            description="bad",
            lifecycle=Lifecycle.RESEARCH,
            required_history=lambda: HistorySpec(20, 5),
            parameter_schema=lambda: {},
        ))
    with pytest.raises(StrategyRegistrationError):
        registry.register(SimpleNamespace(
            strategy_id="paper_probe",
            version="1.0.0",
            name="paper",
            description="paper",
            lifecycle=Lifecycle.PAPER,
            required_history=lambda: HistorySpec(20, 5),
            parameter_schema=lambda: {},
        ))


def test_as_of_view_filters_future_bars_and_enforces_history_spec() -> None:
    spec = SyntheticSpec(("600519", "000001"), "2024-01-02", "2024-01-10", 11)
    market = generate_synthetic_market(spec)
    view = AsOfDataView(
        market.frames,
        as_of="2024-01-04T14:00:00+08:00",
        requested_symbols=("600519", "000001"),
        source_kind="synthetic",
    )
    frame = view.history("600519", lookback=10)
    assert frame["date"].max() == "2024-01-03"
    assert "2024-01-04" not in set(view.calendar())
    assert view.calendar() == ("2024-01-02", "2024-01-03")

    closing_view = AsOfDataView(
        market.frames,
        as_of="2024-01-04",
        requested_symbols=("600519", "000001"),
        source_kind="synthetic",
    )
    assert closing_view.as_of == "2024-01-04T15:00:00+08:00"
    assert closing_view.history("600519", lookback=10)["date"].max() == "2024-01-04"
    utc_equiv = AsOfDataView(
        market.frames,
        as_of="2024-01-04T07:00:00Z",
        requested_symbols=("600519",),
    )
    assert utc_equiv.history("600519", lookback=10)["date"].max() == "2024-01-04"
    with pytest.raises(StrategyContractError):
        normalize_as_of("2024-01-04T15:00:00")
    with pytest.raises(StrategyContractError):
        normalize_as_of("not-a-date")

    context = StrategyContext(view, HistorySpec(lookback_bars=3, min_bars=2))
    assert len(context.history("600519", lookback=2)) == 2
    with pytest.raises(StrategyContractError):
        context.history("600519", lookback=4)
    with pytest.raises(StrategyError):
        context.history("600000")
    with pytest.raises(StrategyError):
        context.history("600519", fields=("close", "future_field"))

    before = context.history("600519").copy()
    before.loc[before.index[-1], "close"] = 999_999.0
    assert context.history("600519").loc[len(before) - 1, "close"] != 999_999.0
    market.frames["600519"].loc[0, "close"] = -1.0
    assert context.history("600519").loc[0, "close"] > 0

    missing = AsOfDataView(market.frames, as_of="2024-01-04", requested_symbols=("600519", "600000"))
    assert missing.universe() == ("600000", "600519")
    assert missing.history("600000").empty


def test_synthetic_data_is_reproducible_and_valid() -> None:
    spec = SyntheticSpec(("600519", "000001"), "2024-01-02", "2024-02-02", 19)
    first = generate_synthetic_market(spec)
    second = generate_synthetic_market(spec)
    assert first.fingerprint == second.fingerprint
    for symbol in spec.symbols:
        pd.testing.assert_frame_equal(first.frames[symbol], second.frames[symbol])
    assert len(first.calendar) == len(set(first.calendar))
    assert all(pd.Timestamp(day).weekday() < 5 for day in first.calendar)
    for frame in first.frames.values():
        assert (frame["high"] >= frame[["open", "close"]].max(axis=1)).all()
        assert (frame["low"] <= frame[["open", "close"]].min(axis=1)).all()
        assert (frame["volume"] > 0).all() and (frame["close"] > 0).all()
    changed = generate_synthetic_market(SyntheticSpec(spec.symbols, spec.start_date, spec.end_date, 20))
    assert changed.fingerprint != first.fingerprint
    with pytest.raises(StrategyContractError):
        SyntheticSpec(("bad",), "2024-01-02", "2024-01-03", 1)
    with pytest.raises(StrategyContractError):
        SyntheticSpec(("600519",), "2024-01-03", "2024-01-02", 1)
    with pytest.raises(StrategyContractError):
        generate_synthetic_market(SyntheticSpec(("600519",), "2024-01-02", "2024-01-02", 1))


def test_builtin_strategies_are_deterministic_and_record_parameters(tmp_path: Path) -> None:
    payload = _run_payload()
    first = run_strategy(payload, data_dir=tmp_path)
    second = run_strategy(payload, data_dir=tmp_path)
    assert first["signals_hash"] == second["signals_hash"]
    assert first["parameters_hash"] == second["parameters_hash"]
    assert first["result"]["signals"]
    for signal in first["result"]["signals"]:
        assert signal["as_of"] == first["as_of"]
        assert signal["action"] in {"BUY", "SELL", "HOLD"}
        assert 0.0 <= signal["target_weight"] <= 1.0
    assert all(intent["as_of"] == first["as_of"] for intent in first["result"]["order_intents"])

    changed = run_strategy(_run_payload(parameters={"short_window": 4, "long_window": 9}), data_dir=tmp_path)
    assert changed["parameters"] == {"short_window": 4, "long_window": 9, "target_weight": 0.5}
    assert changed["parameters_hash"] != first["parameters_hash"]
    assert changed["signals_hash"] != first["signals_hash"]

    momentum = run_strategy(
        _run_payload(
            strategy_id="cross_sectional_momentum",
            parameters={"lookback": 5, "top_n": 2, "min_momentum": -1.0},
        ),
        data_dir=tmp_path,
    )
    buys = [item for item in momentum["result"]["signals"] if item["action"] == "BUY"]
    assert len(buys) == 2
    assert all(math.isclose(item["target_weight"], 0.5) for item in buys)
    mean_reversion = run_strategy(
        _run_payload(strategy_id="bollinger_rsi_reversion", parameters={"window": 10, "rsi_period": 6}),
        data_dir=tmp_path,
    )
    assert len(mean_reversion["result"]["signals"]) == len(SYNTHETIC["symbols"])
    assert mean_reversion["strategy_version"] == "1.0.0"


def test_future_bars_do_not_change_signal_at_as_of() -> None:
    spec = SyntheticSpec(("600519", "000001"), "2024-01-02", "2024-03-29", 5)
    full = generate_synthetic_market(spec)
    earlier = SyntheticSpec(("600519", "000001"), "2024-01-02", "2024-02-15", 5)
    short = generate_synthetic_market(earlier)
    context_a = StrategyContext(
        AsOfDataView(full.frames, as_of="2024-02-15", requested_symbols=spec.symbols),
        DualMovingAverageStrategy().required_history(),
    )
    context_b = StrategyContext(
        AsOfDataView(short.frames, as_of="2024-02-15", requested_symbols=spec.symbols),
        DualMovingAverageStrategy().required_history(),
    )
    strategy = DualMovingAverageStrategy()
    params = strategy.validate_parameters({"short_window": 3, "long_window": 8})
    assert strategy.generate_signals(context_a, params) == strategy.generate_signals(context_b, params)


def test_worker_strategy_run_persists_record_audit_and_no_trading_rows(settings: Settings, worker: Any) -> None:
    client = TestClient(create_app(settings))
    before = _table_counts(settings)
    rid = submit(client, STRATEGY_RUN, _run_payload())
    done = wait_command_via_ticks(worker, client, rid)
    assert done["status"] == "done"

    r = client.get(f"/api/v1/strategy-runs/{rid}")
    assert r.status_code == 200, r.text
    record = r.json()
    assert record["strategy_id"] == "dual_ma" and record["strategy_version"] == "1.0.0"
    assert record["lifecycle"] == "research"
    assert record["parameters"] == {"short_window": 3, "long_window": 8, "target_weight": 0.5}
    assert record["input_kind"] == "synthetic" and record["dataset_version"] is None
    assert record["input_hash"] and record["signals_hash"] and record["parameters_hash"]
    assert record["result"]["signals"]
    assert record["status"] == "SUCCEEDED"
    assert record["implementation_fingerprint"] == strategy_implementation_fingerprint(DualMovingAverageStrategy())
    assert len(record["implementation_fingerprint"]) == 64
    assert record["implementation_fingerprint_algorithm"] == FINGERPRINT_ALGORITHM
    assert record["build_git_commit"] == build_git_commit() and record["build_git_commit"]
    identity = record["execution_identity"]
    assert identity and identity["schema_version"] == "m2-strategy-execution-identity-v1"
    assert identity["implementation_fingerprint"] == record["implementation_fingerprint"]
    assert identity["build_git_commit"] == record["build_git_commit"]
    assert identity["python_version"] == f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
    assert identity["dependency_versions"] == core_dependency_versions()
    assert record["execution_identity_hash"] == execution_identity_hash(identity)
    assert record["runtime_identity_hash"] == runtime_identity_hash(identity)
    assert record["error_category"] is None and record["error_summary"] is None
    assert record["cancel_reason"] is None
    assert _table_counts(settings) == before

    runs = client.get("/api/v1/strategy-runs?limit=5")
    assert runs.status_code == 200 and runs.json()["runs"][0]["request_id"] == rid
    strategies = client.get("/api/v1/strategies")
    assert strategies.status_code == 200 and len(strategies.json()["strategies"]) == 3
    listed_dual = next(item for item in strategies.json()["strategies"] if item["strategy_id"] == "dual_ma")
    assert listed_dual["implementation_fingerprint"] == record["implementation_fingerprint"]
    assert listed_dual["implementation_fingerprint_algorithm"] == FINGERPRINT_ALGORITHM
    detail = client.get("/api/v1/strategies/dual_ma")
    assert detail.status_code == 200 and detail.json()["version"] == "1.0.0"

    with connect_ro(settings.db_path) as con:
        audits = con.execute(
            "SELECT COUNT(*) AS n FROM audit_log WHERE event_type='STRATEGY_RUN_COMPLETED' AND request_id=?", (rid,)
        ).fetchone()["n"]
        audit = con.execute(
            "SELECT payload_json FROM audit_log WHERE event_type='STRATEGY_RUN_COMPLETED' AND request_id=?", (rid,)
        ).fetchone()
        audit_payload = json.loads(audit["payload_json"])
        assert audit_payload["implementation_fingerprint"] == record["implementation_fingerprint"]
        assert audit_payload["build_git_commit"] == record["build_git_commit"]
        assert audit_payload["execution_identity_hash"] == record["execution_identity_hash"]
        assert audit_payload["runtime_identity_hash"] == record["runtime_identity_hash"]
    assert audits == 1

    # Replaying the identical request is deduplicated and never executes twice.
    duplicate = client.post(
        "/api/v1/commands",
        json={"kind": STRATEGY_RUN, "payload": _run_payload(), "request_id": rid},
    )
    assert duplicate.status_code == 202 and duplicate.json()["deduplicated"] is True
    worker.tick()
    with connect_ro(settings.db_path) as con:
        assert con.execute("SELECT COUNT(*) AS n FROM strategy_runs").fetchone()["n"] == 1

    # Same request id with different content must not overwrite the first run.
    conflict = client.post(
        "/api/v1/commands",
        json={
            "kind": STRATEGY_RUN,
            "payload": _run_payload(parameters={"short_window": 4, "long_window": 9}),
            "request_id": rid,
        },
    )
    assert conflict.status_code == 409
    tick_until(worker, lambda: _audit_count(settings, "IDEMPOTENCY_CONFLICT") >= 1)
    unchanged = client.get(f"/api/v1/strategy-runs/{rid}").json()
    assert unchanged["signals_hash"] == record["signals_hash"]
    assert _table_counts(settings) == before


def _table_counts(settings: Settings) -> dict[str, int]:
    with connect_ro(settings.db_path) as con:
        return {
            table: int(con.execute(f"SELECT COUNT(*) AS n FROM {table}").fetchone()["n"])
            for table in ("orders", "trades", "positions", "cash_ledger")
        }


def _audit_count(settings: Settings, event_type: str) -> int:
    with connect_ro(settings.db_path) as con:
        return int(
            con.execute("SELECT COUNT(*) AS n FROM audit_log WHERE event_type=?", (event_type,)).fetchone()["n"]
        )


def test_worker_strategy_run_uses_verified_dataset_and_kill_switch(settings: Settings, worker: Any) -> None:
    store = DatasetStore(settings.data_dir)
    spec = SyntheticSpec(("600519", "000001"), "2024-01-02", "2024-01-10", 3)
    market = generate_synthetic_market(spec)
    frame = pd.concat(market.frames.values(), ignore_index=True)
    frame["adjust_mode"] = "none"
    frame["source"] = "synthetic"
    frame = frame[NORMALIZED_COLUMNS]
    metadata = {
        "market": "CN", "asset": "a_share", "timeframe": "1d", "adjust_mode": "none",
        "start_date": spec.start_date, "end_date": spec.end_date, "symbols": list(spec.symbols),
        "request_id": "strategy-dataset-test", "fetched_at": utc_now_iso(),
        "created_at": utc_now_iso(), "quality": {"status": "PASSED", "errors": [], "warnings": []},
    }
    published = store.publish_dataset(run_id="strategy-dataset", frame=frame, metadata=metadata)
    manifest = published["manifest"]
    _register_dataset(settings, published)
    client = TestClient(create_app(settings))
    rid = submit(
        client,
        STRATEGY_RUN,
        _run_payload(
            parameters={"short_window": 2, "long_window": 3},
            input={
                "kind": "dataset",
                "dataset_version": published["dataset_version"],
                "symbols": ["600519", "000001"],
                "as_of": "2024-01-08",
            },
        ),
    )
    done = wait_command_via_ticks(worker, client, rid)
    assert done["status"] == "done"
    record = client.get(f"/api/v1/strategy-runs/{rid}").json()
    assert record["input_kind"] == "dataset"
    assert record["dataset_version"] == published["dataset_version"]
    assert record["input_hash"] == manifest["identity_hash"]
    assert record["input_spec"]["symbols"] == ["000001", "600519"]
    assert len(record["result"]["signals"]) == 2

    # A symbol that was not requested in the dataset must fail closed.
    bad = submit(
        client,
        STRATEGY_RUN,
        _run_payload(
            parameters={"short_window": 2, "long_window": 3},
            input={
                "kind": "dataset",
                "dataset_version": published["dataset_version"],
                "symbols": ["600000"],
                "as_of": "2024-01-08",
            },
        ),
    )
    failed = wait_command_via_ticks(worker, client, bad)
    assert failed["status"] == "failed" and "SYMBOL_NOT_IN_DATASET" in failed["error"]
    failed_run = client.get(f"/api/v1/strategy-runs/{bad}")
    assert failed_run.status_code == 200, failed_run.text
    failed_record = failed_run.json()
    assert failed_record["status"] == "FAILED"
    assert failed_record["error_code"] == "SYMBOL_NOT_IN_DATASET"
    assert failed_record["error_detail"]
    assert failed_record["dataset_version"] == published["dataset_version"]
    assert failed_record["input_hash"]
    assert failed_record["implementation_fingerprint"] == record["implementation_fingerprint"]
    assert failed_record["execution_identity_hash"] == record["execution_identity_hash"]
    assert failed_record["runtime_identity_hash"] == record["runtime_identity_hash"]
    assert failed_record["error_category"] == "INPUT_ERROR"
    assert failed_record["error_summary"] and "SYMBOL_NOT_IN_DATASET" in failed_record["error_summary"]
    assert failed_record["cancel_reason"] is None
    assert _audit_count(settings, "STRATEGY_RUN_FAILED") == 1

    r = client.post("/api/v1/control/kill-switch", json={"reason": "strategy kill test"})
    assert r.status_code == 202
    tick_until(worker, lambda: client.get("/api/v1/control/kill-switch/status").json()["active"] is True)
    blocked = submit(client, STRATEGY_RUN, _run_payload())
    rejected = wait_command_via_ticks(worker, client, blocked)
    assert rejected["status"] == "rejected" and rejected["error"] == "KILL_SWITCH_ACTIVE"
    cancelled_run = client.get(f"/api/v1/strategy-runs/{blocked}")
    assert cancelled_run.status_code == 200, cancelled_run.text
    cancelled_record = cancelled_run.json()
    assert cancelled_record["status"] == "CANCELLED"
    assert cancelled_record["error_code"] == "KILL_SWITCH_ACTIVE"
    assert cancelled_record["error_detail"]
    assert cancelled_record["parameters_hash"] and cancelled_record["input_hash"]
    assert cancelled_record["result"] is None
    assert cancelled_record["error_category"] == "KILL_SWITCH"
    assert cancelled_record["error_summary"]
    assert cancelled_record["cancel_reason"] and "KILL_SWITCH_ACTIVE" in cancelled_record["cancel_reason"]
    assert cancelled_record["execution_identity_hash"] == record["execution_identity_hash"]
    assert _audit_count(settings, "STRATEGY_RUN_CANCELLED") == 1

    # Every lifecycle outcome is queryable with stable filters and explicit errors.
    for status, expected in (("SUCCEEDED", rid), ("FAILED", bad), ("CANCELLED", blocked)):
        filtered = client.get(
            f"/api/v1/strategy-runs?strategy_id=dual_ma&status={status}"
            "&created_from=2000-01-01&created_to=2999-12-31"
        )
        assert filtered.status_code == 200, filtered.text
        assert [item["request_id"] for item in filtered.json()["runs"]] == [expected]
    assert client.get("/api/v1/strategy-runs?strategy_id=missing_strategy").json()["runs"] == []
    assert client.get("/api/v1/strategy-runs?created_from=2999-01-01").json()["runs"] == []
    assert client.get("/api/v1/strategy-runs?status=UNKNOWN").status_code == 422
    assert client.get("/api/v1/strategy-runs?created_from=not-a-date").status_code == 422
    assert client.get("/api/v1/strategy-runs?created_from=2024-02-01&created_to=2024-01-01").status_code == 422


def _register_dataset(settings: Settings, published: dict[str, Any]) -> None:
    manifest = published["manifest"]
    con = connect_rw(settings.db_path)
    try:
        now = utc_now_iso()
        con.execute("BEGIN IMMEDIATE")
        con.execute(
            """INSERT INTO datasets(dataset_version, market, asset, timeframe, adjust_mode, start_date, end_date,
                   row_count, symbol_count, content_hash, quality_status, manifest_path, manifest_sha256,
                   source_summary_json, coverage_json, created_at, registered_at)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                manifest["dataset_version"], manifest["market"], manifest["asset"], manifest["timeframe"],
                manifest["adjust_mode"], manifest["start_date"], manifest["end_date"], manifest["row_count"],
                manifest["symbol_count"], manifest["content_hash"], "PASSED", published["manifest_path"],
                published["manifest_sha256"], json.dumps(manifest.get("sources", []), ensure_ascii=False),
                json.dumps(manifest.get("coverage", {}), ensure_ascii=False), manifest["created_at"], now,
            ),
        )
        con.execute("COMMIT")
    finally:
        con.close()


def test_strategy_cli_list_run_and_records(settings: Settings, worker: Any, capsys: Any) -> None:
    assert strategy_cli_main(["list"], settings=settings) == 0
    listed = json.loads(capsys.readouterr().out)
    assert len(listed["strategies"]) == 3
    assert strategy_cli_main(["show", "dual_ma"], settings=settings) == 0
    assert json.loads(capsys.readouterr().out)["strategy_id"] == "dual_ma"
    code = strategy_cli_main(
        [
            "run", "dual_ma", "--version", "1.0.0", "--symbols", "600519,000001",
            "--start-date", "2024-01-02", "--end-date", "2024-03-29", "--seed", "7",
            "--params", '{"short_window":3,"long_window":8}', "--request-id", "cli-strategy-run",
        ],
        settings=settings,
    )
    assert code == 0
    accepted = json.loads(capsys.readouterr().out)
    assert accepted["request_id"] == "cli-strategy-run" and accepted["kind"] == STRATEGY_RUN
    tick_until(worker, lambda: _strategy_run_exists(settings, "cli-strategy-run"))
    assert strategy_cli_main(["run-show", "cli-strategy-run"], settings=settings) == 0
    shown = json.loads(capsys.readouterr().out)
    assert shown["strategy_id"] == "dual_ma" and shown["parameters"]["short_window"] == 3
    assert strategy_cli_main(["runs", "--limit", "5"], settings=settings) == 0
    assert json.loads(capsys.readouterr().out)["runs"][0]["request_id"] == "cli-strategy-run"
    assert shown["execution_identity"] and shown["execution_identity_hash"]
    assert strategy_cli_main(
        [
            "runs", "--strategy-id", "dual_ma", "--status", "SUCCEEDED",
            "--created-from", "2000-01-01", "--created-to", "2999-12-31",
        ],
        settings=settings,
    ) == 0
    filtered = json.loads(capsys.readouterr().out)
    assert [row["request_id"] for row in filtered["runs"]] == ["cli-strategy-run"]
    assert strategy_cli_main(["runs", "--status", "SUCCEEDED", "--strategy-id", "other"], settings=settings) == 0
    assert json.loads(capsys.readouterr().out)["runs"] == []
    assert strategy_cli_main(["runs", "--status", "NOT_A_STATUS"], settings=settings) == 2
    assert json.loads(capsys.readouterr().out)["error"] == "INVALID_FILTER"
    assert strategy_cli_main(["runs", "--created-from", "not-a-date"], settings=settings) == 2
    assert json.loads(capsys.readouterr().out)["error"] == "INVALID_FILTER"


def _strategy_run_exists(settings: Settings, request_id: str) -> bool:
    with connect_ro(settings.db_path) as con:
        return con.execute("SELECT 1 FROM strategy_runs WHERE request_id=?", (request_id,)).fetchone() is not None


@pytest.mark.parametrize(
    ("closes", "period", "expected"),
    [
        ([10, 11, 10, 13, 14, 13, 15, 16, 15, 17], 5, 71.42857142857143),
        ([10, 10, 10, 10, 10, 10], 5, 50.0),
        ([10, 11, 12, 13, 14, 15, 16], 5, 100.0),
        ([16, 15, 14, 13, 12, 11, 10], 5, 0.0),
        ([10, 12, 9, 11], 3, 57.14285714285714),
    ],
)
def test_rsi_uses_cutler_simple_average_with_fixed_values(
    closes: list[float], period: int, expected: float,
) -> None:
    """RSI v1 is defined as Cutler's simple average gain/loss over the last period."""
    assert _rsi(closes, period) == pytest.approx(expected, abs=1e-12)


def test_rsi_strategy_v1_result_golden_hash_does_not_silently_change(tmp_path: Path) -> None:
    result = run_strategy(
        _run_payload(strategy_id="bollinger_rsi_reversion", parameters={"window": 10, "rsi_period": 6}),
        data_dir=tmp_path,
    )
    assert result["strategy_version"] == "1.0.0"
    assert result["signals_hash"] == "bdb3f764c299a69e7145a9b37f29e607b34c339b56a588fc8ed570eddbd6d0b8"
    assert result["result"]["signals"][0]["action"] == "SELL"
    assert result["result"]["signals"][0]["reason"] == "exit_z=2.4274,rsi=88.89"


class _ReplacementDualMovingAverage(DualMovingAverageStrategy):
    """Same declared id/version with different implementation: must be refused."""

    def generate_signals(self, context: StrategyContext, params: Mapping[str, Any]) -> StrategyOutput:
        return self._finish(context, [], ("REPLACED_IMPLEMENTATION",))


_CONSTANT_OFFSET = 5


def _constant_aware_helper(value: int) -> int:
    return value + _CONSTANT_OFFSET


def _changed_constant_aware_helper(value: int) -> int:
    return value * 2


class _ConstantAwareDualMovingAverage(DualMovingAverageStrategy):
    """Fingerprint probe: method -> module helper -> module-level constant."""

    def generate_signals(self, context: StrategyContext, params: Mapping[str, Any]) -> StrategyOutput:
        _constant_aware_helper(1)
        return self._finish(context, [], ("CONSTANT_AWARE",))


def test_implementation_fingerprint_tracks_strategy_constants_and_helpers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    strategy = _ConstantAwareDualMovingAverage()
    original = strategy_implementation_fingerprint(strategy)
    assert original != strategy_implementation_fingerprint(DualMovingAverageStrategy())

    monkeypatch.setattr(sys.modules[__name__], "_CONSTANT_OFFSET", 99)
    constant_changed = strategy_implementation_fingerprint(strategy)
    assert constant_changed != original

    monkeypatch.setattr(sys.modules[__name__], "_constant_aware_helper", _changed_constant_aware_helper)
    helper_changed = strategy_implementation_fingerprint(strategy)
    assert helper_changed != constant_changed


def test_unrelated_module_constant_does_not_change_strategy_fingerprint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from personal_quant.strategy import synthetic

    before = strategy_implementation_fingerprint(DualMovingAverageStrategy())
    monkeypatch.setattr(synthetic, "SYNTHETIC_GENERATOR", "modification-unrelated-to-strategy")
    assert strategy_implementation_fingerprint(DualMovingAverageStrategy()) == before


def test_execution_identity_records_python_dependencies_lock_and_commit() -> None:
    identity = strategy_execution_identity(DualMovingAverageStrategy())
    fingerprint = strategy_implementation_fingerprint(DualMovingAverageStrategy())
    assert identity["schema_version"] == "m2-strategy-execution-identity-v1"
    assert identity["strategy_id"] == "dual_ma" and identity["strategy_version"] == "1.0.0"
    assert identity["implementation_fingerprint"] == fingerprint
    assert identity["implementation_fingerprint_algorithm"] == FINGERPRINT_ALGORITHM
    assert identity["python_version"] == (
        f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
    )
    assert identity["python_implementation"] == platform.python_implementation()
    assert identity["dependency_versions"] == core_dependency_versions()
    assert identity["dependency_versions"]["pandas"] == importlib.metadata.version("pandas")
    assert len(identity["uv_lock_sha256"]) == 64
    assert identity["uv_lock_sha256"] == uv_lock_sha256()
    assert identity["build_git_commit"] == build_git_commit()
    assert len(execution_identity_hash(identity)) == 64
    assert len(runtime_identity_hash(identity)) == 64


def test_execution_identity_tracks_dependency_version_change(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    before = strategy_execution_identity(DualMovingAverageStrategy())
    original_version = importlib.metadata.version

    def changed_version(name: str) -> str:
        return "9.9.9-test" if name == "pandas" else original_version(name)

    monkeypatch.setattr(importlib.metadata, "version", changed_version)
    after = strategy_execution_identity(DualMovingAverageStrategy())
    assert before["dependency_versions"]["pandas"] != after["dependency_versions"]["pandas"]
    assert after["dependency_versions"]["pandas"] == "9.9.9-test"
    assert runtime_identity_hash(before) != runtime_identity_hash(after)
    assert execution_identity_hash(before) != execution_identity_hash(after)


def test_execution_identity_tracks_uv_lock_content(tmp_path: Path) -> None:
    first_lock = tmp_path / "first.lock"
    second_lock = tmp_path / "second.lock"
    first_lock.write_text("strategy runtime lock v1\n", encoding="utf-8")
    second_lock.write_text("strategy runtime lock v2\n", encoding="utf-8")
    first = strategy_execution_identity(DualMovingAverageStrategy(), uv_lock_path=first_lock)
    second = strategy_execution_identity(DualMovingAverageStrategy(), uv_lock_path=second_lock)
    assert first["uv_lock_sha256"] == uv_lock_sha256(first_lock)
    assert first["uv_lock_sha256"] != second["uv_lock_sha256"]
    assert first["build_git_commit"] == second["build_git_commit"]
    assert first["implementation_fingerprint"] == second["implementation_fingerprint"]
    assert runtime_identity_hash(first) != runtime_identity_hash(second)
    assert execution_identity_hash(first) != execution_identity_hash(second)


def test_implementation_fingerprint_and_same_version_replacement_are_rejected(settings: Settings) -> None:
    original = DualMovingAverageStrategy()
    fingerprint = strategy_implementation_fingerprint(original)
    assert len(fingerprint) == 64
    assert fingerprint != strategy_implementation_fingerprint(BollingerRsiMeanReversionStrategy())
    assert fingerprint != strategy_implementation_fingerprint(_ReplacementDualMovingAverage())
    assert fingerprint == strategy_implementation_fingerprint(DualMovingAverageStrategy())

    with connect_rw(settings.db_path) as con:
        init_schema(con)
        con.execute("BEGIN IMMEDIATE")
        execute_strategy_run(
            con,
            request_id="fingerprint-original",
            payload=_run_payload(),
            data_dir=settings.data_dir,
        )
        con.execute("COMMIT")
        registry = StrategyRegistry()
        registry.register(_ReplacementDualMovingAverage())
        with pytest.raises(StrategyRunError) as error:
            run_strategy(
                _run_payload(),
                data_dir=settings.data_dir,
                connection=con,
                registry=registry,
            )
        assert error.value.code == "STRATEGY_IMPLEMENTATION_MISMATCH"
        con.rollback()
        stored = con.execute(
            "SELECT implementation_fingerprint, build_git_commit FROM strategy_runs WHERE request_id=?",
            ("fingerprint-original",),
        ).fetchone()
        assert stored["implementation_fingerprint"] == fingerprint
        assert len(stored["build_git_commit"]) >= 1
        assert con.execute("SELECT COUNT(*) AS n FROM strategy_runs").fetchone()["n"] == 1


def test_same_version_with_different_runtime_identity_is_rejected(
    settings: Settings, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    first_lock = tmp_path / "first.lock"
    second_lock = tmp_path / "second.lock"
    first_lock.write_text("lock-v1\n", encoding="utf-8")
    second_lock.write_text("lock-v2\n", encoding="utf-8")
    monkeypatch.setenv(UV_LOCK_PATH_ENV, str(first_lock))
    with connect_rw(settings.db_path) as con:
        init_schema(con)
        con.execute("BEGIN IMMEDIATE")
        execute_strategy_run(
            con,
            request_id="runtime-identity-original",
            payload=_run_payload(),
            data_dir=settings.data_dir,
        )
        con.execute("COMMIT")
        stored = con.execute(
            "SELECT execution_identity_json, execution_identity_hash, runtime_identity_hash "
            "FROM strategy_runs WHERE request_id=?",
            ("runtime-identity-original",),
        ).fetchone()
        assert stored["execution_identity_json"] and stored["execution_identity_hash"]
        assert stored["runtime_identity_hash"]

        monkeypatch.setenv(UV_LOCK_PATH_ENV, str(second_lock))
        with pytest.raises(StrategyRunError) as error:
            run_strategy(_run_payload(), data_dir=settings.data_dir, connection=con)
        assert error.value.code == "STRATEGY_EXECUTION_IDENTITY_MISMATCH"
        assert "uv_lock_sha256" in str(error.value)
        assert con.execute("SELECT COUNT(*) AS n FROM strategy_runs").fetchone()["n"] == 1


def test_git_commit_is_provenance_and_does_not_conflict_with_same_runtime(
    settings: Settings, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    lock = tmp_path / "runtime.lock"
    lock.write_text("fixed runtime lock\n", encoding="utf-8")
    monkeypatch.setenv(UV_LOCK_PATH_ENV, str(lock))
    monkeypatch.setenv("PERSONAL_QUANT_BUILD_GIT_COMMIT", "commit-for-first-run")
    with connect_rw(settings.db_path) as con:
        init_schema(con)
        con.execute("BEGIN IMMEDIATE")
        execute_strategy_run(
            con,
            request_id="commit-provenance-original",
            payload=_run_payload(),
            data_dir=settings.data_dir,
        )
        con.execute("COMMIT")
        original = con.execute(
            "SELECT execution_identity_hash, runtime_identity_hash FROM strategy_runs WHERE request_id=?",
            ("commit-provenance-original",),
        ).fetchone()

        monkeypatch.setenv("PERSONAL_QUANT_BUILD_GIT_COMMIT", "commit-for-second-run")
        result = run_strategy(_run_payload(), data_dir=settings.data_dir, connection=con)
        assert result["build_git_commit"] == "commit-for-second-run"
        assert result["runtime_identity_hash"] == original["runtime_identity_hash"]
        assert result["execution_identity_hash"] != original["execution_identity_hash"]
        con.execute("BEGIN IMMEDIATE")
        execute_strategy_run(
            con,
            request_id="commit-provenance-second",
            payload=_run_payload(),
            data_dir=settings.data_dir,
        )
        con.execute("COMMIT")
        assert con.execute("SELECT COUNT(*) AS n FROM strategy_runs").fetchone()["n"] == 2


def test_legacy_v1_fingerprint_is_accepted_without_rewrite_but_replacement_is_rejected(
    settings: Settings,
) -> None:
    original = DualMovingAverageStrategy()
    legacy = legacy_strategy_implementation_fingerprint(original)
    current = strategy_implementation_fingerprint(original)
    assert legacy != current
    with connect_rw(settings.db_path) as con:
        init_schema(con)
        con.execute("BEGIN IMMEDIATE")
        execute_strategy_run(
            con,
            request_id="legacy-v1-row",
            payload=_run_payload(),
            data_dir=settings.data_dir,
        )
        con.execute("COMMIT")
        con.execute(
            "UPDATE strategy_runs SET implementation_fingerprint=?, implementation_fingerprint_algorithm=NULL, "
            "execution_identity_json=NULL, execution_identity_hash=NULL, runtime_identity_hash=NULL "
            "WHERE request_id=?",
            (legacy, "legacy-v1-row"),
        )
        con.commit()
        result = run_strategy(_run_payload(), data_dir=settings.data_dir, connection=con)
        assert result["implementation_fingerprint"] == current
        stored = con.execute(
            "SELECT implementation_fingerprint, implementation_fingerprint_algorithm FROM strategy_runs "
            "WHERE request_id=?",
            ("legacy-v1-row",),
        ).fetchone()
        assert stored["implementation_fingerprint"] == legacy and stored["implementation_fingerprint_algorithm"] is None

        registry = StrategyRegistry()
        registry.register(_ReplacementDualMovingAverage())
        with pytest.raises(StrategyRunError) as error:
            run_strategy(_run_payload(), data_dir=settings.data_dir, connection=con, registry=registry)
        assert error.value.code == "STRATEGY_IMPLEMENTATION_MISMATCH"


def test_schema_v6_migration_keeps_legacy_rows_without_fabricating_identity(settings: Settings) -> None:
    settings.runtime_dir.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(settings.db_path)
    con.row_factory = sqlite3.Row
    try:
        con.execute(
            """CREATE TABLE strategy_runs (
                   request_id TEXT PRIMARY KEY,
                   strategy_id TEXT NOT NULL,
                   strategy_version TEXT NOT NULL,
                   lifecycle TEXT NOT NULL,
                   parameters_json TEXT NOT NULL,
                   parameters_hash TEXT NOT NULL,
                   input_kind TEXT NOT NULL,
                   dataset_version TEXT,
                   input_spec_json TEXT NOT NULL,
                   input_hash TEXT NOT NULL,
                   as_of TEXT NOT NULL,
                   status TEXT NOT NULL CHECK (status IN ('SUCCEEDED', 'FAILED', 'CANCELLED')),
                   result_json TEXT,
                   signals_hash TEXT,
                   error_code TEXT,
                   error_detail TEXT,
                   created_at TEXT NOT NULL,
                   completed_at TEXT
               )"""
        )
        con.execute(
            """INSERT INTO strategy_runs(request_id, strategy_id, strategy_version, lifecycle,
                   parameters_json, parameters_hash, input_kind, dataset_version, input_spec_json,
                   input_hash, as_of, status, result_json, signals_hash, error_code, error_detail,
                   created_at, completed_at)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                "legacy-run",
                "dual_ma",
                "1.0.0",
                "research",
                '{"short_window":3,"long_window":8}',
                "legacy-params-hash",
                "synthetic",
                None,
                '{"kind":"synthetic"}',
                "legacy-input-hash",
                "2024-03-29T15:00:00+08:00",
                "SUCCEEDED",
                None,
                None,
                None,
                None,
                utc_now_iso(),
                utc_now_iso(),
            ),
        )
        con.commit()
        init_schema(con)
        con.commit()
        columns = {row[1] for row in con.execute("PRAGMA table_info(strategy_runs)").fetchall()}
        assert {
            "implementation_fingerprint", "implementation_fingerprint_algorithm", "build_git_commit",
            "execution_identity_json", "execution_identity_hash", "runtime_identity_hash",
            "error_category", "error_summary", "cancel_reason",
        } <= columns
        assert con.execute("PRAGMA user_version").fetchone()[0] == 6
        legacy_row = con.execute("SELECT * FROM strategy_runs WHERE request_id=?", ("legacy-run",)).fetchone()
        legacy = legacy_row
        assert legacy["implementation_fingerprint"] is None
        assert legacy["build_git_commit"] is None
        legacy_api = strategy_run_from_row(legacy_row)
        assert legacy_api["execution_identity"] is None and legacy_api["execution_identity_hash"] is None
        assert legacy_api["implementation_fingerprint_algorithm"] is None
        assert legacy_api["runtime_identity_hash"] is None
        con.execute("BEGIN IMMEDIATE")
        execute_strategy_run(
            con,
            request_id="post-migration-run",
            payload=_run_payload(),
            data_dir=settings.data_dir,
        )
        con.execute("COMMIT")
        fresh = con.execute("SELECT * FROM strategy_runs WHERE request_id=?", ("post-migration-run",)).fetchone()
        assert fresh["implementation_fingerprint"] == strategy_implementation_fingerprint(DualMovingAverageStrategy())
        assert fresh["implementation_fingerprint_algorithm"] == FINGERPRINT_ALGORITHM
        assert fresh["build_git_commit"]
        assert fresh["execution_identity_json"] and fresh["execution_identity_hash"] and fresh["runtime_identity_hash"]
        assert con.execute("SELECT COUNT(*) AS n FROM strategy_runs").fetchone()["n"] == 2
    finally:
        con.close()


def _run_payload_for_missing_dataset() -> dict[str, Any]:
    return _run_payload(
        input={
            "kind": "dataset",
            "dataset_version": "ds-0000000000000000",
            "symbols": ["600519"],
            "as_of": "2024-01-08",
        }
    )


@pytest.mark.parametrize("point", ["before_failed_commit", "after_failed_commit"])
def test_strategy_failure_run_and_command_commit_atomically_despite_crash(
    settings: Settings, point: str,
) -> None:
    client = TestClient(create_app(settings))
    rid = f"strategy-failed-crash-{point}"
    submit(client, STRATEGY_RUN, _run_payload_for_missing_dataset(), request_id=rid)

    def crash(boundary: str) -> None:
        if boundary == point:
            raise SimulatedWorkerCrash(boundary)

    first = Worker(settings, log_stream=io.StringIO()).start()
    try:
        first.fault_hook = crash
        with pytest.raises(SimulatedWorkerCrash):
            first.tick()
    finally:
        first.shutdown()

    if point == "before_failed_commit":
        with connect_ro(settings.db_path) as con:
            assert con.execute("SELECT status FROM command_log WHERE request_id=?", (rid,)).fetchone()[0] == "ACCEPTED"
            assert con.execute("SELECT COUNT(*) AS n FROM strategy_runs WHERE request_id=?", (rid,)).fetchone()["n"] == 0
            assert _audit_count(settings, "STRATEGY_RUN_FAILED") == 0

    second = Worker(settings, log_stream=io.StringIO()).start()
    try:
        result = wait_command_via_ticks(second, client, rid)
    finally:
        second.shutdown()

    assert result["status"] == "failed", result
    with connect_ro(settings.db_path) as con:
        command = con.execute("SELECT status, attempts FROM command_log WHERE request_id=?", (rid,)).fetchone()
        assert command["status"] == "FAILED" and int(command["attempts"]) == 1
        rows = con.execute("SELECT * FROM strategy_runs WHERE request_id=?", (rid,)).fetchall()
        assert len(rows) == 1
        assert rows[0]["status"] == "FAILED"
        assert rows[0]["error_code"] and rows[0]["error_detail"]
        assert rows[0]["implementation_fingerprint"] == strategy_implementation_fingerprint(DualMovingAverageStrategy())
        assert rows[0]["input_hash"]
        assert con.execute(
            "SELECT COUNT(*) AS n FROM audit_log WHERE event_type='STRATEGY_RUN_FAILED' AND request_id=?", (rid,)
        ).fetchone()["n"] == 1
        assert con.execute(
            "SELECT COUNT(*) AS n FROM audit_log WHERE event_type='COMMAND_FAILED' AND request_id=?", (rid,)
        ).fetchone()["n"] == 1


@pytest.mark.parametrize("point", ["before_business_commit", "after_business_commit"])
def test_successful_strategy_run_crash_recovery_is_exactly_once(
    settings: Settings, point: str,
) -> None:
    client = TestClient(create_app(settings))
    rid = f"strategy-success-crash-{point}"
    submit(client, STRATEGY_RUN, _run_payload(), request_id=rid)

    def crash(boundary: str) -> None:
        if boundary == point:
            raise SimulatedWorkerCrash(boundary)

    first = Worker(settings, log_stream=io.StringIO()).start()
    try:
        first.fault_hook = crash
        with pytest.raises(SimulatedWorkerCrash):
            first.tick()
    finally:
        first.shutdown()

    with connect_ro(settings.db_path) as con:
        command = con.execute("SELECT status, attempts FROM command_log WHERE request_id=?", (rid,)).fetchone()
        runs = con.execute("SELECT COUNT(*) AS n FROM strategy_runs WHERE request_id=?", (rid,)).fetchone()["n"]
        completed = _audit_count(settings, "STRATEGY_RUN_COMPLETED")
        if point == "before_business_commit":
            # The whole mutation rolled back: only the durable ACCEPTED command remains.
            assert command["status"] == "ACCEPTED" and int(command["attempts"]) == 0
            assert runs == 0 and completed == 0
        else:
            # The business row, completion and audit are already durably committed.
            assert command["status"] == "APPLIED" and int(command["attempts"]) == 1
            assert runs == 1 and completed == 1

    second = Worker(settings, log_stream=io.StringIO()).start()
    try:
        result = wait_command_via_ticks(second, client, rid)
        second.tick()
    finally:
        second.shutdown()

    assert result["status"] == "done", result
    with connect_ro(settings.db_path) as con:
        command = con.execute("SELECT status, attempts FROM command_log WHERE request_id=?", (rid,)).fetchone()
        assert command["status"] == "APPLIED" and int(command["attempts"]) == 1
        rows = con.execute("SELECT * FROM strategy_runs WHERE request_id=?", (rid,)).fetchall()
        assert len(rows) == 1 and rows[0]["status"] == "SUCCEEDED"
        assert rows[0]["execution_identity_json"] and rows[0]["execution_identity_hash"]
        assert con.execute(
            "SELECT COUNT(*) AS n FROM audit_log WHERE event_type='STRATEGY_RUN_COMPLETED' AND request_id=?", (rid,)
        ).fetchone()["n"] == 1
        assert con.execute(
            "SELECT COUNT(*) AS n FROM audit_log WHERE event_type='COMMAND_APPLIED' AND request_id=?", (rid,)
        ).fetchone()["n"] == 1
