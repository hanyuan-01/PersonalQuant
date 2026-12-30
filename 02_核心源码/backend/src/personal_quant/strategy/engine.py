"""Deterministic strategy execution and durable run-record helpers."""

from __future__ import annotations

import json
import re
import sqlite3
from collections.abc import Mapping
from datetime import UTC, date, datetime, time
from pathlib import Path
from typing import Any

import pandas as pd

from ..marketdata.contract import canonical_json_bytes, sha256_bytes
from ..marketdata.store import DatasetStore
from ..timeutil import utc_now_iso
from .contract import (
    STRATEGY_API_VERSION,
    SYMBOL_PATTERN,
    Strategy,
    StrategyContractError,
    StrategyError,
    StrategyOutput,
    StrategyRunError,
)
from .data import AsOfDataView, StrategyContext, normalize_as_of
from .identity import (
    FINGERPRINT_ALGORITHM,
    LEGACY_FINGERPRINT_ALGORITHM,
    build_git_commit,
    execution_identity_hash,
    legacy_strategy_implementation_fingerprint,
    runtime_identity_hash,
    strategy_execution_identity,
)
from .registry import StrategyRegistry, default_registry
from .synthetic import MAX_SYMBOLS, SyntheticSpec, generate_synthetic_market, synthetic_symbols

DATASET_VERSION_PATTERN = re.compile(r"^ds-[0-9a-f]{16}$")
MAX_PARAMETER_BYTES = 16_384
RUN_STATUSES = ("SUCCEEDED", "FAILED", "CANCELLED")


def _runtime_identity_difference(stored_json: str | None, current: Mapping[str, Any]) -> str:
    stored: dict[str, Any] = {}
    if stored_json:
        try:
            parsed = json.loads(stored_json)
            if isinstance(parsed, dict):
                stored = parsed
        except (TypeError, ValueError):
            stored = {}
    if not stored:
        return "stored runtime identity details are unavailable (legacy record)"
    changes: list[str] = []
    for field in ("python_version", "python_implementation", "uv_lock_sha256"):
        old = stored.get(field)
        new = current.get(field)
        if old != new:
            changes.append(f"{field}: {old!r} -> {new!r}")
    old_deps = stored.get("dependency_versions")
    new_deps = current.get("dependency_versions")
    if isinstance(old_deps, dict) and isinstance(new_deps, dict):
        names = sorted(set(old_deps) | set(new_deps))
        dep_changes = [f"{name} {old_deps.get(name)!r}->{new_deps.get(name)!r}" for name in names if old_deps.get(name) != new_deps.get(name)]
        if dep_changes:
            changes.append("dependency_versions: " + ", ".join(dep_changes))
    elif old_deps != new_deps:
        changes.append(f"dependency_versions: {old_deps!r} -> {new_deps!r}")
    return "; ".join(changes) if changes else "stored runtime identity hash differs"


_PARAMETER_ERROR_CODES = frozenset(
    {"INVALID_PARAMETERS", "UNKNOWN_PARAMETER", "INVALID_PARAMETER", "PARAMETER_OUT_OF_RANGE", "INVALID_SCHEMA"}
)
_REQUEST_ERROR_CODES = frozenset({"INVALID_PAYLOAD", "INVALID_FILTER"})
_INPUT_ERROR_CODES = frozenset(
    {
        "INVALID_INPUT",
        "INVALID_SYNTHETIC_SPEC",
        "INVALID_DATASET",
        "DATASET_NOT_REGISTERED",
        "SYMBOL_NOT_IN_DATASET",
        "INVALID_SYMBOL",
        "EMPTY_UNIVERSE",
        "UNKNOWN_SYMBOL",
    }
)
_CONTRACT_ERROR_CODES = frozenset(
    {
        "INVALID_OUTPUT",
        "INVALID_SIGNAL",
        "INVALID_ORDER_INTENT",
        "INVALID_AS_OF",
        "INVALID_LOOKBACK",
        "INVALID_HISTORY_SPEC",
    }
)
_DATA_ERROR_CODES = frozenset({"INVALID_MARKET_FRAME", "INVALID_BAR_DATE", "UNKNOWN_FIELD"})
_REGISTRY_ERROR_CODES = frozenset(
    {
        "STRATEGY_NOT_FOUND",
        "STRATEGY_VERSION_NOT_FOUND",
        "STRATEGY_NOT_RUNNABLE",
        "STRATEGY_NOT_REGISTERED",
    }
)
_IDENTITY_ERROR_CODES = frozenset({"STRATEGY_IMPLEMENTATION_MISMATCH", "STRATEGY_EXECUTION_IDENTITY_MISMATCH"})


def strategy_error_category(error_code: str) -> str:
    """Map stable error codes to a small queryable failure category."""
    code = (error_code or "").strip()
    if code in _PARAMETER_ERROR_CODES:
        return "PARAMETER_ERROR"
    if code in _REQUEST_ERROR_CODES:
        return "REQUEST_ERROR"
    if code in _INPUT_ERROR_CODES:
        return "INPUT_ERROR"
    if code in _CONTRACT_ERROR_CODES:
        return "CONTRACT_ERROR"
    if code in _DATA_ERROR_CODES:
        return "DATA_ERROR"
    if code in _REGISTRY_ERROR_CODES:
        return "REGISTRY_ERROR"
    if code in _IDENTITY_ERROR_CODES:
        return "IDENTITY_CONFLICT"
    if code == "KILL_SWITCH_ACTIVE":
        return "KILL_SWITCH"
    if code == "STRATEGY_EXECUTION_FAILED":
        return "EXECUTION_ERROR"
    if code == "STRATEGY_RUN_FAILED":
        return "STRATEGY_ERROR"
    return "WORKER_ERROR" if code else "UNKNOWN_ERROR"


def summarize_error_detail(error_detail: str | None, *, limit: int = 240) -> str | None:
    """Make a single-line, bounded summary without losing the error code."""
    normalized = " ".join((error_detail or "").split())
    if not normalized:
        return None
    if len(normalized) <= limit:
        return normalized
    return normalized[: max(1, limit - 3)].rstrip() + "..."


def _cancel_reason(error_code: str, error_detail: str | None) -> str | None:
    code = (error_code or "").strip()
    detail = summarize_error_detail(error_detail, limit=500)
    if code and detail:
        if detail.startswith(code):
            return detail
        return f"{code}: {detail}"
    return detail or code or None


def _parse_filter_timestamp(value: str, *, end_of_day: bool) -> str:
    raw = value.strip()
    if not raw:
        raise ValueError("time filter must not be empty")
    try:
        if len(raw) == 10 and raw[4] == "-" and raw[7] == "-":
            day = date.fromisoformat(raw)
            combined = datetime.combine(
                day, time.max if end_of_day else time.min, tzinfo=UTC
            )
        else:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=UTC)
            combined = parsed.astimezone(UTC)
    except ValueError as exc:
        raise ValueError(f"invalid ISO date/time filter: {value!r}") from exc
    return combined.isoformat(timespec="microseconds")


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _parse_symbols(raw: Any, *, default: tuple[str, ...] = ()) -> tuple[str, ...]:
    if raw is None:
        return default
    if not isinstance(raw, list) or not raw:
        raise StrategyRunError("INVALID_INPUT", "symbols must be a non-empty JSON array")
    if len(raw) > MAX_SYMBOLS:
        raise StrategyRunError("INVALID_INPUT", f"at most {MAX_SYMBOLS} symbols per run")
    if any(not isinstance(item, str) or not SYMBOL_PATTERN.fullmatch(item) for item in raw):
        raise StrategyRunError("INVALID_INPUT", "symbols must be six-digit A-share codes")
    return synthetic_symbols(raw)


def _synthetic_input(raw: Mapping[str, Any]) -> tuple[AsOfDataView, str, dict[str, Any]]:
    symbols = _parse_symbols(raw.get("symbols"))
    start_date = raw.get("start_date")
    end_date = raw.get("end_date")
    if not isinstance(start_date, str) or not isinstance(end_date, str):
        raise StrategyRunError("INVALID_INPUT", "synthetic input needs start_date and end_date")
    seed = raw.get("seed", 0)
    spec = SyntheticSpec(symbols=symbols, start_date=start_date, end_date=end_date, seed=seed)
    as_of_raw = raw.get("as_of")
    if as_of_raw is None:
        as_of_raw = f"{spec.end_date}T15:00:00+08:00"
    if not isinstance(as_of_raw, str):
        raise StrategyRunError("INVALID_INPUT", "as_of must be a string")
    as_of_text, _ = normalize_as_of(as_of_raw)
    market = generate_synthetic_market(spec)
    view = AsOfDataView(
        market.frames,
        as_of=as_of_text,
        requested_symbols=symbols,
        dataset_version=None,
        source_kind="synthetic",
    )
    input_spec = {**spec.to_dict(), "as_of": as_of_text}
    return view, market.fingerprint, input_spec


def _dataset_input(
    raw: Mapping[str, Any],
    *,
    data_dir: Path,
    connection: sqlite3.Connection | None,
) -> tuple[AsOfDataView, str, dict[str, Any], str]:
    version = raw.get("dataset_version")
    if not isinstance(version, str) or not DATASET_VERSION_PATTERN.fullmatch(version):
        raise StrategyRunError("INVALID_INPUT", "dataset_version must match ds-<16 hex>")
    as_of_raw = raw.get("as_of")
    if not isinstance(as_of_raw, str) or not as_of_raw.strip():
        raise StrategyRunError("INVALID_INPUT", "dataset input requires an explicit as_of")
    as_of_text, _ = normalize_as_of(as_of_raw)
    expected_sha: str | None = None
    if connection is not None:
        row = connection.execute(
            "SELECT manifest_sha256 FROM datasets WHERE dataset_version=?", (version,)
        ).fetchone()
        if row is None:
            raise StrategyRunError("DATASET_NOT_REGISTERED", f"dataset {version} is not registered")
        expected_sha = str(row["manifest_sha256"])
    store = DatasetStore(data_dir)
    manifest = store.verify_dataset(version, expected_manifest_sha256=expected_sha)
    requested_raw = manifest.get("requested_symbols") or manifest.get("symbols") or []
    if not isinstance(requested_raw, list) or not requested_raw:
        raise StrategyRunError("INVALID_DATASET", "dataset manifest has no requested symbols")
    requested = tuple(sorted(dict.fromkeys(str(item) for item in requested_raw)))
    if any(not SYMBOL_PATTERN.fullmatch(symbol) for symbol in requested):
        raise StrategyRunError("INVALID_DATASET", "dataset contains non-six-digit symbols")
    requested_from_input = raw.get("symbols")
    if requested_from_input is not None:
        symbols = _parse_symbols(requested_from_input)
        outside = sorted(set(symbols) - set(requested))
        if outside:
            raise StrategyRunError(
                "SYMBOL_NOT_IN_DATASET", f"symbols not requested by this dataset: {', '.join(outside)}"
            )
    else:
        symbols = requested
    frame = store.read_dataset(version, symbols=list(symbols), expected_manifest_sha256=expected_sha)
    frames: dict[str, pd.DataFrame] = {}
    if not frame.empty:
        for symbol, group in frame.groupby("symbol", sort=False):
            frames[str(symbol)] = group.reset_index(drop=True)
    view = AsOfDataView(
        frames,
        as_of=as_of_text,
        requested_symbols=symbols,
        dataset_version=version,
        source_kind="dataset",
    )
    input_hash = str(manifest.get("identity_hash") or manifest.get("content_hash") or "")
    if not input_hash:
        raise StrategyRunError("INVALID_DATASET", "dataset manifest has no content identity")
    input_spec = {
        "kind": "dataset",
        "dataset_version": version,
        "symbols": list(symbols),
        "as_of": as_of_text,
    }
    return view, input_hash, input_spec, version


def _validate_output(output: StrategyOutput, *, context: StrategyContext, universe: tuple[str, ...]) -> None:
    if not isinstance(output, StrategyOutput):
        raise StrategyContractError("INVALID_OUTPUT", "strategy must return StrategyOutput")
    if output.as_of != context.as_of:
        raise StrategyContractError("INVALID_OUTPUT", "output as_of does not match context as_of")
    allowed = set(universe)
    for signal in output.signals:
        if signal.symbol not in allowed:
            raise StrategyContractError("INVALID_OUTPUT", f"signal symbol {signal.symbol} is not in universe")
    for intent in output.order_intents:
        if intent.symbol not in allowed:
            raise StrategyContractError("INVALID_OUTPUT", f"intent symbol {intent.symbol} is not in universe")


def run_strategy(
    payload: Mapping[str, Any],
    *,
    data_dir: str | Path,
    connection: sqlite3.Connection | None = None,
    registry: StrategyRegistry | None = None,
) -> dict[str, Any]:
    """Run one strategy in-process without touching orders/trades/positions/cash."""
    if not isinstance(payload, Mapping):
        raise StrategyRunError("INVALID_PAYLOAD", "strategy.run payload must be an object")
    strategy_id = payload.get("strategy_id")
    if not isinstance(strategy_id, str) or not strategy_id:
        raise StrategyRunError("INVALID_PAYLOAD", "strategy_id is required")
    version = payload.get("strategy_version")
    if version is not None and not isinstance(version, str):
        raise StrategyRunError("INVALID_PAYLOAD", "strategy_version must be a string")
    registry = registry or default_registry()
    strategy: Strategy = registry.get(strategy_id, version, runnable=True)
    identity = strategy_execution_identity(strategy)
    implementation_fingerprint = str(identity["implementation_fingerprint"])
    git_commit = str(identity["build_git_commit"])
    identity_hash = execution_identity_hash(identity)
    runtime_hash = runtime_identity_hash(identity)
    if connection is not None:
        rows = connection.execute(
            "SELECT implementation_fingerprint, implementation_fingerprint_algorithm, "
            "runtime_identity_hash, execution_identity_json FROM strategy_runs "
            "WHERE strategy_id=? AND strategy_version=? "
            "AND (implementation_fingerprint IS NOT NULL OR runtime_identity_hash IS NOT NULL) "
            "ORDER BY created_at, request_id",
            (strategy.strategy_id, strategy.version),
        ).fetchall()
        legacy_fingerprint: str | None = None
        for existing in rows:
            stored_fingerprint = existing["implementation_fingerprint"]
            if stored_fingerprint and stored_fingerprint != implementation_fingerprint:
                stored_algorithm = existing["implementation_fingerprint_algorithm"]
                if legacy_fingerprint is None:
                    legacy_fingerprint = legacy_strategy_implementation_fingerprint(strategy)
                # v0.7.1 rows have no algorithm column (NULL) and recorded v1.
                legacy_ok = stored_fingerprint == legacy_fingerprint and (
                    stored_algorithm is None or stored_algorithm == LEGACY_FINGERPRINT_ALGORITHM
                )
                if not legacy_ok:
                    raise StrategyRunError(
                        "STRATEGY_IMPLEMENTATION_MISMATCH",
                        f"{strategy.strategy_id}@{strategy.version} was recorded with implementation "
                        f"{stored_fingerprint}; current source fingerprint is {implementation_fingerprint}. "
                        "Publish the changed implementation under a new strategy version.",
                    )
            stored_runtime = existing["runtime_identity_hash"]
            stored_identity_json = existing["execution_identity_json"]
            if not stored_runtime and stored_identity_json:
                try:
                    parsed_identity = json.loads(stored_identity_json)
                except (TypeError, ValueError):
                    parsed_identity = None
                if isinstance(parsed_identity, dict):
                    stored_runtime = runtime_identity_hash(parsed_identity)
            if stored_runtime and stored_runtime != runtime_hash:
                detail = _runtime_identity_difference(stored_identity_json, identity)
                raise StrategyRunError(
                    "STRATEGY_EXECUTION_IDENTITY_MISMATCH",
                    f"{strategy.strategy_id}@{strategy.version} was recorded with a different runtime "
                    f"execution identity: {detail}. Restore the recorded environment or publish a new "
                    "strategy version; project Git commit alone is provenance and is not a conflict.",
                )
    raw_params = payload.get("parameters", {})
    if not isinstance(raw_params, Mapping):
        raise StrategyRunError("INVALID_PAYLOAD", "parameters must be an object")
    if len(_json(raw_params).encode("utf-8")) > MAX_PARAMETER_BYTES:
        raise StrategyRunError("INVALID_PAYLOAD", f"parameters exceed {MAX_PARAMETER_BYTES} bytes")
    params = strategy.validate_parameters(raw_params)
    raw_input = payload.get("input")
    if not isinstance(raw_input, Mapping):
        raise StrategyRunError("INVALID_PAYLOAD", "input must be an object")
    kind = raw_input.get("kind")
    data_path = Path(data_dir)
    dataset_version: str | None = None
    if kind == "synthetic":
        view, input_hash, input_spec = _synthetic_input(raw_input)
    elif kind == "dataset":
        view, input_hash, input_spec, dataset_version = _dataset_input(
            raw_input, data_dir=data_path, connection=connection
        )
    else:
        raise StrategyRunError("INVALID_INPUT", "input.kind must be synthetic or dataset")
    context = StrategyContext(view, strategy.required_history())
    try:
        output = strategy.generate_signals(context, params)
    except StrategyError:
        raise
    except Exception as exc:
        raise StrategyRunError("STRATEGY_EXECUTION_FAILED", str(exc)) from exc
    _validate_output(output, context=context, universe=context.universe())
    output_dict = output.to_dict()
    output_body = {
        "signals": output_dict["signals"],
        "order_intents": output_dict["order_intents"],
        "diagnostics": output_dict["diagnostics"],
    }
    signals_hash = sha256_bytes(canonical_json_bytes(output_body))
    params_hash = sha256_bytes(canonical_json_bytes(params))
    return {
        "api_version": STRATEGY_API_VERSION,
        "strategy_id": strategy.strategy_id,
        "strategy_version": strategy.version,
        "lifecycle": strategy.lifecycle.value,
        "implementation_fingerprint": implementation_fingerprint,
        "implementation_fingerprint_algorithm": FINGERPRINT_ALGORITHM,
        "build_git_commit": git_commit,
        "execution_identity": identity,
        "execution_identity_hash": identity_hash,
        "runtime_identity_hash": runtime_hash,
        "parameters": params,
        "parameters_hash": params_hash,
        "input_kind": kind,
        "dataset_version": dataset_version,
        "input_spec": input_spec,
        "input_hash": input_hash,
        "as_of": context.as_of,
        "status": "SUCCEEDED",
        "result": output_dict,
        "signals_hash": signals_hash,
    }


def execute_strategy_run(
    con: sqlite3.Connection,
    *,
    request_id: str,
    payload: Mapping[str, Any],
    data_dir: str | Path,
) -> dict[str, Any]:
    """Execute and persist a strategy run inside the caller's worker transaction."""
    record = run_strategy(payload, data_dir=data_dir, connection=con)
    now = utc_now_iso()
    con.execute(
        """INSERT INTO strategy_runs(request_id, strategy_id, strategy_version, lifecycle,
               parameters_json, parameters_hash, input_kind, dataset_version, input_spec_json,
               input_hash, as_of, status, result_json, signals_hash, error_code, error_detail,
               implementation_fingerprint, implementation_fingerprint_algorithm, build_git_commit,
               execution_identity_json, execution_identity_hash, runtime_identity_hash,
               error_category, error_summary, cancel_reason, created_at, completed_at)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,NULL,NULL,?,?,?,?,?,?,NULL,NULL,NULL,?,?)""",
        (
            request_id,
            record["strategy_id"],
            record["strategy_version"],
            record["lifecycle"],
            _json(record["parameters"]),
            record["parameters_hash"],
            record["input_kind"],
            record["dataset_version"],
            _json(record["input_spec"]),
            record["input_hash"],
            record["as_of"],
            "SUCCEEDED",
            _json(record["result"]),
            record["signals_hash"],
            record["implementation_fingerprint"],
            record["implementation_fingerprint_algorithm"],
            record["build_git_commit"],
            _json(record["execution_identity"]),
            record["execution_identity_hash"],
            record["runtime_identity_hash"],
            now,
            now,
        ),
    )
    audit_payload = {
        "request_id": request_id,
        "strategy_id": record["strategy_id"],
        "strategy_version": record["strategy_version"],
        "parameters_hash": record["parameters_hash"],
        "input_kind": record["input_kind"],
        "dataset_version": record["dataset_version"],
        "input_hash": record["input_hash"],
        "as_of": record["as_of"],
        "signals_hash": record["signals_hash"],
        "implementation_fingerprint": record["implementation_fingerprint"],
        "implementation_fingerprint_algorithm": record["implementation_fingerprint_algorithm"],
        "build_git_commit": record["build_git_commit"],
        "execution_identity_hash": record["execution_identity_hash"],
        "runtime_identity_hash": record["runtime_identity_hash"],
        "execution_identity": record["execution_identity"],
    }
    con.execute(
        "INSERT INTO audit_log(event_type, actor, request_id, payload_json, created_at) VALUES (?,?,?,?,?)",
        ("STRATEGY_RUN_COMPLETED", "worker", request_id, _json(audit_payload), now),
    )
    return {
        "request_id": request_id,
        "strategy_id": record["strategy_id"],
        "strategy_version": record["strategy_version"],
        "parameters_hash": record["parameters_hash"],
        "input_hash": record["input_hash"],
        "signals_hash": record["signals_hash"],
        "implementation_fingerprint": record["implementation_fingerprint"],
        "implementation_fingerprint_algorithm": record["implementation_fingerprint_algorithm"],
        "build_git_commit": record["build_git_commit"],
        "execution_identity_hash": record["execution_identity_hash"],
        "runtime_identity_hash": record["runtime_identity_hash"],
        "status": "SUCCEEDED",
    }


def persist_strategy_run_failure(
    con: sqlite3.Connection,
    *,
    request_id: str,
    payload: Mapping[str, Any],
    status: str,
    error_code: str,
    error_detail: str,
    registry: StrategyRegistry | None = None,
) -> dict[str, Any]:
    """Persist a FAILED or CANCELLED run in the caller's worker transaction.

    The worker calls this only after the business transaction has rolled back,
    alongside finalizing the command as FAILED/REJECTED. Success writes remain in
    the original single business transaction.
    """
    if status not in {"FAILED", "CANCELLED"}:
        raise ValueError("strategy failure status must be FAILED or CANCELLED")
    registry_instance = registry or default_registry()
    raw_strategy_id = payload.get("strategy_id")
    strategy_id = str(raw_strategy_id) if isinstance(raw_strategy_id, str) and raw_strategy_id else "unknown"
    raw_version = payload.get("strategy_version")
    version: str | None = str(raw_version) if isinstance(raw_version, str) and raw_version else None
    strategy: Strategy | None = None
    try:
        if strategy_id != "unknown":
            strategy = registry_instance.get(strategy_id, version)
    except StrategyError:
        strategy = None
    fingerprint: str | None = None
    fingerprint_algorithm: str | None = None
    identity: dict[str, Any] | None = None
    identity_hash: str | None = None
    runtime_hash: str | None = None
    if strategy is not None:
        strategy_id = strategy.strategy_id
        version = strategy.version
        identity = strategy_execution_identity(strategy)
        fingerprint = str(identity["implementation_fingerprint"])
        fingerprint_algorithm = FINGERPRINT_ALGORITHM
        identity_hash = execution_identity_hash(identity)
        runtime_hash = runtime_identity_hash(identity)
    resolved_version = version or "unknown"

    raw_parameters = payload.get("parameters")
    parameters = dict(raw_parameters) if isinstance(raw_parameters, Mapping) else {}
    parameters_json = _json(parameters)
    parameters_hash = sha256_bytes(canonical_json_bytes(parameters))
    raw_input = payload.get("input")
    input_spec = dict(raw_input) if isinstance(raw_input, Mapping) else {}
    input_kind_value = input_spec.get("kind")
    input_kind = str(input_kind_value) if input_kind_value in ("synthetic", "dataset") else "synthetic"
    raw_dataset = input_spec.get("dataset_version")
    dataset_version = raw_dataset if isinstance(raw_dataset, str) else None
    raw_as_of = input_spec.get("as_of")
    if isinstance(raw_as_of, str) and raw_as_of:
        as_of = raw_as_of
    elif input_kind == "synthetic" and isinstance(input_spec.get("end_date"), str):
        as_of = f"{input_spec['end_date']}T15:00:00+08:00"
    else:
        as_of = "unknown"
    input_spec_json = _json(input_spec)
    # A failed run may never materialize market data. Its input identity is still
    # deterministic: the SHA-256 of the recorded request specification.
    input_hash = sha256_bytes(canonical_json_bytes(input_spec))
    now = utc_now_iso()
    git_commit = str(identity["build_git_commit"]) if identity is not None else build_git_commit()
    error_category = strategy_error_category(error_code)
    error_summary = summarize_error_detail(error_detail)
    cancel_reason = _cancel_reason(error_code, error_detail) if status == "CANCELLED" else None
    identity_json = _json(identity) if identity is not None else None
    cursor = con.execute(
        """INSERT INTO strategy_runs(request_id, strategy_id, strategy_version, lifecycle,
               parameters_json, parameters_hash, input_kind, dataset_version, input_spec_json,
               input_hash, as_of, status, result_json, signals_hash, error_code, error_detail,
               implementation_fingerprint, implementation_fingerprint_algorithm, build_git_commit,
               execution_identity_json, execution_identity_hash, runtime_identity_hash,
               error_category, error_summary, cancel_reason, created_at, completed_at)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?,NULL,NULL,?,?,?,?,?,?,?,?,?,?,?,?,?)
           ON CONFLICT(request_id) DO NOTHING""",
        (
            request_id,
            strategy_id,
            resolved_version,
            "research",
            parameters_json,
            parameters_hash,
            input_kind,
            dataset_version,
            input_spec_json,
            input_hash,
            as_of,
            status,
            error_code,
            error_detail,
            fingerprint,
            fingerprint_algorithm,
            git_commit,
            identity_json,
            identity_hash,
            runtime_hash,
            error_category,
            error_summary,
            cancel_reason,
            now,
            now,
        ),
    )
    if cursor.rowcount:
        event_type = "STRATEGY_RUN_CANCELLED" if status == "CANCELLED" else "STRATEGY_RUN_FAILED"
        audit_payload = {
            "request_id": request_id,
            "strategy_id": strategy_id,
            "strategy_version": resolved_version,
            "parameters_hash": parameters_hash,
            "input_kind": input_kind,
            "dataset_version": dataset_version,
            "input_hash": input_hash,
            "as_of": as_of,
            "error_code": error_code,
            "error_detail": error_detail,
            "error_category": error_category,
            "error_summary": error_summary,
            "cancel_reason": cancel_reason,
            "implementation_fingerprint": fingerprint,
            "implementation_fingerprint_algorithm": fingerprint_algorithm,
            "build_git_commit": git_commit,
            "execution_identity": identity,
            "execution_identity_hash": identity_hash,
            "runtime_identity_hash": runtime_hash,
        }
        con.execute(
            "INSERT INTO audit_log(event_type, actor, request_id, payload_json, created_at) VALUES (?,?,?,?,?)",
            (event_type, "worker", request_id, _json(audit_payload), now),
        )
    return {
        "request_id": request_id,
        "strategy_id": strategy_id,
        "strategy_version": resolved_version,
        "parameters_hash": parameters_hash,
        "input_hash": input_hash,
        "implementation_fingerprint": fingerprint,
        "implementation_fingerprint_algorithm": fingerprint_algorithm,
        "build_git_commit": git_commit,
        "execution_identity_hash": identity_hash,
        "runtime_identity_hash": runtime_hash,
        "error_code": error_code,
        "error_category": error_category,
        "error_summary": error_summary,
        "cancel_reason": cancel_reason,
        "status": status,
    }


def strategy_run_from_row(row: sqlite3.Row | Mapping[str, Any]) -> dict[str, Any]:
    data = dict(row)
    error_code = data.get("error_code")
    error_detail = data.get("error_detail")
    status = data["status"]
    stored_category = data.get("error_category")
    stored_summary = data.get("error_summary")
    stored_cancel_reason = data.get("cancel_reason")
    error_category = stored_category
    if error_category is None and error_code:
        # Pre-v0.7.2 rows did not persist a category. Derive it for reading only;
        # never rewrite historical rows.
        error_category = strategy_error_category(str(error_code))
    error_summary = stored_summary
    if error_summary is None and error_detail:
        error_summary = summarize_error_detail(str(error_detail))
    cancel_reason = stored_cancel_reason
    if cancel_reason is None and status == "CANCELLED":
        cancel_reason = _cancel_reason(str(error_code or ""), str(error_detail) if error_detail else None)
    execution_identity: dict[str, Any] | None = None
    raw_identity = data.get("execution_identity_json")
    if raw_identity:
        try:
            parsed_identity = json.loads(raw_identity)
            if isinstance(parsed_identity, dict):
                execution_identity = parsed_identity
        except (TypeError, ValueError):
            execution_identity = None
    fingerprint = data.get("implementation_fingerprint")
    algorithm = data.get("implementation_fingerprint_algorithm")
    if algorithm is None and fingerprint:
        # v0.7.1 rows recorded v1 fingerprints without an algorithm column.
        algorithm = LEGACY_FINGERPRINT_ALGORITHM
    return {
        "request_id": data["request_id"],
        "strategy_id": data["strategy_id"],
        "strategy_version": data["strategy_version"],
        "lifecycle": data["lifecycle"],
        "parameters": json.loads(data["parameters_json"]),
        "parameters_hash": data["parameters_hash"],
        "input_kind": data["input_kind"],
        "dataset_version": data["dataset_version"],
        "input_spec": json.loads(data["input_spec_json"]),
        "input_hash": data["input_hash"],
        "as_of": data["as_of"],
        "status": status,
        "result": json.loads(data["result_json"]) if data.get("result_json") else None,
        "signals_hash": data["signals_hash"],
        "error_code": error_code,
        "error_detail": error_detail,
        "error_category": error_category,
        "error_summary": error_summary,
        "cancel_reason": cancel_reason,
        "implementation_fingerprint": fingerprint,
        "implementation_fingerprint_algorithm": algorithm,
        "build_git_commit": data.get("build_git_commit"),
        "execution_identity": execution_identity,
        "execution_identity_hash": data.get("execution_identity_hash"),
        "runtime_identity_hash": data.get("runtime_identity_hash"),
        "created_at": data["created_at"],
        "completed_at": data["completed_at"],
    }


def get_strategy_run(con: sqlite3.Connection, request_id: str) -> dict[str, Any] | None:
    row = con.execute("SELECT * FROM strategy_runs WHERE request_id=?", (request_id,)).fetchone()
    return strategy_run_from_row(row) if row is not None else None


def list_strategy_runs(
    con: sqlite3.Connection,
    *,
    limit: int = 50,
    strategy_id: str | None = None,
    status: str | None = None,
    created_from: str | None = None,
    created_to: str | None = None,
) -> list[dict[str, Any]]:
    """Query every run status with optional strategy/status/created-time filters."""
    bounded = max(1, min(int(limit), 200))
    normalized_status: str | None = None
    if status is not None and status.strip():
        normalized_status = status.strip().upper()
        if normalized_status not in RUN_STATUSES:
            raise ValueError(f"unsupported strategy run status: {status!r}")
    clauses: list[str] = []
    parameters: list[Any] = []
    if strategy_id:
        clauses.append("strategy_id=?")
        parameters.append(strategy_id)
    if normalized_status:
        clauses.append("status=?")
        parameters.append(normalized_status)
    lower = _parse_filter_timestamp(created_from, end_of_day=False) if created_from else None
    upper = _parse_filter_timestamp(created_to, end_of_day=True) if created_to else None
    if lower is not None and upper is not None and lower > upper:
        raise ValueError("created_from must not be after created_to")
    if lower is not None:
        clauses.append("created_at>=?")
        parameters.append(lower)
    if upper is not None:
        clauses.append("created_at<=?")
        parameters.append(upper)
    where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
    parameters.append(bounded)
    rows = con.execute(
        f"SELECT * FROM strategy_runs{where} ORDER BY created_at DESC, request_id DESC LIMIT ?",
        parameters,
    ).fetchall()
    return [strategy_run_from_row(row) for row in rows]
