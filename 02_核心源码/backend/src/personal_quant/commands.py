"""Local file inbox commands and validation shared by API and worker."""

from __future__ import annotations

import hashlib
import json
import re
import uuid
from datetime import date
from pathlib import Path
from typing import Any

from .fsutil import atomic_create_json, atomic_write_json, read_json
from .timeutil import utc_now_iso

REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")

ORDER_SUBMIT = "paper.order.submit"
DEMO_ECHO = "demo.echo"
COMPUTE_SLEEP = "compute.sleep"
PROTO_SEED_PENDING = "proto.seed_pending_orders"
DATA_COLLECT = "market_data.collect"
RULE_SET_IMPORT = "market_rules.import"
UNIVERSE_SNAPSHOT_IMPORT = "market_universe.import"
STRATEGY_RUN = "strategy.run"
ALLOWED_KINDS = {ORDER_SUBMIT, DEMO_ECHO, COMPUTE_SLEEP, PROTO_SEED_PENDING, DATA_COLLECT,
                 RULE_SET_IMPORT, UNIVERSE_SNAPSHOT_IMPORT, STRATEGY_RUN}
SYMBOL_RE = re.compile(r"^\d{6}$")
RULE_SET_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_.-]{0,63}$")


class CommandError(ValueError):
    """Invalid command envelope or payload (never auto-retried)."""


class CommandConflict(CommandError):
    """A request_id/idempotency identity was reused for different content."""

    def __init__(self, code: str, detail: str = "", *, existing_request_id: str | None = None) -> None:
        self.code = code
        self.existing_request_id = existing_request_id
        super().__init__(detail or code)


def record_audit_request(runtime_dir: str | Path, *, event_type: str, request_id: str | None,
                         payload: dict[str, Any], actor: str = "api",
                         conflict: dict[str, Any] | None = None) -> Path:
    """Durably hand an audit-only event from the read-only API to the single worker writer."""
    target_dir = Path(runtime_dir) / "audit_inbox"
    target_dir.mkdir(parents=True, exist_ok=True)
    entry = {
        "event_type": event_type,
        "actor": actor,
        "request_id": request_id,
        "payload": payload,
        "conflict": conflict,
        "created_at": utc_now_iso(),
    }
    return atomic_write_json(target_dir / f"{uuid.uuid4().hex}.json", entry)


def new_request_id() -> str:
    return uuid.uuid4().hex


def canonical_payload_hash(kind: str, payload: dict[str, Any]) -> str:
    canonical = json.dumps({"kind": kind, "payload": payload}, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _need_str(payload: dict[str, Any], key: str, *, max_len: int = 128) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value.strip() or len(value) > max_len:
        raise CommandError(f"{key} must be a non-empty string of at most {max_len} characters")
    return value


def _need_int(payload: dict[str, Any], key: str, *, minimum: int, maximum: int) -> int:
    value = payload.get(key)
    if isinstance(value, bool) or not isinstance(value, int) or not (minimum <= value <= maximum):
        raise CommandError(f"{key} must be an integer in [{minimum}, {maximum}]")
    return value


def _need_date(payload: dict[str, Any], key: str) -> str:
    value = _need_str(payload, key, max_len=10)
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise CommandError(f"{key} must be an ISO date YYYY-MM-DD") from exc
    if parsed.isoformat() != value:
        raise CommandError(f"{key} must be an ISO date YYYY-MM-DD")
    return value


def _need_float(payload: dict[str, Any], key: str, *, minimum: float, maximum: float, default: float) -> float:
    value = payload.get(key, default)
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not (minimum <= float(value) <= maximum):
        raise CommandError(f"{key} must be a number in [{minimum}, {maximum}]")
    return float(value)


def _need_symbols(payload: dict[str, Any], key: str, *, maximum: int) -> list[str]:
    value = payload.get(key)
    if not isinstance(value, list) or not (1 <= len(value) <= maximum):
        raise CommandError(f"{key} must be a list of 1..{maximum} six-digit A-share codes")
    if any(not isinstance(item, str) or not SYMBOL_RE.fullmatch(item) for item in value):
        raise CommandError(f"{key} entries must be six-digit strings")
    if len(set(value)) != len(value):
        raise CommandError(f"{key} must not contain duplicates")
    return list(value)


def _optional_missing_evidence(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Validate the envelope of optional missing-bar evidence.

    Semantic checks (symbol, reason, provenance, dates and listing/delisting boundaries) live in
    ``marketdata.quality`` so a malformed record can never silently excuse a gap.  Here we only
    reject shapes that cannot be hashed/processed deterministically or that would make a command
    envelope unreasonably large.
    """
    value = payload.get("missing_evidence", [])
    if value is None:
        return []
    if not isinstance(value, list) or len(value) > 200:
        raise CommandError("missing_evidence must be a list of at most 200 objects")
    for index, item in enumerate(value):
        if not isinstance(item, dict):
            raise CommandError(f"missing_evidence[{index}] must be an object")
        if len(item) > 32 or any(not isinstance(key, str) or len(key) > 64 for key in item):
            raise CommandError(f"missing_evidence[{index}] has too many or invalid fields")
    encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    if len(encoded) > 200_000:
        raise CommandError("missing_evidence is too large (max 200000 UTF-8 bytes)")
    return value


def _optional_url(payload: dict[str, Any]) -> str | None:
    value = payload.get("source_url")
    if value is None:
        return None
    if not isinstance(value, str) or len(value) > 500:
        raise CommandError("source_url must be a string of at most 500 characters")
    if value and not value.startswith(("https://", "http://")):
        raise CommandError("source_url must start with http:// or https://")
    return value or None


def validate_payload(kind: str, payload: Any) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise CommandError("payload must be a JSON object")
    if kind == ORDER_SUBMIT:
        account_id = payload.get("account_id", "paper-default")
        if not isinstance(account_id, str) or not REQUEST_ID_RE.match(account_id):
            raise CommandError("account_id is invalid")
        return {
            "account_id": account_id,
            "client_order_id": _need_str(payload, "client_order_id", max_len=128),
            "symbol": _need_str(payload, "symbol", max_len=32).upper(),
            "side": _enum(payload, "side", {"BUY", "SELL"}),
            "quantity": _need_int(payload, "quantity", minimum=1, maximum=1_000_000_000),
            "limit_price_cents": _need_int(payload, "limit_price_cents", minimum=1, maximum=1_000_000_000_000),
        }
    if kind == DEMO_ECHO:
        value = payload.get("value", "")
        if not isinstance(value, (str, int, float, bool, list, dict)) and value is not None:
            raise CommandError("value must be JSON-compatible")
        return {"value": value}
    if kind == COMPUTE_SLEEP:
        seconds = payload.get("seconds", 1.0)
        if isinstance(seconds, bool) or not isinstance(seconds, (int, float)) or not (0 < float(seconds) <= 3600):
            raise CommandError("seconds must be a number in (0, 3600]")
        mode = payload.get("mode", "cpu_io")
        if mode not in {"cpu", "io", "cpu_io"}:
            raise CommandError("mode must be cpu, io, or cpu_io")
        ignore_cancel = payload.get("ignore_cancel", False)
        if not isinstance(ignore_cancel, bool):
            raise CommandError("ignore_cancel must be boolean")
        return {"seconds": float(seconds), "mode": mode, "ignore_cancel": ignore_cancel}
    if kind == PROTO_SEED_PENDING:
        # Benchmark/demo-only helper for the M0 prototype: creates paper orders that are
        # intentionally left PENDING so the T-K1 "cancel 500 unfilled orders" path is measurable.
        account_id = payload.get("account_id", "paper-default")
        if not isinstance(account_id, str) or not REQUEST_ID_RE.match(account_id):
            raise CommandError("account_id is invalid")
        prefix = _need_str(payload, "prefix", max_len=64)
        count = _need_int(payload, "count", minimum=1, maximum=5000)
        return {"account_id": account_id, "prefix": prefix, "count": count}
    if kind == DATA_COLLECT:
        symbols = _need_symbols(payload, "symbols", maximum=20)
        start_date = _need_date(payload, "start_date")
        end_date = _need_date(payload, "end_date")
        if start_date > end_date:
            raise CommandError("start_date must not be after end_date")
        adjust = payload.get("adjust", "none")
        if adjust not in {"none", "qfq", "hfq"}:
            raise CommandError("adjust must be one of ['none', 'qfq', 'hfq']")
        primary = payload.get("primary", "akshare")
        if primary != "akshare":
            raise CommandError("primary must be 'akshare'")
        fallback = payload.get("fallback", "baostock")
        if fallback not in {"baostock", None}:
            raise CommandError("fallback must be 'baostock' or null")
        cross_check = payload.get("cross_check", False)
        if not isinstance(cross_check, bool):
            raise CommandError("cross_check must be boolean")
        if cross_check and fallback is None:
            raise CommandError("cross_check requires a fallback provider")
        return {
            "symbols": symbols,
            "start_date": start_date,
            "end_date": end_date,
            "adjust": adjust,
            "primary": primary,
            "fallback": fallback,
            "cross_check": cross_check,
            "min_interval_s": _need_float(payload, "min_interval_s", minimum=0.0, maximum=10.0, default=0.5),
            "max_attempts": _need_int(payload, "max_attempts", minimum=1, maximum=10) if "max_attempts" in payload else 3,
            "retry_base_s": _need_float(payload, "retry_base_s", minimum=0.0, maximum=60.0, default=0.5),
            "max_job_attempts": _need_int(payload, "max_job_attempts", minimum=1, maximum=5)
            if "max_job_attempts" in payload else 2,
            "missing_evidence": _optional_missing_evidence(payload),
        }
    if kind == RULE_SET_IMPORT:
        rule_set_id = _need_str(payload, "rule_set_id", max_len=64)
        if not RULE_SET_ID_RE.fullmatch(rule_set_id):
            raise CommandError("rule_set_id must match [a-z0-9][a-z0-9_.-]{0,63}")
        version = _need_int(payload, "version", minimum=1, maximum=1_000_000)
        scope = _need_str(payload, "scope", max_len=32)
        effective_from = _need_date(payload, "effective_from")
        published_at = _need_date(payload, "published_at")
        rules = payload.get("rules")
        if not isinstance(rules, dict):
            raise CommandError("rules must be a JSON object")
        encoded = json.dumps(rules, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        if len(encoded) > 200_000:
            raise CommandError("rules is too large (max 200000 UTF-8 bytes)")
        description = payload.get("description")
        if description is not None and (not isinstance(description, str) or len(description) > 1000):
            raise CommandError("description must be a string of at most 1000 characters")
        return {
            "rule_set_id": rule_set_id,
            "version": version,
            "name": _need_str(payload, "name", max_len=128),
            "scope": scope,
            "effective_from": effective_from,
            "published_at": published_at,
            "source": _need_str(payload, "source", max_len=256),
            "source_url": _optional_url(payload),
            "description": description,
            "rules": rules,
        }
    if kind == UNIVERSE_SNAPSHOT_IMPORT:
        universe_name = _need_str(payload, "universe_name", max_len=64)
        if not RULE_SET_ID_RE.fullmatch(universe_name):
            raise CommandError("universe_name must match [a-z0-9][a-z0-9_.-]{0,63}")
        rule_set_id = _need_str(payload, "rule_set_id", max_len=64)
        if not RULE_SET_ID_RE.fullmatch(rule_set_id):
            raise CommandError("rule_set_id must match [a-z0-9][a-z0-9_.-]{0,63}")
        snapshot_id = payload.get("snapshot_id")
        if snapshot_id is not None and (
            not isinstance(snapshot_id, str) or not REQUEST_ID_RE.fullmatch(snapshot_id)
        ):
            raise CommandError("snapshot_id is invalid")
        description = payload.get("description")
        if description is not None and (not isinstance(description, str) or len(description) > 1000):
            raise CommandError("description must be a string of at most 1000 characters")
        return {
            "snapshot_id": snapshot_id,
            "universe_name": universe_name,
            "asof_date": _need_date(payload, "asof_date"),
            "published_at": _need_date(payload, "published_at"),
            "rule_set_id": rule_set_id,
            "rule_set_version": _need_int(payload, "rule_set_version", minimum=1, maximum=1_000_000),
            "source": _need_str(payload, "source", max_len=256),
            "source_url": _optional_url(payload),
            "description": description,
            "constituents": _need_symbols(payload, "constituents", maximum=5000),
        }
    if kind == STRATEGY_RUN:
        from .strategy.contract import SEMVER_PATTERN, STRATEGY_ID_PATTERN, StrategyError
        from .strategy.data import normalize_as_of
        from .strategy.registry import default_registry

        strategy_id = _need_str(payload, "strategy_id", max_len=48)
        if not STRATEGY_ID_PATTERN.fullmatch(strategy_id):
            raise CommandError("strategy_id is invalid")
        strategy_version = payload.get("strategy_version")
        if strategy_version is not None and (
            not isinstance(strategy_version, str) or not SEMVER_PATTERN.fullmatch(strategy_version)
        ):
            raise CommandError("strategy_version must be semver (x.y.z)")
        parameters = payload.get("parameters", {})
        if not isinstance(parameters, dict):
            raise CommandError("parameters must be a JSON object")
        encoded = json.dumps(parameters, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        if len(encoded) > 16_384:
            raise CommandError("parameters is too large (max 16384 UTF-8 bytes)")
        try:
            strategy = default_registry().get(strategy_id, strategy_version, runnable=True)
            normalized_parameters = strategy.validate_parameters(parameters)
        except StrategyError as exc:
            raise CommandError(str(exc)) from exc
        raw_input = payload.get("input")
        if not isinstance(raw_input, dict):
            raise CommandError("input must be a JSON object")
        input_kind = raw_input.get("kind")
        clean_input: dict[str, Any]
        if input_kind == "synthetic":
            symbols = _need_symbols(raw_input, "symbols", maximum=20)
            start_date = _need_date(raw_input, "start_date")
            end_date = _need_date(raw_input, "end_date")
            if start_date > end_date:
                raise CommandError("start_date must not be after end_date")
            seed = _need_int(raw_input, "seed", minimum=0, maximum=2**32 - 1) if "seed" in raw_input else 0
            clean_input = {
                "kind": "synthetic",
                "symbols": symbols,
                "start_date": start_date,
                "end_date": end_date,
                "seed": seed,
            }
            if "as_of" in raw_input:
                as_of = _need_str(raw_input, "as_of", max_len=64)
                try:
                    normalize_as_of(as_of)
                except StrategyError as exc:
                    raise CommandError(str(exc)) from exc
                clean_input["as_of"] = as_of
        elif input_kind == "dataset":
            dataset_version = _need_str(raw_input, "dataset_version", max_len=32)
            if not re.fullmatch(r"ds-[0-9a-f]{16}", dataset_version):
                raise CommandError("dataset_version must match ds-<16 hex>")
            as_of = _need_str(raw_input, "as_of", max_len=64)
            try:
                normalize_as_of(as_of)
            except StrategyError as exc:
                raise CommandError(str(exc)) from exc
            clean_input = {"kind": "dataset", "dataset_version": dataset_version, "as_of": as_of}
            if "symbols" in raw_input:
                clean_input["symbols"] = _need_symbols(raw_input, "symbols", maximum=50)
        else:
            raise CommandError("input.kind must be synthetic or dataset")
        return {
            "strategy_id": strategy_id,
            "strategy_version": strategy_version,
            "parameters": normalized_parameters,
            "input": clean_input,
        }
    raise CommandError(f"unsupported command kind: {kind!r}")


def _enum(payload: dict[str, Any], key: str, allowed: set[str]) -> str:
    value = payload.get(key)
    if value not in allowed:
        raise CommandError(f"{key} must be one of {sorted(allowed)}")
    return str(value)


def make_envelope(kind: str, payload: dict[str, Any], *, request_id: str | None = None,
                  idempotency_key: str | None = None) -> dict[str, Any]:
    request = request_id or new_request_id()
    if not REQUEST_ID_RE.match(request):
        raise CommandError("request_id must match [A-Za-z0-9][A-Za-z0-9_.-]{0,127}")
    idem = idempotency_key or request
    if not isinstance(idem, str) or not idem.strip() or len(idem) > 200:
        raise CommandError("idempotency_key must be 1..200 characters")
    clean_payload = validate_payload(kind, payload)
    return {
        "schema_version": 1,
        "request_id": request,
        "idempotency_key": idem,
        "kind": kind,
        "payload": clean_payload,
        "created_at": utc_now_iso(),
    }


def validate_envelope(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise CommandError("command file must contain a JSON object")
    request = raw.get("request_id")
    if not isinstance(request, str) or not REQUEST_ID_RE.match(request):
        raise CommandError("invalid request_id")
    idem = raw.get("idempotency_key")
    if not isinstance(idem, str) or not idem.strip() or len(idem) > 200:
        raise CommandError("invalid idempotency_key")
    kind = raw.get("kind")
    if kind not in ALLOWED_KINDS:
        raise CommandError(f"unsupported command kind: {kind!r}")
    payload = validate_payload(kind, raw.get("payload"))
    return {
        "schema_version": int(raw.get("schema_version", 1)),
        "request_id": request,
        "idempotency_key": idem,
        "kind": kind,
        "payload": payload,
        "created_at": raw.get("created_at") or utc_now_iso(),
    }


class CommandStore:
    def __init__(self, runtime_dir: str | Path) -> None:
        base = Path(runtime_dir) / "commands"
        self.base = base
        self.inbox = base / "inbox"
        self.processing = base / "processing"
        self.done = base / "done"
        self.failed = base / "failed"
        self.idempotency = base / "idempotency"
        for d in (self.inbox, self.processing, self.done, self.failed, self.idempotency):
            d.mkdir(parents=True, exist_ok=True)

    def submit(self, envelope: dict[str, Any]) -> Path:
        return self.submit_checked(envelope)[0]

    def submit_checked(self, envelope: dict[str, Any]) -> tuple[Path, bool, str]:
        """Create the inbox file without overwriting; return (path, deduplicated, primary_request_id).

        The idempotency marker is claimed BEFORE the watched inbox file is published. A
        losing concurrent request therefore never exposes a command to the worker, even
        for a few milliseconds. The marker also records the winning request_id so an
        identical replay with another request_id is deduplicated and different content
        raises IDEMPOTENCY_CONFLICT immediately.
        """
        request = envelope["request_id"]
        idem = envelope["idempotency_key"]
        kind = envelope["kind"]
        phash = canonical_payload_hash(kind, envelope["payload"])
        marker = self.idempotency / f"{hashlib.sha256(idem.encode('utf-8')).hexdigest()}.json"
        marker_body = {"request_id": request, "idempotency_key": idem, "kind": kind, "payload_hash": phash}
        marker_created = False
        try:
            atomic_create_json(marker, marker_body)
            marker_created = True
        except FileExistsError:
            try:
                prior = read_json(marker)
            except Exception:
                prior = {}
            prior_rid = str(prior.get("request_id") or "") if isinstance(prior, dict) else ""
            same = (
                isinstance(prior, dict)
                and prior.get("kind") == kind
                and prior.get("payload_hash") == phash
                and prior.get("idempotency_key") == idem
            )
            if not same or not prior_rid:
                code = "REQUEST_ID_CONFLICT" if prior_rid == request else "IDEMPOTENCY_CONFLICT"
                raise CommandConflict(code,
                                      "command identity already belongs to different content",
                                      existing_request_id=prior_rid or None) from None
            if prior_rid != request:
                # The winner may have crashed between marker and inbox publication; heal
                # that tiny window before reporting the duplicate as accepted.
                primary = self.inbox / f"{prior_rid}.json"
                self._ensure_inbox_target(primary, dict(envelope, request_id=prior_rid))
                return primary, True, prior_rid
            # Same request raced with itself (or retried after a crash): fall through and
            # make sure its inbox file exists and matches this exact command.

        target = self.inbox / f"{request}.json"
        try:
            created_target = self._ensure_inbox_target(target, envelope)
        except BaseException:
            # The marker is unusable if its target belongs to a different command. Remove
            # only the marker for this exact request/content; never touch another winner.
            try:
                marker.unlink(missing_ok=True)
            except OSError:
                pass
            raise
        return target, not (marker_created and created_target), request

    def _ensure_inbox_target(self, target: Path, envelope: dict[str, Any]) -> bool:
        """Publish an inbox file once; return True if created, False if identical existing."""
        request = envelope["request_id"]
        idem = envelope["idempotency_key"]
        kind = envelope["kind"]
        phash = canonical_payload_hash(kind, envelope["payload"])
        try:
            atomic_create_json(target, envelope)
            return True
        except FileExistsError:
            try:
                existing = validate_envelope(read_json(target))
            except Exception as exc:
                raise CommandConflict("REQUEST_ID_CONFLICT", f"existing command is unreadable: {exc}",
                                      existing_request_id=request) from exc
            same = (
                existing["kind"] == kind
                and existing["idempotency_key"] == idem
                and canonical_payload_hash(existing["kind"], existing["payload"]) == phash
            )
            if not same:
                raise CommandConflict("REQUEST_ID_CONFLICT",
                                      "request_id already belongs to a different command",
                                      existing_request_id=existing["request_id"]) from None
            return False

    def list_inbox(self) -> list[Path]:
        return sorted(p for p in self.inbox.glob("*.json") if p.is_file())

    def list_processing(self) -> list[Path]:
        return sorted(p for p in self.processing.glob("*.json") if p.is_file())

    def read(self, path: Path) -> dict[str, Any]:
        return validate_envelope(read_json(path))

    def claim(self, path: Path, request_id: str) -> Path:
        # A per-claim suffix guarantees two durable deliveries with the same request_id
        # (for example an API retry racing with claim) can never overwrite each other.
        # The worker's command_log identity check then rejects/aliases the second copy.
        target = self.processing / f"{request_id}.{uuid.uuid4().hex}.json"
        path.replace(target)
        return target

    def finish(self, path: Path, *, ok: bool) -> Path:
        dest_dir = self.done if ok else self.failed
        dest_dir.mkdir(parents=True, exist_ok=True)
        # Keep the original bytes for audit; the claim suffix keeps names unique.
        target = dest_dir / path.name
        if target.exists():
            target = dest_dir / f"{path.stem}.{uuid.uuid4().hex}.json"
        path.replace(target)
        return target

    def requeue_processing(self) -> list[Path]:
        """Return processing files to inbox before startup replay."""
        moved: list[Path] = []
        for p in self.list_processing():
            target = self.inbox / p.name
            if target.exists():
                target = self.inbox / f"{p.stem}.{uuid.uuid4().hex}.json"
            p.replace(target)
            moved.append(target)
        return moved
