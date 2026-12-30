"""Versioned market rule sets and point-in-time historical universe snapshots.

Imports are applied by the worker inside the command transaction. Queries are pure
SQLite reads and fail closed when a rule/snapshot is absent or not yet published.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import date
from typing import Any

from ..gateway import OrderRejected
from .contract import canonical_json_bytes


class RuleNotFound(LookupError):
    pass


class UniverseNotFound(LookupError):
    pass


def _hash_obj(value: Any) -> str:
    return hashlib.sha256(canonical_json_bytes(value)).hexdigest()


def rule_content_hash(payload: dict[str, Any]) -> str:
    return _hash_obj({
        "rule_set_id": payload["rule_set_id"],
        "version": int(payload["version"]),
        "name": payload["name"],
        "scope": payload["scope"],
        "effective_from": payload["effective_from"],
        "published_at": payload["published_at"],
        "source": payload["source"],
        "source_url": payload.get("source_url"),
        "description": payload.get("description"),
        "rules": payload["rules"],
    })


def universe_content_hash(payload: dict[str, Any]) -> str:
    return _hash_obj({
        "universe_name": payload["universe_name"],
        "asof_date": payload["asof_date"],
        "published_at": payload["published_at"],
        "rule_set_id": payload["rule_set_id"],
        "rule_set_version": int(payload["rule_set_version"]),
        "source": payload["source"],
        "source_url": payload.get("source_url"),
        "description": payload.get("description"),
        "constituents": sorted(str(item) for item in payload["constituents"]),
    })


def _iso_date(value: str, name: str) -> str:
    parsed = date.fromisoformat(value)
    if parsed.isoformat() != value:
        raise ValueError(f"{name} must be an ISO date")
    return value


def apply_rule_set_import_in_tx(
    con: sqlite3.Connection, payload: dict[str, Any], *, request_id: str | None = None
) -> dict[str, Any]:
    rule_hash = rule_content_hash(payload)
    existing = con.execute(
        "SELECT rules_hash, rules_json FROM rule_sets WHERE rule_set_id=? AND version=?",
        (payload["rule_set_id"], int(payload["version"])),
    ).fetchone()
    if existing is not None:
        if existing["rules_hash"] != rule_hash:
            raise OrderRejected(
                "RULE_SET_CONFLICT",
                f"rule_set_id={payload['rule_set_id']} version={payload['version']} already has different content",
            )
        return {
            "rule_set_id": payload["rule_set_id"],
            "version": int(payload["version"]),
            "rules_hash": rule_hash,
            "created": False,
        }
    now = payload.get("created_at")
    # created_at is supplied by the caller (worker) if available; timeutil avoids a hidden dependency.
    from ..timeutil import utc_now_iso

    now = now or utc_now_iso()
    con.execute(
        """INSERT INTO rule_sets(rule_set_id, version, name, scope, effective_from, published_at,
                                  source, source_url, description, rules_json, rules_hash, created_at)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
        (
            payload["rule_set_id"], int(payload["version"]), payload["name"], payload["scope"],
            payload["effective_from"], payload["published_at"], payload["source"],
            payload.get("source_url"), payload.get("description"),
            json.dumps(payload["rules"], ensure_ascii=False, sort_keys=True, separators=(",", ":")),
            rule_hash, now,
        ),
    )
    return {
        "rule_set_id": payload["rule_set_id"],
        "version": int(payload["version"]),
        "rules_hash": rule_hash,
        "created": True,
    }


def apply_universe_import_in_tx(
    con: sqlite3.Connection, payload: dict[str, Any], *, request_id: str | None = None
) -> dict[str, Any]:
    rule = con.execute(
        "SELECT rule_set_id, version, effective_from, published_at FROM rule_sets WHERE rule_set_id=? AND version=?",
        (payload["rule_set_id"], int(payload["rule_set_version"])),
    ).fetchone()
    if rule is None:
        raise OrderRejected(
            "UNIVERSE_RULE_NOT_FOUND",
            f"rule set {payload['rule_set_id']} version {payload['rule_set_version']} does not exist",
        )
    if str(rule["effective_from"]) > str(payload["asof_date"]):
        raise OrderRejected(
            "UNIVERSE_RULE_NOT_EFFECTIVE",
            f"rule set {payload['rule_set_id']} v{payload['rule_set_version']} is not effective on {payload['asof_date']}",
        )
    if str(rule["published_at"]) > str(payload["published_at"]):
        raise OrderRejected(
            "UNIVERSE_RULE_NOT_KNOWN",
            "rule set was published after the universe snapshot was published",
        )
    constituents = sorted(str(item) for item in payload["constituents"])
    content_hash = universe_content_hash(dict(payload, constituents=constituents))
    snapshot_id = payload.get("snapshot_id") or f"snap-{content_hash[:16]}"
    existing = con.execute(
        "SELECT constituents_hash FROM universe_snapshots WHERE snapshot_id=?", (snapshot_id,)
    ).fetchone()
    if existing is not None:
        if existing["constituents_hash"] != content_hash:
            raise OrderRejected(
                "UNIVERSE_SNAPSHOT_CONFLICT",
                f"snapshot_id={snapshot_id} already has different content",
            )
        return {
            "snapshot_id": snapshot_id,
            "constituents_hash": content_hash,
            "constituent_count": len(constituents),
            "created": False,
        }
    from ..timeutil import utc_now_iso

    now = utc_now_iso()
    con.execute(
        """INSERT INTO universe_snapshots(snapshot_id, universe_name, asof_date, published_at,
                                          rule_set_id, rule_set_version, source, source_url, description,
                                          constituents_json, constituents_hash, created_at)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
        (
            snapshot_id, payload["universe_name"], payload["asof_date"], payload["published_at"],
            payload["rule_set_id"], int(payload["rule_set_version"]), payload["source"],
            payload.get("source_url"), payload.get("description"),
            json.dumps(constituents, ensure_ascii=False, separators=(",", ":")), content_hash, now,
        ),
    )
    return {
        "snapshot_id": snapshot_id,
        "universe_name": payload["universe_name"],
        "asof_date": payload["asof_date"],
        "constituents_hash": content_hash,
        "constituent_count": len(constituents),
        "created": True,
    }


def resolve_rule_set(
    con: sqlite3.Connection, rule_set_id: str, *, effective_date: str, known_by: str | None = None
) -> dict[str, Any]:
    effective = _iso_date(effective_date, "effective_date")
    known = _iso_date(known_by or effective_date, "known_by")
    row = con.execute(
        """SELECT * FROM rule_sets
           WHERE rule_set_id=? AND effective_from<=? AND published_at<=?
           ORDER BY version DESC, effective_from DESC LIMIT 1""",
        (rule_set_id, effective, known),
    ).fetchone()
    if row is None:
        raise RuleNotFound(
            f"no published rule set {rule_set_id!r} effective on {effective} and known by {known}"
        )
    item = dict(row)
    item["version"] = int(item["version"])
    item["rules"] = json.loads(item.pop("rules_json"))
    item["requested_effective_date"] = effective
    item["known_by"] = known
    return item


def resolve_universe(
    con: sqlite3.Connection, universe_name: str, *, asof_date: str, known_by: str | None = None
) -> dict[str, Any]:
    asof = _iso_date(asof_date, "asof_date")
    known = _iso_date(known_by or asof_date, "known_by")
    row = con.execute(
        """SELECT * FROM universe_snapshots
           WHERE universe_name=? AND asof_date<=? AND published_at<=?
           ORDER BY asof_date DESC, published_at DESC, snapshot_id DESC LIMIT 1""",
        (universe_name, asof, known),
    ).fetchone()
    if row is None:
        raise UniverseNotFound(
            f"no published universe snapshot {universe_name!r} as of {asof} and known by {known}"
        )
    item = dict(row)
    item["rule_set_version"] = int(item["rule_set_version"])
    item["constituents"] = json.loads(item.pop("constituents_json"))
    item["requested_asof_date"] = asof
    item["known_by"] = known
    return item
