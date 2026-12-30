"""M1-07 hard gate: all nine historical coverage dimensions must be verified."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

COVERAGE_ITEMS: dict[str, str] = {
    "delisted": "退市",
    "historical_st": "历史 ST",
    "historical_constituents": "历史成分",
    "adjustments_and_corporate_actions": "复权与公司行动",
    "suspension_resumption": "停复牌",
    "trading_calendar": "交易日历",
    "listing_delisting_dates": "上市退市日期",
    "code_name_changes": "代码和名称变更",
    "announcement_dates_and_historical_universe": "公告日及历史证券池",
}
VALID_ITEM_STATUSES = {"verified", "partial", "insufficient", "not_assessed"}


def evaluate_coverage_audit(audit: dict[str, Any]) -> dict[str, Any]:
    """Fail closed unless every required item is explicitly ``verified``.

    The audit is an evidence document, not a claim inferred from provider names. Missing
    items, vague scopes, empty gaps or an unverified status can never enter M3.
    """
    errors: list[dict[str, Any]] = []
    items = audit.get("items")
    if not isinstance(items, dict):
        errors.append({"code": "MISSING_ITEMS", "detail": "audit must contain an 'items' object"})
        items = {}
    blocking: list[str] = []
    for key, label in COVERAGE_ITEMS.items():
        item = items.get(key)
        if not isinstance(item, dict):
            errors.append({"code": "MISSING_ITEM", "detail": f"{key} ({label}) is not documented"})
            blocking.append(key)
            continue
        status = item.get("status")
        if status not in VALID_ITEM_STATUSES:
            errors.append({"code": "INVALID_STATUS", "detail": f"{key}: status {status!r} is invalid"})
            blocking.append(key)
        elif status != "verified":
            blocking.append(key)
        for field in ("source", "scope", "gaps", "bias"):
            value = item.get(field)
            if field in {"source", "scope"}:
                ok = isinstance(value, str) and bool(value.strip())
            else:
                ok = (isinstance(value, str) and bool(value.strip())) or (isinstance(value, list) and bool(value))
            if not ok:
                errors.append({"code": "INCOMPLETE_ITEM", "detail": f"{key} is missing a substantive '{field}'"})
                if key not in blocking:
                    blocking.append(key)
    status = str(audit.get("status", "")).strip().lower()
    m3_allowed = not errors and not blocking and status in {"verified", "passed"}
    return {
        "m3_allowed": m3_allowed,
        "blocking_items": sorted(set(blocking)),
        "blocking_labels": [COVERAGE_ITEMS.get(key, key) for key in sorted(set(blocking))],
        "errors": errors,
        "required_items": list(COVERAGE_ITEMS),
        "audit_status": status or "missing",
    }


def load_coverage_audit(path: str | Path) -> dict[str, Any]:
    with Path(path).open("r", encoding="utf-8") as fh:
        value = json.load(fh)
    if not isinstance(value, dict):
        raise ValueError("coverage audit must be a JSON object")
    return value
