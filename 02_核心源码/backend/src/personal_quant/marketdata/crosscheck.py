"""Compare primary and secondary provider bars for price, volume and date differences."""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

PRICE_COLUMNS = ["open", "high", "low", "close"]


def compare_batches(
    primary: pd.DataFrame,
    secondary: pd.DataFrame,
    *,
    price_rel_tol: float = 0.001,
    volume_rel_tol: float = 0.005,
    large_price_tol: float = 0.02,
    large_volume_tol: float = 0.05,
    max_large_diff_ratio: float = 0.05,
    max_unmatched_ratio: float = 0.10,
) -> dict[str, Any]:
    """Outer-join two provider frames on (symbol, date) and return a JSON-safe report."""
    left = primary.copy().reset_index(drop=True)
    right = secondary.copy().reset_index(drop=True)
    for column in [*PRICE_COLUMNS, "volume"]:
        left[column] = pd.to_numeric(left[column], errors="coerce")
        right[column] = pd.to_numeric(right[column], errors="coerce")
    left["date"] = left["date"].astype(str)
    right["date"] = right["date"].astype(str)
    matched = left.merge(right, on=["symbol", "date"], how="inner", suffixes=("_p", "_s"))
    key_left = set(zip(left["symbol"].astype(str), left["date"], strict=True))
    key_right = set(zip(right["symbol"].astype(str), right["date"], strict=True))
    only_primary = key_left - key_right
    only_secondary = key_right - key_left

    price_rel = pd.Series(0.0, index=matched.index, dtype="float64")
    price_mismatch = pd.Series(False, index=matched.index)
    price_large = pd.Series(False, index=matched.index)
    for column in PRICE_COLUMNS:
        p = matched[f"{column}_p"].to_numpy(dtype=float)
        s = matched[f"{column}_s"].to_numpy(dtype=float)
        denom = np.maximum(np.maximum(np.abs(p), np.abs(s)), 1e-9)
        rel = np.abs(p - s) / denom
        both_nan = np.isnan(p) & np.isnan(s)
        rel = np.where(both_nan, 0.0, np.where(np.isnan(rel), 1.0, rel))
        price_rel = pd.Series(np.maximum(price_rel.to_numpy(dtype=float), rel), index=matched.index)
        price_mismatch |= price_rel > price_rel_tol
        price_large |= price_rel > large_price_tol
    vp = matched["volume_p"].to_numpy(dtype=float)
    vs = matched["volume_s"].to_numpy(dtype=float)
    vdenom = np.maximum(np.maximum(np.abs(vp), np.abs(vs)), 1e-9)
    vrel = np.abs(vp - vs) / vdenom
    both_v_nan = np.isnan(vp) & np.isnan(vs)
    vrel = np.where(both_v_nan, 0.0, np.where(np.isnan(vrel), 1.0, vrel))
    volume_mismatch = vrel > volume_rel_tol
    volume_large = vrel > large_volume_tol

    matched_count = len(matched)
    union_count = len(key_left | key_right)
    unmatched = len(only_primary) + len(only_secondary)
    large_price_count = int(price_large.sum())
    large_volume_count = int(volume_large.sum())
    errors: list[dict[str, Any]] = []
    if matched_count == 0 and union_count > 0:
        errors.append({"code": "NO_MATCHED_DATES", "detail": "providers returned no common (symbol, date) rows"})
    if matched_count and large_price_count / matched_count > max_large_diff_ratio:
        errors.append({"code": "LARGE_PRICE_DIFFERENCES", "detail":
                       f"{large_price_count}/{matched_count} rows differ by more than {large_price_tol:.1%}"})
    if matched_count and large_volume_count / matched_count > max_large_diff_ratio:
        errors.append({"code": "LARGE_VOLUME_DIFFERENCES", "detail":
                       f"{large_volume_count}/{matched_count} rows differ by more than {large_volume_tol:.1%}"})
    if union_count and unmatched / union_count > max_unmatched_ratio:
        errors.append({"code": "LARGE_DATE_DIFFERENCES", "detail":
                       f"{unmatched}/{union_count} rows exist in only one provider"})
    mismatch = bool(price_mismatch.any() or volume_mismatch.any() or unmatched)
    return {
        "status": "blocking_differences" if errors else ("differences" if mismatch else "matched"),
        "matched_rows": matched_count,
        "union_rows": union_count,
        "price_diff_rows": int(price_mismatch.sum()),
        "large_price_diff_rows": large_price_count,
        "volume_diff_rows": int(volume_mismatch.sum()),
        "large_volume_diff_rows": large_volume_count,
        "only_primary_rows": len(only_primary),
        "only_secondary_rows": len(only_secondary),
        "max_price_rel_diff": float(price_rel.max()) if matched_count else 0.0,
        "max_volume_rel_diff": float(vrel.max()) if matched_count else 0.0,
        "price_rel_tol": price_rel_tol,
        "volume_rel_tol": volume_rel_tol,
        "large_price_tol": large_price_tol,
        "large_volume_tol": large_volume_tol,
        "errors": errors,
    }
