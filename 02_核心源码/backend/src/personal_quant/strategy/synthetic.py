"""Deterministic synthetic A-share daily bars for offline strategy research/tests."""

from __future__ import annotations

import math
import random
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any

import pandas as pd

from ..marketdata.contract import canonical_json_bytes, jsonable_records, sha256_bytes
from .contract import SYMBOL_PATTERN, StrategyContractError

SYNTHETIC_GENERATOR = "pq-synthetic-v1"
MAX_SYMBOLS = 50
MAX_DAYS = 3650


@dataclass(frozen=True)
class SyntheticSpec:
    symbols: tuple[str, ...]
    start_date: str
    end_date: str
    seed: int
    generator: str = SYNTHETIC_GENERATOR

    def __post_init__(self) -> None:
        if not self.symbols:
            raise StrategyContractError("INVALID_SYNTHETIC_SPEC", "symbols must not be empty")
        if len(self.symbols) > MAX_SYMBOLS:
            raise StrategyContractError("INVALID_SYNTHETIC_SPEC", f"at most {MAX_SYMBOLS} symbols")
        bad = [symbol for symbol in self.symbols if not SYMBOL_PATTERN.fullmatch(symbol)]
        if bad:
            raise StrategyContractError("INVALID_SYNTHETIC_SPEC", f"symbols must be 6 digits: {bad}")
        try:
            start = date.fromisoformat(self.start_date)
            end = date.fromisoformat(self.end_date)
        except ValueError as exc:
            raise StrategyContractError("INVALID_SYNTHETIC_SPEC", "dates must be ISO YYYY-MM-DD") from exc
        if start > end:
            raise StrategyContractError("INVALID_SYNTHETIC_SPEC", "start_date must be <= end_date")
        if (end - start).days > MAX_DAYS:
            raise StrategyContractError("INVALID_SYNTHETIC_SPEC", f"date range must be <= {MAX_DAYS} days")
        if isinstance(self.seed, bool) or not isinstance(self.seed, int) or not 0 <= self.seed <= 2**32 - 1:
            raise StrategyContractError("INVALID_SYNTHETIC_SPEC", "seed must be an integer in [0, 2^32-1]")
        if self.generator != SYNTHETIC_GENERATOR:
            raise StrategyContractError("INVALID_SYNTHETIC_SPEC", f"unsupported generator {self.generator!r}")

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": "synthetic",
            "generator": self.generator,
            "symbols": list(self.symbols),
            "start_date": self.start_date,
            "end_date": self.end_date,
            "seed": self.seed,
        }


@dataclass(frozen=True)
class SyntheticMarket:
    spec: SyntheticSpec
    frames: dict[str, pd.DataFrame]
    calendar: tuple[str, ...]
    fingerprint: str


def trading_days(start_date: str, end_date: str) -> tuple[str, ...]:
    """Weekday calendar for synthetic data; no exchange holiday table is fabricated."""
    start = date.fromisoformat(start_date)
    end = date.fromisoformat(end_date)
    days: list[str] = []
    current = start
    while current <= end:
        if current.weekday() < 5:
            days.append(current.isoformat())
        current += timedelta(days=1)
    return tuple(days)


def _symbol_series(symbol: str, days: tuple[str, ...], seed: int) -> pd.DataFrame:
    rng = random.Random(f"{seed}:{symbol}")
    code = int(symbol)
    phase = (code % 29) / 29.0 * 2.0 * math.pi
    drift = ((code % 7) - 3) * 0.00035
    prev_close = 20.0 + (code % 13) * 2.0
    rows: list[dict[str, Any]] = []
    for index, day in enumerate(days):
        wave = 0.011 * math.sin(index / 9.0 + phase)
        noise = rng.uniform(-0.007, 0.007)
        ret = drift + wave + noise
        close = round(max(1.0, prev_close * (1.0 + ret)), 2)
        open_price = round(max(1.0, prev_close * (1.0 + rng.uniform(-0.003, 0.003))), 2)
        high = round(max(open_price, close) * (1.0 + rng.uniform(0.0, 0.005)), 2)
        low = round(max(0.01, min(open_price, close) * (1.0 - rng.uniform(0.0, 0.005))), 2)
        volume = int(800_000 * (1.0 + rng.uniform(-0.2, 0.25)))
        amount = round(volume * close, 2)
        turnover = round(rng.uniform(0.4, 3.2), 4)
        rows.append(
            {
                "symbol": symbol,
                "date": day,
                "open": open_price,
                "high": high,
                "low": low,
                "close": close,
                "volume": volume,
                "amount": amount,
                "turnover": turnover,
            }
        )
        prev_close = close
    return pd.DataFrame(rows)


def generate_synthetic_market(spec: SyntheticSpec) -> SyntheticMarket:
    """Generate reproducible bars from (generator version, seed, symbols, dates)."""
    days = trading_days(spec.start_date, spec.end_date)
    if len(days) < 2:
        raise StrategyContractError("INVALID_SYNTHETIC_SPEC", "date range needs at least two weekdays")
    frames = {symbol: _symbol_series(symbol, days, spec.seed) for symbol in spec.symbols}
    ordered = pd.concat([frames[symbol] for symbol in sorted(frames)], ignore_index=True)
    payload = {"spec": spec.to_dict(), "rows": jsonable_records(ordered)}
    fingerprint = sha256_bytes(canonical_json_bytes(payload))
    return SyntheticMarket(spec=spec, frames=frames, calendar=days, fingerprint=fingerprint)


def synthetic_symbols(value: Sequence[str]) -> tuple[str, ...]:
    """Normalize a caller-provided symbol list for synthetic input."""
    symbols = tuple(sorted(dict.fromkeys(str(item) for item in value)))
    if not symbols:
        raise StrategyContractError("INVALID_SYNTHETIC_SPEC", "symbols must not be empty")
    return symbols
