"""Versioned strategy contracts: parameters, lifecycle, signals and order intents."""

from __future__ import annotations

import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, ClassVar, Literal, Protocol, runtime_checkable

STRATEGY_API_VERSION = "m2-strategy-v1"
SEMVER_PATTERN = re.compile(r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$")
STRATEGY_ID_PATTERN = re.compile(r"^[a-z][a-z0-9_]{2,47}$")
SYMBOL_PATTERN = re.compile(r"^\d{6}$")


class StrategyError(ValueError):
    """Stable strategy-domain error with a machine-readable code."""

    def __init__(self, code: str, detail: str) -> None:
        self.code = code
        self.detail = detail
        super().__init__(f"{code}: {detail}")


class StrategyParameterError(StrategyError):
    pass


class StrategyContractError(StrategyError):
    pass


class StrategyNotFoundError(StrategyError):
    pass


class StrategyLifecycleError(StrategyError):
    pass


class StrategyRegistrationError(StrategyError):
    pass


class StrategyDataError(StrategyError):
    pass


class StrategyRunError(StrategyError):
    pass


class Lifecycle(StrEnum):
    """Research lifecycle from the architecture; M2 only runs RESEARCH strategies.

    Transitions are explicit and evidence-bearing.  BACKTESTED/CANDIDATE require the
    M3 backtest gate and PAPER/LIVE require later paper/authorisation gates, so M2
    never auto-promotes a strategy or connects one to an execution path.
    """

    RESEARCH = "research"
    BACKTESTED = "backtested"
    CANDIDATE = "candidate"
    PAPER = "paper"
    LIVE = "live"
    DISABLED = "disabled"


_LIFECYCLE_TRANSITIONS: dict[Lifecycle, frozenset[Lifecycle]] = {
    Lifecycle.RESEARCH: frozenset({Lifecycle.BACKTESTED, Lifecycle.DISABLED}),
    Lifecycle.BACKTESTED: frozenset({Lifecycle.CANDIDATE, Lifecycle.DISABLED}),
    Lifecycle.CANDIDATE: frozenset({Lifecycle.PAPER, Lifecycle.DISABLED}),
    Lifecycle.PAPER: frozenset({Lifecycle.LIVE, Lifecycle.DISABLED}),
    Lifecycle.LIVE: frozenset({Lifecycle.DISABLED}),
    Lifecycle.DISABLED: frozenset(),
}


def validate_lifecycle_transition(current: Lifecycle | str, target: Lifecycle | str) -> Lifecycle:
    """Validate one lifecycle transition; no skipping gates is allowed."""
    try:
        source = current if isinstance(current, Lifecycle) else Lifecycle(str(current))
        destination = target if isinstance(target, Lifecycle) else Lifecycle(str(target))
    except ValueError as exc:
        raise StrategyLifecycleError("INVALID_LIFECYCLE", f"unknown lifecycle: {exc}") from exc
    if destination not in _LIFECYCLE_TRANSITIONS[source]:
        raise StrategyLifecycleError(
            "INVALID_LIFECYCLE_TRANSITION", f"{source.value} -> {destination.value} is not allowed"
        )
    return destination


def is_runnable_lifecycle(lifecycle: Lifecycle | str) -> bool:
    """M2 research runs are allowed only for RESEARCH; all execution gates stay shut."""
    try:
        return Lifecycle(str(lifecycle)) is Lifecycle.RESEARCH
    except ValueError:
        return False


@dataclass(frozen=True)
class HistorySpec:
    """Maximum and minimum bars a strategy may request for each symbol."""

    lookback_bars: int
    min_bars: int
    timeframe: str = "1d"
    adjust_mode: str = "none"

    def __post_init__(self) -> None:
        if isinstance(self.lookback_bars, bool) or not isinstance(self.lookback_bars, int):
            raise StrategyContractError("INVALID_HISTORY_SPEC", "lookback_bars must be an integer")
        if isinstance(self.min_bars, bool) or not isinstance(self.min_bars, int):
            raise StrategyContractError("INVALID_HISTORY_SPEC", "min_bars must be an integer")
        if self.lookback_bars < 1 or self.min_bars < 1 or self.min_bars > self.lookback_bars:
            raise StrategyContractError(
                "INVALID_HISTORY_SPEC", "require 1 <= min_bars <= lookback_bars"
            )
        if self.timeframe != "1d":
            raise StrategyContractError("INVALID_HISTORY_SPEC", "M2 supports daily bars only")
        if self.adjust_mode not in {"none", "qfq", "hfq"}:
            raise StrategyContractError("INVALID_HISTORY_SPEC", "adjust_mode must be none/qfq/hfq")

    def to_dict(self) -> dict[str, Any]:
        return {
            "lookback_bars": self.lookback_bars,
            "min_bars": self.min_bars,
            "timeframe": self.timeframe,
            "adjust_mode": self.adjust_mode,
        }


@dataclass(frozen=True)
class ParamSpec:
    """One bounded strategy parameter; defaults are always explicit."""

    kind: Literal["int", "float", "bool", "str"]
    default: Any
    description: str = ""
    minimum: float | None = None
    maximum: float | None = None
    choices: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        result: dict[str, Any] = {
            "type": self.kind,
            "default": self.default,
            "description": self.description,
        }
        if self.minimum is not None:
            result["minimum"] = self.minimum
        if self.maximum is not None:
            result["maximum"] = self.maximum
        if self.choices:
            result["choices"] = list(self.choices)
        return result


def validate_params(schema: Mapping[str, ParamSpec], raw: Any) -> dict[str, Any]:
    """Validate and normalize strategy parameters; unknown keys fail closed."""
    if raw is None:
        raw = {}
    if not isinstance(raw, Mapping):
        raise StrategyParameterError("INVALID_PARAMETERS", "parameters must be a JSON object")
    unknown = sorted(set(str(key) for key in raw) - set(schema))
    if unknown:
        raise StrategyParameterError("UNKNOWN_PARAMETER", f"unknown parameter(s): {', '.join(unknown)}")
    normalized: dict[str, Any] = {}
    for name, spec in schema.items():
        value = raw.get(name, spec.default)
        if spec.kind == "bool":
            if type(value) is not bool:
                raise StrategyParameterError("INVALID_PARAMETER", f"{name} must be boolean")
            normalized[name] = value
        elif spec.kind == "int":
            if type(value) is not int:
                raise StrategyParameterError("INVALID_PARAMETER", f"{name} must be an integer")
            if spec.minimum is not None and value < spec.minimum:
                raise StrategyParameterError("PARAMETER_OUT_OF_RANGE", f"{name} must be >= {spec.minimum}")
            if spec.maximum is not None and value > spec.maximum:
                raise StrategyParameterError("PARAMETER_OUT_OF_RANGE", f"{name} must be <= {spec.maximum}")
            normalized[name] = value
        elif spec.kind == "float":
            if type(value) is bool or not isinstance(value, (int, float)):
                raise StrategyParameterError("INVALID_PARAMETER", f"{name} must be a number")
            number = float(value)
            if not math.isfinite(number):
                raise StrategyParameterError("INVALID_PARAMETER", f"{name} must be finite")
            if spec.minimum is not None and number < spec.minimum:
                raise StrategyParameterError("PARAMETER_OUT_OF_RANGE", f"{name} must be >= {spec.minimum}")
            if spec.maximum is not None and number > spec.maximum:
                raise StrategyParameterError("PARAMETER_OUT_OF_RANGE", f"{name} must be <= {spec.maximum}")
            normalized[name] = number
        elif spec.kind == "str":
            if not isinstance(value, str) or not value.strip():
                raise StrategyParameterError("INVALID_PARAMETER", f"{name} must be a non-empty string")
            if spec.choices and value not in spec.choices:
                raise StrategyParameterError(
                    "PARAMETER_OUT_OF_RANGE", f"{name} must be one of {', '.join(spec.choices)}"
                )
            normalized[name] = value
        else:  # pragma: no cover - schema construction is developer-controlled
            raise StrategyParameterError("INVALID_SCHEMA", f"unsupported parameter kind for {name}")
    return normalized


@dataclass(frozen=True)
class Signal:
    """Declarative research signal; it is not an executable order."""

    symbol: str
    as_of: str
    action: Literal["BUY", "SELL", "HOLD"]
    target_weight: float
    score: float
    reason: str

    def __post_init__(self) -> None:
        if not isinstance(self.symbol, str) or not self.symbol:
            raise StrategyContractError("INVALID_SIGNAL", "symbol is required")
        if self.action not in {"BUY", "SELL", "HOLD"}:
            raise StrategyContractError("INVALID_SIGNAL", f"unsupported action {self.action!r}")
        if not isinstance(self.as_of, str) or not self.as_of:
            raise StrategyContractError("INVALID_SIGNAL", "as_of is required")
        if not isinstance(self.target_weight, (int, float)) or isinstance(self.target_weight, bool):
            raise StrategyContractError("INVALID_SIGNAL", "target_weight must be numeric")
        if not math.isfinite(float(self.target_weight)) or not 0.0 <= float(self.target_weight) <= 1.0:
            raise StrategyContractError("INVALID_SIGNAL", "target_weight must be within [0, 1]")
        if not isinstance(self.score, (int, float)) or isinstance(self.score, bool):
            raise StrategyContractError("INVALID_SIGNAL", "score must be numeric")
        if not math.isfinite(float(self.score)):
            raise StrategyContractError("INVALID_SIGNAL", "score must be finite")
        if not isinstance(self.reason, str) or not self.reason.strip():
            raise StrategyContractError("INVALID_SIGNAL", "reason is required")

    def to_dict(self) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "as_of": self.as_of,
            "action": self.action,
            "target_weight": float(self.target_weight),
            "score": float(self.score),
            "reason": self.reason,
        }


@dataclass(frozen=True)
class OrderIntent:
    """Declarative order intent only; M2 never persists it into the order tables."""

    symbol: str
    as_of: str
    side: Literal["BUY", "SELL"]
    target_weight: float
    reason: str

    def __post_init__(self) -> None:
        if not isinstance(self.symbol, str) or not self.symbol:
            raise StrategyContractError("INVALID_ORDER_INTENT", "symbol is required")
        if self.side not in {"BUY", "SELL"}:
            raise StrategyContractError("INVALID_ORDER_INTENT", f"unsupported side {self.side!r}")
        if not isinstance(self.target_weight, (int, float)) or isinstance(self.target_weight, bool):
            raise StrategyContractError("INVALID_ORDER_INTENT", "target_weight must be numeric")
        if not math.isfinite(float(self.target_weight)) or not 0.0 <= float(self.target_weight) <= 1.0:
            raise StrategyContractError("INVALID_ORDER_INTENT", "target_weight must be within [0, 1]")
        if not isinstance(self.as_of, str) or not self.as_of:
            raise StrategyContractError("INVALID_ORDER_INTENT", "as_of is required")
        if not isinstance(self.reason, str) or not self.reason.strip():
            raise StrategyContractError("INVALID_ORDER_INTENT", "reason is required")

    def to_dict(self) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "as_of": self.as_of,
            "side": self.side,
            "target_weight": float(self.target_weight),
            "reason": self.reason,
        }


def intents_from_signals(as_of: str, signals: tuple[Signal, ...]) -> tuple[OrderIntent, ...]:
    """Derive pure order intents from non-HOLD signals, preserving deterministic order."""
    intents: list[OrderIntent] = []
    for signal in signals:
        if signal.action == "HOLD":
            continue
        intents.append(
            OrderIntent(
                symbol=signal.symbol,
                as_of=as_of,
                side=signal.action,
                target_weight=signal.target_weight,
                reason=signal.reason,
            )
        )
    return tuple(intents)


@dataclass(frozen=True)
class StrategyOutput:
    """Deterministic strategy output bound to one as-of timestamp."""

    as_of: str
    signals: tuple[Signal, ...] = ()
    order_intents: tuple[OrderIntent, ...] = ()
    diagnostics: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.as_of, str) or not self.as_of:
            raise StrategyContractError("INVALID_OUTPUT", "as_of is required")
        seen: set[str] = set()
        for signal in self.signals:
            if not isinstance(signal, Signal):
                raise StrategyContractError("INVALID_OUTPUT", "signals must contain Signal values")
            if signal.as_of != self.as_of:
                raise StrategyContractError("INVALID_OUTPUT", "every signal must use output as_of")
            if signal.symbol in seen:
                raise StrategyContractError("INVALID_OUTPUT", f"duplicate signal symbol {signal.symbol}")
            seen.add(signal.symbol)
        for intent in self.order_intents:
            if not isinstance(intent, OrderIntent):
                raise StrategyContractError("INVALID_OUTPUT", "order_intents must contain OrderIntent values")
            if intent.as_of != self.as_of:
                raise StrategyContractError("INVALID_OUTPUT", "every order intent must use output as_of")

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema": STRATEGY_API_VERSION,
            "as_of": self.as_of,
            "signals": [signal.to_dict() for signal in self.signals],
            "order_intents": [intent.to_dict() for intent in self.order_intents],
            "diagnostics": list(self.diagnostics),
        }


@runtime_checkable
class StrategyContext(Protocol):
    """Read-only as-of view handed to a strategy; raw future rows are unreachable."""

    @property
    def as_of(self) -> str: ...

    @property
    def dataset_version(self) -> str | None: ...

    @property
    def source_kind(self) -> str: ...

    def history(self, symbol: str, lookback: int | None = None, fields: tuple[str, ...] | None = None) -> Any: ...

    def calendar(self) -> tuple[str, ...]: ...

    def universe(self) -> tuple[str, ...]: ...


@runtime_checkable
class Strategy(Protocol):
    """M2 strategy interface; implementations are stateless and deterministic."""

    strategy_id: ClassVar[str]
    version: ClassVar[str]
    name: ClassVar[str]
    description: ClassVar[str]
    lifecycle: ClassVar[Lifecycle]

    def required_history(self) -> HistorySpec: ...

    def parameter_schema(self) -> dict[str, ParamSpec]: ...

    def validate_parameters(self, params: Mapping[str, Any]) -> dict[str, Any]: ...

    def generate_signals(self, context: StrategyContext, params: Mapping[str, Any]) -> StrategyOutput: ...
