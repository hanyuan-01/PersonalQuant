"""In-process versioned strategy registry with explicit research-only lifecycle."""

from __future__ import annotations

from typing import Any

from .builtin import BUILTIN_STRATEGIES, BaseStrategy
from .contract import (
    SEMVER_PATTERN,
    STRATEGY_API_VERSION,
    STRATEGY_ID_PATTERN,
    Lifecycle,
    Strategy,
    StrategyLifecycleError,
    StrategyNotFoundError,
    StrategyRegistrationError,
    is_runnable_lifecycle,
    validate_params,
)
from .identity import FINGERPRINT_ALGORITHM, strategy_implementation_fingerprint


def _version_key(version: str) -> tuple[int, int, int]:
    match = SEMVER_PATTERN.fullmatch(version)
    if match is None:
        raise StrategyRegistrationError("INVALID_VERSION", f"version must be semver, got {version!r}")
    return int(match.group(1)), int(match.group(2)), int(match.group(3))


class StrategyRegistry:
    """Code-defined registry; runs record the exact strategy id/version used."""

    def __init__(self) -> None:
        self._strategies: dict[tuple[str, str], Strategy] = {}

    def register(self, strategy: Strategy) -> None:
        if not isinstance(strategy.strategy_id, str) or not STRATEGY_ID_PATTERN.fullmatch(strategy.strategy_id):
            raise StrategyRegistrationError("INVALID_STRATEGY_ID", f"invalid strategy_id {strategy.strategy_id!r}")
        _version_key(strategy.version)
        if not isinstance(strategy.lifecycle, Lifecycle):
            try:
                lifecycle = Lifecycle(str(strategy.lifecycle))
            except ValueError as exc:
                raise StrategyRegistrationError("INVALID_LIFECYCLE", str(exc)) from exc
        else:
            lifecycle = strategy.lifecycle
        if lifecycle is not Lifecycle.RESEARCH:
            # Registration metadata may describe future states, but M2 cannot run them.
            # Keeping only RESEARCH in the M2 registry prevents accidental paper/live wiring.
            raise StrategyRegistrationError(
                "UNSUPPORTED_LIFECYCLE", "M2 registry accepts RESEARCH strategies only"
            )
        key = (strategy.strategy_id, strategy.version)
        if key in self._strategies:
            raise StrategyRegistrationError(
                "DUPLICATE_STRATEGY", f"{strategy.strategy_id}@{strategy.version} is already registered"
            )
        history = strategy.required_history()
        if history.min_bars > history.lookback_bars:
            raise StrategyRegistrationError("INVALID_HISTORY_SPEC", "min_bars exceeds lookback_bars")
        schema = strategy.parameter_schema()
        # Validate defaults now so a broken built-in cannot silently ship.
        try:
            validate_params(schema, {})
        except Exception as exc:
            raise StrategyRegistrationError("INVALID_PARAMETER_SCHEMA", f"{key}: {exc}") from exc
        self._strategies[key] = strategy

    def get(self, strategy_id: str, version: str | None = None, *, runnable: bool = False) -> Strategy:
        candidates = [
            (strategy_version, strategy)
            for (registered_id, strategy_version), strategy in self._strategies.items()
            if registered_id == strategy_id
        ]
        if not candidates:
            raise StrategyNotFoundError("STRATEGY_NOT_FOUND", f"no registered strategy {strategy_id!r}")
        if version is not None:
            matching = [item for item in candidates if item[0] == version]
            if not matching:
                raise StrategyNotFoundError(
                    "STRATEGY_VERSION_NOT_FOUND", f"{strategy_id}@{version} is not registered"
                )
            selected = matching[0][1]
        else:
            selected = max(candidates, key=lambda item: _version_key(item[0]))[1]
        if runnable and not is_runnable_lifecycle(selected.lifecycle):
            raise StrategyLifecycleError(
                "STRATEGY_NOT_RUNNABLE", f"{strategy_id}@{selected.version} lifecycle is not research"
            )
        return selected

    def list_metadata(self) -> list[dict[str, Any]]:
        entries: list[dict[str, Any]] = []
        for (strategy_id, version), strategy in self._strategies.items():
            entries.append(
                {
                    "api_version": STRATEGY_API_VERSION,
                    "strategy_id": strategy_id,
                    "version": version,
                    "name": strategy.name,
                    "description": strategy.description,
                    "lifecycle": strategy.lifecycle.value,
                    "runnable": is_runnable_lifecycle(strategy.lifecycle),
                    "implementation_fingerprint": strategy_implementation_fingerprint(strategy),
                    "implementation_fingerprint_algorithm": FINGERPRINT_ALGORITHM,
                    "parameter_schema": {
                        name: spec.to_dict() for name, spec in strategy.parameter_schema().items()
                    },
                    "history_spec": strategy.required_history().to_dict(),
                }
            )
        return sorted(entries, key=lambda item: (item["strategy_id"], _version_key(item["version"])))


_DEFAULT_REGISTRY: StrategyRegistry | None = None


def default_registry() -> StrategyRegistry:
    """Return the process-wide built-in registry (three M2 reference strategies)."""
    global _DEFAULT_REGISTRY
    if _DEFAULT_REGISTRY is None:
        registry = StrategyRegistry()
        for strategy in BUILTIN_STRATEGIES:
            if isinstance(strategy, BaseStrategy):
                registry.register(strategy)
        _DEFAULT_REGISTRY = registry
    return _DEFAULT_REGISTRY
