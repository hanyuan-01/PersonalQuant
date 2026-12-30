"""M2 strategy research package.

The package is deliberately research-only: strategies emit declarative signals and
order intents, never orders or trades.  Execution remains behind the M0/M1 worker,
paper gateway and future explicit authorisation gates.
"""

from .contract import (
    STRATEGY_API_VERSION,
    HistorySpec,
    Lifecycle,
    OrderIntent,
    ParamSpec,
    Signal,
    Strategy,
    StrategyContext,
    StrategyContractError,
    StrategyDataError,
    StrategyError,
    StrategyLifecycleError,
    StrategyNotFoundError,
    StrategyOutput,
    StrategyParameterError,
    StrategyRegistrationError,
    StrategyRunError,
    validate_lifecycle_transition,
)
from .registry import StrategyRegistry, default_registry

__all__ = [
    "STRATEGY_API_VERSION",
    "HistorySpec",
    "Lifecycle",
    "OrderIntent",
    "ParamSpec",
    "Signal",
    "Strategy",
    "StrategyContext",
    "StrategyContractError",
    "StrategyDataError",
    "StrategyError",
    "StrategyLifecycleError",
    "StrategyNotFoundError",
    "StrategyOutput",
    "StrategyParameterError",
    "StrategyRegistrationError",
    "StrategyRegistry",
    "StrategyRunError",
    "default_registry",
    "validate_lifecycle_transition",
]
