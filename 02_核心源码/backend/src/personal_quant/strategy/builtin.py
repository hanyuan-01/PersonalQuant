"""Small deterministic reference strategies for M2 research and contract tests."""

from __future__ import annotations

import math
from abc import ABC, abstractmethod
from collections.abc import Mapping
from typing import Any, ClassVar

from .contract import (
    HistorySpec,
    Lifecycle,
    ParamSpec,
    Signal,
    StrategyContext,
    StrategyOutput,
    StrategyParameterError,
    intents_from_signals,
    validate_params,
)


def _hold(symbol: str, as_of: str, reason: str) -> Signal:
    return Signal(symbol=symbol, as_of=as_of, action="HOLD", target_weight=0.0, score=0.0, reason=reason)


def _mean(values: list[float]) -> float:
    return sum(values) / len(values)


def _std(values: list[float], mean_value: float) -> float:
    return math.sqrt(sum((value - mean_value) ** 2 for value in values) / len(values))


def _rsi(closes: list[float], period: int) -> float:
    changes = [closes[index] - closes[index - 1] for index in range(1, len(closes))]
    recent = changes[-period:]
    gains = [max(change, 0.0) for change in recent]
    losses = [max(-change, 0.0) for change in recent]
    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period
    if avg_loss == 0.0:
        return 100.0 if avg_gain > 0.0 else 50.0
    return 100.0 - (100.0 / (1.0 + avg_gain / avg_loss))


class BaseStrategy(ABC):
    """Common deterministic parameter/HistorySpec enforcement."""

    strategy_id: ClassVar[str]
    version: ClassVar[str]
    name: ClassVar[str]
    description: ClassVar[str]
    lifecycle: ClassVar[Lifecycle] = Lifecycle.RESEARCH
    _history_spec: ClassVar[HistorySpec]
    _schema: ClassVar[dict[str, ParamSpec]]

    def required_history(self) -> HistorySpec:
        return self._history_spec

    def parameter_schema(self) -> dict[str, ParamSpec]:
        return dict(self._schema)

    def validate_parameters(self, params: Mapping[str, Any]) -> dict[str, Any]:
        normalized = validate_params(self._schema, params)
        self._validate_semantics(normalized)
        return normalized

    @abstractmethod
    def _validate_semantics(self, params: dict[str, Any]) -> None:
        """Hook for cross-parameter constraints."""

    @abstractmethod
    def generate_signals(self, context: StrategyContext, params: Mapping[str, Any]) -> StrategyOutput:
        raise NotImplementedError

    def _finish(
        self,
        context: StrategyContext,
        signals: list[Signal],
        diagnostics: list[str],
    ) -> StrategyOutput:
        return StrategyOutput(
            as_of=context.as_of,
            signals=tuple(signals),
            order_intents=intents_from_signals(context.as_of, tuple(signals)),
            diagnostics=tuple(diagnostics),
        )


class DualMovingAverageStrategy(BaseStrategy):
    strategy_id = "dual_ma"
    version = "1.0.0"
    name = "双均线趋势(研究)"
    description = "短期与长期简单移动平均比较, 输出目标权重信号; 不连接任何执行通道。"
    _history_spec = HistorySpec(lookback_bars=252, min_bars=21)
    _schema: ClassVar[dict[str, ParamSpec]] = {
        "short_window": ParamSpec("int", 5, "短均线窗口", minimum=2, maximum=120),
        "long_window": ParamSpec("int", 20, "长均线窗口", minimum=3, maximum=250),
        "target_weight": ParamSpec("float", 0.5, "多头目标权重", minimum=0.0, maximum=1.0),
    }

    def _validate_semantics(self, params: dict[str, Any]) -> None:
        if params["short_window"] >= params["long_window"]:
            raise StrategyParameterError("INVALID_PARAMETER", "short_window must be < long_window")

    def generate_signals(self, context: StrategyContext, params: Mapping[str, Any]) -> StrategyOutput:
        short_window = int(params["short_window"])
        long_window = int(params["long_window"])
        weight = float(params["target_weight"])
        signals: list[Signal] = []
        diagnostics: list[str] = []
        for symbol in context.universe():
            frame = context.history(symbol, lookback=long_window + 1)
            if len(frame) < long_window + 1:
                diagnostics.append(f"{symbol}:INSUFFICIENT_HISTORY")
                signals.append(_hold(symbol, context.as_of, "INSUFFICIENT_HISTORY"))
                continue
            closes = [float(value) for value in frame["close"].tolist()]
            short_ma = _mean(closes[-short_window:])
            long_ma = _mean(closes[-long_window:])
            score = short_ma / long_ma - 1.0 if long_ma else 0.0
            if short_ma > long_ma:
                action: str = "BUY"
                target = weight
                reason = f"short_ma>{long_window}ma:{score:.4f}"
            else:
                action = "SELL"
                target = 0.0
                reason = f"short_ma<=long_ma:{score:.4f}"
            signals.append(
                Signal(
                    symbol=symbol,
                    as_of=context.as_of,
                    action=action,  # type: ignore[arg-type]
                    target_weight=target,
                    score=score,
                    reason=reason,
                )
            )
        return self._finish(context, signals, diagnostics)


class CrossSectionalMomentumStrategy(BaseStrategy):
    strategy_id = "cross_sectional_momentum"
    version = "1.0.0"
    name = "横截面动量(研究)"
    description = "按历史收益率排序选择 Top-N, 输出等权目标权重; 不含未来数据。"
    _history_spec = HistorySpec(lookback_bars=121, min_bars=21)
    _schema: ClassVar[dict[str, ParamSpec]] = {
        "lookback": ParamSpec("int", 20, "动量回看交易日数", minimum=2, maximum=120),
        "top_n": ParamSpec("int", 2, "选择标的数量", minimum=1, maximum=20),
        "min_momentum": ParamSpec("float", 0.0, "最低动量阈值", minimum=-1.0, maximum=1.0),
    }

    def _validate_semantics(self, params: dict[str, Any]) -> None:
        if int(params["lookback"]) + 1 > self._history_spec.lookback_bars:
            raise StrategyParameterError("INVALID_PARAMETER", "lookback exceeds HistorySpec")

    def generate_signals(self, context: StrategyContext, params: Mapping[str, Any]) -> StrategyOutput:
        lookback = int(params["lookback"])
        top_n = int(params["top_n"])
        minimum = float(params["min_momentum"])
        diagnostics: list[str] = []
        scored: list[tuple[str, float]] = []
        insufficient: set[str] = set()
        for symbol in context.universe():
            frame = context.history(symbol, lookback=lookback + 1)
            if len(frame) < lookback + 1:
                insufficient.add(symbol)
                diagnostics.append(f"{symbol}:INSUFFICIENT_HISTORY")
                continue
            closes = [float(value) for value in frame["close"].tolist()]
            momentum = closes[-1] / closes[0] - 1.0 if closes[0] else 0.0
            scored.append((symbol, momentum))
        ranked = sorted(scored, key=lambda item: (-item[1], item[0]))
        selected = [symbol for symbol, momentum in ranked if momentum >= minimum][:top_n]
        selected_set = set(selected)
        weight = 1.0 / len(selected) if selected else 0.0
        momentum_by_symbol = dict(ranked)
        signals: list[Signal] = []
        for symbol in context.universe():
            if symbol in insufficient:
                signals.append(_hold(symbol, context.as_of, "INSUFFICIENT_HISTORY"))
            elif symbol in selected_set:
                signals.append(
                    Signal(
                        symbol=symbol,
                        as_of=context.as_of,
                        action="BUY",
                        target_weight=weight,
                        score=momentum_by_symbol[symbol],
                        reason=f"top_n_rank:{momentum_by_symbol[symbol]:.4f}",
                    )
                )
            else:
                signals.append(_hold(symbol, context.as_of, f"not_selected:{momentum_by_symbol[symbol]:.4f}"))
        if not selected:
            diagnostics.append("NO_SELECTED_SYMBOL")
        return self._finish(context, signals, diagnostics)


class BollingerRsiMeanReversionStrategy(BaseStrategy):
    strategy_id = "bollinger_rsi_reversion"
    version = "1.0.0"
    name = "布林带+RSI 均值回归(研究)"
    description = "布林带 Z 分数与 RSI 联合确认超卖/回归, 仅输出研究信号。"
    _history_spec = HistorySpec(lookback_bars=121, min_bars=5)
    _schema: ClassVar[dict[str, ParamSpec]] = {
        "window": ParamSpec("int", 20, "布林带窗口", minimum=5, maximum=120),
        "rsi_period": ParamSpec("int", 14, "RSI 周期", minimum=2, maximum=60),
        "entry_z": ParamSpec("float", 2.0, "入场 Z 分数阈值", minimum=0.1, maximum=5.0),
        "exit_z": ParamSpec("float", 0.5, "回归 Z 分数阈值", minimum=0.0, maximum=4.0),
        "target_weight": ParamSpec("float", 0.25, "目标权重", minimum=0.0, maximum=1.0),
    }

    def _validate_semantics(self, params: dict[str, Any]) -> None:
        if float(params["exit_z"]) >= float(params["entry_z"]):
            raise StrategyParameterError("INVALID_PARAMETER", "exit_z must be < entry_z")
        needed = max(int(params["window"]), int(params["rsi_period"]) + 1)
        if needed > self._history_spec.lookback_bars:
            raise StrategyParameterError("INVALID_PARAMETER", "window/rsi_period exceeds HistorySpec")

    def generate_signals(self, context: StrategyContext, params: Mapping[str, Any]) -> StrategyOutput:
        window = int(params["window"])
        rsi_period = int(params["rsi_period"])
        entry_z = float(params["entry_z"])
        exit_z = float(params["exit_z"])
        weight = float(params["target_weight"])
        needed = max(window, rsi_period + 1)
        signals: list[Signal] = []
        diagnostics: list[str] = []
        for symbol in context.universe():
            frame = context.history(symbol, lookback=needed)
            if len(frame) < needed:
                diagnostics.append(f"{symbol}:INSUFFICIENT_HISTORY")
                signals.append(_hold(symbol, context.as_of, "INSUFFICIENT_HISTORY"))
                continue
            closes = [float(value) for value in frame["close"].tolist()]
            recent = closes[-window:]
            average = _mean(recent)
            deviation = _std(recent, average)
            if deviation == 0.0:
                signals.append(_hold(symbol, context.as_of, "ZERO_VOLATILITY"))
                continue
            z_score = (closes[-1] - average) / deviation
            rsi = _rsi(closes, rsi_period)
            if z_score <= -entry_z and rsi <= 30.0:
                signals.append(
                    Signal(
                        symbol=symbol,
                        as_of=context.as_of,
                        action="BUY",
                        target_weight=weight,
                        score=-z_score,
                        reason=f"z={z_score:.4f},rsi={rsi:.2f}",
                    )
                )
            elif z_score >= exit_z or rsi >= 70.0:
                signals.append(
                    Signal(
                        symbol=symbol,
                        as_of=context.as_of,
                        action="SELL",
                        target_weight=0.0,
                        score=z_score,
                        reason=f"exit_z={z_score:.4f},rsi={rsi:.2f}",
                    )
                )
            else:
                signals.append(_hold(symbol, context.as_of, f"neutral:z={z_score:.4f},rsi={rsi:.2f}"))
        return self._finish(context, signals, diagnostics)


BUILTIN_STRATEGIES: tuple[BaseStrategy, ...] = (
    DualMovingAverageStrategy(),
    CrossSectionalMomentumStrategy(),
    BollingerRsiMeanReversionStrategy(),
)
