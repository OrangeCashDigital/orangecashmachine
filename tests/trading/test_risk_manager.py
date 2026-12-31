# -*- coding: utf-8 -*-
"""tests/trading/test_risk_manager.py — cobertura de trading/risk/manager.py (issue #220)."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace

import pytest
from trading.domain.risk.models import (
    DrawdownConfig,
    OrderLimits,
    PositionConfig,
    RiskConfig,
    SignalFilterConfig,
)
from trading.risk.manager import RiskManager

from shared.contracts.boundaries import BalanceSnapshot
from shared.types.signal import Signal
from shared.types.values import Price

_NOW = datetime(2024, 1, 1, tzinfo=timezone.utc)


class _FakeBalancePort:
    """Test double para BalancePort que devuelve un BalanceSnapshot conocido."""

    def __init__(self, available: float = 10_000.0) -> None:
        self._available = available

    def get_balance(self, currency: str = "USDT") -> BalanceSnapshot:
        return BalanceSnapshot(
            currency="USDT",
            total=self._available,
            available_operational=self._available,
            locked=0.0,
            unrealised_pnl=0.0,
            read_at_ms=0,
            source="test",
        )


def _signal(direction: str = "buy", confidence: float = 0.9) -> Signal:
    return Signal(
        symbol="BTC/USDT",
        timeframe="1h",
        direction=direction,
        price=Price(Decimal("100")),
        timestamp=_NOW,
        confidence=confidence,
    )


@pytest.mark.parametrize(
    "expected,capital,setup",
    [
        ("order_too_small", 100.0, {"min_order_usd": 20.0, "allowed_symbols": ["BTC/USDT"]}),
        ("insufficient_capital", 0.0, {}),
        ("signal_not_actionable", 100.0, {"actionable": False}),
        ("confidence_too_low", 100.0, {"confidence": 0.1}),
        ("max_positions_reached", 100.0, {"held": 1}),
        ("system_halted:daily_drawdown:", 100.0, {"pnls": [-15.0]}),
        ("system_halted:total_drawdown:", 100.0, {"pnls": [-7.0, None, -7.0]}),
        ("symbol_not_allowed", 100.0, {"symbol": "BTC/USDT", "allowed_symbols": ["ETH/USDT"]}),
    ],
)
def test_risk_rejects_by_canonical_reason(expected, capital, setup):
    cfg = RiskConfig(
        position=PositionConfig(max_position_pct=0.1, max_open_positions=1),
        order=OrderLimits(min_order_usd=setup.get("min_order_usd", 1.0), max_order_usd=1000.0),
        signal_filter=SignalFilterConfig(min_confidence=0.8),
        drawdown=DrawdownConfig(max_daily_drawdown_pct=0.1, max_total_drawdown_pct=0.1, halt_on_breach=True),
        allowed_symbols=setup.get("allowed_symbols", []),
    )
    risk = RiskManager(config=cfg, balance_port=_FakeBalancePort(available=capital))
    for i in range(setup.get("held", 0)):
        risk.record_position(f"POS_{i}", 1.0, 100.0)
    for pnl in setup.get("pnls", []):
        if pnl is None:
            risk.reset_daily()
        else:
            risk.record_close(pnl_usd=pnl)
    signal = SimpleNamespace(
        direction="buy",
        confidence=setup.get("confidence", 0.9),
        is_actionable=setup.get("actionable", True),
        symbol=setup.get("symbol", "BTC/USDT"),
    )

    decision = risk.evaluate(signal)

    assert decision.approved is False
    assert decision.reason.startswith(expected)


def test_sizing_within_limits_returns_approved() -> None:
    cfg = RiskConfig(
        position=PositionConfig(max_position_pct=0.05),
        order=OrderLimits(min_order_usd=10.0, max_order_usd=1000.0),
    )
    risk = RiskManager(config=cfg, balance_port=_FakeBalancePort())

    decision = risk.evaluate(_signal())

    assert decision.approved is True
    assert decision.reason == "ok"
    assert decision.size_pct == pytest.approx(0.05)


def test_sizing_exceeds_max_order_usd_rejects() -> None:
    """Sizing > max_order_usd DEBE rechazar (no clamp) — criterio de la misión."""
    cfg = RiskConfig(
        position=PositionConfig(max_position_pct=0.05),
        order=OrderLimits(min_order_usd=10.0, max_order_usd=400.0),
    )
    risk = RiskManager(config=cfg, balance_port=_FakeBalancePort())

    decision = risk.evaluate(_signal())

    assert decision.approved is False
    assert decision.reason.startswith("max_order_usd_exceeded")


def test_drawdown_triggers_halt() -> None:
    cfg = RiskConfig(
        drawdown=DrawdownConfig(
            max_daily_drawdown_pct=0.05,
            max_total_drawdown_pct=0.15,
            halt_on_breach=True,
        )
    )
    risk = RiskManager(config=cfg, balance_port=_FakeBalancePort())

    risk.record_close(pnl_usd=-600.0)

    assert risk.is_halted is True
    decision = risk.evaluate(_signal())
    assert decision.approved is False
    assert "system_halted" in decision.reason


def test_min_confidence_filter_rejects_low_signal() -> None:
    cfg = RiskConfig(signal_filter=SignalFilterConfig(min_confidence=0.8))
    risk = RiskManager(config=cfg, balance_port=_FakeBalancePort())

    decision = risk.evaluate(_signal(confidence=0.5))

    assert decision.rejected is True
    assert decision.reason.startswith("confidence_too_low")


def test_kill_switch_halts_all_signals() -> None:
    risk = RiskManager(config=RiskConfig(), balance_port=_FakeBalancePort())

    risk.halt("manual")

    assert risk.is_halted is True
    for direction in ("buy", "sell"):
        decision = risk.evaluate(_signal(direction=direction))
        assert decision.approved is False
        assert "system_halted:manual" in decision.reason


# ── Additional coverage ─────────────────────────────────────────────────────


def test_record_position_reflects_real_exposure() -> None:
    risk = RiskManager(config=RiskConfig(), balance_port=_FakeBalancePort())

    risk.record_position("BTC/USDT", 0.37, 49_800.0)

    assert risk.quantity("BTC/USDT") == pytest.approx(0.37)
    assert risk.open_positions == 1
    assert risk.exposure_usd == pytest.approx(0.37 * 49_800.0)
    assert risk.positions_unknown_price == 0


def test_unknown_entry_price_is_not_zero_exposure() -> None:
    risk = RiskManager(config=RiskConfig(), balance_port=_FakeBalancePort())

    risk.record_position("BTC/USDT", 0.5, None)

    assert risk.quantity("BTC/USDT") == pytest.approx(0.5)
    assert risk.positions_unknown_price == 1
    assert risk.exposure_usd == 0.0
    assert risk.state()["positions_unknown_price"] == 1


def test_reset_daily_and_total_restores_state() -> None:
    risk = RiskManager(config=RiskConfig(), balance_port=_FakeBalancePort())

    risk.record_close(pnl_usd=100.0)
    assert risk.state()["daily_pnl_usd"] == pytest.approx(100.0)

    risk.reset_daily()
    assert risk.state()["daily_pnl_usd"] == pytest.approx(0.0)
    assert risk.state()["total_pnl_usd"] == pytest.approx(100.0)

    risk.reset_total()
    assert risk.state()["total_pnl_usd"] == pytest.approx(0.0)
    assert risk.is_halted is False


def test_validate_internal_error_returns_rejection() -> None:
    class _BrokenSignal:
        direction = "buy"
        confidence = 0.9

        @property
        def is_actionable(self) -> bool:
            raise RuntimeError("boom")

    risk = RiskManager(config=RiskConfig(), balance_port=_FakeBalancePort())

    decision = risk.evaluate(_BrokenSignal())

    assert decision.approved is False
    assert "internal_error:boom" in decision.reason


def test_disallowed_symbol_can_still_be_closed():
    risk = RiskManager(config=RiskConfig(allowed_symbols=["ETH/USDT"]), balance_port=_FakeBalancePort(available=100.0))
    signal = SimpleNamespace(direction="sell", confidence=0.99, is_actionable=True, symbol="BTC/USDT")
    assert risk.evaluate(signal).approved is True
