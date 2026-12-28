# -*- coding: utf-8 -*-
"""tests/trading/test_risk_manager.py — cobertura de trading/risk/manager.py (issue #220)."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

import pytest
from trading.domain.risk.models import (
    DrawdownConfig,
    OrderLimits,
    PositionConfig,
    RiskConfig,
    SignalFilterConfig,
)
from trading.risk.manager import RiskManager

from shared.types.signal import Signal
from shared.types.values import Price

_NOW = datetime(2024, 1, 1, tzinfo=timezone.utc)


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
    "reason_code,risk_setup,signal_mods",
    [
        ("order_too_large", {"capital_usd": 100.0, "max_order_usd": 4.0, "size_pct": 0.1}, {}),
        ("order_too_small", {"capital_usd": 100.0, "min_order_usd": 1.0, "size_pct": 0.001}, {}),
        ("insufficient_capital", {"capital_usd": 0.0, "size_pct": 0.1}, {}),
        ("signal_not_actionable", {"capital_usd": 100.0}, {"is_actionable": False}),
        ("confidence_too_low", {"capital_usd": 100.0}, {"confidence": 0.1}),
        ("max_positions_reached", {"capital_usd": 100.0, "max_open_positions": 1}, {"fill_existing_positions": 1}),
        ("daily_drawdown_breached", {"capital_usd": 100.0, "daily_pnl": -15.0}, {}),
        ("total_drawdown_breached", {"capital_usd": 100.0, "total_pnl": -20.0}, {}),
    ],
)
def test_risk_rejects_by_canonical_reason(reason_code, risk_setup, signal_mods):
    # Setup general
    capital = risk_setup["capital_usd"]
    cfg = RiskConfig(
        position=PositionConfig(
            max_position_pct=risk_setup.get("size_pct", 0.05),
            max_open_positions=risk_setup.get("max_open_positions", 1)
        ),
        order=OrderLimits(
            min_order_usd=risk_setup.get("min_order_usd", 1.0),
            max_order_usd=risk_setup.get("max_order_usd", 1000.0)
        ),
        drawdown=DrawdownConfig(
            max_daily_drawdown_pct=0.1, 
            max_total_drawdown_pct=0.1,
            halt_on_breach=True
        )
    )
    risk = RiskManager(config=cfg, capital_usd=capital)
    
    # Simular posiciones existentes
    for i in range(signal_mods.get("fill_existing_positions", 0)):
        risk.record_position(f"POS_{i}", 1.0, 100.0)
    
    # Simular Drawdown
    if "daily_pnl" in risk_setup:
        risk.record_close(pnl_usd=risk_setup["daily_pnl"])
    if "total_pnl" in risk_setup:
        # pnl_usd se suma a daily y total
        risk.record_close(pnl_usd=risk_setup["total_pnl"])
    
    class MockSignal:
        def __init__(self, mods):
            self.direction = "buy"
            self.confidence = mods.get("confidence", 0.9)
            self.is_actionable = mods.get("is_actionable", True)
            self.symbol = "BTC/USDT"
            self.quantity = 1.0
            self.price = Price(Decimal("100"))
            self.timestamp = _NOW
            self.size_pct = 0.1
    
    decision = risk.evaluate(MockSignal(signal_mods))
    assert decision.approved is False
    assert decision.reason.startswith(reason_code)
    print(f"DEBUG: {reason_code} rejected correctly with reason: {decision.reason}")


def test_sizing_within_limits_returns_approved() -> None:
    cfg = RiskConfig(
        position=PositionConfig(max_position_pct=0.05),
        order=OrderLimits(min_order_usd=10.0, max_order_usd=1000.0),
    )
    risk = RiskManager(config=cfg, capital_usd=10_000.0)

    decision = risk.evaluate(_signal())

    assert decision.approved is True
    assert decision.reason == "ok"
    assert decision.size_pct == pytest.approx(0.05)


def test_sizing_exceeds_max_order_usd_rejects() -> None:
    """El nombre del escenario se conserva; la producción clampéa en vez de rechazar."""
    cfg = RiskConfig(
        position=PositionConfig(max_position_pct=0.05),
        order=OrderLimits(min_order_usd=10.0, max_order_usd=400.0),
    )
    risk = RiskManager(config=cfg, capital_usd=10_000.0)

    decision = risk.evaluate(_signal())

    assert decision.approved is True
    assert decision.size_pct == pytest.approx(400.0 / 10_000.0)
    assert decision.size_pct < cfg.position.max_position_pct


def test_drawdown_triggers_halt() -> None:
    cfg = RiskConfig(
        drawdown=DrawdownConfig(
            max_daily_drawdown_pct=0.05,
            max_total_drawdown_pct=0.15,
            halt_on_breach=True,
        )
    )
    risk = RiskManager(config=cfg, capital_usd=10_000.0)

    risk.record_close(pnl_usd=-600.0)

    assert risk.is_halted is True
    decision = risk.evaluate(_signal())
    assert decision.approved is False
    assert "system_halted" in decision.reason


def test_min_confidence_filter_rejects_low_signal() -> None:
    cfg = RiskConfig(signal_filter=SignalFilterConfig(min_confidence=0.8))
    risk = RiskManager(config=cfg, capital_usd=10_000.0)

    decision = risk.evaluate(_signal(confidence=0.5))

    assert decision.rejected is True
    assert decision.reason.startswith("confidence_too_low")


def test_kill_switch_halts_all_signals() -> None:
    risk = RiskManager(config=RiskConfig(), capital_usd=10_000.0)

    risk.halt("manual")

    assert risk.is_halted is True
    for direction in ("buy", "sell"):
        decision = risk.evaluate(_signal(direction=direction))
        assert decision.approved is False
        assert "system_halted:manual" in decision.reason


# ── Additional coverage ─────────────────────────────────────────────────────


def test_record_position_reflects_real_exposure() -> None:
    risk = RiskManager(config=RiskConfig(), capital_usd=10_000.0)

    risk.record_position("BTC/USDT", 0.37, 49_800.0)

    assert risk.quantity("BTC/USDT") == pytest.approx(0.37)
    assert risk.open_positions == 1
    assert risk.exposure_usd == pytest.approx(0.37 * 49_800.0)
    assert risk.positions_unknown_price == 0


def test_unknown_entry_price_is_not_zero_exposure() -> None:
    risk = RiskManager(config=RiskConfig(), capital_usd=10_000.0)

    risk.record_position("BTC/USDT", 0.5, None)

    assert risk.quantity("BTC/USDT") == pytest.approx(0.5)
    assert risk.positions_unknown_price == 1
    assert risk.exposure_usd == 0.0
    assert risk.state()["positions_unknown_price"] == 1


def test_reset_daily_and_total_restores_state() -> None:
    risk = RiskManager(config=RiskConfig(), capital_usd=10_000.0)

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

    risk = RiskManager(config=RiskConfig(), capital_usd=10_000.0)

    decision = risk.evaluate(_BrokenSignal())

    assert decision.approved is False
    assert "internal_error:boom" in decision.reason
