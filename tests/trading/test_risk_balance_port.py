# -*- coding: utf-8 -*-
"""tests/trading/test_risk_balance_port.py — contrato BalancePort en RiskManager (ADR-0030)."""

from __future__ import annotations

import math
from datetime import datetime, timezone
from decimal import Decimal

from trading.domain.risk.models import (
    DrawdownConfig,
    OrderLimits,
    PositionConfig,
    RiskConfig,
)
from trading.risk.manager import RiskManager

from shared.contracts.boundaries import BalancePort, BalanceSnapshot
from shared.types.signal import Signal
from shared.types.values import Price

_NOW = datetime(2024, 1, 1, tzinfo=timezone.utc)


class _BalancePortStub:
    def __init__(
        self,
        *,
        available: float = 10_000.0,
        total: float | None = None,
        locked: float = 0.0,
        unrealised_pnl: float = 0.0,
    ) -> None:
        self._snapshot = BalanceSnapshot(
            currency="USDT",
            total=available if total is None else total,
            available_operational=available,
            locked=locked,
            unrealised_pnl=unrealised_pnl,
            read_at_ms=0,
            source="test",
        )

    def get_balance(self, currency: str = "USDT") -> BalanceSnapshot:
        return self._snapshot


class _ErrorBalancePort:
    def get_balance(self, currency: str = "USDT") -> BalanceSnapshot:
        raise RuntimeError("balance down")


def _signal() -> Signal:
    return Signal(
        symbol="BTC/USDT",
        timeframe="1h",
        direction="buy",
        price=Price(Decimal("100")),
        timestamp=_NOW,
        confidence=0.9,
    )


def _risk(port: BalancePort) -> RiskManager:
    cfg = RiskConfig(
        position=PositionConfig(max_position_pct=0.05),
        order=OrderLimits(min_order_usd=10.0, max_order_usd=1000.0),
    )
    return RiskManager(config=cfg, balance_port=port)


def test_stub_satisfies_balance_port_protocol() -> None:
    assert isinstance(_BalancePortStub(), BalancePort)


def test_missing_balance_port_rejects_fail_closed() -> None:
    risk = RiskManager(config=RiskConfig())
    decision = risk.evaluate(_signal())
    assert decision.approved is False
    assert decision.reason == "insufficient_capital"


def test_balance_port_error_rejects() -> None:
    decision = _risk(_ErrorBalancePort()).evaluate(_signal())
    assert decision.approved is False
    assert decision.reason.startswith("balance_port_error:")


def test_zero_balance_rejects_insufficient_capital() -> None:
    decision = _risk(_BalancePortStub(available=0.0)).evaluate(_signal())
    assert decision.approved is False
    assert decision.reason == "insufficient_capital"


def test_negative_balance_rejects_insufficient_capital() -> None:
    decision = _risk(_BalancePortStub(available=-50.0, total=1000.0)).evaluate(_signal())
    assert decision.approved is False
    assert decision.reason == "insufficient_capital"


def test_nan_balance_rejects() -> None:
    decision = _risk(_BalancePortStub(available=math.nan, total=math.nan)).evaluate(_signal())
    assert decision.approved is False
    assert decision.reason == "balance_invalid"


def test_infinite_balance_rejects() -> None:
    decision = _risk(_BalancePortStub(available=math.inf, total=math.inf)).evaluate(_signal())
    assert decision.approved is False
    assert decision.reason == "balance_invalid"


def test_locked_greater_than_total_rejects() -> None:
    decision = _risk(_BalancePortStub(available=1000.0, total=1000.0, locked=1200.0)).evaluate(_signal())
    assert decision.approved is False
    assert decision.reason == "balance_invalid"


def test_negative_total_rejects() -> None:
    decision = _risk(_BalancePortStub(available=100.0, total=-1.0)).evaluate(_signal())
    assert decision.approved is False
    assert decision.reason == "balance_invalid"


def test_sizing_uses_available_operational_not_total() -> None:
    decision = _risk(_BalancePortStub(available=100.0, total=10_000.0)).evaluate(_signal())
    assert decision.approved is False
    assert decision.reason.startswith("order_too_small:5.00<")


def test_state_reports_available_operational() -> None:
    risk = _risk(_BalancePortStub(available=1500.0, total=9000.0))
    assert risk.state()["capital_usd"] == 1500.0


def test_state_invalid_balance_reports_zero_capital() -> None:
    risk = _risk(_BalancePortStub(available=math.nan))
    assert risk.state()["capital_usd"] == 0.0


def test_state_balance_error_does_not_raise() -> None:
    risk = _risk(_ErrorBalancePort())
    state = risk.state()
    assert isinstance(state, dict)
    assert state["capital_usd"] == 0.0


def test_drawdown_uses_balance_available_operational() -> None:
    cfg = RiskConfig(
        position=PositionConfig(max_position_pct=0.05),
        drawdown=DrawdownConfig(max_daily_drawdown_pct=0.05, max_total_drawdown_pct=0.15, halt_on_breach=True),
    )
    risk = RiskManager(config=cfg, balance_port=_BalancePortStub(available=1000.0))
    risk.record_close(pnl_usd=-60.0)
    decision = risk.evaluate(_signal())
    assert decision.approved is False
    assert decision.reason.startswith("system_halted:daily_drawdown:")


def test_record_close_with_balance_port_error_does_not_raise() -> None:
    risk = _risk(_ErrorBalancePort())
    risk.record_close(pnl_usd=-100.0)
    assert risk.state()["daily_pnl_usd"] == -100.0
    assert risk.state()["capital_usd"] == 0.0
