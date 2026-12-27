import pytest
from typing import Any

from trading.application.oms import OMS
from trading.domain.risk.models import DrawdownConfig, OrderLimits, PositionConfig, RiskConfig
from trading.risk.manager import RiskManager


class MockExecutor:
    def execute(self, order: Any) -> Any:
        from trading.ports.outbound.transport import ExchangeOrderStatus, OrderResult, OrderState

        return OrderResult(
            accepted=True,
            state=OrderState(
                order_id=order.order_id,
                status=ExchangeOrderStatus.FILLED,
                fill_price=50000.0,
                filled_qty=0.1,
            ),
        )


class MockPortfolio:
    def snapshot(self) -> Any:
        return type("obj", (), {"positions": []})()

    def open_position(self, **kwargs):
        pass


def test_risk_manager_blocks_order():
    # Setup
    config = RiskConfig(
        position=PositionConfig(max_position_pct=0.1, max_open_positions=1),
        drawdown=DrawdownConfig(max_daily_drawdown_pct=0.1, max_total_drawdown_pct=0.1, halt_on_breach=True),
        order=OrderLimits(min_order_usd=1.0, max_order_usd=1000.0),
    )
    risk_manager = RiskManager(config=config, capital_usd=100.0)  # Capital bajo para activar límite
    oms = OMS(risk_manager=risk_manager, executor=MockExecutor(), portfolio=MockPortfolio())

    class Signal:
        symbol = "BTC/USDT"
        direction = "buy"
        quantity = 1.0
        price = type("obj", (), {"value": 50000.0})()
        confidence = 1.0
        is_actionable = True

    # La orden excede max_order_usd
    # Capital 100, max_order_usd=4.0. Señal: BTC/USDT, 1.0 qty * 50000 = 50000 USD.
    # size_pct=0.1 -> 100 * 0.1 = 10 USD.
    # Necesitamos que la orden supere 4.0 USD. 10 USD > 4.0 USD.
    risk_manager._config.order.max_order_usd = 4.0

    # OMS debe rechazar la orden si el RiskManager la rechaza.
    order = oms.submit(Signal())
    print(f"DEBUG: order returned: {order}")
    assert order is None  # Rechazada por riesgo


@pytest.mark.parametrize(
    "capital,min_order_usd,max_order_usd,max_position_pct,expected_reason",
    [
        # order_too_large: 100 * 0.1 = 10.0 > 4.0
        (100.0, 1.0, 4.0, 0.1, "order_too_large"),
        # order_too_small: 100 * 0.001 = 0.1 < 1.0
        (100.0, 1.0, 1000.0, 0.001, "order_too_small"),
    ],
)
def test_risk_rejects_order_by_size(capital, min_order_usd, max_order_usd, max_position_pct, expected_reason):
    config = RiskConfig(
        position=PositionConfig(max_position_pct=max_position_pct, max_open_positions=1),
        order=OrderLimits(min_order_usd=min_order_usd, max_order_usd=max_order_usd),
    )
    risk = RiskManager(config=config, capital_usd=capital)

    class Signal:
        symbol = "BTC/USDT"
        direction = "buy"
        quantity = 1.0
        price = type("obj", (), {"value": 50000.0})()
        confidence = 1.0
        is_actionable = True

    decision = risk.evaluate(Signal())
    assert decision.approved is False
    assert decision.reason.startswith(expected_reason)
    print(f"DEBUG: {expected_reason} rejected correctly with reason: {decision.reason}")
