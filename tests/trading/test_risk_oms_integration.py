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
        return type('obj', (), {'positions': []})()
    def open_position(self, **kwargs): pass

def test_risk_manager_blocks_order():
    # Setup
    config = RiskConfig(
        position=PositionConfig(max_position_pct=0.1, max_open_positions=1),
        drawdown=DrawdownConfig(max_daily_drawdown_pct=0.1, max_total_drawdown_pct=0.1, halt_on_breach=True),
        order=OrderLimits(min_order_usd=1.0, max_order_usd=1000.0)
    )
    risk_manager = RiskManager(config=config, capital_usd=100.0) # Capital bajo para activar límite
    oms = OMS(
        risk_manager=risk_manager,
        executor=MockExecutor(),
        portfolio=MockPortfolio()
    )
    
    class Signal:
        symbol = "BTC/USDT"
        direction = "buy"
        quantity = 1.0
        price = type('obj', (), {'value': 50000.0})()
        confidence = 1.0
        is_actionable = True

    # La orden excede max_order_usd (100 * 0.1 = 10 USD < 1.0, wait, size_pct=0.1. 100*0.1 = 10. OK.)
    # Vamos a forzar un rechazo:
    # Capital 100, max_order_usd=5.
    risk_manager._config.order.max_order_usd = 4.0

    # OMS debe rechazar la orden si el RiskManager la rechaza.
    # El MockExecutor no se llama si el RiskManager rechaza.
    # La orden excede max_order_usd, por lo que RiskManager.evaluate debe rechazarla.
    # OMS.submit llama a risk_manager.validate (que redirige a evaluate).
    
    order = oms.submit(Signal())
    assert order is None # Rechazada por riesgo

