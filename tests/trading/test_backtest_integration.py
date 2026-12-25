from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import MagicMock

from portfolio.infra.memory_store import InMemoryPositionStore
from portfolio.services.portfolio_service import PortfolioService
from trading.bootstrap.composition_root import TradingCompositionRoot
from trading.domain.risk.models import (
    DrawdownConfig,
    OrderLimits,
    PositionConfig,
    RiskConfig,
    StopLossConfig,
)
from trading.ports.outbound.transport import ExchangeOrderStatus

from ocm.config.schema import TradingConfig
from shared.types.signal import Signal
from shared.types.values import Price


# Mock básico de FeatureSource
class MockData:
    def load_features(self, *args, **kwargs): return None

def test_backtest_full_flow():
    # 1. Setup infraestructura mínima
    portfolio_store = InMemoryPositionStore()
    portfolio = PortfolioService(capital_usd=10000.0, store=portfolio_store)
    trading_cfg = TradingConfig(
        exchange="bybit",
        strategy_name="ema_crossover",
        strategy_cfg={},
        capital_usd=10000.0,
        market_type="spot"
    )
    risk_cfg = RiskConfig(
        position=PositionConfig(max_position_pct=0.1, max_open_positions=1),
        stop_loss=StopLossConfig(enabled=False),
        drawdown=DrawdownConfig(max_daily_drawdown_pct=0.1, max_total_drawdown_pct=0.1, halt_on_breach=True),
        order=OrderLimits(min_order_usd=1.0, max_order_usd=1000.0)
    )


    root = TradingCompositionRoot(
        trading=trading_cfg,
        risk=risk_cfg,
        portfolio=portfolio,
        rebalance_port=MagicMock()
    )
    
    # 2. Ensamblar Backtest con costes configurados
    runtime = root.assemble_backtest(
        data_source=MockData(),
        fill_price=50000.0,
        fees_pct=0.01,
        slippage_pct=0.001
    )
    
    # 3. Simular señal
    signal = Signal(
        symbol="BTC/USDT",
        timeframe="1h",
        direction="buy",
        price=Price(Decimal("50000.0")),
        timestamp=datetime.now(timezone.utc),
        confidence=1.0,
        quantity=0.1
    )
    
    order = runtime.oms.submit(signal)
    
    from pytest import approx
    # 4. Validar resultado
    # side=buy, fill_price=50000, slippage_pct=0.001
    # slippage_factor = 1.001
    # effective_price = 50000 * 1.001 = 50050.0
    # fees = 0.1 * 50050 * 0.01 = 50.05
    assert order is not None
    assert order.status == ExchangeOrderStatus.FILLED
    assert order.fill_price == approx(50050.0)
    assert order.fees == approx(50.05)
    assert runtime.tracker.trade_count == 0 # BUY no registra cierre
    assert len(portfolio.snapshot().positions) == 1
