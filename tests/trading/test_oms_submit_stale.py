# -*- coding: utf-8 -*-
import time
from datetime import datetime, timezone
from unittest.mock import MagicMock

from portfolio.infra.memory_store import InMemoryPositionStore
from portfolio.services.portfolio_service import PortfolioService
from trading.application.freshness_enforcement import FreshnessEnforcement as FreshnessEnforcer
from trading.application.oms import OMS
from trading.domain.risk.models import RiskConfig
from trading.domain.strategies.base import Signal
from trading.risk.manager import RiskManager

from shared.contracts.boundaries import FreshnessSnapshot


# Fake Port Implementation
class FreshnessPortStub:
    def __init__(self, snapshot: FreshnessSnapshot):
        self.snapshot = snapshot
    def get_freshness(self, stream_id: str) -> FreshnessSnapshot:
        return self.snapshot

def test_oms_submit_end_to_end_with_stale_feed():
    # Setup
    now_ms = int(time.time() * 1000)
    stale_snapshot = FreshnessSnapshot(
        stream_id="ws:bybit:BTC/USDT",
        stream_type="ws_trades",
        last_seen_ms=now_ms - 500, # 500ms old
        lag_ms=500,
        is_stale=True,
        staleness_reason="stale",
        threshold_ms=100, # threshold 100ms
        read_at_ms=now_ms
    )
    
    port = FreshnessPortStub(stale_snapshot)
    
    # FreshnessEnforcer REAL (no mock)
    # Requerimos un StreamIdentityCatalog real para el FreshnessEnforcer.
    from shared.contracts.stream_identity import StreamIdentityCatalog
    catalog = StreamIdentityCatalog([("bybit", "BTC/USDT")])
    
    enforcer = FreshnessEnforcer(consumer=port, catalog=catalog, exchange="bybit")
    
    executor = MagicMock()
    portfolio = PortfolioService(capital_usd=10000.0, store=InMemoryPositionStore(), exchange="bybit")
    oms = OMS(
        risk_manager=RiskManager(config=RiskConfig()),
        executor=executor,
        portfolio=portfolio,
        freshness_enforcement=enforcer
    )
    
    signal = Signal(
        symbol="BTC/USDT",
        timeframe="1h",
        direction="buy",
        price=100.0,
        timestamp=datetime.now(timezone.utc),
        confidence=1.0,
    )
    
    # Act
    order = oms.submit(signal)
    
    # Assert
    assert order is None
    executor.execute.assert_not_called()
