# -*- coding: utf-8 -*-
import asyncio
from datetime import datetime, timezone
from typing import Optional
from unittest.mock import MagicMock

import pytest
from portfolio.models.position import PortfolioState, PositionSnapshot
from trading.analytics.trade_tracker import TradeTracker
from trading.domain.models.order import Order, OrderSide, OrderStatus


# Mock del puerto DedupeStorePort
class MockDedupeStore:
    def __init__(self):
        self.data = {}
        self.fail = False
    
    def get_raw(self, key: str) -> Optional[str]:
        if self.fail:
            raise Exception("Redis down")
        return self.data.get(key)

    def set_raw(self, key: str, value: str, ttl_seconds: int) -> None:
        if self.fail:
            raise Exception("Redis down")
        self.data[key] = value

    def set_if_absent(self, key: str, value: str, ttl_seconds: int) -> bool:
        return self.try_claim(key, "legacy", ttl_seconds)

    def try_claim(self, key: str, token: str, lease_seconds: int) -> bool:
        if self.fail:
            raise Exception("Redis down")
        
        current = self.data.get(key)
        # Si ya está procesado, no reclamar
        if current == "processed":
            return False
        # Si ya está en proceso, rechazar (simulamos que no expira)
        if current and current.startswith("processing:"):
            return False
            
        self.data[key] = f"processing:{token}"
        return True

    def confirm_processed(self, key: str, token: str, ttl_seconds: int) -> bool:
        if self.fail:
            raise Exception("Redis down")
        if self.data.get(key) == f"processing:{token}":
            self.data[key] = "processed"
            return True
        return False

    def release_claim(self, key: str, token: str) -> None:
        if self.fail:
            raise Exception("Redis down")
        if self.data.get(key) == f"processing:{token}":
            del self.data[key]
            
    def get_raw(self, key: str) -> Optional[str]:
        if self.fail:
            raise Exception("Redis down")
        return self.data.get(key)


class MockPortfolio:
    def __init__(self, positions=()):
        self.positions = positions
    def snapshot(self):
        return PortfolioState(positions=self.positions, capital_usd=1000.0)

class TestTradeTrackerDedupe:
    @pytest.fixture
    def mock_dedupe(self):
        return MockDedupeStore()

    @pytest.fixture
    def mock_portfolio(self):
        # 'long' corresponde a BUY en la lógica de portafolio
        pos = PositionSnapshot(
            symbol="BTC/USDT",
            exchange="bybit",
            side="long",
            quantity=1.0,
            avg_entry=30000.0,
            size_pct=0.1,
            entry_at=datetime.now(timezone.utc),
            order_id="buy_t1"
        )
        return MockPortfolio(positions=(pos,))

    @pytest.fixture
    def tracker(self, mock_dedupe, mock_portfolio):
        return TradeTracker(exchange="bybit", portfolio=mock_portfolio, dedupe_store=mock_dedupe)

    @pytest.mark.asyncio
    async def test_fallo_proceso_no_duplica(self, tracker, mock_dedupe):
        """Simula fallo proceso: fill -> mark -> crash -> recover -> reentrega."""
        order = Order(
            order_id="t1", 
            symbol="BTC/USDT", 
            side=OrderSide.SELL, 
            quantity=1.0,
            size_pct=0.1,
            signal=MagicMock()
        )
        # Actualizar estado manualmente si es necesario (el tracker no llama a transition)
        order.status = OrderStatus.FILLED
        order.fill_price = 31000.0
        order.fill_timestamp = datetime.now(timezone.utc)
        
        # Procesar primera vez
        tracker.on_fill(order)
        count_first = tracker.trade_count
        assert count_first == 1
        
        # Procesar segunda vez (reentrega)
        tracker.on_fill(order)
        
        assert tracker.trade_count == 1, "Trade duplicado"

    @pytest.mark.asyncio
    async def test_fallo_dedupe_fail_closed(self, tracker, mock_dedupe):
        """Si Redis falla, el callback debe abortar."""
        mock_dedupe.fail = True
        order = Order(
            order_id="t2", 
            symbol="BTC/USDT", 
            side=OrderSide.SELL, 
            quantity=1.0,
            size_pct=0.1,
            signal=MagicMock()
        )
        
        # Si falla, debería propagar la excepción (fail-closed)
        with pytest.raises(Exception):
            tracker.on_fill(order)
        assert tracker.trade_count == 0

    @pytest.mark.asyncio
    async def test_concurrencia_mismo_trade_id(self, tracker, mock_dedupe):
        """2 hilos, 1 solo efecto."""
        order = Order(
            order_id="t3", 
            symbol="BTC/USDT", 
            side=OrderSide.SELL, 
            quantity=1.0,
            size_pct=0.1,
            signal=MagicMock(),
            fill_price=31000.0,
            fill_timestamp=datetime.now(timezone.utc)
        )
        
        # Ejecución concurrente
        await asyncio.gather(
            asyncio.to_thread(tracker.on_fill, order),
            asyncio.to_thread(tracker.on_fill, order)
        )
        
        assert tracker.trade_count == 1
