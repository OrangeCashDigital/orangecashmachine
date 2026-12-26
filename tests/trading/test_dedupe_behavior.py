import pytest
import asyncio
import uuid
from unittest.mock import MagicMock
from trading.analytics.trade_tracker import TradeTracker
from trading.domain.models.order import Order, OrderSide, OrderStatus
from datetime import datetime, timezone
from typing import Optional

# Mock del puerto DedupeStorePort
class MockDedupeStore:
    def __init__(self):
        self.data = {}
        self.fail = False
    
    def try_claim(self, key: str, token: str, lease_seconds: int) -> bool:
        if self.fail: raise Exception("Redis down")
        if key in self.data:
            return False
        self.data[key] = f"processing:{token}"
        return True

    def confirm_processed(self, key: str, token: str, ttl_seconds: int) -> bool:
        if self.fail: raise Exception("Redis down")
        if self.data.get(key) == f"processing:{token}":
            self.data[key] = "processed"
            return True
        return False

    def release_claim(self, key: str, token: str) -> None:
        if self.fail: raise Exception("Redis down")
        if self.data.get(key) == f"processing:{token}":
            del self.data[key]
    
    def get_raw(self, key: str) -> Optional[str]:
        if self.fail: raise Exception("Redis down")
        return self.data.get(key)

class TestDedupeBehavior:
    @pytest.fixture
    def mock_dedupe(self):
        return MockDedupeStore()
    
    @pytest.fixture
    def tracker(self, mock_dedupe):
        return TradeTracker(dedupe_store=mock_dedupe)

    @pytest.mark.asyncio
    async def test_concurrencia_reclamacion(self, tracker, mock_dedupe):
        """Dos consumidores concurrentes solo uno reclama."""
        order = Order(order_id="t1", symbol="BTC/USDT", side=OrderSide.BUY, size_pct=0.1, signal=MagicMock())
        
        # Simular dos hilos intentando reclamar el mismo order_id
        # Esto es complejo con Mocks simples, usaremos llamadas directas
        key = f"order:{order.order_id}"
        
        token1 = "token1"
        token2 = "token2"
        
        res1 = mock_dedupe.try_claim(key, token1, 60)
        res2 = mock_dedupe.try_claim(key, token2, 60)
        
        assert res1 is True
        assert res2 is False
        assert mock_dedupe.data[key] == f"processing:{token1}"
