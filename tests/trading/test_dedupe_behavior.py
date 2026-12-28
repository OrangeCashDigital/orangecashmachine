# -*- coding: utf-8 -*-
from typing import Optional
from unittest.mock import MagicMock

import pytest
from trading.infrastructure.kafka.trade_tracker_consumer import TradeTrackerConsumer

from shared.kafka.schemas.orders import OrderFilledPayload


class MockDedupeStore:
    def __init__(self):
        self.store = {}

    def get_raw(self, key: str) -> Optional[str]:
        return self.store.get(key)

    def set_raw(self, key: str, value: str, ttl_seconds: int) -> None:
        self.store[key] = value


@pytest.mark.asyncio
async def test_double_delivery_does_not_duplicate_financial_effect():
    """
    Escenario: El consumidor recibe el mismo evento dos veces.
    Amenaza: Replay de Kafka o fallo de commit de offset.
    Expectativa: El efecto financiero solo se aplica una vez.
    """
    dedupe_store = MockDedupeStore()
    tracker = MagicMock()
    # Simular posición abierta
    mock_position = MagicMock()
    mock_position.symbol = "BTC/USDT"
    mock_position.order_id = "ord-open-1"
    mock_position.quantity = 1.0
    mock_position.avg_entry = 40000.0
    mock_position.entry_at = None  # No importa para este test

    tracker.open_positions = {"BTC/USDT": mock_position}
    tracker.record_settlement.return_value = MagicMock()

    consumer = MagicMock()

    # Payload simulado
    payload = OrderFilledPayload(
        event_id="e2e-123",
        order_id="ord-sell-1",
        side="sell",
        symbol="BTC/USDT",
        filled_qty=1.0,
        fill_price=50000.0,
        closed_qty=1.0,
        exchange="bybit",
        timeframe="1h",
    )
    event = payload.to_dict()

    tt_consumer = TradeTrackerConsumer(tracker, consumer, dedupe_store)

    # 1. Primera entrega
    result1 = await tt_consumer._on_event(event)
    assert result1 is True
    assert tracker.record_settlement.call_count == 1

    # 2. Segunda entrega (replay)
    result2 = await tt_consumer._on_event(event)
    assert result2 is True
    # El efecto financiero NO debe haberse llamado de nuevo
    assert tracker.record_settlement.call_count == 1


@pytest.mark.asyncio
async def test_crash_between_write_and_dedupe_simulated():
    """
    Escenario: El consumidor procesa el efecto financiero pero falla antes de marcar dedupe.
    Amenaza: Crash del proceso o fallo de Redis post-acción.
    Expectativa: El sistema detecta la doble entrega y el SINK (TradeTracker/Portfolio)
                debe ser resiliente (at-least-once con idempotencia).
    """
    dedupe_store = MagicMock()
    dedupe_store.get_raw.return_value = None  # No visto
    # Simular fallo en set_raw (fallo de Redis al confirmar)
    dedupe_store.set_raw.side_effect = Exception("Redis crash")

    tracker = MagicMock()
    # Simular posición abierta
    mock_position = MagicMock()
    mock_position.symbol = "BTC/USDT"
    mock_position.order_id = "ord-open-1"
    mock_position.quantity = 1.0  # Valor real para evitar TypeError
    mock_position.avg_entry = 40000.0
    mock_position.entry_at = None

    tracker.open_positions = {"BTC/USDT": mock_position}
    tracker.record_settlement.return_value = MagicMock()

    tt_consumer = TradeTrackerConsumer(tracker, MagicMock(), dedupe_store)

    payload = OrderFilledPayload(
        event_id="crash-event",
        order_id="ord-sell-2",
        side="sell",
        symbol="BTC/USDT",
        closed_qty=1.0,  # Valor real
        fill_price=50000.0,  # Valor real
        exchange="bybit",
    )

    # 1. Intento que falla en la confirmación
    result = await tt_consumer._on_event(payload.to_dict())

    # El consumidor reporta False para que Kafka reintente el lote
    assert result is False
    # Pero el efecto financiero YA se aplicó una vez
    assert tracker.record_settlement.call_count == 1

    # 2. Re-entrega de Kafka (Redis ya está arriba)
    dedupe_store.set_raw.side_effect = None
    
    # Ahora usamos un TradeTracker real para verificar la idempotencia cruzada
    from trading.analytics.trade_tracker import TradeTracker
    real_tracker = TradeTracker(portfolio=tracker.portfolio)
    # mock_position necesita ser compatible o real. Usamos el mock que ya tenemos.
    real_tracker.open_positions = tracker.open_positions
    
    tt_consumer._tracker = real_tracker
    
    result2 = await tt_consumer._on_event(payload.to_dict())
    
    # 1. El consumidor debe reportar éxito (para marcar Redis y mover offset)
    assert result2 is True
    # 2. El efecto financiero en el tracker debe ser ÚNICO (idempotencia)
    assert real_tracker.trade_count == 1
