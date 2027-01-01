# -*- coding: utf-8 -*-
from typing import Optional
from unittest.mock import MagicMock

import pytest
from trading.infrastructure.streaming.trade_tracker_consumer import TradeTrackerConsumer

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
    """Fallo de Redis tras registrar el cierre: la reentrega no lo duplica."""
    from tests.trading.test_trade_tracker_consumer import _consumer, _filled

    consumer, tracker, dedupe = _consumer()
    original_set_raw = dedupe.set_raw

    def _redis_down(*args, **kwargs):
        raise RuntimeError("Redis crash")

    dedupe.set_raw = _redis_down
    assert await consumer._on_event(_filled()) is False
    assert tracker.trade_count == 1

    dedupe.set_raw = original_set_raw
    assert await consumer._on_event(_filled()) is True
    assert tracker.trade_count == 1
    assert dedupe.values == {"order:seen:fill-1": "processed"}


@pytest.mark.asyncio
async def test_two_partial_closes_are_both_recorded():
    from tests.trading.test_trade_tracker_consumer import _consumer, _filled

    consumer, tracker, _ = _consumer()
    for n in (1, 2):
        event = {**_filled(), "event_id": f"fill-{n}", "order_id": f"sell-{n}", "closed_qty": 0.2}
        assert await consumer._on_event(event) is True
    assert tracker.trade_count == 2


@pytest.mark.asyncio
async def test_replay_after_full_close_is_acknowledged():
    from tests.trading.test_trade_tracker_consumer import _consumer, _filled

    consumer, tracker, dedupe = _consumer()
    assert await consumer._on_event(_filled()) is True
    dedupe.values.clear()
    tracker._portfolio.positions.clear()
    assert await consumer._on_event(_filled()) is True
    assert tracker.trade_count == 1


def test_live_and_paper_use_separate_databases(tmp_path, monkeypatch):
    from trading.analytics.trade_tracker import TradeTracker

    monkeypatch.delenv("TRADE_TRACKER_DB", raising=False)
    monkeypatch.chdir(tmp_path)
    TradeTracker(mode="live")
    TradeTracker(mode="paper")
    assert (tmp_path / "data/trade_tracker_live.db").exists()
    assert (tmp_path / "data/trade_tracker_paper.db").exists()


@pytest.mark.parametrize("symbols", [None, [], ["BTC/USDT"]])
def test_allowed_symbols_reaches_domain_config(symbols):
    from trading.bootstrap.composition_root import _map_risk_config

    from ocm.config.schema import RiskConfig as AppRiskConfig

    app = AppRiskConfig.model_validate({"allowed_symbols": symbols})
    assert _map_risk_config(app).allowed_symbols == symbols
