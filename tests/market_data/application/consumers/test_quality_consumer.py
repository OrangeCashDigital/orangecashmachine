# -*- coding: utf-8 -*-
"""
tests/market_data/application/consumers/test_quality_consumer.py
================================================================

Tests para QualityPipelineConsumer:
- Validación de mensajes (OHLCVBatchReceived).
- Fail-soft ante errores en procesamiento.
- Registro de linaje y anomalías.
- Manejo de lotes vacíos.
"""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from market_data.application.consumers.quality_consumer import QualityPipelineConsumer
from market_data.domain.events import LineageStatus
from market_data.domain.events.ingestion import OHLCVBatchReceived
from market_data.domain.value_objects.ohlcv_chunk import Candle, OHLCVChunk


@pytest.fixture
def mock_bus():
    return MagicMock()


@pytest.fixture
def mock_registry():
    return MagicMock()


@pytest.fixture
def mock_tracker():
    tracker = MagicMock()
    tracker.new_run_id.return_value = "new-run-id"
    return tracker


@pytest.fixture
def mock_checker_factory():
    factory = MagicMock()
    checker = MagicMock()
    factory.return_value = checker
    return factory, checker


@pytest.fixture
def consumer(mock_bus, mock_registry, mock_tracker, mock_checker_factory):
    factory, _ = mock_checker_factory
    return QualityPipelineConsumer(
        bus=mock_bus, registry=mock_registry, tracker=mock_tracker, checker_factory=factory, git_hash="test-hash"
    )


def test_handle_ignores_wrong_event_type(consumer, mock_tracker):
    wrong_event = MagicMock()
    consumer.handle(wrong_event)
    mock_tracker.record.assert_not_called()


def test_process_empty_batch_skips_checker(consumer, mock_tracker, mock_checker_factory):
    factory, _ = mock_checker_factory
    event = OHLCVBatchReceived(
        batch=OHLCVChunk(exchange="bybit", symbol="BTC/USDT", timeframe="1m", candles=[]), run_id="run-1"
    )
    consumer.handle(event)
    factory.assert_not_called()
    mock_tracker.record.assert_not_called()


def test_process_happy_path_records_lineage(consumer, mock_tracker, mock_checker_factory):
    factory, checker = mock_checker_factory
    report = MagicMock()
    report.is_clean = True
    report.score = 1.0
    checker.check.return_value = report

    candles = [Candle(1600000000000, 100, 110, 90, 105, 10)]
    event = OHLCVBatchReceived(
        batch=OHLCVChunk(exchange="bybit", symbol="BTC/USDT", timeframe="1m", candles=candles, run_id="run-1"),
    )

    consumer.handle(event)

    # Verificar factory call
    factory.assert_called_once_with("1m", "bybit", 0, "test-hash")

    # Verificar lineage record
    mock_tracker.record.assert_called_once()
    args, _ = mock_tracker.record.call_args
    lineage_event = args[0]
    assert lineage_event.run_id == "run-1"


def test_process_partial_quality_records_partial_status(consumer, mock_tracker, mock_checker_factory):
    _, checker = mock_checker_factory
    report = MagicMock()
    report.is_clean = False
    report.score = 0.5
    checker.check.return_value = report

    candles = [Candle(1600000000000, 100, 110, 90, 105, 10)]
    event = OHLCVBatchReceived(
        batch=OHLCVChunk(exchange="bybit", symbol="BTC/USDT", timeframe="1m", candles=candles), run_id="run-2"
    )

    consumer.handle(event)

    args, _ = mock_tracker.record.call_args
    lineage_event = args[0]
    assert lineage_event.status == LineageStatus.PARTIAL
    assert lineage_event.quality_score == 0.5


def test_handle_is_fail_soft(consumer, mock_tracker, mock_checker_factory):
    _, checker = mock_checker_factory
    checker.check.side_effect = RuntimeError("Boom")

    candles = [Candle(1600000000000, 100, 110, 90, 105, 10)]
    event = OHLCVBatchReceived(batch=OHLCVChunk(exchange="bybit", symbol="BTC/USDT", timeframe="1m", candles=candles))

    # No debe propagar la excepción
    consumer.handle(event)
    mock_tracker.record.assert_not_called()


def test_idempotency_run_id_propagation(consumer, mock_tracker, mock_checker_factory):
    # Si el evento no trae run_id, el consumer debe generar uno nuevo usando el tracker
    _, checker = mock_checker_factory
    checker.check.return_value = MagicMock(is_clean=True, score=1.0)

    candles = [Candle(1600000000000, 100, 110, 90, 105, 10)]
    event = OHLCVBatchReceived(
        batch=OHLCVChunk(exchange="bybit", symbol="BTC/USDT", timeframe="1m", candles=candles),
        run_id="",  # Empty run_id
    )

    consumer.handle(event)

    mock_tracker.new_run_id.assert_called_once()
    args, _ = mock_tracker.record.call_args
    assert args[0].run_id == "new-run-id"
