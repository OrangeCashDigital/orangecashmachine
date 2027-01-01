# -*- coding: utf-8 -*-
"""
tests/market_data/domain/test_trade_events.py
==============================================

Tests de TradeReceived — Domain Event de ingesta de microestructura.

Invariantes verificadas (fail-fast en construcción):
- trades no vacío ("cero trades no es un evento");
- exchange/market_type/symbol no vacíos;
- cohesión de lote: un lote mezclado es bug del adaptador, no caso borde;
- from_trades ordena por timestamp_ms asc aunque el adaptador entregue
  desorden (comportamiento de endpoints REST de KuCoin);
- metadatos del evento: event_id UUID4 único, occurred_at UTC aware,
  distintos del timestamp de los trades.

Dominio puro: sin infraestructura, sin bus de eventos, sin I/O.
"""

from __future__ import annotations

import uuid
from dataclasses import FrozenInstanceError
from datetime import datetime, timezone
from decimal import Decimal

import pytest
from market_data.domain.events.trade_events import TradeReceived
from market_data.domain.value_objects.raw_trade import RawTrade, TradeSide, TradeSource


def _trade(
    timestamp_ms: int,
    trade_id: str = "t",
    exchange: str = "bybit",
    market_type: str = "linear",
    symbol: str = "BTC/USDT",
) -> RawTrade:
    return RawTrade(
        exchange=exchange,
        market_type=market_type,
        symbol=symbol,
        trade_id=trade_id,
        timestamp_ms=timestamp_ms,
        price=Decimal("100.0"),
        amount=Decimal("1.0"),
        side=TradeSide.BUY,
        source=TradeSource.WS,
    )


def _event(trades: list[RawTrade] | None = None, **overrides) -> TradeReceived:
    payload = {
        "trades": trades if trades is not None else [_trade(1_000), _trade(2_000)],
        "exchange": "bybit",
        "market_type": "linear",
        "symbol": "BTC/USDT",
    }
    payload.update(overrides)
    return TradeReceived(**payload)


class TestTradeReceivedInvariants:
    def test_empty_batch_is_not_a_domain_event(self):
        with pytest.raises(ValueError, match="trades must be non-empty"):
            _event(trades=[])

    @pytest.mark.parametrize("field", ["exchange", "market_type", "symbol"])
    def test_empty_identity_fields_rejected(self, field):
        with pytest.raises(ValueError, match=f"{field} must be non-empty"):
            _event(**{field: ""})

    def test_mixed_exchange_batch_rejected_as_adapter_bug(self):
        mixed = [
            _trade(1_000, exchange="bybit"),
            _trade(2_000, exchange="kucoin"),
        ]
        with pytest.raises(ValueError, match="mixed-exchange batch is an adapter bug"):
            _event(trades=mixed)

    def test_mixed_symbol_batch_rejected(self):
        mixed = [
            _trade(1_000, symbol="BTC/USDT"),
            _trade(2_000, symbol="ETH/USDT"),
        ]
        with pytest.raises(ValueError, match="mixed-symbol batch is an adapter bug"):
            _event(trades=mixed)

    def test_mixed_market_type_batch_rejected(self):
        mixed = [
            _trade(1_000, market_type="linear"),
            _trade(2_000, market_type="spot"),
        ]
        with pytest.raises(ValueError, match="market_type"):
            _event(trades=mixed)


class TestTradeReceivedFromTrades:
    def test_from_trades_sorts_unsorted_input(self):
        # Endpoint REST estilo KuCoin: entrega descendente por defecto.
        unsorted = [_trade(3_000), _trade(1_000), _trade(2_000)]
        event = TradeReceived.from_trades(unsorted, exchange="bybit", market_type="linear", symbol="BTC/USDT")
        assert [t.timestamp_ms for t in event.trades] == [1_000, 2_000, 3_000]

    def test_from_trades_accepts_any_sequence(self):
        trades = tuple([_trade(1_000), _trade(2_000)])
        event = TradeReceived.from_trades(trades, exchange="bybit", market_type="linear", symbol="BTC/USDT")
        assert event.count == 2

    def test_from_trades_rejects_mixed_batch(self):
        mixed = [_trade(1_000, symbol="BTC/USDT"), _trade(2_000, symbol="ETH/USDT")]
        with pytest.raises(ValueError):
            TradeReceived.from_trades(mixed, exchange="bybit", market_type="linear", symbol="BTC/USDT")


class TestTradeReceivedProperties:
    def test_window_bounds_and_duration(self):
        # El constructor asume orden ascendente garantizado (contrato del VO);
        # el ordenamiento desde entrada desordenada es responsabilidad de
        # from_trades (cubierto arriba).
        event = _event(trades=[_trade(900), _trade(1_500), _trade(4_000)])
        assert event.count == 3
        assert event.earliest_ms == 900
        assert event.latest_ms == 4_000
        assert event.window_ms == 3_100

    def test_event_id_defaults_are_unique_uuid4(self):
        e1, e2 = _event(), _event()
        assert uuid.UUID(e1.event_id).version == 4
        assert e1.event_id != e2.event_id

    def test_occurred_at_defaults_to_utc_now_and_differs_from_trade_time(self):
        before = datetime.now(tz=timezone.utc)
        event = _event(trades=[_trade(1_000)])  # 1970-01-01T00:00:01Z
        after = datetime.now(tz=timezone.utc)
        assert event.occurred_at.tzinfo is not None
        assert before <= event.occurred_at <= after
        # Wall-clock del evento ≠ timestamp de los trades (contrato explícito).
        assert event.occurred_at.timestamp() * 1000 > event.latest_ms


class TestTradeReceivedSemantics:
    def test_frozen_immutable(self):
        event = _event()
        with pytest.raises(FrozenInstanceError):
            event.exchange = "kucoin"  # type: ignore[misc]

    def test_identity_by_value(self):
        trades = [_trade(1_000, trade_id="a"), _trade(2_000, trade_id="b")]
        e1 = _event(trades=list(trades))
        e2 = _event(trades=list(trades))
        # event_id/occurred_at por defecto difieren → igualdad sólo con metadatos fijos.
        assert e1 != e2

        def _fixed() -> TradeReceived:
            return TradeReceived(
                trades=tuple(trades),
                exchange="bybit",
                market_type="linear",
                symbol="BTC/USDT",
                event_id="fixed",
                occurred_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )

        assert _fixed() == _fixed()

    def test_repr_includes_scope_and_count(self):
        r = repr(_event())
        assert "bybit" in r
        assert "BTC/USDT" in r
        assert "count=2" in r
