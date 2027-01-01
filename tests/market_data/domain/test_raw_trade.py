# -*- coding: utf-8 -*-
"""
tests/market_data/domain/test_raw_trade.py
===========================================

Tests de RawTrade / TradeSide / TradeSource — VO atómico de microestructura.

Invariantes verificadas (fail-fast en construcción):
- exchange, market_type, symbol, trade_id no vacíos;
- timestamp_ms > 0, price > 0, amount > 0;
- source debe ser instancia de TradeSource (declaración explícita obligatoria);
- TradeSide.from_raw es fail-soft (None/""/desconocido → UNKNOWN, nunca lanza);
- identidad por valor (VO), inmutabilidad (frozen) y propiedades derivadas
  (cost, timestamp_utc, is_buy/is_sell).

Dominio puro: sin infraestructura, sin reloj, sin aleatoriedad.
"""

from __future__ import annotations

import json
from dataclasses import FrozenInstanceError
from datetime import datetime, timezone
from decimal import Decimal

import pytest
from market_data.domain.value_objects.raw_trade import RawTrade, TradeSide, TradeSource


def _trade(
    trade_id: str = "t-001",
    timestamp_ms: int = 1_700_000_000_000,
    price: Decimal = Decimal("100.5"),
    amount: Decimal = Decimal("1.5"),
    side: TradeSide = TradeSide.BUY,
    exchange: str = "bybit",
    market_type: str = "linear",
    symbol: str = "BTC/USDT",
    source: TradeSource = TradeSource.WS,
) -> RawTrade:
    return RawTrade(
        exchange=exchange,
        market_type=market_type,
        symbol=symbol,
        trade_id=trade_id,
        timestamp_ms=timestamp_ms,
        price=price,
        amount=amount,
        side=side,
        source=source,
    )


class TestTradeSideFromRaw:
    """TradeSide.from_raw — fail-soft: un lado desconocido es información válida."""

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("buy", TradeSide.BUY),
            ("BUY", TradeSide.BUY),
            ("  sell  ", TradeSide.SELL),
            ("Sell", TradeSide.SELL),
            ("", TradeSide.UNKNOWN),
            (None, TradeSide.UNKNOWN),
            ("hold", TradeSide.UNKNOWN),
            ("bid", TradeSide.UNKNOWN),
        ],
    )
    def test_from_raw_parses_or_falls_back_to_unknown(self, raw, expected):
        assert TradeSide.from_raw(raw) is expected

    def test_side_is_str_serializable(self):
        # Herencia de str: serialización JSON directa sin encoder custom.
        assert TradeSide.BUY == "buy"
        assert json.dumps(TradeSide.SELL) == '"sell"'


class TestTradeSource:
    def test_values_are_canonical_wire_strings(self):
        assert TradeSource.WS.value == "ws"
        assert TradeSource.REST_BACKFILL.value == "rest_backfill"
        assert TradeSource.REST_RECOVERY.value == "rest_recovery"
        assert TradeSource.REPLAY.value == "replay"


class TestRawTradeInvariants:
    """Fail-fast en construcción — ningún trade inválido debe existir."""

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("exchange", ""),
            ("market_type", ""),
            ("symbol", ""),
            ("trade_id", ""),
        ],
    )
    def test_empty_identity_fields_rejected(self, field, value):
        with pytest.raises(ValueError, match=f"RawTrade.{field} must be non-empty"):
            _trade(**{field: value})

    @pytest.mark.parametrize("timestamp_ms", [0, -1])
    def test_non_positive_timestamp_rejected(self, timestamp_ms):
        with pytest.raises(ValueError, match="timestamp_ms must be > 0"):
            _trade(timestamp_ms=timestamp_ms)

    @pytest.mark.parametrize("price", [Decimal("0"), Decimal("-1.5")])
    def test_non_positive_price_rejected(self, price):
        with pytest.raises(ValueError, match="price must be > 0"):
            _trade(price=price)

    @pytest.mark.parametrize("amount", [Decimal("0"), Decimal("-0.1")])
    def test_non_positive_amount_rejected(self, amount):
        with pytest.raises(ValueError, match="amount must be > 0"):
            _trade(amount=amount)

    def test_source_must_be_trade_source_instance(self):
        # Un string "ws" NO es declaración explícita de provenance — se rechaza.
        with pytest.raises(ValueError, match="source must be TradeSource"):
            _trade(source="ws")  # type: ignore[arg-type]

    @pytest.mark.parametrize("source", list(TradeSource))
    def test_all_trade_sources_accepted(self, source):
        assert _trade(source=source).source is source


class TestRawTradeDerivedProperties:
    def test_cost_is_price_times_amount_in_decimal(self):
        t = _trade(price=Decimal("100.5"), amount=Decimal("1.5"))
        assert t.cost == Decimal("150.75")
        assert isinstance(t.cost, Decimal)

    def test_timestamp_utc_is_utc_aware_and_matches_epoch(self):
        ts_ms = 1_700_000_000_000
        t = _trade(timestamp_ms=ts_ms)
        assert t.timestamp_utc == datetime.fromtimestamp(ts_ms / 1_000.0, tz=timezone.utc)
        assert t.timestamp_utc.tzinfo is not None

    def test_is_buy_and_is_sell_are_mutually_exclusive_shortcuts(self):
        assert _trade(side=TradeSide.BUY).is_buy is True
        assert _trade(side=TradeSide.BUY).is_sell is False
        assert _trade(side=TradeSide.SELL).is_sell is True
        assert _trade(side=TradeSide.SELL).is_buy is False

    def test_unknown_side_is_neither_buy_nor_sell(self):
        t = _trade(side=TradeSide.UNKNOWN)
        assert t.is_buy is False
        assert t.is_sell is False


class TestRawTradeValueObjectSemantics:
    def test_frozen_immutable(self):
        t = _trade()
        with pytest.raises(FrozenInstanceError):
            t.price = Decimal("1")  # type: ignore[misc]

    def test_identity_by_value(self):
        # VO: identidad estructural — dos construcciones iguales son iguales.
        assert _trade(trade_id="t-9") == _trade(trade_id="t-9")
        assert _trade(trade_id="t-9") != _trade(trade_id="t-10")

    def test_repr_includes_identity_fields(self):
        r = repr(_trade(trade_id="t-42", symbol="ETH/USDT"))
        assert "t-42" in r
        assert "ETH/USDT" in r
        assert "bybit" in r
