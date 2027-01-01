# -*- coding: utf-8 -*-
"""
tests/market_data/domain/test_trade_series.py
==============================================

Tests de TradeSeries — agregado inmutable de microestructura de mercado.

Invariantes verificadas (fail-fast en construcción):
- exchange/market_type/symbol no vacíos; trades no vacíos;
- cohesión de lote (mismo exchange/market_type/symbol);
- orden ascendente por timestamp_ms (empates permitidos; violación ⇒ bug del
  adaptador, el mensaje remite a from_unsorted()).

Comportamiento de dominio cubierto:
- factories from_unsorted (REST sin garantía de orden) y from_event
  (TradeReceived ya ordenado — no re-ordena);
- estadísticas: total_volume/total_cost (Decimal), VWAP, OHLC,
  buy/sell_volume y Order Flow Imbalance (Cont et al. 2014) acotado en
  [-1, +1]; trades UNKNOWN cuentan en el denominador pero no en el
  numerador (conservador por diseño);
- ventanas: slice_ms cerrado en ambos extremos (teselado sin gaps ni
  solapes), filter_side (UNKNOWN es un side válido);
- inmutabilidad: operaciones devuelven nuevas instancias.

Dominio puro: sin infraestructura, sin reloj, sin aleatoriedad.
"""

from __future__ import annotations

from dataclasses import FrozenInstanceError, dataclass
from decimal import Decimal

import pytest
from market_data.domain.events.trade_events import TradeReceived
from market_data.domain.value_objects.raw_trade import RawTrade, TradeSide, TradeSource
from market_data.domain.value_objects.trade_series import TradeSeries

EXCHANGE = "bybit"
MARKET_TYPE = "linear"
SYMBOL = "BTC/USDT"


def _trade(
    timestamp_ms: int,
    price: str = "100.0",
    amount: str = "1.0",
    side: TradeSide = TradeSide.BUY,
    trade_id: str = "t",
    exchange: str = EXCHANGE,
    market_type: str = MARKET_TYPE,
    symbol: str = SYMBOL,
) -> RawTrade:
    return RawTrade(
        exchange=exchange,
        market_type=market_type,
        symbol=symbol,
        trade_id=trade_id,
        timestamp_ms=timestamp_ms,
        price=Decimal(price),
        amount=Decimal(amount),
        side=side,
        source=TradeSource.WS,
    )


def _series(trades: list[RawTrade]) -> TradeSeries:
    return TradeSeries(exchange=EXCHANGE, market_type=MARKET_TYPE, symbol=SYMBOL, trades=tuple(trades))


@dataclass(frozen=True)
class _ZeroVolumeTrade:
    """Trade con amount=0 — rama defensiva de VWAP/imbalance.

    RawTrade rechaza amount<=0 (invariante de VO), por lo que la guarda
    aritmética `vol == 0 → Decimal(0)` de TradeSeries es inalcanzable con
    trades reales. Se fija aquí con un fake estructural (TradeSeries sólo
    lee atributos) para que la defensa no se elimine por "imposible".
    """

    exchange: str = EXCHANGE
    market_type: str = MARKET_TYPE
    symbol: str = SYMBOL
    timestamp_ms: int = 1_000
    price: Decimal = Decimal("100.0")
    amount: Decimal = Decimal("0")
    cost: Decimal = Decimal("0")
    side: TradeSide = TradeSide.UNKNOWN


class TestTradeSeriesInvariants:
    def test_single_trade_is_valid(self):
        s = _series([_trade(1_000)])
        assert s.trade_count == 1

    @pytest.mark.parametrize("field", ["exchange", "market_type", "symbol"])
    def test_empty_identity_fields_rejected(self, field):
        kwargs = {"exchange": EXCHANGE, "market_type": MARKET_TYPE, "symbol": SYMBOL, "trades": (_trade(1_000),)}
        kwargs[field] = ""
        with pytest.raises(ValueError, match=f"TradeSeries.{field} must be non-empty"):
            TradeSeries(**kwargs)

    def test_empty_trades_rejected(self):
        with pytest.raises(ValueError, match="at least one trade"):
            TradeSeries(exchange=EXCHANGE, market_type=MARKET_TYPE, symbol=SYMBOL, trades=())

    def test_mixed_exchange_breaks_cohesion(self):
        with pytest.raises(ValueError, match="trade.exchange"):
            _series([_trade(1_000), _trade(2_000, exchange="kucoin")])

    def test_mixed_symbol_breaks_cohesion(self):
        with pytest.raises(ValueError, match="trade.symbol"):
            _series([_trade(1_000), _trade(2_000, symbol="ETH/USDT")])

    def test_mixed_market_type_breaks_cohesion(self):
        with pytest.raises(ValueError, match="trade.market_type"):
            _series([_trade(1_000), _trade(2_000, market_type="spot")])

    def test_unsorted_trades_rejected_with_remediation_hint(self):
        with pytest.raises(ValueError, match="from_unsorted"):
            _series([_trade(3_000), _trade(1_000)])

    def test_equal_timestamps_are_allowed(self):
        # El contrato es no-estricto: trades[ i ].ts <= trades[ i+1 ].ts.
        s = _series([_trade(1_000), _trade(1_000), _trade(2_000)])
        assert s.trade_count == 3


class TestTradeSeriesFactories:
    def test_from_unsorted_sorts_by_timestamp(self):
        s = TradeSeries.from_unsorted(
            [_trade(3_000), _trade(1_000), _trade(2_000)],
            exchange=EXCHANGE,
            market_type=MARKET_TYPE,
            symbol=SYMBOL,
        )
        assert [t.timestamp_ms for t in s] == [1_000, 2_000, 3_000]

    def test_from_event_uses_event_scope_and_preserves_order(self):
        event = TradeReceived.from_trades(
            [_trade(2_000), _trade(1_000)],
            exchange=EXCHANGE,
            market_type=MARKET_TYPE,
            symbol=SYMBOL,
        )
        s = TradeSeries.from_event(event)
        assert (s.exchange, s.market_type, s.symbol) == (EXCHANGE, MARKET_TYPE, SYMBOL)
        assert [t.timestamp_ms for t in s] == [1_000, 2_000]


class TestTradeSeriesContainerProtocol:
    def test_len_iter_getitem(self):
        trades = [_trade(1_000), _trade(2_000), _trade(3_000)]
        s = _series(trades)
        assert len(s) == 3
        assert list(s) == trades
        assert s[0] is trades[0]
        assert s[-1] is trades[2]


class TestTradeSeriesTemporalBounds:
    def test_start_end_duration(self):
        s = _series([_trade(1_500), _trade(4_500)])
        assert s.start_ms == 1_500
        assert s.end_ms == 4_500
        assert s.duration_ms == 3_000

    def test_single_trade_window_is_zero(self):
        s = _series([_trade(1_000)])
        assert s.duration_ms == 0


class TestTradeSeriesStatistics:
    def test_total_volume_and_cost_are_decimal_sums(self):
        s = _series([_trade(1_000, price="100.5", amount="2"), _trade(2_000, price="50.25", amount="4")])
        assert s.total_volume == Decimal("6")
        assert s.total_cost == Decimal("402.0")  # 201.0 + 201.0
        assert isinstance(s.total_volume, Decimal)

    def test_vwap_is_cost_weighted_not_simple_average(self):
        # 1 unidad a 100 + 3 unidades a 200 → VWAP=175, media simple=150.
        s = _series([_trade(1_000, price="100", amount="1"), _trade(2_000, price="200", amount="3")])
        assert s.vwap == Decimal("175")

    def test_vwap_zero_volume_guard_returns_decimal_zero(self):
        s = TradeSeries(exchange=EXCHANGE, market_type=MARKET_TYPE, symbol=SYMBOL, trades=(_ZeroVolumeTrade(),))
        assert s.vwap == Decimal(0)
        assert s.buy_sell_imbalance == Decimal(0)

    def test_ohlc_follows_chronological_order_not_price_order(self):
        s = _series(
            [
                _trade(1_000, price="100"),
                _trade(2_000, price="300"),
                _trade(3_000, price="200"),
                _trade(4_000, price="50"),
            ]
        )
        assert s.open_price == Decimal("100")
        assert s.close_price == Decimal("50")
        assert s.high_price == Decimal("300")
        assert s.low_price == Decimal("50")

    def test_buy_sell_volume_split_by_aggressor_side(self):
        s = _series(
            [
                _trade(1_000, amount="2", side=TradeSide.BUY),
                _trade(2_000, amount="1", side=TradeSide.SELL),
            ]
        )
        assert s.buy_volume == Decimal("2")
        assert s.sell_volume == Decimal("1")

    def test_imbalance_extremes(self):
        all_buy = _series([_trade(1_000, amount="5", side=TradeSide.BUY)])
        all_sell = _series([_trade(1_000, amount="5", side=TradeSide.SELL)])
        assert all_buy.buy_sell_imbalance == Decimal(1)
        assert all_sell.buy_sell_imbalance == Decimal(-1)

    def test_imbalance_is_bounded_in_unit_interval(self):
        s = _series(
            [
                _trade(1_000, amount="3", side=TradeSide.BUY),
                _trade(2_000, amount="1", side=TradeSide.SELL),
            ]
        )
        assert s.buy_sell_imbalance == Decimal("0.5")  # (3-1)/4

    def test_unknown_side_counts_in_denominator_but_not_numerator(self):
        # Conservador por diseño (Cont et al. 2014): UNKNOWN no es presión.
        s = _series(
            [
                _trade(1_000, amount="1", side=TradeSide.BUY),
                _trade(2_000, amount="1", side=TradeSide.UNKNOWN),
            ]
        )
        assert s.buy_volume == Decimal("1")
        assert s.sell_volume == Decimal(0)
        assert s.total_volume == Decimal("2")
        assert s.buy_sell_imbalance == Decimal("0.5")  # (1-0)/2, no (1-0)/1


class TestTradeSeriesSliceMs:
    def _s(self) -> TradeSeries:
        return _series([_trade(1_000), _trade(2_000), _trade(3_000), _trade(4_000)])

    def test_range_is_inclusive_on_both_ends(self):
        s = self._s().slice_ms(2_000, 3_000)
        assert [t.timestamp_ms for t in s] == [2_000, 3_000]

    def test_adjacent_windows_tile_without_gaps_or_overlaps(self):
        s = self._s()
        left = s.slice_ms(1_000, 1_999)
        right = s.slice_ms(2_000, 4_000)
        assert [t.timestamp_ms for t in left] == [1_000]
        assert [t.timestamp_ms for t in right] == [2_000, 3_000, 4_000]

    def test_inverted_range_rejected(self):
        with pytest.raises(ValueError, match="start_ms"):
            self._s().slice_ms(3_000, 2_000)

    def test_empty_range_rejected(self):
        with pytest.raises(ValueError, match="empty series"):
            self._s().slice_ms(10_000, 20_000)

    def test_slice_returns_new_series_preserving_scope_and_order(self):
        original = self._s()
        sliced = original.slice_ms(2_000, 3_000)
        assert sliced is not original
        assert (sliced.exchange, sliced.market_type, sliced.symbol) == (EXCHANGE, MARKET_TYPE, SYMBOL)
        assert original.trade_count == 4  # original intacta


class TestTradeSeriesFilterSide:
    def test_filter_buy_and_sell(self):
        s = _series(
            [
                _trade(1_000, side=TradeSide.BUY),
                _trade(2_000, side=TradeSide.SELL),
                _trade(3_000, side=TradeSide.BUY),
            ]
        )
        buys = s.filter_side(TradeSide.BUY)
        sells = s.filter_side(TradeSide.SELL)
        assert [t.timestamp_ms for t in buys] == [1_000, 3_000]
        assert [t.timestamp_ms for t in sells] == [2_000]

    def test_unknown_is_a_valid_side_filter(self):
        s = _series([_trade(1_000, side=TradeSide.UNKNOWN)])
        assert s.filter_side(TradeSide.UNKNOWN).trade_count == 1

    def test_empty_filter_result_rejected(self):
        s = _series([_trade(1_000, side=TradeSide.BUY)])
        with pytest.raises(ValueError, match="no trades with side"):
            s.filter_side(TradeSide.SELL)

    def test_filter_does_not_mutate_original(self):
        original = _series([_trade(1_000, side=TradeSide.BUY), _trade(2_000, side=TradeSide.SELL)])
        filtered = original.filter_side(TradeSide.BUY)
        assert original.trade_count == 2
        assert filtered.trade_count == 1


class TestTradeSeriesSemantics:
    def test_frozen_immutable(self):
        s = _series([_trade(1_000)])
        with pytest.raises(FrozenInstanceError):
            s.symbol = "ETH/USDT"  # type: ignore[misc]

    def test_repr_includes_scope_count_and_vwap(self):
        s = _series([_trade(1_000, price="100", amount="1"), _trade(4_000, price="300", amount="1")])
        r = repr(s)
        assert EXCHANGE in r
        assert SYMBOL in r
        assert "trades=2" in r
        assert "window_ms=3000" in r
        assert "vwap=200" in r  # (100+300)/2 ponderado = 200
