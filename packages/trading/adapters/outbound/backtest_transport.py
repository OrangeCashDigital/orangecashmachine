# -*- coding: utf-8 -*-
"""
trading/adapters/outbound/backtest_transport.py
=============================================

BacktestTransport: implementación simulada (sin I/O) para backtesting.
"""

from __future__ import annotations

from typing import Dict, List

from trading.ports.outbound.transport import ExchangeOrderStatus, OrderState


class BacktestTransport:
    """Transporte simulado determinista para backtesting."""

    def __init__(self, fill_price: float, fees_pct: float = 0.0, slippage_pct: float = 0.0) -> None:
        self._fill_price = fill_price
        self._fees_pct = fees_pct
        self._slippage_pct = slippage_pct
        self._orders: Dict[str, OrderState] = {}

    def submit(
        self,
        symbol: str,
        side: str,
        qty: float,
        *,
        client_order_id: str,
    ) -> OrderState:
        # Aplicar slippage al precio
        slippage_factor = 1.0 + (self._slippage_pct if side == "buy" else -self._slippage_pct)
        effective_price = self._fill_price * slippage_factor
        
        # Calcular fees sobre el valor total ejecutado
        fees = qty * effective_price * self._fees_pct
        state = OrderState(
            order_id=client_order_id,
            status=ExchangeOrderStatus.FILLED,
            filled_qty=qty,
            fill_price=effective_price,
            fees=fees,
        )
        self._orders[client_order_id] = state
        return state

    def fetch_state(self, exchange_order_id: str) -> OrderState:
        return self._orders.get(
            exchange_order_id,
            OrderState(order_id=exchange_order_id, status=ExchangeOrderStatus.ERROR, error="Not found"),
        )

    def cancel(self, symbol: str, exchange_order_id: str) -> OrderState:
        if exchange_order_id in self._orders and self._orders[exchange_order_id].status != ExchangeOrderStatus.FILLED:
            self._orders[exchange_order_id] = OrderState(
                order_id=exchange_order_id, status=ExchangeOrderStatus.CANCELLED
            )
            return self._orders[exchange_order_id]

        return OrderState(
            order_id=exchange_order_id,
            status=ExchangeOrderStatus.ERROR,
            error="Cannot cancel filled order",
        )

    def fetch_open_orders(self) -> List[OrderState]:
        return [o for o in self._orders.values() if o.status == ExchangeOrderStatus.SUBMITTED]

    def close(self) -> None:
        return None

    def __repr__(self) -> str:
        return (
            f"BacktestTransport(fill_price={self._fill_price}, "
            f"fees_pct={self._fees_pct}, "
            f"slippage_pct={self._slippage_pct})"
        )
