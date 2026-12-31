"""Fakes compartidos para tests de trading.

Extraído tras ADR-0030 (BalancePort): RiskManager es fail-closed si no
recibe port. Los tests que no ejercitan el balance real necesitan un
port trivial para pasar ese gate y llegar al OMS.
"""

from __future__ import annotations

import time

from shared.contracts.boundaries import BalanceSnapshot


class FakeBalancePort:
    """BalancePort trivial: siempre devuelve `available` como capital."""

    def __init__(self, available: float = 10_000.0) -> None:
        self._available = available

    def get_balance(self, currency: str = "USDT") -> BalanceSnapshot:
        return BalanceSnapshot(
            currency=currency,
            total=self._available,
            available_operational=self._available,
            locked=0.0,
            unrealised_pnl=0.0,
            read_at_ms=int(time.time() * 1000),
            source="test",
        )
