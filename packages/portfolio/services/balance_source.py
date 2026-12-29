"""Último saldo leído del exchange, con vencimiento (ADR-0030). Fail-closed."""

from __future__ import annotations

import time
from collections.abc import Callable

from shared.contracts.boundaries import BalanceSnapshot


class BalanceUnavailableError(RuntimeError):
    """No hay un saldo utilizable."""


class CachedBalanceSource:
    def __init__(
        self,
        fetch: Callable[[], BalanceSnapshot],
        *,
        max_age_ms: int,
        now_ms: Callable[[], int] = lambda: int(time.time() * 1000),
    ) -> None:
        if max_age_ms <= 0:
            raise ValueError("max_age_ms debe ser > 0")
        self._fetch = fetch
        self._max_age_ms = max_age_ms
        self._now_ms = now_ms
        self._snapshot: BalanceSnapshot | None = None

    def refresh(self) -> None:
        self._snapshot = self._fetch()

    def get_balance(self, currency: str = "USD") -> BalanceSnapshot:
        snapshot = self._snapshot
        if snapshot is None:
            raise BalanceUnavailableError("saldo aún no leído")
        if currency != snapshot.currency:
            raise BalanceUnavailableError(f"moneda no disponible: {currency}")
        if not 0 <= snapshot.age_ms(self._now_ms()) <= self._max_age_ms:
            raise BalanceUnavailableError("saldo vencido")
        return snapshot
