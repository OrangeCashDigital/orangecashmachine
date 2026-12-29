import pytest
from portfolio.services.balance_source import BalanceUnavailableError, CachedBalanceSource

from shared.contracts.boundaries import BalanceSnapshot


def test_rechaza_edad_negativa() -> None:
    snap = BalanceSnapshot("USD", 1000.0, 1000.0, 0.0, 0.0, 2_000, "bybit")
    source = CachedBalanceSource(lambda: snap, max_age_ms=500, now_ms=lambda: 1_000)
    source.refresh()
    with pytest.raises(BalanceUnavailableError):
        source.get_balance()
