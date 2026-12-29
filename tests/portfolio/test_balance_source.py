import pytest
from portfolio.services.balance_source import BalanceUnavailableError, CachedBalanceSource

from shared.contracts.boundaries import BalanceSnapshot

SNAPSHOT = BalanceSnapshot("USD", 100, 80, 20, 0, read_at_ms=1000)


def _source(now):
    return CachedBalanceSource(lambda: SNAPSHOT, max_age_ms=500, now_ms=lambda: now)


def test_fails_before_first_refresh():
    with pytest.raises(BalanceUnavailableError):
        _source(1000).get_balance()


def test_returns_fresh_snapshot():
    source = _source(1500)
    source.refresh()
    assert source.get_balance() is SNAPSHOT


@pytest.mark.parametrize(("now", "currency"), [(1501, "USD"), (1000, "USDT")])
def test_fails_closed_when_stale_or_wrong_currency(now, currency):
    source = _source(now)
    source.refresh()
    with pytest.raises(BalanceUnavailableError):
        source.get_balance(currency)
