import time

import pytest

from shared.contracts.boundaries import BalanceSnapshot


@pytest.fixture(autouse=True)
def _isolated_trade_db(tmp_path, monkeypatch):
    monkeypatch.setenv("TRADE_TRACKER_DB", str(tmp_path / "trade_tracker.db"))


class StaticBalancePort:
    def __init__(self, capital: float):
        self._capital = capital

    def get_balance(self, currency: str = "USDT") -> BalanceSnapshot:
        return BalanceSnapshot(
            currency=currency,
            total=self._capital,
            available_operational=self._capital,
            locked=0.0,
            unrealised_pnl=0.0,
            read_at_ms=int(time.time() * 1000),
            source="test",
        )
