import pytest


@pytest.fixture(autouse=True)
def _isolated_trade_db(tmp_path, monkeypatch):
    monkeypatch.setenv("TRADE_TRACKER_DB", str(tmp_path / "trade_tracker.db"))


# `StaticBalancePort` ELIMINADO (auditoría 2027-01-01): cero consumidores
# (grep global). Los tests que necesitan balance fijo usan sus propios fakes
# (p.ej. `_StaticBalancePort` en test_f2_risk_exposure.py, `FakeBalancePort`
# en tests/trading/_fakes.py).
