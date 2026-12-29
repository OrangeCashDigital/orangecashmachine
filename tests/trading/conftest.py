import pytest


@pytest.fixture(autouse=True)
def _isolated_trade_db(tmp_path, monkeypatch):
    monkeypatch.setenv("TRADE_TRACKER_DB", str(tmp_path / "trade_tracker.db"))
