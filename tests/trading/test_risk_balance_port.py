from types import SimpleNamespace

from portfolio.services.balance_source import CachedBalanceSource
from trading.domain.risk.models import OrderLimits, PositionConfig, RiskConfig
from trading.risk.manager import RiskManager

from shared.contracts.boundaries import BalanceSnapshot

_SIGNAL = SimpleNamespace(direction="buy", confidence=0.9, is_actionable=True, symbol="BTC/USDT")


def _source() -> CachedBalanceSource:
    snap = BalanceSnapshot("USD", 1000.0, 1000.0, 0.0, 0.0, 1_000, "bybit")
    return CachedBalanceSource(lambda: snap, max_age_ms=500, now_ms=lambda: 1_000)


def _risk(source: CachedBalanceSource) -> RiskManager:
    cfg = RiskConfig(
        position=PositionConfig(max_position_pct=0.1, max_open_positions=1),
        order=OrderLimits(min_order_usd=1.0, max_order_usd=50.0),
    )
    return RiskManager(config=cfg, capital_usd=10_000.0, balance_port=source)


def test_sizing_usa_el_saldo_del_exchange() -> None:
    source = _source()
    source.refresh()
    decision = _risk(source).evaluate(_SIGNAL)
    assert decision.approved
    assert decision.size_pct == 0.05


def test_sin_saldo_rechaza() -> None:
    decision = _risk(_source()).evaluate(_SIGNAL)
    assert not decision.approved
    assert decision.reason.startswith("balance_unavailable")
