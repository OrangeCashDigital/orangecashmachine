# -*- coding: utf-8 -*-
"""
tests/trading/test_market_readiness_gate.py
===========================================

B-MD-004 / ADR-0028 §3.6 D4: consumo de ``MarketDataViewPort`` (C1) en el
OMS antes de enviar una orden. Fail-closed cuando la vista reporta que el
libro no está listo; opcional en papel (sin stream de mercado que certificar).
"""

from unittest.mock import MagicMock

import pytest
from portfolio.services.portfolio_service import PortfolioService
from trading.application.oms import OMS
from trading.ports.outbound.transport import OrderResult
from trading.risk.manager import RiskManager

from shared.contracts.boundaries import MarketDataViewPort


class _Signal:
    symbol = "BTC/USDT"
    direction = "buy"
    price = 50_000.0


@pytest.fixture
def _deps():
    risk = MagicMock(spec=RiskManager)
    risk.evaluate.return_value = MagicMock(rejected=False, size_pct=0.1)
    executor = MagicMock()
    executor.execute.return_value = OrderResult(accepted=True)
    portfolio = MagicMock(spec=PortfolioService)
    return risk, executor, portfolio


def test_market_data_view_port_is_runtime_checkable() -> None:
    assert isinstance(MagicMock(spec=MarketDataViewPort), MarketDataViewPort)


def test_submit_blocks_when_market_not_ready(_deps) -> None:
    risk, executor, portfolio = _deps
    view = MagicMock(spec=MarketDataViewPort)
    view.is_ready.return_value = False
    oms = OMS(
        risk_manager=risk,
        executor=executor,
        portfolio=portfolio,
        exchange="bybit",
        market_data_view=view,
    )

    assert oms.submit(_Signal()) is None
    executor.execute.assert_not_called()
    kwargs = view.is_ready.call_args.kwargs
    assert kwargs["exchange"] == "bybit"
    assert kwargs["symbol"] == "BTC/USDT"
    assert isinstance(kwargs["now_ms"], int)


def test_submit_proceeds_when_market_ready(_deps) -> None:
    risk, executor, portfolio = _deps
    view = MagicMock(spec=MarketDataViewPort)
    view.is_ready.return_value = True
    oms = OMS(
        risk_manager=risk,
        executor=executor,
        portfolio=portfolio,
        exchange="bybit",
        market_data_view=view,
    )

    assert oms.submit(_Signal()) is not None
    executor.execute.assert_called_once()
    view.is_ready.assert_called_once()


def test_submit_without_view_preserves_paper_behaviour(_deps) -> None:
    risk, executor, portfolio = _deps
    oms = OMS(
        risk_manager=risk,
        executor=executor,
        portfolio=portfolio,
        exchange="bybit",
    )

    assert oms.submit(_Signal()) is not None
    executor.execute.assert_called_once()
