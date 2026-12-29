import asyncio
from unittest.mock import AsyncMock

import pytest
from market_data.adapters.outbound.exchange.ccxt_adapter import CCXTAdapter, ExchangeAdapterError

ACCOUNT = {
    "accountType": "UNIFIED",
    "totalWalletBalance": "100",
    "totalAvailableBalance": "80",
    "totalInitialMargin": "21",
    "totalPerpUPL": "1",
}


def _fetch(account):
    client = AsyncMock()
    client.fetch_balance.return_value = {"free": {"USDT": 999}, "info": {"result": {"list": [account]}}}
    adapter = CCXTAdapter(exchange_id="bybit")
    adapter._get_client = AsyncMock(return_value=client)
    return asyncio.run(adapter.fetch_balance())


def test_uses_total_available_balance_not_free():
    snap = _fetch(ACCOUNT)
    assert (snap.currency, snap.total, snap.available_operational, snap.locked) == ("USD", 100, 80, 21)


@pytest.mark.parametrize("value", [None, "", "nan"])
def test_fails_closed_on_bad_available_balance(value):
    with pytest.raises(ExchangeAdapterError):
        _fetch({**ACCOUNT, "totalAvailableBalance": value})
