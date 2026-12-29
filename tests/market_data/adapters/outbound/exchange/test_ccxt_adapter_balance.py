import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest
from market_data.adapters.outbound.exchange.ccxt_adapter import CCXTAdapter, ExchangeAdapterError, RetryExhaustedError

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


def test_timestamp_is_from_successful_attempt(monkeypatch):
    now = [1.0]
    monkeypatch.setattr("time.time", lambda: now[0])
    ok = {"info": {"result": {"list": [ACCOUNT]}}}

    async def fetch(_params):
        if now[0] == 1.0:
            now[0] = 9.0
            raise asyncio.TimeoutError
        return ok

    async def retry_twice(fn):
        try:
            return await fn()
        except asyncio.TimeoutError:
            return await fn()

    client = AsyncMock()
    client.fetch_balance.side_effect = fetch
    adapter = CCXTAdapter(exchange_id="bybit")
    adapter._get_client = AsyncMock(return_value=client)
    adapter._resilience.retry_call = retry_twice
    assert asyncio.run(adapter.fetch_balance()).read_at_ms == 9000


def test_exhausted_rate_limit_feeds_throttle():
    error = RetryExhaustedError.__new__(RetryExhaustedError)
    error.error_type = "rate_limit"
    adapter = CCXTAdapter(exchange_id="bybit")
    adapter._get_client = AsyncMock()
    adapter._resilience.retry_call = AsyncMock(side_effect=error)
    adapter._throttle = MagicMock()
    with pytest.raises(ExchangeAdapterError):
        asyncio.run(adapter.fetch_balance())
    adapter._throttle.record_rate_limit_hit.assert_called_once()
