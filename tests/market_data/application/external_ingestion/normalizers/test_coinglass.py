# -*- coding: utf-8 -*-
import pytest
from market_data.application.external_ingestion.normalizers.coinglass import (
    _canonical_symbol,
    normalize_coinglass,
)


def test_canonical_symbol_formatting():
    assert _canonical_symbol("BTC-USDT-PERP") == "BTC/USDT"
    assert _canonical_symbol("ETH-USDT") == "ETH/USDT"
    assert _canonical_symbol("SOL") == "SOL"


def test_normalize_funding_happy_path():
    payload = [{"symbol": "BTC-USDT-PERP", "fundingRate": 0.0001, "updateTime": 1600000000000}]
    events = normalize_coinglass("funding_rate", payload)
    assert len(events) == 1
    assert events[0].symbol == "BTC/USDT"
    assert events[0].value == "0.0001"
    assert events[0].timestamp_ms == 1600000000000


def test_normalize_funding_missing_update_time_uses_created_time():
    payload = [{"symbol": "BTC-USDT-PERP", "fundingRate": 0.0001, "createdTime": 1600000000000}]
    events = normalize_coinglass("funding_rate", payload)
    assert events[0].timestamp_ms == 1600000000000


def test_normalize_funding_missing_keys_raises_keyerror():
    payload = [{"symbol": "BTC-USDT-PERP"}]  # missing fundingRate
    with pytest.raises(KeyError, match="fundingRate"):
        normalize_coinglass("funding_rate", payload)


def test_normalize_open_interest_happy_path():
    payload = [{"symbol": "ETH-USDT-PERP", "openInterest": 5000.5, "updateTime": 1600000000000}]
    events = normalize_coinglass("open_interest", payload)
    assert len(events) == 1
    assert events[0].symbol == "ETH/USDT"
    assert events[0].value == "5000.5"


def test_normalize_unsupported_metric_raises_valueerror():
    with pytest.raises(ValueError, match="no soportada"):
        normalize_coinglass("unknown_metric", [])
