"""
Tests for F-DPL-02: Freshness adapter for HTTP endpoints.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import pytest
from market_data.adapters.inbound.http.freshness_adapter import FreshnessAdapter
from market_data.application.use_cases.freshness_checker import (
    FreshnessChecker,
    FreshnessThresholds,
)


class MockStorage:
    """Mock storage for testing."""
    
    def __init__(self, last_timestamp=None):
        self._last_timestamp = last_timestamp
    
    def get_last_timestamp(self, symbol: str, timeframe: str):
        return self._last_timestamp


class MockStorageFactory:
    """Mock storage factory for testing."""
    
    def __init__(self, storage):
        self._storage = storage
    
    def get_storage(self, exchange: str, market_type: str):
        return self._storage


class TestFreshnessAdapter:
    """Test suite for freshness adapter."""

    def test_silver_freshness_healthy(self) -> None:
        """Test that fresh Silver data is reported as healthy."""
        checker = FreshnessChecker()
        recent_time = datetime.now(timezone.utc) - timedelta(seconds=60)
        
        mock_storage = MockStorage(last_timestamp=recent_time)
        mock_factory = MockStorageFactory(mock_storage)
        
        adapter = FreshnessAdapter(checker, mock_factory)
        
        status = adapter.get_silver_freshness("bybit", "BTC/USDT")
        
        assert status.layer == "silver"
        assert status.status == "healthy"

    def test_silver_freshness_stale(self) -> None:
        """Test that stale Silver data is reported as stale."""
        checker = FreshnessChecker()
        old_time = datetime.now(timezone.utc) - timedelta(seconds=600)
        
        mock_storage = MockStorage(last_timestamp=old_time)
        mock_factory = MockStorageFactory(mock_storage)
        
        adapter = FreshnessAdapter(checker, mock_factory)
        
        status = adapter.get_silver_freshness("bybit", "BTC/USDT")
        
        assert status.layer == "silver"
        assert status.status == "stale"

    def test_silver_freshness_missing(self) -> None:
        """Test that missing Silver data is reported as missing."""
        checker = FreshnessChecker()
        
        mock_storage = MockStorage(last_timestamp=None)
        mock_factory = MockStorageFactory(mock_storage)
        
        adapter = FreshnessAdapter(checker, mock_factory)
        
        status = adapter.get_silver_freshness("bybit", "BTC/USDT")
        
        assert status.layer == "silver"
        assert status.status == "missing"

    def test_gold_freshness_healthy(self) -> None:
        """Test that fresh Gold data is reported as healthy."""
        checker = FreshnessChecker()
        recent_time = datetime.now(timezone.utc) - timedelta(seconds=120)
        
        mock_storage = MockStorage(last_timestamp=recent_time)
        mock_factory = MockStorageFactory(mock_storage)
        
        adapter = FreshnessAdapter(checker, mock_factory)
        
        status = adapter.get_gold_freshness("bybit", "BTC/USDT")
        
        assert status.layer == "gold"
        assert status.status == "healthy"

    def test_gold_freshness_stale(self) -> None:
        """Test that stale Gold data is reported as stale."""
        checker = FreshnessChecker()
        old_time = datetime.now(timezone.utc) - timedelta(seconds=1200)
        
        mock_storage = MockStorage(last_timestamp=old_time)
        mock_factory = MockStorageFactory(mock_storage)
        
        adapter = FreshnessAdapter(checker, mock_factory)
        
        status = adapter.get_gold_freshness("bybit", "BTC/USDT")
        
        assert status.layer == "gold"
        assert status.status == "stale"

    def test_gold_freshness_missing(self) -> None:
        """Test that missing Gold data is reported as missing."""
        checker = FreshnessChecker()
        
        mock_storage = MockStorage(last_timestamp=None)
        mock_factory = MockStorageFactory(mock_storage)
        
        adapter = FreshnessAdapter(checker, mock_factory)
        
        status = adapter.get_gold_freshness("bybit", "BTC/USDT")
        
        assert status.layer == "gold"
        assert status.status == "missing"

    def test_readiness_status_healthy(self) -> None:
        """Test that readiness status is ready when Silver is healthy."""
        checker = FreshnessChecker()
        recent_time = datetime.now(timezone.utc) - timedelta(seconds=60)
        
        mock_storage = MockStorage(last_timestamp=recent_time)
        mock_factory = MockStorageFactory(mock_storage)
        
        adapter = FreshnessAdapter(checker, mock_factory)
        
        readiness = adapter.get_readiness_status()
        
        assert readiness["ready"] is True
        assert readiness["silver"]["status"] == "healthy"

    def test_readiness_status_not_ready(self) -> None:
        """Test that readiness status is not ready when Silver is stale."""
        checker = FreshnessChecker()
        old_time = datetime.now(timezone.utc) - timedelta(seconds=600)
        
        mock_storage = MockStorage(last_timestamp=old_time)
        mock_factory = MockStorageFactory(mock_storage)
        
        adapter = FreshnessAdapter(checker, mock_factory)
        
        readiness = adapter.get_readiness_status()
        
        assert readiness["ready"] is False
        assert readiness["silver"]["status"] == "stale"

    def test_readiness_status_missing_data(self) -> None:
        """Test that readiness status is not ready when data is missing."""
        checker = FreshnessChecker()
        
        mock_storage = MockStorage(last_timestamp=None)
        mock_factory = MockStorageFactory(mock_storage)
        
        adapter = FreshnessAdapter(checker, mock_factory)
        
        readiness = adapter.get_readiness_status()
        
        assert readiness["ready"] is False
        assert readiness["silver"]["status"] == "missing"

    def test_error_handling(self) -> None:
        """Test that errors are handled gracefully."""
        checker = FreshnessChecker()
        
        # Create a storage that raises an exception
        class ErrorStorage:
            def get_last_timestamp(self, symbol: str, timeframe: str):
                raise RuntimeError("Storage error")
        
        mock_factory = MockStorageFactory(ErrorStorage())
        
        adapter = FreshnessAdapter(checker, mock_factory)
        
        status = adapter.get_silver_freshness("bybit", "BTC/USDT")
        
        assert status.layer == "silver"
        assert status.status == "unknown"
        assert "error" in status.message.lower()
