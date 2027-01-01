"""
Tests for F-DPL-02: Freshness health checks for Silver and Gold layers.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from market_data.application.use_cases.freshness_checker import (
    FreshnessChecker,
    FreshnessThresholds,
)


class TestFreshnessChecker:
    """Test suite for freshness health checks."""

    def test_silver_freshness_healthy(self) -> None:
        """Test that fresh Silver data is reported as healthy."""
        checker = FreshnessChecker()
        recent_time = datetime.now(timezone.utc) - timedelta(seconds=60)

        status = checker.check_silver_freshness(recent_time, "bybit", "BTC/USDT")

        assert status.layer == "silver"
        assert status.status == "healthy"
        assert status.age_seconds is not None
        assert status.age_seconds < 300  # Less than 5 minutes

    def test_silver_freshness_stale(self) -> None:
        """Test that stale Silver data is reported as stale."""
        checker = FreshnessChecker()
        old_time = datetime.now(timezone.utc) - timedelta(seconds=600)  # 10 minutes ago

        status = checker.check_silver_freshness(old_time, "bybit", "BTC/USDT")

        assert status.layer == "silver"
        assert status.status == "stale"
        assert status.age_seconds is not None
        assert status.age_seconds > 300  # More than 5 minutes

    def test_silver_freshness_missing(self) -> None:
        """Test that missing Silver data is reported as missing."""
        checker = FreshnessChecker()

        status = checker.check_silver_freshness(None, "bybit", "BTC/USDT")

        assert status.layer == "silver"
        assert status.status == "missing"
        assert status.last_update is None

    def test_gold_freshness_healthy(self) -> None:
        """Test that fresh Gold data is reported as healthy."""
        checker = FreshnessChecker()
        recent_time = datetime.now(timezone.utc) - timedelta(seconds=120)

        status = checker.check_gold_freshness(recent_time, "bybit", "BTC/USDT")

        assert status.layer == "gold"
        assert status.status == "healthy"
        assert status.age_seconds is not None
        assert status.age_seconds < 600  # Less than 10 minutes

    def test_gold_freshness_stale(self) -> None:
        """Test that stale Gold data is reported as stale."""
        checker = FreshnessChecker()
        old_time = datetime.now(timezone.utc) - timedelta(seconds=1200)  # 20 minutes ago

        status = checker.check_gold_freshness(old_time, "bybit", "BTC/USDT")

        assert status.layer == "gold"
        assert status.status == "stale"
        assert status.age_seconds is not None
        assert status.age_seconds > 600  # More than 10 minutes

    def test_gold_freshness_missing(self) -> None:
        """Test that missing Gold data is reported as missing."""
        checker = FreshnessChecker()

        status = checker.check_gold_freshness(None, "bybit", "BTC/USDT")

        assert status.layer == "gold"
        assert status.status == "missing"
        assert status.last_update is None

    def test_custom_thresholds(self) -> None:
        """Test that custom thresholds are respected."""
        thresholds = FreshnessThresholds(
            silver_stale_threshold_seconds=60.0,  # 1 minute
            gold_stale_threshold_seconds=120.0,  # 2 minutes
        )
        checker = FreshnessChecker(thresholds)

        # Test Silver with custom threshold
        old_time = datetime.now(timezone.utc) - timedelta(seconds=90)  # 1.5 minutes ago
        status = checker.check_silver_freshness(old_time, "bybit", "BTC/USDT")
        assert status.status == "stale"
        assert status.threshold_seconds == 60.0

        # Test Gold with custom threshold
        old_time = datetime.now(timezone.utc) - timedelta(seconds=150)  # 2.5 minutes ago
        status = checker.check_gold_freshness(old_time, "bybit", "BTC/USDT")
        assert status.status == "stale"
        assert status.threshold_seconds == 120.0

    def test_disabled_freshness_checks(self) -> None:
        """Test that disabled freshness checks return unknown status."""
        thresholds = FreshnessThresholds(enable_freshness_checks=False)
        checker = FreshnessChecker(thresholds)

        recent_time = datetime.now(timezone.utc) - timedelta(seconds=60)

        status = checker.check_silver_freshness(recent_time, "bybit", "BTC/USDT")
        assert status.status == "unknown"
        assert "disabled" in status.message.lower()

        status = checker.check_gold_freshness(recent_time, "bybit", "BTC/USDT")
        assert status.status == "unknown"
        assert "disabled" in status.message.lower()

    def test_naive_datetime_handling(self) -> None:
        """Test that naive datetimes are handled correctly."""
        checker = FreshnessChecker()
        # Create a naive datetime (no timezone)
        naive_time = datetime.now() - timedelta(seconds=60)

        status = checker.check_silver_freshness(naive_time, "bybit", "BTC/USDT")

        # Should not raise an exception and should handle the naive datetime
        assert status.layer == "silver"
        assert status.status in ["healthy", "stale"]  # Should be handled gracefully

    def test_health_summary(self) -> None:
        """Test that health summary provides correct information."""
        thresholds = FreshnessThresholds(
            silver_stale_threshold_seconds=300.0,
            gold_stale_threshold_seconds=600.0,
            enable_freshness_checks=True,
        )
        checker = FreshnessChecker(thresholds)

        summary = checker.get_health_summary()

        assert summary["enabled"] is True
        assert summary["silver_threshold_seconds"] == 300.0
        assert summary["gold_threshold_seconds"] == 600.0
