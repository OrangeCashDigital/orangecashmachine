"""
F-DPL-02: Freshness health checks for Silver and Gold layers.

This module implements health checks that verify the freshness of Silver and Gold
data layers, providing configurable thresholds and distinguishing between
missing data, stale data, and healthy data.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional

from loguru import logger
from pydantic import BaseModel, Field


@dataclass
class FreshnessStatus:
    """Status of data freshness for a layer."""

    layer: str  # "silver" or "gold"
    status: str  # "healthy", "stale", "missing", "unknown"
    last_update: Optional[datetime] = None
    age_seconds: Optional[float] = None
    threshold_seconds: float = 300.0  # 5 minutes default
    message: str = ""


class FreshnessThresholds(BaseModel):
    """Configurable thresholds for freshness health checks."""

    silver_stale_threshold_seconds: float = Field(
        default=300.0, description="Threshold in seconds for Silver layer to be considered stale"
    )
    gold_stale_threshold_seconds: float = Field(
        default=600.0, description="Threshold in seconds for Gold layer to be considered stale"
    )
    enable_freshness_checks: bool = Field(default=True, description="Whether to enable freshness health checks")


class FreshnessChecker:
    """
    Checks freshness of Silver and Gold data layers.

    This checker provides health status for data layers, distinguishing between:
    - healthy: Data is fresh and within threshold
    - stale: Data exists but is older than threshold
    - missing: No data exists for the layer
    - unknown: Cannot determine freshness (e.g., no timestamp available)
    """

    def __init__(self, thresholds: Optional[FreshnessThresholds] = None):
        self._thresholds = thresholds or FreshnessThresholds()
        self._log = logger.bind(component="FreshnessChecker")

    def check_silver_freshness(
        self,
        last_update: Optional[datetime],
        exchange: str = "unknown",
        symbol: str = "unknown",
    ) -> FreshnessStatus:
        """
        Check freshness of Silver layer data.

        Args:
            last_update: Timestamp of last update, or None if unknown
            exchange: Exchange name for context
            symbol: Symbol name for context

        Returns:
            FreshnessStatus with health information
        """
        if not self._thresholds.enable_freshness_checks:
            return FreshnessStatus(layer="silver", status="unknown", message="Freshness checks disabled")

        if last_update is None:
            return FreshnessStatus(
                layer="silver",
                status="missing",
                threshold_seconds=self._thresholds.silver_stale_threshold_seconds,
                message=f"No Silver data available for {exchange}/{symbol}",
            )

        now = datetime.now(timezone.utc)
        if last_update.tzinfo is None:
            last_update = last_update.replace(tzinfo=timezone.utc)

        age_seconds = (now - last_update).total_seconds()

        if age_seconds > self._thresholds.silver_stale_threshold_seconds:
            return FreshnessStatus(
                layer="silver",
                status="stale",
                last_update=last_update,
                age_seconds=age_seconds,
                threshold_seconds=self._thresholds.silver_stale_threshold_seconds,
                message=f"Silver data is stale for {exchange}/{symbol}: {age_seconds:.1f}s old",
            )

        return FreshnessStatus(
            layer="silver",
            status="healthy",
            last_update=last_update,
            age_seconds=age_seconds,
            threshold_seconds=self._thresholds.silver_stale_threshold_seconds,
            message=f"Silver data is healthy for {exchange}/{symbol}",
        )

    def check_gold_freshness(
        self,
        last_update: Optional[datetime],
        exchange: str = "unknown",
        symbol: str = "unknown",
    ) -> FreshnessStatus:
        """
        Check freshness of Gold layer data.

        Args:
            last_update: Timestamp of last update, or None if unknown
            exchange: Exchange name for context
            symbol: Symbol name for context

        Returns:
            FreshnessStatus with health information
        """
        if not self._thresholds.enable_freshness_checks:
            return FreshnessStatus(layer="gold", status="unknown", message="Freshness checks disabled")

        if last_update is None:
            return FreshnessStatus(
                layer="gold",
                status="missing",
                threshold_seconds=self._thresholds.gold_stale_threshold_seconds,
                message=f"No Gold data available for {exchange}/{symbol}",
            )

        now = datetime.now(timezone.utc)
        if last_update.tzinfo is None:
            last_update = last_update.replace(tzinfo=timezone.utc)

        age_seconds = (now - last_update).total_seconds()

        if age_seconds > self._thresholds.gold_stale_threshold_seconds:
            return FreshnessStatus(
                layer="gold",
                status="stale",
                last_update=last_update,
                age_seconds=age_seconds,
                threshold_seconds=self._thresholds.gold_stale_threshold_seconds,
                message=f"Gold data is stale for {exchange}/{symbol}: {age_seconds:.1f}s old",
            )

        return FreshnessStatus(
            layer="gold",
            status="healthy",
            last_update=last_update,
            age_seconds=age_seconds,
            threshold_seconds=self._thresholds.gold_stale_threshold_seconds,
            message=f"Gold data is healthy for {exchange}/{symbol}",
        )

    def get_health_summary(self) -> dict[str, any]:
        """
        Get a summary of freshness health checks.

        Returns:
            Dictionary with health summary information
        """
        return {
            "enabled": self._thresholds.enable_freshness_checks,
            "silver_threshold_seconds": self._thresholds.silver_stale_threshold_seconds,
            "gold_threshold_seconds": self._thresholds.gold_stale_threshold_seconds,
        }
