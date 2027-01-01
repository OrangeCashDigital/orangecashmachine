"""
F-DPL-02: Freshness adapter for HTTP endpoints.

This adapter provides freshness information to the /health and /ready endpoints
by integrating the FreshnessChecker use case with the storage layer.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import TYPE_CHECKING, Optional

from loguru import logger

if TYPE_CHECKING:
    from market_data.application.use_cases.freshness_checker import FreshnessChecker, FreshnessStatus
    from market_data.ports.outbound.storage_factory import StorageFactoryPort


class FreshnessAdapter:
    """
    Adapter that provides freshness information to HTTP endpoints.
    
    This adapter integrates the FreshnessChecker use case with the storage layer
    to provide freshness information for Silver and Gold layers.
    """
    
    def __init__(
        self,
        freshness_checker: "FreshnessChecker",
        storage_factory: "StorageFactoryPort",
    ):
        self._freshness_checker = freshness_checker
        self._storage_factory = storage_factory
        self._log = logger.bind(component="FreshnessAdapter")
    
    def get_silver_freshness(
        self,
        exchange: str = "bybit",
        symbol: str = "BTC/USDT",
    ) -> "FreshnessStatus":
        """
        Get freshness status for Silver layer.
        
        Args:
            exchange: Exchange name
            symbol: Symbol name
            
        Returns:
            FreshnessStatus with health information
        """
        try:
            # Get storage for the exchange
            storage = self._storage_factory.get_storage(
                exchange=exchange,
                market_type="spot",
            )
            
            # Get last timestamp from storage
            last_timestamp = storage.get_last_timestamp(symbol=symbol, timeframe="1m")
            
            if last_timestamp is None:
                # No data available
                return self._freshness_checker.check_silver_freshness(
                    None, exchange, symbol
                )
            
            # Convert timestamp to datetime if needed
            if isinstance(last_timestamp, (int, float)):
                # Assume milliseconds since epoch
                last_update = datetime.fromtimestamp(last_timestamp / 1000, tz=timezone.utc)
            elif isinstance(last_timestamp, datetime):
                last_update = last_timestamp
            else:
                # Unknown format, treat as missing
                self._log.warning(
                    "unknown_timestamp_format",
                    timestamp_type=type(last_timestamp).__name__,
                    exchange=exchange,
                    symbol=symbol,
                )
                return self._freshness_checker.check_silver_freshness(
                    None, exchange, symbol
                )
            
            return self._freshness_checker.check_silver_freshness(
                last_update, exchange, symbol
            )
            
        except Exception as exc:
            self._log.error(
                "silver_freshness_check_failed",
                error=str(exc),
                exchange=exchange,
                symbol=symbol,
            )
            # Return unknown status on error
            from market_data.application.use_cases.freshness_checker import FreshnessStatus
            return FreshnessStatus(
                layer="silver",
                status="unknown",
                message=f"Error checking freshness: {type(exc).__name__}",
            )
    
    def get_gold_freshness(
        self,
        exchange: str = "bybit",
        symbol: str = "BTC/USDT",
    ) -> "FreshnessStatus":
        """
        Get freshness status for Gold layer.
        
        Args:
            exchange: Exchange name
            symbol: Symbol name
            
        Returns:
            FreshnessStatus with health information
        """
        try:
            # For now, we'll use the same storage as Silver
            # In a real implementation, Gold might have a different storage
            storage = self._storage_factory.get_storage(
                exchange=exchange,
                market_type="spot",
            )
            
            # Get last timestamp from storage
            # Note: This is a simplified implementation
            # In a real system, Gold layer might have different storage
            last_timestamp = storage.get_last_timestamp(symbol=symbol, timeframe="1m")
            
            if last_timestamp is None:
                # No data available
                return self._freshness_checker.check_gold_freshness(
                    None, exchange, symbol
                )
            
            # Convert timestamp to datetime if needed
            if isinstance(last_timestamp, (int, float)):
                # Assume milliseconds since epoch
                last_update = datetime.fromtimestamp(last_timestamp / 1000, tz=timezone.utc)
            elif isinstance(last_timestamp, datetime):
                last_update = last_timestamp
            else:
                # Unknown format, treat as missing
                self._log.warning(
                    "unknown_timestamp_format",
                    timestamp_type=type(last_timestamp).__name__,
                    exchange=exchange,
                    symbol=symbol,
                )
                return self._freshness_checker.check_gold_freshness(
                    None, exchange, symbol
                )
            
            return self._freshness_checker.check_gold_freshness(
                last_update, exchange, symbol
            )
            
        except Exception as exc:
            self._log.error(
                "gold_freshness_check_failed",
                error=str(exc),
                exchange=exchange,
                symbol=symbol,
            )
            # Return unknown status on error
            from market_data.application.use_cases.freshness_checker import FreshnessStatus
            return FreshnessStatus(
                layer="gold",
                status="unknown",
                message=f"Error checking freshness: {type(exc).__name__}",
            )
    
    def get_readiness_status(self) -> dict[str, any]:
        """
        Get overall readiness status based on freshness checks.
        
        Returns:
            Dictionary with readiness information
        """
        silver_status = self.get_silver_freshness()
        gold_status = self.get_gold_freshness()
        
        # Determine overall readiness
        # Silver is required, Gold is optional
        is_ready = silver_status.status == "healthy"
        
        return {
            "ready": is_ready,
            "silver": {
                "status": silver_status.status,
                "message": silver_status.message,
                "age_seconds": silver_status.age_seconds,
                "threshold_seconds": silver_status.threshold_seconds,
            },
            "gold": {
                "status": gold_status.status,
                "message": gold_status.message,
                "age_seconds": gold_status.age_seconds,
                "threshold_seconds": gold_status.threshold_seconds,
            },
        }
