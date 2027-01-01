"""
Tests for F-DPL-01: Exchange authorization protection in production.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from ocm.config.schema import (
    AppConfig,
    DataLakeConfig,
    ExchangeConfig,
    PipelineConfig,
    StorageConfig,
    SupportedExchange,
)
from ocm.runtime.environment_validator import EnvironmentMismatchError, EnvironmentValidator
from ocm.runtime.run_config import RunConfig


@pytest.fixture
def minimal_pipeline_config():
    """Create minimal pipeline config for testing."""
    return PipelineConfig(
        historical={"backfill_mode": False},
        realtime={"reconnect_delay_seconds": 3},
    )


@pytest.fixture
def production_storage_config():
    """Create production storage config for testing."""
    return StorageConfig(data_lake=DataLakeConfig(path="/var/lib/ocm/warehouse"))


@pytest.fixture
def run_config_factory():
    """Factory for creating RunConfig instances."""

    def _create(env: str) -> RunConfig:
        return RunConfig(
            env=env,
            debug=False,
            validate_only=False,
            run_id="test123",
            config_path=Path("/tmp/config"),
            pushgateway="localhost:9091",
        )

    return _create


class TestExchangeAuthorization:
    """Test suite for exchange authorization validation."""

    def test_production_requires_explicit_authorization(
        self, minimal_pipeline_config, production_storage_config, run_config_factory
    ) -> None:
        """Test that production environment requires explicit authorization."""
        # Create config with exchange enabled but not authorized, with credentials
        exchange = ExchangeConfig(
            name=SupportedExchange.BYBIT,
            enabled=True,
            authorized_for_production=False,
            api_key="test_key",
            api_secret="test_secret",
        )

        config = AppConfig(pipeline=minimal_pipeline_config, exchanges=[exchange], storage=production_storage_config)
        run_cfg = run_config_factory("production")

        validator = EnvironmentValidator()

        # Should raise EnvironmentMismatchError
        with pytest.raises(EnvironmentMismatchError) as exc_info:
            validator.check(config, run_cfg)

        assert "requires explicit authorization" in str(exc_info.value)
        assert "bybit" in str(exc_info.value)

    def test_production_allows_authorized_exchange(
        self, minimal_pipeline_config, production_storage_config, run_config_factory
    ) -> None:
        """Test that production environment allows authorized exchanges."""
        # Create config with exchange enabled and authorized, with credentials
        exchange = ExchangeConfig(
            name=SupportedExchange.BYBIT,
            enabled=True,
            authorized_for_production=True,
            api_key="test_key",
            api_secret="test_secret",
        )

        config = AppConfig(pipeline=minimal_pipeline_config, exchanges=[exchange], storage=production_storage_config)
        run_cfg = run_config_factory("production")

        validator = EnvironmentValidator()

        # Should not raise
        validator.check(config, run_cfg)

    def test_development_allows_unauthorized_exchange(self, minimal_pipeline_config, run_config_factory) -> None:
        """Test that development environment allows unauthorized exchanges."""
        # Create config with exchange enabled but not authorized
        exchange = ExchangeConfig(
            name=SupportedExchange.BYBIT,
            enabled=True,
            authorized_for_production=False,
        )

        config = AppConfig(pipeline=minimal_pipeline_config, exchanges=[exchange])
        run_cfg = run_config_factory("development")

        validator = EnvironmentValidator()

        # Should not raise in development
        validator.check(config, run_cfg)

    def test_production_allows_disabled_exchange(
        self, minimal_pipeline_config, production_storage_config, run_config_factory
    ) -> None:
        """Test that production environment allows disabled exchanges."""
        # Create config with exchange disabled, with credentials to pass credentials check
        exchange = ExchangeConfig(
            name=SupportedExchange.BYBIT,
            enabled=False,
            authorized_for_production=False,
            api_key="test_key",
            api_secret="test_secret",
        )

        config = AppConfig(pipeline=minimal_pipeline_config, exchanges=[exchange], storage=production_storage_config)
        run_cfg = run_config_factory("production")

        validator = EnvironmentValidator()

        # Should not raise for disabled exchange
        validator.check(config, run_cfg)

    def test_production_validates_multiple_exchanges(
        self, minimal_pipeline_config, production_storage_config, run_config_factory
    ) -> None:
        """Test that production environment validates multiple exchanges."""
        # Create config with multiple exchanges
        exchange1 = ExchangeConfig(
            name=SupportedExchange.BYBIT,
            enabled=True,
            authorized_for_production=True,
            api_key="test_key",
            api_secret="test_secret",
        )
        exchange2 = ExchangeConfig(
            name=SupportedExchange.KUCOIN,
            enabled=True,
            authorized_for_production=False,
            api_key="test_key",
            api_secret="test_secret",
        )

        config = AppConfig(
            pipeline=minimal_pipeline_config, exchanges=[exchange1, exchange2], storage=production_storage_config
        )
        run_cfg = run_config_factory("production")

        validator = EnvironmentValidator()

        # Should raise EnvironmentMismatchError for unauthorized exchange
        with pytest.raises(EnvironmentMismatchError) as exc_info:
            validator.check(config, run_cfg)

        assert "kucoin" in str(exc_info.value)
