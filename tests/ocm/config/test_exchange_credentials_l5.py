"""#284: la validación de credenciales por entorno vive en L5 (rules.py),
no en el validator mode="after" de ExchangeConfig.

- En prod, exchange habilitado sin creds → ConfigRuleViolation (fail-fast).
- En dev/test → logger.warning, no raise.
- El env activo sale de cfg.environment.name (SSOT), no de os.environ.
"""

from __future__ import annotations

import pytest

from ocm.config.layers.rules import ConfigRuleViolation, apply_business_rules
from ocm.config.schema import (
    AppConfig,
    EnvironmentConfig,
    ExchangeConfig,
    IntegrationsConfig,
    KafkaConfig,
    MarketsConfig,
    MarketConfig,
    PipelineConfig,
    PortfolioConfig,
    RiskConfig,
    SafetyConfig,
)


def _make_cfg(*, env: str, exchanges: list[ExchangeConfig]) -> AppConfig:
    """Fixture mínima para validar L5 sin caer en otras reglas."""
    return AppConfig(
        environment=EnvironmentConfig(name=env),
        exchanges=exchanges,
        pipeline=PipelineConfig(),
        portfolio=PortfolioConfig(capital_usd=5_000.0),
        risk=RiskConfig(),
        integrations=IntegrationsConfig(kafka=KafkaConfig(enabled=False)),
        safety=SafetyConfig(
            dry_run=(env != "production"),
            require_confirmation=(env == "production"),
        ),
    )


def test_prod_with_missing_credentials_raises_l5() -> None:
    """En production, exchange habilitado sin creds → ConfigRuleViolation."""
    cfg = _make_cfg(
        env="production",
        exchanges=[ExchangeConfig(name="bybit", enabled=True)],
    )
    # En prod, la regla PRODUCTION_REQUIRES_KAFKA_PUBLISHER salta antes
    # que la nuestra; necesitamos kafka enabled para llegar a la de creds.
    cfg.integrations.kafka.enabled = True
    cfg.integrations.kafka.broker_identity = "real-cluster-id"

    with pytest.raises(ConfigRuleViolation) as exc:
        apply_business_rules(cfg)

    assert exc.value.rule == "PRODUCTION_EXCHANGE_CREDENTIALS"


def test_dev_with_missing_credentials_does_not_raise() -> None:
    """En dev, exchange sin creds → no lanza; solo logger.warning."""
    cfg = _make_cfg(
        env="development",
        exchanges=[ExchangeConfig(name="bybit", enabled=True)],
    )
    # No debe lanzar
    apply_business_rules(cfg)


def test_prod_with_credentials_does_not_raise() -> None:
    """En prod con creds correctas → regla pasa."""
    from pydantic import SecretStr

    cfg = _make_cfg(
        env="production",
        exchanges=[
            ExchangeConfig(
                name="bybit",
                enabled=True,
                api_key=SecretStr("k"),
                api_secret=SecretStr("s"),
            )
        ],
    )
    cfg.integrations.kafka.enabled = True
    cfg.integrations.kafka.broker_identity = "real-cluster-id"
    # No debe lanzar
    apply_business_rules(cfg)


def test_exchange_config_no_validate_credentials_method() -> None:
    """Regresión: ExchangeConfig ya no tiene validator mode='after' de creds."""
    assert not hasattr(ExchangeConfig, "validate_credentials"), (
        "ExchangeConfig.validate_credentials() debe haberse movido a "
        "ocm.config.layers.rules._rule_exchange_credentials_for_env (#284)."
    )
