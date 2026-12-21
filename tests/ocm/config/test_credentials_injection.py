"""#285 — ExchangeConfig no debe resolver credenciales desde env.

El flujo correcto es:
    Hydra compose → L2 env_override → L2.5 apply_exchange_credentials → L3 → L4 Pydantic

ExchangeConfig, instanciado directamente, debe honrar los SecretStr explícitos
sin consultar os.environ.
"""

from __future__ import annotations

import pytest
from omegaconf import OmegaConf
from pydantic import SecretStr

from ocm.config.layers.credentials import apply_exchange_credentials
from ocm.config.schema import ExchangeConfig


def test_exchange_config_ignores_env_when_explicit_credentials(monkeypatch) -> None:
    """Explicit SecretStr gana sobre BYBIT_API_KEY en el entorno."""
    monkeypatch.setenv("BYBIT_API_KEY", "should-not-leak")
    monkeypatch.setenv("BYBIT_API_SECRET", "should-not-leak")
    monkeypatch.setenv("OCM_API_KEY", "should-not-leak")
    monkeypatch.setenv("OCM_API_SECRET", "should-not-leak")

    cfg = ExchangeConfig(
        name="bybit",
        api_key=SecretStr("explicit-key"),
        api_secret=SecretStr("explicit-secret"),
    )

    assert cfg.api_key.get_secret_value() == "explicit-key"
    assert cfg.api_secret.get_secret_value() == "explicit-secret"


def test_exchange_config_no_env_no_credentials_is_empty_default(monkeypatch) -> None:
    """Sin SecretStr y sin env, ExchangeConfig no lee nada del entorno."""
    monkeypatch.delenv("BYBIT_API_KEY", raising=False)
    monkeypatch.delenv("BYBIT_API_SECRET", raising=False)
    monkeypatch.delenv("OCM_API_KEY", raising=False)
    monkeypatch.delenv("OCM_API_SECRET", raising=False)

    cfg = ExchangeConfig(name="bybit", enabled=False)
    assert cfg.api_key.get_secret_value() == ""
    assert cfg.api_secret.get_secret_value() == ""


def test_l2_5_injects_credentials_from_env(monkeypatch) -> None:
    """apply_exchange_credentials inyecta desde env en cfg.exchanges.<name>."""
    monkeypatch.setenv("BYBIT_API_KEY", "env-key")
    monkeypatch.setenv("BYBIT_API_SECRET", "env-secret")

    cfg = OmegaConf.create({"exchanges": {"bybit": {"enabled": True}}})

    cfg2, n = apply_exchange_credentials(cfg)
    assert n == 2
    assert cfg2.exchanges.bybit.api_key == "env-key"
    assert cfg2.exchanges.bybit.api_secret == "env-secret"


def test_l2_5_does_not_override_empty_with_empty(monkeypatch) -> None:
    """Si no hay env ni creds YAML, no toca el DictConfig (no inyecta '')."""
    monkeypatch.delenv("BYBIT_API_KEY", raising=False)
    monkeypatch.delenv("BYBIT_API_SECRET", raising=False)
    monkeypatch.delenv("OCM_API_KEY", raising=False)
    monkeypatch.delenv("OCM_API_SECRET", raising=False)

    cfg = OmegaConf.create({"exchanges": {"bybit": {"enabled": True}}})

    cfg2, n = apply_exchange_credentials(cfg)
    assert n == 0
    assert "api_key" not in cfg2.exchanges.bybit
