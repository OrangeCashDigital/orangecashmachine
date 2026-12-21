"""#286: ExchangeConfig no debe conocer el formato de CCXT.

El adapter CCXT traduce a ``{apiKey, secret, enableRateLimit, password}``.
El modelo de config solo expone SecretStr tipados.
"""

from __future__ import annotations

from ocm.config.schema import ExchangeConfig


def test_exchange_config_has_no_ccxt_credentials_method() -> None:
    """El método ccxt_credentials() ya no debe existir en el modelo de config."""
    assert not hasattr(ExchangeConfig, "ccxt_credentials"), (
        "ExchangeConfig.ccxt_credentials() debe haberse movido al adapter CCXT (#286). "
        "Usar packages.market_data.adapters.outbound.exchange.ccxt_credentials."
        "build_ccxt_credentials(cfg) en su lugar."
    )


def test_exchange_config_has_no_resolve_credentials_validator() -> None:
    """#285: el validator pre-Pydantic resolve_credentials() ya no debe existir."""
    assert not hasattr(ExchangeConfig, "resolve_credentials"), (
        "ExchangeConfig.resolve_credentials() (mode='before') debe haberse "
        "movido a ocm.config.layers.credentials.apply_exchange_credentials (#285)."
    )
