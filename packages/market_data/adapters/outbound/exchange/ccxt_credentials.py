"""Traducción de ExchangeConfig → dict de credenciales para CCXT.

Extraído de ``ExchangeConfig.ccxt_credentials()`` (#286): el modelo de config
no debe conocer el formato que CCXT espera (``apiKey``, ``secret``,
``enableRateLimit``, ``password``). El conocimiento vive en el adapter, donde
se hace la construcción del cliente CCXT.
"""

from __future__ import annotations

from typing import Any

from ocm.config.schema import ExchangeConfig

__all__ = ["build_ccxt_credentials"]


def build_ccxt_credentials(exc_cfg: ExchangeConfig) -> dict[str, Any]:
    """Devuelve el dict de credenciales que ``ccxt.<exchange>()`` espera.

    Args:
        exc_cfg: configuración de un exchange (ya validada por Pydantic).

    Returns:
        Dict con ``apiKey``, ``secret``, ``enableRateLimit``; añade
        ``password`` si el exchange requiere passphrase y está presente.
    """
    creds: dict[str, Any] = {
        "apiKey": exc_cfg.api_key.get_secret_value(),
        "secret": exc_cfg.api_secret.get_secret_value(),
        "enableRateLimit": exc_cfg.enableRateLimit,
    }
    if exc_cfg.requires_passphrase and exc_cfg.has_passphrase:
        creds["password"] = exc_cfg.api_password.get_secret_value()
    return creds
