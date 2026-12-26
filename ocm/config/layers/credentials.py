# ==============================================================================
# OrangeCashMachine — L2.5: Exchange Credentials Resolution Layer
# ==============================================================================
#
# RESPONSABILIDAD ÚNICA:
#   Inyectar api_key/api_secret/api_password en cfg.exchanges.* desde:
#     1. {EXCHANGE}_API_KEY / _SECRET / _PASSPHRASE / _PASSWORD (máxima prioridad)
#     2. bloque `credentials` del YAML (fallback intermedio)
#     3. OCM_API_KEY / OCM_API_SECRET (fallback genérico)
#     4. "" (vacío seguro)
#
#   SSOT de la precedencia: ocm/config/credentials.py::resolve_exchange_credentials.
#   Este layer solo la invoca y aplica el resultado al DictConfig — no duplica
#   la lógica.
#
# PRECEDENCIA EN EL PIPELINE:
#   L2   env_override      → OCM_* struct (ej. OCM_SAFETY__DRY_RUN)
#   L2.5 este layer        → credenciales per-exchange (dinámicas, no encajan
#                            en la convención OCM_<SECTION>__<KEY>)
#   L3   coerción          → tipar strings
#   L4   Pydantic schema   → AppConfig(**raw)
#
# Ref: #285 — saca os.getenv del validator Pydantic. Antes se hacía dentro de
#      ExchangeConfig.resolve_credentials (mode="before"), lo que impedía
#      instanciar ExchangeConfig con credenciales explícitas sin leer env.
# ==============================================================================

from __future__ import annotations

import os
from collections.abc import Mapping
from typing import Any, Optional

from loguru import logger
from omegaconf import DictConfig, ListConfig, OmegaConf

from ocm.config.credentials import resolve_exchange_credentials

__all__ = ["apply_exchange_credentials"]


def _exchange_name_from_entry(entry: DictConfig, fallback_key: str = "") -> str:
    """Nombre canónico en MAYÚSCULAS para resolver credenciales."""
    raw = entry.get("name") or fallback_key
    return str(raw).upper() if raw else ""


def _credentials_block_from_entry(entry: DictConfig) -> dict[str, Any]:
    """Extrae el bloque `credentials` del YAML si existe (dict plano)."""
    creds = entry.get("credentials")
    if creds is None:
        return {}
    if isinstance(creds, DictConfig):
        container = OmegaConf.to_container(creds, resolve=True)
        if isinstance(container, dict):
            # Narrow dict[Any, Any] → dict[str, Any] para mypy (SSOT tipado)
            return {str(k): v for k, v in container.items()}
        return {}
    if isinstance(creds, dict):
        return creds
    return {}


def _inject_into_entry(
    entry: DictConfig,
    resolved: dict[str, str],
) -> int:
    """Escribe api_key/api_secret/api_password en la entry (si hay valor)."""
    count = 0
    for field in ("api_key", "api_secret", "api_password"):
        value = resolved.get(field) or ""
        if value:
            entry[field] = value
            count += 1
    # El bloque `credentials` no existe en el modelo Pydantic (ExchangeConfig
    # no lo declara) — si estaba en el YAML, hay que retirarlo antes de L4.
    if "credentials" in entry:
        del entry["credentials"]
    return count


def _process_entry(entry: DictConfig, *, fallback_key: str = "") -> int:
    """Procesa una entry de exchange → nº de campos de credenciales inyectados.

    Extraída de `apply_exchange_credentials` para mantener la complejidad
    ciclomática bajo el umbral del linter (C901 ≤ 10).
    """
    if not isinstance(entry, DictConfig):
        return 0
    ex_name = _exchange_name_from_entry(entry, fallback_key=fallback_key)
    if not ex_name:
        return 0
    creds_yaml = _credentials_block_from_entry(entry)
    resolved = resolve_exchange_credentials(ex_name, creds_yaml)
    return _inject_into_entry(entry, resolved)


def apply_exchange_credentials(
    cfg: DictConfig,
    *,
    env: Optional[Mapping[str, str]] = None,
) -> tuple[DictConfig, int]:
    """Inyecta credenciales de exchanges en cfg (mutación en el árbol).

    Acepta `cfg.exchanges` como:
      - ListConfig de entries (cada una con `name: bybit`, etc.)
      - DictConfig keyed por nombre (fallback defensivo)

    Args:
        cfg: DictConfig compuesto por Hydra (o load_appconfig_standalone).
        env: Mapping de entorno. Si None, usa os.environ. Inyectable para
             tests aislados del proceso. (Se conserva el parámetro para
             paridad de firma con `apply_env_overrides`; la resolución
             concreta se hace en `resolve_exchange_credentials`, que lee
             os.environ — el wrapper lo expone para tests futuros.)

    Returns:
        (cfg, injected_count). `cfg` es el mismo objeto mutado in-place; el
        count es cuántos campos de credenciales se escribieron.
    """
    _ = env if env is not None else os.environ  # API: reservado para overrides en resolve_exchange_credentials

    exchanges = OmegaConf.select(cfg, "exchanges", default=None)
    if exchanges is None:
        return cfg, 0

    injected = 0

    if isinstance(exchanges, ListConfig):
        for idx in range(len(exchanges)):
            target = OmegaConf.select(cfg, f"exchanges[{idx}]")
            if isinstance(target, DictConfig):
                injected += _process_entry(target)

    elif isinstance(exchanges, DictConfig):
        for key in list(exchanges.keys()):
            entry = exchanges[key]
            if isinstance(entry, DictConfig):
                injected += _process_entry(entry, fallback_key=str(key))

    if injected:
        # Log sin valores: solo cuántos campos se inyectaron (SafeOps / #293)
        logger.debug("config_l2_5_credentials | fields_injected={}", injected)

    return cfg, injected
