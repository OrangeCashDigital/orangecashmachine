# ==============================================================================
# OrangeCashMachine — L2: Environment Override Layer
# ==============================================================================
#
# RESPONSABILIDAD ÚNICA:
#   Aplicar OCM_* vars DESPUÉS de Hydra compose, ANTES de Pydantic.
#   Esta es la ÚNICA capa autorizada para mutar config con env vars en runtime.
#
# PRECEDENCIA DENTRO DE L2:
#   ${oc.env:VAR} en YAML → resuelta por Hydra en L1 (ya está en DictConfig)
#   OCM_VAR__KEY           → aplicada aquí, GANA sobre L1 para la misma clave
#
# CONVENCIÓN DE NOMBRES:
#   OCM_<SECCIÓN>__<CLAVE>  →  cfg.<sección>.<clave>
#   Separador: doble guión bajo (__)
#
# EJEMPLOS:
#   OCM_INTEGRATIONS__REDIS__ENABLED=false → integrations.redis.enabled = False
#   OCM_SAFETY__DRY_RUN=false             → safety.dry_run = False
#   OCM_PIPELINE__HISTORICAL__BACKFILL_MODE=true → pipeline.historical.backfill_mode = True
#
# REGLAS:
#   - Coerción bool únicamente — int/float delegados a Pydantic L4 (SSOT del schema)
#   - Claves malformadas → warning + skip (fail-soft en L2)
#   - Retorna nuevo DictConfig — NO muta el input (inmutabilidad)
#   - Retorna (DictConfig, int) — el int es el conteo de overrides aplicados
#
# COERCIÓN DE TIPOS EN L2:
#   L2 convierte ÚNICAMENTE booleans semánticos inequívocos ("true"/"false"/...).
#   Int/float se dejan como str para que Pydantic L4 los coercione con pleno
#   conocimiento del tipo de destino declarado en el schema.
#   Razón: "6379" podría ser port: int o api_key: str — L2 no puede saberlo.
#   Ref: ocm/config/layers/coercion.py — motor canónico (coerce_string), misma lógica.
# ==============================================================================

from __future__ import annotations

import os
from collections.abc import Mapping
from functools import lru_cache
from typing import Any, Final, cast

from loguru import logger
from omegaconf import DictConfig, OmegaConf

from ocm.config.env_vars import is_known_non_structured_var

# SSOT para constantes booleanas — importadas desde el motor canónico de coerción.
# L2 y L3 usan el mismo conjunto de strings reconocidos; sin duplicación ni riesgo
# de divergencia silenciosa entre capas.
# Ref: ocm/config/layers/coercion.py — BOOL_TRUE / BOOL_FALSE (encapsulados en coerce_string).
from ocm.config.layers.coercion import (
    coerce_string as _coerce_string_canonical,
)  # SSOT: BOOL_TRUE/BOOL_FALSE encapsulados en coerce_string
from ocm.config.loader.exceptions import ConfigurationError

# SSOT de este módulo para el prefijo y separador de env vars estructuradas.
# Nota: OCM_PREFIX en env_vars.py es el prefijo genérico del proceso; este
# _OCM_PREFIX es específico del protocolo OCM_SECTION__KEY de L2.
# Si se renombra el prefijo, cambiar aquí y en env_vars.py.
_OCM_PREFIX: Final[str] = "OCM_"
_SEPARATOR: Final[str] = "__"


class EnvOverrideError(ConfigurationError):
    """Override OCM_* inválido que no es seguro ignorar (#293/#294).

    Nunca incluye valores en el mensaje: solo nombres de variable.
    """


# Partes de path cuyo valor nunca se escribe en logs (#293).
_SENSITIVE_TOKENS: Final[tuple[str, ...]] = (
    "password",
    "passwd",
    "secret",
    "token",
    "key",
    "passphrase",
    "credential",
)
_REDACTED: Final[str] = "<redacted>"


def _is_sensitive_path(parts: list[str]) -> bool:
    """True si alguna parte del path sugiere un secreto."""
    return any(tok in part for part in parts for tok in _SENSITIVE_TOKENS)


@lru_cache(maxsize=1)
def _known_sections() -> frozenset[str]:
    """Secciones raíz válidas, derivadas del schema (SSOT, sin lista duplicada)."""
    from ocm.config.schema import AppConfig  # lazy: evita ciclo de imports

    return frozenset(AppConfig.model_fields)


def _reject_if_dangerous(key: str, remainder: str, env: "Mapping[str, str]") -> None:
    """Aborta si una variable OCM_* malformada no es seguro ignorarla (#294).

    - Parece un override estructurado con un solo '_' (p. ej. OCM_SAFETY_DRY_RUN).
    - En producción, cualquier OCM_* desconocida.
    """
    lowered = remainder.lower()
    for section in sorted(_known_sections(), key=len, reverse=True):
        if lowered.startswith(section + "_"):
            raise EnvOverrideError(
                f"{key}: parece un override estructurado con un solo '_'. "
                f"Usar '__' como separador, p. ej. OCM_{section.upper()}__<CLAVE>."
            )
    if (env.get("OCM_ENV") or "").strip().lower() == "production":
        raise EnvOverrideError(
            f"{key}: variable OCM_* no reconocida en producción. Registrarla en env_vars.py o eliminarla del entorno."
        )


__all__ = ["apply_env_overrides", "EnvOverrideError"]


def apply_env_overrides(
    cfg: DictConfig,
    *,
    env: "Mapping[str, str] | None" = None,
) -> tuple[DictConfig, int]:
    """Aplica OCM_* env vars como overrides estructurados sobre el DictConfig.

    Itera sobre variables de entorno con prefijo OCM_, parsea su path
    estructurado (OCM_SECTION__KEY → section.key), coerciona el valor
    y merge sobre el DictConfig existente.

    Args:
        cfg: DictConfig a mutar con los overrides.
        env: Mapping de variables de entorno. Si None, usa os.environ.
             Pasar un dict explícito en tests para aislar del entorno del proceso.

    Returns:
        (DictConfig, int): nuevo DictConfig mergeado + cantidad de overrides aplicados.
                           Si no hay overrides, retorna el input sin modificar.
    """
    _env = env if env is not None else os.environ
    overrides: dict[str, Any] = {}
    skipped: list[str] = []

    for key, raw_value in _env.items():
        if not key.startswith(_OCM_PREFIX):
            continue

        remainder = key[len(_OCM_PREFIX) :]
        parts = remainder.lower().split(_SEPARATOR)

        # Requiere al menos SECCIÓN + CLAVE (2 partes).
        # OCM_FOO (sin __) no tiene path estructurado válido para L2.
        if len(parts) < 2:
            # Bandera plana conocida (SSOT: env_vars.py) consumida fuera de L2
            # — p.ej. OCM_VALIDATE_ONLY, OCM_DEBUG. No es un error: se omite
            # en silencio en vez de generar un falso positivo de "malformada".
            if is_known_non_structured_var(key):
                continue
            _reject_if_dangerous(key, remainder, _env)
            skipped.append(key)
            logger.warning(
                "config_l2_env_override | malformed_key={} "
                "hint=expected_OCM_SECTION__KEY_or_OCM_SECTION__SUBSECTION__KEY",
                key,
            )
            continue

        value = _coerce_value(raw_value)

        # Construye dict anidado: ["integrations", "redis", "enabled"] → {...}
        node = overrides
        for part in parts[:-1]:
            node = node.setdefault(part, {})
        node[parts[-1]] = value

        logger.debug(
            "config_l2_env_override | applied key={} path={} value={}",
            key,
            ".".join(parts),
            _REDACTED if _is_sensitive_path(parts) else repr(value),
        )

    if skipped:
        logger.warning(
            "config_l2_env_override | malformed_keys_count={} keys={}",
            len(skipped),
            skipped,
        )

    if not overrides:
        return cfg, 0

    override_cfg = OmegaConf.create(overrides)
    merged = OmegaConf.merge(cfg, override_cfg)
    mutation_count = _count_leaves(overrides)

    logger.info("config_l2_env_override | ocm_overrides_applied={}", mutation_count)

    # Invariante: apply_env_overrides opera siempre sobre DictConfig de mapa.
    # OmegaConf.merge() tiene firma -> DictConfig | ListConfig en sus stubs.
    assert isinstance(merged, DictConfig), (
        f"apply_env_overrides: merged debe ser DictConfig, "
        f"got {type(merged).__name__!r}. "
        "Verificar que cfg y override_cfg son mappings, no listas."
    )
    return merged, mutation_count


def _coerce_value(value: str) -> bool | str:
    """Coerciona un string de env var al tipo nativo mínimo seguro.

    Delega a coercion.coerce_string() — SSOT canónico compartido entre L2 y L3.
    Convierte únicamente booleans semánticos inequívocos (BOOL_TRUE ∪ BOOL_FALSE).
    Cualquier otro string se retorna intacto para que Pydantic L4 lo coercione
    con pleno conocimiento del tipo de destino declarado en el schema.

    Por qué NO convertir int/float aquí:
        "6379" podría ser port: int o api_key: str según el campo de destino.
        L2 no conoce el schema — Pydantic L4 es la única fuente de verdad
        para los tipos numéricos.

    Args:
        value: String crudo de la variable de entorno.

    Returns:
        True/False si es boolean semántico reconocido, str original en caso contrario.
    """
    return cast(bool | str, _coerce_string_canonical(value))  # SSOT: coercion.py — sin duplicación de lógica


def _count_leaves(d: dict[str, Any]) -> int:
    """Cuenta hojas en un dict anidado (número de overrides reales aplicados)."""
    count = 0
    for v in d.values():
        if isinstance(v, dict):
            count += _count_leaves(v)
        else:
            count += 1
    return count
