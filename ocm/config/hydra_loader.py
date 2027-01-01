from __future__ import annotations

"""
core/config/hydra_loader.py
===========================

Bridge entre Hydra/OmegaConf y Pydantic (AppConfig).

Responsabilidad única:
    Recibir un DictConfig de Hydra, convertirlo a dict Python limpio
    y pasarlo a AppConfig para validación Pydantic completa.

Por qué existe:
    - AppConfig tiene ``extra="forbid"`` — no tolera campos internos de Hydra.
    - OmegaConf devuelve DictConfig/ListConfig — Pydantic necesita tipos nativos.
    - Las interpolaciones ``${oc.env:VAR,default}`` deben resolverse antes de Pydantic.

Flujo::

    DictConfig
        → to_container()           # resuelve interpolaciones, convierte a dict nativo
        → strip_hydra_internals    # elimina _target_, _recursive_, hydra.*
        → coerce_scalar_values()   # "" → None (nullable) + str → bool (L3 SSOT)
        → apply_env_overrides      # OCM_* tienen prioridad sobre YAML
        → AppConfig(**raw)         # validación Pydantic completa (L4 + L5)

ADVERTENCIA — load_appconfig_standalone:
    OmegaConf.load() ignora la directiva ``# @package`` de Hydra.
    Por eso cada módulo se carga con _load_module() que envuelve
    el contenido en el namespace correcto antes del merge.

Patrones válidos de módulo YAML
---------------------------------
Patrón A — @package _global_ (con wrapper manual):
    # @package _global_
    pipeline:
      realtime:
        campo: valor
    → _load_module retorna raw_cfg directamente (sin entrada en _MODULE_PACKAGES).
    → El wrapper manual ubica el contenido en el namespace correcto.

Patrón B — @package explícito (contenido plano):
    # @package pipeline.historical
    campo: valor
    → _load_module envuelve el contenido usando _MODULE_PACKAGES[rel_path].
    → REQUIERE entrada en _MODULE_PACKAGES. Sin ella → campos al root → ValidationError.

Regla de consistencia (verificada al importar):
    _MODULE_PACKAGES.keys() ⊆ set(_MODULE_GLOBS)
    Todo módulo con @package no-global DEBE estar en ambas estructuras.

Principios: KISS · SafeOps · Fail-Fast · Sin efectos secundarios
"""

import hashlib
import json
from pathlib import Path
from typing import Any, Optional, cast

from loguru import logger
from omegaconf import DictConfig, OmegaConf

from ocm.config.loader.exceptions import ConfigValidationError
from ocm.config.loader.snapshot import write_config_snapshot
from ocm.config.schema import AppConfig

_HYDRA_INTERNAL: frozenset[str] = frozenset({"_target_", "_recursive_", "_convert_", "hydra"})
# Coerción nullable delegada a layers/coercion.py (SSOT):
#   _NULLABLE_PATHS: frozenset[tuple] — matching exacto por path completo.
#   _NULLABLE_KEYS:  frozenset[str]   — matching por nombre de clave (nodos dinámicos).
# Ver: OCP — Open/Closed Principle aplicado a campos nullable.

# ---------------------------------------------------------------------------
# Registro de módulos con @package no-global (Patrón B).
#
# REGLA: si un módulo YAML usa ``# @package pipeline.X`` con contenido plano,
# DEBE tener entrada aquí. Sin entrada → campos caen al root → ValidationError.
#
# NO registrar módulos con ``# @package _global_`` (Patrón A) — esos se
# mergean directamente al root via su wrapper manual y no necesitan envoltura.
#
# Clave: path relativo al config_dir.
# Valor: namespace canónico (dot-separated).
# ---------------------------------------------------------------------------
_MODULE_PACKAGES: dict[str, str] = {
    "pipeline/historical.yaml": "pipeline.historical",
    "pipeline/resample.yaml": "pipeline.resample",
}

# ---------------------------------------------------------------------------
# Orden canónico de carga — mismo orden que config.yaml defaults list.
# Modificar solo si se añade/elimina un archivo de configuración.
# ---------------------------------------------------------------------------
_MODULE_GLOBS: list[str] = [
    "pipeline/historical.yaml",
    "pipeline/realtime.yaml",
    "pipeline/resample.yaml",
    "exchanges/bybit.yaml",
    "exchanges/kucoin.yaml",
    "exchanges/kucoinfutures.yaml",
    "observability/logging.yaml",
    "observability/metrics.yaml",
    "storage/datalake.yaml",
    "datasets.yaml",
    "risk/risk.yaml",
    "market_data/feeds.yaml",
    "market_data/external_ingestion.yaml",
    "portfolio/portfolio.yaml",
    "features.yaml",
]

# ---------------------------------------------------------------------------
# Fail-Fast: verificar consistencia entre _MODULE_PACKAGES y _MODULE_GLOBS
# al tiempo de importación. Detecta divergencias antes del primer run.
# ---------------------------------------------------------------------------
_packages_not_in_globs = _MODULE_PACKAGES.keys() - set(_MODULE_GLOBS)
if _packages_not_in_globs:
    raise AssertionError(
        f"hydra_loader: módulos en _MODULE_PACKAGES ausentes de _MODULE_GLOBS: "
        f"{sorted(_packages_not_in_globs)}. "
        f"Añádelos a _MODULE_GLOBS o elimínalos de _MODULE_PACKAGES."
    )


def strip_hydra_internals(raw: dict[str, Any]) -> None:
    """Elimina in-place los campos internos de Hydra del dict raíz."""
    for key in _HYDRA_INTERNAL:
        raw.pop(key, None)


# normalize_empty_strings eliminada — absorbida por coerce_scalar_values()
# en core/config/layers/coercion.py (SSOT de coerción, L3 canónico).


def _load_module(config_dir: Path, rel_path: str) -> Optional[DictConfig]:
    """Carga un módulo YAML respetando su namespace canónico.

    OmegaConf.load() ignora ``# @package``. Este helper replica el
    comportamiento de Hydra compose:

    - Patrón A (@package _global_): retorna raw_cfg sin modificar.
      El wrapper manual del YAML ya ubica el contenido correctamente.
    - Patrón B (@package explícito): envuelve el contenido plano en
      el namespace registrado en _MODULE_PACKAGES.

    Args:
        config_dir: Directorio raíz de configuración.
        rel_path:   Path relativo al módulo (e.g. ``"pipeline/historical.yaml"``).

    Returns:
        DictConfig con el namespace correcto, o None si el archivo no existe.
    """
    fpath = config_dir / rel_path
    if not fpath.exists():
        logger.debug("_load_module | module_missing={}", fpath)
        return None

    raw_cfg = OmegaConf.load(fpath)
    namespace = _MODULE_PACKAGES.get(rel_path)

    if namespace is None:
        # Patrón A: @package _global_ — mergear directamente al root.
        return raw_cfg  # type: ignore[return-value]

    # Patrón B: @package pipeline.historical → {"pipeline": {"historical": ...}}
    parts = namespace.split(".")
    wrapped: Any = OmegaConf.to_container(raw_cfg, resolve=False)
    for part in reversed(parts):
        wrapped = {part: wrapped}
    return cast(DictConfig, OmegaConf.create(wrapped))


def ensure_log_dir(log_dir_path: str) -> None:
    """Crea el directorio de logs si no existe — bootstrap stage.

    Separado de AppConfig.model_validator para mantener schema.py libre
    de side effects (IO en validators viola SRP y dificulta testing).

    Llamar desde el entrypoint DESPUÉS de que AppConfig esté construido:
        app_config = pipeline.run()
        ensure_log_dir(app_config.observability.logging.log_dir)

    Args:
        log_dir_path: Path del directorio de logs (str desde AppConfig).

    Raises:
        OSError: Si el directorio no puede crearse (permisos, disco lleno).
                 Fail-fast — mejor error en startup que error silencioso en runtime.
    """
    log_dir = Path(log_dir_path)
    log_dir.mkdir(parents=True, exist_ok=True)
    logger.debug("bootstrap | log_dir_ensured={}", log_dir)


def resolve_explicit_env(cfg: DictConfig) -> Optional[str]:
    """Extrae el entorno explícito (si existe) del DictConfig compuesto por Hydra.

    Único punto fuera de ``load_appconfig_from_hydra`` donde se navega el
    DictConfig crudo — mantiene toda la lectura de ``cfg.environment.*``
    encapsulada en ocm.config (BC-51), en vez de en el entrypoint (main.py).

    Args:
        cfg: DictConfig compuesto por Hydra, aún sin validar contra AppConfig.

    Returns:
        El nombre de entorno explícito (``cfg.environment.name``), o ``None``
        si no está presente — en cuyo caso el caller debe resolverlo desde
        ``OCM_ENV`` (ver ``RunConfig.from_env``).
    """
    env_block = cfg.get("environment", {})
    return env_block.get("name") or None


def hydra_cfg_to_appconfig(cfg: DictConfig) -> AppConfig:
    """Convierte un DictConfig de Hydra en AppConfig via ConfigPipeline formal.

    Delega al ConfigPipeline (L1→L5) que es el Único flujo autorizado.
    No contiene lógica propia de transformación — SSOT en pipeline.py.

    Args:
        cfg: DictConfig compuesto por Hydra.

    Returns:
        AppConfig validado e inmutable.

    Raises:
        ConfigPipelineError: Si cualquier capa del pipeline falla (identifica la capa).
        ConfigValidationError: Si la validación Pydantic (L4) falla — envuelve
            ``pydantic.ValidationError`` para mantener el bounded context del paquete.
    """
    from pydantic import ValidationError as _PydanticValidationError

    from ocm.config.pipeline import ConfigPipeline

    try:
        return ConfigPipeline(cfg).run()
    except _PydanticValidationError as exc:
        raise ConfigValidationError(f"AppConfig validation failed: {exc}") from exc


def load_appconfig_from_hydra(
    cfg: DictConfig,
    *,
    env: str = "unknown",
    run_id: Optional[str] = None,
    write_snapshot: bool = True,
) -> AppConfig:
    """Pipeline completo: DictConfig → AppConfig + snapshot de auditoría.

    Args:
        cfg:            DictConfig compuesto por Hydra.
        env:            Nombre del entorno activo.
        run_id:         ID del run (SSOT: generado por RunConfig o caller).
                        Si None, se omite del snapshot pero no se fabrica aquí.
        write_snapshot: Si True (default), persiste el snapshot de auditoría.

    Returns:
        AppConfig validado e inmutable.
    """
    # Fail-fast: write_snapshot=True sin run_id es un contrato roto.
    # El snapshot es la fuente de verdad de "qué config corrió este job";
    # omitirlo silenciosamente impide reproducibilidad y auditoría.
    # Si el caller no quiere snapshot, debe pasar write_snapshot=False explícitamente.
    if write_snapshot and run_id is None:
        raise ValueError(
            "load_appconfig_from_hydra: write_snapshot=True requiere run_id. "
            "Pasar run_id=run_cfg.run_id, o write_snapshot=False para omitir "
            "el snapshot deliberadamente."
        )

    config = hydra_cfg_to_appconfig(cfg)

    if write_snapshot and run_id is not None:
        try:
            # Hash del DictConfig original pre-pipeline (trazabilidad del input
            # a Hydra). Distinto de compute_hash() en yaml_loader que hashea el
            # dict post-pipeline. Ambos son SSOT de su propio artefacto.
            raw_json = json.dumps(
                OmegaConf.to_container(cfg, resolve=True),
                default=str,
            )
            config_hash = hashlib.sha256(raw_json.encode()).hexdigest()
            write_config_snapshot(
                config,
                run_id=run_id,
                config_hash=config_hash,
                env=env,
            )
        except Exception as exc:
            logger.warning("snapshot_failed | error={}", exc)

    return config


def load_appconfig_standalone(
    env: Optional[str] = None,
    config_dir: Optional[Path] = None,
    *,
    run_id: Optional[str] = None,
    write_snapshot: Optional[bool] = None,
) -> AppConfig:
    """Carga AppConfig sin contexto Hydra activo.

    Replica el merge de Hydra respetando los namespaces ``@package``
    de cada módulo. OmegaConf.load() ignora ``# @package`` — por eso
    cada módulo se carga con _load_module() que aplica el patrón correcto.

    Orden de merge (mismo que config.yaml defaults):
        base.yaml → módulos → env/{env}.yaml

    ``settings.yaml`` no forma parte del árbol de AppConfig: es únicamente el
    fallback declarativo de ``environment.default_env`` para ``resolve_env``.
    Incluirlo aquí introduciría una segunda composición distinta de Hydra.

    Args:
        env:            Entorno activo. Si None, resuelto desde ``OCM_ENV``.
        config_dir:     Directorio de configs YAML. Si None, usa ``config/``.
        run_id:         ID del run para el snapshot. Si None, snapshot omitido
                        aunque write_snapshot=True (contrato explícito).
        write_snapshot: Si None, solo escribe snapshot en producción.

    Returns:
        AppConfig validado e inmutable.

    Raises:
        ConfigFileNotFoundError: Si ``config_dir`` o ``base.yaml`` no existen.
        ConfigValidationError: Si la configuración resultante no es válida.
            Envuelve ``pydantic.ValidationError`` — bounded context preservado.
    """
    from ocm.config.loader.env_resolver import load_dotenv_for_env, resolve_env

    _env = resolve_env(env)
    load_dotenv_for_env(_env)

    if config_dir is not None:
        _dir = Path(config_dir).resolve()
    else:
        # SSOT: _find_config_dir() ancla en repo_root() via .git — mismo mecanismo
        # que paths.py usa para data_lake_root(). Evita CWD-relativo frágil.
        from ocm.config.paths import _find_config_dir

        _dir = _find_config_dir() or Path("config").resolve()

    if not _dir.exists():
        raise FileNotFoundError(f"config_dir not found: {_dir}")

    base_path = _dir / "base.yaml"
    if not base_path.exists():
        raise FileNotFoundError(f"base.yaml not found in: {_dir}")

    cfg = OmegaConf.load(base_path)

    for rel in _MODULE_GLOBS:
        module_cfg = _load_module(_dir, rel)
        if module_cfg is not None:
            cfg = OmegaConf.merge(cfg, module_cfg)

    # alias de entornos: fallar explícitamente si falta el archivo
    env_file = _dir / "env" / f"{_env}.yaml"
    if env_file.exists():
        cfg = OmegaConf.merge(cfg, OmegaConf.load(env_file))
    else:
        if _env in {"prod", "staging"}:
            raise FileNotFoundError(
                f"Env file not found for alias {_env!r}: {env_file}. "
                "Utilizar nombres canónicos: 'production', 'development' o 'test'."
            )
        logger.debug("load_appconfig_standalone | env_file_missing={}", env_file)

    _snapshot = write_snapshot if write_snapshot is not None else (_env == "production")
    if _snapshot and run_id is None:
        _snapshot = False
        logger.warning(
            "load_appconfig_standalone | run_id=None en producción, "
            "deshabilitando snapshot de configuración para evitar ValueError."
        )

    logger.debug(
        "load_appconfig_standalone | env={} config_dir={} snapshot={}",
        _env,
        _dir,
        _snapshot,
    )
    # Invariante de dominio: todos los YAMLs de OCM son mapas, nunca listas.
    # OmegaConf.merge() tiene firma -> DictConfig | ListConfig en sus stubs,
    # pero load_appconfig_standalone sólo opera sobre config trees de mapa.
    # El assert documenta el contrato y proporciona type narrowing para mypy.
    assert isinstance(cfg, DictConfig), (
        f"load_appconfig_standalone: cfg debe ser DictConfig, "
        f"got {type(cfg).__name__!r}. "
        "Verificar que todos los YAMLs en config_dir son mappings, no listas."
    )
    return load_appconfig_from_hydra(
        cfg,
        env=_env,
        run_id=run_id,
        write_snapshot=_snapshot,
    )
