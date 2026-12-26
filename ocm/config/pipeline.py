# ==============================================================================
# OrangeCashMachine — Config Pipeline (State Machine)
# ==============================================================================
#
# PRECEDENCIA FORMAL (ley del sistema — no bypassear):
#
#   RAW YAML
#     │  [L1] Hydra compose  — merge de todos los YAMLs + resolve ${oc.env:*}
#     ↓
#   DictConfig
#     │  [L2] Env override   — OCM_* mutan claves específicas (post-Hydra)
#     ↓
#   DictConfig (mutated)
#     │  [L3] Coercion       — OmegaConf → plain Python dict
#     ↓
#   dict
#     │  [L4] Validation     — Pydantic valida tipos y estructura (SIN reglas)
#     ↓
#   AppConfig (typed)
#     │  [L5] Business rules — invariantes cross-field, fail-fast
#     ↓
#   AppConfig (frozen)   ← ÚNICO estado que usa la aplicación
#
# REGLAS INVARIANTES:
#   - Cada capa tiene UNA responsabilidad
#   - Pydantic NO inyecta defaults que sombreen valores de Hydra
#   - env_overrides corre DESPUÉS de Hydra, ANTES de Pydantic
#   - AppConfig es frozen — cero mutación post-L5
#   - Los errores de cada capa identifican LA capa que falló
# ==============================================================================

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum, auto
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    from ocm.config.schema import AppConfig

from loguru import logger
from omegaconf import DictConfig, OmegaConf

from ocm.config.hydra_loader import strip_hydra_internals
from ocm.config.layers.coercion import coerce_scalar_values

# strip_hydra_internals — elimina claves _hydra_* del dict post-to_container.
# Vive en hydra_loader.py junto a _HYDRA_INTERNAL (SSOT de la whitelist).
#
# coerce_scalar_values — motor canónico de coerción (L3 SSOT).
# Vive en layers/coercion.py junto a BOOL_TRUE/BOOL_FALSE y _NULLABLE_PATHS.
# _NULLABLE_KEYS: frozenset[str] — matching por nombre de clave (nodos dinámicos, ej: exchanges).
from ocm.config.loader.exceptions import ConfigurationError

__all__ = [
    "ConfigPipelineError",  # excepción pública del bounded context
    "ConfigPipeline",  # punto de entrada del pipeline
    "ConfigStage",  # diagnóstico — etapas del pipeline
    "ConfigTransition",  # diagnóstico — historial de transiciones
]


class ConfigStage(Enum):
    """Etapas formales del pipeline. Cada una mapea a una responsabilidad."""

    RAW = auto()  # Output de Hydra compose
    ENV_MUTATED = auto()  # Post OCM_* env overrides
    COERCED = auto()  # Plain dict (post OmegaConf.to_container)
    VALIDATED = auto()  # AppConfig Pydantic (tipos verificados)
    FROZEN = auto()  # Inmutable — la app lee solo desde aquí


@dataclass(frozen=True)
class ConfigTransition:
    """Registro inmutable de una transición entre etapas."""

    from_stage: ConfigStage
    to_stage: ConfigStage
    mutations: int = 0  # cantidad de overrides/cambios aplicados en esta transición


class ConfigPipelineError(ConfigurationError):
    """Error de pipeline — indica en qué capa ocurrió el fallo.

    Hereda de :exc:`ConfigurationError` para integrarse en la jerarquía
    del bounded context: cualquier ``except ConfigurationError`` en
    ``main.py`` captura errores de pipeline sin import adicional.

    El chain de causa se delega al mecanismo nativo de Python
    (``raise ... from exc`` — PEP 3134). No duplicar con
    ``self.__cause__ = cause`` — redundante y fuente de confusión.
    """

    def __init__(self, stage: ConfigStage, message: str) -> None:
        self.stage = stage
        super().__init__(f"[ConfigPipeline:{stage.name}] {message}")


class ConfigPipeline:
    """
    Pipeline formal de configuración.

    Uso:
        # Dentro de @hydra.main:
        pipeline = ConfigPipeline(cfg)
        app_config = pipeline.run()

    Diseño:
        - Fail-fast en cualquier capa que viole su contrato
        - Trazabilidad: cada transición queda logueada con su stage
        - Orden inmutable: el pipeline no puede reordenar capas
        - Sin efectos secundarios: no muta el DictConfig original de Hydra
    """

    def __init__(self, raw_cfg: DictConfig) -> None:
        self._raw = raw_cfg
        self._transitions: list[ConfigTransition] = []

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def run(self) -> AppConfig:
        """
        Ejecuta el pipeline completo.
        Retorna AppConfig frozen o lanza ConfigPipelineError con el stage que falló.
        """
        cfg = self._l1_hydra_compose()
        cfg, mutations = self._l2_env_override(cfg)
        raw_dict = self._l3_coerce(cfg)
        app_config = self._l4_validate(raw_dict)
        app_config = self._l5_business_rules(app_config)

        logger.info(
            "config_pipeline_complete | env={} dry_run={} transitions={}",
            getattr(getattr(app_config, "environment", None), "name", "?"),
            getattr(getattr(app_config, "safety", None), "dry_run", "?"),
            len(self._transitions),
        )
        return app_config

    @property
    def transitions(self) -> list[ConfigTransition]:
        """Historial de transiciones del pipeline (inmutable post-run)."""
        return list(self._transitions)

    # ------------------------------------------------------------------
    # L1: Hydra compose (ya ocurrió — solo trazamos)
    # ------------------------------------------------------------------

    def _l1_hydra_compose(self) -> DictConfig:
        """L1: Hydra compose.

        La composición ya ocurrió en ``@hydra.main``; este paso:
          1. Verifica que el DictConfig sea accesible.
          2. Valida estructura mínima: claves top-level requeridas (SRP — no lógica).
          3. Traza claves presentes para diagnóstico.

        Fail-fast aquí > ValidationError críptico en L4:
            ``exchanges`` y ``pipeline`` son required sin default en AppConfig;
            detectarlos en L1 produce mensaje accionable con stage=RAW.
        """
        try:
            top_level_keys: list[str] = [str(k) for k in self._raw.keys()]
        except Exception as exc:
            raise ConfigPipelineError(
                ConfigStage.RAW,
                "Hydra compose output inválido o corrupto — DictConfig inaccesible",
            ) from exc

        required_keys = ["exchanges", "pipeline"]
        missing = [k for k in required_keys if k not in self._raw]
        if missing:
            raise ConfigPipelineError(
                ConfigStage.RAW,
                (
                    f"Missing required top-level keys: {missing}. "
                    f"Present: {sorted(top_level_keys)}. "
                    "Verificar config/base.yaml y defaults list en config.yaml."
                ),
            )

        logger.debug(
            "config_pipeline_l1 | keys_count={} top_keys={} required_ok={}",
            len(top_level_keys),
            sorted(top_level_keys),
            required_keys,
        )
        # Guard lazy: OmegaConf.to_yaml() es costoso — solo en DEBUG activo.
        # logger.opt(lazy=True) es la API pública correcta (loguru ≥ 0.5.0).
        logger.opt(lazy=True).debug(
            "config_pipeline_l1_snapshot\n{}",
            lambda: OmegaConf.to_yaml(self._raw),
        )
        self._record(ConfigStage.RAW, ConfigStage.ENV_MUTATED, 0)
        return self._raw

    # ------------------------------------------------------------------
    # L2: OCM_* env override (mutation layer)
    # ------------------------------------------------------------------

    def _l2_env_override(self, cfg: DictConfig) -> tuple[DictConfig, int]:
        """
        L2: Env override.
        OCM_* mutan el DictConfig DESPUÉS de Hydra, ANTES de Pydantic.
        Esta es la ÚNICA fuente autorizada de mutación runtime.
        """
        try:
            from ocm.config.layers.credentials import apply_exchange_credentials
            from ocm.config.layers.env_override import apply_env_overrides

            mutated, mutations = apply_env_overrides(cfg)  # os.environ: correcto en prod
            mutated, cred_injections = apply_exchange_credentials(mutated)
            total_mutations = mutations + cred_injections
            logger.debug(
                "config_pipeline_l2 | ocm_overrides={} cred_injections={}",
                mutations,
                cred_injections,
            )
            self._record(ConfigStage.ENV_MUTATED, ConfigStage.COERCED, total_mutations)
            return mutated, total_mutations
        except ConfigPipelineError:
            raise  # no re-envolver errores de pipeline ya tipados
        except Exception as exc:
            raise ConfigPipelineError(ConfigStage.ENV_MUTATED, str(exc)) from exc

    # ------------------------------------------------------------------
    # L3: OmegaConf → dict (coercion layer)
    # ------------------------------------------------------------------

    def _l3_coerce(self, cfg: DictConfig) -> dict[str, Any]:
        """
        L3: Coerción de tipos.
        OmegaConf → plain Python dict + limpieza de artefactos Hydra.

        Responsabilidades (SSOT de coerción):
          - OmegaConf.to_container: resuelve interpolaciones, convierte a dict nativo
          - _strip_hydra_internals: elimina claves _hydra_* que Hydra inyecta
          - coerce_scalar_values: convierte "" → None y booleans inequívocos (DRY/SSOT — coercion.py)
            int/float delegados a Pydantic L4 — L3 no conoce el tipo de destino
          - throw_on_missing=True: fail-fast si algún ${oc.env:VAR} no está seteado
        """
        try:
            raw_dict: dict[str, Any] = cast(
                dict[str, Any],
                OmegaConf.to_container(cfg, resolve=True, throw_on_missing=True),
            )
            strip_hydra_internals(raw_dict)  # muta in-place — no reasignar
            coerce_scalar_values(raw_dict)  # muta in-place — str→bool/None (SSOT: coercion.py); int/float → Pydantic L4
            # normalize_empty_strings eliminada — absorbida por coerce_scalar_values() (DRY/SSOT)
            logger.debug("config_pipeline_l3 | coerce=ok keys={}", list(raw_dict.keys()))
            self._record(ConfigStage.COERCED, ConfigStage.VALIDATED)
            return raw_dict
        except Exception as exc:
            raise ConfigPipelineError(
                ConfigStage.COERCED,
                "OmegaConf.to_container falló — variable de entorno faltante o interpolación rota",
            ) from exc

    # ------------------------------------------------------------------
    # L4: Pydantic validation (validation only — no business rules)
    # ------------------------------------------------------------------

    def _l4_validate(self, raw_dict: dict[str, Any]) -> AppConfig:
        """
        L4: Validación Pydantic.
        Responsabilidad ÚNICA: tipos y estructura.
        SIN reglas de negocio (esas van en L5).
        """
        try:
            from ocm.config.layers.validation import validate_config

            app_config = validate_config(raw_dict)
            logger.debug("config_pipeline_l4 | pydantic=ok")
            self._record(ConfigStage.VALIDATED, ConfigStage.FROZEN)
            return app_config
        except ConfigPipelineError:
            raise  # no re-envolver errores de pipeline ya tipados
        except Exception as exc:
            raise ConfigPipelineError(ConfigStage.VALIDATED, str(exc)) from exc

    # ------------------------------------------------------------------
    # L5: Business rules (cross-field invariants)
    # ------------------------------------------------------------------

    def _l5_business_rules(self, app_config: AppConfig) -> AppConfig:
        """
        L5: Reglas de negocio.
        Invariantes cross-field que Pydantic no puede expresar.
        Fail-fast: cualquier violación aborta el startup.
        """
        try:
            from ocm.config.layers.rules import apply_business_rules

            apply_business_rules(app_config)
            logger.debug("config_pipeline_l5 | rules=ok")
            return app_config
        except ConfigPipelineError:
            raise  # no re-envolver errores de pipeline ya tipados
        except Exception as exc:
            raise ConfigPipelineError(ConfigStage.FROZEN, str(exc)) from exc

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _record(
        self,
        from_stage: ConfigStage,
        to_stage: ConfigStage,
        mutations: int = 0,
    ) -> None:
        self._transitions.append(ConfigTransition(from_stage, to_stage, mutations))
