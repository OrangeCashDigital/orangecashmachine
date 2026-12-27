# ==============================================================================
# OrangeCashMachine — L5: Business Rules Layer
# ==============================================================================
#
# RESPONSABILIDAD ÚNICA:
#   Invariantes cross-field que Pydantic field validators no pueden expresar
#   porque involucran múltiples secciones de config.
#
# PRINCIPIOS:
#   - Fail-fast: cualquier violación lanza ConfigRuleViolation → startup abortado
#   - Cada regla tiene nombre, descripción y mensaje de error accionable
#   - Las reglas son funciones puras — sin efectos secundarios
#   - Agregar reglas aquí, NUNCA en validators de Pydantic models
#
# CÓMO AGREGAR UNA REGLA:
#   1. Definir función _rule_<nombre>(cfg: AppConfig) -> None
#   2. Agregarla a la lista _rules en apply_business_rules() en orden lógico
#      (el orden es semántico: la más importante primero)
#   3. Documentar qué viola y cómo corregirlo en el mensaje de error
# ==============================================================================

from __future__ import annotations

from typing import TYPE_CHECKING

from loguru import logger

from ocm.config.loader.exceptions import ConfigValidationError

if TYPE_CHECKING:
    from ocm.config.schema import AppConfig  # SSOT — schema.py, no models


__all__ = ["ConfigRuleViolation", "apply_business_rules"]


class ConfigRuleViolation(ConfigValidationError):
    """Violación de regla de negocio cross-field en config.

    Hereda de :exc:`ConfigValidationError` — las violaciones de reglas
    de negocio son exactamente errores de validación semántica.
    Catcheable como ``ConfigurationError`` desde main.py.

    Siempre fail-fast — el sistema NO debe arrancar con config inválida.
    """

    def __init__(self, rule: str, message: str, fix: str) -> None:
        self.rule = rule
        self.fix = fix
        super().__init__(f"\n[ConfigRule:{rule}] {message}\n  → FIX: {fix}")


def apply_business_rules(cfg: "AppConfig") -> None:
    """
    Aplica todas las reglas de negocio en orden.
    Fail-fast: la primera violación aborta — no acumula errores.

    Para acumulación de errores en el futuro:
        Cambiar a lista + raise al final (pero fail-fast es correcto aquí).
    """
    _rules = [
        _rule_production_never_dry_run,
        _rule_resample_source_in_historical,
        _rule_order_range_coherent,
        _rule_max_backfill_production,
        _rule_require_confirmation_in_prod,
        _rule_production_requires_kafka_publisher,
        _rule_test_requires_explicit_broker_identity,
        _rule_exchange_credentials_for_env,
    ]
    for rule in _rules:
        rule(cfg)

    logger.debug("config_pipeline_l5 | rules=ok rules_verified={}", len(_rules))


# ------------------------------------------------------------------------------
# Reglas individuales
# ------------------------------------------------------------------------------


def _rule_production_never_dry_run(cfg: "AppConfig") -> None:
    """
    REGLA: production + dry_run=True es una contradicción peligrosa.

    dry_run=True en producción significa que el sistema parece operar
    pero silenciosamente NO escribe datos reales. Esto puede pasar
    desapercibido durante horas.
    """
    if cfg.environment.name == "production" and cfg.safety.dry_run:
        raise ConfigRuleViolation(
            rule="PRODUCTION_DRY_RUN",
            message=(
                "environment.name=production con safety.dry_run=True. "
                "Producción operaría en modo simulado silenciosamente."
            ),
            fix="Setear safety.dry_run=false en env/production.yaml o via CLI.",
        )


def _rule_resample_source_in_historical(cfg: "AppConfig") -> None:
    """
    REGLA: resample.source_tf debe estar en historical.timeframes.

    Si ResamplePipeline intenta resamplear desde 1m pero historical
    no descarga 1m, el pipeline produce datos vacíos silenciosamente.
    """
    # Guard: campos pueden ser None si config está incompleta — Pydantic L4
    # debería haberlo detectado, pero reglas son la última línea de defensa.
    source_tf = cfg.pipeline.resample.source_tf
    historical_tfs = cfg.pipeline.historical.timeframes

    if source_tf is None or historical_tfs is None:
        return  # incomplitud ya detectada en L4 — no duplicar error

    if source_tf not in historical_tfs:
        raise ConfigRuleViolation(
            rule="RESAMPLE_SOURCE_CONSISTENCY",
            message=(
                f"pipeline.resample.source_tf={source_tf!r} "
                f"no está en pipeline.historical.timeframes={historical_tfs}. "
                "ResamplePipeline no tendría datos fuente."
            ),
            fix=(
                f"Agregar {source_tf!r} a pipeline.historical.timeframes "
                f"o cambiar resample.source_tf a uno de {historical_tfs}."
            ),
        )


def _rule_order_range_coherent(cfg: "AppConfig") -> None:
    """
    REGLA: max_order_usd debe ser estrictamente mayor que min_order_usd.
    """
    risk_order = cfg.risk.order
    if risk_order.max_order_usd <= risk_order.min_order_usd:
        raise ConfigRuleViolation(
            rule="ORDER_RANGE",
            message=(
                f"risk.order.max_order_usd ({risk_order.max_order_usd}) "
                f"no es mayor que min_order_usd ({risk_order.min_order_usd})."
            ),
            fix="Setear max_order_usd > min_order_usd en config/risk/risk.yaml.",
        )


def _rule_max_backfill_production(cfg: "AppConfig") -> None:
    """
    REGLA: producción no puede tener max_backfill_days > 90.
    Previene reingestiones masivas accidentales en producción.
    """
    if cfg.environment.name == "production" and cfg.safety.max_backfill_days > 90:
        raise ConfigRuleViolation(
            rule="PRODUCTION_BACKFILL_LIMIT",
            message=(
                f"safety.max_backfill_days={cfg.safety.max_backfill_days} supera el límite de 90 días en producción."
            ),
            fix="Reducir safety.max_backfill_days ≤ 90 en env/production.yaml.",
        )


def _rule_require_confirmation_in_prod(cfg: "AppConfig") -> None:
    """
    REGLA: producción debe tener require_confirmation=True.
    Protección contra ejecución accidental de operaciones destructivas.
    """
    if cfg.environment.name == "production" and not cfg.safety.require_confirmation:
        raise ConfigRuleViolation(
            rule="PRODUCTION_REQUIRE_CONFIRMATION",
            message="safety.require_confirmation=False en environment=production.",
            fix="Setear safety.require_confirmation=true en env/production.yaml.",
        )


def _rule_production_requires_kafka_publisher(cfg: "AppConfig") -> None:
    """
    REGLA: producción no puede arrancar con integrations.kafka.enabled=False.

    F-031: si Kafka está deshabilitado en producción, ConcretePipelineFactory
    no puede construir un publisher real y OHLCVPipeline rechaza el fallback a
    NullOHLCVPublisher con RuntimeError — pero ese fallo ocurre recién al
    construir el pipeline, no al arrancar. Esta regla lo adelanta a config-load
    (L5), con mensaje accionable, en vez de esperar al primer intento de wiring.
    No reemplaza el guard de pipeline_factory.py (ese sigue cubriendo el caso
    de Kafka habilitado pero el broker caído en runtime).
    """
    if cfg.environment.name == "production" and not cfg.integrations.kafka.enabled:
        raise ConfigRuleViolation(
            rule="PRODUCTION_REQUIRES_KAFKA_PUBLISHER",
            message=(
                "environment.name=production con integrations.kafka.enabled=False. "
                "OHLCVPipeline no puede construir un publisher real y rechaza "
                "el fallback a NullOHLCVPublisher en producción (F-031)."
            ),
            fix="Setear integrations.kafka.enabled=true en env/production.yaml.",
        )


# Centinelas que desactivan el Broker Lock en KafkaGapPublisher (#296).
# Copia local deliberada: ocm.config no debe importar de packages/.
_BROKER_LOCK_SENTINELS = frozenset({"any", "production"})


def _rule_test_requires_explicit_broker_identity(cfg: "AppConfig") -> None:
    """
    REGLA: en environment=test con Kafka habilitado, broker_identity no puede
    ser un centinela ("any"/"production"): el Broker Lock quedaría desactivado
    y un test podría escribir en el broker de producción (#296).
    """
    if cfg.environment.name != "test" or not cfg.integrations.kafka.enabled:
        return
    identity = cfg.integrations.kafka.broker_identity
    if identity in _BROKER_LOCK_SENTINELS:
        raise ConfigRuleViolation(
            rule="TEST_REQUIRES_EXPLICIT_BROKER_IDENTITY",
            message=(
                f"integrations.kafka.broker_identity={identity!r} en environment=test "
                "con kafka.enabled=true: el Broker Lock queda desactivado."
            ),
            fix="Setear broker_identity al cluster id real del broker de test "
            "(OCM_TEST_KAFKA_CLUSTER_ID) en config/env/test.yaml.",
        )


def _rule_exchange_credentials_for_env(cfg: "AppConfig") -> None:
    """
    REGLA: en production, todo exchange habilitado debe tener credenciales y,
    si requiere passphrase, la passphrase. En dev/test, solo logger.warning.

    Reemplaza al validator mode="after" ExchangeConfig.validate_credentials (#284).
    El entorno activo se lee de ``cfg.environment.name`` (SSOT ya resuelto por
    L1..L4), NO de os.environ — así el schema no depende del proceso.

    Fail-fast en prod coherente con el resto de reglas L5.
    """
    env = cfg.environment.name
    is_prod = env == "production"

    for exc in cfg.exchanges:
        if not exc.enabled:
            continue

        if not exc.has_credentials:
            msg = f"Exchange '{exc.name.value}' is enabled but credentials are missing."
            if is_prod:
                raise ConfigRuleViolation(
                    rule="PRODUCTION_EXCHANGE_CREDENTIALS",
                    message=f"{msg} Env={env}.",
                    fix=(
                        f"Setear {exc.name.value.upper()}_API_KEY y "
                        f"{exc.name.value.upper()}_API_SECRET, o deshabilitar "
                        f"el exchange en config/exchanges/{exc.name.value}.yaml."
                    ),
                )
            logger.warning(
                "config_l5_exchange_credentials | env={} exchange={} msg={}",
                env,
                exc.name.value,
                msg,
            )

        if exc.requires_passphrase and not exc.has_passphrase:
            msg = f"Exchange '{exc.name.value}' requires a passphrase."
            if is_prod:
                raise ConfigRuleViolation(
                    rule="PRODUCTION_EXCHANGE_PASSPHRASE",
                    message=f"{msg} Env={env}.",
                    fix=(
                        f"Setear {exc.name.value.upper()}_PASSPHRASE, o deshabilitar "
                        f"el exchange en config/exchanges/{exc.name.value}.yaml."
                    ),
                )
            logger.warning(
                "config_l5_exchange_passphrase | env={} exchange={} msg={}",
                env,
                exc.name.value,
                msg,
            )
