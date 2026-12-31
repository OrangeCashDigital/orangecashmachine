# -*- coding: utf-8 -*-
"""
market_data/adapters/outbound/kafka_gap_publisher.py
=====================================================

Adapter Kafka para el control plane de gaps OHLCV.

Responsabilidad
---------------
Serializar y publicar GapDetectedEvent / GapHealedEvent / GapFailedEvent
en el topic `market.gaps` usando aiokafka.

Arquitectura
------------
Implementa GapEventPublisherPort (DIP):
  RepairStrategy ──▶ GapEventPublisherPort ◀── KafkaGapPublisher

Paralelismo con KafkaTradePublisher
------------------------------------
Mismo patrón de lifecycle (start/stop), mismo serializer JSON,
misma configuración de producer (idempotente, acks=all).
Diferencia: la key es "{exchange_id}:{symbol}:{timeframe}" para
asegurar ordering por par en la misma partición.

Topic: market.gaps
------------------
Particionado por key → ordering garantizado por par de trading.
Consumidores previstos: dashboards de observabilidad, alertas,
gap backlog tracker, replay de auditoría.

SafeOps
-------
publish_gap_event es fail-soft: cualquier excepción de aiokafka
se logea y se descarta — RepairStrategy no debe fallar por Kafka.

Serialización
-------------
JSON puro — sin Avro/Schema Registry en esta iteración.
Los campos de los dataclasses son todos primitivos (str, int, float)
→ json.dumps nativo, sin encoders custom.
Extensión futura: reemplazar el body de _serialize por Avro/protobuf
sin cambiar la interfaz del puerto.

Principios
----------
DIP     — implementa GapEventPublisherPort, sin acoplar al dominio
SRP     — solo serializa y publica, no valida ni transforma
SafeOps — fail-soft en publish, fail-fast en start (sin broker = error claro)
KISS    — JSON plano, sin abstracción prematura
"""

from __future__ import annotations

import dataclasses
import json
import time
from collections.abc import Callable
from typing import Any, Optional

from aiokafka import AIOKafkaProducer
from loguru import logger

from market_data.domain.events.gap_events import (
    GapDetectedEvent,
    GapFailedEvent,
    GapHealedEvent,
    OrderBookGapDetectedEvent,
)
from market_data.ports.outbound.gap_event_publisher import GapEvent
from market_data.ports.outbound.gap_publisher_metrics import GapPublisherMetricsPort, NullGapPublisherMetrics
from shared.kafka._base import KafkaAdapterBase
from shared.kafka.headers import normalize_headers

_DEFAULT_TOPIC = "market.gaps"

# Tipo → nombre corto para el campo "event_type" del payload JSON.
# SSOT: un solo lugar donde se define el mapping.
_EVENT_TYPE_NAMES: dict[type, str] = {
    GapDetectedEvent: "gap.detected",
    GapHealedEvent: "gap.healed",
    GapFailedEvent: "gap.failed",
    OrderBookGapDetectedEvent: "orderbook.gap.detected",
}


class KafkaGapPublisher(KafkaAdapterBase):
    """
    Sink Kafka para eventos del control plane de gaps.

    Lifecycle
    ---------
    Gestionado por el composition root (pipeline_factory):
        publisher = KafkaGapPublisher(bootstrap_servers="localhost:9092")
        await publisher.start()
        # inyectar en RepairStrategy via constructor
        await publisher.stop()  # al shutdown del pipeline
    """

    def __init__(
        self,
        bootstrap_servers: str = "",
        topic: str = _DEFAULT_TOPIC,
        headers: Optional[dict[str, str]] = None,
        is_test_env: bool = False,
        on_failure: Optional[Callable[[Exception, GapEvent], None]] = None,
        metrics: Optional[GapPublisherMetricsPort] = None,
        broker_identity: str = "production",
        *,
        producer: Any = None,
    ) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._topic = topic
        self._headers = headers or {}
        self._is_test_env = is_test_env
        self._on_failure = on_failure
        self._metrics = metrics or NullGapPublisherMetrics()
        self._broker_identity = broker_identity
        # AUD-12: producer compartido inyectado por el composition root.
        # Si es None, creamos uno propio (legacy path, backward-compat tests).
        self._injected_producer = producer
        self._producer: AIOKafkaProducer | None = None

    # ── lifecycle ─────────────────────────────────────────────────────────────

    async def start(self) -> None:
        """
        Inicializa el producer Kafka con validación fail-closed.

        Fail-fast: si el broker no está disponible o la configuración
        de test no es segura, lanza inmediatamente.

        AUD-12: si el composition root inyectó un producer compartido,
        lo adoptamos después de validar tópico y broker — el aislamiento
        no depende de que el producer haya sido creado por este adapter.
        """
        # 1. Validación de tópico (fail-closed) — aplica también al inyectado.
        if self._is_test_env and not self._topic.endswith(".test"):
            raise ValueError(
                f"[kafka-gap-publisher] Configuración de test insegura: "
                f"tópico '{self._topic}' no termina en '.test'. Abortando."
            )

        # 2. Verificación activa de identidad del broker (Evidencia de aislamiento)
        from aiokafka.admin import AIOKafkaAdminClient
        from aiokafka.protocol.metadata import MetadataRequest

        cluster_id = None
        admin = AIOKafkaAdminClient(bootstrap_servers=self._bootstrap_servers)
        try:
            await admin.start()
            response = await admin._send_request(MetadataRequest([]))
            cluster_id = getattr(response, "cluster_id", None)

            if self._is_test_env:
                if cluster_id is None:
                    raise ValueError("[kafka-gap-publisher] No se pudo obtener el Cluster ID del broker dedicado.")
                logger.info("[kafka-gap-publisher] Verificando broker dedicado | cluster_id={}", cluster_id)
                if self._broker_identity not in ("any", "production") and cluster_id != self._broker_identity:
                    raise ValueError(
                        f"[kafka-gap-publisher] Broker identity mismatch! "
                        f"Expected: '{self._broker_identity}', Actual: '{cluster_id}'. "
                        "Aisolation failure detected: connecting to wrong cluster."
                    )
        except Exception as exc:
            logger.error("[kafka-gap-publisher] Error de verificación de identidad: {}", str(exc))
            raise ValueError(f"Fallo de aislamiento Kafka: {str(exc)}") from exc
        finally:
            await admin.close()

        # 3. Adoptar producer compartido solo tras pasar el aislamiento.
        if self._injected_producer is not None:
            self._producer = self._injected_producer
            logger.info(
                "[kafka-gap-publisher] started (shared producer) | topic={} headers={}",
                self._topic,
                self._headers,
            )
            return

        # 4. Inicialización del productor real
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self._bootstrap_servers,
            value_serializer=None,
            key_serializer=None,
            enable_idempotence=True,
            acks="all",
        )
        await self._producer.start()
        logger.info(
            "[kafka-gap-publisher] started | brokers={} topic={} headers={} cluster_id={}",
            self._bootstrap_servers,
            self._topic,
            self._headers,
            cluster_id if cluster_id is not None else "unknown",
        )

    async def stop(self) -> None:
        """Flush y cierra el producer limpiamente.

        AUD-12: si el producer es inyectado (compartido), NO lo cerramos
        — su lifecycle pertenece al runtime dueño.
        """
        if self._injected_producer is not None:
            logger.info("[kafka-gap-publisher] stopped (shared producer not owned)")
            return
        if self._producer is not None:
            await self._producer.stop()
            logger.info("[kafka-gap-publisher] stopped.")

    # ── GapEventPublisherPort ─────────────────────────────────────────────────

    async def publish_gap_event(self, event: GapEvent) -> None:
        """
        Publica un evento de gap en market.gaps.

        SafeOps: fail-soft — loguea y descarta cualquier excepción.
        RepairStrategy no puede fallar por un problema de broker.
        """
        if self._producer is None:
            logger.warning(
                "[kafka-gap-publisher] publish_gap_event llamado antes de start() — descartando evento",
                event_type=type(event).__name__,
            )
            return

        try:
            payload = self._serialize(event)
            key = self._routing_key(event)

            standard_headers = self._build_headers(cluster_id=self._broker_identity)
            custom_headers = normalize_headers(self._headers)
            kafka_headers = standard_headers + custom_headers

            await self._producer.send(
                self._topic,
                value=payload,
                key=key,
                headers=kafka_headers,
            )
            self._metrics.event_published(exchange="unknown")
            logger.debug(
                "[kafka-gap-publisher] published | topic={} type={} key={} headers={}",
                self._topic,
                _EVENT_TYPE_NAMES.get(type(event), "unknown"),
                key.decode(),
                self._headers,
            )
        except Exception as exc:
            # SafeOps: nunca propagar al caller (RepairStrategy)
            self._metrics.event_failed(exchange="unknown", reason="write_error")
            if self._on_failure:
                try:
                    self._on_failure(exc, event)
                except Exception as callback_exc:
                    logger.error(
                        "[kafka-gap-publisher] callback failed — ignorando | error={}",
                        str(callback_exc),
                    )
            logger.error(
                "[kafka-gap-publisher] publish failed — descartando | type={} error={}",
                type(event).__name__,
                str(exc),
            )

    # ── serialización ─────────────────────────────────────────────────────────

    def _serialize(self, event: GapEvent) -> bytes:
        """
        JSON plano desde el dataclass.

        Añade `event_type` y `published_at_ms` como campos de envelope
        sin modificar el dataclass de dominio (OCP).
        """
        data = dataclasses.asdict(event)
        data["event_type"] = _EVENT_TYPE_NAMES.get(type(event), "unknown")
        data["published_at_ms"] = int(time.time() * 1000)
        return json.dumps(data, ensure_ascii=False).encode("utf-8")

    @staticmethod
    def _routing_key(event: GapEvent) -> bytes:
        """
        Clave de particionado Kafka.

        Formato: "{exchange_id}:{symbol}:{timeframe}"
        Garantiza ordering por par de trading en la misma partición.
        GapHealedEvent / GapFailedEvent no tienen estos campos directamente
        — se usa gap_event_id como fallback para mantener ordering de ciclo.
        """
        if isinstance(event, GapDetectedEvent):
            key = f"{event.exchange_id}:{event.symbol}:{event.timeframe}"
        elif isinstance(event, OrderBookGapDetectedEvent):
            # OrderBook gaps: ordering por par (sin timeframe — es un stream continuo)
            key = f"{event.exchange_id}:{event.symbol}:orderbook"
        else:
            # GapHealedEvent / GapFailedEvent: ordering por gap_event_id
            key = event.gap_event_id
        return key.encode("utf-8")


# ── NoopGapPublisher — para tests y dry_run ───────────────────────────────────


class NoopGapPublisher:
    """
    Publisher nulo: descarta silenciosamente todos los eventos.

    Uso: tests unitarios, dry_run=True, entornos sin Kafka.
    También útil como default en composition root antes de conectar Kafka.
    """

    async def publish_gap_event(self, event: GapEvent) -> None:  # noqa: D102
        pass

    async def start(self) -> None:  # noqa: D102
        pass

    async def stop(self) -> None:  # noqa: D102
        pass


__all__ = [
    "KafkaGapPublisher",
    "NoopGapPublisher",
]
