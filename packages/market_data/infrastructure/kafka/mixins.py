# -*- coding: utf-8 -*-
"""
market_data/infrastructure/kafka/mixins.py
==========================================

Comportamiento compartido de envío al DLQ para stream processors Kappa
(``KafkaBronzeWriter`` y ``BookBuilderConsumer``).

Contrato de ``_send_to_dlq``
----------------------------
    async def _send_to_dlq(self, msg, reason, *, retry_on_failure: bool = True) -> bool

- ``True``  : mensaje terminal (sin DLQ configurado por decisión del operador)
              o mensaje enviado al DLQ con éxito → commit permitido.
- ``False`` : fallo de DLQ con ``retry_on_failure=True`` o fallo transitorio
              tras recovery → NO commitear el offset (at-least-once: el
              mensaje se reintenta en el próximo poll en vez de perderse).

Recovery automático
-------------------
El traceback original (#180) mostró ``send_async_skipped — producer not
started`` seguido de ``dlq_send_error``: el productor del DLQ aún no estaba
arrancado y el caller commiteaba igualmente. Ante un error de productor no
iniciado, el mixin llama a ``producer.start()`` una vez y reintenta el envío.
El intento de recovery se contabiliza en
``ocm_kafka_dlq_recovery_attempts_total`` (alerta > 5/h en alerts.yml).

Principios: DRY · SafeOps · at-least-once · SSOT
"""

from __future__ import annotations

from typing import Any, Optional

from market_data.infrastructure.kafka.metrics import KafkaMetrics
from market_data.ports.outbound.kafka_consumer import KafkaMessage
from market_data.ports.outbound.kafka_producer import KafkaProducerPort
from shared.kafka.topics import TOPIC_DLQ

_TRANSIENT_MARKERS: tuple[str, ...] = (
    "producer not started",
    "send_async_skipped",
    "not started",
    "producer is closed",
)


def _is_transient_producer_error(exc: Exception) -> bool:
    """Detecta fallos recoverables por un ``start()`` del producer."""
    text = f"{type(exc).__name__}: {exc}".lower()
    return any(marker in text for marker in _TRANSIENT_MARKERS)


class DlqMixin:
    """Mixin de envío al DLQ con recovery y señal de commit para consumidores."""

    def _dlq_producer(self) -> Optional[KafkaProducerPort]:
        """DLQ dedicado si existe; si no, el producer de salida del consumidor."""
        dedicated = getattr(self, "_dlq", None)
        if dedicated is not None:
            return dedicated
        return getattr(self, "_producer", None)

    def _dlq_metrics(self) -> Optional[KafkaMetrics]:
        return getattr(self, "_raw_metrics", None) or getattr(self, "_metrics", None)

    def _dlq_component(self) -> str:
        return type(self).__name__

    async def _send_to_dlq(
        self,
        msg: KafkaMessage,
        reason: str,
        *,
        retry_on_failure: bool = True,
    ) -> bool:
        """
        Envía un mensaje no procesable al DLQ. SafeOps — nunca lanza.

        Returns
        -------
        bool — ``True`` si el caller puede commitear el offset;
               ``False`` si el mensaje debe reintentarse (NO commit).
        """
        log: Any = getattr(self, "_log")
        metrics = self._dlq_metrics()
        producer = self._dlq_producer()
        offset = getattr(msg, "offset", "unknown")
        topic = getattr(msg, "topic", "unknown")

        if producer is None:
            # Sin DLQ configurado: decisión explícita del operador, mensaje
            # terminal (no hay backend al que reintentar).
            log.warning(
                "dlq_unavailable — mensaje descartado sin DLQ configurado",
                reason=reason,
                offset=offset,
                original_topic=topic,
            )
            if metrics is not None:
                metrics.event_failed(reason="dlq_unavailable")
            return True

        headers = {"reason": reason, "original_topic": topic}
        try:
            await producer.produce(topic=TOPIC_DLQ, value=msg.value, headers=headers)
        except Exception as exc:
            if not _is_transient_producer_error(exc):
                log.error(
                    "dlq_send_error — mensaje no confirmado en DLQ",
                    reason=reason,
                    offset=offset,
                    original_topic=topic,
                    error=str(exc),
                )
                if metrics is not None:
                    metrics.event_failed(reason="dlq_send_error")
                return not retry_on_failure

            # Recovery: productor no arrancado. Contabilizar siempre que se
            # intente (alerta > 5/h) y reintentar UNA vez tras start().
            if metrics is not None:
                metrics.dlq_recovery_attempt(component=self._dlq_component())
            log.warning(
                "dlq_recovery_attempt — producer not started, reintentando tras start()",
                reason=reason,
                offset=offset,
                original_topic=topic,
                error=str(exc),
            )
            try:
                await producer.start()
                await producer.produce(topic=TOPIC_DLQ, value=msg.value, headers=headers)
            except Exception as retry_exc:
                log.error(
                    "dlq_send_error — recovery agotado, NO se commitea el offset",
                    reason=reason,
                    offset=offset,
                    original_topic=topic,
                    error=str(retry_exc),
                )
                if metrics is not None:
                    metrics.event_failed(reason="dlq_send_error")
                return False

        if metrics is not None:
            metrics.event_failed(reason="dlq_sent")
        return True


__all__ = ["DlqMixin", "_is_transient_producer_error"]
