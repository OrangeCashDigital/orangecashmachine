# -*- coding: utf-8 -*-
from abc import abstractmethod
from typing import Any

from loguru import logger

from market_data.ports.outbound.kafka_consumer import KafkaMessage
from market_data.ports.outbound.kafka_producer import KafkaProducerPort
from shared.kafka.topics import TOPIC_DLQ


class DlqMixin:
    """
    Mixin para consumidores Kafka que requieren publicar mensajes fallidos a una DLQ.
    """

    @property
    @abstractmethod
    def _dlq(self) -> KafkaProducerPort | None:
        """Productor DLQ configurado."""
        pass

    async def _send_to_dlq(self, msg: KafkaMessage, reason: str) -> None:
        """
        Publica el mensaje fallido en el topic DLQ.
        """
        if self._dlq is None:
            logger.warning("DLQ no configurada. Descartando mensaje fallido: {reason}", reason=reason)
            return

        try:
            # Serializar razón y metadatos del mensaje fallido
            payload = {
                "reason": reason,
                "topic": msg.topic,
                "partition": msg.partition,
                "offset": msg.offset,
                "key": msg.key.decode("utf-8") if msg.key else None,
                "value": msg.value.decode("utf-8") if msg.value else None,
            }
            await self._dlq.send(TOPIC_DLQ, value=payload)
            logger.error("Mensaje enviado a DLQ: {reason} | key={key}", reason=reason, key=payload.get("key"))
        except Exception as e:
            logger.error("Error al enviar a DLQ: {error}", error=str(e))
