# -*- coding: utf-8 -*-
"""
market_data/infrastructure/kafka/bronze_writer.py
==================================================

KafkaBronzeWriter — stream processor Kappa.

Responsabilidad
---------------
Consumir mensajes del tópico ohlcv.raw y escribirlos a Iceberg Bronze.
Es el punto central de la arquitectura Kappa: Kafka → Bronze.

Flujo
-----
  Kafka: ohlcv.raw
      ↓  poll()
  deserialize() → EventPayload (shared.kafka.schemas.ohlcv — SSOT)
      ↓
  dedup check via event_id (L1 en memoria → L2 durable si hay store)
      ↓
  BronzeStorage.append(exchange=event.exchange)  ← exchange del wire, no del constructor
      ↓  solo si el write fue exitoso:
  mark_seen durable (L1 + L2) — el event_id queda registrado
      ↓
  commit() offset — at-least-once garantizado

Idempotencia (B-19)
-------------------
  L1 SeenFilter (en memoria)  — cache/O(1), muere con el proceso
  L2 durable (DeduplicationStoreProtocol, p.ej. RedisCursorStore) — sobrevive
  reinicios y es la autoridad de "ya procesado" cuando está disponible.
  CompositeSeenFilter combina ambos: L1 hit → skip sin round-trip; L1 miss →
  consulta L2.

  Nota: el contrato DeduplicationStoreProtocol es check-then-set (get_raw +
  set_raw). No es una reclamación atómica SETNX — ante dos procesos concurrentes
  puede haber un duplicado temporal, nunca pérdida silenciosa (fail-open).

  Orden de operaciones (crítico — mark AFTER write):
    dedup check → write Bronze → mark_seen durable (solo si el write OK).
  Un fallo del write NO marca el event_id → el retry puede reintentar.
  La ventana "write exitoso → crash antes de mark_seen" puede producir un
  duplicado recuperable en el retry (at-least-once + dedup durable), nunca
  pérdida silenciosa.

Semántica at-least-once
-----------------------
  CASO A — error de Bronze write:
    No se commitea → se reintenta en el próximo poll.
    El event_id NO queda marcado (mark-after-write) → el retry reintenta.
    Si el write llegó a persistir pero el proceso murió antes del mark,
    el retry escribe un duplicado que el dedup L2 detecta en la siguiente
    lectura (o Iceberg merge-on-read en Silver).

  CASO B — mensaje no deserializable o vacío:
    Va al DLQ → se cuenta como "handled" → sí se commitea.
    No tiene sentido reintentar un mensaje corrupto.

  Implementación: commit si write_errors == 0.

Fixes aplicados
---------------
B-NEW-01: self._producer.send_async() → produce() (método canónico del port)
B-NEW-02: DLQ usa produce() — método canónico del port
B-NEW-03: deserialize desde shared.kafka.serializer (SSOT de wire format)
B-NEW-04: at-least-once correcto — no commitear si hubo write_errors > 0
B-NEW-05: topics desde shared.kafka.topics (SSOT)
B-NEW-06: exchange propagado desde event.exchange al append() de BronzeStorage

Principios: SRP · DIP · SafeOps · Kappa · at-least-once · SSOT
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Optional, Union

import polars as pl
from loguru import logger

from market_data.infrastructure.kafka.dedup import (
    CompositeSeenFilter,
    DeduplicationStoreProtocol,
    SeenFilter,
)
from market_data.infrastructure.kafka.metrics import KafkaMetrics
from market_data.infrastructure.kafka.mixins import DlqMixin
from market_data.infrastructure.storage.bronze.bronze_storage import BronzeStorage
from market_data.ports.outbound.kafka_consumer import KafkaConsumerPort, KafkaMessage
from market_data.ports.outbound.kafka_producer import KafkaProducerPort
from shared.kafka.schemas.ohlcv import EventPayload

# SSOT del wire format — shared, no local
from shared.kafka.serializer import deserialize as _shared_deserialize
from shared.kafka.topics import TOPIC_DLQ


class KafkaBronzeWriter(DlqMixin):
    """
    Stream processor: ohlcv.raw → Iceberg Bronze.

    Parámetros
    ----------
    consumer         : KafkaConsumerPort — fuente de mensajes
    bronze_storage   : BronzeStorage — escritura Bronze (DIP)
    dlq_producer     : KafkaProducerPort opcional — mensajes no procesables
    dedup_store      : DeduplicationStoreProtocol opcional — L2 durable
                       (p.ej. RedisCursorStore). None → solo L1 en memoria
                       (fail-soft: sin backend no se bloquea el pipeline).
    poll_timeout_ms  : tiempo de espera por poll en ms
    max_poll_records : máximo de mensajes por ciclo
    """

    def __init__(
        self,
        consumer: KafkaConsumerPort,
        bronze_storage: BronzeStorage,
        dlq_producer: Optional[KafkaProducerPort] = None,
        metrics: Optional[KafkaMetrics] = None,
        dedup_store: Optional[DeduplicationStoreProtocol] = None,
        poll_timeout_ms: int = 1_000,
        max_poll_records: int = 500,
    ) -> None:
        self._consumer = consumer
        self._bronze = bronze_storage
        self._dlq = dlq_producer
        self._metrics: KafkaMetrics = metrics or KafkaMetrics()
        self._poll_timeout_ms = poll_timeout_ms
        self._max_poll_records = max_poll_records
        if dedup_store is not None:
            # L1 (memoria) como cache + L2 (durable) como autoridad.
            self._dedup: Union[SeenFilter, CompositeSeenFilter] = CompositeSeenFilter(
                store=dedup_store, max_size=10_000
            )
        else:
            self._dedup = SeenFilter(max_size=10_000)
        self._running = False
        self._log = logger.bind(component="KafkaBronzeWriter")

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Arranca consumer + DLQ. DLQ primero: si falla deserialización
        antes de que el DLQ esté listo, el bug #188 vuelve a morder."""
        if self._dlq is not None:
            try:
                await self._dlq.start()
            except Exception as exc:
                self._log.error("dlq_producer_start_failed", error=str(exc))
        await self._consumer.start()
        self._running = True
        self._log.info("bronze_writer_started", dlq_ready=self._dlq is not None)

    async def stop(self) -> None:
        """Detiene el loop y cierra consumer + DLQ. SafeOps."""
        self._running = False
        await self._consumer.close()
        if self._dlq is not None:
            try:
                await self._dlq.stop()
            except Exception as exc:
                # SafeOps: fallo cerrando DLQ no debe impedir shutdown.
                self._log.warning("dlq_producer_close_error", error=str(exc))
        self._log.info("bronze_writer_stopped")

    # ------------------------------------------------------------------
    # Main loop
    # ------------------------------------------------------------------

    async def run(self) -> None:
        """
        Loop principal. Corre hasta que stop() o CancelledError.

        Cada iteración:
          1. poll() → mensajes
          2. procesar cada mensaje
          3. commit() SOLO si write_errors == 0 (at-least-once correcto)
        """
        self._log.info("bronze_writer_loop_started")
        while self._running:
            try:
                await self._run_once()
            except asyncio.CancelledError:
                # PO-03: propagar — el caller (main._bronze_writer_loop)
                # necesita ver CancelledError para ejecutar writer.stop()
                # → consumer.close() + dlq.stop(). Absorberla con break
                # dejaba AIOKafkaProducer sin cerrar (Task was destroyed).
                raise
            except Exception as exc:
                # Fail-soft: loguear y continuar — no detener el loop
                self._log.error("bronze_writer_loop_error", error=str(exc))
                await asyncio.sleep(1.0)

    async def run_once(self) -> tuple[int, int]:
        """Una iteración del loop. Útil para tests. Retorna (procesados, fallidos)."""
        return await self._run_once()

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    async def _run_once(self) -> tuple[int, int]:
        messages = await self._consumer.poll(
            timeout_ms=self._poll_timeout_ms,
            max_records=self._max_poll_records,
        )
        if not messages:
            return 0, 0

        handled = 0
        processed = 0
        write_errors = 0
        dlq_failures = 0
        groups: dict[tuple[str, str, str], list[tuple[EventPayload, pl.DataFrame]]] = {}
        seen_in_batch: set[str] = set()

        # Fase 1: deserializar, dedup y validar (sin tocar Iceberg)
        for msg in messages:
            prepared = await self._prepare_message(msg, seen_in_batch)
            if prepared is None:
                handled += 1
                continue
            if prepared == "dlq_error":
                dlq_failures += 1
                continue
            event, df = prepared
            seen_in_batch.add(event.event_id)
            groups.setdefault((event.exchange, event.symbol, event.timeframe), []).append((event, df))

        # Fase 2: UN append (= un commit Iceberg) por grupo
        for (exchange, symbol, timeframe), items in groups.items():
            big = pl.concat([df for _, df in items], how="vertical_relaxed")
            try:
                await asyncio.to_thread(
                    self._bronze.append,
                    df=big,
                    symbol=symbol,
                    timeframe=timeframe,
                    exchange=exchange,
                    run_id=items[0][0].event_id,
                )
            except Exception as exc:
                write_errors += len(items)
                self._log.error(
                    "bronze_write_error | {exchange} {symbol} {timeframe} | msgs={n} error={error}",
                    exchange=exchange,
                    symbol=symbol,
                    timeframe=timeframe,
                    n=len(items),
                    error=str(exc),
                )
                continue  # B-19: sin mark_seen -> el retry reintenta
            for event, _ in items:
                self._dedup.mark_seen(event.event_id)
            processed += len(items)

        failures = write_errors + dlq_failures
        if failures == 0 and (processed + handled) > 0:
            await self._consumer.commit()
        elif failures > 0:
            self._log.bind(
                write_errors=write_errors,
                dlq_failures=dlq_failures,
                processed=processed,
                handled=handled,
            ).warning("bronze_writer_commit_skipped — write/DLQ errors en batch, se reintentará en el próximo poll")

        self._log.bind(
            processed=processed,
            handled=handled,
            write_errors=write_errors,
            dlq_failures=dlq_failures,
            total=len(messages),
            commits=len(groups),
        ).debug("bronze_writer_cycle")

        return processed, failures

    async def _prepare_message(
        self, msg: KafkaMessage, seen_in_batch: set[str]
    ) -> "tuple[EventPayload, pl.DataFrame] | str | None":
        """
        None  = mensaje handled (DLQ OK / dedup / vacío).
        "dlq_error" = fallo DLQ → NO commitear offset.
        tuple = (event, df) listo para escribir.
        """
        try:
            event: EventPayload = _shared_deserialize(msg.value, EventPayload)
        except Exception as exc:
            self._log.warning(
                "bronze_writer_deserialize_error | offset={offset} | error={error}",
                offset=msg.offset,
                error=str(exc),
            )
            if not await self._send_to_dlq(msg, reason=f"deserialize_error:{exc}"):
                return "dlq_error"
            return None

        if event.event_id in seen_in_batch or self._dedup.is_duplicate(event.event_id):
            self._log.bind(event_id=event.event_id).debug("bronze_writer_dedup_skip")
            return None

        if not event.bars:
            self._log.bind(event_id=event.event_id).warning("bronze_writer_empty_bars — descartado")
            if not await self._send_to_dlq(msg, reason="empty_bars"):
                return "dlq_error"
            return None

        df = pl.DataFrame(
            [
                {
                    "timestamp": datetime.fromtimestamp(b.ts / 1000, tz=timezone.utc),
                    "open": b.open,
                    "high": b.high,
                    "low": b.low,
                    "close": b.close,
                    "volume": b.volume,
                }
                for b in event.bars
            ]
        )
        return event, df

    async def _process_message(self, msg: KafkaMessage) -> str:
        """
        Procesa un mensaje individual.

        Returns
        -------
        "written"     : escrito a Bronze → cuenta para commit.
        "handled"     : DLQ OK / dedup / bars vacío → cuenta para commit.
        "dlq_error"   : fallo DLQ → NO commitear el batch.
        "write_error" : fallo Bronze → NO commitear el batch.
        """
        # ── Deserializar — SSOT: shared.kafka.serializer ──────────────
        try:
            event: EventPayload = _shared_deserialize(msg.value, EventPayload)
        except Exception as exc:
            self._log.warning(
                "bronze_writer_deserialize_error | offset={offset} | error={error}",
                offset=msg.offset,
                error=str(exc),
            )
            return "handled" if await self._send_to_dlq(msg, reason=f"deserialize_error:{exc}") else "dlq_error"

        # ── Dedup check (L1 → L2 durable si está disponible) ──────────
        # B-19: NO marcar aquí. El mark_seen durable ocurre SOLO después
        # del write exitoso — un fallo del write NO debe consumir el
        # event_id de forma irreversible (el retry debe poder reintentar).
        if self._dedup.is_duplicate(event.event_id):
            self._log.bind(event_id=event.event_id).debug("bronze_writer_dedup_skip")
            return "handled"

        # ── Validar barras ────────────────────────────────────────────
        if not event.bars:
            self._log.bind(event_id=event.event_id).warning("bronze_writer_empty_bars — descartado")
            return "handled" if await self._send_to_dlq(msg, reason="empty_bars") else "dlq_error"

        # ── Construir DataFrame ───────────────────────────────────────
        df = pl.DataFrame(
            [
                {
                    "timestamp": datetime.fromtimestamp(b.ts / 1000, tz=timezone.utc),
                    "open": b.open,
                    "high": b.high,
                    "low": b.low,
                    "close": b.close,
                    "volume": b.volume,
                }
                for b in event.bars
            ]
        )

        # ── Escribir a Bronze — exchange del wire, no del constructor ─
        # BUG-5 fix: el exchange correcto viene en event.exchange.
        # BronzeStorage fue construido sin exchange (main.py) → "unknown".
        # Pasarlo explícito aquí garantiza la partición correcta en Iceberg.
        try:
            await asyncio.to_thread(
                self._bronze.append,
                df=df,
                symbol=event.symbol,
                timeframe=event.timeframe,
                exchange=event.exchange,  # FIX B-NEW-06
                run_id=event.event_id,
            )
        except Exception as exc:
            self._log.error(
                "bronze_write_error | {exchange} {symbol} {timeframe} | error={error}",
                event_id=event.event_id,
                exchange=event.exchange,
                symbol=event.symbol,
                timeframe=event.timeframe,
                error=str(exc),
            )
            # B-19: write fallido → event_id NO marcado → el retry reintenta.
            return "write_error"

        # ── mark_seen durable SOLO tras write exitoso (B-19) ──────────
        # Ventana residual: write persistido + crash antes de este mark →
        # el retry puede escribir un duplicado recuperable (at-least-once
        # + dedup durable). Nunca pérdida silenciosa.
        self._dedup.mark_seen(event.event_id)
        self._log.bind(
            event_id=event.event_id,
            exchange=event.exchange,
            symbol=event.symbol,
            timeframe=event.timeframe,
            bars=len(event.bars),
            source=event.source,
        ).info("bronze_written")
        return "written"

    async def _send_to_dlq(self, msg: KafkaMessage, reason: str) -> None:
        """
        Envía mensaje no procesable al DLQ. SafeOps — nunca lanza.

        Garantías
        ---------
        - dlq=None : log WARNING observable + métrica dlq_unavailable.
          El mensaje se descarta — decisión explícita de operador.
        - produce() falla : log ERROR (pérdida de datos) + métrica
          dlq_send_error. El mensaje se pierde sin recuperación.
        """
        _offset = getattr(msg, "offset", "unknown")
        _topic = getattr(msg, "topic", "unknown")

        if self._dlq is None:
            # Sin DLQ configurado — pérdida aceptada, pero debe ser visible.
            self._log.warning(
                "dlq_unavailable — mensaje descartado sin DLQ configurado",
                reason=reason,
                offset=_offset,
                original_topic=_topic,
            )
            self._metrics.event_failed(reason="dlq_unavailable")
            return

        try:
            await self._dlq.produce(
                topic=TOPIC_DLQ,
                value=msg.value,
                headers={"reason": reason, "original_topic": _topic},
            )
            # Contabilizar como dlq_sent — permite alertar sobre volumen DLQ.
            self._metrics.event_failed(reason="dlq_sent")
        except Exception as exc:
            # ERROR — no WARNING: este mensaje se pierde sin recuperación.
            # Alertar inmediatamente. Si el DLQ falla consistentemente,
            # considerar detener el consumer para evitar pérdida masiva.
            self._log.error(
                "dlq_send_error — mensaje perdido sin recuperación posible",
                reason=reason,
                offset=_offset,
                original_topic=_topic,
                error=str(exc),
            )
            self._metrics.event_failed(reason="dlq_send_error")


__all__ = ["KafkaBronzeWriter"]
