#!/usr/bin/env bash
# Purga ohlcv.raw entre suites de test Kafka (higiene, no correctness-critical
# tras el fix KAF-001/R-05). Uso manual — NO se invoca automáticamente en conftest.py.
#
# Broker: Redpanda (Kafka-API compatible). La imagen Redpanda NO incluye
# kafka-topics (CLI de Apache Kafka); la herramienta equivalente es `rpk`.
# REDPANDA_AUTO_CREATE_TOPICS_ENABLED=false (docker-compose.yml) → el tópico
# NO se recrea solo tras el borrado: este script lo recrea explícitamente
# conservando el número de particiones actuales (fallback: 3, el default de
# scripts/provision_kafka_topics.py::DEFAULT_PARTITIONS).
set -euo pipefail
cd "$(dirname "$0")/.."

BROKER="kafka:9092"   # listener INTERNAL desde dentro de la red compose
TOPIC="${1:-ohlcv.raw}" # SSOT default: shared/kafka/topics.py::TOPIC_OHLCV_RAW
FALLBACK_PARTITIONS=3    # alineado con scripts/provision_kafka_topics.py

# 1. Detectar existencia y capturar particiones actuales.
#    `rpk topic describe` de un tópico inexistente sale con código != 0 e
#    imprime "PARTITIONS 0" — ambos son señal de inexistencia.
if DESCRIBE_OUT=$(docker compose exec -T kafka rpk topic describe "$TOPIC" --brokers "$BROKER" 2>/dev/null); then
  PARTITIONS=$(printf '%s\n' "$DESCRIBE_OUT" | awk '$1 == "PARTITIONS" {print $2}')
else
  PARTITIONS=""
fi

# 2. Borrar el tópico solo si existe (rpk informa del estado; sin kafka-topics).
if [ -n "$PARTITIONS" ] && [ "$PARTITIONS" != "0" ]; then
  docker compose exec -T kafka rpk topic delete "$TOPIC" --brokers "$BROKER"
  # 3. Recrear con las particiones capturadas (auto-create está DESACTIVADO en Redpanda).
  docker compose exec -T kafka rpk topic create "$TOPIC" \
    --partitions "$PARTITIONS" --replicas 1 --brokers "$BROKER"
  echo "Tópico $TOPIC purgado y recreado con $PARTITIONS particiones."
else
  # Inexistente (o 0 particiones): crear directamente con el default.
  docker compose exec -T kafka rpk topic create "$TOPIC" \
    --partitions "$FALLBACK_PARTITIONS" --replicas 1 --brokers "$BROKER"
  echo "Tópico $TOPIC no existía — creado con $FALLBACK_PARTITIONS particiones."
fi