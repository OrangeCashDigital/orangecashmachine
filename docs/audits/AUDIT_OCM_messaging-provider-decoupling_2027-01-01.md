# AUDIT_OCM — Desacoplamiento del Proveedor de Mensajería (Kafka → Redpanda)

**Fecha:** 2027-01-01
**Protocolo:** `docs/governance/AUDIT_PROTOCOL.md` v2.1
**Commit base:** `966aa4d` (rama `feat/external-ingestion-normalizers`)
**Estado:** REVALIDADO con evidencia verificada contra código (sustituye versión previa sin evidencia)

## 1. Resumen Ejecutivo

OCM usa **Redpanda v24.2.1** como broker (`docker-compose.yml:389`) a través del **protocolo Kafka**
(consumidor `aiokafka`). La separación arquitectónica por capas es **mayoritariamente correcta**:
Domain, Application y Ports no importan clientes de mensajería. Los hallazgos restantes son de
nomenclatura/deuda coordinada, no de violación de capas.

## 2. Verificación de hallazgos (clasificación obligatoria)

| ID | Hallazgo (versión previa) | Estado | Evidencia verificada |
|----|---------------------------|--------|----------------------|
| MSG-01 | Servicio Docker llamado `kafka` ejecuta Redpanda | **CONFIRMED** (deuda de nomenclatura) | `docker-compose.yml:388-389`: servicio `kafka:` con imagen `docker.redpanda.com/redpandadata/redpanda:v24.2.1`. Renombrar a `redpanda` exige migración coordinada (ver MSG-05). |
| MSG-02 | `_build_kafka_publisher` en pipeline_factory es acoplamiento indebido | **FALSE_POSITIVE** | `packages/market_data/infrastructure/bootstrap/pipeline_factory.py:222` — está en **infrastructure/bootstrap** (Composition Root), que es la capa *legítima* para conocer el adaptador. Imports diferidos dentro del método (líneas 235-239). No viola DIP. |
| MSG-03 | `shared/kafka/` es acoplamiento indebido | **FALSE_POSITIVE** | `shared/kafka/` contiene wire schemas y topics (BC-35, SSOT del bus). El protocolo Kafka-compatible es el contrato de mensajería de OCM; esto es Category B (detalle legítimo de protocolo), no acoplamiento al producto Apache Kafka. |
| MSG-04 | Application/Ports conocen el proveedor | **FALSE_POSITIVE** | Verificado con `grep -rn "^from \|^import "` en `packages/*/domain`, `packages/*/application`, `packages/*/ports`, `shared/`: **cero** imports de `hydra`, `omegaconf`, `aiokafka`, `confluent`. `aiokafka` solo aparece en `adapters/outbound/` y `infrastructure/kafka/` (capa legítima) y en docstrings de ports. |
| MSG-05 | Renombrar servicio `kafka`→`redpanda` es inocuo | **CONFIRMED como riesgo ALTO** | Dependencias del literal `kafka` como hostname DNS: `ocm/config/schema.py:544` (`bootstrap_servers: str = "kafka:9092"`), `docker-compose.yml:395,443` (advertised addr + kafka-ui bootstrap), `tests/market_data/test_composition_root.py:32,106`, `tests/market_data/test_external_composition_root.py:11`, CI. Requiere migración coordinada + decisión humana (ADR). |
| MSG-06 | CI levanta Apache Kafka, no Redpanda | **CONFIRMED** (divergencia infra) | `.github/workflows/ocm-ci.yml:315`: `image: confluentinc/cp-kafka:7.6.0` para el job `integration-tests`. Los tests E2E (`tests/market_data/infrastructure/test_kafka_gap_e2e.py:18`) tienen default de cluster-id de Redpanda (`redpanda.93cba160-...`), pero CI sobreescribe con `OCM_TEST_KAFKA_CLUSTER_ID: "MkU3OEVBNTcwNTJENDM2Qg"` (línea 350). El test funciona con ambos brokers por compatibilidad de protocolo, pero CI prueba contra un producto distinto al de producción. |
| MSG-07 | `test_publisher_e2e_real_kafka` usa broker Kafka antiguo | **FALSE_POSITIVE** | `tests/market_data/infrastructure/test_kafka_gap_e2e.py:36`: el test usa `KAFKA_BOOTSTRAP_SERVERS` (SSOT `ocm/config/env_vars.py`) con default `localhost:9093` = puerto EXTERNAL de Redpanda en compose. Nomenclatura "kafka" = protocolo (Category B); comportamiento correcto. |

## 3. Mapa de dependencias real (verificado)

```
Domain / Application / Ports   →  SIN imports de clientes de mensajería  ✅
Ports (kafka_consumer.py, kafka_producer.py)  →  Protocol puro (typing)  ✅
Adapters (kafka_gap_publisher, kafka_trade_publisher)  →  aiokafka  ✅ legítimo
Infrastructure (kafka/producer, consumer)  →  aiokafka  ✅ legítimo
Composition Roots  →  reciben AppConfig tipado (Pydantic)  ✅
```

## 4. Recomendación (NO ejecutada — requiere decisión humana)

1. **MSG-06 (CI)**: alinear el service container de CI con Redpanda (`docker.redpanda.com/redpandadata/redpanda`)
   o documentar explícitamente la decisión de probar contra cp-kafka. Impacto: solo workflow.
2. **MSG-01/MSG-05 (nomenclatura)**: el renombramiento `kafka`→`redpanda` del servicio compose NO es
   independiente: toca schema Pydantic, kafka-ui, tests y CI. Proponer ADR con migración coordinada.
   No ejecutar sin aprobación humana.

## 5. Reproducibilidad

- commit: `966aa4d` · branch: `feat/external-ingestion-normalizers` · fecha: 2027-01-01
- Comandos: `uv run python scripts/audit_validator.py`; greps de imports citados en §2.
- golden: PASS · resultado: ver §2

AVANCE COMPLETADO