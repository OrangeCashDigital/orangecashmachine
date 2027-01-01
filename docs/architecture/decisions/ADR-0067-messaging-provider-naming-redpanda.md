# ADR-0067: Alinear nomenclatura de mensajería con el proveedor Redpanda

**Estado:** Propuesto — PENDIENTE DE APROBACIÓN HUMANA (no ejecuta cambios de infraestructura)
**Fecha:** 2027-01-01
**Bounded context(s) afectado(s):** shared | market_data | trading | ocm | infraestructura (docker-compose, CI)

## Contexto

Hechos verificados (evidencia en `docs/audits/AUDIT_OCM_messaging-provider-decoupling_2027-01-01.md`):

1. `docker-compose.yml` (cambio staged del humano, sin commitear) reemplazó
   `confluentinc/cp-kafka:7.6.1` + Zookeeper por `docker.redpanda.com/redpandadata/redpanda:v24.2.1`
   (líneas 388-389 del árbol de trabajo), **conservando el nombre de servicio `kafka`** y
   `container_name: ocm_kafka`.
2. El consumidor de la aplicación es `aiokafka` (cliente del protocolo Kafka), presente solo en
   `adapters/outbound/` e `infrastructure/kafka/` — capa legítima. Domain/Application/Ports no
   importan clientes de mensajería (verificado por grep + BC-09/BC-41/BC-51 KEPT).
3. CI (`.github/workflows/ocm-ci.yml:315`) levanta `confluentinc/cp-kafka:7.6.0` como service
   container para `integration-tests` — prueba contra un producto distinto al de producción local.
4. `scripts/reset_kafka_test_topic.sh:7-8` ejecuta `kafka-topics` dentro del contenedor `kafka`;
   la imagen Redpanda no incluye ese binario (usa `rpk`). El script está roto desde la migración.
   Además su premisa ("AUTO_CREATE lo recrea") contradice `REDPANDA_AUTO_CREATE_TOPICS_ENABLED: "false"`.
5. El DNS interno `kafka:9092` es referencia de: `ocm/config/schema.py:544` (default
   `bootstrap_servers`), `config/env/production.yaml:44`, `docker-compose.yml` (advertised addr,
   kafka-ui bootstrap), `tests/market_data/test_composition_root.py:32,106`,
   `tests/market_data/test_external_composition_root.py:11`.
6. Las referencias `kafka` en `shared/kafka/` (wire schemas, topics — BC-35/BC-29/BC-32/BC-47) son
   **protocolo**, no producto: no deben renombrarse.

## Problema

Tres deudas distintas bajo un mismo paraguas nominal:

- **D1 (CI):** los tests de integración corren contra Apache Kafka; producción local corre Redpanda.
  Divergencia de infraestructura validada (MSG-06).
- **D2 (script roto):** `scripts/reset_kafka_test_topic.sh` no funciona contra la imagen Redpanda.
- **D3 (nomenclatura):** el servicio Docker se llama `kafka` pero ejecuta Redpanda (MSG-01/05).

## Alternativas evaluadas

1. **A — Rename total** (servicio `redpanda`, env `REDPANDA_*`, config `integrations.messaging`):
   ventaja: nomenclatura 100% honesta. Costo-riesgo: ALTO — toca schema Pydantic (SSOT),
   `.env.example`, config Hydra, kafka-ui, 2+ tests, CI y documentación en un solo movimiento;
   rompe compatibilidad con despliegues existentes.
2. **B — Rename del servicio con alias DNS `kafka`** (servicio `redpanda`,
   `networks: ocm_internal: aliases: [kafka]`): ventaja — contenedor/servicio honestos y CERO
   cambios en clientes/config/tests (el DNS `kafka:9092` sigue resolviendo). Costo-riesgo: BAJO-MEDIO
   — actualizar compose, healthcheck interno y documentación; los consumers no se enteran.
3. **C — Status quo** (servicio se llama `kafka`): ventaja: cero trabajo. Costo: la deuda D3
   persiste y se documenta como accepted.

Nota: D1 y D2 son independientes de A/B/C y deben resolverse primero.

## Decisión recomendada (pendiente de aprobación)

1. **D2 — IMPLEMENTADO 2027-01-01** (fix de script roto, authorized por misión explícita):
   `scripts/reset_kafka_test_topic.sh` reescrito con `rpk topic describe/delete/create`
   (el binario `kafka-topics` de Apache Kafka no existe en la imagen Redpanda). El script
   captura las particiones actuales antes del borrado y las recrea explícitamente —
   `REDPANDA_AUTO_CREATE_TOPICS_ENABLED=false` significa que Redpanda NO las recrea solo.
   Verificado en vivo contra el broker local (tópico inexistente → crea con 3; tópico con
   5 particiones → purga y preserva 5). Guard de regresión:
   `tests/architecture/test_reset_script_uses_rpk.py` (4 tests). Acepta tópico como `$1`
   (default `ohlcv.raw`).
2. **D1 — CI alineado a Redpanda** (requiere editar `.github/**`; los hooks bloquean commits de
   agente en `.github/**` → requiere ejecución/aprobación humana): sustituir el service container
   `confluentinc/cp-kafka:7.6.0` por `docker.redpanda.com/redpandadata/redpanda:v24.2.1` con
   listener externo en 9093 y healthcheck `rpk cluster info`. Mantener
   `OCM_TEST_KAFKA_CLUSTER_ID` coherente con el cluster-id que emita Redpanda en CI
   (o quitar el lock de identidad en CI si el flujo lo permite — verificar contra
   `KafkaGapPublisher.broker_identity`).
3. **D3 — Opción B** (servicio `redpanda` + alias DNS `kafka`), en lote coordinado posterior.
   NO ejecutar renombramientos de `integrations.kafka` → `integrations.messaging` ni de
   `shared/kafka/` (protocolo).

## Justificación técnica

- Redpanda es Kafka-API-compatible: los clientes `aiokafka` y las referencias de protocolo son
  correctos y no se tocan (categoría B de la auditoría).
- La Opción B captura el beneficio arquitectónico (nombre de servicio honesto) sin migración
  coordinada de SSOTs; la Opción A queda como evolución futura si se apruebe un ADR de
  `integrations.messaging` con tests de parity.
- CI y script son deudas independientes: arreglarlas no depende de la decisión de nomenclatura.

## Consecuencias

- Queda más fácil: distinguir producto (Redpanda) de protocolo (Kafka) en toda la repo.
- Deuda aceptada conscientemente (si se elige B): el alias DNS `kafka` persiste como compatibilidad
  de protocolo/naming histórico — documentado, no ignorado.
- Contratos que hacen cumplir la decisión: BC-35/BC-29/BC-32/BC-47 (shared/kafka = protocolo),
  BC-41/BC-51 (DIP mensajería/config). Ninguno se modifica.

## Plan de migración (si se aprueba)

1. Lote 1 (humano): fix `scripts/reset_kafka_test_topic.sh` (D2) — verificable con
   `docker compose exec -T kafka rpk topic list`.
2. Lote 2 (humano, `.github/**`): service container Redpanda en CI (D1) — verificable con
   `uv run pytest tests/ -q -m integration` en CI.
3. Lote 3 (post-ADR aprobado): servicio `redpanda` + alias `kafka` en compose (D3) — verificable
   con tests de composición + healthcheck + `rpk cluster info --brokers kafka:9092` desde host.

## Rollback

- Lote 1: `git revert` del commit del script (aislado).
- Lote 2: `git revert` del workflow (CI vuelve a cp-kafka; los tests son protocol-compatibles).
- Lote 3: `git revert` del compose (servicio vuelve a llamarse `kafka`; el alias desaparece sin
  impacto porque ningún cliente conoce el nombre del servicio, solo el DNS).

## Riesgos operativos

- CI Redpanda: primer arranque más lento que cp-kafka KRaft; requiere healthcheck con
  `start_period` adecuado (≥30s) y `--overprovisioned` en runner de 2 cores.
- Cluster-id de Redpanda en CI es dinámico: el lock de identidad del publisher
  (`broker_identity`) debe recibir el id real o desactivarse en test-env (ya existe
  `is_test_env=True` en `KafkaGapPublisher`).
- Rename con alias (Lote 3): si algún servicio usa `depends_on` por nombre de servicio,
  el rename lo afecta (verificar `kafka-ui` → `depends_on: kafka` en compose).

## Pruebas

- `scripts/reset_kafka_test_topic.sh`: ejecución manual contra compose levitado.
- CI: job `integration-tests` completo con `pytest -m integration`.
- Lote 3: `uv run pytest tests/market_data/test_composition_root.py tests/market_data/test_external_composition_root.py -q`
  + `docker compose config` (valida alias) + healthchecks verdes.

## Dependencias

- Ningún lote depende de un ADR nuevo excepto Lote 3 (D3).
- Lote 2 requiere aprobación humana por protección de `.github/**` (hooks + política AGENTS).

## Archivos afectados (propuesta, no ejecutado)

- `scripts/reset_kafka_test_topic.sh` (Lote 1)
- `.github/workflows/ocm-ci.yml` líneas 308-351 (Lote 2)
- `docker-compose.yml` servicio `kafka` (Lote 3) + documentación asociada

## Referencias

- `docs/audits/AUDIT_OCM_messaging-provider-decoupling_2027-01-01.md` (evidencia MSG-01..07)
- `docs/audits/AUDIT_OCM_KAFKA_TO_REDPANDA_2026-12-31.md` (auditoría de migración previa)
- Código: `docker-compose.yml:388`, `ocm/config/schema.py:544`, `.github/workflows/ocm-ci.yml:315`
- ADRs relacionados: ADR-0048 (retiro trading/portfolio de Compose), ADR-0065 (feed-saldo WS→Kafka)