# AUDIT OCM — Market Data Runtime (estado operativo 2026-11-24)

**Fecha:** 2026-11-24
**Tipo:** Auditoría operativa read-only del runtime market data + remediation acotada
**Protocolo:** `AUDIT_PROTOCOL.md` v2.1 (MACHINE CHECKS FIRST; §K read-only durante auditoría; escritura solo en `docs/audits/` + correcciones post-informe autorizadas por el humano en esta sesión)
**Clasificación de hallazgos:** NUEVO / REVALIDADO / CONTRADICCIÓN / GOVERNED (deduplicación §H)

---

## 1. Executive Summary

**Veredicto: el pipeline OHLCV parcialmente funciona — Bronze escribe; Silver/Gold no; streaming está caído.**

| Capa | Estado real (2026-11-24) | Evidencia |
|---|---|---|
| **REST → quality → Kafka** | ✅ ACTIVO | `ocm-market-data.service` active (running) desde 15:34; logs `Pipeline OK`, `kafka_message_sent` |
| **Bronze Iceberg** | ✅ ESCRIBIENDO | 390 parquet nuevos hoy; `Bronze append` a las 18:13; `bronze_writer_cycle` activo |
| **Silver Iceberg** | ❌ VACÍO (solo metadata) | 0 parquet; metadata del 2-ago-2026; `dry_run=True` en todo `PipelineRequest` |
| **Gold Iceberg** | ❌ VACÍO (solo metadata) | 0 parquet; metadata del 14-may-2026; sin runner Resample/Gold en el servicio |
| **Streaming WS** | ❌ INACTIVE | `ocm-streaming.service` inactive (dead), disabled; último shutdown limpio 21-nov 20:05 |
| **Docker `market-data`** | ❌ NO EXISTE | Contenedor nunca creado (perfil `[microservices]` opt-in); runtime canónico = systemd |

**Causa raíz de "market data no funciona" (segmentada):**

1. **Silver/Gold no persisten** porque `safety.dry_run=true` (`config/base.yaml:26`) se propaga a `PipelineRequest.dry_run` (`packages/market_data/main.py:185`) → `IcebergStorage`/`GoldStorage` en dry-run no escriben. **Es SafeOps por diseño**, no un bug de código; el servicio opera en development sin override.
2. **No hay scheduler Resample/Gold** invocado desde `market_data/main.py` (grep sin matches). Silver metadata existe desde bootstrap pero nunca recibe appends en este runtime.
3. **Streaming deshabilitado** desde el shutdown del 21-nov (señal limpia, no crash); unit `disabled` — decisión operativa o deuda F2.6b (`systemd_reinicia_correctamente: NO_VERIFICADO` en tracking).
4. **Docs drift:** `docs/architecture/README.md:45` decía "DETENIDO" mientras systemd corre (CONTRADICCIÓN ya reportada en auditorías 2026-09-22; **corregida en esta sesión**).

**Riesgo residual:** consumidores Gold/features leen datos de 2026-05-14 como si fueran actuales (mismo patrón que F-MD del informe 2026-09-21); freshness pre-orden (ADR-0059) aún sin enforcement.

---

## 2. Baseline de reproducibilidad

```
commit:    eea535d refactor(market-data): publishers accept injected KafkaProducerPort (AUD-12 step 1/3)
branch:    fix/AUD-12-04-05-producer-lifecycle
fecha:     2026-11-24
protocolo: AUDIT_PROTOCOL v2.1
comandos:  systemctl status/is-active/is-enabled ocm-market-data|ocm-streaming
           journalctl -u ocm-market-data.service
           docker compose ps -a / docker inspect ocm_market_data
           find data_platform/iceberg_warehouse/{bronze,silver,gold} -name '*.parquet'
           uv run pytest tests/market_data/ … ; lint-imports ; engineering_health_check ; audit_validator
```

---

## 3. Matriz de findings

| ID | Hallazgo | Severidad | Taxonomía | Estado |
|---|---|---|---|---|
| **F-MD-R01** | Silver/Gold sin escritura: 0 parquet; `dry_run=True` en todos los `PipelineRequest` del servicio | ALTA | REVALIDADO (F-MD / informe 2026-09-21 §5.1) | ABIERTO — requiere decisión humana: override `dry_run=false` en unit o runner Silver/Gold dedicado |
| **F-MD-R02** | Sin invocación de `ResamplePipeline`/`GoldStorage` desde `market_data/main.py` | ALTA | REVALIDADO (B-58 / PR-D del informe 2026-09-21) | ABIERTO — diseño: ¿quién ejecuta Silver→Gold? |
| **F-MD-R03** | `ocm-streaming.service` inactive + disabled desde 2026-11-21 | MEDIA | REVALIDADO (F2.6b `systemd_reinicia_correctamente: NO_VERIFICADO`) | ABIERTO — decidir: re-enable o declarar modelo alternativo |
| **F-MD-R04** | Docs `architecture/README.md` decían market-data "DETENIDO" con systemd active | BAJA | CONTRADICCIÓN (auditorías 2026-09-22 C-1 / Hallazgo 6) | **CERRADO esta sesión** — texto actualizado a ACTIVO vía systemd |
| **F-MD-R05** | E2E `test_publisher_e2e_real_kafka` flaky: consumidor `earliest` sobre tópico residual, tope de 10 mensajes | MEDIA | NUEVO (clase test/runtime) | **CERRADO esta sesión** — `seek_to_end` + deadline 10s; 2 passed |
| **F-MD-R06** | Warnings credenciales bybit/kucoin passphrase ausentes en runtime development | BAJA | REVALIDADO (config development) | ABIERTO — operador: completar `.env` si se necesita auth privada |
| **F-MD-R07** | Errores recurrentes `Unclosed AIOKafkaProducer` / `Task was destroyed` en journal (56+ desde 15:34) | MEDIA | NUEVO (resource lifecycle) | ABIERTO — candidato a AUD-12 (producer lifecycle ya en curso en esta rama) |
| **F-MD-R08** | Contenedor Docker `market-data` inexistente; compose profile microservices nunca levantado | INFO | GOVERNED (ADR-0024 dirección; systemd = runtime actual por ADR-0039) | NO-DEFECTO — esperado; docs corregidos |
| **F-AL-24** | Contratos docs con drift 51 vs 54 (GOVERNANCE, PLAN-Maestro, engineering-guardrails, README status) | BAJA | REVALIDADO (doc drift F2.1) | **CERRADO esta sesión** en esos ficheros; **AGENTS.md:26 queda deny** (edición humana) |

---

## 4. Matriz de controles (machine checks)

| Control | Comando | Resultado |
|---|---|---|
| systemd market-data | `systemctl is-active ocm-market-data.service` | **active** |
| systemd streaming | `systemctl is-active ocm-streaming.service` | **inactive** (disabled) |
| Docker market-data | `docker inspect ocm_market_data` | **No such object** |
| Bronze freshness | `find … -newermt 2026-11-24 \| wc -l` | **390** parquet |
| Silver data | `find silver -name '*.parquet' \| wc -l` | **0** |
| Gold data | `find gold -name '*.parquet' \| wc -l` | **0** |
| Unit tests market_data | `uv run pytest tests/market_data/ -m "not integration"` | **295 passed** |
| E2E gap Kafka | `uv run pytest tests/market_data/infrastructure/test_kafka_gap_e2e.py -m integration` | **2 passed** (tras fix) |
| import-linter | `uv run lint-imports --config …` | **54 kept, 0 broken** |
| Engineering health | `uv run python scripts/engineering_health_check.py` | **PASS** |
| Audit validator | `uv run python scripts/audit_validator.py` | **PASS** (2 findings, 25 reglas) |
| Ruff (ficheros tocados) | `uv run ruff check tests/… docs/…` | **All checks passed** |

---

## 5. Cadena esperada vs real (2026-11-24)

```
REST bybit/kucoin  → quality → transformer → Kafka ohlcv.raw
     🟢 OK (logs Pipeline OK, dry_run=True en request)
Kafka → KafkaBronzeWriter → Bronze Iceberg
     🟢 OK (390 parquet hoy; BronzeStorage() sin dry_run en _bronze_writer_loop)
Bronze → Resample → Silver
     🔴 NO EJECUTADO (sin scheduler; dry_run bloquea si se invocara con safety.dry_run)
Silver → Gold features
     🔴 NO EJECUTADO (metadata 2026-05-14)
WS orderbook → ocm-streaming
     🔴 unit inactive desde 2026-11-21
```

**Nota de diseño importante:** `_bronze_writer_loop` (`main.py:261`) instancia `BronzeStorage()` con default `dry_run=False` — por eso Bronze escribe aunque el ingestion loop pase `dry_run=True`. Silver/Gold solo se alcanzan (si acaso) vía el path del orchestrator, que sí hereda `safety.dry_run`.

---

## 6. Reconciliación con tracking / ADRs / históricos

| Referencia | Relación |
|---|---|
| `AUDIT_OCM_market-data-e2e-incompleteness_2026-09-21.md` | Predecesor: bronze congelado 09-06, imagen stale, crash streaming. **Hoy bronze OK** (recuperado vía systemd nativo, no Docker); silver/gold siguen vacíos → F-MD-R01/R02 = REVALIDADO parcial |
| `AUDIT_OCM_docs-structure-audit_2026-09-22.md` C-1 / Hallazgo 6 | README "DETENIDO" → **corregido** F-MD-R04 |
| ADR-0022 / ADR-0039 | Lifecycle realtime + systemd canónico → coherente con unit files |
| ADR-0024 | Dirección microservicios; compose profile opt-in → F-MD-R08 NO-DEFECTO |
| ADR-0059 Freshness | Enforcement pre-orden aún no implementado → riesgo residual si se consume Silver/Gold stale |
| tracking F2.6b | `systemd_reinicia_correctamente: NO_VERIFICADO` → F-MD-R03 |
| B-58 medallion resample/gold | Parcial → F-MD-R02 |
| AUD-12 (rama actual) | Producer lifecycle inyectado step 1/3 → F-MD-R07 alineado con esfuerzo en curso |

**No hay hallazgo NUEVO de producto bloqueante** más allá de F-MD-R05 (test flake, ya cerrado) y F-MD-R07 (resource leaks, ya en alcance AUD-12).

---

## 7. Correcciones aplicadas en esta sesión (post-informe)

| Fichero | Cambio |
|---|---|
| `tests/market_data/infrastructure/test_kafka_gap_e2e.py` | `await consumer.seek_to_end()` tras asignación + loop con deadline 10s (sin tope de 10 mensajes) |
| `docs/architecture/README.md` | market-data: "DETENIDO" → "ACTIVO vía systemd (ocm-market-data.service)" |
| `README.md:317` | Contratos 51 → 54 |
| `docs/architecture/GOVERNANCE.md` | 51 → 54 (CI + pre-commit) |
| `docs/PLAN-Maestro-Ingenieria.md:9` | Nota vigente 51 → 54 (2026-11-24) |
| `docs/plans/engineering-guardrails.md` | 51 → 54 |
| `scripts/engineering_health_check.py` | `MIN_CONTRACTS` 49 → 50 (+ comentario baseline) |

**No tocado (deny / humano):** `AGENTS.md:26` (51→54), `.github/**` (F-OCM-24 policy-gate hashes), `scripts/audit_validator.py` (M26, permiso ask).

---

## 8. Roadmap recomendado (orden)

1. **Humano — decisión dry_run Silver/Gold:** o `OCM_SAFETY__DRY_RUN=false` en unit development con propósito de lake productivo, o aceptar Bronze-only y documentar explícitamente que Silver/Gold no son consumibles. No forzar desde agente (SafeOps).
2. **Humano — streaming:** `systemctl enable --now ocm-streaming` si se necesita orderbook, o marcar F2.6b lifecycle como "disabled by design" en tracking.
3. **Agente/AUD-12:** cerrar producer lifecycle (steps 2/3) para mitigar F-MD-R07.
4. **Humano — AGENTS.md 51→54** cuando levante el deny.
5. **Humano — F-OCM-24:** ampliar `policy-gate-evidence` a 7 hashes + re-attest en mismo commit.
6. **Opcional:** M26 staged ports en `audit_validator` (permiso ask).

---

## 9. Checklist protocolo (P)

1. ✅ Plan Maestro + GOVERNANCE + tracking consultados.
2. ✅ Todo FAIL contrastado con históricos (deduplicación §H) — sin "NUEVO" indebidamente rotulado salvo F-MD-R05/R07 con justificación.
3. ✅ Machine checks primero (§R): systemd, docker, lake, pytest, lint-imports, health, validator.
4. ✅ Contadores reconciliados (§10): bronze vivo, silver/gold vacíos, streaming down.
5. ✅ Working tree: solo correcciones de esta sesión + informe; sin tocar deny paths.
6. ✅ `uv run python scripts/audit_validator.py` → PASS.

**ACCIÓN EJECUTADA:** informe + remediation acotada (test e2e, docs status, contract counts, MIN_CONTRACTS). Sin commits (no solicitados). Sin cambios en CI, ADRs ni tracking.

**PRÓXIMO PASO (humano):** decidir política dry_run Silver/Gold y estado de streaming; opcionalmente aprobar push de esta rama.
