# OCM — Auditoría Exhaustiva de Tests y Remediación Segura

**Fecha:** 2027-01-01
**Misión:** AUDITORÍA FORENSE Y REORGANIZACIÓN INTEGRAL DE TESTS (alcance exclusivo `tests/**` + configuración de tests estrictamente necesaria + este informe).
**Protocolo:** AUDIT_PROTOCOL v2.1 (machine checks first, LLM judgment second).
**Restricción respetada:** NO se modificó código de producción. NO se ejecutaron `git commit/push/merge/rebase/reset/clean/stash`. El trabajo humano staged/unstaged/untracked preexistente permaneció intacto.

```
REPRODUCIBILIDAD
- commit: 966aa4d2492b94eff550950e32664c12f5ac35fc
- branch: feat/external-ingestion-normalizers
- fecha: 2027-01-01
- protocolo: AUDIT_PROTOCOL v2.1
- agente/modelo: OpenCode / Qwen4 35B-A3B (provider nvidia)
- herramientas: pytest 9.0.3, ruff 0.15.10, mypy 1.19.1, bandit 1.9.4, pip-audit 2.10.1, yamllint 1.38.0 (vía `uv run python scripts/audit_validator.py --versions`)
- comandos: ver §11 (salidas literales)
- golden: PASS (tests/architecture_linter/test_golden.py incluido en suite; ARCH-001..010 PASS)
- resultado: audit_validator PASS (2 findings, 25 reglas mecánicas, 0 warnings)
```

---

## 0. Resumen ejecutivo

La suite de tests de OCM está en **estado general sano y profesionalmente diseñada**: 1866 tests en el baseline (1870 al momento de la remediación), cobertura total 62.67% (gate 48% → PASS), contracts de import-linter 55 kept / 0 broken, architecture_linter 10/10 PASS, integration tests 8/8 PASS contra infraestructura real (Redpanda + Redis), y guards arquitectónicos con metodología positiva+negativa.

Se ejecutaron **4 remediaciones quirúrgicas** de código muerto/obsoleto en `tests/` (todas con evidencia de cero consumidores), **cero reorganismos estéticos**, **cero tests eliminados** (ninguna duplicación demostrada), y se documentaron **2 conflictos con trabajo humano en progreso** (uno detectado al inicio, uno generado por un proceso concurrente activo durante la auditoría) que requieren Decisión Humana.

Hallazgo crítico de contexto: **durante la auditoría se detectó un proceso concurrente modificando el repositorio** (nuevos archivos untracked aparecieron entre ejecuciones: `tests/architecture/test_no_hydra_in_core_tests.py`, `tests/ocm/runtime/test_exchange_authorization.py`, `docs/architecture/decisions/ADR-0067-...md`; y cambios nuevos en `ocm/runtime/environment_validator.py`, `ocm/config/schema.py`). Toda remediación se circunscribió a archivos fuera del conjunto de trabajo en progreso.

---

## 1. Estado inicial del repositorio (baseline)

- **Branch:** `feat/external-ingestion-normalizers`
- **HEAD:** `966aa4d` — "chore(opencode): migrar permisos a V2"
- **Working tree:** gran volumen de trabajo humano en progreso (migración Kafka→Redpanda / decoupling de messaging provider, según informes untracked `AUDIT_OCM_KAFKA_TO_REDPANDA_2026-12-31.md`, `AUDIT_OCM_messaging-provider-decoupling_2027-01-01.md`, `AUDIT_OCM_hydra-configuration-decoupling_2027-01-01.md`):
  - Staged (`M ` / `D `): `docker-compose.yml`, `ocm/config/hydra_loader.py`, `ocm/observability/tracing.py`, `packages/market_data/infrastructure/kafka/producer.py`, `scripts/audit_validator.py`, `tests/kafka/CONTRACT.md`, `tests/trading/test_dedupe_behavior.py`, borrado staged de `packages/trading/adapters/outbound/kafka_event_bus.py`, `packages/trading/infrastructure/kafka/*`, `tests/trading/test_kafka_event_bus.py`.
  - Unstaged (` M`/`MM`): ~30 archivos de producción y ~15 archivos de tests (suite trading/oms, market_data, config, CLI).
  - Untracked: 4 informes de auditoría nuevos, `packages/trading/adapters/outbound/streaming_event_bus.py`, `packages/trading/infrastructure/streaming/`, `tests/trading/test_market_readiness_gate.py`, backups (`opencode.json.backup-*`, `docker-compose.yml.broken-*`), `prueba.txt`.
- **Regla aplicada:** ningún archivo con staged/unstaged/untracked del humano fue modificado por esta auditoría. Las 4 remediaciones tocaron exclusivamente `tests/conftest.py`, `tests/trading/conftest.py`, `tests/kafka/conftest.py`, `tests/kafka/test_dedup.py` (todos limpios en el baseline).

### Actividad concurrente detectada DURANTE la auditoría (evidencia)

| Momento | Evidencia |
|---|---|
| t0 (inicio) | `git status` inicial: 1866 tests colectados; `tests/architecture/test_no_hydra_in_core_tests.py` NO existía. |
| t1 (~19:48 UTC) | `ls --time-style=full-iso`: `test_no_hydra_in_core_tests.py` mtime `2027-01-01 14:48:15 -0500` — creado durante la sesión. Collect pasa a 1870 (+4 tests = los 4 del nuevo archivo). |
| t2 (coverage run) | Aparecen untracked `tests/ocm/runtime/test_exchange_authorization.py` (5 tests, los 5 fallan), `docs/architecture/decisions/ADR-0067-messaging-provider-naming-redpanda.md`; `git diff --stat` muestra `ocm/config/schema.py | 1 +` y `ocm/runtime/environment_validator.py | 38 ++++++++++++++++++++++++++++++++++++` (ambos antes inmaculados en t0). |

Conclusión: existe otro agente/sesión escribiendo en el repo. Se aplicó el principio de mínimo contacto: solo ediciones quirúrgicas sobre archivos ajenos a ese WIP.

---

## 2. Inventario de tests

`find tests -name "test_*.py" -type f` → **170 ficheros de test**. Distribución por directorio (conteo manual verificado sobre la salida de `find`, Σ=170):

| Directorio | Ficheros | Rol |
|---|---|---|
| tests/market_data | 44 | BC market_data (domain/ports/application/adapters/infrastructure) |
| tests/trading | 28 | BC trading (OMS, risk, engine, analytics, trackers, composition root) |
| tests/ocm | 26 | Configuration Service / runtime / observability (borde legítimo de Hydra) |
| tests/architecture | 19 | Guards arquitectónicos (import contracts, port contracts, hardening, parity) |
| tests/kafka | 16 | Wire schemas (unit) + harness de integración (CONTRACT.md R-01..R-05) |
| tests/app | 7 | Borde CLI (entrypoints, fail-fast, env bootstrap) |
| tests/architecture_linter | 6 | Reglas ARCH-001..010 + golden + adversarial |
| tests/portfolio | 6 | BC portfolio (services, stores, composition root) |
| tests/shared | 4 | pureza del kernel, tipos, payloads base |
| tests/logging | 4 | sinks/filters/processors/setup |
| tests/api | 2 | JWT, rate-limit middleware |
| tests/engineering_context | 2 | integridad de skills/context store |
| tests/features | 2 | feature engineering |
| tests/storage | 2 | bronze/gold storage |
| tests/knowledge | 1 | integridad KB |
| tests/research | 1 | acceso read-only a gold |

Tests colectados: **1866** (baseline t0) → **1870** (t1, +4 concurrentes) → **1875** (t2, +5 concurrentes). Marcados `integration`: **8** (5 `tests/kafka/test_integration_kafka.py`, 2 `tests/market_data/infrastructure/test_kafka_gap_e2e.py`, 1 `tests/trading/test_e2e_financial_pipeline.py`).

Configuración (SSOT actual: `pyproject.toml [tool.pytest.ini_options]`): `asyncio_mode=auto`, `testpaths=["tests"]`, `pythonpath=[".", "apps"]`, `log_cli=true/DEBUG`, `addopts` con coverage, `markers=[integration]`, `[tool.coverage.report] fail_under=48`. **No existe `pytest.ini`** (ver hallazgo T-07: AGENTS.md está obsoleto en este punto).

---

## 3. Evaluación de organización

- La organización refleja los bounded contexts (market_data, trading, portfolio, ocm, app, shared, kafka, storage, logging, features, research, api) y separa guards arquitectónicos (`tests/architecture/`, `tests/architecture_linter/`) del funcional. **Es mejor que la estructura genérica propuesta en la misión** (unit/contract/integration/e2e horizontal); se conservó tal cual. Criterio de la misión aplicado: "Si la organización actual es mejor, consérvala."
- `tests/kafka/` mezcla unit tests de schemas (sin broker) con el harness de integración (CONTRACT.md SSOT). Es descubrible y está gobernado por el contrato BC-40 (unit tests no importan aiokafka directamente) y por el fixture `_skip_if_kafka_down` (skip si broker caído; fail en CI). **Se conservó** — mover ficheros sería churn sin mejora de cohesión demostrada.
- Tests de Domain/Application no requieren Kafka/Redis/Hydra: verificado empíricamente (suite no-integration completa en 209–234 s sin broker-dependent skips; el guard HYD-05 recién añadido por el proceso concurrente refuerza esta regla).
- `tests/conftest.py` raíz: tras la remediación, solo comentarios documentales (ver §6).

---

## 4. Duplicados y redundancias investigados (no eliminados)

| Candidato | Verificación | Veredicto |
|---|---|---|
| `tests/kafka/test_dedup.py` vs `tests/trading/test_dedupe_behavior.py` | El primero prueba `market_data.infrastructure.kafka.dedup` (SeenFilter/PersistentSeenFilter/CompositeSeenFilter); el segundo prueba `trading.infrastructure.streaming.trade_tracker_consumer.TradeTrackerConsumer` (efecto financiero idempotente). BC, unidad y Amenaza distintos. | **NO duplicados.** Conservados. |
| `tests/shared/kafka/test_base_payload.py` vs `tests/kafka/test_payloads.py` | Primero: `BasePayload.from_dict` (rejects None/missing event_id). Segundo: `OHLCVBar`/`EventPayload` (inmutabilidad, round-trip, versionado). Alcances distintos. | **NO duplicados.** Conservados. |
| `tests/trading/conftest.py::StaticBalancePort` vs `tests/trading/_fakes.py::FakeBalancePort` vs `test_f2_risk_exposure.py::_StaticBalancePort` | `FakeBalancePort` (_fakes.py) es el fake compartido con 7 consumidores; `_StaticBalancePort` (test_f2, fichero modificado por WIP humano) es privado a ese test; `StaticBalancePort` (conftest) no tenía consumidor → **eliminado** (§6). | Duplicación menor residual documentada; **no se tocó** `_StaticBalancePort` porque `test_f2_risk_exposure.py` está modificado por el humano (trabajo protegido). |
| `test_finding_1_reject_does_not_erase_position.py` vs `test_oms_*` | Escenarios de rechazo/cancel/fill distintos del lifecycle OMS; sin solapamiento de asserts demostrado. | Conservados. |

Ningún test fue eliminado por duplicación: no se demostró ninguno con la exigencia de la misión (cobertura equivalente en otro sitio + responsable identificado).

---

## 5. Calidad funcional, pirámide y determinismo (muestreo verificado)

- **Pirámide:** unit (dominio mayoritario, sin infra), contract (port contracts: balance/freshness/execution-guard/transport/market-readiness), architecture (guards con test positivo sobre árbol real + negativos anti-patrón sintético — metodología sólida), integration (8, contra Redpanda real), e2e (financial pipeline con broker real). Distribución coherente con la filosofía del proyecto.
- **Comportamiento verificado, no implementación:** los tests de trading verifican invariantes financieros (cantidad ejecutada ≠ solicitada, PnL desconocido ≠ 0, fees desconocidos ≠ 0, dedupe/idempotencia, fail-closed de risk, cancel-lifecycle). casosc límite y errores cubiertos (NaN/inf balance, timeouts, broker caído, payload corrupto → DLQ).
- **Determinismo:** todo `random` usa `np.random.default_rng(seed)` (7 ubicaciones, todas seedadas). Sleeps auditados: `test_producer_adapter.py:148` (`sleep(60)` dentro de fake slow-flush cancelada por `wait_for(timeout=0.05)` — determinista), `test_sinks.py` (grace period 0.05 s antes de `assert_not_called` — riesgo de flake LOW documentado), integration (timers de broker, acotados por timeouts del harness).
- **Aislamiento:** `tests/trading/conftest.py::_isolated_trade_db` (autouse, function-scope, `TRADE_TRACKER_DB` → tmp_path) — autouse justificada (evita contaminación SQLite entre tests), no abusiva. Harness kafka: group_id único por test (R-01), skip-if-down session-scoped. `tests/architecture_linter/conftest.py`: fixtures function-scope sobre árboles temporales — limpios.
- **Mocks:** uso en fronteras correctas (MagicMock de tracker/consumer en tests de consumer; fakes reales para ports). No se detectó el patrón "mock reproduce el resultado esperado" en el muestreo.

---

## 6. Remediaciones ejecutadas (registro de eliminación)

| Elemento | Archivo | Motivo | Evidencia (referencias verificadas) | Mecanismos descartados | Pruebas de no-rotura | Decisión |
|---|---|---|---|---|---|---|
| Helper `assert_no_inf_nan` + imports `polars`/`pytest` | `tests/conftest.py` | Código muerto: helper de auditoría numérica sin consumidores | grep global del repo: solo definición + su propio docstring (3 matches, todos en el fichero) | No es fixture (descubrimiento pytest no aplica); sin imports dinámicos; sin referencia en docs/scripts/CI | `ruff check tests/` PASS; suite no-integration 1860 passed (mismos 2 fallos WIP de baseline); `ruff format --check` PASS | **ELIMINADO** (IMPLEMENTED) |
| Clase `StaticBalancePort` + imports `time`/`BalanceSnapshot` | `tests/trading/conftest.py` | Código muerto: clase duplicada sin consumidores | grep `StaticBalancePort`: solo definición; los tests usan `FakeBalancePort` (`_fakes.py`, 7 consumidores) o `_StaticBalancePort` privado de test_f2 | No es fixture; sin referencia por nombre en tests; fichero fuera del WIP humano | idem anterior; `tests/trading` íntegro en suite | **ELIMINADO** (IMPLEMENTED) |
| Fixture `kafka_broker` (session) | `tests/kafka/conftest.py` | Fixture muerta: cero consumidores | grep `kafka_broker` en tests/: solo la definición; **no citada en `tests/kafka/CONTRACT.md`** (SSOT del harness); no autouse | Descubrimiento de fixtures por argumento: ningún test la pide; `BROKER` (constante) es el SSOT real | `tests/kafka` no-integration: **255 passed, 5 deselected** tras la edición; harness intacto | **ELIMINADA** (IMPLEMENTED) |
| Docstring obsoleto `tests/streaming/test_dedup.py` | `tests/kafka/test_dedup.py` | Cabecera referencia una ruta inexistente (directorio `tests/streaming/` no existe) | grep `tests/streaming`: única ocurrencia en el repo; `find` confirma que el fichero vive en `tests/kafka/` | — | suite + ruff PASS | **CORREGIDO** a `tests/kafka/test_dedup.py` (IMPLEMENTED) |

Cada edición dejó un comentario corto con la trazabilidad de la eliminación (motivo + fecha + evidencia) para evitar que el helper/volumen reaparezca "por si acaso".

**No se reorganizó ningún fichero** (criterio §3). **No se añadió ningún test nuevo**: los gaps de cobertura identificados (§13) requieren diseño y no entran en remediaciones seguras bajo WIP concurrente; quedan priorizados como PENDING.

---

## 7. Fixtures y conftest — resultado de la auditoría

| conftest | Scope | Veredicto |
|---|---|---|
| `tests/conftest.py` | — | Tras remediación: solo documentación (patrón opt-in `-W error::RuntimeWarning`). Sin fixtures. |
| `tests/trading/conftest.py` | function (autouse `_isolated_trade_db`) | Autouse justificada (aislamiento SQLite por test). `StaticBalancePort` eliminado (§6). Sin estado mutable compartido residual. |
| `tests/kafka/conftest.py` | session (`_skip_if_kafka_down` autouse) | Justificada: probe de broker una vez por sesión; fail en CI, skip en local. Harness SSOT con CONTRACT.md. `kafka_broker` eliminada (§6). |
| `tests/architecture_linter/conftest.py` | function (`make_repo`, `repo_root`) | Limpios: árboles temporales, sin contaminación. |

No se detectaron fixtures gigantes, autouse abusivas, ni inicialización de toda la aplicación para pruebas pequeñas.

---

## 8. Tests eliminados por obsoletos

**Ninguno.** El WIP humano ya eliminó (staged) `tests/trading/test_kafka_event_bus.py` junto con su producción (`kafka_event_bus.py`, `infrastructure/kafka/trade_tracker_consumer.py`) — coherente, no es hallazgo de esta auditoría. Los tests modificados por el humano (suite oms/trading, ~15 ficheros) se dejaron intactos.

---

## 9. Cobertura

- **Medición (suite completa no-integration, con coverage):** `TOTAL 16818 stmts, 6278 miss → 62.67%`. Gate `fail_under=48` → **PASS** ("Required test coverage of 48.0% reached. Total coverage: 62.67%").
- Antes/después de remediaciones: sin cambio medible (las ediciones eliminaron código muerto en `tests/`, fuera del scope de `--cov=packages --cov=ocm --cov=shared --cov=apps`).
- **Gaps 0% identificados (PENDING, priorizados por criticidad de trading):**
  1. `packages/market_data/domain/value_objects/trade_series.py` (109 stmts, 0%) — VO de dominio financiero.
  2. `packages/market_data/infrastructure/quality/anomaly_registry.py` (77, 0%) y `cross_exchange_validator.py` (92, 0%) — calidad de datos.
  3. `packages/market_data/infrastructure/runtime/supervisor.py` (60, 0%) — ciclo de vida runtime.
  4. `packages/market_data/infrastructure/storage/iceberg/cursor_store.py` (43, 0%), `snapshot_manager.py` (29, 0%) — persistencia.
  5. `packages/trading/ports/inbound/freshness_consumer.py` (7, 0%), `application/freshness_enforcement_port.py` (6, 0%) — puertos frescura.
  6. `packages/market_data/ports/outbound/trades_source.py` (14, 0%), `transformer.py` (5, 0%).
  No se persigue porcentaje: se prioriza comportamiento (invariantes de series de trades y calidad).

---

## 10. Duración

| Ejecución | Tests | Duración |
|---|---|---|
| Baseline no-integration (t0, pre-remediación) | 1856 passed / 2 failed / 8 deselected | 209.38 s |
| Post-remediación no-integration | 1860 passed / 2 failed / 8 deselected | 234.06 s |
| Post-remediación + coverage | 1860 passed / 7 failed* / 8 deselected | 484.23 s |
| Integration (broker real) | 8 passed | 47.17 s |
| Subset `tests/kafka` no-integration (post-edit) | 255 passed / 5 deselected | 13.56 s |

\* Los 5 fallos adicionales en el run de coverage corresponden al fichero concurrente `tests/ocm/runtime/test_exchange_authorization.py` aparecido entre runs (ver T-02). La variación 209→234 s es ruido de máquina/carga, no regresión de las ediciones (cero tests afectados por ellas; subset kafka verificado aparte).

---

## 11. Resultados de validación (salidas literales esenciales)

1. `uv run python scripts/audit_validator.py` → `[audit-validator] PASS — 2 findings, 25 reglas mecánicas (warnings 0, skipped 0)` (exit 0).
2. `uv run ruff check tests/` (baseline t0 y post-remediación) → `All checks passed!`. **Excepción documentada:** en la última ejecución aparece `I001 Import block is un-sorted` en `tests/ocm/runtime/test_exchange_authorization.py:5` — fichero creado por el proceso concurrente (untracked, no tocado por esta auditoría; ver T-02). Exit 1 atribuido a dicho fichero.
3. `uv run pytest tests/ -q --collect-only --no-cov` → `1870 tests collected in 27.55s` (t1; baseline t0: 1866).
4. `uv run pytest tests/ -q -m "not integration" --no-cov` (post-remediación) → `2 failed, 1860 passed, 8 deselected, 82 warnings in 234.06s` — los 2 fallos son T-01 (WIP humano), idénticos al baseline: **cero regresiones atribuibles a las remediaciones**.
5. `uv run pytest tests/ -q -m integration --no-cov` → `8 passed, 1862 deselected in 47.17s` (infra disponible: Redpanda v24.2.1 en localhost:9093, Redis 7.2, Prometheus/Grafana/Loki healthy vía `docker compose ps`).
6. `uv run lint-imports --config architecture_linter/importlinter.toml` → `Analyzed 626 files, 2826 dependencies. Contracts: 55 kept, 0 broken.` (exit 0).
7. `uv run python -m architecture_linter --root .` → `== Resumen: 10 reglas | PASS=10 FAIL=0 PARTIAL=0 UNKNOWN=0 ==` (exit 0).
8. `uv run pytest tests/ -q -m "not integration" --cov --cov-report=term-missing` → `Required test coverage of 48.0% reached. Total coverage: 62.67%` + `7 failed, 1860 passed` (2 de T-01 + 5 de T-02).
9. `uv run ruff format tests/conftest.py tests/trading/conftest.py tests/kafka/conftest.py tests/kafka/test_dedup.py --check` → `4 files already formatted` (tras aplicar `ruff format` a la única desviación de mi propia edición en `tests/kafka/conftest.py`, un blank line).
10. `uv run pytest tests/kafka -q -m "not integration" --no-cov` → `255 passed, 5 deselected in 13.56s` (harness kafka verificado tras editar su conftest).

Nota: no se ejecutó `xenon` — el estándar del proyecto se gobierna por los quality gates existentes (`tests/quality` no aplica; gates = ruff/mypy/bandit/import-linter/architecture_linter/coverage en CI). Xenon no forma parte de los comandos canónicos del AUDIT_PROTOCOL §R ni de `ocm-ci.yml`; se registró su ausencia como no-aplicable, no como fallo.

---

## 12. Tests de integración pendientes

**Ninguno.** Infraestructura disponible y los 8 tests de integración ejecutados y en PASS (run 5). Los 2 e2e de market_data y el e2e financiero de trading pasaron contra el WIP en curso (evidencia adicional de que el WIP humano es funcionalmente coherente en las rutas cubiertas).

---

## 13. Registro de hallazgos (taxonomía AUDIT_PROTOCOL §G)

| ID | Hallazgo | Clasificación | Severidad | Estado | Contexto/Solución |
|---|---|---|---|---|---|
| T-01 | 2 tests fallan: `tests/app/cli/test_streaming_hydra.py::TestMainFailFast::{test_exchange_not_enabled_returns_1,test_missing_exchange_returns_1}` — `main()` lanza `EnvironmentMismatchError` en vez de devolver 1 | CONTRADICCIÓN (WIP código sin commitear vs tests vigentes en HEAD) | HIGH | **BLOCKED** (Decisión Humana D-01) | Causa literal: `git diff apps/app/cli/streaming_hydra.py` muestra la adición unstaged `EnvironmentValidator().check(config, run_cfg)` (línea 308) que raise antes del fail-fast esperado. Tests sin modificar desde HEAD. Resolución: o producción captura el error → return 1 (coherente con el camino `config is None → return 1`), o se actualizan los tests. Producción protegida + WIP en curso → no se tocó nada. |
| T-02 | Proceso concurrente activo: `tests/ocm/runtime/test_exchange_authorization.py` (5 tests, 5 FAIL) + `ruff I001` en el mismo fichero + cambios en `ocm/runtime/environment_validator.py` (+38) y `ocm/config/schema.py` (+1) + `ADR-0067` nuevo, aparecidos durante la auditoría | NUEVO (actividad en curso, no commiteada) | HIGH (riesgo de proceso) | **PENDING** (D-02, owner=sesión concurrente) | TDD a medio completar (feature F-DPL-01 authorization). No se modificó: es trabajo untracked de otra sesión. El owner debe completar o revertir antes de commitear; `ruff I001` lo romperá en pre-commit si no lo corrige. |
| T-03 | Helper muerto `assert_no_inf_nan` en `tests/conftest.py` | NUEVO | MEDIUM | **IMPLEMENTED + VALIDATED** | Eliminación §6 con evidencia de cero consumidores; suite+ruff PASS. |
| T-04 | Clase muerta `StaticBalancePort` en `tests/trading/conftest.py` | NUEVO | MEDIUM | **IMPLEMENTED + VALIDATED** | Idem §6. |
| T-05 | Fixture muerta `kafka_broker` en `tests/kafka/conftest.py` | NUEVO | LOW | **IMPLEMENTED + VALIDATED** | Idem §6; harness 255 PASS. |
| T-06 | Docstring obsoleto (ruta `tests/streaming/`) en `tests/kafka/test_dedup.py` | NUEVO | LOW | **IMPLEMENTED + VALIDATED** | Corregido §6. |
| T-07 | AGENTS.md referencia `pytest.ini` inexistente ("pytest.ini adds `.` and `apps` to pythonpath"); la config real está en `pyproject.toml [tool.pytest.ini_options]` | CONTRADICCIÓN (docs Level 4 vs estado real Level 2) | LOW | **PENDING** (D-03) | Fuera del alcance permitido (solo tests/ + docs/audits). Recomendación: corregir la línea en AGENTS.md (humano). |
| T-08 | `tests/kafka/` mezcla unit (schemas) e integración (harness) | RECOMENDACIÓN | INFO | **CONSERVADO** | Descubrible, gobernado por CONTRACT.md + BC-40 + skip-if-down. Mover = churn estético prohibido por la misión. |
| T-09 | Basura untracked en raíz: `prueba.txt`, 3× `docker-compose.yml.broken-*`, 2× `opencode.json.backup-*` | RECOMENDACIÓN | INFO | **NO TOCADO** (artefactos humanos) | No eliminados: no son de esta auditoría y la limpieza es decisión del humano. |
| T-10 | No-determinismo del inventario durante la auditoría (1866→1870→1875 por creación concurrente de ficheros) | NUEVO (riesgo de reproducibilidad) | MEDIUM | **DOCUMENTADO** (D-04) | Recomendación: disciplina single-writer (una sesión agente/humana a la vez sobre tests/) para que CI y auditorías sean reproducibles (AUDIT_PROTOCOL §S lo exige). |
| T-11 | Grace-periods `time.sleep(0.05)` antes de `assert_not_called` en `tests/logging/test_sinks.py` (2 ubicaciones) | NUEVO | LOW | **DOCUMENTADO** | Patrón de aserción negativa con riesgo teórico de flake en máquina cargada. Alternativa determinista: esperar el Timer via evento. No se modificó (fuera de remediaciones seguras demostradas; riesgo aceptable LOW). |
| T-12 | Gaps de cobertura 0% en 10 módulos (§9) | NUEVO | MEDIUM | **PENDING** (D-05) | Priorizados por invariantes de trading/datos; escribirlos requiere diseño dedicado, no es remediación quirúrgica. |

Contadores: 12 hallazgos → 4 IMPLEMENTED+VALIDATED (T-03..T-06), 2 BLOCKED/PENDING con owner humano (T-01, T-07), 2 PENDING owner concurrente/diseño (T-02, T-12), 1 DOCUMENTADO-riesgo (T-10), 2 CONSERVADO/NO-TOCADO (T-08, T-09), 1 DOCUMENTADO-LOW (T-11). Σ=12.

---

## 14. Decisiones humanas solicitadas

- **D-01 (T-01):** `streaming_hydra.main()` con `EnvironmentValidator`: ¿(a) producción captura `EnvironmentMismatchError` → `return 1` (consistente con `config is None → 1` y con la filosofía fail-fast del CLI), o (b) se actualizan los 2 tests para esperar la excepción? Opciones con consecuencias: (a) mantiene el contrato de exit-codes del CLI; (b) cambia el contrato visible por `main()`. Evidencia: §11.4 y `git diff apps/app/cli/streaming_hydra.py`. Finding relacionado: T-01.
- **D-02 (T-02):** La sesión concurrente que creó `test_exchange_authorization.py` + cambios en `environment_validator.py`/`schema.py`/ADR-0067 debe completar la feature (5 tests rojos + ruff I001 actuales) antes de cualquier commit. NO cerrar/forzar nada hasta que su owner termine.
- **D-03 (T-07):** Corregir AGENTS.md (línea `pytest.ini`) — edición_level 4, humana.
- **D-04 (T-10):** Adoptar disciplina single-writer por sesión sobre `tests/` para reproducibilidad de auditorías.
- **D-05 (T-12):** Priorizar los 10 módulos con cobertura 0% (§9) en el siguiente lote de tests.

---

## 15. Riesgos

1. **WIP concurrente en curso:** cualquier resultado de suite es instantáneo (el conteo de tests cambió 3 veces durante la auditoría). Los números de este informe van atados al bloque REPRODUCIBILIDAD (commit 966aa4d + estado de working tree t0-t2).
2. **T-01 no resuelto:** si el humano commitea el WIP tal cual, CI fallará (2 tests). Debe resolverse D-01 antes del commit.
3. **T-02 a medias:** 5 tests rojos + lint roto en untracked; riesgo de commit accidental con `git add` amplio (prohibido por política; recordatorio).
4. **Coverage gate:** 62.67% con margen sobre 48%; los gaps 0% (§9) no ponen el gate en riesgo inmediato pero sí deja invariantes de dominio sin probar.

---

## 16. Trabajo pendiente (fuera de remediaciones seguras)

1. Resolver D-01 (T-01) — decisión humana.
2. Owner de T-02 completa/revierte su feature.
3. Escribir tests para los 10 módulos 0% (D-05), empezando por `trade_series.py` (VO financiero) y `anomaly_registry.py`/`cross_exchange_validator.py` (calidad).
4. Corregir AGENTS.md (D-03).
5. Limpiar artefactos raíz (T-09) — humano.

---

## 17. Estado final de Git

- **Modificaciones de esta auditoría (unstaged, sin add/commit):**
  - `tests/conftest.py` (M)
  - `tests/trading/conftest.py` (M)
  - `tests/kafka/conftest.py` (M)
  - `tests/kafka/test_dedup.py` (M)
  - `docs/audits/AUDIT_OCM_exhaustive-tests-audit_2027-01-01.md` (nuevo, este informe; nombre canónico M21 — ver Addendum A)
- **Intactos:** todo el WIP humano staged/unstaged/untracked preexistente (30+ ficheros de producción, ~15 de tests, backups, informes previos), así como los artefactos creados por el proceso concurrente durante la auditoría.
- **Operaciones git ejecutadas:** solo lectura (`status`, `log`, `diff`, `rev-parse`, `show-toplevel` implícito). Cero operaciones destructivas. Cero `git add`.

**Verificación de integridad antes/después:** branch y HEAD invariantes (`feat/external-ingestion-normalizers` @ `966aa4d`); el diff del working tree solo añade las 4 ediciones de tests + este informe respecto al baseline t0 (más los cambios del proceso concurrente, ajenos a esta auditoría y listados en §1).

---

---

## Addendum A — Desviación de nombre de fichero (M21)

La misión solicitó el nombre `docs/audits/OCM_EXHAUSTIVE_TESTS_AUDIT_2027-01-01.md`. Al ejecutar `uv run python scripts/audit_validator.py` con ese nombre, el validador devolvió **FAIL [M21]** (literal):

```
FAIL  [M21] OCM_EXHAUSTIVE_TESTS_AUDIT_2027-01-01.md: nombre no canónico en docs/audits/ (esperado AUDIT_OCM_<slug>_<YYYY-MM-DD>[_<NN>].md o OCM_AUDIT_FINDINGS_<YYYY-MM-DD>_<slug>[_<NN>].md)
[audit-validator] FAIL — 1 error(es) mecánico(s)
```

Resolución conforme a la instrucción "todo siguiendo el protocolo de auditoría de la repo": AUDIT_PROTOCOL §Q M21 (Level 4) tiene autoridad mecánica sobre la preferencia de nombre de la misión. El informe se renombró (mv, fichero untracked propio de esta auditoría) a **`AUDIT_OCM_exhaustive-tests-audit_2027-01-01.md`** y el validador pasó a **PASS** (`[audit-validator] PASS — 2 findings, 25 reglas mecánicas (warnings 0, skipped 0)`, exit 0).

## Addendum B — Eventos posteriores al snapshot (resolución por el owner concurrente)

1. **T-01 → CERRADO (por su owner, no por esta auditoría).** El proceso concurrente modificó `tests/app/cli/test_streaming_hydra.py` (evidencia: `git diff` añade `exchanges = {"bybit": object()}` a los `_Cfg` falsos de `TestMainFailFast`, satisfaciendo el nuevo `EnvironmentValidator`). Verificación ejecutada tras la modificación: `uv run pytest tests/app/cli/test_streaming_hydra.py -q --no-cov` → `7 passed in 11.57s`, incluidos los 2 antes fallidos. D-01 queda resuelto de facto por la opción "actualizar tests al nuevo contrato del validador"; si el owner prefiere la opción (a) (producción captura `EnvironmentMismatchError` → return 1), sigue siendo decisión humana.
2. **Nuevo artefacto concurrente:** apareció `docs/audits/AUDIT_OCM_hyd05-msg06-msg0105_2027-01-01.md` (untracked, de la sesión concurrente). No tocado.
3. **T-10 reforzado:** la actividad concurrente continuó durante toda la auditoría (4 eventos observados: t0→t2 en §1, más este addendum). La recomendación single-writer (D-04) sigue vigente.
4. Estado final tras addendum: `audit_validator` PASS; suite no-integration con T-01 resuelto por owner → se espera 1862+ passed salvo la evolución de T-02 (5 tests del owner concurrente, aún rojos al momento del snapshot).

*Fin del informe. Generado siguiendo AUDIT_PROTOCOL v2.1 — §D baseline, §G taxonomía, §H reconciliación histórica (T-01/T-02 contrastados contra WIP y ADR-0067 untracked), §I trazabilidad (hallazgo→evidencia→comando→salida), §S reproducibilidad.*
