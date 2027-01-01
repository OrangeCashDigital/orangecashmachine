# AUDIT — Startup, bootstrap, configuration and process lifecycle

**Fecha:** 2026-12-31
**Repositorio:** `https://github.com/OrangeCashDigital/orangecashmachine`
**Commit auditado:** `51d1e9355ec782ba3fc4c69724d55dc82645ba33`
**Rama:** `feat/external-ingestion-normalizers`
**Nota:** HEAD avanzó durante la verificación a `51d1e93` (`fix(market_data): harden Kafka gap publisher isolation and headers (#387, #386)`); el informe se reconcilió con HEAD actual. La evaluación de expiración de `ARCH-006` se mantiene válida para HEAD limpio.
**Rol:** Ingeniero senior OCM (auditoría read-only)
**Protocolo:** `docs/governance/AUDIT_PROTOCOL.md` v2.1
**Registro canónico contrastado:** `docs/audits/OCM_AUDIT_FINDINGS_2026-08-28_data-plane-streaming.yaml.md`
**Informes previos contrastados:** `docs/audits/AUDIT_OCM_FORENSIC_COMPLIANCE_2026-11-28.md`, `docs/audits/AUDIT_OCM_market-data-runtime_2026-11-24.md`
**Alcance:** startup/bootstrap de entrypoints, resolución de entorno, carga de configuración, validación, readiness/health y shutdown de `apps/` + `packages/market_data/main.py` + plataforma `ocm/`.
**Regla suprema:** Plan Maestro → Tracking → ADR → Código → Tests → CI → Release. Las fuentes externas son conocimiento, no norma.

---

## 1. Executive Summary

La arquitectura de arranque tiene contratos valiosos (Hydra/Pydantic encapsulados, `RuntimeContext`, composition roots, health endpoints, señales y cancelación de tareas), pero **la ruta de startup en producción está rota en tres entrypoints critical-path** (`market_data`, `live`, `paper`) por una contradicción interna de `load_appconfig_standalone`: en `production` activa `write_snapshot=True`, llama a `load_appconfig_from_hydra` con `run_id=None` y el guard fail-fast lanza `ValueError` antes de validar la config. El docstring de `load_appconfig_standalone` afirma lo contrario.

La auditoría confirma además tres brechas de lifecycle: la validación de entorno/`OCM_VALIDATE_ONLY` solo cubre el CLI batch histórico y no los servicios reales; los alias `prod`/`staging` son aceptados por `RunConfig` pero no tienen archivo de entorno y degradan silenciosamente a `base.yaml`; y los probes `/health` y `/ready` de `market_data` pueden reportar sanos antes de la primera ingesta y sin verificar Kafka/Redis/frescura. El shutdown de observabilidad no hace flush del `TracerProvider` ni invoca `shutdown()` desde `run_application`.

En gobernanza, el golden está desactualizado respecto a la fecha de expiración del staged port `MarketDataViewPort`: **en HEAD limpio el linter real devuelve `ARCH-006: FAIL` el 2026-12-31** (`expires` coincide con la fecha de evaluación), mientras `GOLDEN_EXPECTED` declara `PASS` para todas las reglas. El WIP preexistente en `packages/trading/application/oms.py` introduce una referencia que enmascara el fallo en el árbol sucio; eso no cambia el veredicto sobre HEAD. El validador mecánico falla M11 por “golden vacío sospechoso” y el golden no representa deuda gobernada.

**Reconciliación:** findings del registro canónico **2**, findings del informe **8** (`F-DPL-01`, `F-DPL-02`, `F-SB-01`..`F-SB-05`, `F-AUD-01`). Clasificación: `REGRESIÓN(1) + RECOMENDACIÓN(1) + NUEVO(4) + REVALIDADO(1) + CONTRADICCIÓN(1) = 8`. Severidad: `CRITICAL(2) + HIGH(3) + MEDIUM(3) = 8`. Controles: **PASS(5) + FAIL(8) + PARTIAL(1) + NO_VERIFICADO(1) = 15**.

**Veredicto:** no se puede declarar el bootstrap de producción operable. La corrección mínima bloqueante es unificar el contrato `run_id`/`write_snapshot` en `load_appconfig_standalone` y los tres entrypoints afectados, y corregir la deriva golden/ARCH-006 antes de usar M11 como evidencia de conformidad.

---

## 2. Scope

- **A — Config/bootstrap:** `ocm/config/hydra_loader.py`, `ocm/config/schema.py`, `ocm/config/env_vars.py`, `ocm/config/loader/env_resolver.py`, `ocm/runtime/run_config.py`, `ocm/runtime/environment_validator.py`.
- **B — Entrypoints:** `apps/app/cli/main.py`, `live_hydra.py`, `paper_hydra.py`, `streaming_hydra.py`, `entrypoint.py`, `packages/market_data/main.py`, `apps/api/main.py`, `apps/api/deps.py`, `apps/api/routers/health.py`.
- **C — Lifecycle:** señales, tareas de fondo, cierre de recursos, `MetricsRuntime`, `TracingRuntime`, compose/units de referencia sin inspección de secretos.
- **D — Gobernanza:** `docs/PLAN-Maestro-Ingenieria.md`, `docs/architecture/GOVERNANCE.md`, `docs/plans/tracking.yaml`, ADRs, `policies/registry.yaml`, `tests/architecture_linter/test_golden.py`, `scripts/audit_validator.py`.
- **Fuera de alcance:** cambios de código, creación de issues/PRs, lectura de `.env`/secretos, inspección destructiva de host/systemd, trading/live/paper funcional salvo su bootstrap y lifecycle.

---

## 3. Methodology

1. Orden de descubrimiento: Plan Maestro → GOVERNANCE → Tracking → ADRs → CI/Linters → Código.
2. Tooling mecánico primero: `audit_validator.py`, `engineering_health_check.py`, `lint-imports`, `architecture_linter --json` (árbol actual y HEAD limpio exportado a `/tmp`), golden test.
3. Lectura estática con contraste archivo:línea en `ocm/`, `apps/`, `packages/market_data/main.py` y tests relacionados.
4. Clasificación estricta: `CONTROL FAIL != FINDING NUEVO`; todo candidato se contrastó con tracking, ADRs y auditorías históricas.
5. No se ejecutaron comandos prohibidos (`python -c`, `bash -c`, modificación de código/secretos). No se modificó `tracking.yaml` ni ADRs.
6. El WIP preexistente se registró como estado externo y se evaluó HEAD por separado mediante `git archive` a `/tmp/ocm-audit-head`.

---

## 4. Governance Baseline

- `B-59` sigue `PENDIENTE` (`docs/plans/tracking.yaml:3213`): modelo lifecycle/systemd de streaming sin prueba de reinicio; trazado a ADR-0022.
- `B-MD-004` sigue `PENDIENTE` (`docs/plans/tracking.yaml:490`): `MarketDataViewPort` staged sin consumidor real; el propio tracking declara **ARCH-006 FAIL esperado**. ADR-0044 regula staged ports; ADR-0028 §3.6 define el consumidor futuro.
- `F-DPL-01` está trazado a `B-59` y ADR-0022; el `enabled: false` de exchanges en producción es una contradicción histórica vigente en configuración.
- `F-DPL-02` está trazado a `B-MD-001` y ADR-0060; readiness/health de `market_data` no acredita frescura Silver/Gold.
- `policies/registry.yaml` declara `expires: "2026-12-31"` para `MarketDataViewPort`; `architecture_linter/staged_ports.py` rechaza expiración igual a la fecha de evaluación, por lo que el 2026-12-31 la cobertura staged deja de ser válida.
- `ADR-0044` está `ACEPTADO` y es autoridad para staged ports; no se modifica ni se interpreta a favor de golden cuando el linter real y el tracking coinciden en FAIL.
- `GOLDEN PASS != conformidad`: el golden debe fijar deuda gobernada FAIL/PARTIAL, no conversión silenciosa a PASS.
- Las fuentes externas de observabilidad/lifecycle son referencias conceptuales; no crean obligaciones ni findings por analogía.

### Reproducibilidad

```
- commit: 7fb5885facec72fd31a8f34cc3e8d7dee16fd9f0
- branch: feat/external-ingestion-normalizers
- fecha: 2026-12-31
- protocolo: AUDIT_PROTOCOL v2.1
- agente/modelo: opencode/deepseek-v4.1-flash-free
- auditoría: read-only (solo escritura en docs/audits/)
- working tree: WIP preexistente ajeno al agente (ver §10); HEAD evaluado también en /tmp/ocm-audit-head
```

### Versiones de herramientas

- pip-audit 2.10.1
- ruff 0.15.10
- mypy 1.19.1 (compiled: yes)
- bandit 1.9.4
- pytest 9.0.3
- yamllint 1.38.0

### Comandos canónicos citados

- `uv run lint-imports --config architecture_linter/importlinter.toml`
- `uv run python -m architecture_linter --root . --json`
- `uv run pip-audit --ignore-vuln PYSEC-2026-113 --ignore-vuln PYSEC-2026-4403 --ignore-vuln PYSEC-2026-4405 --ignore-vuln PYSEC-2026-4406`
- `uvx yamllint -c .yamllint .`
- `uv run python scripts/audit_validator.py`

### Ejecutados en esta sesión

- `uv run lint-imports --config architecture_linter/importlinter.toml` → **PASS** — `Contracts: 54 kept, 0 broken.`
- `uv run python scripts/engineering_health_check.py` → **PASS** — `Plan ↔ tracker ↔ ADR ↔ contratos ↔ CI alineados`.
- `uv run pytest tests/architecture_linter/test_golden.py -q --no-cov` → **4 passed in 166.12s** (árbol de trabajo actual; el WIP de `oms.py` provee una referencia que enmascara ARCH-006).
- `uv run python -m architecture_linter --root . --json` → **10 PASS / 0 FAIL** en árbol actual (con WIP).
- `uv run python -m architecture_linter --root /tmp/ocm-audit-head --json` → **9 PASS / 1 FAIL**: `ARCH-006` FAIL por `MarketDataViewPort` huérfano y `expires 2026-12-31 coincide con la evaluación 2026-12-31: un staged exige fecha futura (renovación requerida)`.
- `uv run python scripts/audit_validator.py --versions` → versiones listadas arriba.
- `uv run python scripts/audit_validator.py` → **FAIL** — `1 error(es) mecánico(s)`: `[M11] GOLDEN_EXPECTED sin FAIL/PARTIAL: golden vacío sospechoso (¿paso a conformidad?).`
- `date -Iseconds` → `2026-12-31T11:46:34-05:00`.

---

## 5. Matriz de Findings

| ID | Severidad | Clasificación | Estado | Trazabilidad | Evidencia |
|---|---|---|---|---|---|
| F-DPL-01 | CRITICAL | REGRESIÓN | REVALIDADO / OPEN | B-59 PENDIENTE; ADR-0022 | exchanges `enabled: false` en producción; validación exige al menos uno habilitado; runtime no re-inspeccionado en esta sesión |
| F-DPL-02 | MEDIUM | RECOMENDACIÓN | REVALIDADO / OPEN | B-MD-001 PENDIENTE; ADR-0060 | readiness/health no cubren frescura Silver/Gold ni dependencias externas; runtime no re-inspeccionado |
| F-SB-01 | CRITICAL | NUEVO | OPEN | NOT_TRACED; NOT_TRACED | `load_appconfig_standalone` en producción pasa `write_snapshot=True` + `run_id=None` a `load_appconfig_from_hydra`, que lanza `ValueError`; bloquea `market_data`, `live`, `paper` |
| F-SB-02 | HIGH | NUEVO | OPEN | NOT_TRACED; NOT_TRACED | `EnvironmentValidator.check` y `OCM_VALIDATE_ONLY` solo se ejecutan en `apps/app/cli/main.py`; ausentes en live/paper/streaming/market_data/API |
| F-SB-03 | HIGH | NUEVO | OPEN | NOT_TRACED; NOT_TRACED | `ALLOWED_ENVS` acepta `prod`/`staging`; no existen env files para esos alias y `load_appconfig_standalone` cae silenciosamente a `base.yaml` |
| F-SB-04 | MEDIUM | REVALIDADO | OPEN | B-59 PENDIENTE; ADR-0022 | `/ready` devuelve 200 con solo `ctx` inicializado, contrario a su docstring; `/health` no verifica Kafka/Redis/ingesta |
| F-SB-05 | MEDIUM | NUEVO | OPEN | NOT_TRACED; NOT_TRACED | `TracingRuntime.shutdown()` no llama `provider.shutdown()`/`force_flush()`; `run_application` no invoca shutdown de métricas/tracing tras el pipeline |
| F-AUD-01 | HIGH | CONTRADICCIÓN | OPEN | B-MD-004 PENDIENTE; ADR-0044 | HEAD limpio devuelve `ARCH-006 FAIL` el 2026-12-31; `GOLDEN_EXPECTED` declara `PASS`; M11 falla por golden sin FAIL/PARTIAL; WIP de `oms.py` enmascara el fallo |

---

## 6. Fichas Detalladas de Findings

### F-DPL-01 — `ocm-streaming.service` sin cascada de exchanges habilitada en producción

Severity: CRITICAL
Status: OPEN
Classification: REGRESIÓN
Control: Streaming Realtime Data Plane / startup config

Evidence:
- `config/exchanges/bybit.yaml:5` → `enabled: false`.
- `config/exchanges/kucoin.yaml:5` → `enabled: false`.
- `config/exchanges/kucoinfutures.yaml:5` → `enabled: false`.
- `config/env/production.yaml` no define override `exchanges:`; solo `config/env/development.yaml` y `config/env/test.yaml` habilitan bybit.
- `ocm/config/schema.py:865` → `validate_exchanges` exige al menos un exchange habilitado.
- El registro `docs/audits/OCM_AUDIT_FINDINGS_2026-08-28_data-plane-streaming.yaml.md` documenta el fallo de `ocm-streaming.service` por `At least one exchange must be enabled`.
- En esta sesión no se ejecutaron inspecciones de host/systemd; el estado runtime se mantiene como no re-verificado.

Traceability:
- Tracking: B-59 (PENDIENTE)
- ADR: ADR-0022
- Implementation: config/exchanges + config/env/production.yaml + deploy/systemd/
- Tests: NOT_TRACED
- CI: NOT_TRACED
- Evidence: E-SB-01
- Closure: OPEN — requiere decisión humana sobre exchanges y validación en runtime real

### F-DPL-02 — Observabilidad desplegada pero frescura Silver/Gold incompleta

Severity: MEDIUM
Status: OPEN
Classification: RECOMENDACIÓN
Control: Observability / medallion freshness

Evidence:
- `packages/market_data/main.py:498-522` → `/ready` solo comprueba `_state.ctx is None`; no verifica primera ingesta ni frescura Bronze/Silver/Gold.
- `packages/market_data/main.py:468-494` → `/health` solo consulta `_state.healthy` y `guard.should_stop()`.
- `docs/audits/AUDIT_OCM_FORENSIC_COMPLIANCE_2026-11-28.md` documenta Silver/Gold incompletos frente a Bronze y health check sin frescura de capas superiores.
- Observabilidad de runtime (Prometheus/Grafana/Loki/Alertmanager/Promtail) no re-inspeccionada en esta sesión.

Traceability:
- Tracking: B-MD-001 (PENDIENTE)
- ADR: ADR-0060
- Implementation: deploy/scripts/health_check.sh, packages/market_data/main.py
- Tests: NOT_TRACED
- CI: NOT_TRACED
- Evidence: E-SB-02
- Closure: OPEN — requiere extender probes/health check y verificar runtime

### F-SB-01 — `load_appconfig_standalone` bloquea producción con `ValueError` por snapshot sin `run_id`

Severity: CRITICAL
Status: OPEN
Classification: NUEVO
Control: Startup Config Load

Evidence:
- `ocm/config/hydra_loader.py:364` → `_snapshot = write_snapshot if write_snapshot is not None else (_env == "production")`; con `write_snapshot=None` en producción resulta `True`.
- `ocm/config/hydra_loader.py:380-385` → `load_appconfig_standalone` delega en `load_appconfig_from_hydra(..., run_id=run_id, write_snapshot=_snapshot)` con `run_id` default `None` (`:299`).
- `ocm/config/hydra_loader.py:264-269` → si `write_snapshot and run_id is None` lanza `ValueError("load_appconfig_from_hydra: write_snapshot=True requiere run_id...")`.
- `packages/market_data/main.py:72-73` → `RunConfig.from_env()` + `load_appconfig_standalone(env=run_cfg.env)` sin `run_id` ni manejo de `ValueError`.
- `apps/app/cli/live_hydra.py:168-172` y `apps/app/cli/paper_hydra.py:159-163` → llaman `load_appconfig_standalone(env=cli_args.env)` sin `run_id`; solo capturan `(ConfigurationError, ConfigValidationError)`, no `ValueError`.
- Contraste: `apps/app/cli/streaming_hydra.py:137-138` sí pasa `run_id=run_id`; el docstring de `load_appconfig_standalone` (`ocm/config/hydra_loader.py:317-319`) afirma que con `run_id=None` el snapshot se omite, contradiciendo el guard fail-fast.
- `tests/ocm/config/test_snapshot_contract.py:74-90` prueba el guard en `load_appconfig_from_hydra`, pero no hay test de `load_appconfig_standalone(env="production")` sin `run_id`.

Traceability:
- Tracking: NOT_TRACED
- ADR: NOT_TRACED
- Implementation: ocm/config/hydra_loader.py, packages/market_data/main.py, apps/app/cli/live_hydra.py, apps/app/cli/paper_hydra.py
- Tests: tests/ocm/config/test_snapshot_contract.py (cobertura parcial)
- CI: NOT_TRACED
- Evidence: E-SB-03
- Closure: OPEN — unificar contrato `run_id` o pasar `write_snapshot=False` explícito y alinear docstring/tests

### F-SB-02 — Validación de entorno y `OCM_VALIDATE_ONLY` no cubren los entrypoints de servicio

Severity: HIGH
Status: OPEN
Classification: NUEVO
Control: Startup Safety Validation

Evidence:
- `apps/app/cli/main.py:182-183` → `EnvironmentValidator().check(config, run_cfg)` solo se ejecuta en `run_application`.
- `apps/app/cli/main.py:196-198` → `validate_only` solo corta el flujo dentro de `run_application`.
- `packages/market_data/main.py:339-341` → lifespan construye contexto y logging; no invoca `EnvironmentValidator`.
- `apps/app/cli/live_hydra.py:169-183` y `paper_hydra.py:160-181` → cargan config y ensamblan/ejecutan sin `EnvironmentValidator` ni check de `validate_only`.
- `apps/app/cli/streaming_hydra.py:303-333` → carga config y ejecuta streaming sin `EnvironmentValidator`.
- `apps/api/main.py:37-86` → lifespan API verifica solo Redis; no usa `EnvironmentValidator`.
- Consecuencia: el gate `scripts/check_production_gates.py` (`OCM_VALIDATE_ONLY=true uv run python -m app.cli.main`) puede estar verde sin validar la configuración de seguridad de los servicios reales.

Traceability:
- Tracking: NOT_TRACED
- ADR: NOT_TRACED
- Implementation: apps/app/cli/main.py, packages/market_data/main.py, apps/app/cli/live_hydra.py, apps/app/cli/paper_hydra.py, apps/app/cli/streaming_hydra.py, apps/api/main.py
- Tests: NOT_TRACED
- CI: scripts/check_production_gates.py (solo CLI histórico)
- Evidence: E-SB-04
- Closure: OPEN — centralizar bootstrap/validación común o invocar el validator en cada entrypoint

### F-SB-03 — Alias de entorno aceptados sin archivo propio caen silenciosamente a `base.yaml`

Severity: HIGH
Status: OPEN
Classification: NUEVO
Control: Environment Selection

Evidence:
- `ocm/observability/config.py:61` → `ALLOWED_ENVS = {"dev", "development", "staging", "prod", "production", "test"}`.
- `ocm/runtime/run_config.py:101-102` → `RunConfig.__post_init__` valida contra `VALID_ENVS = ALLOWED_ENVS`; acepta `prod` y `staging`.
- `ocm/config/schema.py:82` → `EnvironmentConfig.name: Literal["base", "development", "test", "production"]`; no admite `prod` ni `staging`.
- `config/settings.yaml:20` → `default_env: development`; `config/config.yaml` compone `env: development`.
- `ocm/config/hydra_loader.py:358-362` → si `env/{env}.yaml` no existe, solo emite `logger.debug(...)` y continúa con el merge base+módulos.
- En el repo solo existen `config/env/development.yaml`, `config/env/production.yaml` y `config/env/test.yaml`; no hay archivo para `prod`/`staging`.
- Consecuencia: un `--env prod`/`--env staging` explícito supera `resolve_env` sin rechazo y carga `base.yaml` sin overrides de producción (por ejemplo, `safety.dry_run`, exchanges y logging de producción).

Traceability:
- Tracking: NOT_TRACED
- ADR: NOT_TRACED
- Implementation: ocm/observability/config.py, ocm/runtime/run_config.py, ocm/config/schema.py, ocm/config/hydra_loader.py
- Tests: tests/ocm/config/test_env_resolver.py (cobertura parcial)
- CI: NOT_TRACED
- Evidence: E-SB-05
- Closure: OPEN — unificar enum de entornos y fallar explícitamente si falta el archivo de entorno

### F-SB-04 — Readiness de `market_data` puede declarar listo antes de la primera ingesta

Severity: MEDIUM
Status: OPEN
Classification: REVALIDADO
Control: Lifecycle Health / Readiness

Evidence:
- `packages/market_data/main.py:498-522` → docstring exige “Primera ejecución iniciada (last_run no None) O primera aún en curso”, pero el código solo comprueba `_state.ctx is None`.
- `packages/market_data/main.py:364-366` → `_state.ctx = ctx` y `_state.healthy = True` se asignan antes de crear/lanzar las tareas de ingesta.
- `packages/market_data/main.py:468-494` → `/health` retorna 200 si `_state.healthy` y el guard no está detenido; no comprueba Kafka, Redis ni última ingesta.
- Histórico: readiness/crash-loop y health check L4 ya documentados en `docs/audits/OCM_AUDIT_FORENSIC_COMPLIANCE_2026-11-28.md` y tracking B-59.

Traceability:
- Tracking: B-59 (PENDIENTE)
- ADR: ADR-0022
- Implementation: packages/market_data/main.py
- Tests: NOT_TRACED para readiness real
- CI: NOT_TRACED
- Evidence: E-SB-06
- Closure: OPEN — alinear implementación con docstring y añadir dependencias/frescura

### F-SB-05 — Shutdown de observabilidad no hace flush del tracer ni se invoca tras el pipeline

Severity: MEDIUM
Status: OPEN
Classification: NUEVO
Control: Shutdown / Observability Flush

Evidence:
- `ocm/observability/tracing.py:130` → registra `BatchSpanProcessor(OTLPSpanExporter(...))`.
- `ocm/observability/tracing.py:143-151` → `TracingRuntime.shutdown()` solo cambia `_STARTED = False`; no llama `_ACTIVE_TRACER_PROVIDER.shutdown()` ni `force_flush()`.
- `ocm/observability/metrics_runtime.py:156-163` → `MetricsRuntime.shutdown()` solo marca `_started = False`.
- `apps/app/cli/main.py:175-215` → `run_application` inicializa observabilidad y ejecuta `pipeline_runner`, pero no invoca `shutdown()` de métricas/tracing al finalizar.
- `apps/app/cli/entrypoint.py:128-146` → tras `asyncio.run(_run_all())` y push de métricas retorna sin flush/shutdown de tracing.
- Impacto: spans en buffer del `BatchSpanProcessor` pueden perderse en salida ordenada cuando tracing está habilitado.

Traceability:
- Tracking: NOT_TRACED
- ADR: NOT_TRACED
- Implementation: ocm/observability/tracing.py, ocm/observability/metrics_runtime.py, apps/app/cli/main.py, apps/app/cli/entrypoint.py
- Tests: tests/ocm/observability/test_tracing.py (no cubre flush/shutdown real)
- CI: NOT_TRACED
- Evidence: E-SB-07
- Closure: OPEN — propagar shutdown/flush y cubrirlo con test de lifecycle

### F-AUD-01 — Golden desactualizado vs `ARCH-006` expirado y M11 sin deuda gobernada

Severity: HIGH
Status: OPEN
Classification: CONTRADICCIÓN
Control: Golden / Architecture Governance Integrity

Evidence:
- `policies/registry.yaml:16-28` → `MarketDataViewPort` staged con `expires: "2026-12-31"`.
- `architecture_linter/staged_ports.py` (`_expiry_errors`) rechaza `expires == today`: exige fecha futura.
- `tests/architecture_linter/test_golden.py:21-33` → `GOLDEN_EXPECTED` declara `ARCH-006: Status.PASS` y todas las reglas PASS.
- `uv run python -m architecture_linter --root /tmp/ocm-audit-head --json` (HEAD `7fb5885`) → `ARCH-006: FAIL` con mensaje de expiración `2026-12-31` y 0 consumidores.
- `docs/plans/tracking.yaml:490-514` → `B-MD-004` declara `ARCH-006` FAIL esperado mientras no exista consumidor real.
- En el árbol actual, `packages/trading/application/oms.py:96` (WIP preexistente) importa `MarketDataViewPort`, por lo que el linter ve un consumidor y devuelve PASS; esto enmascara la expiración y explica el `4 passed` del golden actual.
- `scripts/audit_validator.py:474-487` → M11 exige al menos un `FAIL`/`PARTIAL` en `GOLDEN_EXPECTED`; el golden all-PASS dispara `GOLDEN_EXPECTED sin FAIL/PARTIAL: golden vacío sospechoso`.

Traceability:
- Tracking: B-MD-004 (PENDIENTE)
- ADR: ADR-0044
- Implementation: policies/registry.yaml, tests/architecture_linter/test_golden.py, scripts/audit_validator.py
- Tests: tests/architecture_linter/test_golden.py
- CI: policy-gate / audit_validator
- Evidence: E-SB-08
- Closure: OPEN — decisión humana sobre expiración/renovación, golden honesto y resolver Contradicción sin tocar WIP

---

## 7. Matriz de Riesgos

| Riesgo | Probabilidad | Impacto | Mitigación propuesta | Finding |
|---|---|---|---|---|
| Servicios producción no arrancan por `ValueError` de snapshot | Alta en `env=production` | Crítico | Corregir contrato standalone y añadir test de producción sin `run_id` | F-SB-01 |
| Config inválida de producción pasa el gate y falla en runtime | Media | Alto | Validación común en todos los entrypoints | F-SB-02 |
| Alias `prod`/`staging` cargan defaults base | Media | Alto | Rechazar alias sin archivo o mapear a `production` | F-SB-03 |
| Readiness falso verde durante arranque/parada de ingesta | Media | Medio | Chequear primera ingesta y dependencias | F-SB-04 |
| Pérdida de spans en shutdown ordenado | Baja/Media (tracing off por defecto) | Medio | `provider.shutdown()` + test | F-SB-05 |
| Gate M11/golden usado como conformidad falsa | Alta mientras siga all-PASS | Alto | Golden honesto con FAIL/PARTIAL y resolver expiración | F-AUD-01 |
| Streaming sin exchange habilitado en producción | Alta si no hay override | Crítico | Habilitar exchange gobernado y validar startup | F-DPL-01 |
| Frescura Silver/Gold invisible en health | Media | Medio | Extender health check L4 | F-DPL-02 |

---

## 8. Matriz de Controles

**Reconciliación de controles:** Controles = PASS(5) + FAIL(8) + PARTIAL(1) + NO_VERIFICADO(1) = 15

| ID | Control | Evidencia | Estado |
|---|---|---|---|
| C-01 | Baseline Git/HEAD registrado | `git rev-parse HEAD` = `7fb5885...`; rama `feat/external-ingestion-normalizers` | PASS |
| C-02 | Escritura limitada a `docs/audits/` | WIP preexistente no tocado; solo informe nuevo | PASS |
| C-03 | Contratos import-linter | `Contracts: 54 kept, 0 broken.` | PASS |
| C-04 | Engineering health | `[EngineeringHealth] PASS` | PASS |
| C-05 | Architecture linter árbol actual | `--root . --json`: 10 PASS, 0 FAIL (WIP enmascara ARCH-006) | PASS |
| C-06 | Architecture linter HEAD limpio | `--root /tmp/ocm-audit-head --json`: `ARCH-006` FAIL por expiración 2026-12-31 | FAIL |
| C-07 | Golden honesto / M11 semántico | `GOLDEN_EXPECTED` todo PASS; M11 exige FAIL/PARTIAL | FAIL |
| C-08 | Validador mecánico por defecto | `audit_validator.py` → M11 `GOLDEN_EXPECTED sin FAIL/PARTIAL` | FAIL |
| C-09 | Startup standalone en producción | `load_appconfig_standalone` con `env=production` y `run_id=None` lanza `ValueError` | FAIL |
| C-10 | Validación de entorno en entrypoints | `EnvironmentValidator` solo en `apps/app/cli/main.py` | FAIL |
| C-11 | Selección de entorno/alias | `prod`/`staging` aceptados sin env file y fallback silencioso a `base.yaml` | FAIL |
| C-12 | Readiness/health honestos | `/ready` 200 solo con `ctx`; `/health` sin Kafka/Redis/frescura | FAIL |
| C-13 | Shutdown de observabilidad | `TracingRuntime.shutdown()` no hace flush; no invocado tras pipeline | PARTIAL |
| C-14 | Lifecycle runtime real (systemd/host) | No inspeccionado en esta sesión; B-59 PENDIENTE | NO_VERIFICADO |
| C-15 | Estado canónico de streaming | `F-DPL-01` revalidado estáticamente; runtime no re-inspeccionado | FAIL |

---

## 9. Matriz de Decisiones

| ID | Pregunta / Decisión | Opciones | Consecuencias | Evidencia | Finding | Estado |
|---|---|---|---|---|---|---|
| D-SB-01 | ¿Cómo resolver `write_snapshot` en standalone producción? | A) pasar `run_cfg.run_id` desde todos los callers; B) `write_snapshot=False` explícito y documentar; C) cambiar default de standalone | A mantiene auditoría y requiere actualizar 3 callers; B omite snapshot en producción; C altera contrato compartido | `ocm/config/hydra_loader.py:264-269,364,380-385` | F-SB-01 | BLOCKING |
| D-SB-02 | ¿Dónde vive la validación de entorno obligatoria? | A) helper común invocado por todos los entrypoints; B) duplicar en cada entrypoint; C) mantener solo CLI legacy | A evita bypass; B incrementa deriva; C deja servicios reales sin gate | `apps/app/cli/main.py:182-183` vs entrypoints | F-SB-02 | BLOCKING |
| D-SB-03 | ¿Aceptar aliases `prod`/`staging` o eliminarlos? | A) eliminar de `ALLOWED_ENVS`; B) mapear `prod→production` y `staging→staging.yaml`; C) fallar si falta env file | A/B reducen ambigüedad; C obliga a añadir configs; mantener fallback silencioso es inseguro | `ocm/observability/config.py:61`, `ocm/config/hydra_loader.py:358-362` | F-SB-03 | BLOCKING |
| D-SB-04 | ¿Qué hacer con `MarketDataViewPort` expirado? | A) renovar staged con nueva fecha/decisión humana; B) cablear B-MD-004; C) retirar staged y aceptar FAIL gobernado en golden | A/B mantienen cobertura; C hace explícita la deuda; golden all-PASS no es válido | `policies/registry.yaml:16-28`, `docs/plans/tracking.yaml:490-514` | F-AUD-01 | BLOCKING |
| D-SB-05 | ¿Readiness debe exigir primera ingesta? | A) sí, alinear código con docstring; B) mantener `ctx` y corregir docstring; C) añadir freshness Kafka/Redis | A/C detectan fallos reales; B hace honesto el contrato | `packages/market_data/main.py:498-522` | F-SB-04 | NON_BLOCKING |
| D-SB-06 | ¿Shutdown debe hacer flush de tracing? | A) `provider.shutdown()`/`force_flush` en shutdown y llamarlo al final; B) aceptar pérdida | A preserva spans; B deja pérdida silenciosa | `ocm/observability/tracing.py:130,143-151` | F-SB-05 | NON_BLOCKING |

---

## 10. Integridad

- **Working tree:** se preservó el WIP preexistente. Al inicio de la sesión: `M docs/plans/tracking.yaml`, `M opencode.json`, `MM packages/market_data/adapters/outbound/kafka_gap_publisher.py`, `MM packages/market_data/infrastructure/kafka/producer.py`, `M packages/trading/application/oms.py`, `M packages/trading/infrastructure/kafka/trade_tracker_consumer.py`, `A shared/kafka/headers.py`, `A tests/kafka/test_headers.py`, `M tests/market_data/infrastructure/kafka/test_producer_adapter.py`, `MM tests/market_data/infrastructure/test_kafka_gap_publisher.py`, `?? shared/kafka/_base.py`. No se modificó ninguno; el informe es el único archivo nuevo del agente en `docs/audits/`.
- **Secretos:** no se leyó `.env`, `deploy/host.env` ni `ocm --cfg job`; no se imprimieron credenciales.
- **Limitaciones:** no se ejecutaron inspecciones de systemd/Docker/host ni pruebas de reinicio; los estados runtime se clasifican `NO_VERIFICADO` cuando no hay evidencia directa en esta sesión.
- **WIP y HEAD:** la evaluación de `ARCH-006` en HEAD se hizo exportando `HEAD` a `/tmp/ocm-audit-head`; el árbol sucio añade una referencia `MarketDataViewPort` en `oms.py` que cambia el resultado a PASS. El informe distingue ambas mediciones.
- **M11/M12–M25:** el validador por defecto seguirá fallando M11 mientras `GOLDEN_EXPECTED` no contenga FAIL/PARTIAL o cambie el estado real; no se corrigió porque la auditoría es read-only. Las secciones de este informe cumplen M12–M20; las referencias de los findings nuevos generan avisos M17 al no existir en el registro canónico, lo cual es esperado y no modifica el registro.
- **Reconciliación final:** total findings 8; suma por clasificación `1+1+4+1+1 = 8`; suma por severidad `2+3+3 = 8`. Controles `5+8+1+1 = 15`.

## 11. Roadmap de Remediación

1. **P0 (bloqueante):** corregir F-SB-01 en `hydra_loader.py` y los tres callers; añadir test `load_appconfig_standalone(env="production")` con `run_id` y sin `run_id`; verificar `live`/`paper`/`market_data` con config producción sin exponer secretos.
2. **P0:** resolver D-SB-04/F-AUD-01 con decisión humana: renovar/cablear/retirar `MarketDataViewPort`, actualizar `GOLDEN_EXPECTED` a estado real y eliminar el falso PASS por WIP no gobernado.
3. **P1:** implementar validación común de entorno/bootstrap en todos los entrypoints (F-SB-02) y unificar alias de entorno con fallo explícito ante archivo ausente (F-SB-03).
4. **P1:** corregir `/ready` y `/health` para reflejar primera ingesta y dependencias; extender cobertura a frescura Silver/Gold (F-SB-04/F-DPL-02).
5. **P2:** implementar shutdown/flush real de tracing y métricas con test de lifecycle (F-SB-05); documentar/cerrar B-59 con drill de reinicio y validar `F-DPL-01` en el runtime real.
