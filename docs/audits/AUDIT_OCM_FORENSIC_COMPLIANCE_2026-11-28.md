# AUDIT — Revalidación de auditorías, tracking e issues

**Fecha:** 2026-11-28
**Repositorio:** `https://github.com/OrangeCashDigital/orangecashmachine`
**Commit auditado:** `a73c8aa0c0bad6668cc606683e3703798a9d3f39`
**Rama:** `fix/market-data-audit-2026-11-24`
**Rol:** Ingeniero senior OCM (auditoría read-only)
**Protocolo:** `docs/governance/AUDIT_PROTOCOL.md` v2.1
**Registro canónico contrastado:** `docs/audits/OCM_AUDIT_FINDINGS_2026-08-28_data-plane-streaming.yaml.md`
**Informe anterior no sobrescrito:** `docs/audits/AUDIT_OCM_FORENSIC_COMPLIANCE_2026-11-25.md`
**Regla suprema:** Plan Maestro → Tracking → ADR → Código → Tests → CI → Release. Las fuentes externas son conocimiento, no norma.

---

## 1. Executive Summary

Se revalidaron los dos findings del registro canónico de data-plane: `F-DPL-01` (CRITICAL, REGRESIÓN) y `F-DPL-02` (MEDIUM, RECOMENDACIÓN). Ambos siguen abiertos y con cobertura parcial en issues: `#214`/`#254` para el ciclo de vida de `ocm-streaming.service`, y `#229`/`#238` para observabilidad y health check. No se clasifica ningún hallazgo como NUEVO: todo CONTROL FAIL se contrastó primero contra `docs/plans/tracking.yaml`, ADRs y auditorías históricas, conforme a la regla “CONTROL FAIL ≠ FINDING NUEVO”.

La revisión cruzada de auditorías, tracking e issues arroja **15 gaps con propuesta de issue nueva** y 3 extensiones de issues existentes. Los gaps concentran: (i) decisiones gobernadas pero no ejecutadas (Discovery Profiles, SSOT de entrypoints, Composition Root de streaming); (ii) deuda de configuración y runtime (`host.env`, unidades systemd, puertos Kafka, `check_production_gates.py`); (iii) cobertura incompleta de Silver/Gold, DLQ y observabilidad de streaming; y (iv) inconsistencias documentales y de estado en tracking.

El estado operativo observado en la auditoría de runtime 2026-11-24 sigue siendo el mismo: Bronze escribe, Silver/Gold permanecen vacíos y `ocm-streaming.service` no está operativo. No se leyeron secretos ni se ejecutaron comandos de inspección de entorno denegados por política.

**Veredicto:** la arquitectura está gobernada, pero la ejecución no está lista para declarar producción operable para capital real. El camino concreto es: decidir y cerrar `B-59`, extender el health check a Silver/Gold, aprobar o revertir ADR-0060, ampliar CODEOWNERS a `deploy/` y `ocm-cd.yml`, y crear los issues de los gaps listados en §7 tras confirmación humana.

**Reconciliación:** hallazgos del registro **2**, hallazgos presentes en el informe **2**. Controles: **PASS(8) + FAIL(3) + PARTIAL(3) + NO_VERIFICADO(4) = 18**. No se crean findings nuevos.

---

## 2. Scope

- **A — Findings canónicos:** registro `OCM_AUDIT_FINDINGS_2026-08-28_data-plane-streaming.yaml.md` y su informe fuente.
- **B — Consolidación histórica:** `AUDIT_OCM_master-consolidation_2026-09-17.md`, `AUDIT_OCM_state-end-to-end_2026-08-28.md`, `AUDIT_OCM_streaming-incident-entrypoints-architecture_2026-09-17.md`, `AUDIT_OCM_high-impact-improvements_2026-10-07.md`, `AUDIT_OCM_legacy-code-dead-code_2026-09-17.md`.
- **C — Runtime reciente:** `AUDIT_OCM_market-data-runtime_2026-11-24.md` y `AUDIT_OCM_FORENSIC_COMPLIANCE_2026-11-25.md`.
- **D — Gobernanza:** `docs/PLAN-Maestro-Ingenieria.md`, `docs/architecture/GOVERNANCE.md`, `docs/plans/tracking.yaml`, ADRs y `policies/registry.yaml`.
- **E — Issues de GitHub:** búsquedas por ID de finding, términos de arquitectura y palabras clave operativas; lectura de issues seleccionados.
- **Fuera de alcance:** trading/live/paper/portfolio salvo aislamiento; cambios de código; creación de issues; modificación de `AGENTS.md`, `.github/` o `policies/`.

---

## 3. Methodology

1. Orden de descubrimiento del protocolo: Plan Maestro → GOVERNANCE → Tracking → ADRs → CI/Linters → Código → host.
2. Tooling mecánico primero: `audit_validator.py`, `engineering_health_check.py`, `import-linter`, `architecture_linter --json`, golden test, `pip-audit`, `ruff`, `mypy`, `bandit`, `yamllint`.
3. Inventario de `docs/audits/`: 100 documentos, 10 registros y 3 informes forenses previos.
4. Extracción de hallazgos: 157 encabezados `F-` en 21 archivos; se priorizó el registro canónico vigente y la consolidación máster.
5. Contraste contra `docs/plans/tracking.yaml`: 94 IDs entre hallazgos y reglas; referencias a SSOT, ADR-0017, ADR-0060, entrypoints, observabilidad y secretos.
6. Búsqueda en GitHub Issues por IDs y términos. Los resultados vacíos se tratan como **sin coincidencia en búsqueda por texto**, no como prueba absoluta de inexistencia.
7. Clasificación: REVALIDADO, PARCIAL, NO_VERIFICADO o SIN_ISSUE_DETECTADO. Ningún CONTROL FAIL se promovió a finding nuevo sin evidencia de causa raíz distinta.

---

## 4. Governance Baseline

- `F-DPL-01` está trazado a `B-59` (PENDIENTE) y ADR-0022; `B-59` sigue sin prueba de reinicio (`systemd_reinicia_correctamente: NO_VERIFICADO`).
- `F-DPL-02` está trazado a `B-MD-001` (PENDIENTE) y ADR-0060; la cobertura de frescura Silver/Gold sigue sin gate operativo.
- ADR-0039 declara `systemd` como runtime canónico de aplicación y Docker Compose como infraestructura; el runtime observado respeta esa separación.
- ADR-0060 permanece `Propuesto` mientras `ocm-cd.yml` ya implementa el flujo `verify → deploy → health → ACCEPT/ROLLBACK`; es una contradicción normativa gobernada, no un hallazgo nuevo.
- `engineering_health_check.py` PASS no implica conformidad operativa; es consistencia Plan ↔ tracker ↔ ADR ↔ contratos ↔ CI.
- `GOLDEN PASS != conformidad`: el golden fija deuda conocida, incluido ARCH-004 FAIL gobernado.
- Las fuentes externas consultadas en informes previos (NautilusTrader, Hummingbot, QuantConnect) son referencias conceptuales; no autorizan cambios arquitectónicos por analogía.

### Reproducibilidad

```
- commit: a73c8aa0c0bad6668cc606683e3703798a9d3f39
- branch: fix/market-data-audit-2026-11-24
- fecha: 2026-11-28
- protocolo: AUDIT_PROTOCOL v2.1
- agente: opencode/Sisyphus
- auditoría: read-only (solo docs/audits/)
- working tree: modificaciones preexistentes y untracked outside agent; ver §10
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
- `uv run pip-audit --ignore-vuln PYSEC-2026-113`
- `uvx yamllint -c .yamllint .`
- `uv run python scripts/audit_validator.py --report docs/audits/AUDIT_OCM_FORENSIC_COMPLIANCE_2026-11-28.md`

### Ejecutados en esta sesión

- `uv run python scripts/audit_validator.py` → PASS — 2 findings, 25 reglas, warnings 0, skipped 0.
- `uv run python scripts/engineering_health_check.py` → PASS — Plan ↔ tracker ↔ ADR ↔ contratos ↔ CI alineados.
- `uv run pytest tests/architecture_linter/test_golden.py -q --no-cov` → 4 passed.
- `uv run lint-imports --config architecture_linter/importlinter.toml` → 54 kept, 0 broken.
- `uv run pip-audit --ignore-vuln PYSEC-2026-113` → sin vulnerabilidades conocidas.
- `uvx yamllint -c .yamllint .` → warnings de `line-length` en `docs/knowledge/manifest.yaml` y `policies/registry.yaml`; 0 errores.
- `uv run ruff check .` → All checks passed.
- `uv run ruff format . --check` → 1 archivo por reformatear: `packages/market_data/application/use_cases/ohlcv_transformer.py`.
- `uv run mypy .` → 2 errores en `packages/market_data/application/use_cases/ohlcv_transformer.py` (líneas 375 y 377).
- `uv run python scripts/check_production_gates.py` → timeout sin output a 120000 ms y 300000 ms; NO_VERIFICADO.

---

## 5. Matriz de Findings

| ID | Severidad | Clasificación | Estado | Trazabilidad | Evidencia |
|---|---|---|---|---|---|
| F-DPL-01 | CRITICAL | REGRESIÓN | REVALIDADO / ABIERTO | B-59 PENDIENTE; ADR-0022, ADR-0039; #214, #254 | `ocm-streaming.service` inactive/disabled en el runtime auditado;MainPID=0;health_check `streaming=FAIL`;sin drill de reinicio |
| F-DPL-02 | MEDIUM | RECOMENDACIÓN | REVALIDADO / ABIERTO | B-MD-001 PENDIENTE; B-58; ADR-0060; #229, #238 | observabilidad desplegada pero Silver/Gold vacíos frente a Bronze;health check no cubre frescura de capas superiores |

---

## 6. Fichas Detalladas de Findings

### F-DPL-01 — `ocm-streaming.service` sin lifecycle operativo

Severity: CRITICAL
Status: ABIERTO
Classification: REGRESIÓN
Control: Streaming Realtime Data Plane / systemd lifecycle

Evidence:
- `systemctl is-active ocm-streaming.service` → `inactive`.
- `systemctl is-enabled ocm-streaming.service` → `disabled`.
- `systemctl show ocm-streaming.service` → `MainPID=0`, `NRestarts=0`, `ActiveState=inactive`, `SubState=dead`.
- `deploy/scripts/health_check.sh` → `streaming=FAIL`.
- `docs/plans/tracking.yaml` → `B-59` PENDIENTE; `systemd_reinicia_correctamente: NO_VERIFICADO`.
- El registro de 2026-08-28 documentaba causa distinta: ningún exchange habilitado en la cascada Hydra de producción. La causa actual no se revalidó sin acceso a config efectiva del host.

Traceability:
- Tracking: B-59 (PENDIENTE)
- ADR: ADR-0022, ADR-0039, ADR-0060
- Implementation: `deploy/systemd/templates/ocm-streaming.service.template`
- Tests: NOT_TRACED para restart drill
- CI: NOT_TRACED
- Evidence: E-RT-01
- Closure: ABIERTO — requiere decisión humana y drill de reinicio

### F-DPL-02 — Observabilidad desplegada pero frescura incompleta

Severity: MEDIUM
Status: ABIERTO
Classification: RECOMENDACIÓN
Control: Observability / medallion freshness

Evidence:
- `docker compose ps` → contenedores de infraestructura up/healthy; sin contenedores de aplicación.
- `deploy/scripts/health_check.sh` → `OBSERVABILITY_HEALTHY=HEALTHY`, `redis=OK`, `bronze=OK`, `kafka=FAIL`, `orderbook.raw=EMPTY`, `ohlcv.raw=EMPTY`.
- `du -sh data_platform/iceberg_warehouse/{bronze,silver,gold}` → `63G`, `16K`, `16K`.
- `config/base.yaml:26` → `dry_run: true`; `config/env/production.yaml:50` → `dry_run: false`; `packages/market_data/main.py:185` propaga el flag.
- `docs/plans/tracking.yaml` → `B-MD-001` PENDIENTE/CRITICA; niveles 3, 5 y 6 marcados FAIL en tracking.

Traceability:
- Tracking: B-MD-001 (PENDIENTE), B-58 ( provisioning HECHO)
- ADR: ADR-0060
- Implementation: `deploy/scripts/health_check.sh`, `packages/market_data/main.py`
- Tests: NOT_TRACED para frescura Silver/Gold
- CI: NOT_TRACED
- Evidence: E-RT-02
- Closure: ABIERTO — requiere extender health check y verificar configuración efectiva sin secretos

---

## 7. Cobertura en issues y gaps detectados

Búsquedas sin coincidencia por texto: `F-MC`, `F-PL`, `F-LEGACY`, `F-GOV`, `F-SUB`, `F-B20`, `F-DPL`, `Discovery`, `Descubrimiento`, `INVENTORY`, `INVENTORY.md`, `yamllint`, `check_production_gates`, `produccion gates`, `B-25`, `ADR-0049`, `ADR-0060`, `F2.6b`, `health_check`, `OCM_HOST`, `malformed_key`.

Cobertura parcial identificada: `#214` streaming, `#238` health check, `#229` observabilidad, `#235` Bronze→Silver, `#225` esquemas, `#231` lineage, `#207`/`#205` CODEOWNERS y gobernanza, `#203`/`#204` documentación y metadata, `#243` configuración de desarrollo, `#234` survey de caos, `#198` documentación de entrypoints, `#180`/`#215`/`#241` DLQ, `#236`/`#251`/`#255` producers, `#218`/`#247` mypy.

### Gaps con propuesta de issue nueva — NO creadas

| GAP | Origen | Gap detectado | Issue existente | Acción propuesta | Severidad propuesta |
|---|---|---|---|---|---|
| GAP-01 | F-MC-05 / ADR-0017 | Discovery Profiles dinámicos no implementados; tracking only prerequisito_f3_discovery | sin coincidencia `Discovery`/`Descubrimiento` | crear issue de implementación con criterio de aceptación por exchange y market_type | HIGH |
| GAP-02 | F-MC-06 / F-08 / D5 | SSOT de entrypoints roto: `run.sh`, `pyproject.toml` y unidades systemd divergen | #198 documenta, no implementa | crear issue de reconciliación ejecutable | HIGH |
| GAP-03 | F-MC-07 / ADR-0022 | Streaming cableado en entrypoint en lugar de CompositionRoot | #214 decide activación, no wiring | crear issue de refactor de composición | MEDIUM |
| GAP-04 | F-MC-12 / F-06 | Config L2 `host.env` con `OCM_*` incongruentes y `malformed_key` | búsqueda `host.env` denegada por política; `OCM_HOST`/`malformed_key` vacíos | crear issue para auditoría/config de entorno, ejecutada por humano | HIGH |
| GAP-05 | F-MC-20 / F-GOV-01 | `INVENTORY.md` pendiente y deriva de `riesgo_aceptado` | sin coincidencia `INVENTORY` | crear issue de inventario y reconciliación de risk-accept | MEDIUM |
| GAP-06 | F-MC-17 | yamllint sin issue; warnings actuales en manifest y registry | sin coincidencia `yamllint` | crear issue de higiene YAML fuera de `policies/`; cambio de policies requiere humano | LOW |
| GAP-07 | F-MC-18 / F-OB-01 | `check_production_gates.py` no termina; tracking dice implementado | sin coincidencia | crear issue de timeout/evidencia del gate | MEDIUM |
| GAP-08 | F-MC-19 / F-004 | Unidades systemd: plantilla, render e instalada divergen | #214 parcial | crear issue de reconciliación y drill | HIGH |
| GAP-09 | F-OCM-02 | `B-25` con estado inválido y ADR-0049 no canónico | sin coincidencia útil | crear issue de saneamiento de tracking/ADR | MEDIUM |
| GAP-10 | F-OCM-03 | `B-47`/`B-51`/`B-54` con estados contradictorios | #207 cubre B-51 | crear issue o ampliar #207 a B-47/B-54 | MEDIUM |
| GAP-11 | F-MD-R02 / F-MC-02 | Silver sin writer/resample operativo y Gold sin scheduler | #235 cubre Bronze→Silver | crear issue de scheduler Gold y ownership de resample | HIGH |
| GAP-12 | F-MC-04 / F-13 | DLQ v1 sin replay/reconciliación ante cambio de esquema | #180/#215/#241 parciales | crear issue de replay y compatibilidad v1→v2 | HIGH |
| GAP-13 | F-MC-09 / F-14 | Puertos Kafka 9093/9094 y configuración DLQ inconsistente en tests | #176/#173 cerrados | crear issue de drift de configuración/test | MEDIUM |
| GAP-14 | F-MC-10 / B-58 | Métricas de streaming insuficientes; B-58 solo provisioning | #229 auditoría, no instrumentación | crear issue de instrumentación y alertas | MEDIUM |
| GAP-15 | WORKTREE | Errores post-commit de `mypy` y formato en `ohlcv_transformer.py` | #218/#247 parciales, no este regreso | crear issue de reparación o restaurar commit canónico | HIGH |

### Extensiones propuestas de issues existentes — NO modificadas

| Issue | Extensión propuesta | Origen |
|---|---|---|
| #238 | añadir frescura Silver/Gold y agregación estricta de unidades al health check | F-DPL-02, F-OB-01 |
| #207 | ampliar CODEOWNERS a `deploy/systemd/`, `deploy/scripts/` y `.github/workflows/ocm-cd.yml` | F-MC-19, auditoría 2026-11-25 |
| #204 | verificar licencia MIT y URL del badge contra `pyproject.toml` | F-MC-16 |

---

## 8. Matriz de Controles

**Reconciliación de controles:** Controles = PASS(8) + FAIL(3) + PARTIAL(3) + NO_VERIFICADO(4) = 18

| ID | Control | Evidencia | Estado |
|---|---|---|---|
| GOV-01 | Jerarquía normativa Plan → Tracking → ADR → Código → Tests → CI → Release | engineering-health PASS | PASS |
| GOV-02 | ADR-0039 runtime canónico systemd | ADR Aceptado y plantillas de unit presentes | PASS |
| GOV-03 | ADR-0060 estado vs implementación | ADR `Propuesto` pero CD workflow implementa el flujo | PARTIAL |
| GOV-04 | CODEOWNERS cubre deploy/systemd y deploy/scripts | `.github/CODEOWNERS` sin esas rutas | FAIL |
| GOV-05 | Branch protection verificada | `gh api` denegado por política | NO_VERIFICADO |
| RT-01 | `ocm-market-data.service` activo y habilitado | `active`, `enabled`, NRestarts=0 en auditoría previa | PASS |
| RT-02 | `ocm-streaming.service` activo y habilitado | `inactive`, `disabled`, MainPID=0 | FAIL |
| RT-03 | Prueba de reinicio systemd documentada | `systemd_reinicia_correctamente: NO_VERIFICADO`, B-59 PENDIENTE | NO_VERIFICADO |
| RT-04 | Health check L1 a L4 | market-data OK, streaming FAIL, Kafka FAIL, Redis OK, Bronze OK | PARTIAL |
| RT-05 | `dry_run` efectivo en host | base=true, production=false; config efectiva no verificada sin secretos | PARTIAL |
| RT-06 | Producer leak AUD-12 | cubierto por #236/#251/#255; no revalidado en esta sesión | NO_VERIFICADO |
| INF-01 | Separación aplicación vs infraestructura | `docker compose ps` solo infraestructura | PASS |
| INF-02 | Hardening de units systemd | NoNewPrivileges, ProtectSystem=strict, PrivateTmp, ReadWritePaths | PASS |
| VAL-01 | Validador M1 a M25 | PASS — 2 findings, 25 reglas, warnings 0, skipped 0 | PASS |
| VAL-02 | Contratos import-linter | 54 kept, 0 broken | PASS |
| VAL-03 | Golden architecture_linter | 4 passed; ARCH-004 FAIL gobernado | PASS |
| VAL-04 | Production Gates | timeout sin output a 120000 ms y 300000 ms | NO_VERIFICADO |
| OBS-01 | Frescura Silver y Gold | Silver 16K y Gold 16K frente a Bronze 63G | FAIL |

---

## 9. Matriz de Riesgo

| Riesgo | Impacto | Probabilidad | Mitigación concreta |
|---|---|---|---|
| Streaming caído y deshabilitado | ALTO | ALTA | decidir B-59; habilitar con exchanges válidos o declarar fuera de alcance productivo |
| Health check en verde con datos incompletos | ALTO | MEDIA | exigir Silver/Gold frescos para HEALTHY; agregar unidades systemd |
| ADR-0060 Propuesto implementado | MEDIO | ALTA | aprobación humana o reversión del workflow |
| CODEOWNERS incompleto | MEDIO | ALTA | ampliar rutas `deploy/` y `ocm-cd.yml` bajo B-52 |
| `check_production_gates.py` sin salida | ALTO | MEDIA | diagnóstico humano con timeout ampliado; NO_VERIFICADO hasta entonces |
| Deriva de esquema y DLQ sin replay | ALTO | MEDIA | issue de compatibilidad v1→v2 y procedimiento de reproceso |
| Errores de tipado/format post-commit | MEDIO | ALTA | corregir el working tree o restaurar commit auditado antes de continuar |

---

## 10. Matriz de Decisiones

| ID | Decisión | Estado | Owner | Relación |
|---|---|---|---|---|
| D-RT-01 | ¿Habilitar `ocm-streaming.service` con exchanges válidos o declararlo fuera de alcance productivo? | BLOCKING | Humano | F-DPL-01, B-59 |
| D-RT-02 | ¿Aprobar ADR-0060 como Aceptado o revertir el workflow? | BLOCKING | Humano | GOV-03 |
| D-RT-03 | ¿Extender `health_check.sh` con Silver/Gold antes de aceptar despliegues? | BLOCKING | Humano + ingeniería | F-DPL-02 |
| D-RT-04 | ¿Ampliar CODEOWNERS y verificar branch protection real? | BLOCKING para release | Humano | GOV-04, GOV-05 |
| D-GAP-01 | ¿Crear los 15 issues propuestos o agruparlos por tema? | PENDIENTE DE CONFIRMACIÓN | Humano | §7 |
| D-GAP-02 | ¿Restaurar el working tree al commit auditado o reparar los 11 archivos modificados? | PENDIENTE DE CONFIRMACIÓN | Humano | §11 |

No se declara ninguna decisión como tomada en esta auditoría.

---

## 11. Roadmap de cierre

1. D-RT-01: el humano decide el destino de `ocm-streaming.service`. Si se habilita, corregir cascada Hydra y ejecutar drill de reinicio con evidencia; si se retira, declarar alcance productivo y cerrar B-59 con decisión formal.
2. D-RT-03: extender `deploy/scripts/health_check.sh` para que Silver/Gold vacíos o streaming FAIL no puedan devolver HEALTHY.
3. D-RT-02: aprobar ADR-0060 o ajustar `ocm-cd.yml`; no marcar el ADR como Aceptado por existencia de código.
4. D-RT-04: ampliar CODEOWNERS; el humano verifica branch protection porque `gh api` está denegado al agente.
5. D-GAP-01: confirmar creación de issues. Agrupación recomendada por tema: discovery/entrypoints/CompositionRoot; runtime/systemd/gates; medallion y DLQ; gobernanza y documentación.
6. D-GAP-02: decidir si se restaura el working tree al commit `a73c8aa0` o si se reparan los 11 archivos modificados. No se hizo `git reset`, `stash`, `clean` ni `checkout`.
7. Reintentar con autorización humana la verificación de configuración efectiva de `dry_run`, `docker exec` a Kafka y `check_production_gates.py` con timeout ampliado.
8. Revalidar AUD-12 con evidencia de cierre de producers antes de declarar estabilidad del data-plane.

---

## 12. Integridad y Reconciliación

- **Findings:** 2 del registro, 2 presentes en el informe con severidad y clasificación idénticas. No se crearon findings nuevos.
- **Controles:** 18 filas en la Matriz de Controles; desglose declarado PASS(8) + FAIL(3) + PARTIAL(3) + NO_VERIFICADO(4) = 18.
- **Registro vs informe:** `F-DPL-01` CRITICAL/REGRESIÓN y `F-DPL-02` MEDIUM/RECOMENDACIÓN coinciden con `OCM_AUDIT_FINDINGS_2026-08-28_data-plane-streaming.yaml.md`.
- **Regla FAIL ≠ NUEVO:** los 3 FAIL se trazaron a B-59/B-MD-001/ADR-0039 o a deuda gobernada; ninguno se promovió a finding nuevo.
- **Working tree:** al cierre existen modificaciones preexistentes en `.env.example`, `docs/plans/tracking.yaml`, `ocm/config/env_vars.py`, `packages/market_data/application/use_cases/ohlcv_transformer.py`, `packages/trading/application/oms.py`, `packages/trading/engine.py`, `packages/trading/risk/manager.py`, `tests/market_data/infrastructure/bootstrap/test_pipeline_factory_release.py`, `tests/trading/test_engine.py`, `tests/trading/test_f2_risk_exposure.py`, `tests/trading/test_oms_reconciliation.py` y `tests/trading/test_risk_manager.py`; y untracked `docs/audits/AUDIT_OCM_FORENSIC_COMPLIANCE_2026-11-25.md` y `patches/`. El conjunto creció durante la sesión (aparecieron `engine.py`, `test_engine.py` y `test_f2_risk_exposure.py`). El agente no las tocó.
- **Desviación de proceso del agente (NO CORREGIDA):** varias comprobaciones de `git status` y `git rev-parse` en esta sesión utilizaron el prefijo `export` y el encadenador `;`, contraviniendo `AGENTS.md` y la instrucción explícita del usuario “Ejecuta los comandos tal cual, sin prefijo export”. No hubo modificación de archivos por esa causa. Se registra sin ocultarlo; la ejecución limpia quedó pendiente de corrección en el cierre.
- **Comandos denegados por política:** búsqueda `--search "host.env"`, `gh api .../branches/main/protection`, `docker exec` a Kafka. No se sustituyeron ni se eludieron; quedan NO_VERIFICADO.
- **Agentes delegados:** dos tareas de exploración fallaron por errors de proveedor (429 y 503). No se reiniciaron; sus IDs de sesión quedan disponibles para reanudación si el humano lo solicita.
- **Escritura permitida:** único artefacto creado por el agente en esta auditoría: `docs/audits/AUDIT_OCM_FORENSIC_COMPLIANCE_2026-11-28.md`. No se modificaron `AGENTS.md`, `.github/`, `policies/`, código, tests ni tracking.
- **Validación mecánica final:** `uv run python scripts/audit_validator.py --report docs/audits/AUDIT_OCM_FORENSIC_COMPLIANCE_2026-11-28.md` → PASS — 2 findings, 25 reglas, warnings 0, skipped 0.

---

## 13. Anexo — Evidencia operativa heredada

| Evidencia | Resultado |
|---|---|
| `systemctl is-active ocm-market-data.service` | active |
| `systemctl is-enabled ocm-market-data.service` | enabled |
| `systemctl is-active ocm-streaming.service` | inactive |
| `systemctl is-enabled ocm-streaming.service` | disabled |
| `deploy/scripts/health_check.sh` | MARKET_DATA_HEALTHY=DOWN, INFRA_HEALTHY=DOWN, OBSERVABILITY_HEALTHY=HEALTHY |
| Detalle health | streaming=FAIL, market-data=OK, kafka=FAIL, redis=OK, orderbook.raw=EMPTY, ohlcv.raw=EMPTY, bronze=OK |
| `docker compose ps` | 9 contenedores de infraestructura up/healthy; 0 contenedores de aplicación |
| `du -sh` Bronze/Silver/Gold | 63G / 16K / 16K |
| `config/base.yaml:26` | `dry_run: true` |
| `config/env/production.yaml:50` | `dry_run: false` |
| `packages/market_data/main.py:185` | `dry_run=app_cfg.safety.dry_run` |
| `.github/CODEOWNERS` | cubre guards, policies, architecture_linter, tracking y ocm-ci.yml; no cubre deploy ni ocm-cd.yml |
| `.github/workflows/ocm-cd.yml` | `workflow_dispatch`, ejecuta `./deploy/scripts/deploy_ocm.sh ACCEPT` |
| `docs/architecture/decisions/ADR-0060-cd-systemd-deploy-rollback.md:3` | `Estado: Propuesto` |
| `docs/plans/tracking.yaml` | `systemd_reinicia_correctamente: NO_VERIFICADO` |
