# Auditoría forense — arranque del sistema

## Executive Summary

El arranque de mercado y los entrypoints live/paper/streaming están alineados con la gobernanza vigente en sus gates principales:

- El pipeline batch usa configuración absoluta desde `shared/utils/repo.py`, aplica la secuencia Hydra -> overrides OCM_* -> coerción -> Pydantic -> reglas de negocio y distingue errores de configuración.
- Live tiene fail-fast para capital, credenciales, guard, riesgo, freshness, catálogo de streams y proveedor WS.
- Live está bloqueado deliberadamente cuando `LiveExecutor.IS_STUB=True`; no habilita ejecución real por omisión.
- Los Composition Roots mantienen la inyección de dependencias por raíz y los contratos import-linter pasan.

Se revalida un único hallazgo de arranque: el balance patrimonial real sigue ausente y está registrado como B-MD-009 bajo ADR-0030.

## Scope

Entrypoints y fases inspeccionadas:

- `apps/app/cli/main.py`
- `apps/app/cli/live_hydra.py`
- `apps/app/cli/paper_hydra.py`
- `apps/app/cli/streaming_hydra.py`
- `apps/app/cli/_bootstrap.py`
- `ocm/config/pipeline.py`
- `ocm/config/hydra_loader.py`
- `packages/market_data/infrastructure/bootstrap/composition_root.py`
- `packages/trading/bootstrap/composition_root.py`
- `packages/portfolio/bootstrap/composition_root.py`

## Methodology

Orden aplicado:

1. Plan Maestro.
2. Governance.
3. tracking.yaml.
4. ADR-0003 y ADR-0030.
5. Auditorías históricas de balance y live stub.
6. Contratos, linter y CI.
7. Trazado de código del arranque.

## Governance Baseline

- Commit: `cf477553d2fe66b0a2af4d0b3a4f4c932d2cb78b`
- Branch: `main`
- Working tree: limpio al inicio de la auditoría.
- Protocolo: `AUDIT_PROTOCOL v2.1`.
- Fuentes históricas: `OCM_AUDIT_FINDINGS_2026-08-18_audit.md`, auditorías B-MD-008/B-MD-009.

## 4. Matriz de Findings

| ID | Severidad | Clasificación | Estado | Trazabilidad | Evidencia |
|---|---|---|---|---|---|
| F-STARTUP-01 | HIGH | REVALIDADO | OPEN | B-MD-009 / ADR-0030 | ARCH-004 FAIL: no existe balance real ni reconciliación patrimonial |

## 5. Fichas Detalladas de Findings

### F-STARTUP-01 — Ausencia de balance real al arrancar live

Severity: HIGH
Status: OPEN
Classification: REVALIDADO
Control: Architecture — Real Balance / Patrimonial (ARCH-004)
Source: `uv run python -m architecture_linter --root . --json`

Evidence:
- `architecture_linter` reporta ARCH-004 FAIL.
- `packages/trading/bootstrap/composition_root.py:473` deriva sizing/drawdown desde `capital_usd`.
- `packages/trading/risk/manager.py` usa `capital_usd` configurado.
- `packages/portfolio/bootstrap/composition_root.py` materializa el capital configurado y no consulta balance real.
- No existe `fetch_balance`/`get_balance`/`BalancePort` implementado.

Impact:
- Live puede calcular sizing y drawdown contra capital configurado aunque el balance real sea distinto por fees, transferencias, fills externos o estado de margen.
- El startup gate no compara patrimonio configurado contra el exchange.

Required human decision:
- D-STARTUP-01: decidir cuándo se implementa la reconciliación patrimonial aceptada por ADR-0030.

Recommended remediation:
- Implementar el camino definido por ADR-0030: `BalancePort`, fuente de balance, reconciliación patrimonial, freshness y gate live.

Verification required:
- ARCH-004 → PASS.
- Tests de arranque/restart con balance real y discrepancia material.
- CI correspondiente.

Traceability:
- Tracking: B-MD-009 PENDIENTE.
- ADR: ADR-0030 ACEPTADA.
- Implementation: PENDIENTE.
- Tests: PENDIENTE.
- CI: PENDIENTE.
- Evidence: `packages/trading/bootstrap/composition_root.py:473`, `packages/trading/risk/manager.py`, `packages/portfolio/bootstrap/composition_root.py`.
- Closure: OPEN.

## 6. Matriz de Controles

| ID | Control | Comando | Estado | Evidencia |
|---|---|---|---|---|
| VAL-01 | Auditor del sistema | `uv run python scripts/audit_validator.py` | PASS | 2 findings, 25 reglas mecánicas, 0 warnings |
| GOV-01 | Engineering health | `uv run python scripts/engineering_health_check.py` | PASS | Plan ↔ tracker ↔ ADR ↔ contratos ↔ CI |
| VAL-02 | Contratos de imports | `uv run lint-imports --config architecture_linter/importlinter.toml` | PASS | 54 kept, 0 broken |
| VAL-03 | Architecture linter | `uv run python -m architecture_linter --root . --json` | FAIL | ARCH-004 balance real |
| VAL-04 | Golden architecture | `uv run pytest tests/architecture_linter/test_golden.py -q --no-cov` | NO_VERIFICADO | bloqueado por autorización de asistencia; no se reintentó el efecto denegado |
| LIVE-01 | Live stub guard | inspección de `LiveExecutor.IS_STUB` y composición live | PASS | `IS_STUB=True`; `assemble_live()` falla antes de ejecución real |
| LIVE-02 | Live freshness startup | inspección de `assemble_live()` y `_require_live_freshness_gate()` | PASS | Fail-closed ante port, catálogo o proveedor ausentes |
| LIVE-03 | Live credentials/capital | inspección de `live_hydra.py` y `execute_live.py` | PASS | Capital positivo obligatorio; credenciales obligatorias; guard/risk obligatorios |
| CFG-01 | Config pipeline | inspección de `pipeline.py` y entrypoint | PASS | L1-L5 separan Hydra, overrides, coerción, Pydantic y reglas |

## 7. Matriz de Riesgo

| ID | Severidad | Riesgo real | Estado | Mitigación vigente |
|---|---|---|---|---|
| RISK-STARTUP-01 | HIGH | Sizing/drawdown contra capital configurado | REVALIDADO / OPEN | Live stub impide operación real; la reconciliación queda bloqueada hasta decisión e implementación |
| RISK-R1-LIVE-STUB | INFO | Ejecución real prematura | CONTROL PASS | Guard de arranque falla si `LiveExecutor.IS_STUB=True` |
| RISK-FRESHNESS-LIVE | MEDIUM | Stream no certificable | CONTROL PASS | Startup gate fail-closed independiente del OMS |

## 8. Matriz de Decisiones

- D-STARTUP-01: implementar o diferir explícitamente el balance real y su gate de arranque. Opciones: implementar ADR-0030; diferir formalmente con tracking y aceptación de riesgo. Evidencia: B-MD-009 PENDIENTE y ARCH-004 FAIL.

## Roadmap

1. Mantener el LiveExecutor bloqueado hasta completar su implementación real y pruebas.
2. Implementar BalancePort y reconciliación según ADR-0030.
3. Añadir tests de arranque/restart y discrepancia material.
4. Revalidar ARCH-004 y cerrar B-MD-009 solo con cadena implementacion/tests/CI completa.

## 10. Integridad y Reconciliación

- Total findings: 1.
- Clasificación: REVALIDADO 1.
- Severidad: HIGH 1.
- Controles: 9 filas; PASS 7, FAIL 1, NO_VERIFICADO 1.

REPRODUCIBILIDAD
- commit: cf477553d2fe66b0a2af4d0b3a4f4c932d2cb78b
- branch: main
- fecha: 2026-12-28
- protocolo: AUDIT_PROTOCOL v2.1
- agente/modelo: Copilot Auto
- herramientas: pip-audit 2.10.1; ruff 0.15.10; mypy 1.19.1; bandit 1.9.4; pytest 9.0.3; yamllint 1.38.0
- comandos:
  - `uv run python scripts/audit_validator.py`
  - `uv run python scripts/engineering_health_check.py`
  - `uv run lint-imports --config architecture_linter/importlinter.toml`
  - `uv run python -m architecture_linter --root . --json`
  - `uvx yamllint -c .yamllint .`
- golden: NO_VERIFICADO (bloqueado por política de asistencia)
- resultado: PASS del validador mecánico sobre el registro generado; ARCH-004 sigue FAIL
