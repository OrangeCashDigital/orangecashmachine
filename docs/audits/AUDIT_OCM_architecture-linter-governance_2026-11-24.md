# AUDIT OCM — Architecture Linter Directory Governance — 2026-11-24

- **Fecha de ejecución:** 2026-11-24
- **Protocolo:** `docs/governance/AUDIT_PROTOCOL.md` v2.1 (§Q–§T: MACHINE CHECKS FIRST)
- **Alcance:** directorio `architecture_linter/`, sus tests, integración CI/gobernanza y coherencia documental con Plan Maestro / GOVERNANCE / tracking
- **Régimen:** read-only (AUDIT_PROTOCOL §K) durante la fase de auditoría; única escritura = este informe en `docs/audits/`
- **Nota de entorno:** actividad concurrente detectada en el working tree (rama cambiada a `fix/AUD-12-04-05-producer-lifecycle` y 6 ficheros ajenos sucios: ADR-0054/0055 + 4 auditorías 2026-08-19). Esos ficheros **no se modifican** en esta sesión.

---

## Executive Summary

El motor `architecture_linter/` está **sano en código**: ruff limpio, mypy 0 issues (24 fuentes), 114 tests passing, golden 4/4 PASS, y el linter emite 9 PASS / 1 FAIL (ARCH-004) que coincide exactamente con `GOLDEN_EXPECTED`. No hay deuda de implementación dentro del directorio.

La deuda detectada es de **gobernanza y coherencia documental**, no del motor:

1. **CONTRADICCIÓN (MEDIUM):** cifra de contratos desfasada — docs afirman **51** (AGENTS.md, README, Plan Maestro, GOVERNANCE, engineering-guardrails) mientras el SSOT ejecutable tiene **54 kept / 0 broken** (BC-57/58/59 añadidos 2026-10-30, tras la nota Plan Maestro 2026-10-18).
2. **CONTRADICCIÓN (MEDIUM):** `GOVERNANCE.md` §10 declara la implementación de ARCH-006 staged como *pendiente*, pero `staged_ports.py` + `arch_006.py` + 15 tests staged + golden están implementados y PASS. Solo **M26** (validación del registro en `audit_validator`) sigue pendiente de forma explícita.
3. **REVALIDADO (LOW):** F-OCM-24 — `policies/evidence.json` atesta 7 ficheros pero `policy-gate-evidence` verifica solo 5 (`staged_ports.py` y `arch_006.py` sin verificación CI). Ya registrado en `tracking.yaml`.
4. **REVALIDADO (HIGH, GOVERNED):** ARCH-004 FAIL — deuda de producto (ADR-0030 / B-MD-009), golden la espera, no es defecto del linter.
5. **NUEVO (LOW):** docstring de `test_golden.py` apunta a ruta inexistente; `MIN_CONTRACTS=49` en health check desalineado con N4 (≥50); `.bak` local en `rules/`.

**Hallazgos:** 7 (2 CONTRADICCIÓN, 2 REVALIDADO, 2 NUEVO, 1 RECOMENDACIÓN). **Severidad:** 1 HIGH, 2 MEDIUM, 3 LOW, 1 INFO.

---

## Matriz de Findings

| ID | Título | Clasificación | Severidad | Estado |
|---|---|---|---|---|
| F-AL-01 | Cifra de contratos 51 en docs vs 54 reales (SSOT importlinter.toml) | CONTRADICCIÓN | MEDIUM | RESUELTO (parcial: AGENTS.md pendiente humano) |
| F-AL-02 | GOVERNANCE §10 desactualizado: ARCH-006 staged implementado, declarado pendiente | CONTRADICCIÓN | MEDIUM | RESUELTO |
| F-AL-03 | F-OCM-24: staged_ports.py + arch_006.py atestados sin verificación en CI | REVALIDADO | LOW | PENDIENTE (tracking) |
| F-AL-04 | ARCH-004 FAIL — sin balance real; sizing contra capital_usd (ADR-0030) | REVALIDADO | HIGH | GOVERNED (B-MD-009) |
| F-AL-05 | Docstring `test_golden.py` referencia `docs/audits/2026-08-16-architecture-linter.md` (inexistente) | NUEVO | LOW | RESUELTO |
| F-AL-06 | `MIN_CONTRACTS=49` en `engineering_health_check.py` vs N4 Plan Maestro (≥50 en vivo) | NUEVO | LOW | RESUELTO |
| F-AL-07 | M26 (validación staged ports en audit_validator) no implementado — GOVERNANCE lo declara «futuro» | RECOMENDACIÓN | INFO | PENDIENTE |

### F-AL-01 — Finding card (MEDIUM)

| Campo | Valor |
|---|---|
| ID | `F-AL-01` |
| Título | Documentación declara 51 contratos BC-NN; el SSOT ejecutable tiene 54 kept / 0 broken |
| Severidad | **MEDIUM** |
| Clasificación | **CONTRADICCIÓN** (docs ↔ código/CI) |
| Estado | PENDIENTE |

**Evidence**

- `uv run lint-imports --config architecture_linter/importlinter.toml` → `Contracts: 54 kept, 0 broken.`
- `rg -c '^\[\[tool.importlinter.contracts\]\]' architecture_linter/importlinter.toml` → `54`
- Docs con «51»: `AGENTS.md:26`, `README.md:317`, `docs/PLAN-Maestro-Ingenieria.md:9` (nota 2026-10-18), `docs/architecture/GOVERNANCE.md:75`, `docs/plans/engineering-guardrails.md:24`
- Commits que añadieron contratos tras la nota: `c13e80f` (BC-57), `afc0a45` (BC-58/59) — 2026-10-30

**Root cause:** la nota «Estado vigente verificado: 51» del Plan Maestro (2026-10-18) no se actualizó al añadir BC-57/58/59 (2026-10-30); el resto de docs copiaron la cifra.

**Traceability**

- Tracking: NOT_TRACED (sin B-XX previo)
- ADR: NOT_TRACED
- Fuente normativa: Plan Maestro N4 (≥50 en vivo) + GOVERNANCE §1 (importlinter.toml como artefacto crítico)

**Control:** ARCH_CONTRACTS (`lint-imports`) — PASS con 54; la contradicción es documental, no de gate.

---

### F-AL-02 — Finding card (MEDIUM)

| Campo | Valor |
|---|---|
| ID | `F-AL-02` |
| Título | GOVERNANCE §10 dice «implementación pendiente» de ARCH-006 staged; el código ya la implementa |
| Severidad | **MEDIUM** |
| Clasificación | **CONTRADICCIÓN** (GOVERNANCE ↔ código) |
| Estado | PENDIENTE |

**Evidence**

- `GOVERNANCE.md:141-142`: «Implementación técnica del enforcement pendiente de fase posterior (ARCH-006 consumo de registro + M26 + golden + tests + CI)»
- `GOVERNANCE.md:188-189`: «ARCH-006 — … (implementación pendiente; hoy detecta el port como huérfano)»
- Realidad: `architecture_linter/staged_ports.py` (308 líneas), `rules/arch_006.py` con cobertura staged, `tests/architecture_linter/test_arch006_staged.py` (15 tests PASS), `test_staged_ports.py` (47 tests PASS), golden ARCH-006 PASS
- Único elemento realmente pendiente de esa lista: **M26** en `scripts/audit_validator.py` (solo M1..M25)

**Traceability**

- Tracking: F-OCM-24 (parcial — evidencia CI) + sin ítem para el texto GOVERNANCE
- ADR: ADR-0044 (Staged Ports Gobernados)

**Control:** ARCH_LINTER + GOLDEN — PASS; la deuda es del texto normativo, no del enforcement.

---

### F-AL-03 — Finding card (LOW) — REVALIDADO

| Campo | Valor |
|---|---|
| ID | `F-AL-03` |
| Título | `staged_ports.py` y `arch_006.py` atestados en `policies/evidence.json` sin verificación en job `policy-gate-evidence` |
| Severidad | **LOW** |
| Clasificación | **REVALIDADO** (F-OCM-24 en tracking.yaml) |
| Estado | PENDIENTE (ya registrado) |

**Evidence**

- `policies/evidence.json:12-13` — hashes de `architecture_linter/staged_ports.py` y `architecture_linter/rules/arch_006.py`
- `docs/plans/tracking.yaml` F-OCM-24 (2026-10-17): job verifica solo 5 de 7 hashes
- Riesgo residual documentado: cambio en esos ficheros no rompe el gate de evidencias

**Traceability**

- Tracking: F-OCM-24 (PENDIENTE)
- ADR: ADR-0032 (evidence hash)

---

### F-AL-04 — Finding card (HIGH) — REVALIDADO / GOVERNED

| Campo | Valor |
|---|---|
| ID | `F-AL-04` |
| Título | ARCH-004 FAIL — no existe balance real del exchange; Risk/Execution computa contra `capital_usd` configurado |
| Severidad | **HIGH** (técnica) · estado normativo **GOVERNED** |
| Clasificación | **REVALIDADO** (B-MD-009 / ADR-0030) |
| Estado | PENDIENTE de producto (no del linter) |

**Evidence**

- `uv run python -m architecture_linter --root . --json` → ARCH-004 FAIL, `composition_root.py:474 capital_usd`, confidence 0.95
- `GOLDEN_EXPECTED["ARCH-004"] = Status.FAIL` — golden PASS confirma no-regresión
- Tracking B-MD-009: ADR-0030 ACEPTADA 2026-08-16, no implementada; `blocked_by: [ARCH-004]` en freshness

**Traceability**

- Tracking: B-MD-009 (PENDIENTE)
- ADR: ADR-0030 (ACEPTADA)

**Control:** ARCH_LINTER — FAIL esperado y gobernado (§L: FAIL con soporte ADR/tracking = REVALIDADO).

---

### F-AL-05 — Finding card (LOW)

| Campo | Valor |
|---|---|
| ID | `F-AL-05` |
| Título | Docstring de `test_golden.py` referencia auditoría con naming pre-canonico inexistente |
| Severidad | **LOW** |
| Clasificación | **NUEVO** |
| Estado | PENDIENTE |

**Evidence**

- `tests/architecture_linter/test_golden.py:4` → `docs/audits/2026-08-16-architecture-linter.md`
- Real: `docs/audits/AUDIT_OCM_architecture-linter_2026-08-16.md` (M21 naming canónico)

**Traceability:** NOT_TRACED · ADR: N/A

---

### F-AL-06 — Finding card (LOW)

| Campo | Valor |
|---|---|
| ID | `F-AL-06` |
| Título | `MIN_CONTRACTS = 49` en health check vs obligación N4 del Plan Maestro (≥ 50 en vivo) |
| Severidad | **LOW** |
| Clasificación | **NUEVO** |
| Estado | PENDIENTE |

**Evidence**

- `scripts/engineering_health_check.py:34` → `MIN_CONTRACTS = 49`
- Plan Maestro N4 (`:514`) → «gate CI, ≥ 50 en vivo»
- Real hoy: 54 kept — ambos umbrales pasan; la divergencia es de baseline, no de fallo actual

**Traceability:** NOT_TRACED · ADR: N/A

---

### F-AL-07 — Finding card (INFO)

| Campo | Valor |
|---|---|
| ID | `F-AL-07` |
| Título | M26 (staged ports en audit_validator) no implementado — previsto en GOVERNANCE §10 |
| Severidad | **INFO** |
| Clasificación | **RECOMENDACIÓN** (trabajo futuro declarado, no incumplimiento de control vigente) |
| Estado | PENDIENTE |

**Evidence**

- `GOVERNANCE.md:190-191` → «futuro M26 para staged ports»
- `scripts/audit_validator.py` → solo M01..M25 (`--list-rules`)
- No hay control vigente que exija M26 hoy; completaría la pila ARCH-006 + golden + tests + CI

**Traceability:** NOT_TRACED · ADR: ADR-0044

---

## Matriz de Controles

| Control | Comando canónico §R | Exit esperado | Resultado | Estado |
|---|---|---|---|---|
| ARCH_CONTRACTS | `uv run lint-imports --config architecture_linter/importlinter.toml` | 0 | 54 kept / 0 broken | **PASS** |
| ENGINEERING_HEALTH | `uv run python scripts/engineering_health_check.py` | 0 | PASS — Plan↔tracker↔ADR↔contratos↔CI | **PASS** |
| ARCH_LINTER | `uv run python -m architecture_linter --root . --json` | 1 si FAIL/PARTIAL | 9 PASS / 1 FAIL (ARCH-004) — exit 1 esperado | **FAIL** (gobernado, ver F-AL-04) |
| GOLDEN | `uv run pytest tests/architecture_linter/test_golden.py -q --no-cov` | 0 | 4 passed | **PASS** |
| LINTER_TESTS | `uv run pytest tests/architecture_linter/ -q --no-cov` | 0 | 114 passed | **PASS** |
| AUDIT_VALIDATOR | `uv run python scripts/audit_validator.py` | 0 | PASS — 2 findings, 25 reglas | **PASS** |
| RUFF (dir) | `uv run ruff check architecture_linter/` | 0 | All checks passed | **PASS** |
| MYPY (dir) | `uv run mypy architecture_linter/` | 0 | Success: no issues in 24 source files | **PASS** |
| DEPENDENCY_AUDIT | `uv run pip-audit . --ignore-vuln PYSEC-2026-113 --ignore-vuln PYSEC-2026-1325` | 0 | No known vulnerabilities found | **PASS** |
| YAMLLINT | `uvx yamllint -c .yamllint .` | 0 | warnings line-length (0 errores) | **PASS** |

**Reconciliación de controles:** 10 evaluados → 9 PASS, 1 FAIL gobernado (ARCH-004). 0 NO_VERIFICADO, 0 INFRA_FAILURE.

---

## Matriz de Decisiones

| Decisión | Opciones | Recomendación | Requiere humano |
|---|---|---|---|
| Actualizar cifra 51→54 en 5 documentos | (a) actualizar todos (b) solo Plan Maestro (c) no tocar | (a) — coherencia SSOT | No (corrección factual); AGENTS.md sí requiere commit humano por hooks |
| Reescribir GOVERNANCE §10 | (a) reflejar estado real + M26 pendiente (b) dejar texto histórico | (a) — §10 describe estado vigente | Sí (GOVERNANCE es Level 4; edición factual, no de política) |
| Cerrar F-OCM-24 | (a) ampliar job a 7 hashes + re-attest (b) retirar 2 del attest | (a) — alineado con solución tracking | Sí (`.github/**` + `evidence.json` protegidos para commits de agente) |
| Implementar M26 | (a) ahora (b) dejar como RECOMENDACIÓN | (b) por ahora — fuera del motor; completar tras cerrar F-AL-01/02 | No para defer; sí si se prioriza |
| ARCH-004 | seguir ADR-0030 multi-paso | mantener GOVERNED | Sí (producto, B-MD-009) |

---

## Metodología y Governance Baseline

```
REPRODUCIBILIDAD
- commit: 7fbc521e366cee8f73e5c37f3452645916293f2a
- branch: fix/AUD-12-04-05-producer-lifecycle  (cambió durante la sesión; baseline inicial era test/coverage-220-engine-risk @ bb733f0→da92746→7fbc521)
- working tree: 6 ficheros ajenos sucios (ADR-0054/0055 + auditorías 2026-08-19) — NO modificados por esta sesión
- fecha: 2026-11-24
- protocolo: AUDIT_PROTOCOL v2.1
- agente/modelo: opencode/mimo-v2.6-flash-free (Sisyphus)
- herramientas: ruff 0.15.10 · mypy 1.19.1 · bandit 1.9.4 · pytest 9.0.3 · yamllint 1.38.0 · pip-audit 2.10.1 (PASS: no known vulnerabilities)
- comandos:
    - uv run lint-imports --config architecture_linter/importlinter.toml   (ARCH_CONTRACTS)
    - uv run python scripts/engineering_health_check.py                     (ENGINEERING_HEALTH)
    - uv run python -m architecture_linter --root . --json                  (ARCH_LINTER)
    - uv run pytest tests/architecture_linter/test_golden.py -q --no-cov    (GOLDEN)
    - uv run pytest tests/architecture_linter/ -q --no-cov                  (LINTER_TESTS)
    - uv run python scripts/audit_validator.py                              (M1..M25)
    - uv run ruff check architecture_linter/
    - uv run mypy architecture_linter/
    - uv run pip-audit . --ignore-vuln PYSEC-2026-113 --ignore-vuln PYSEC-2026-1325  (PASS)
    - uvx yamllint -c .yamllint .                                           (YAMLLINT)
- golden: PASS (4 tests; ARCH-004 FAIL esperado = deuda gobernada)
- resultado: audit_validator PASS (2 findings del registro histórico; informe propio sin registro nuevo para no alterar defaults M17)
```

### Orden de descubrimiento §C verificado

1. AGENTS.md ✓ 2. AUDIT_PROTOCOL ✓ 3. PLAN-Maestro ✓ 4. GOVERNANCE ✓ 5. tracking.yaml ✓ 6. ADRs (ADR-0030, ADR-0044, ADR-0032) ✓ 7. docs/audits/ (5 auditorías architecture_linter + ci-gate-gap + governance-enforcement) ✓ 8. architecture_linter/ + toml ✓ 9. test_golden.py ✓ 10. ocm-ci.yml ✓

### Reconciliación de contadores (§O/§P)

| Métrica | Valor |
|---|---|
| Findings totales | 7 |
| CONTRADICCIÓN | 2 (F-AL-01, F-AL-02) |
| REVALIDADO | 2 (F-AL-03, F-AL-04) |
| NUEVO | 2 (F-AL-05, F-AL-06) |
| RECOMENDACIÓN | 1 (F-AL-07) |
| REGRESIÓN / CERRADO / NO_VERIFICADO | 0 |
| Σ clasificación | 2+2+2+1 = 7 ✓ |
| HIGH / MEDIUM / LOW / INFO | 1+2+3+1 = 7 ✓ |
| Controles PASS / FAIL-gobernado / INFRA | 9+1+0 = 10 ✓ |

### Checklist de cierre §P

1. ✓ Plan Maestro y GOVERNANCE descubiertos
2. ✓ Cada FAIL contrastado con tracking y ADRs (ARCH-004→B-MD-009/ADR-0030; F-OCM-24→tracking)
3. ✓ Taxonomía estricta aplicada
4. ✓ Contadores reconciliados exactamente
5. ✓ Integridad del working tree preservada (solo este informe en `docs/audits/`)
6. ✓ `audit_validator` PASS

---

## Roadmap de remediación (fase post-auditoría) — ESTADO 2026-11-24

| # | Acción | Ficheros | Estado |
|---|---|---|---|
| 1 | Actualizar cifras 51→54 | README, Plan Maestro, GOVERNANCE, engineering-guardrails | ✅ APLICADO |
| 1b | Actualizar cifra 51→54 | AGENTS.md:26 | ⛔ **BLOQUEADO** — `permission deny` AGENTS.md; requiere edición/commit humano |
| 2 | Reescribir GOVERNANCE §10 (estado real ARCH-006 + M26 pendiente) | GOVERNANCE.md | ✅ APLICADO |
| 3 | Fix docstring golden | tests/architecture_linter/test_golden.py | ✅ APLICADO |
| 4 | MIN_CONTRACTS 49→50 | scripts/engineering_health_check.py | ✅ APLICADO |
| 5 | Borrar `.bak` local | architecture_linter/rules/arch_010.py.bak | ✅ APLICADO (gitignored) |
| 6 | F-OCM-24: ampliar policy-gate + re-attest | ocm-ci.yml + evidence.json | ⛔ **HUMANO** — `.github/**` deny para agente |
| 7 | M26 staged ports | scripts/audit_validator.py | ⏸ DEFERIDO (F-AL-07; `scripts/audit_validator.py` = ask) |

**Verificación post-remediación (2026-11-24):** ruff PASS · lint-imports **54 kept / 0 broken** · pytest tests/architecture_linter **114 passed** · mypy **0 issues (25 files)** · engineering_health_check **PASS** · audit_validator **PASS (2 findings, 25 reglas)** · golden 4/4 PASS · ARCH-004 FAIL gobernado (exit 1 esperado) · pip-audit **no known vulnerabilities** · yamllint exit 0.

---

*Generado por agente autónomo (AUDIT_PROTOCOL v2.1). Sin git add/commit/push ejecutados. La fase de corrección se aplica solo tras entregar este informe (§K levantado por solicitud explícita del usuario de auditar + corregir).*
