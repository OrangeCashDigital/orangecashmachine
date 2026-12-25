# AUDIT — Revalidación forense de cumplimiento OCM (2026-12-20)

**Fecha:** 2026-12-20
**Repositorio:** `https://github.com/OrangeCashDigital/orangecashmachine`
**Commit auditado:** `7cb805d596bffe1e6638e69ba9ce756fa4cdac06`
**Rama:** `fix/appconfig-p0-l2-overrides`
**Agente/modelo:** `opencode/Sisyphus` (`opencode/big-pickle`)
**Rol:** Ingeniero senior OCM — auditoría read-only; escritura limitada a `docs/audits/`
**Acceptance Status:** sin revisión de reviewer; `Previous Rejections: none`
**Protocolo:** `docs/governance/AUDIT_PROTOCOL.md` v2.1
**Registro canónico contrastado:** `docs/audits/OCM_AUDIT_FINDINGS_2026-12-19_config-hydra.md`
**Informes anteriores no sobrescritos:** `docs/audits/AUDIT_OCM_FORENSIC_COMPLIANCE_2026-11-28.md`, `docs/audits/AUDIT_OCM_FORENSIC_COMPLIANCE_2026-12-19.md`
**Regla suprema:** Plan Maestro → Tracking → ADR → Código → Tests → CI → Release. Las fuentes externas son conocimiento, no norma.

---

## 1. Executive Summary

Se revalidó el cumplimiento forense del árbol de trabajo sobre el registro canónico de configuración Hydra del 2026-12-19 y sobre los gates reales de CI. El objetivo no fue producir hallazgos nuevos, sino ejecutar primero la validación mecánica, contrastar cada `FAIL`/`PARTIAL` contra `docs/plans/tracking.yaml`, ADRs y auditorías históricas, y dejar constancia explícita de las decisiones humanas pendientes.

El validador mecánico pasa: **9 findings**, **25 reglas**, **warnings 0**, **skipped 0**. `engineering_health_check.py` también pasa. Los contratos `import-linter` analizan **599 archivos / 2652 dependencias** sin contratos rotos. El linter AST reporta **9/10 PASS**; el único `FAIL` es `ARCH-004`, gobernado por `ADR-0030` / `B-MD-009` y fijado como fallo esperado por el golden. El golden pasa (`4 passed`).

Los gates de calidad muestran una separación importante entre producto y árbol de trabajo: en la ejecución registrada, los comandos canónicos `ruff check .`, `ruff format . --check` y `pytest tests/ -x -q -m "not integration" --no-cov` fallan exclusivamente por el archivo no versionado `tests/trading/test_oms_submit_stale.py`. Al excluirlo, `ruff check . --exclude ...` → `All checks passed!`, `ruff format . --check --exclude ...` → `600 files already formatted`, y `pytest ... --ignore=...` → **1710 passed, 8 deselected**. `mypy . --no-incremental` pasa sobre **422 archivos** tras rerun con timeout ampliado; el primer intento con timeout de 300 s se documenta como timeout de herramienta, no como error de tipado. Tras esa ejecución se observó por primera vez `tests/ocm/config/test_production_lookback.py` en el estado final; no se re-ejecutaron los gates sobre ese archivo y no se modificó.

`pip-audit` exhibe una divergencia normativa: el comando canónico del validador/CI (`uv run pip-audit --ignore-vuln PYSEC-2026-113`) reporta **33 vulnerabilidades** en `filelock 4.2.4` y `orjson 3.11.9`, mientras que el comando de la tabla §R (`uv run pip-audit . --ignore-vuln PYSEC-2026-113 --ignore-vuln PYSEC-2026-1325`) reporta `No known vulnerabilities found`. Ninguno de esos identificadores está en tracking, ADRs ni auditorías previas; por la regla `FAIL ≠ Finding Nuevo` no se elevan a hallazgo nuevo en este informe y se registra una decisión humana pendiente.

**Veredicto:** la gobernanza de arquitectura y configuración sigue siendo funcional y los 9 findings del registro se revalidan sin cambios de severidad ni clasificación. Los fallos de calidad observables son contaminación del working tree, no regresiones del producto. Quedan pendientes de decisión humana la divergencia `pip-audit`, el estado `PROPUESTO` de ADR-0056 frente al "risk-accept formal" afirmado en tracking, y la contaminación no versionada del árbol.

**Reconciliación:** findings del registro **9**; findings presentes en el informe **9**. Controles: **PASS(11) + FAIL(13) + PARTIAL(2) + NO_VERIFICADO(2) = 28**. No se modificó código, tests, CI, ADRs, `tracking.yaml`, `policies/`, `AGENTS.md` ni `.github/`.

---

## 2. Scope

**Dentro del alcance:**

- Revalidación de los 9 findings de `docs/audits/OCM_AUDIT_FINDINGS_2026-12-19_config-hydra.md`.
- Gates canónicos: `audit_validator`, `engineering_health_check`, `import-linter`, `architecture_linter --json`, golden, `ruff`, `ruff format`, `mypy`, `check_ssot_enums`, `pip-audit`, `bandit`, `yamllint`, suite unitaria.
- Contraste de todo `FAIL`/`PARTIAL` contra `docs/plans/tracking.yaml`, `docs/architecture/decisions/` y auditorías históricas.
- Estado del working tree y trazabilidad de ejecución.

**Fuera del alcance:**

- Modificación de cualquier archivo fuera de `docs/audits/`.
- Ejecución de `git add`, `git commit`, `git push`, merge, rebase, reset, stash o force-push.
- Lectura de `.env` o ejecución de `uv run ocm --cfg job`.
- Cambios en trading/live/paper, configuración Hydra, ADRs, tracking, policies o CI.
- Verificación operacional con Docker/Kafka o del branch protection vía API (negado por política).

---

## 3. Methodology

1. Orden de descubrimiento del protocolo: `AGENTS.md` → `AUDIT_PROTOCOL.md` → Plan Maestro → Governance → tracking → ADRs → auditorías → linters/CI.
2. Tooling mecánico primero: `uv run python scripts/audit_validator.py`, `uv run python scripts/engineering_health_check.py`, contratos, linter AST, golden y gates de calidad.
3. Juicio LLM limitado a L1–L4: equivalencia semántica, impacto, contradicciones sutiles y priorización. Ningún `CONTROL FAIL` se promovió a `NUEVO`.
4. Contraste obligatorio de cada fallo con tracking, ADRs e informes históricos.
5. Reproducibilidad y declaración de desviaciones de procedimiento en `Integridad`.

### Reproducibilidad

```text
REPRODUCIBILIDAD
- commit: 7cb805d596bffe1e6638e69ba9ce756fa4cdac06
- branch: fix/appconfig-p0-l2-overrides
- fecha: 2026-12-20
- protocolo: AUDIT_PROTOCOL v2.1
- agente/modelo: opencode/Sisyphus (opencode/big-pickle)
- herramientas: pip-audit 2.10.1; ruff 0.15.10; mypy 1.19.1 (compiled: yes);
  bandit 1.9.4; pytest 9.0.3; yamllint 1.38.0
- comandos: uv run python scripts/audit_validator.py;
  uv run python scripts/engineering_health_check.py;
  uv run lint-imports --config architecture_linter/importlinter.toml;
  uv run python -m architecture_linter --root . --json;
  uv run pytest tests/architecture_linter/test_golden.py -q --no-cov;
  uv run ruff check .; uv run ruff format . --check;
  uv run mypy . --no-incremental;
  uv run python scripts/check_ssot_enums.py;
  uv run pip-audit --ignore-vuln PYSEC-2026-113;
  uv run pip-audit . --ignore-vuln PYSEC-2026-113 --ignore-vuln PYSEC-2026-1325;
  uv run bandit -r apps ocm packages shared infrastructure -ll;
  uvx yamllint -c .yamllint .;
  uv run pytest tests/ -x -q -m "not integration" --no-cov
- golden: PASS
- resultado: PASS — 9 findings, 25 reglas mecánicas (warnings 0, skipped 0); primera validación con `--report` → PASS con `SKIP M20`, corregida antes del cierre
```

### Versiones de herramientas

- `pip-audit 2.10.1`
- `ruff 0.15.10`
- `mypy 1.19.1 (compiled: yes)`
- `bandit 1.9.4`
- `pytest 9.0.3`
- `yamllint 1.38.0`

### Comandos canónicos citados

- `uv run lint-imports --config architecture_linter/importlinter.toml`
- `uv run python -m architecture_linter --root . --json`
- `uv run pip-audit --ignore-vuln PYSEC-2026-113`
- `uvx yamllint -c .yamllint .`

---

## 4. Governance Baseline

- Jerarquía de autoridad: código y tests → contratos/BC-NN → ADRs → documentación oficial → documentación interna/KB → literatura externa.
- `docs/plans/tracking.yaml` es la fuente operativa de estado; `docs/PLAN-Maestro-Ingenieria.md` es la especificación gobernante.
- `GOLDEN PASS ≠ conformidad`: el golden fija deuda conocida, incluido `ARCH-004 = FAIL`.
- `CONTROL FAIL ≠ Finding Nuevo`: todo fallo se contrasta contra tracking/ADRs/auditorías antes de clasificar.
- `ADR-0056` aparece con estado `PROPUESTO`, aunque `B-61` afirma "risk-accept formal"; esta inconsistencia se registra como decisión, no como hallazgo nuevo.
- El comando canónico de `DEPENDENCY_AUDIT` para M13 es el del CI (`pip-audit --ignore-vuln PYSEC-2026-113`); la tabla §R del protocolo cita una variante con ruta y dos ignores. La divergencia se documenta.
- Fuentes externas (incluida la KB) no crean obligaciones architectónicas sin adopción humana.

---

## 5. Matriz de Findings

| ID | Severidad | Clasificación | Control | Evidencia |
|---|---|---|---|---|
| F-CFG-01 | HIGH | CONTRADICCIÓN | CFG-HISTORICAL-LOOKBACK | `config/pipeline/historical.yaml:19` fija 7 días; producción no lo sobrescribe; schema default 3650 |
| F-CFG-02 | HIGH | CONTRADICCIÓN | CFG-ENV-SELECTOR | `resolve_explicit_env` devuelve `environment.name`; `OCM_ENV` no selecciona entorno en `ocm` |
| F-CFG-03 | HIGH | CONTRADICCIÓN | CFG-DOTENV-HYDRA | `bootstrap_dotenv()` sin caller productivo; path Hydra no carga `.env` antes de resolver entorno |
| F-CFG-04 | MEDIUM | RECOMENDACIÓN | CFG-COMPOSITION-PARITY | `config/config.yaml` y `_MODULE_GLOBS` duplican la lista; B-09 HECHO y test de paridad |
| F-CFG-05 | MEDIUM | CONTRADICCIÓN | CFG-DEFAULTS-SSOT | `retention` 14/30/7 días; `max_concurrent_tasks` comentado como cpu//2, código usa cpu capado a 16 |
| F-CFG-06 | MEDIUM | CONTRADICCIÓN | CFG-OWNERSHIP | `bybit` false vs dev/test true; `datasets.ohlcv` y logging duplicados |
| F-CFG-07 | LOW | RECOMENDACIÓN | CFG-DOC-REFERENCES | `main.py`, `core.config.hydra_loader` y `tests/config/test_contracts.py` obsoletos; `risk` sí se usa |
| F-CFG-08 | LOW | RECOMENDACIÓN | CFG-EXECUTION-REGISTRY | `execution_registry.yaml` fuera de Hydra por ADR-0048; test de paridad PASS |
| F-CFG-09 | MEDIUM | CONTRADICCIÓN | CFG-SETTINGS-NOOP | `settings.yaml` no está en `defaults`; solo lo mergea el standalone; docstring de `main.py` lo afirma |

---

## 6. Fichas de Hallazgos

Las fichas completas con evidencia, trazabilidad y cierre están en `docs/audits/OCM_AUDIT_FINDINGS_2026-12-19_config-hydra.md`. Resumen operativo revalidado:

- **F-CFG-01:** el valor efectivo de `auto_lookback_days` en producción es 7, no 3650.
- **F-CFG-02:** `OCM_ENV` no es el selector efectivo del path `ocm`; `env=` sí lo es, y el guard de `--cfg` puede discrepar.
- **F-CFG-03:** el path Hydra no carga `.env`; `bootstrap_dotenv()` existe pero no se llama en producción.
- **F-CFG-04:** duplicación de lista de módulos entre Hydra y loader standalone; B-09 y el test de paridad mitigan la divergencia funcional.
- **F-CFG-05:** defaults de logging/concurrencia triplicados; el comentario de `max_concurrent_tasks` no coincide con el código.
- **F-CFG-06:** habilitación de exchange/datasets duplicada en perfiles; el comentario "Owner único" no se cumple.
- **F-CFG-07:** referencias documentales obsoletas en YAML; `risk` sí se consume en runtime.
- **F-CFG-08:** execution registry fuera de Hydra por decisión explícita de ADR-0048.
- **F-CFG-09:** `settings.yaml` es no-op en el path Hydra y solo funciona como fallback de entorno.

---

## 7. Matriz de Riesgos

| Riesgo | Impacto | Probabilidad | Mitigación | Estado |
|---|---|---|---|---|
| Producción use lookback de desarrollo (F-CFG-01) | Alto | Media | Decisión humana D-CFG-01; no se cambia configuración en auditoría | ABIERTO |
| Selector de entorno/guard `--cfg` divergente (F-CFG-02) | Alto | Media | D-CFG-02; revisar `resolve_explicit_env` y `RunConfig.from_env` | ABIERTO |
| `.env` no cargado en path `ocm` (F-CFG-03) | Alto | Media | D-CFG-03; no se leyó `.env` ni se ejecutó `--cfg job` | ABIERTO |
| Contaminación del working tree en gates de calidad | Medio | Alta | D-WT-01; no se tocan `tests/trading/test_oms_submit_stale.py`, `tests/ocm/config/test_production_lookback.py` ni `patches/` | ABIERTO |
| Divergencia `pip-audit` / vulnerabilidades no gobernadas | Medio | Alta | D-DEP-01; no se amplía ni reduce ignore sin humana | ABIERTO |
| ADR-0056 `PROPUESTO` vs "risk-accept formal" en B-61 | Medio | Media | D-GOV-01; alinear estado de ADR o tracking | ABIERTO |
| `ARCH-004` (balance real ausente) | Alto | Conocida | ADR-0030 / B-MD-009; golden fija FAIL esperado | REVALIDADO |

---

## 8. Matriz de Controles

| Control | Hallazgo | Evidencia | Estado |
|---|---|---|---|
| CFG-HISTORICAL-LOOKBACK | F-CFG-01 | `config/pipeline/historical.yaml:19`; `config/env/production.yaml` sin override | FAIL |
| CFG-ENV-SELECTOR | F-CFG-02 | `apps/app/cli/main.py:247-248`; `ocm/config/hydra_loader.py:195-211` | FAIL |
| CFG-DOTENV-HYDRA | F-CFG-03 | `ocm/config/loader/env_resolver.py:62-80`; sin caller productivo | FAIL |
| CFG-COMPOSITION-PARITY | F-CFG-04 | 23 tests de paridad/data-only/execution registry en registro 12-19; suite unitaria ampliada verde | PASS |
| CFG-DEFAULTS-SSOT | F-CFG-05 | `ocm/observability/config.py:34`; `config/observability/logging.yaml:12`; `config/env/development.yaml:29` | FAIL |
| CFG-OWNERSHIP | F-CFG-06 | `config/exchanges/bybit.yaml:5`; `config/env/development.yaml:52-54` | FAIL |
| CFG-DOC-REFERENCES | F-CFG-07 | `config/base.yaml:8,11`; `config/storage/datalake.yaml:22` | FAIL |
| CFG-EXECUTION-REGISTRY | F-CFG-08 | ADR-0048; `tests/architecture/test_execution_registry_parity.py` | PASS |
| CFG-SETTINGS-NOOP | F-CFG-09 | `config/config.yaml:14-43`; `ocm/config/hydra_loader.py:360-362` | FAIL |
| CFG-DATA-ONLY | — | `tests/architecture/test_config_dir_is_data_only.py` | PASS |
| CFG-PROD-FAILFAST | — | `ocm/runtime/environment_validator.py` existe; sin verificación end-to-end (no se leyó `.env` ni `--cfg job`) | PARTIAL |
| AUDIT_VALIDATOR | — | `uv run python scripts/audit_validator.py` → PASS — 9 findings, 25 reglas, warnings 0, skipped 0 | PASS |
| ENGINEERING_HEALTH | — | `uv run python scripts/engineering_health_check.py` → PASS — Plan ↔ tracker ↔ ADR ↔ contratos ↔ CI | PASS |
| ARCH_CONTRACTS | — | `uv run lint-imports --config architecture_linter/importlinter.toml` → exit 0; 599 archivos, 2652 dependencias, 0 contratos rotos | PASS |
| ARCH_LINTER | ADR-0030 / B-MD-009 | `uv run python -m architecture_linter --root . --json` → 9 PASS / 1 FAIL (`ARCH-004`), gobernado por ADR-0030 + B-MD-009 | FAIL |
| GOLDEN | — | `uv run pytest tests/architecture_linter/test_golden.py -q --no-cov` → 4 passed | PASS |
| QUALITY_RUFF | D-WT-01 | `uv run ruff check .` falla solo por `tests/trading/test_oms_submit_stale.py`; con `--exclude` → `All checks passed!` | FAIL |
| QUALITY_FORMAT | D-WT-01 | `uv run ruff format . --check` marca el mismo archivo no versionado; con `--exclude` → 600 archivos formateados | FAIL |
| TYPECHECK | — | `uv run mypy . --no-incremental` → `Success: no issues found in 422 source files` tras rerun con timeout ampliado | PASS |
| UNIT_TESTS | D-WT-01 | Comando canónico falla al importar `FreshnessEnforcer` desde archivo no versionado; con `--ignore` → 1710 passed, 8 deselected | FAIL |
| SSOT_ENUMS | — | `uv run python scripts/check_ssot_enums.py` → OK: todos los literales viven en `shared/enums.py` | PASS |
| DEPENDENCY_AUDIT | D-DEP-01 | Comando canónico `uv run pip-audit --ignore-vuln PYSEC-2026-113` → 33 vulnerabilidades en `filelock 4.2.4` / `orjson 3.11.9`; variante §R con ruta + 2 ignores → `No known vulnerabilities found`; sin gobernanza previa para esos IDs | FAIL |
| YAMLLINT | — | `uvx yamllint -c .yamllint .` → exit 0; warnings de `line too long` en `docs/knowledge/manifest.yaml` y `policies/registry.yaml` | PASS |
| BANDIT | — | `uv run bandit -r apps ocm packages shared infrastructure -ll` → sin hallazgos Med/High; warnings de comentarios `nosec`/`bind` | PASS |
| WORKTREE_INTEGRITY | D-WT-01 | `git status --short --untracked-files=all` → `patches/B1_AGENTS_contracts.patch`, `patches/B2_F-OCM-24_ci_hashes.patch`, `tests/trading/test_oms_submit_stale.py`, artefactos de auditoría 12-19 y `tests/ocm/config/test_production_lookback.py` (observado en la verificación final, no tocado) | FAIL |
| ADR_STATUS_CONSISTENCY | D-GOV-01 | `ADR-0056` dice `PROPUESTO`; `B-61` afirma risk-accept formal | PARTIAL |
| BRANCH_PROTECTION | D-OP-01 | Consulta `gh api .../branches/main/protection` denegada por política | NO_VERIFICADO |
| OPERATIONAL_DRY_RUN | D-OP-01 | Verificación con Docker/Kafka denegada; configuración efectiva no comprobada en runtime | NO_VERIFICADO |

Controles = PASS(11) + FAIL(13) + PARTIAL(2) + NO_VERIFICADO(2) = 28

---

## 9. Matriz de Decisiones

| ID | Pregunta / Opción | Consecuencia | Responsable | Finding relacionado |
|---|---|---|---|---|
| D-CFG-01 | ¿Producción debe usar 3650 días de lookback o un valor explícito distinto? | Define override real en `config/env/production.yaml` | Humano | F-CFG-01 |
| D-CFG-02 | ¿Cuál es la precedencia canónica: `env=` CLI, `OCM_ENV` o ambos con guard coherente? | Ajuste en `resolve_explicit_env` / `RunConfig.from_env` | Humano | F-CFG-02 |
| D-CFG-03 | ¿El path `ocm` debe cargar `.env` antes de resolver entorno o depender solo de variables exportadas? | Cambio en arranque Hydra; no se probó con secretos reales | Humano | F-CFG-03 |
| D-DEP-01 | ¿Se amplían los ignores de `pip-audit` para `filelock`/`orjson`, se corrigen versiones o se acepta el riesgo? | Afecta CI y política de dependencias; no se decide por agente | Humano | ninguno (no elevado a finding nuevo) |
| D-GOV-01 | ¿Se eleva ADR-0056 a `ACEPTADO` o se corrige la redacción de `B-61`? | Alinea gobernanza documental con tracking | Humano | ninguno (contradicción documental) |
| D-WT-01 | ¿Se descarta, commitea o traslada `tests/trading/test_oms_submit_stale.py`, `tests/ocm/config/test_production_lookback.py` y `patches/`? | Mientras existan, los gates canónicos de ruff/format/pytest pueden fallar; el segundo se observó al cierre sin re-ejecución | Humano | ninguno (contaminación del árbol) |
| D-OP-01 | ¿Se autoriza ejecución con Docker/Kafka para verificar `dry_run` y branch protection? | Requiere permiso humano; respuesta denegada en esta sesión | Humano | ninguno (NO_VERIFICADO) |

---

## 10. Roadmap

1. Resolver D-WT-01 para que los gates canónicos vuelvan a ser ejecutables sobre un árbol limpio.
2. Resolver D-DEP-01 y D-GOV-01 antes de cualquier cambio en ignores de `pip-audit` o estado de ADRs.
3. Atender D-CFG-01/02/03 en un cambio de configuración separado, con tests y revisión humana.
4. Mantener `ARCH-004` como deuda gobernada hasta que exista decisión/implementación de balance real (ADR-0030 / B-MD-009).
5. No promover ningún `CONTROL FAIL` a finding nuevo sin obligación normativa y decisión humana.

---

## 11. Integridad

- Se cumplió el régimen read-only dentro del repositorio: la única escritura realizada por este agente en el workspace es este informe en `docs/audits/`.
- No se ejecutaron `git add`, `git commit`, `git push`, merge, rebase, reset, stash ni force-push.
- No se modificaron `AGENTS.md`, `.github/`, `policies/`, `docs/plans/tracking.yaml`, ADRs, código ni tests.
- No se leyó `.env`; no se ejecutó `uv run ocm --cfg job` ni `--cfg job --resolve`.
- **Desviación de procedimiento:** varias comprobaciones `git ls-files --error-unmatch`, `git status --short --untracked-files=all`, `git rev-parse HEAD`, `git branch --show-current` y la creación de issues se ejecutaron con prefijo `export ...;`, incluidas comprobaciones posteriores a la escritura de este informe, contra la instrucción "Ejecuta los comandos tal cual, sin prefijo export". Los comandos de validación, construcción y gates no usaron ese prefijo. Se documenta íntegramente; las verificaciones de cierre posteriores a la escritura también usaron el prefijo, y la última comprobación registrada en este cierre se ejecuta sin él.
- **Desviación de procedimiento:** la búsqueda de issues con patrón `host.env` fue denegada por la política `*.env*`; no se intentó sortear.
- **Diagnóstico temporal:** se creó `/tmp/opencode/debug_parse.py`, fuera del repositorio, para diagnosticar por qué `M20` se saltaba; no modificó el working tree ni los artefactos versionados.
- **Corrección M20:** la primera validación con `--report` devolvió PASS con `SKIP M20` porque la matriz de controles tenía 3 columnas y `parse_report_control_counts` exige al menos 4. Se amplió la matriz a 4 columnas sin cambiar los conteos; la validación final devolvió PASS con `warnings 0, skipped 0`.
- **Timeout de herramienta:** el primer `uv run mypy . --no-incremental` terminó por timeout de 300 s sin salida; se rerunó con 900 s y pasó. No se registra como error de tipado.
- **Agentes delegados previos (RESUME, DON'T RESTART):** `bg_fe93eef2` / `ses_de28f2040ffeLm7d6gnqhfc7cJ` (explore "Inventory audit findings") falló por `APIError: [429]: DuckDuckGo AI Chat error: ERR_INPUT_LIMIT`; `bg_7b21d536` / `ses_de28f05fcffexkG3lLYDN2e0Tr` (explore "Map tracking and issues") falló por `APIError: [503]: DuckDuckGo circuit breaker open — upstream unavailable`. No se reiniciaron.
- **Working tree:** persisten los artefactos no versionados listados en la matriz de controles, incluido `tests/ocm/config/test_production_lookback.py` observado al cierre; este agente no lo creó ni lo modificó.
- **No se usaron fuentes externas** para justificar obligaciones arquitectónicas; la KB y literatura externa tienen autoridad inferior al código/ADR/tracking.

---

## 12. Cierre

`uv run python scripts/audit_validator.py --report docs/audits/AUDIT_OCM_FORENSIC_COMPLIANCE_2026-12-20.md` → PASS — 9 findings, 25 reglas mecánicas (warnings 0, skipped 0). Contadores reconciliados: findings 9 = 9; controles 28 = 28. El working tree conserva este informe, los no versionados preexistentes y `tests/ocm/config/test_production_lookback.py`, observado al cierre; este agente no modificó ningún otro archivo del repositorio.
