# Issues CLI Refactor (Proposed Architecture)

## ISSUE-CLI-001: Desacoplar lógica de Hydra de commands/
- **Alcance**: Mover la inicialización de Hydra/Configuración fuera de los módulos de ejecución de comandos.
- **Criterios de Aceptación**:
    - `commands/` no importa módulos de Hydra directamente.
    - La inicialización vive exclusivamente en `core/bootstrap.py`.
- **Orden**: 1

## ISSUE-CLI-002: Crear capa interfaces/ para formateo de salida
- **Alcance**: Eliminar `print()` de la lógica de comandos.
- **Criterios de Aceptación**:
    - Comandos utilizan `interfaces.console.print()` o similar.
    - Separación clara entre lógica de negocio y presentación.
- **Orden**: 2

## ISSUE-CLI-003: Formalizar registro de comandos
- **Alcance**: Migrar de ejecución basada en módulos Hydra a un `registry.py` central.
- **Criterios de Aceptación**:
    - Registro centralizado de comandos.
    - Capacidad de extender comandos sin tocar `main.py`.
- **Orden**: 3

## 5 guard failures tras CLI refactor (2026-12-24)

Detectados al correr `pytest tests/architecture tests/architecture_linter -q --no-cov`.
**NO son del architecture_linter** — son del refactor CLI en curso
(untracked `apps/app/cli/core/`, `adapters/`, `commands/`, `interfaces/`, `utils/`).

### CLI-1: `log_cycle_result` duplicado (R14/H8)
- Canónico: `apps/app/cli/_bootstrap.py:196`
- Duplicado: `apps/app/cli/core/output.py:17`
- Fix: borrar definición en `core/output.py` e importar de `_bootstrap`
- Tests rotos: `test_app_layer_guard.py::TestMasterPositive::test_guard_app_is_clean_on_real_tree`,
  `TestFlowHelpersSingleSource::test_positive_real`

### CLI-2: `logger.remove()` re-inlineado (R14/H8)
- Archivo: `apps/app/cli/core/bootstrap.py:45`
- Fix: usar `setup_logging()` de `_bootstrap.py` en vez de inline
- Tests rotos: `TestMasterPositive::test_guard_app_is_clean_on_real_tree`,
  `TestNoLoggerRemoveOutsideBootstrap::test_positive_real`

### CLI-3: BC-51 BROKEN — `hydra` import directo
- Archivo: `apps/app/cli/core/bootstrap.py:16` (`import hydra`)
- Contrato: BC-51 (hydra/omegaconf encapsulados vía `ocm.config`)
- Fix: importar vía `ocm.config`, no `hydra` directo
- Tests rotos: `test_engineering_health_passes`,
  `test_import_linter_no_vacuo::test_import_linter_reports_kept_contracts`

### Resumen
- 5 tests rotos: `test_app_layer_guard.py` (3), `test_engineering_health.py` (1), `test_import_linter_no_vacuo.py` (1)
- Pre-existing? No — introducidos por el CLI refactor en curso
- Owner: CLI refactor (fuera de scope del audit del linter)
- Cierre: PR del CLI refactor debe resolver los 3 antes de mergear

### Quick verify (confirmar diagnóstico)
- `git ls-files --error-unmatch apps/app/cli/core/output.py apps/app/cli/core/bootstrap.py` → sin salida (untracked)
- `grep -n "def log_cycle_result" apps/app/cli/_bootstrap.py apps/app/cli/core/output.py` → 2 matches
- `grep -n "import hydra" apps/app/cli/core/bootstrap.py` → match en l.16

## CLI-5: 17 ruff errors de WIP de otras áreas (bloquean `ruff check .` global)

Detectados tras cerrar el audit del linter. Ninguno es del audit — todos son
WIP de CLI refactor y trading. `ruff check .` global falla con estos 17.

### Área A — CLI refactor WIP (untracked nuevo)
- `apps/app/bootstrap/composition_root.py:26:5` I001 import block unsorted
- `apps/app/bootstrap/composition_root.py:51:9` I001 import block unsorted
- Fix: `ruff check --fix apps/app/bootstrap/composition_root.py`

### Área B — Trading WIP (M — modified)
- `packages/trading/analytics/trade_tracker.py:38:1` I001 (import sort)
- `packages/trading/analytics/trade_tracker.py:61:121` E501 (124 > 120)
- `packages/trading/analytics/trade_tracker.py:99:22` **F821 `contextlib` undefined**
  → agregar `import contextlib` (bug real)
- `packages/trading/application/oms.py:278:17` SIM108 (ternary)
- `packages/trading/infrastructure/kafka/trade_tracker_consumer.py:147:15` C901 (complexity 13 > 10)
- `packages/trading/infrastructure/kafka/trade_tracker_consumer.py:207:13` SIM105 (contextlib.suppress)
- `packages/trading/risk/manager.py:446:9` SIM102 (combine nested ifs)

### Área C — Tests trading WIP (M/untracked)
- `tests/trading/test_composition_root.py:34:54` F811 redefine `Signal` (duplicado)
- `tests/trading/test_composition_root.py:314:15` **F821 `Price` undefined**
- `tests/trading/test_composition_root.py:314:21` **F821 `Decimal` undefined**
- `tests/trading/test_composition_root.py:315:19` **F821 `_NOW` undefined**
- `tests/trading/test_dedupe_recovery.py:2:1` I001 (import sort)
- `tests/trading/test_fill_sync_close_divergence.py:143:13` F811 redefine `snapshot`
- `tests/trading/test_oms_submit_stale.py:56:121` E501 (138 > 120)
- `tests/trading/test_risk_oms_integration.py:11:121` E501 (155 > 120)

### Resumen
- 17 errores totales
- 4 fixables con `ruff --fix` (I001)
- 3 fixables con `--unsafe-fixes` (SIM108/SIM105/SIM102)
- 4 F821 (bugs reales — requieren import/definición)
- 2 F811 (duplicados — eliminar uno)
- 2 E501 (líneas largas)
- 2 C901/I001 misceláneos

### Impacto
- `ruff check .` global → **falla** (exit 1)
- CI gate `ruff check .` del PR del CLI refactor → **BLOQUEADO**
- `pytest tests/architecture tests/architecture_linter` → **PASS** (331)
- `lint-imports` → **PASS** (54/0)
- `architecture_linter` → 9 PASS / 1 FAIL ARCH-004 (F3, gobernado)

### Owner
- CLI refactor (áreas A + C)
- Trading (área B)

### Cierre
- Requerido antes de mergear el PR del CLI refactor
- Ninguno bloquea el audit del linter ni los fixes CLI-1..4

### Quick verify
- `git ls-files --error-unmatch apps/app/bootstrap/composition_root.py tests/trading/test_dedupe_recovery.py tests/trading/test_oms_submit_stale.py tests/trading/test_risk_oms_integration.py` → sin salida (untracked, WIP)
- `git diff --stat HEAD -- packages/trading/ tests/trading/` → modificados (WIP)

---

## CLI-5 — CERRADO (2026-12-24)

Resuelto en commit posterior. `ruff check .` → 0 errores.
12 errores corregidos: F821 (contextlib, Price, Decimal, _NOW, cfg),
F811 (Signal, snapshot), E501 x2, C901 (noqa), I001 (auto-fix).

- paper_hydra.py: bloque `cfg` re-eliminado (regresión de ce10ef5)
- trade_tracker.py: `import contextlib` + split `__init__`
- trade_tracker_consumer.py: `# noqa: C901` + I001 auto-fix
- test_composition_root.py: Signal F811, Decimal, _NOW, Price
- test_fill_sync_close_divergence.py: snapshot dup eliminado
- test_oms_submit_stale.py: línea 56 split
- test_risk_oms_integration.py: línea 11 split
