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
