# OCM — AUDIT FINDINGS REGISTER — Configuración Hydra

**Ejecución de auditoría:** 2026-12-19 (branch `fix/market-data-audit-2026-11-24` @ `de2227da772109cd1de243bb6361513ca832115d`)
**Fuente primaria:** `docs/audits/AUDIT_OCM_FORENSIC_COMPLIANCE_2026-12-19.md`
**Alcance:** `config/` (22 YAML), `ocm/config/*`, `apps/app/cli/main.py`, bootstrap de entrypoints y contratos de test. Trading/live/paper fuera de alcance salvo su bootstrap de configuración.
**Régimen:** read-only (AUDIT_PROTOCOL §K). Única escritura: `docs/audits/`.
**Estado de este registro:** OPEN

Resumen: HIGH 3 · MEDIUM 4 · LOW 2 · **total 9**.

Clasificación (taxonomía AUDIT_PROTOCOL §G):
- CONTRADICCIÓN: 6
- RECOMENDACIÓN: 3

Deduplicación (regla §H):
- F-CFG-01, F-CFG-02, F-CFG-03, F-CFG-05, F-CFG-06 y F-CFG-09 son CONTRADICCIÓN: desalineación entre la configuración declarada, el comportamiento del bootstrap y la documentación interna. No se declaran NUEVO porque no se identificó una obligación normativa específica incumplida fuera de esas contradicciones.
- F-CFG-04 se contrasta con B-09 (HECHO) y el test de paridad; se mantiene como RECOMENDACIÓN de consolidación, no como regresión.
- F-CFG-07 y F-CFG-08 son RECOMENDACIÓN: higiene documental y exclusión deliberada del execution registry (ADR-0048), respectivamente.

---

## F-CFG-01 — `auto_lookback_days` de producción hereda el valor de desarrollo (7 días)

Severity: HIGH
Status: OPEN
Classification: CONTRADICCIÓN
Control: CFG-HISTORICAL-LOOKBACK

Evidence:
- `config/pipeline/historical.yaml:19` fija `auto_lookback_days: 7` y el comentario declara `prod: 3650`.
- `config/env/production.yaml:10-13` no define `pipeline.historical.auto_lookback_days`; solo `max_concurrent_tasks` y `backfill_mode`.
- `ocm/config/schema.py:317-322` declara default 3650, confirmando que el valor efectivo de producción no coincide con la intención declarada.
- `config/base.yaml` no define `pipeline.historical`; el único valor inicial es el módulo de 7 días.

Traceability:
- Tracking: NOT_TRACED ·
- ADR: NOT_TRACED
- Implementation: `config/pipeline/historical.yaml`, `config/env/production.yaml`
- Tests: NOT_TRACED
- CI: NOT_TRACED
- Evidence: E-CFG-01
- Closure: OPEN

---

## F-CFG-02 — `OCM_ENV` no selecciona el entorno en el entrypoint `ocm`

Severity: HIGH
Status: OPEN
Classification: CONTRADICCIÓN
Control: CFG-ENV-SELECTOR

Evidence:
- `apps/app/cli/main.py:247-248` usa `resolve_explicit_env(cfg)` y pasa el resultado a `RunConfig.from_env(explicit_env=...)`.
- `ocm/config/hydra_loader.py:195-211` devuelve `cfg.environment.name`; `config/config.yaml:40` siempre compone `env: development`, por lo que el valor nunca es `None`.
- `ocm/runtime/run_config.py:128` llama `resolve_env(explicit_env)`; `ocm/config/loader/env_resolver.py:158-174` solo consulta `OCM_ENV` si `explicit_env` es falsy.
- `apps/app/cli/main.py:272-286` sí consulta `os.environ["OCM_ENV"]` para bloquear `--cfg`, pero ese guard no decide la configuración compuesta.
- Consecuencia: `OCM_ENV=production uv run ocm` sin `env=production` compone development; `uv run ocm env=production` sin `OCM_ENV=production` puede omitir el guard de `--cfg`.

Traceability:
- Tracking: B-04 (HECHO; cubre el guard `--cfg`, no la selección de entorno) ·
- ADR: NOT_TRACED
- Implementation: `apps/app/cli/main.py`, `ocm/config/hydra_loader.py`, `ocm/runtime/run_config.py`
- Tests: NOT_TRACED
- CI: NOT_TRACED
- Evidence: E-CFG-02
- Closure: OPEN

---

## F-CFG-03 — El path Hydra no carga `.env`; `bootstrap_dotenv()` no tiene caller productivo

Severity: HIGH
Status: OPEN
Classification: CONTRADICCIÓN
Control: CFG-DOTENV-HYDRA

Evidence:
- `ocm/config/loader/env_resolver.py:62-80` define `bootstrap_dotenv()`.
- `rg -n "bootstrap_dotenv"` solo encuentra la definición y re-exports en `ocm/config/__init__.py` y `ocm/config/loader/__init__.py`; no hay llamada en `apps/` ni en `ocm/` fuera de exports.
- `ocm/config/hydra_loader.py:326-329` carga dotenv dentro de `load_appconfig_standalone`, después de `resolve_env(env)`, y `load_appconfig_from_hydra` no lo hace.
- `apps/app/cli/main.py:245-264` (path `ocm`) no llama `bootstrap_dotenv` ni `load_dotenv_for_env` antes de resolver el entorno.
- `README.md` documenta `OCM_ENV` y `.env` como fuente de configuración; el path `ocm` no materializa esa promesa.

Traceability:
- Tracking: NOT_TRACED ·
- ADR: NOT_TRACED
- Implementation: `ocm/config/loader/env_resolver.py`, `ocm/config/hydra_loader.py`, `apps/app/cli/main.py`
- Tests: NOT_TRACED
- CI: NOT_TRACED
- Evidence: E-CFG-03
- Closure: OPEN

---

## F-CFG-04 — Doble composición Hydra/standalone mantenida por test de paridad

Severity: MEDIUM
Status: OPEN
Classification: RECOMENDACIÓN
Control: CFG-COMPOSITION-PARITY

Evidence:
- `config/config.yaml:14-43` declara los módulos Hydra.
- `ocm/config/hydra_loader.py:85-110` declara `_MODULE_PACKAGES`/`_MODULE_GLOBS` para el loader standalone.
- `tests/ocm/config/test_structured_parity.py` deriva la lista de `config/config.yaml` y la compara con `_MODULE_GLOBS`.
- `uv run pytest tests/ocm/config/test_structured_parity.py tests/architecture/test_config_dir_is_data_only.py tests/architecture/test_execution_registry_parity.py -q --no-cov` → 23 passed.
- B-09 (HECHO) cerró la divergencia funcional, pero la lista sigue duplicada; el test es la única defensa contra deriva.

Traceability:
- Tracking: B-09 (HECHO) ·
- ADR: NOT_TRACED
- Implementation: `config/config.yaml`, `ocm/config/hydra_loader.py`
- Tests: `tests/ocm/config/test_structured_parity.py`
- CI: NOT_TRACED
- Evidence: E-CFG-04
- Closure: OPEN

---

## F-CFG-05 — Defaults triplicados para logging y concurrencia

Severity: MEDIUM
Status: OPEN
Classification: CONTRADICCIÓN
Control: CFG-DEFAULTS-SSOT

Evidence:
- `ocm/observability/config.py:31-37` declara `retention: "14 days"`.
- `config/observability/logging.yaml:12` declara `retention: 30 days`.
- `config/env/development.yaml:29` declara `retention: 7 days`.
- `config/pipeline/historical.yaml:14` documenta `max_concurrent_tasks: null` como `cpu_count // 2`; `ocm/config/schema.py:328-339` resuelve `max(1, min(cpu_count, 16))`, sin división por 2.
- El valor efectivo depende de la capa y del path (Hydra vs standalone), no de una sola SSOT.

Traceability:
- Tracking: NOT_TRACED ·
- ADR: NOT_TRACED
- Implementation: `ocm/observability/config.py`, `config/observability/logging.yaml`, `config/env/development.yaml`
- Tests: NOT_TRACED
- CI: NOT_TRACED
- Evidence: E-CFG-05
- Closure: OPEN

---

## F-CFG-06 — Ownership ambiguo de habilitación y bloques de logging

Severity: MEDIUM
Status: OPEN
Classification: CONTRADICCIÓN
Control: CFG-OWNERSHIP

Evidence:
- `config/exchanges/bybit.yaml:5` declara `enabled: false`; `config/env/development.yaml:52-54` y `config/env/test.yaml:63-65` lo sobrescriben a `true`.
- `config/datasets.yaml:10` declara `datasets.ohlcv: true`; `config/env/development.yaml:49-50` repite el mismo bloque.
- `config/env/development.yaml:24-32` copia el bloque completo de logging en lugar de limitarse a overrides.
- El comentario de `config/datasets.yaml:5-6` dice "Owner único", pero la habilitación se repite en el perfil de desarrollo.

Traceability:
- Tracking: NOT_TRACED ·
- ADR: NOT_TRACED
- Implementation: `config/exchanges/bybit.yaml`, `config/datasets.yaml`, `config/env/development.yaml`
- Tests: NOT_TRACED
- CI: NOT_TRACED
- Evidence: E-CFG-06
- Closure: OPEN

---

## F-CFG-07 — Referencias documentales obsoletas en YAML

Severity: LOW
Status: OPEN
Classification: RECOMENDACIÓN
Control: CFG-DOC-REFERENCES

Evidence:
- `config/base.yaml:8,11` referencia `uv run python main.py` y `core.config.hydra_loader`; no existe `main.py` en la raíz y el paquete es `ocm.config`.
- `config/env/development.yaml:9` repite `uv run python main.py`, que no existe en la raíz.
- `config/storage/datalake.yaml:22` referencia `tests/config/test_contracts.py`, que no existe.
- `config/risk/risk.yaml:6` afirma que los valores no se aplican en runtime; `apps/app/cli/_bootstrap.py:173` consume `app_cfg.risk`.

Traceability:
- Tracking: NOT_TRACED ·
- ADR: NOT_TRACED
- Implementation: `config/base.yaml`, `config/env/development.yaml`, `config/storage/datalake.yaml`, `config/risk/risk.yaml`
- Tests: NOT_TRACED
- CI: NOT_TRACED
- Evidence: E-CFG-07
- Closure: OPEN

---

## F-CFG-08 — `execution_registry.yaml` fuera de Hydra por decisión ADR-0048

Severity: LOW
Status: OPEN
Classification: RECOMENDACIÓN
Control: CFG-EXECUTION-REGISTRY

Evidence:
- `config/execution_registry.yaml` existe y no está en `config/config.yaml:14-43`.
- `docs/architecture/decisions/ADR-0048-execution-contract-and-runtime-architecture.md:200-201` declara que el registry no es parte de los Hydra defaults y que ningún tool hace glob de `config/*.yaml`.
- `tests/architecture/test_execution_registry_parity.py` valida consumers; el test pasa en la corrida seleccionada.
- No es un defecto: es una exclusión deliberada; se registra para que futuras migraciones no lo absorban por accidente.

Traceability:
- Tracking: NOT_TRACED ·
- ADR: ADR-0048
- Implementation: `config/execution_registry.yaml`
- Tests: `tests/architecture/test_execution_registry_parity.py`
- CI: NOT_TRACED
- Evidence: E-CFG-08
- Closure: OPEN

---

## F-CFG-09 — `settings.yaml` es no-op en el path Hydra

Severity: MEDIUM
Status: OPEN
Classification: CONTRADICCIÓN
Control: CFG-SETTINGS-NOOP

Evidence:
- `config/config.yaml:14-43` no incluye `settings` en `defaults`.
- `config/settings.yaml:17-18` solo define `environment.default_env`.
- `ocm/config/hydra_loader.py:360-362` solo lo mergea en `load_appconfig_standalone`.
- `apps/app/cli/main.py:228` documenta que Hydra compone `base.yaml → env/{env}.yaml → settings.yaml`, pero esa composición no existe en el path Hydra.
- `ocm/config/loader/env_resolver.py:108-141` lo usa como fallback de entorno; no aporta configuración de aplicación en `ocm`.

Traceability:
- Tracking: NOT_TRACED ·
- ADR: NOT_TRACED
- Implementation: `config/settings.yaml`, `config/config.yaml`, `ocm/config/hydra_loader.py`
- Tests: NOT_TRACED
- CI: NOT_TRACED
- Evidence: E-CFG-09
- Closure: OPEN

---

## Reconciliación (M10)

Hallazgos: CONTRADICCIÓN 6 (= HIGH 3 + MEDIUM 3) + RECOMENDACIÓN 3 (= MEDIUM 1 + LOW 2) = total 9.
Clasificación: Σ = 6 + 3 = 9. Severidad: HIGH 3 + MEDIUM 4 + LOW 2 = 9. **OK.**

## Matriz de Controles

| Control | Estado | Evidencia |
|---|---|---|
| CFG-HISTORICAL-LOOKBACK | **FAIL** | `config/pipeline/historical.yaml:19`; `config/env/production.yaml` sin override |
| CFG-ENV-SELECTOR | **FAIL** | `apps/app/cli/main.py:247-248`; `ocm/config/hydra_loader.py:195-211` |
| CFG-DOTENV-HYDRA | **FAIL** | `ocm/config/loader/env_resolver.py:62-80`; sin caller productivo |
| CFG-COMPOSITION-PARITY | **PASS** | 23 tests de paridad/data-only/execution registry passed |
| CFG-DEFAULTS-SSOT | **FAIL** | `ocm/observability/config.py:34`; `config/observability/logging.yaml:12`; `config/env/development.yaml:29` |
| CFG-OWNERSHIP | **FAIL** | `config/exchanges/bybit.yaml:5`; `config/env/development.yaml:52-54` |
| CFG-DOC-REFERENCES | **FAIL** | `config/base.yaml:8,11`; `config/storage/datalake.yaml:22` |
| CFG-EXECUTION-REGISTRY | **PASS** | ADR-0048; `tests/architecture/test_execution_registry_parity.py` |
| CFG-SETTINGS-NOOP | **FAIL** | `config/config.yaml:14-43`; `ocm/config/hydra_loader.py:360-362` |
| CFG-DATA-ONLY | **PASS** | `tests/architecture/test_config_dir_is_data_only.py` |
| CFG-PROD-FAILFAST | **PARTIAL** | `ocm/runtime/environment_validator.py` existe; sin verificación end-to-end por no leer `.env` ni ejecutar `--cfg job` |

Controles = PASS(3) + FAIL(7) + PARTIAL(1) = 11
