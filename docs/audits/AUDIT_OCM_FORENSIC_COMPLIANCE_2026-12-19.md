# AUDIT — Auditoría de configuración Hydra y bootstrap de OCM

**Fecha:** 2026-12-19
**Repositorio:** `https://github.com/OrangeCashDigital/orangecashmachine`
**Commit auditado:** `de2227da772109cd1de243bb6361513ca832115d`
**Rama:** `fix/market-data-audit-2026-11-24`
**Rol:** Ingeniero senior OCM (auditoría read-only; escritura limitada a `docs/audits/`)
**Protocolo:** `docs/governance/AUDIT_PROTOCOL.md` v2.1
**Registro canónico:** `docs/audits/OCM_AUDIT_FINDINGS_2026-12-19_config-hydra.md`
**Informe anterior no sobrescrito:** `docs/audits/AUDIT_OCM_FORENSIC_COMPLIANCE_2026-11-28.md`
**Regla suprema:** Plan Maestro → Tracking → ADR → Código → Tests → CI → Release. Las fuentes externas son conocimiento, no norma.

---

## 1. Executive Summary

Se auditó la configuración Hydra de OCM y su bootstrap de arranque con foco en cuatro preguntas: qué configuración existe, quién la consume, dónde está la fuente única de verdad y qué debe cambiar para reducir duplicación sin romper Hydra ni los esquemas Pydantic.

El resultado no es una reescritura: la composición Hydra funciona y los contratos de datos están razonablemente protegidos. El problema es de **gobierno de la configuración**: el mismo valor puede vivir en YAML, en un default Pydantic y en un comentario; el entorno activo no siempre lo decide la variable que la documentación promete; y el path `ocm` no carga `.env` como sí hace el path standalone.

Se registran **9 findings**: `HIGH 3`, `MEDIUM 4`, `LOW 2`. Por taxonomía: `CONTRADICCIÓN 6` y `RECOMENDACIÓN 3`. No se declara ningún `NUEVO`: cada desviación se contrastó contra tracking, ADRs, tests y auditorías previas; las que no tienen obligación normativa específica se registran como contradicción o recomendación, no como incumplimiento nuevo.

**Veredicto:** la arquitectura de configuración es funcional pero no tiene una SSOT estricta. Antes de mover carpetas o introducir una nueva capa hay que corregir el valor efectivo de producción, la precedencia `env=`/`OCM_ENV`, la carga de `.env` y la duplicación de defaults. Mover el árbol sin resolver eso solo traslada la ambigüedad.

**Reconciliación:** findings del registro **9**; findings presentes en el informe **9**. Controles: **PASS(3) + FAIL(7) + PARTIAL(1) = 11**. No se modificó código, tests, tracking, ADRs ni CI.

---

## 2. Scope

**Dentro del alcance:**

- `config/` completo: 22 YAML, incluyendo `config.yaml`, `base.yaml`, `settings.yaml`, `env/*.yaml`, `pipeline/*.yaml`, `exchanges/*.yaml`, `observability/*.yaml`, `storage/datalake.yaml`, `datasets.yaml`, `risk/risk.yaml`, `portfolio/portfolio.yaml` y `execution_registry.yaml`.
- `ocm/config/*`: `hydra_loader.py`, `schema.py`, `pipeline.py`, `paths.py`, `loader/env_resolver.py`, `layers/*`.
- Entrypoints: `apps/app/cli/main.py`, `live_hydra.py`, `paper_hydra.py`, `streaming_hydra.py`, `_bootstrap.py`.
- Contratos de test relevantes: `tests/ocm/config/test_structured_parity.py`, `tests/ocm/config/test_snapshot_contract.py`, `tests/architecture/test_config_dir_is_data_only.py`, `tests/architecture/test_execution_registry_parity.py`.

**Fuera del alcance:** trading/live/paper/portfolio salvo su bootstrap de configuración; cambios de código; creación de issues; modificación de `AGENTS.md`, `.github/`, `policies/`, `docs/plans/tracking.yaml` o ADRs.

**Restricciones respetadas:** no se leyó `.env`; no se ejecutó `uv run ocm --cfg job` ni `--cfg job --resolve`; no se modificó código; no se copiaron configuraciones de LEAN ni NautilusTrader.

---

## 3. Methodology

1. Orden de descubrimiento del protocolo: `AGENTS.md` → `AUDIT_PROTOCOL.md` → Plan Maestro → Governance → tracking → ADRs → auditorías → linters → CI.
2. Inventario de YAML y lectura de los módulos que los consumen.
3. Trazado del flujo real de arranque: Hydra (`ocm`) vs standalone (`live`/`paper`/`streaming`).
4. Contraste de cada valor con su default Pydantic, su override de entorno y su comentario/documentación.
5. Validación mecánica antes del juicio: `audit_validator.py`, `architecture_linter --json` (vía M11), tests de paridad y contratos.
6. Clasificación con la taxonomía §G y deduplicación §H; ningún `CONTROL FAIL` se promovió a `NUEVO` sin obligación normativa específica.

### Reproducibilidad

```
- commit: de2227da772109cd1de243bb6361513ca832115d
- branch: fix/market-data-audit-2026-11-24
- fecha: 2026-12-19
- protocolo: AUDIT_PROTOCOL v2.1
- agente: opencode/Sisyphus
- auditoría: read-only (solo docs/audits/)
- working tree: ?? patches/ y ?? tests/trading/test_oms_submit_stale.py
```

El baseline intermedio con WIP no commiteado rompía `freshness_enforcement.py` y producía un M11 FAIL (`ARCH-005` esperado PASS). Ese WIP ya no está presente en el baseline final; no se registra como hallazgo del producto.

### Versiones de herramientas

- pip-audit 2.10.1
- ruff 0.15.10
- mypy 1.19.1
- bandit 1.9.4
- pytest 9.0.3
- yamllint 1.38.0

### Comandos canónicos citados

- `uv run lint-imports --config architecture_linter/importlinter.toml`
- `uv run python -m architecture_linter --root . --json`
- `uv run pip-audit --ignore-vuln PYSEC-2026-113`
- `uvx yamllint -c .yamllint .`
- `uv run python scripts/audit_validator.py`

### Ejecutados en esta sesión

- `uv run python scripts/audit_validator.py` → PASS sobre el baseline previo: 2 findings, 25 reglas, warnings 0, skipped 0. El par nuevo se valida al cierre (§11).
- `uv run python -m architecture_linter --root . --json` → 9/10 PASS; único FAIL `ARCH-004`, gobernado por ADR-0030 / B-MD-009, no relacionado con configuración.
- `uv run pytest tests/ocm/config/test_structured_parity.py tests/architecture/test_config_dir_is_data_only.py tests/architecture/test_execution_registry_parity.py -q --no-cov` → 23 passed.
- `uv run pytest ... -q` (sin `--no-cov`) → 23 tests passed; el comando global sale con cobertura insuficiente (7.89% < 48%) porque se ejecutó un subconjunto. No es un fallo de los tests.

---

## 4. Governance Baseline

- Hydra es la composición canónica de `ocm`: `apps/app/cli/main.py` → `config/config.yaml` → `load_appconfig_from_hydra()` → `ConfigPipeline` L1–L5.
- El path standalone (`load_appconfig_standalone`) replica Hydra para `live`/`paper`/`streaming` y es el único que mergea `settings.yaml`.
- `config/` es data-only; `tests/architecture/test_config_dir_is_data_only.py` prohíbe `.py/.pyc/.pyo`.
- `AppConfig` es Pydantic estricto (`extra="forbid"`, frozen) y `pipeline` aplica L1–L5 con fail-fast en producción.
- `config/execution_registry.yaml` no es configuración Hydra: ADR-0048 lo declara artefacto dedicado y prohíbe globs de `config/*.yaml`.
- `GOLDEN PASS != conformidad`: el golden fija deuda conocida, incluido `ARCH-004` FAIL gobernado.
- Las fuentes externas son conocimiento, no norma; no se usó LEAN/NautilusTrader para justificar cambios.

---

## 5. Matriz de Findings

| ID | Severidad | Clasificación | Control | Evidencia |
|---|---|---|---|---|
| F-CFG-01 | HIGH | CONTRADICCIÓN | CFG-HISTORICAL-LOOKBACK | `config/pipeline/historical.yaml:19` fija 7 días; producción no lo sobreescribe; schema default 3650 |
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

Las fichas completas con evidencia, trazabilidad y cierre están en `docs/audits/OCM_AUDIT_FINDINGS_2026-12-19_config-hydra.md`. Resumen operativo:

- **F-CFG-01:** el valor efectivo de `auto_lookback_days` en producción es 7, no 3650. Es el hallazgo de mayor impacto operativo: un backfill productivo puede quedar limitado al smoke-test de desarrollo.
- **F-CFG-02:** `OCM_ENV` no es el selector efectivo del path `ocm`; `env=` sí lo es. Además, el guard de `--cfg` usa `OCM_ENV`, no el entorno resuelto, por lo que la protección y la composición pueden discrepar.
- **F-CFG-03:** el path Hydra no carga `.env`; `bootstrap_dotenv()` existe pero no se llama. El path standalone sí carga dotenv, pero después de resolver el entorno.
- **F-CFG-04:** la lista de módulos está duplicada entre Hydra y el loader standalone. B-09 cerró la divergencia funcional y el test de paridad la protege; la recomendación es consolidar, no “arreglar” algo roto.
- **F-CFG-05:** logging y concurrencia tienen defaults en tres lugares. El comentario de `max_concurrent_tasks` no coincide con el código.
- **F-CFG-06:** la habilitación de exchange y datasets se repite en perfiles; el comentario “Owner único” no se cumple.
- **F-CFG-07:** hay referencias a `main.py`, a `core.config` y a un test inexistente; `risk` sí se consume en runtime de trading.
- **F-CFG-08:** el execution registry está fuera de Hydra por decisión explícita de ADR-0048; se documenta para evitar que una migración futura lo absorba por accidente.
- **F-CFG-09:** `settings.yaml` es no-op en el path Hydra y solo funciona como fallback de entorno; la documentación de `main.py` promete una composición que no ocurre.

---

## 7. Estructura Objetivo y Plan de Migración

### Estructura objetivo (propuesta, no ejecutada)

```
config/
  config.yaml              # solo composición Hydra
  platform/
    base.yaml              # defaults de plataforma
    logging.yaml
    metrics.yaml
  modules/
    pipeline/
    exchanges/
    storage/
    risk/
    market_data/
  env/
    development.yaml       # solo deltas
    test.yaml
    production.yaml
  governance/
    execution_registry.yaml  # fuera de defaults Hydra (ADR-0048)
```

Reglas de la estructura objetivo:

1. Un valor tiene un único dueño: `platform/` o `modules/`, nunca ambos.
2. `env/*` solo contiene overrides; no repite bloques completos.
3. `config.yaml` solo enumera composición; no define defaults de negocio.
4. `settings.yaml` se elimina o se reduce a un fallback de entorno explícito, no a configuración de aplicación.
5. `execution_registry.yaml` sigue fuera de Hydra.

### Plan de migración

- **Fase 0 — Decisiones humanas:** resolver F-CFG-01, F-CFG-02 y F-CFG-03 antes de mover nada.
- **Fase 1 — Correcciones de bajo riesgo:** añadir override explícito de `auto_lookback_days` en producción; eliminar duplicados de `datasets.ohlcv` y logging; corregir comentarios y referencias obsoletas; añadir test de contrato para el valor efectivo de producción.
- **Fase 2 — Composición única:** hacer que Hydra y standalone deriven la lista de módulos de una sola fuente; mantener el test de paridad como gate.
- **Fase 3 — Mover el árbol:** preservar `# @package` y el grupo `env`; actualizar `ocm/config/paths.py` y los tests en el mismo cambio.
- **Fase 4 — Limpieza opcional:** retirar `settings.yaml` si ninguna decisión humana lo requiere.

### Riesgos de migración

- `ocm/config/paths.py:198-203` hardcodea `base.yaml`, `env/{env}.yaml` y `storage/datalake.yaml`; mover `datalake.yaml` rompe la resolución del data lake.
- Renombrar el grupo `env` rompe `env=production` y los entrypoints que lo documentan.
- Mover `execution_registry.yaml` dentro de Hydra rompe ADR-0048 y el test de paridad.
- Introducir defaults “seguros” en producción sin override explícito puede repetir el problema de F-CFG-01 con otro nombre.

---

## 8. Matriz de Controles

**Reconciliación de controles:** Controles = PASS(3) + FAIL(7) + PARTIAL(1) = 11

| ID | Control | Evidencia | Estado |
|---|---|---|---|
| C-01 | Lookback efectivo de producción | `config/pipeline/historical.yaml:19`; `config/env/production.yaml:10-13` | FAIL |
| C-02 | Selector de entorno único | `apps/app/cli/main.py:247-248`; `ocm/config/hydra_loader.py:195-211` | FAIL |
| C-03 | Carga de `.env` en path Hydra | `ocm/config/loader/env_resolver.py:62-80`; sin caller productivo | FAIL |
| C-04 | Paridad Hydra/standalone | `23 passed` en paridad, data-only y execution registry | PASS |
| C-05 | SSOT de defaults | `ocm/observability/config.py:34`; `config/observability/logging.yaml:12`; `config/env/development.yaml:29` | FAIL |
| C-06 | Ownership de habilitación | `config/exchanges/bybit.yaml:5`; `config/env/development.yaml:52-54` | FAIL |
| C-07 | Referencias documentales | `config/base.yaml:8,11`; `config/storage/datalake.yaml:22` | FAIL |
| C-08 | Execution registry fuera de Hydra | ADR-0048; `tests/architecture/test_execution_registry_parity.py` | PASS |
| C-09 | `settings.yaml` con efecto real | `config/config.yaml:14-43`; `ocm/config/hydra_loader.py:360-362` | FAIL |
| C-10 | `config/` data-only | `tests/architecture/test_config_dir_is_data_only.py` | PASS |
| C-11 | Fail-fast de producción | `ocm/runtime/environment_validator.py`; sin verificación end-to-end por no leer `.env` ni ejecutar `--cfg job` | PARTIAL |

---

## 9. Matriz de Decisiones

| ID | Decisión | Estado | Owner | Relación |
|---|---|---|---|---|
| D-CFG-01 | ¿Producción debe usar 3650 días de lookback o un valor explícito distinto? | BLOCKING | Humano | F-CFG-01 |
| D-CFG-02 | ¿Cuál es la precedencia canónica: `env=` CLI, `OCM_ENV` o ambos con guard coherente? | BLOCKING | Humano | F-CFG-02 |
| D-CFG-03 | ¿El path `ocm` debe cargar `.env` antes de resolver entorno o depender solo de variables exportadas? | BLOCKING | Humano | F-CFG-03 |
| D-CFG-04 | ¿Se autoriza la Fase 1 de correcciones de bajo riesgo? | NON_BLOCKING | Humano | F-CFG-01, F-CFG-05, F-CFG-06, F-CFG-07 |
| D-CFG-05 | ¿Se autoriza mover el árbol de configuración en un PR posterior? | NON_BLOCKING | Humano | F-CFG-04, F-CFG-09 |

No se declara ninguna decisión como tomada en esta auditoría.

---

## 10. Matriz de Riesgo y Roadmap

| Riesgo | Impacto | Probabilidad | Mitigación concreta |
|---|---|---|---|
| Backfill productivo limitado a 7 días | ALTO | ALTA | Fijar `auto_lookback_days` explícito en `config/env/production.yaml` y testear el valor efectivo |
| `OCM_ENV=production` no activa producción | ALTO | ALTA | Definir precedencia única y hacer que guard y composición usen el mismo entorno resuelto |
| `.env` ignorado en `ocm` | ALTO | MEDIA | Cargar dotenv antes de resolver entorno o documentar que `ocm` exige variables exportadas |
| Defaults divergentes entre YAML y Pydantic | MEDIO | ALTA | Un dueño por valor; test de contrato para defaults críticos |
| Deriva de la lista de módulos | MEDIO | MEDIA | Mantener el test de paridad y consolidar la fuente en Fase 2 |
| Migración de carpetas rompe rutas hardcodeadas | ALTO | MEDIA | Mover `paths.py` y tests en el mismo PR; no tocar `execution_registry` |

### Roadmap de cierre

1. D-CFG-01: decidir el lookback productivo y añadir el override explícito.
2. D-CFG-02: decidir la precedencia de entorno y alinear `resolve_explicit_env`, `RunConfig.from_env` y el guard `--cfg`.
3. D-CFG-03: decidir si `ocm` carga `.env`; si no, corregir README y docstrings.
4. Fase 1: corregir duplicados de logging/datasets, comentarios obsoletos y referencias a tests inexistentes.
5. Fase 2: consolidar la composición Hydra/standalone y mantener paridad como gate.
6. Fase 3: mover el árbol solo con decisión humana y PR dedicado.

---

## 11. Integridad y Reconciliación

- **Findings:** 9 del registro, 9 presentes en el informe con severidad y clasificación idénticas.
- **Controles:** 11 filas en la Matriz de Controles; desglose declarado PASS(3) + FAIL(7) + PARTIAL(1) = 11.
- **Registro vs informe:** `F-CFG-01` a `F-CFG-09` coinciden con `docs/audits/OCM_AUDIT_FINDINGS_2026-12-19_config-hydra.md`.
- **Regla FAIL ≠ NUEVO:** los 7 controles FAIL se trazaron a contradicciones o recomendaciones; ninguno se promovió a `NUEVO`.
- **Working tree:** solo `?? patches/` y `?? tests/trading/test_oms_submit_stale.py`; no se tocaron.
- **Escritura permitida:** únicamente este informe y su registro en `docs/audits/`. No se modificaron `AGENTS.md`, `.github/`, `policies/`, `docs/plans/tracking.yaml`, ADRs, código ni tests.
- **Secretos:** no se leyó `.env`; no se ejecutó `uv run ocm --cfg job` ni `--cfg job --resolve`.
- **Desviación de proceso:** varias comprobaciones de estado usaron `export` y `;` en el comando de shell, contraviniendo `AGENTS.md`; no modificaron archivos. Se registra sin ocultarlo.
- **Validación mecánica final:** `uv run python scripts/audit_validator.py` → PASS — 9 findings, 25 reglas, warnings 0, skipped 0.
