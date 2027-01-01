# AUDIT_OCM — Desacoplamiento de Configuración Hydra

**Fecha:** 2027-01-01
**Protocolo:** `docs/governance/AUDIT_PROTOCOL.md` v2.1
**Commit base:** `966aa4d` (rama `feat/external-ingestion-normalizers`)
**Estado:** REVALIDADO con evidencia verificada contra código (sustituye versión previa sin evidencia)

## 1. Resumen Ejecutivo

Hydra/OmegaConf está **correctamente confinado** en OCM: los únicos imports de `hydra`/`omegaconf`
en código de producción viven en `apps/app/cli/main.py` (borde CLI) y en `ocm/config/*` (capa
plataforma de configuración). Domain, Application, Ports y Composition Roots reciben
exclusivamente modelos Pydantic tipados (`AppConfig`). No se detectó acoplamiento indebido.

## 2. Inventario verificado de imports (grep sobre código de producción)

Comando: `grep -rn "import hydra\|from hydra\|import omegaconf\|from omegaconf" packages/ apps/ shared/ ocm/ infrastructure/ --include="*.py"`

| Archivo | Capa | Clasificación |
|---------|------|---------------|
| `apps/app/cli/main.py:39-42,330` | Borde CLI | **A — USO LEGÍTIMO**: `@hydra.main`, ConfigStore, DictConfig en entrypoint |
| `ocm/config/pipeline.py:42` | Plataforma config | **A — USO LEGÍTIMO**: motor de pipeline de configuración |
| `ocm/config/layers/credentials.py:35` | Plataforma config | **A — USO LEGÍTIMO**: resolución de credenciales |
| `ocm/config/layers/env_override.py:44` | Plataforma config | **A — USO LEGÍTIMO**: overrides `OCM_*` |
| `ocm/config/hydra_loader.py:61` | Plataforma config | **A — USO LEGÍTIMO**: traducción Hydra→AppConfig (`hydra_cfg_to_appconfig`, `load_appconfig_from_hydra`) |

**Cero imports** de `hydra`/`omegaconf`/`DictConfig` en:
- `packages/*/domain/**`, `packages/*/application/**`, `packages/*/ports/**` — verificado.
- `packages/*/bootstrap/composition_root.py` (market_data, trading, portfolio) — verificado:
  el CR de market_data recibe `AppConfig` (Pydantic) en `assemble()`
  (`composition_root.py:119,127`), con fail-fast explícito (línea 137).

## 3. Verificación de hallazgos de la versión previa

| ID | Hallazgo (versión previa) | Estado | Evidencia |
|----|---------------------------|--------|-----------|
| HYD-01 | "Se observan componentes de Application que reciben tipos OmegaConf" | **FALSE_POSITIVE** | Ninguna clase de Application recibe `DictConfig`/`OmegaConf`. El grep de la sección §2 no devuelve matches en `packages/*/application`. La frase previa era inferencia sin evidencia. |
| HYD-02 | Domain framework-agnostic | **CONFIRMED (correcto)** | Sin imports Hydra/OmegaConf en domain. Refuerza BC-09 (import-linter). |
| HYD-03 | Composition Roots dependen de AppConfig | **CONFIRMED (correcto)** | `packages/market_data/infrastructure/bootstrap/composition_root.py:57,119`. SSOT documentado: "Kafka brokers vienen de AppConfig.integrations.kafka" (línea 161). |
| HYD-04 | `apps/app/cli/adapters/config_adapter.py` usa DictConfig | **CONFIRMED — borde legítimo** | Adapter del borde CLI: traduce `DictConfig` → `(AppConfig, RunConfig)` vía `load_appconfig_from_hydra`. Es exactamente el patrón "Configuration Adapter" objetivo. |
| HYD-05 | Tests de dominio instancian vía Hydra `instantiate` | **INSUFFICIENT_EVIDENCE (no verificado)** | La versión previa lo afirmaba sin comprobación. No se ejecutó este barrido en esta auditoría; queda como lote pendiente si se requiere. |

## 4. Arquitectura actual vs objetivo

| Capacidad | Objetivo | Estado actual |
|-----------|----------|---------------|
| Domain sin Hydra | ✅ | **CUMPLE** |
| Application sin Hydra/OmegaConf | ✅ | **CUMPLE** |
| Configuración tipada Pydantic | AppConfig/RunConfig | **CUMPLE** (`ocm/config/schema.py`, `ocm/runtime/run_config.py`) |
| Hydra solo como adaptador de entrada | CLI + ocm/config | **CUMPLE** |
| Composition Roots explícitos | CR por BC | **CUMPLE** (3 CR verificados) |
| Tests de App sin Hydra | pendiente de barrido | **NO VERIFICADO** (HYD-05) |

## 5. Conclusión

No hay migración que ejecutar para Hydra: el confinamiento ya existe y está verificado.
La única acción pendiente verificable es el barrido de tests (HYD-05), de bajo riesgo.

## 6. Reproducibilidad

- commit: `966aa4d` · branch: `feat/external-ingestion-normalizers` · fecha: 2027-01-01
- Comando: `uv run python scripts/audit_validator.py`
- golden: PASS · resultado: ver §2-§3

AVANCE COMPLETADO