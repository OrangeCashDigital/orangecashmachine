# ADR-0061: Separar schema, política y resolución de secretos en la configuración

**Estado:** Propuesto
**Fecha:** 2026-12-19
**Bounded context(s) afectado(s):** ocm | market_data

## Contexto

- Todas las cargas de config convergen en `load_appconfig_from_hydra` → `hydra_cfg_to_appconfig` → `ConfigPipeline` (`ocm/config/pipeline.py`). La capa L5 (`ocm/config/layers/rules.py`) declara: "reglas aquí, NUNCA en validators de Pydantic".
- `ocm/config/schema.py` (912 líneas) además de describir forma:
  - decide política por entorno: `ExchangeConfig.validate_credentials` lee `os.environ["OCM_ENV"]` y emite `warnings.warn` (L224-262);
  - lee entorno: `resolve_credentials` (before-validator) llama a `credentials.resolve_exchange_credentials`, que usa `os.getenv`;
  - conoce CCXT: `ccxt_credentials()` (L289-301), con 3 consumidores;
  - depende del host: `os.cpu_count()` en un validator (L328-338).
- Hay lecturas de `os.environ` fuera de `ocm.config` (issue #287).
- Ningún ADR gobierna esta separación (ADR-0003, 0013 y 0014 mencionan `schema.py` solo como ubicación).

## Alternativas evaluadas

1. Mantener los validators en `schema.py` — sin cambios; política dependiente de `OCM_ENV` crudo dentro del modelo, inconsistente con L5.
2. Usar las capas existentes: política en `rules.py`, secretos en capa previa — reutiliza lo que hay; requiere test de caracterización y cambia el tipo de excepción.
3. Nuevo paquete `policies/` — separación explícita; duplica el rol de `rules.py`.

## Decisión

Alternativa 2.

1. `schema.py` solo describe forma: no lee entorno, no emite warnings, no conoce CCXT.
2. Las reglas que dependen del entorno viven en `layers/rules.py` y usan `cfg.environment.name`.
3. Los secretos se resuelven antes del schema; el schema recibe valores ya resueltos.
4. El formato de credenciales CCXT vive en el adapter de `market_data`.
5. Solo `ocm.config` (y el bootstrap de proceso en `run_config.py`) lee `os.environ`; el resto recibe `AppConfig` inyectado.
6. `auto` en concurrencia se resuelve en coerción, no en el modelo.

Orden de ejecución: test de caracterización → #284/#285 → #286/#289 → #287 por grupos.

## Justificación técnica

Reutiliza L5 y el camino único de carga, sin capa nueva. El schema queda testeable sin variables de entorno, y un typo en `OCM_ENV` deja de desactivar la exigencia de credenciales en producción.

## Consecuencias

- Más fácil: instanciar modelos en tests sin entorno; una sola fuente de política.
- Deuda aceptada: migrar timeouts/kafka/redis a `AppConfig` por fases; el aviso en desarrollo pasa de `warnings.warn` a log (L5 es fail-fast).
- Cambia el tipo de error: `ValidationError` → `ConfigRuleViolation` en esas reglas.
- Contrato que lo haga cumplir: por definir (verificar si algún BC existente ya lo cubre).

## Referencias

- Codigo: `ocm/config/schema.py`, `ocm/config/layers/rules.py`
- Codigo: `ocm/config/credentials.py`, `ocm/config/hydra_loader.py`
- Issues: #284, #285, #286, #287, #289, #290
- ADRs relacionados: ADR-0003, ADR-0013, ADR-0014
- Plan Maestro: fase P3 (config exchanges y env)
