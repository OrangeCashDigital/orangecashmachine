# ADR-0061: Risk-accept formal de PYSEC-2026-4403/4405/4406 (orjson 3.11.9)

**Estado:** PROPUESTO
**Fecha:** 2026-12-20
**Bounded context(s) afectado(s):** ocm (CI/seguridad de dependencias)
**Tracking:** B-62

## Contexto

`pip-audit` reporta tres avisos en `orjson 3.11.9` sin version de parche publicada:
- PYSEC-2026-4405: `orjson.loads()` con un `memoryview` ya liberado.
- PYSEC-2026-4403: colision de hash en el cache de claves de `loads()`.
- PYSEC-2026-4406: desbordamiento al serializar con `dumps()` arrays muy anidados.

`orjson` es dependencia indirecta de `ccxt` (que lo importa si esta disponible y
si no usa `json` de la libreria estandar: `ccxt/base/exchange.py`, `ccxt/async_support/base/ws/client.py`).
OCM no importa `orjson` directamente (busqueda en ocm, apps, packages, shared, infrastructure: sin resultados).
El gate `pip-audit` del CI falla por estos avisos en todos los PRs.

## Decision

Aceptar el riesgo de forma temporal anadiendo los tres IDs como `--ignore-vuln` en
`.github/workflows/ocm-ci.yml` y `scripts/audit_validator.py`, junto al ignore existente de ADR-0056.

## Evaluacion de riesgo

- `loads()` solo procesa respuestas de exchanges recibidas por conexion cifrada, no entradas de usuarios anonimos; 4403 exige un atacante que controle el JSON.
- 4405 exige pasar un `memoryview` liberado; no se ha verificado el uso interno de `ccxt`.
- 4406 afecta a `dumps()` con anidamiento extremo; OCM serializa sus propios datos.
- Esta evaluacion es lectura de descripciones y de busquedas de codigo, no una auditoria completa de `ccxt`.

## Alternativas

- Esperar un parche: no existe version corregida publicada.
- Retirar `orjson` del entorno para que `ccxt` use `json` estandar: no evaluado; hay que comprobar si `ccxt` lo declara como dependencia obligatoria.

## Trigger de reevaluacion

Publicacion de una version corregida de `orjson`, cambio de `ccxt` que deje de requerirlo, o cualquier cambio
que introduzca lectura de JSON de fuentes no confiables con `orjson` o uso de `memoryview` en `loads()`.
Fecha limite de revision propuesta: 2027-03-31.

## Criterio de cierre

Actualizar a una version corregida (o eliminar la dependencia); retirar los tres `--ignore-vuln`
en `ocm-ci.yml` y `scripts/audit_validator.py`; cerrar el item B-62.
