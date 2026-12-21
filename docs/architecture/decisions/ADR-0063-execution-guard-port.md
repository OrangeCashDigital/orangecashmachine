# ADR-0063: ExecutionGuardPort — trading y market_data dependen de un contrato, no de ocm.runtime

- Estado: PROPUESTO
- Fecha: 2026-12-20
- Refs: #338, #348, ADR-0012, ADR-0048, BC-50

## Contexto

`ExecutionGuard` (kill switch + contador de errores) vive en `ocm/runtime/guard.py`
y solo usa stdlib (threading, time, dataclasses). Lo importan 4 módulos de
`packages/trading` (oms.py, engine.py, live_executor.py, bootstrap/composition_root.py)
y `packages/market_data/main.py`. `ocm/runtime/guard_context.py` lo expone por proceso.
Resultado: la capa de aplicación de trading depende de la capa de plataforma
(`ocm.runtime`), contra la regla "el dominio y la aplicación solo conocen puertos".

OMS solo usa `should_stop()` y `stop_reason`.

## Alternativas evaluadas

A. Mover el guard a `packages/trading/domain/risk/`. Rechazada: market_data también lo
   usa; obligaría a market_data a importar trading y rompe el aislamiento entre BCs.
B. Mover la implementación a `shared/`. Rechazada: shared es kernel de contratos y
   tipos; la política del kill switch y su estado con locks no pertenecen ahí.
C. Puerto en `shared/contracts/boundaries.py`, implementación en `ocm.runtime`,
   inyección desde el composition root. ELEGIDA.

## Decisión

1. `ExecutionGuardPort` (Protocol) en `shared/contracts/boundaries.py`, con solo lo que
   trading consume (`should_stop()`, `stop_reason`). Se amplía solo si un consumidor lo
   necesita, con test.
2. `ExecutionGuard` permanece en `ocm.runtime.guard` y satisface el puerto por
   estructura. `ExecutionStoppedError` y `guard_context` no cambian.
3. `packages/trading` tipa `guard` con el puerto. Quien construye el guard concreto es
   el proceso de entrada (apps / market_data.main).
4. Contrato import-linter nuevo (siguiente BC libre): `packages.trading` no importa
   `ocm.runtime`.

## Consecuencias

- Más fácil: probar OMS/engine con un guard falso; trading sin dependencia de plataforma.
- Sin cambio de comportamiento en runtime: es relocación de tipo, no de lógica.
- Deuda aceptada: market_data conserva su import directo de `ocm.runtime.guard`
  hasta decidir su propio límite (#338, caso aparte).
- Riesgo: el puerto debe cubrir todo lo que trading llama; lo verifica un test de
  conformidad (`isinstance` con `runtime_checkable`).

## Roadmap

1. Puerto + test de conformidad en shared (aditivo, sin tocar consumidores).
2. Cambiar los 4 imports de trading al puerto.
3. Contrato import-linter + actualizar `policies/evidence.json` si aplica.
