---
adr: 0065
title: "Simulación Monte Carlo en batch para riesgo de cola en Portfolio"
status: proposed
date: 2026-12-30
deciders:
  - TBD (arquitectura)
  - TBD (portfolio owner)
consulted:
  - TBD (research)
  - TBD (trading)
informed:
  - TBD
bounded_contexts:
  - portfolio
  - market_data
  - trading
  - apps/research
extends:
  - ADR-0064
related_adrs:
  - ADR-0006
  - ADR-0008
  - ADR-0011
  - ADR-0016
  - ADR-0024
  - ADR-0030
  - ADR-0064
supersedes: []
superseded_by: []
implementation_status: not_implemented
tracking_ref: docs/plans/tracking.yaml#adr-0065
---

# ADR-0065: Simulación Monte Carlo en batch para riesgo de cola en Portfolio

- **Estado:** Propuesto — pendiente de aceptación humana
- **Fecha:** 2026-12-30
- **Extiende:** ADR-0064 (estimación de riesgo por covarianza + validación R²)
- **Bounded contexts afectados:** `portfolio`, `market_data`, `trading`, `apps/research`

## 1. Contexto

ADR-0064 establece dos capas batch de análisis en Portfolio: validación de
modelos con $R^2$/$R^2$ ajustado (Research) y matriz de covarianza para
riesgo agregado (Portfolio). Ninguna de las dos proyecta la **distribución
de resultados futuros** ni cuantifica el **riesgo de cola**.

Se necesita una tercera capa que permita:

1. Proyectar la distribución probable del valor de cartera a un horizonte
   definido.
2. Cuantificar la probabilidad de terminar por debajo del capital inicial.
3. Reportar percentiles extremos (P5, P95) para dimensionar posiciones.
4. Complementar —sin sustituir— los controles de `RiskManager`.

La simulación Monte Carlo responde a estas preguntas con un modelo
explícito, reproducible y auditable.

## 2. Alternativas evaluadas

### Alternativa A — Monte Carlo en el path de ejecución

**Ventajas:**

- Riesgo de cola evaluado por señal en tiempo real.
- Sin artefactos precomputados.

**Costos y riesgos:**

- Latencia no determinista incompatible con el presupuesto LIVE.
- 10.000 caminos son inviables en el loop de órdenes.
- Duplica responsabilidades de `RiskManager`.

**Rechazada.**

### Alternativa B — Monte Carlo exclusivamente en notebooks de Research

**Ventajas:**

- Experimentación rápida.
- Sin tocar Portfolio.

**Costos y riesgos:**

- Portfolio dependería de resultados externos sin control de cálculo.
- Los percentiles podrían estar desactualizados al rebalancear.
- Research terminaría como propietario de una responsabilidad de dominio
  de Portfolio.

**Rechazada como arquitectura definitiva.**

### Alternativa C — Monte Carlo en batch dentro de Portfolio

**Ventajas:**

- Portfolio controla el cálculo y su provenance.
- No introduce latencia en LIVE.
- Reproducible y auditable con semilla fija.
- Separación clara: Research investiga, Portfolio dimensiona riesgo,
  Trading ejecuta.

**Recomendada.**

## 3. Decisión propuesta

Portfolio incorpora un módulo de simulación Monte Carlo ejecutado en batch,
fuera del loop de órdenes.

### 3.1 Parámetros iniciales candidatos

- **Número de caminos:** 10.000.
- **Horizonte:** 252 días hábiles.
- **Retorno esperado ($\mu$) y volatilidad ($\sigma$):** anualizados,
  convertidos a diarios antes de cada paso.
- **Distribución de retornos diarios:** normal como punto de partida.
- **Semilla aleatoria (`mc_seed`):** fija y registrada por corrida para
  reproducibilidad bit-a-bit.

Los parámetros serán configurables y validables empíricamente antes de
convertirse en valores operativos por defecto.

### 3.2 Salidas obligatorias por corrida

- Media y mediana del valor final de cartera.
- Percentiles P5, P50 y P95.
- Probabilidad de que el valor final quede por debajo del capital inicial.
- `mc_run_id`, `mc_seed`, `mc_paths`, `mc_horizon_days` y snapshot de datos
  de origen.

### 3.3 Consumidores de la salida

- Reporte de riesgo de Portfolio.
- Dimensionamiento de posiciones en `RebalanceService`.
- Trazabilidad en `TradeTracker` (persiste referencias, no ejecuta).

La simulación **no genera señales** ni participa en la decisión de
ejecución de órdenes.

## 4. Supuestos y limitaciones

La simulación hereda el principio *garbage in, garbage out*: la calidad de
la distribución proyectada depende directamente de la calibración de
$\mu$ y $\sigma$.

### 4.1 Supuestos aceptados explícitamente

- Retornos diarios siguen una distribución normal.
- $\mu$ y $\sigma$ son estacionarios durante el horizonte de 252 días.
- Los activos se mueven de forma independiente en el camino Monte Carlo
  inicial; la correlación se incorpora vía covarianza en el rebalanceo
  (ADR-0064), no en el camino MC.

### 4.2 Limitación conocida

Los retornos reales de criptoactivos presentan **colas gordas** y
**clustering de volatilidad**; la distribución normal subestima la
probabilidad de eventos extremos.

Extensiones con t-distribuciones, cópulas o simulaciones históricas quedan
**fuera del alcance** de esta decisión y se reservan para un ADR futuro.

### 4.3 Regla de rechazo

Si $\mu$ o $\sigma$ no provienen de un snapshot de datos Gold con
provenance verificable, la corrida Monte Carlo **no se publica** como
artefacto válido.

## 5. Trazabilidad

`TradeTracker` persistirá los siguientes campos asociados a la corrida que
originó el dimensionamiento de cada señal:

- `mc_run_id`
- `mc_seed`
- `mc_paths`
- `mc_horizon_days`
- Percentiles P5 / P50 / P95
- Probabilidad de pérdida bajo capital inicial

`TradeTracker` **no ejecuta** la simulación ni importa código de Portfolio;
solo persiste las referencias recibidas desde la señal original.

## 6. Invariantes arquitectónicas

1. Monte Carlo no se ejecuta dentro del loop de órdenes.
2. Monte Carlo no genera señales de trading; solo dimensiona riesgo.
3. La misma semilla + los mismos datos + los mismos parámetros producen
   los mismos percentiles (determinismo bit-a-bit).
4. Toda corrida publicada tiene provenance verificable ($\mu$, $\sigma$,
   snapshot Iceberg, semilla, versión del simulador).
5. Monte Carlo no sustituye `RiskManager` ni autoriza ejecución.
6. Portfolio conserva el ownership del cálculo; Research no lo ejecuta en
   producción.

## 7. Consecuencias

### Positivas

- Cuantifica el riesgo de cola (pérdida extrema, probabilidad de ruina)
  que $R^2$ y covarianza no capturan.
- Dimensionamiento de posiciones basado en distribución, no solo en
  desviación estándar.
- Auditoría posterior de decisiones: cada señal queda ligada a su corrida.
- Reproducibilidad completa para validación regulatoria o post-mortem.

### Costos y riesgos aceptados

- La cadena completa (R² → covarianza → Monte Carlo) hereda cualquier error
  de calibración de los inputs.
- La asunción de normalidad subestima colas gordas; debe declararse
  explícitamente en cada reporte.
- Coste computacional de ejecución batch (10k caminos × 252 pasos × N
  activos).
- Necesidad de mantener calibración de $\mu$ y $\sigma$ actualizada.

### No objetivos

- Ejecutar Monte Carlo dentro del loop de órdenes.
- Usar Monte Carlo como generador de señales.
- Implementar distribuciones no normales (t, cópulas) en esta fase.
- Crear un Model Registry para simulaciones Monte Carlo.
- Sustituir `RiskManager` o los controles de ejecución existentes.

## 8. Implementación incremental

**Fase A — Diseño del motor**

- Definir contrato `MonteCarloEngine` (entrada/salida, seed).
- Tests de reproducibilidad bit-a-bit.

**Fase B — Implementación en Portfolio**

- Motor con 10.000 caminos, 252 días, semilla fija.
- Cálculo de P5, P50, P95 y probabilidad bajo capital inicial.
- Integración con `RebalanceService` para dimensionamiento.

**Fase C — Integración con reportes y trazabilidad**

- Publicación de artefactos vía `metrics_report.py`.
- `TradeRecord` persiste `mc_run_id` y percentiles.
- Auditoría de operaciones históricas.

**Fase D — Validación en PAPER**

- Medir estabilidad, desviación y comportamiento del dimensionamiento.
- Documentar resultados empíricos antes de LIVE.

**Fase E — LIVE**

- Requiere gate humano independiente.
- No se autoriza automáticamente por la aceptación de este ADR.

Cada fase tendrá criterios de aceptación y evidencia en
`docs/plans/tracking.yaml`.

## 9. Referencias

- ADR-0064: Estimación de riesgo de cartera mediante covarianza y
  validación cuantitativa de modelos.
- ADR-0006: Portfolio es el único dueño del estado de posiciones.
- ADR-0008: Contrato de capas de Portfolio.
- ADR-0011: Delegación del rebalanceo.
- ADR-0016: LiveExecutor real y controles LIVE.
- ADR-0024: Dirección arquitectónica de Market Data, Trading y Portfolio.
- ADR-0030: Estado de capital de Portfolio.
- `docs/PLAN-Maestro-Ingenieria.md`
- `docs/plans/tracking.yaml`
- `packages/portfolio/services/rebalance_service.py`
- `packages/trading/analytics/trade_tracker.py`

**Decisión humana pendiente:** aprobar, modificar o rechazar los parámetros
iniciales (10k caminos, 252 días, normal, semilla fija) y la política de
trazabilidad.

**Estado de implementación:** no implementado por efecto de esta propuesta
documental.
