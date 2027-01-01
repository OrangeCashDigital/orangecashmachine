---
adr: 0064
title: "Estimación de riesgo de cartera mediante covarianza y validación cuantitativa de modelos"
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
supersedes: []
superseded_by: []
related_adrs:
  - ADR-0006
  - ADR-0008
  - ADR-0011
  - ADR-0016
  - ADR-0017
  - ADR-0024
  - ADR-0027
  - ADR-0030
  - ADR-0065
implementation_status: not_implemented
tracking_ref: docs/plans/tracking.yaml#adr-0064
---

# ADR-0064: Estimación de riesgo de cartera mediante covarianza y validación cuantitativa de modelos

- **Estado:** Propuesto — pendiente de aceptación humana
- **Fecha:** 2026-12-30
- **Bounded contexts afectados:** `portfolio`, `market_data`, `trading`, `apps/research`

## 1. Contexto

OrangeCashMachine necesita evolucionar desde una asignación de capital basada principalmente en objetivos individuales hacia una gestión del riesgo que considere las relaciones estadísticas entre los activos de una cartera.

Distribuir capital entre distintos activos no garantiza diversificación económica. Dos activos pueden tener exposiciones diferentes y, simultáneamente, presentar movimientos altamente correlacionados.

La covarianza permite estimar cómo varían conjuntamente los retornos de los activos y constituye una herramienta para cuantificar el riesgo agregado de una cartera.

OCM dispone de una arquitectura Medallion (Bronze → Silver → Gold), con Gold almacenado en Apache Iceberg, un bounded context independiente de Portfolio y una aplicación Research orientada al análisis histórico.

Se propone utilizar estos componentes para establecer un flujo reproducible de investigación, validación y estimación del riesgo de cartera.

### 1.1 Problemas que se pretenden resolver

1. El rebalanceo no debe considerar únicamente desviaciones respecto a los pesos objetivo.
2. La exposición agregada debe considerar la covarianza entre los activos.
3. Los modelos cuantitativos deben validarse con datos históricos reproducibles.
4. La investigación estadística no debe introducir dependencias ni latencia en el motor de ejecución LIVE.
5. Las decisiones de promoción deben contar con evidencia identificable y versionada.
6. Las operaciones deben poder relacionarse con la versión del modelo y los datos que originaron sus señales.

### 1.2 Autoridad arquitectónica existente

Esta decisión extiende las responsabilidades ya establecidas:

- **ADR-0006:** Portfolio es el único dueño del estado de posiciones.
- **ADR-0008:** Portfolio mantiene una arquitectura por capas y dependencias controladas.
- **ADR-0011:** Portfolio es responsable del rebalanceo y Trading consume su contrato mediante un puerto.
- **ADR-0024:** Portfolio permanece como bounded context embebido.

No se crea un nuevo bounded context ni se modifica la autoridad sobre el estado de posiciones.

## 2. Alternativas evaluadas

### Alternativa A — Calcular covarianza dentro de Trading

**Ventajas:**

- Acceso directo a las decisiones de ejecución.
- Integración aparentemente sencilla con `RiskManager`.

**Costos y riesgos:**

- Introduce responsabilidades estadísticas en el motor de ejecución.
- Acopla gestión de cartera con ejecución de órdenes.
- Incrementa la complejidad del camino crítico LIVE.
- Debilita la separación entre Portfolio y Trading.

**Rechazada.**

### Alternativa B — Calcular covarianza exclusivamente en Research

**Ventajas:**

- Aprovecha los notebooks y herramientas estadísticas.
- Permite experimentación rápida.
- Mantiene el motor de ejecución independiente.

**Costos y riesgos:**

- Portfolio dependería de resultados externos sin controlar su cálculo.
- El rebalanceo podría consumir matrices desactualizadas.
- La investigación terminaría siendo propietaria de una responsabilidad de dominio de Portfolio.

**Rechazada como arquitectura definitiva.**

### Alternativa C — Separación Research / Portfolio / Trading

**Ventajas:**

- Research investiga y valida modelos.
- Portfolio estima el riesgo agregado y calcula propuestas de rebalanceo.
- Trading conserva la ejecución y los controles operativos.
- Las tres responsabilidades tienen contratos independientes.

**Costos y riesgos:**

- Requiere definir contratos explícitos para datos de retornos y provenance.
- Requiere versionar los resultados de investigación.
- Necesita controles de calidad y disponibilidad de los datos históricos.

**Alternativa recomendada.**

## 3. Decisión propuesta

Se establece una arquitectura de tres responsabilidades.

### 3.1 Market Data — Fuente de datos históricos

Market Data conserva la responsabilidad sobre adquisición, normalización, calidad y almacenamiento de datos de mercado.

Los retornos históricos utilizados para estimar covarianza procederán de datasets Gold en Iceberg.

**Condiciones:**

- Datos identificados por exchange, activo, mercado y timeframe.
- Timestamps normalizados a UTC.
- Retornos calculados sobre precios comparables y correctamente alineados.
- Provenance del dataset conservada.
- Identificación del snapshot Iceberg utilizado.
- Rechazo de datasets incompletos o inconsistentes según los criterios de calidad establecidos.

Portfolio no importará directamente implementaciones internas de Market Data.

El acceso a los datos se realizará mediante un contrato explícito y una dependencia inyectada en el Composition Root correspondiente.

### 3.2 Research — Investigación y validación estadística

`apps/research` será responsable de:

- Selección de activos y factores.
- Investigación de relaciones entre activos.
- Regresiones estadísticas.
- Cálculo de $R^2$ y $R^2$ ajustado.
- Validación fuera de muestra.
- Evaluación walk-forward.
- Detección de sobreajuste.
- Comparación con benchmarks.
- Generación de artefactos de investigación versionados.

$R^2$ y $R^2$ ajustado se consideran métricas de diagnóstico de modelos de regresión.

No se interpretarán como demostración de rentabilidad, capacidad predictiva ni diversificación efectiva.

Los resultados de Research serán reproducibles y deberán identificar:

- Identificador del experimento.
- Versión del modelo.
- Commit de código.
- Universo de activos.
- Factores utilizados.
- Periodo de entrenamiento.
- Periodo de validación.
- Snapshot de datos de origen.
- Métricas de entrenamiento y validación.
- Fecha de generación.
- Resultado de aceptación o rechazo.

Los artefactos serán inmutables una vez publicados como evidencia de validación.

No se introduce un nuevo sistema de Model Registry sin una decisión adicional.

### 3.3 Portfolio — Estimación del riesgo agregado

Portfolio será responsable del cálculo de la matriz de covarianza y de su aplicación al análisis de riesgo de cartera.

El cálculo será una responsabilidad de dominio/aplicación de Portfolio, sin depender de notebooks, Research ni infraestructura de trading.

Se utilizará la matriz:

$$
\Sigma =
\begin{bmatrix}
\sigma_{11} & \sigma_{12} & \cdots & \sigma_{1n} \\
\sigma_{21} & \sigma_{22} & \cdots & \sigma_{2n} \\
\vdots & \vdots & \ddots & \vdots \\
\sigma_{n1} & \sigma_{n2} & \cdots & \sigma_{nn}
\end{bmatrix}
$$

Donde:

- La diagonal representa la varianza de cada activo.
- Los elementos externos a la diagonal representan la covarianza entre pares de activos.

La varianza agregada de la cartera se calculará mediante:

$$
\sigma_p^2 = w^T \Sigma w
$$

Donde:

- $w$ representa los pesos firmados de exposición de los activos respecto al NAV.
- $\Sigma$ representa la matriz de covarianza estimada.
- $\sigma_p^2$ representa la varianza de los retornos de la cartera.

La volatilidad estimada será:

$$
\sigma_p = \sqrt{w^T \Sigma w}
$$

Portfolio utilizará esta información para evaluar el riesgo agregado y mejorar las propuestas de rebalanceo.

La covarianza no autoriza por sí misma la ejecución de órdenes ni sustituye los controles de `RiskManager`.

## 4. Política inicial de estimación

### 4.1 Frecuencia y ventana histórica

Se establece como configuración inicial candidata:

- Frecuencia: retornos diarios.
- Zona horaria: UTC.
- Ventana objetivo: 365 retornos diarios válidos.
- Mínimo inicial: 252 observaciones comunes entre los activos.
- Estimación: ventana móvil.
- Reestimación: ante actualización de datos o solicitud de evaluación del rebalanceo.

La ventana de 365 observaciones corresponde a la naturaleza continua del mercado de criptomonedas. No se interpretará como 365 sesiones bursátiles.

Los parámetros serán configurables y deberán validarse mediante investigación empírica antes de convertirse en valores operativos definitivos.

### 4.2 Alineación de retornos

Todos los activos deberán compartir timestamps válidos para la estimación de una matriz común.

No se permitirá:

- Mezclar retornos de distintos intervalos temporales.
- Sustituir datos ausentes por cero silenciosamente.
- Utilizar precios futuros respecto al momento de decisión.
- Mezclar cotizaciones incompatibles sin normalización.
- Construir matrices con observaciones temporalmente desalineadas.

Se priorizará un conjunto común de observaciones válidas para evitar inconsistencias entre las covarianzas de distintos pares.

### 4.3 Calidad matemática

La matriz deberá satisfacer:

- Dimensiones consistentes con el universo de activos.
- Simetría dentro de la tolerancia numérica definida.
- Diagonal no negativa.
- Valores finitos.
- Semidefinida positiva dentro de tolerancias numéricas.
- Ausencia de activos sin observaciones suficientes.

Si la matriz no satisface los invariantes, el cálculo deberá rechazarse.

No se permitirá sustituir una matriz inválida por una matriz artificialmente saludable.

### 4.4 Estimadores

La covarianza muestral será el estimador de referencia inicial.

Los estimadores de contracción (shrinkage, por ejemplo Ledoit-Wolf) podrán investigarse como alternativas.

No se adoptará un estimador alternativo como predeterminado sin comparación reproducible y evidencia de estabilidad.

## 5. Validación cuantitativa y promoción

Se establecen dos controles independientes.

### 5.1 Validación de Research

Un modelo candidato deberá contar con:

- Ajuste dentro de muestra.
- Evaluación fuera de muestra.
- Validación walk-forward.
- Comparación con benchmark.
- Análisis de estabilidad.
- Control de sobreajuste.
- Provenance completa.

$R^2$ ajustado será una métrica complementaria cuando exista una regresión de factores.

No se establecerá un umbral universal arbitrario. Los umbrales deberán justificarse con evidencia empírica, quedar documentados y recibir aprobación humana antes de convertirse en gates normativos.

### 5.2 Validación de Portfolio

Antes de utilizar una estimación en un rebalanceo deberán verificarse:

- Calidad y disponibilidad de los retornos.
- Identidad del snapshot de datos.
- Universo de activos.
- Consistencia de los pesos.
- Validez matemática de la matriz.
- Antigüedad de la estimación.
- Identidad del estimador.

Una matriz inválida o no verificable no podrá autorizar un rebalanceo basado en esa estimación.

### 5.3 Promoción a PAPER y LIVE

La promoción a PAPER requerirá evidencia de Research y validación satisfactoria de los insumos de Portfolio.

LIVE seguirá sometido a todos los controles existentes de ejecución, riesgo, capital, provenance y producción.

El $R^2$ ajustado no será por sí solo una autorización ni un bloqueo universal de LIVE.

Cuando un modelo de regresión tenga un umbral de aceptación aprobado, su incumplimiento deberá impedir la promoción de ese modelo concreto.

La promoción a LIVE seguirá requiriendo las decisiones y gates humanos establecidos en los ADR existentes, especialmente ADR-0016.

## 6. Trazabilidad de señales y operaciones

Cada señal originada por un modelo validado deberá poder relacionarse con su evidencia de investigación.

La trazabilidad deberá contemplar:

- `research_run_id`
- `model_version`
- `artifact_id`
- `data_snapshot_id`
- Identificador del experimento.
- Métricas de validación relevantes.

`TradeTracker` podrá persistir referencias y metadatos de validación recibidos desde la señal original.

No calculará $R^2$ ni ejecutará regresiones.

No introducirá dependencias de `apps/research`.

La ampliación de los contratos de señal y `TradeRecord` deberá respetar los contratos de dominio y schemas existentes.

## 7. Separación de responsabilidades

| Componente    | Responsabilidad                                       |
| ------------- | ----------------------------------------------------- |
| Market Data   | Datos históricos y calidad                            |
| Iceberg Gold  | Persistencia y snapshots                              |
| Research      | Regresiones y validación de modelos                   |
| Portfolio     | Covarianza, riesgo agregado y rebalanceo              |
| Trading       | Riesgo operativo y ejecución                          |
| TradeTracker  | Trazabilidad de operaciones                           |

`metrics_report.py` queda fuera del alcance de esta decisión: continúa siendo un informe de salud y gobernanza de ingeniería.

Los artefactos cuantitativos tendrán un mecanismo de versionado independiente.

## 8. Invariantes arquitectónicas

1. Portfolio conserva el ownership exclusivo del estado de posiciones.
2. Research no modifica el estado financiero de Portfolio.
3. Trading no importa implementaciones internas de Portfolio ni Research.
4. Portfolio no importa notebooks ni módulos internos de Market Data.
5. El dominio no depende de Iceberg, Kafka, Redis, pandas ni Polars.
6. Los cálculos estadísticos son deterministas para los mismos datos, configuración y versión del estimador.
7. Toda matriz de covarianza utilizada deberá tener provenance verificable.
8. Una matriz inválida no puede producir una decisión de rebalanceo válida.
9. La investigación no se ejecuta dentro del camino crítico de LIVE.
10. La covarianza no sustituye los límites de riesgo ni la autorización de ejecución.

## 9. Consecuencias

### Positivas

- Rebalanceo con conocimiento de las relaciones entre activos.
- Mejor medición del riesgo agregado.
- Separación entre investigación y ejecución.
- Reproducibilidad de los experimentos.
- Auditoría posterior de señales y decisiones.
- Evolución independiente de estimadores estadísticos.

### Costos y riesgos aceptados

- Mayor exigencia de calidad y disponibilidad de datos Gold.
- Necesidad de mantener snapshots reproducibles.
- Riesgo de estimaciones inestables ante cambios de régimen.
- Coste computacional de reestimación.
- Necesidad de calibrar parámetros con evidencia real.

### No objetivos

- Crear un nuevo bounded context.
- Crear un microservicio de Portfolio.
- Sustituir `RiskManager`.
- Implementar optimización de cartera completa de manera automática.
- Introducir trading LIVE basado exclusivamente en regresiones.
- Crear un nuevo Model Registry en esta fase.
- Incorporar aprendizaje automático al motor de ejecución.

## 10. Implementación incremental

La aceptación de este ADR no autoriza automáticamente una implementación completa.

Se propone la siguiente secuencia:

**Fase A — Contratos y datos**

- Verificar disponibilidad y consistencia de Gold.
- Definir el contrato de lectura de retornos.
- Identificar snapshots Iceberg.
- Establecer pruebas de calidad y alineación.

**Fase B — Investigación**

- Implementar notebooks reproducibles.
- Evaluar $R^2$ y $R^2$ ajustado cuando corresponda.
- Realizar validación walk-forward.
- Comparar ventanas y estimadores.
- Publicar artefactos versionados.

**Fase C — Portfolio**

- Implementar el estimador de covarianza.
- Añadir pruebas matemáticas.
- Integrar el cálculo con `RebalanceService`.
- Validar escenarios con múltiples activos.

**Fase D — Trazabilidad**

- Asociar artefactos de Research a las señales.
- Registrar provenance de los modelos.
- Permitir auditoría de operaciones históricas.

**Fase E — PAPER**

- Habilitar evaluación en paper.
- Medir estabilidad, desviación y comportamiento del rebalanceo.
- Documentar resultados.

**Fase F — LIVE**

- Requiere gate humano independiente.
- Requiere cumplimiento de ADR-0016 y controles de producción.
- No se autoriza automáticamente por la aceptación de este ADR.

Cada fase tendrá criterios de aceptación y evidencia en `docs/plans/tracking.yaml`.

## 11. Referencias

- ADR-0006: Portfolio es el único dueño del estado de posiciones.
- ADR-0008: Contrato de capas de Portfolio.
- ADR-0011: Delegación del rebalanceo.
- ADR-0016: LiveExecutor real y controles LIVE.
- ADR-0017: Protocol Discovery Framework y provenance de schemas. No equivale a promoción de modelos cuantitativos.
- ADR-0024: Dirección arquitectónica de Market Data, Trading y Portfolio.
- ADR-0027: Recovery y source of truth.
- ADR-0030: Estado de capital de Portfolio.
- `docs/PLAN-Maestro-Ingenieria.md`
- `docs/plans/tracking.yaml`
- `packages/portfolio/services/rebalance_service.py`
- `packages/portfolio/bootstrap/composition_root.py`
- `apps/research/`
- `packages/trading/analytics/trade_tracker.py`
- `data_platform/` — almacenamiento Iceberg

**Decisión humana pendiente:** aprobar, modificar o rechazar la separación de responsabilidades, la política inicial de ventana histórica y los criterios de promoción cuantitativa.

**Estado de implementación:** no implementado por efecto de esta propuesta documental.

## Nota de extensión

Esta decisión se amplía con [ADR-0065](ADR-0065-monte-carlo-portfolio-risk.md), que añade simulación Monte Carlo en batch para cuantificar riesgo de cola en Portfolio sin intervenir el path de ejecución LIVE.
