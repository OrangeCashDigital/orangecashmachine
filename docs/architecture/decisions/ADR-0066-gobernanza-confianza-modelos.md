# ADR-0066: Gobernar la confianza de modelos y estrategias por evidencia

- Estado: Propuesto
- Fecha: 2026-12-31

## Contexto

Que un componente ejecute sin errores o tenga un backtest rentable no
demuestra que sea confiable. La pregunta es bajo qué condiciones se puede
confiar en las señales que produce, y la respuesta cambia con los datos,
el régimen de mercado y la implementación.

Una auditoría inicial (parcial, por búsqueda de texto) muestra que:

- "Strategy" designa cosas distintas: estrategias de trading
  (`EMACrossoverStrategy`, produce `Signal`) y de pipeline de datos
  (`BackfillStrategy`, `IncrementalStrategy`, `RepairStrategy`).
  `RebalanceService` produce además `RebalanceSignal`.
- La única estrategia de trading hallada es `EMACrossoverStrategy`:
  determinista, sin entrenamiento, con periodos por defecto 9 y 21. Se
  hallaron tests unitarios; no se ha identificado evidencia estadística.
- `TradingEngine` envía las señales, incluido el stop-loss, directamente
  a `OMS.submit()`.
- Existen el protocolo `RiskGate` y los esquemas y tópicos de señales
  aprobadas y rechazadas, pero la búsqueda no halló una implementación de
  `RiskGateConsumer`. No se puede asumir que ese flujo filtre órdenes.

## Alternativas evaluadas

1. **Confiar en las pruebas existentes.** Descartada: cubren la
   implementación, no la utilidad ni la degradación.
2. **Integrarla en `RiskManager`.** Descartada: mezcla la confianza en
   una señal con los límites financieros.
3. **Programar la política dentro de `trading.application`.** Descartada:
   la acopla al flujo de órdenes y dificulta probarla aislada.
4. **Capacidad independiente, consultada mediante un puerto.** Elegida.
   El punto de aplicación consulta la decisión; la política y la
   evidencia viven fuera.

## Decisión

La confianza en un componente que produce señales es condicional,
revocable y basada en evidencia evaluada de forma independiente del
propio componente.

### Alcance y taxonomía

- **Modelo:** estima, predice, clasifica o calcula.
- **Estrategia:** reglas que generan decisiones, con o sin modelos.
- **Configuración:** parámetros de una versión concreta.
- **Dataset:** datos de entrenamiento, calibración o evaluación.
- **Señal:** salida de una estrategia o modelo.

Se gobierna todo lo que origine señales capaces de abrir exposición. Las
estrategias de pipeline de datos quedan fuera; la calidad de sus datos se
usa como entrada del monitoreo.

### Criticidad

Se clasifica según impacto de un error, exposición que puede influir,
dependencia de datos, complejidad, detectabilidad y autonomía. Determina
la profundidad de las pruebas y la frecuencia de revalidación. Los
umbrales se fijan antes de evaluar los resultados.

### Responsabilidades

- **Verificación:** invariantes, datos vacíos, extremos o corruptos,
  estabilidad numérica, reproducibilidad y contraste con soluciones
  independientes.
- **Validación:** separación temporal, control de look-ahead, fugas y
  sesgo de supervivencia, costes, slippage y financiación, sensibilidad,
  benchmarks predefinidos, regímenes e incertidumbre.
- **Monitoreo:** calidad de datos, comportamiento del componente,
  rendimiento esperado frente a realizado y contexto de mercado.

Las reglas deterministas también se verifican y validan.

### Expediente

Identificador y versión inmutable; hash de código y configuración;
versiones de datasets, features y preprocesamiento; dependencias y
semillas; periodos, benchmarks y resultados; regímenes cubiertos;
limitaciones y restricciones; responsable y evaluador; fecha de
aprobación, vencimiento, condiciones de revalidación e historial.
De cada evidencia: agente, modelo, sesión y hashes de entrada y salida.

### Estados y transiciones

| Estado | Significado |
|---|---|
| `pending` | Sin evidencia suficiente |
| `verified` | Implementación comprobada, sin validar el uso |
| `validated` | Aprobado para su alcance declarado |
| `validated_with_restrictions` | Aprobado con condiciones automatizables |
| `degraded` | Deterioro que requiere intervención |
| `suspended` | Uso prohibido |

- `pending` pasa a `verified` al superar la verificación.
- Solo una persona puede aprobar desde `verified`.
- Degradar o suspender puede ser automático.
- Desde `degraded` o `suspended` se sale solo con nueva evidencia y
  decisión humana.
- Un cambio material o la caducidad devuelven a `pending`, pero nunca
  levantan una suspensión.
- Cada transición registra motivo, autor y fecha. El estado tiene una
  única fuente de verdad.

### Política de órdenes

- En live, solo `validated` y `validated_with_restrictions`, con sus
  condiciones cumplidas, pueden abrir o aumentar exposición.
- En paper también puede hacerlo `verified`, para generar evidencia.
- Se evalúa la exposición resultante, contando posiciones y órdenes
  abiertas, no el lado de la orden.
- En una inversión de posición, la parte que abre requiere autorización.
- Reducir o cerrar siempre está permitido por esta política, incluido el
  stop-loss.
- Si el estado o el expediente no se pueden consultar, o la validación
  caducó, no se abre exposición.
- Cada decisión registra resultado, motivo, componente, versión y estado.
- `RiskManager` conserva los límites financieros.

### Cambios materiales y vigencia

- Es material todo cambio de código, parámetros, símbolo, timeframe,
  fuente de datos o preprocesamiento.
- La validación vence a los 90 días como máximo.
- Suspender o caducar no cierra posiciones automáticamente: impide
  aumentarlas y genera una alerta para revisión humana.

### Evaluación con agentes y aprobación humana

- Los agentes pueden implementar, verificar, validar y proponer estados.
  Ningún agente aprueba, rehabilita ni activa el bloqueo.
- Quien verifica o valida usa una sesión distinta a la del autor y parte
  solo de artefactos persistidos, sin su conversación.
- La evidencia debe ser ejecutable y reproducible en CI; el juicio de un
  agente no la sustituye.
- Sesiones separadas reducen el sesgo, pero no equivalen a un revisor
  independiente: pueden compartir errores.
- La aprobación humana se registra por un medio al que los agentes no
  tengan acceso de escritura.
- Si el aprobador también es el autor, espera 7 días y se registra como
  autoaprobación.

### Relación con otros controles

- La gobernanza no depende de `RiskGate` ni exige implementarlo.
- Se suma a `RiskManager` y a la frescura de datos; abrir exposición
  requiere que todos lo permitan.
- Las señales de rebalanceo quedan sujetas a esta política si llegan a
  convertirse en órdenes.
- Un fallo de consulta se registra, cuenta en una métrica y alerta, y se
  distingue de un rechazo por política.

### Límites arquitectónicos

La política no vive en `RiskManager`, `PortfolioService` ni
`trading.application`. El punto de aplicación debe cubrir todos los
caminos que envían órdenes; `OMS.submit()` es el candidato actual. La
ubicación de la capacidad y el contrato del puerto se deciden en un ADR
posterior, tras completar la auditoría.

## Justificación técnica

Separar evidencia, autorización y riesgo financiero permite probar cada
parte y evita que un componente se declare confiable por sus propios
resultados. Aplicar la decisión en el envío de órdenes evita depender de
un flujo cuyo funcionamiento no está comprobado.

## Consecuencias

- A favor: señales trazables y degradación detectable.
- En contra: más trabajo por componente y riesgo de burocracia si la
  evidencia no es ejecutable.
- Pendiente: ubicación, puerto, formato del expediente, umbrales y
  criterio de materialidad.

Implementación, en orden:

0. Completar el inventario de componentes, datos, consumidores, caminos
   de órdenes y evidencia.
1. Verificación y reproducibilidad, empezando por
   `EMACrossoverStrategy` para probar el formato del expediente.
2. Validación independiente.
3. Expedientes, estados y política.
4. Monitoreo en sombra, sin bloquear.
5. Bloqueo en paper con pruebas de recuperación; después, en live.

El bloqueo no se activa antes de completar las fases 0 a 4.

## Referencias

- Computations in Finance, "When Should You Trust a Model?" (Ep. 5).
- SR 26-2 (17 de abril de 2026), sustituye a SR 11-7 y SR 21-8.
  Referencia conceptual dirigida a banca; no obliga a OCM.
- NIST AI RMF 1.0. El borrador SI RMF 2.0 (NIST SP 2400-101 ipd,
  9 de diciembre de 2026) aún no es definitivo.
- ADR-0031, ADR-0033 y ADR-0048, a revisar para reutilizar políticas,
  evidencia y controles existentes.
- `config/execution_registry.yaml`, ADR-0025 y ADR-0059, a revisar en la
  fase 0.
