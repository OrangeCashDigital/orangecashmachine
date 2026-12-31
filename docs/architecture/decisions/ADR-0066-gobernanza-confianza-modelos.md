# ADR-0066: Condicionar la operación de modelos a evidencia verificable

- Estado: Propuesto
- Fecha: 2026-12-31

## Contexto

Calibrar, ejecutar sin errores o tener un backtest rentable no demuestra
que un modelo sea confiable. Los modelos, estrategias, datasets y
consumidores de señales de OCM aún no están inventariados.

## Alternativas evaluadas

1. Confiar en las pruebas y backtests actuales: no define cuándo se
   pierde la confianza.
2. Incluir la gobernanza en RiskManager: mezcla confianza en el modelo
   con límites financieros.
3. Incluirla en trading: acopla la evaluación al consumidor de señales.
4. Capacidad separada, accedida por puertos. Es la elegida; su ubicación
   se decide tras la auditoría.

## Decisión

La confianza es condicional y revocable. Aplica a todo modelo o
estrategia cuya señal pueda originar órdenes.

### Definiciones

Modelo: estima o predice. Estrategia: reglas que producen decisiones,
usen o no modelos. Señal: su resultado. Configuración y dataset se
versionan aparte.

### Evidencia

- Verificación: invariantes, casos límite, datos inválidos, estabilidad
  numérica y reproducibilidad.
- Validación: separación temporal, sin look-ahead ni fuga de datos,
  benchmarks, costes, sensibilidad y regímenes.
- Monitoreo: calidad de datos, entradas y salidas, rendimiento y
  contexto de mercado.

Los criterios y umbrales se fijan por modelo antes de evaluar. La
exigencia crece con su criticidad (impacto y exposición que controla).

### Expediente

Debe permitir reconstruir qué versión produjo cada señal: código,
configuración, datos, entorno, resultados, alcance, limitaciones,
aprobador y caducidad.

### Estados y transiciones

- pending: sin evidencia suficiente.
- verified: implementación comprobada, sin validación de uso.
- validated: aprobado para su alcance declarado.
- validated_with_restrictions: aprobado con condiciones automatizables.
- degraded: deterioro que requiere intervención.
- suspended: uso prohibido.

Aprobar y rehabilitar requiere decisión humana. Degradar o suspender
puede ser automático. Un cambio material o la caducidad devuelven el
modelo a pending. Salir de degraded o suspended exige nueva evidencia.
Cada transición queda registrada con motivo, autor y fecha. El estado
tiene una única fuente de verdad.

### Política de órdenes

- Solo validated y validated_with_restrictions (con sus condiciones
  cumplidas) pueden abrir o aumentar exposición.
- Se evalúa la exposición resultante, no el lado de la orden, contando
  posiciones y órdenes abiertas.
- En una inversión de posición, la parte que abre requiere autorización.
- Reducir o cerrar siempre está permitido.
- Sin expediente consultable o vigente no se abre exposición.
- Cada decisión registra resultado, motivo, modelo, versión y estado.
- RiskManager conserva los límites financieros.

## Justificación técnica

Separar evidencia, autorización y riesgo permite probar cada parte y
evita que un modelo se declare confiable por sus propios resultados.

## Consecuencias

- Señales trazables y degradación detectable.
- Más trabajo por modelo; la evidencia debe ser ejecutable.
- Pendiente: ubicación, puertos, umbrales y formato del expediente.

Implementación, en orden:

0. Inventario.
1. Verificación.
2. Validación.
3. Registro, estados y política.
4. Monitoreo en sombra, sin bloquear.
5. Bloqueo en paper, con pruebas de recuperación; después en live.

## Referencias

- Computations in Finance, "When Should You Trust a Model?" (Ep. 5).
- SR 26-2 (2026), sustituye a SR 11-7. Referencia conceptual.
- NIST AI RMF 1.0 (existe un borrador 2.0 de diciembre de 2026).
