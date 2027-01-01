# ADR-0065: Feed de saldo casi en tiempo real vía WebSocket sobre Kafka

**Estado:** Propuesto
**Fecha:** 2026-12-30
**Complementa:** ADR-0030

## Contexto
ADR-0030 dejó el saldo como dato con ciclo de vida, TTL, validación de
frescura y reconciliación REST obligatoria. El polling REST cumple, pero
introduce latencia y consume cuota de API. Los exchanges ofrecen canales
privados de wallet por WebSocket que empujan cambios de saldo en tiempo real.

## Decisión
Se añade un feed incremental vía WebSocket que alimenta la caché de saldo
existente (ADR-0030), usando Kafka como bus neutral. La reconciliación REST
periódica **se mantiene** como verdad autoritativa y respaldo ante pérdida
de eventos o desconexión del WS.

## Arquitectura
exchange → [Adaptador WS] → Kafka (topic `ocm.account.balance`) →
[Consumidor de caché] → BalancePort → RiskManager / Portfolio
                         ↑
              [Reconciliación REST periódica] (respaldo)

## Consecuencias
- **Positivas:** menor latencia, menos presión sobre rate limits, base para
  observabilidad en tiempo real.
- **Negativas:** nueva complejidad operativa (reconexión, autenticación WS,
  idempotencia del consumidor).
- **Mitigaciones:** el TTL de la caché y el job de reconciliación siguen
  activos; si el WS falla, el sistema sigue operando con datos REST.

## Riesgos
| Riesgo | Mitigación |
|---|---|
| Pérdida de eventos WS | Reconciliación REST periódica + TTL de caché |
| Desconexión prolongada | Fail-closed si la caché supera el umbral de frescura (#434) |
| Reentrega de eventos | Consumidor idempotente por `event_id` |

## Referencias
- ADR-0030
- #430 (adaptador WS)
- #432 (consumidor Kafka)
- #433 (reconciliación REST)
- #434 (frescura / fail-closed)
- #431 (integración + este ADR)
