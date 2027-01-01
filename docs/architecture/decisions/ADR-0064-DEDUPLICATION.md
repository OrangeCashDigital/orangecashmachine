# ADR: Exactly-Once Processing via Transport-Level Deduplication

## Status
ACCEPTED

## Context
Our financial settlement pipeline required idempotent processing to handle Kafka re-delivery of filled orders without duplicating position adjustments or P&L recording.

## Decision
We implemented a two-layer deduplication strategy:
1. **Transport Layer (Kafka Consumer)**: Uses a Redis `DedupeStore` with the key `order:dedupe:{event_id}` to prevent processing the same Kafka message multiple times.
2. **Domain Layer (TradeTracker)**: Implemented an SQLite-backed idempotency check in `TradeTracker.record_settlement` using the `event_id` as a `PRIMARY KEY`.

## Consequences
- **Positive**: Achieves exactly-once processing for financial settlements. Prevents duplicate position closures.
- **Negative/Risk**: 
    - **Memory/Persistence Coupling**: Relies on both Redis and SQLite to guarantee atomicity.
    - **Livelock Mitigation**: `TradeTracker` now returns the previously processed `TradeRecord` on duplicates, allowing the consumer to mark the event as processed in Redis even if the initial persistence attempt was successful but the marking failed.
    - **Residual Risk**: The in-memory sets in `TradeTracker` are volatile; we rely on SQLite hydration on restart to restore idempotency state.
