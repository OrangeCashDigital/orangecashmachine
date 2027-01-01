---
name: ocm-execution
description: Review checklist for order execution in OrangeCashMachine. Use when changing or auditing executors, OMS, order state, fills, position tracking, risk limits, reconciliation or exchange order calls (Bybit, KuCoin, CCXT), even if the task only says "bug in positions". Do NOT use for market data ingestion, research or docs-only edits.
compatibility: Use after ocm-context-bootstrap. Procedure only, no network access.
metadata:
  version: "0.1.0"
---

# ocm-execution

Procedure only, never authority. AGENTS.md, ADRs, contracts and tests win over this file.
On conflict with an accepted ADR, report it and do not resolve it.

## Before starting

1. Load `ocm-context-bootstrap` and build the Context Pack.
2. Locate the code with `rg`. Do not assume paths or class names.
3. Check `docs/plans/tracking.yaml`: a known finding is REVALIDATED, not new.

## Checklist

Mark each item PASS, FAIL, NOT APPLICABLE or INSUFFICIENT EVIDENCE, with file and line.

### Order state
- Allowed transitions are explicit; any other is rejected and logged.
- Terminal states never change.
- A fill arriving while a cancel is pending is applied, never dropped.
- Partial fills accumulate; remaining quantity agrees with the exchange.

### Idempotency
- Client order id is generated and persisted BEFORE submitting.
- A retry reuses the same client order id.
- A timeout means UNKNOWN: query the exchange before any resubmit.
- A duplicated fill event does not count twice.
- Client id length and charset match current official docs (Bybit orderLinkId, KuCoin clientOid, CCXT clientOrderId).

### Positions and risk
- One source of truth for position state; other views derive from it.
- Open-position counters change on fill, close, cancel and reject.
- Risk checks run before submit and include orders in flight.
- A stub or dry-run executor never reports success in live mode.

### Recovery
- On start and reconnect, orders, fills and positions are reconciled before new orders.
- An unexplained mismatch blocks new orders.

## Safety

- Never run `uv run live`. Never send real or testnet orders.
- Never read `.env` or print secrets.

## Tests

Each fixed FAIL needs a test that fails without the fix. Cover at least:
cancel/fill race, duplicated fill, submit timeout, restart with an open order.
Run the gate defined in AGENTS.md and paste its literal output.
