# OCM Audit Findings — Arranque del Sistema — 2026-12-28

## F-STARTUP-01 — Ausencia de balance real al arrancar live

Severity: HIGH
Status: OPEN
Classification: REVALIDADO
Control: Architecture — Real Balance / Patrimonial (ARCH-004)
Source: `uv run python -m architecture_linter --root . --json`

Evidence:
- ARCH-004 FAIL: no existe `fetch_balance`/`get_balance`/BalancePort ni reconciliación patrimonial.
- RiskManager calcula sizing/drawdown contra `capital_usd` configurado.
- ADR-0030 acepta la solución y B-MD-009 la mantiene PENDIENTE.

Impact:
- Riesgo patrimonial en live: el balance real puede diferir del capital configurado.

Required human decision:
- D-STARTUP-01: implementar o diferir formalmente ADR-0030.

Recommended remediation:
- Implementar BalancePort, fuente real, reconciliador y gate de arranque live.

Verification required:
- ARCH-004 PASS.
- Tests de startup/restart y discrepancia material.
- CI correspondiente.

Traceability:
- Tracking: B-MD-009 PENDIENTE.
- ADR: ADR-0030 ACEPTADA.
- Implementation: PENDIENTE.
- Tests: PENDIENTE.
- CI: PENDIENTE.
- Evidence: `packages/trading/bootstrap/composition_root.py:473`, `packages/trading/risk/manager.py`, `packages/portfolio/bootstrap/composition_root.py`.
- Closure: OPEN.
