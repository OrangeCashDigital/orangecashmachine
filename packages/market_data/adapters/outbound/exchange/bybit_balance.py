"""Parser del wallet-balance UNIFIED de Bybit (ADR-0030)."""

from __future__ import annotations

import math
from typing import Any

from shared.contracts.boundaries import BalanceSnapshot


def parse_unified_balance(raw: dict[str, Any], read_at_ms: int) -> BalanceSnapshot:
    """Campos de cuenta en USD. Fail-closed: ausente, vacío o no finito lanza ValueError."""
    try:
        account = raw["info"]["result"]["list"][0]
        if account["accountType"] != "UNIFIED":
            raise ValueError(f"accountType inesperado: {account['accountType']}")
        keys = ("totalWalletBalance", "totalAvailableBalance", "totalInitialMargin", "totalPerpUPL")
        total, available, locked, upl = (float(account[k]) for k in keys)
    except (KeyError, IndexError, TypeError) as exc:
        raise ValueError(f"wallet-balance incompleto: {exc!r}") from exc
    if not all(map(math.isfinite, (total, available, locked, upl))):
        raise ValueError("wallet-balance con valores no finitos")
    return BalanceSnapshot("USD", total, available, locked, upl, read_at_ms, "bybit")
