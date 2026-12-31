"""
market_data/application/external_ingestion/normalizers/coinglass.py
===================================================================

Normalizador CoinGlass: raw → ExternalMetricEvent.

Métricas soportadas (v1)
------------------------
  funding_rate  — rows: {"symbol": "BTC-USDT-PERP", "fundingRate": 0.0001, ...}
  open_interest — rows: {"symbol": "BTC-USDT-PERP", "openInterest": 1234.5, ...}

Convenciones
------------
- Símbolo Coinglass "BTC-USDT-PERP" → "BTC/USDT" (par canónico OCM).
- fundingRate/OI → value como str.
- timestamp: el provider expone "updateTime"/"createdTime" en ms — el
  orquestador pasa la columna concreta via key; este normalizador usa
  "updateTime" por defecto. El normalizador es puro: deriva el
  timestamp del payload (no del reloj).

Fail-fast: una row sin symbol o sin el campo value lanza KeyError con
mensaje explícito — nunca produce eventos corruptos silenciosamente.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from decimal import Decimal, InvalidOperation
from typing import Any

from market_data.application.external_ingestion.normalizers.generic import (
    build_external_event,
    coerce_timestamp_ms,
)
from market_data.domain.events.external_events import ExternalMetricEvent

__all__ = ["normalize_coinglass"]


def _canonical_symbol(raw: str) -> str:
    """Convierte "BTC-USDT-PERP" → "BTC/USDT" (primeros dos segmentos)."""
    parts = raw.split("-")
    if len(parts) >= 2:
        return f"{parts[0]}/{parts[1]}"
    return raw


def _validated_rows(
    rows: Sequence[Mapping[str, object]],
    symbols: Sequence[str] | None,
) -> list[Mapping[str, object]]:
    """Valida cada row antes de filtrar: símbolo presente y no vacío."""
    for row in rows:
        if not isinstance(row, Mapping):
            raise TypeError(f"normalize_coinglass: cada row debe ser un Mapping (recibido {type(row).__name__})")
        if "symbol" not in row:
            raise KeyError("symbol")
        raw_symbol = row["symbol"]
        if not isinstance(raw_symbol, str) or not raw_symbol.strip():
            raise ValueError(f"normalize_coinglass: symbol inválido ({raw_symbol!r})")
    if not symbols:
        return list(rows)
    wanted = {_canonical_symbol(s) for s in symbols}
    return [r for r in rows if _canonical_symbol(str(r["symbol"])) in wanted]


def _validate_numeric_text(value: str, field: str) -> None:
    """Valida que un valor textual sea un número finito."""
    text = value.strip()
    if not text:
        raise ValueError(f"normalize_coinglass: {field} vacío")
    try:
        parsed = Decimal(text)
    except InvalidOperation as err:
        raise ValueError(f"normalize_coinglass: {field} no numérico ({value!r})") from err
    if not parsed.is_finite():
        raise ValueError(f"normalize_coinglass: {field} no finito ({value!r})")


def _require_metric_value(row: Mapping[str, object], field: str) -> object:
    """Fail-fast: el valor de la métrica debe existir y ser numérico finito."""
    if field not in row:
        raise KeyError(field)
    value = row[field]
    if value is None or isinstance(value, bool):
        raise TypeError(f"normalize_coinglass: {field} tipo inválido ({value!r})")
    if isinstance(value, (int, float)):
        if not math.isfinite(value):
            raise ValueError(f"normalize_coinglass: {field} no finito ({value!r})")
        return value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError(f"normalize_coinglass: {field} no finito ({value!r})")
        return value
    if isinstance(value, str):
        _validate_numeric_text(value, field)
        return value
    raise TypeError(f"normalize_coinglass: {field} tipo no soportado ({type(value).__name__})")


def normalize_coinglass(
    metric: str,
    payload: Sequence[Mapping[str, object]],
    symbols: Sequence[str] | None = None,
    fetched_at_ms: int = 0,
) -> list[ExternalMetricEvent]:
    """Mapea rows crudas de CoinGlass a eventos canónicos.

    `fetched_at_ms` (inyectado por el orquestador) no se usa aquí:
    CoinGlass expone su propio timestamp de mercado por fila
    (updateTime/createdTime), que es el que se propaga al evento.
    """
    if metric == "funding_rate":
        return _normalize_funding(payload, symbols)
    if metric == "open_interest":
        return _normalize_open_interest(payload, symbols)
    raise ValueError(f"normalize_coinglass: métrica '{metric}' no soportada. Soportadas: funding_rate, open_interest.")


def _normalize_funding(
    payload: Sequence[Mapping[str, object]],
    symbols: Sequence[str] | None,
) -> list[ExternalMetricEvent]:
    rows = _validated_rows(payload, symbols)

    def _ts(row: Mapping[str, object]) -> int:
        value = row.get("updateTime")
        if value is None:
            value = row["createdTime"]
        return coerce_timestamp_ms(value)

    events: list[ExternalMetricEvent] = []
    for row in rows:
        rate: Any = _require_metric_value(row, "fundingRate")
        events.append(
            build_external_event(
                source_id="coinglass",
                metric="funding_rate",
                timestamp_ms=_ts(row),
                value=rate,
                symbol=_canonical_symbol(str(row["symbol"])),
            )
        )
    return events


def _normalize_open_interest(
    payload: Sequence[Mapping[str, object]],
    symbols: Sequence[str] | None,
) -> list[ExternalMetricEvent]:
    rows = _validated_rows(payload, symbols)
    events: list[ExternalMetricEvent] = []
    for row in rows:
        ts = row.get("updateTime")
        if ts is None:
            ts = row["createdTime"]
        value: Any = _require_metric_value(row, "openInterest")
        events.append(
            build_external_event(
                source_id="coinglass",
                metric="open_interest",
                timestamp_ms=coerce_timestamp_ms(ts),
                value=value,
                symbol=_canonical_symbol(str(row["symbol"])),
            )
        )
    return events
