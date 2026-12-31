"""Normalización de headers Kafka en un único límite compartido.

Acepta tanto mappings ``{str: str}`` como secuencias de pares
``[(str, str | bytes)]`` y produce la representación que espera
``aiokafka`` (lista de tuplas con valor bytes).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Optional, Union

HeaderScalar = Union[str, bytes]
HeaderEntry = tuple[str, HeaderScalar]
HeadersLike = Union[Mapping[str, HeaderScalar], Sequence[HeaderEntry]]


def normalize_headers(headers: Optional[HeadersLike]) -> list[tuple[str, bytes]]:
    """Convierte headers heterogéneos a ``list[tuple[str, bytes]]``."""
    if not headers:
        return []

    items = headers.items() if isinstance(headers, Mapping) else headers
    normalized: list[tuple[str, bytes]] = []
    for key, value in items:
        if not isinstance(key, str):
            raise TypeError(f"Kafka header key must be str, got {type(key).__name__}")
        if isinstance(value, str):
            normalized.append((key, value.encode("utf-8")))
        elif isinstance(value, bytes):
            normalized.append((key, value))
        else:
            raise TypeError(f"Kafka header value must be str or bytes, got {type(value).__name__}")
    return normalized


__all__ = ["HeaderEntry", "HeaderScalar", "HeadersLike", "normalize_headers"]
