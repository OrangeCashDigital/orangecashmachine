from __future__ import annotations

import pytest

from shared.kafka.headers import normalize_headers


def test_normalize_headers_accepts_mapping() -> None:
    assert normalize_headers({"x-ocm-dataset": "orderbook"}) == [
        ("x-ocm-dataset", b"orderbook"),
    ]


def test_normalize_headers_accepts_sequence_of_pairs() -> None:
    assert normalize_headers([("x-ocm-dataset", b"orderbook"), ("reason", "test")]) == [
        ("x-ocm-dataset", b"orderbook"),
        ("reason", b"test"),
    ]


def test_normalize_headers_accepts_empty_values() -> None:
    assert normalize_headers(None) == []
    assert normalize_headers({}) == []
    assert normalize_headers([]) == []


def test_normalize_headers_rejects_invalid_types() -> None:
    with pytest.raises(TypeError, match="header key"):
        normalize_headers([(b"key", b"value")])  # type: ignore[list-item]
    with pytest.raises(TypeError, match="header value"):
        normalize_headers({"key": 123})  # type: ignore[dict-item]
