"""Tests KAFKA_REQUEST_TIMEOUT_MS — env var SSOT."""

from __future__ import annotations

import pytest
from market_data.infrastructure.kafka.consumer import KafkaConsumerAdapter
from market_data.infrastructure.kafka.producer import KafkaProducerAdapter


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    monkeypatch.delenv("KAFKA_REQUEST_TIMEOUT_MS", raising=False)


def test_producer_default():
    assert KafkaProducerAdapter()._request_timeout_ms == 30_000


def test_consumer_default():
    assert KafkaConsumerAdapter(topics=["t"], group_id="g")._request_timeout_ms == 30_000


def test_producer_env(monkeypatch):
    monkeypatch.setenv("KAFKA_REQUEST_TIMEOUT_MS", "5000")
    assert KafkaProducerAdapter()._request_timeout_ms == 5_000


def test_consumer_env(monkeypatch):
    monkeypatch.setenv("KAFKA_REQUEST_TIMEOUT_MS", "5000")
    assert KafkaConsumerAdapter(topics=["t"], group_id="g")._request_timeout_ms == 5_000


def test_explicit_beats_env(monkeypatch):
    monkeypatch.setenv("KAFKA_REQUEST_TIMEOUT_MS", "5000")
    assert KafkaConsumerAdapter(topics=["t"], group_id="g", request_timeout_ms=1000)._request_timeout_ms == 1_000
