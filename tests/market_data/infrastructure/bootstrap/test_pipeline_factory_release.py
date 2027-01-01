"""Tests de ConcretePipelineFactory.release() — cierre de adaptadores.

Sin infraestructura: los adaptadores son fakes. `release()` debe cerrar
todo lo registrado, ser idempotente y no propagar fallos de cierre.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest
from market_data.infrastructure.bootstrap.pipeline_factory import (
    ConcretePipelineFactory,
)
from market_data.infrastructure.kafka.producer import KafkaProducerAdapter


class _FakeAdapter:
    def __init__(self, error: BaseException | None = None) -> None:
        self.close_calls = 0
        self._error = error

    async def close(self) -> None:
        self.close_calls += 1
        if self._error is not None:
            raise self._error


def _factory() -> ConcretePipelineFactory:
    factory = object.__new__(ConcretePipelineFactory)
    factory._owned = []
    return factory


async def test_release_closes_every_owned_adapter() -> None:
    first, second = _FakeAdapter(), _FakeAdapter()
    factory = _factory()
    factory._owned = [first, second]

    await factory.release()

    assert (first.close_calls, second.close_calls) == (1, 1)
    assert factory._owned == []


async def test_release_is_idempotent() -> None:
    adapter = _FakeAdapter()
    factory = _factory()
    factory._owned = [adapter]

    await factory.release()
    await factory.release()

    assert adapter.close_calls == 1


async def test_release_isolates_a_failing_adapter() -> None:
    broken = _FakeAdapter(error=RuntimeError("session already closed"))
    healthy = _FakeAdapter()
    factory = _factory()
    factory._owned = [broken, healthy]

    await factory.release()

    assert (broken.close_calls, healthy.close_calls) == (1, 1)
    assert factory._owned == []


def test_own_registers_the_adapter() -> None:
    adapter = _FakeAdapter()
    factory = _factory()

    assert factory._own(adapter) is adapter
    assert factory._owned == [adapter]


async def test_kafka_publisher_producer_is_owned_and_released(monkeypatch: pytest.MonkeyPatch) -> None:
    producer = _FakeAdapter()
    monkeypatch.setattr(KafkaProducerAdapter, "from_env", classmethod(lambda cls: producer))
    factory = _factory()
    factory._cfg = SimpleNamespace(integrations=SimpleNamespace(kafka=SimpleNamespace(enabled=True)))

    publisher = factory._build_kafka_publisher()

    assert publisher is not None
    assert factory._owned == [producer]

    await factory.release()

    assert producer.close_calls == 1


def test_resolve_adapter_kwargs_maps_ccxt_credentials() -> None:
    request = SimpleNamespace(
        exchange="kucoin",
        market_type="spot",
        resilience=None,
        credentials={"apiKey": "k", "secret": "s", "password": "p", "enableRateLimit": False},
    )

    cfg = _factory()._resolve_adapter_kwargs(request)["config"]

    assert cfg.api_key.get_secret_value() == "k"
    assert cfg.api_secret.get_secret_value() == "s"
    assert cfg.api_password.get_secret_value() == "p"
    assert cfg.enableRateLimit is False
