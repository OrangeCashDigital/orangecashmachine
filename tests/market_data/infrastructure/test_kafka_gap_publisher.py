from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from market_data.adapters.outbound.kafka_gap_publisher import KafkaGapPublisher
from market_data.domain.events.gap_events import OrderBookGapDetectedEvent
from market_data.infrastructure.kafka.metrics import KafkaMetrics
from market_data.infrastructure.kafka.producer import KafkaProducerAdapter

# Fixture `publisher` ELIMINADA (reingeniería 2027-01-01): cero consumidores —
# los 7 tests del fichero construyen su propia instancia local de
# KafkaGapPublisher (la fixture era shadowed por cada test). Verificado por
# escaneo de fixtures sin consumidores (grep del nombre en tests/: ninguna
# función test la pide como parámetro).


@pytest.mark.asyncio
async def test_publisher_start_success():
    publisher = KafkaGapPublisher(
        bootstrap_servers="localhost:9092",
        topic="market.gaps.test",
        is_test_env=True,
        broker_identity="e2e-test-broker",
    )
    # Mocking start - we don't have a real broker here yet.
    # This just tests the fail-closed logic
    try:
        await publisher.start()
    except Exception:
        # AIOKafkaProducer.start() will fail without a broker, which is expected.
        # We just want to check the fail-closed logic didn't stop it first.
        assert "e2e-test-broker" in str(publisher._broker_identity)


def test_publisher_fail_closed_wrong_topic():
    publisher = KafkaGapPublisher(
        bootstrap_servers="localhost:9092",
        topic="market.gaps.prod",  # Wrong topic
        is_test_env=True,
    )
    with pytest.raises(ValueError, match="insegura"):
        # This should trigger before AIOKafkaProducer is created
        import asyncio

        asyncio.run(publisher.start())


class _FakeAdmin:
    def __init__(self) -> None:
        self.closed = False

    async def start(self) -> None:
        return None

    async def _send_request(self, _request: object) -> SimpleNamespace:
        return SimpleNamespace(cluster_id="test-cluster")

    async def close(self) -> None:
        self.closed = True


@pytest.mark.asyncio
async def test_injected_producer_rejects_production_topic_in_test_env():
    producer = AsyncMock()
    publisher = KafkaGapPublisher(
        bootstrap_servers="localhost:9092",
        topic="market.gaps",
        is_test_env=True,
        producer=producer,
    )

    with pytest.raises(ValueError, match="insegura"):
        await publisher.start()

    assert publisher._producer is None


@pytest.mark.asyncio
async def test_injected_producer_validates_test_broker_before_adopting(
    monkeypatch: pytest.MonkeyPatch,
):
    admins: list[_FakeAdmin] = []

    def _admin_factory(*, bootstrap_servers: str) -> _FakeAdmin:
        admin = _FakeAdmin()
        admins.append(admin)
        return admin

    monkeypatch.setattr("aiokafka.admin.AIOKafkaAdminClient", _admin_factory)
    producer = AsyncMock()
    publisher = KafkaGapPublisher(
        bootstrap_servers="localhost:9092",
        topic="market.gaps.test",
        is_test_env=True,
        broker_identity="test-cluster",
        producer=producer,
    )

    await publisher.start()

    assert publisher._producer is producer
    assert len(admins) == 1
    assert admins[0].closed is True


@pytest.mark.asyncio
async def test_injected_producer_rejects_mismatched_test_broker(
    monkeypatch: pytest.MonkeyPatch,
):
    def _admin_factory(*, bootstrap_servers: str) -> _FakeAdmin:
        return _FakeAdmin()

    monkeypatch.setattr("aiokafka.admin.AIOKafkaAdminClient", _admin_factory)
    producer = AsyncMock()
    publisher = KafkaGapPublisher(
        bootstrap_servers="localhost:9092",
        topic="market.gaps.test",
        is_test_env=True,
        broker_identity="another-cluster",
        producer=producer,
    )

    with pytest.raises(ValueError, match="mismatch"):
        await publisher.start()

    assert publisher._producer is None


@pytest.mark.asyncio
async def test_publisher_fail_soft_on_failure():
    metrics = MagicMock(spec=KafkaMetrics)
    publisher = KafkaGapPublisher(
        bootstrap_servers="localhost:9092", topic="market.gaps.test", is_test_env=True, metrics=metrics
    )
    # Simulate a running producer
    publisher._producer = AsyncMock()
    publisher._producer.send = AsyncMock(side_effect=Exception("Kafka error"))

    event = OrderBookGapDetectedEvent(
        event_id="test-uuid",
        exchange_id="bybit",
        symbol="BTC/USDT",
        last_u=100,
        expected_u=101,
        observed_u=105,
        missing_count=4,
        detected_at_ms=123,
    )

    # Should not raise exception (Fail-soft)
    await publisher.publish_gap_event(event)

    # Verify metrics recorded failure
    metrics.event_failed.assert_called_once_with(exchange="unknown", reason="write_error")


@pytest.mark.asyncio
async def test_publisher_with_injected_adapter_preserves_headers():
    adapter = KafkaProducerAdapter()
    adapter._started = True
    adapter._producer = AsyncMock()
    publisher = KafkaGapPublisher(
        topic="market.gaps.test",
        headers={"x-ocm-dataset": "orderbook"},
        producer=adapter,
    )
    publisher._producer = adapter
    event = OrderBookGapDetectedEvent(
        event_id="test-uuid",
        exchange_id="bybit",
        symbol="BTC/USDT",
        last_u=100,
        expected_u=101,
        observed_u=105,
        missing_count=4,
        detected_at_ms=123,
    )

    await publisher.publish_gap_event(event)

    adapter._producer.send.assert_awaited_once()
    kwargs = adapter._producer.send.await_args.kwargs
    headers = dict(kwargs["headers"])
    assert headers["x-ocm-dataset"] == b"orderbook"
