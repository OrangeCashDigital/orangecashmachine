import market_data.adapters.outbound.kafka_gap_publisher as gap_module
from market_data.infrastructure.bootstrap.composition_root import CompositionRoot

from ocm.config.schema import AppConfig


def test_config_topic_defaults():
    # Simulate config loading with minimum required fields
    cfg_data = {
        "exchanges": {"bybit": {"enabled": True}},
        "pipeline": {
            "historical": {"timeframes": ["1m"]},
            "resample": {"targets": ["5m"]},
            "realtime": {},
            "timeouts": {},
        },
        "integrations": {"kafka": {"enabled": True}},
        "datasets": {"ohlcv": True},
    }
    config = AppConfig.model_validate(cfg_data)
    assert config.integrations.kafka.topic_gaps == "market.gaps"
    assert config.integrations.kafka.broker_identity == "production"


def test_config_test_override():
    cfg_data = {
        "exchanges": {"bybit": {"enabled": True}},
        "pipeline": {
            "historical": {"timeframes": ["1m"]},
            "resample": {"targets": ["5m"]},
            "realtime": {},
            "timeouts": {},
        },
        "integrations": {
            "kafka": {"enabled": False, "topic_gaps": "market.gaps.test", "broker_identity": "e2e-test-broker"}
        },
        "datasets": {"ohlcv": True},
    }
    config = AppConfig.model_validate(cfg_data)
    assert config.integrations.kafka.topic_gaps == "market.gaps.test"
    assert config.integrations.kafka.broker_identity == "e2e-test-broker"


def test_composition_root_forwards_broker_identity_to_gap_publisher(monkeypatch):
    """#396: broker_identity de AppConfig llega al KafkaGapPublisher real."""
    captured: dict = {}

    class _FakeGapPublisher:
        def __init__(self, **kwargs):
            captured.update(kwargs)

    monkeypatch.setattr(gap_module, "KafkaGapPublisher", _FakeGapPublisher)
    config = AppConfig.model_validate(
        {
            "exchanges": {"bybit": {"enabled": True}},
            "pipeline": {
                "historical": {"timeframes": ["1m"]},
                "resample": {"targets": ["5m"]},
                "realtime": {},
                "timeouts": {},
            },
            "integrations": {
                "kafka": {
                    "enabled": True,
                    "bootstrap_servers": "localhost:9093",
                    "topic_gaps": "market.gaps.test",
                    "broker_identity": "redpanda.test-cluster",
                }
            },
            "datasets": {"ohlcv": True},
        }
    )

    consumer = CompositionRoot.build_book_builder_consumer(config)

    assert captured["broker_identity"] == "redpanda.test-cluster"
    assert captured["topic"] == "market.gaps.test"
    assert consumer._gap_publisher is not None
