"""#296: en test con Kafka habilitado, broker_identity no puede ser centinela."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from ocm.config.layers.rules import (
    ConfigRuleViolation,
)
from ocm.config.layers.rules import (
    _rule_test_requires_explicit_broker_identity as rule,
)


def _cfg(env: str, enabled: bool, identity: str):
    return SimpleNamespace(
        environment=SimpleNamespace(name=env),
        integrations=SimpleNamespace(kafka=SimpleNamespace(enabled=enabled, broker_identity=identity)),
    )


@pytest.mark.parametrize("identity", ["any", "production"])
def test_sentinel_rejected_in_test_with_kafka(identity):
    with pytest.raises(ConfigRuleViolation, match="Broker Lock"):
        rule(_cfg("test", True, identity))


def test_real_cluster_id_accepted_in_test():
    rule(_cfg("test", True, "MkU3OEVBNTcwNTJENDM2Qg"))


def test_ignored_when_kafka_disabled():
    rule(_cfg("test", False, "production"))


@pytest.mark.parametrize("env", ["development", "production"])
def test_ignored_outside_test(env):
    rule(_cfg(env, True, "production"))
