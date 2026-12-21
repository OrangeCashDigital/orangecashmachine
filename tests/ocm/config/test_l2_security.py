"""#293 y #294: L2 no filtra secretos y no ignora overrides peligrosos."""

from __future__ import annotations

import pytest
from loguru import logger
from omegaconf import OmegaConf

from ocm.config.layers.env_override import EnvOverrideError, apply_env_overrides


@pytest.fixture
def cfg():
    return OmegaConf.create(
        {
            "integrations": {"postgres": {"password": None, "host": "h"}},
            "safety": {"dry_run": True},
        }
    )


def test_secret_value_never_logged(cfg):
    records: list[str] = []
    sink = logger.add(lambda m: records.append(str(m)), level="DEBUG")
    try:
        merged, n = apply_env_overrides(cfg, env={"OCM_INTEGRATIONS__POSTGRES__PASSWORD": "s3cr3t-value"})
    finally:
        logger.remove(sink)
    assert merged.integrations.postgres.password == "s3cr3t-value"  # se aplica
    assert n == 1
    joined = "\n".join(records)
    assert "s3cr3t-value" not in joined
    assert "integrations.postgres.password" in joined


def test_non_secret_value_still_logged(cfg):
    records: list[str] = []
    sink = logger.add(lambda m: records.append(str(m)), level="DEBUG")
    try:
        apply_env_overrides(cfg, env={"OCM_INTEGRATIONS__POSTGRES__HOST": "db-1"})
    finally:
        logger.remove(sink)
    assert "db-1" in "\n".join(records)


def test_single_underscore_section_typo_aborts(cfg):
    with pytest.raises(EnvOverrideError, match="OCM_SAFETY_DRY_RUN"):
        apply_env_overrides(cfg, env={"OCM_SAFETY_DRY_RUN": "false"})


def test_error_message_has_no_value(cfg):
    with pytest.raises(EnvOverrideError) as exc:
        apply_env_overrides(cfg, env={"OCM_SAFETY_DRY_RUN": "valor-secreto"})
    assert "valor-secreto" not in str(exc.value)


def test_unknown_flat_var_ignored_outside_production(cfg):
    _, n = apply_env_overrides(cfg, env={"OCM_FOO": "1"})
    assert n == 0


def test_unknown_flat_var_aborts_in_production(cfg):
    with pytest.raises(EnvOverrideError, match="OCM_FOO"):
        apply_env_overrides(cfg, env={"OCM_ENV": "production", "OCM_FOO": "1"})
