# -*- coding: utf-8 -*-
"""Behavior contract for the effective historical lookback per environment.

``config/pipeline/historical.yaml`` intentionally uses 7 days for local
smoke tests, while production must not inherit that development default.
The schema default is 3650 days and the YAML comment documents that
production value; these tests verify the effective composed AppConfig.
"""

from __future__ import annotations

import os

import pytest
from app.cli.main import _register_structured_configs
from hydra import compose, initialize_config_dir

from ocm.config.hydra_loader import hydra_cfg_to_appconfig
from ocm.config.schema import AppConfig
from shared.utils.repo import repo_root

# Hydra needs the Structured Config nodes registered before composing config.
_register_structured_configs()


@pytest.fixture(autouse=True)
def _clean_ocm_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Isolate Hydra composition from process-level OCM_* overrides."""
    for key in list(os.environ):
        if key.startswith("OCM_"):
            monkeypatch.delenv(key, raising=False)


def _compose_appconfig(env: str, *, overrides: list[str] | None = None) -> AppConfig:
    config_dir = str(repo_root() / "config")
    with initialize_config_dir(config_dir=config_dir, version_base="1.3"):
        cfg = compose(
            config_name="config",
            overrides=[f"env={env}", *(overrides or [])],
        )
    return hydra_cfg_to_appconfig(cfg)


def test_production_auto_lookback_days_is_explicit_3650() -> None:
    """Production must not inherit development's 7-day smoke-test lookback."""
    config = _compose_appconfig(
        "production",
        overrides=["integrations.kafka.enabled=true"],
    )

    assert config.environment.name == "production"
    assert config.pipeline.historical.auto_lookback_days == 3650


def test_development_auto_lookback_days_stays_7() -> None:
    """Development keeps the short smoke-test lookback."""
    config = _compose_appconfig("development")

    assert config.environment.name == "development"
    assert config.pipeline.historical.auto_lookback_days == 7
