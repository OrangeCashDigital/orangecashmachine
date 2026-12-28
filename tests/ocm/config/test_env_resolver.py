# -*- coding: utf-8 -*-
"""Environment resolution contract: one cascade, dotenv before OCM_ENV.

These tests lock the precedence used by both Hydra and standalone entrypoints:
explicit env > OCM_ENV (process or dotenv) > settings.yaml > development.
Dotenv must never override variables already present in the process.
"""

from __future__ import annotations

import os
from pathlib import Path
from unittest.mock import patch

import pytest

from ocm.config.hydra_loader import load_appconfig_standalone
from ocm.config.loader import env_resolver
from ocm.runtime.run_config import RunConfig


@pytest.fixture(autouse=True)
def _reset_resolver_state() -> None:
    env_resolver._reset_for_testing()
    yield
    env_resolver._reset_for_testing()


def _write_settings(config_dir: Path, default_env: str) -> None:
    config_dir.mkdir(parents=True, exist_ok=True)
    (config_dir / "settings.yaml").write_text(
        f"environment:\n  default_env: {default_env}\n",
        encoding="utf-8",
    )


def test_explicit_env_wins_over_ocm_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OCM_ENV", "production")

    assert env_resolver.resolve_env("test") == "test"


def test_ocm_env_wins_over_settings(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _write_settings(tmp_path, "test")
    monkeypatch.setenv("OCM_ENV", "production")
    monkeypatch.setattr(env_resolver, "bootstrap_dotenv", lambda: None)

    assert env_resolver.resolve_env(None, config_dir=tmp_path) == "production"


def test_settings_default_used_without_ocm_env(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _write_settings(tmp_path, "test")
    monkeypatch.delenv("OCM_ENV", raising=False)
    monkeypatch.setattr(env_resolver, "bootstrap_dotenv", lambda: None)

    assert env_resolver.resolve_env(None, config_dir=tmp_path) == "test"


def test_development_is_the_final_fallback(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.delenv("OCM_ENV", raising=False)
    monkeypatch.setattr(env_resolver, "bootstrap_dotenv", lambda: None)

    assert env_resolver.resolve_env(None, config_dir=tmp_path) == "development"


def test_dotenv_participates_without_overriding_process_env(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text(
        "OCM_ENV=production\nOCM_DOTENV_TEST_VALUE=from-file\n",
        encoding="utf-8",
    )

    with patch.dict(os.environ, {"OCM_ENV": "test"}, clear=False):
        env_resolver.bootstrap_dotenv()

        assert os.environ["OCM_ENV"] == "test"
        assert os.environ["OCM_DOTENV_TEST_VALUE"] == "from-file"


def test_dotenv_can_select_env_when_process_env_is_absent(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text("OCM_ENV=production\n", encoding="utf-8")

    with patch.dict(os.environ, {}, clear=False):
        os.environ.pop("OCM_ENV", None)

        assert env_resolver.resolve_env() == "production"


def test_load_dotenv_for_env_pins_the_effective_env(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text(
        "OCM_ENV=production\nOCM_DOTENV_TEST_VALUE=from-file\n",
        encoding="utf-8",
    )

    with patch.dict(os.environ, {}, clear=False):
        os.environ.pop("OCM_ENV", None)
        env_resolver.load_dotenv_for_env("test")

        assert os.environ["OCM_ENV"] == "test"
        assert os.environ["OCM_DOTENV_TEST_VALUE"] == "from-file"


def test_run_config_uses_dotenv_for_env_selection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _bootstrap_sets_production() -> None:
        monkeypatch.setenv("OCM_ENV", "production")

    monkeypatch.delenv("OCM_ENV", raising=False)
    monkeypatch.setattr(env_resolver, "bootstrap_dotenv", _bootstrap_sets_production)

    assert RunConfig.from_env().env == "production"


def test_standalone_resolves_dotenv_before_loading_config(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    (config_dir / "base.yaml").write_text("environment: {}\n", encoding="utf-8")

    captured: dict[str, object] = {}

    def _capture(cfg: object, *, env: str, run_id: str | None, write_snapshot: bool) -> object:
        captured.update(env=env, run_id=run_id, write_snapshot=write_snapshot)
        return object()

    def _bootstrap_sets_production() -> None:
        monkeypatch.setenv("OCM_ENV", "production")

    monkeypatch.delenv("OCM_ENV", raising=False)
    monkeypatch.setattr(env_resolver, "bootstrap_dotenv", _bootstrap_sets_production)
    monkeypatch.setattr(env_resolver, "load_dotenv_for_env", lambda _env: None)
    monkeypatch.setattr("ocm.config.hydra_loader.load_appconfig_from_hydra", _capture)

    load_appconfig_standalone(config_dir=config_dir, write_snapshot=False)

    assert captured["env"] == "production"
