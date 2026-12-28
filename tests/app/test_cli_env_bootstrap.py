# -*- coding: utf-8 -*-
"""Canonical bootstrap contract for ``app.cli.main``.

The ``ocm`` entrypoint must make the active Hydra environment explicit before
Hydra composes the config. ``OCM_ENV`` must not be silently ignored just
because ``config/config.yaml`` defaults ``env`` to development.

These tests use a fake ``hydra_main`` so they exercise the real bootstrap
ordering (dotenv -> env resolution -> argv override -> guard) without running
the pipeline.
"""

from __future__ import annotations

import sys

import app.cli.main as cli
import pytest


@pytest.fixture(autouse=True)
def _isolate_bootstrap(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep tests hermetic: no real dotenv, no signal handler, no Hydra run."""
    monkeypatch.setattr(cli, "bootstrap_dotenv", lambda: None)
    monkeypatch.setattr(cli, "load_dotenv_for_env", lambda _env: None)
    monkeypatch.setattr(cli, "install_sigterm_handler", lambda: None)


def _capture_hydra_argv(monkeypatch: pytest.MonkeyPatch) -> list[list[str]]:
    calls: list[list[str]] = []

    def _fake_hydra_main() -> None:
        calls.append(list(sys.argv))

    monkeypatch.setattr(cli, "hydra_main", _fake_hydra_main)
    return calls


def test_ocm_env_production_is_injected_into_hydra(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OCM_ENV", "production")
    monkeypatch.setattr(sys, "argv", ["ocm"])
    calls = _capture_hydra_argv(monkeypatch)

    cli.main()

    assert calls == [["ocm", "env=production"]]


def test_dotenv_bootstrap_can_select_production(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("OCM_ENV", raising=False)
    monkeypatch.setattr(sys, "argv", ["ocm"])

    def _bootstrap_sets_env() -> None:
        monkeypatch.setenv("OCM_ENV", "production")

    monkeypatch.setattr(cli, "bootstrap_dotenv", _bootstrap_sets_env)
    calls = _capture_hydra_argv(monkeypatch)

    cli.main()

    assert calls == [["ocm", "env=production"]]


def test_explicit_env_override_wins_over_ocm_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OCM_ENV", "production")
    monkeypatch.setattr(sys, "argv", ["ocm", "env=development"])
    calls = _capture_hydra_argv(monkeypatch)

    cli.main()

    assert calls == [["ocm", "env=development"]]


def test_default_environment_is_injected_explicitly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("OCM_ENV", raising=False)
    monkeypatch.setattr(sys, "argv", ["ocm"])
    calls = _capture_hydra_argv(monkeypatch)

    cli.main()

    assert calls == [["ocm", "env=development"]]


def test_cfg_guard_blocks_explicit_production_without_ocm_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("OCM_ENV", raising=False)
    monkeypatch.setattr(sys, "argv", ["ocm", "env=production", "--cfg", "job"])

    with pytest.raises(SystemExit) as exc_info:
        cli.main()

    assert exc_info.value.code == 2


def test_cfg_guard_blocks_ocm_env_production_without_explicit_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OCM_ENV", "production")
    monkeypatch.setattr(sys, "argv", ["ocm", "--cfg", "job"])

    with pytest.raises(SystemExit) as exc_info:
        cli.main()

    assert exc_info.value.code == 2
