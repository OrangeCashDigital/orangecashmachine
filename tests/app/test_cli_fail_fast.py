"""CLI-002 y B-04: la CLI debe fallar cerrada."""

import sys
from unittest.mock import MagicMock

import app.cli.main as cli
import pytest


def test_validator_error_inesperado_aborta(monkeypatch):
    validator = MagicMock()
    validator.return_value.check.side_effect = RuntimeError("boom")
    monkeypatch.setattr(cli, "EnvironmentValidator", validator)
    monkeypatch.setattr(cli, "configure_logging", MagicMock())
    monkeypatch.setattr(cli, "setup_observability", MagicMock())
    config = MagicMock()
    config.observability.metrics.enabled = False
    run_cfg = MagicMock(validate_only=False)
    runner = MagicMock(return_value=0)

    assert cli.run_application(config, run_cfg, pipeline_runner=runner) == 1
    runner.assert_not_called()


@pytest.mark.parametrize(
    "flags",
    [["--cfg", "job"], ["--cfg=all"], ["-c", "job"], ["-cjob"],
     ["--info"], ["-i", "config"]],
)
def test_volcado_de_config_bloqueado_en_produccion(monkeypatch, flags):
    monkeypatch.setattr(sys, "argv", ["ocm", "env=production", *flags])

    with pytest.raises(SystemExit) as exc:
        cli._reject_cfg_job_in_production()

    assert exc.value.code == 2
