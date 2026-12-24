"""El CLI debe fallar cerrado (exit 2)."""

import pytest

from architecture_linter.cli import main


@pytest.mark.parametrize("extra", [[], ["--rules", ","], ["--rules", ""], ["--rules", "ARCH-999"]])
def test_invalid_run_exits_2(tmp_path, extra):
    assert main(["--root", str(tmp_path), *extra]) == 2


def test_missing_config_exits_2(tmp_path):
    assert main(["--root", str(tmp_path), "--config", str(tmp_path / "no.toml")]) == 2


def test_broken_config_exits_2(tmp_path):
    cfg = tmp_path / "bad.toml"
    cfg.write_text("[linter\n")
    assert main(["--root", str(tmp_path), "--config", str(cfg)]) == 2
