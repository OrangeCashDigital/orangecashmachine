from pathlib import Path
from types import SimpleNamespace

from architecture_linter.rules.arch_009 import Arch009Rule

ROOT = Path("/repo")
IGNORES = ["app.cli.main -> hydra", "app.cli.main -> ocm.config"]


def _ignored(module: str) -> bool:
    rule = Arch009Rule(contract=[], forbidden=[])
    ctx = SimpleNamespace(root=ROOT)
    return rule._is_ignored(ctx, ROOT / "apps/app/cli/main.py", module, IGNORES)


def test_external_ignore_covers_submodules() -> None:
    assert _ignored("hydra.core.config_store")


def test_internal_ignore_stays_exact() -> None:
    assert _ignored("ocm.config")
    assert not _ignored("ocm.config.loader")
    assert not _ignored("hydrax")
