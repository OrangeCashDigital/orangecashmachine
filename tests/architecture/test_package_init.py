"""Packages without __init__.py are invisible to import-linter."""

import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
EXCLUDED = {"docs", "tests", "scripts"}


def test_every_source_directory_is_a_package() -> None:
    files = subprocess.run(
        ["git", "ls-files", "*.py"], cwd=ROOT, check=True, capture_output=True, text=True
    ).stdout.splitlines()
    dirs = {Path(f).parent for f in files if len(Path(f).parts) > 1}
    missing = sorted(
        str(d) for d in dirs if d.parts[0] not in EXCLUDED and not (ROOT / d / "__init__.py").exists()
    )
    assert not missing, f"Directories without __init__.py: {missing}"
