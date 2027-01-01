"""tests/architecture/test_no_hydra_in_core_tests — HYD-05: tests core sin Hydra.

Protege el criterio arquitectónico (AUDIT_OCM_hydra-configuration-decoupling_2027-01-01):
los tests de Domain/Application de los bounded contexts NO deben inicializar Hydra
ni OmegaConf — deben construir configuración con modelos Pydantic (AppConfig) y
dependencias explícitas. Hydra solo es legítimo en el borde:

  · tests/ocm/config/**  — tests del propio Configuration Service (adaptador Hydra)
  · tests/app/**         — tests del borde CLI (@hydra.main, entrypoints)

Excepción única: tests de *política arquitectónica* (tests/architecture/**) pueden
referenciar los nombres como strings/AST, nunca importarlos.

Metodología (igual que test_domain_subprocess_guard): prueba POSITIVA (árbol real
limpio) y NEGATIVA (anti-patrón sintético → la regla detecta).

Fallar aquí = regresión de acoplamiento accidental, no bug de lógica.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent.parent
TESTS = ROOT / "tests"

# Directorios de tests de bounded contexts / shared — deben ser Hydra-free.
CORE_TEST_DIRS = (
    "market_data",
    "trading",
    "portfolio",
    "kafka",
    "shared",
    "storage",
    "features",
    "logging",
    "research",
    "api",
    "engineering_context",
)

# Borde legítimo de Hydra (Configuration Service + CLI): excluido del guard.
BORDER_DIRS = ("ocm", "app", "architecture", "architecture_linter")

_FORBIDDEN_ROOTS = {"hydra", "omegaconf"}


def _hydra_imports_in(path: Path) -> list[str]:
    """Devuelve imports hydra/omegaconf de nivel módulo en un fichero (AST)."""
    violations: list[str] = []
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    except SyntaxError:
        return violations
    for node in ast.walk(tree):
        modules: list[str] = []
        if isinstance(node, ast.Import):
            modules = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom) and node.module:
            modules = [node.module]
        lineno = getattr(node, "lineno", 0)
        for mod in modules:
            root = mod.split(".")[0]
            if root in _FORBIDDEN_ROOTS:
                try:
                    display = path.relative_to(ROOT)
                except ValueError:
                    display = path
                violations.append(f"{display}:{lineno} import {mod}")
    return violations


def _core_test_files() -> list[Path]:
    files: list[Path] = []
    for dirname in CORE_TEST_DIRS:
        d = TESTS / dirname
        if d.is_dir():
            files.extend(f for f in d.rglob("*.py") if "__pycache__" not in f.parts)
    return files


class TestPositiveRealTree:
    """El árbol actual cumple HYD-05 (cero falsos positivos)."""

    def test_core_tests_are_hydra_free(self) -> None:
        violations: list[str] = []
        for f in _core_test_files():
            violations.extend(_hydra_imports_in(f))
        assert not violations, (
            "HYD-05: tests de bounded contexts no deben importar hydra/omegaconf "
            "(usar AppConfig Pydantic). Violaciones:\n" + "\n".join(violations)
        )


class TestNegativeAntiPattern:
    """Anti-patrón: import hydra en test core → violación detectada."""

    def test_plain_import_detected(self, tmp_path: Path) -> None:
        (tmp_path / "tests" / "market_data").mkdir(parents=True)
        probe = tmp_path / "tests" / "market_data" / "test_probe.py"
        probe.write_text("from hydra import compose\n", encoding="utf-8")
        violations = _hydra_imports_in(probe)
        assert violations, "HYD-05 no detectó import hydra en test core"
        assert "hydra" in violations[0]

    def test_omegaconf_import_detected(self, tmp_path: Path) -> None:
        (tmp_path / "tests" / "trading").mkdir(parents=True)
        probe = tmp_path / "tests" / "trading" / "test_probe.py"
        probe.write_text("from omegaconf import OmegaConf\n", encoding="utf-8")
        violations = _hydra_imports_in(probe)
        assert violations, "HYD-05 no detectó import omegaconf en test core"
        assert "omegaconf" in violations[0]

    def test_border_dir_not_flagged(self) -> None:
        """Los dirs de borde (ocm/app) NO se evalúan: Hydra es legítimo ahí."""
        # Sanity: el guard solo recorre CORE_TEST_DIRS; los de borde están fuera.
        assert set(CORE_TEST_DIRS).isdisjoint(BORDER_DIRS)
        assert "ocm" in BORDER_DIRS
        assert "app" in BORDER_DIRS


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(pytest.main([__file__, "-v"]))
