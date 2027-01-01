"""tests/architecture/test_no_messaging_clients_in_core — BC-61: núcleo sin clientes de mensajería.

Protege el criterio arquitectónico de desacoplamiento de mensajería
(auditoría AUDIT_OCM_hydra-redpanda-decoupling_verification_2027-01-01):
Domain, Application y Ports de los bounded contexts NO deben importar clientes
de mensajería (aiokafka, confluent_kafka, kafka). La mensajería vive solo en
adapters/outbound e infrastructure; las capas internas dependen de Ports/
Protocols (shared.contracts.boundaries, market_data.ports.outbound.*).

Complementa (no sustituye) al contrato import-linter BC-61:
  · Este guard es AST puro (stdlib): detecta imports incluso dentro de
    funciones (lazy imports) y corre sin levantar el grafo de import-linter.
  · Incluye prueba de NO-VACUIDAD: verifica que BC-61 existe en
    architecture_linter/importlinter.toml con los sources/forbidden esperados
    (un contrato borrado o debilitado en secreto falla aquí).

Metodología (igual que test_no_hydra_in_core_tests / test_domain_subprocess_guard):
prueba POSITIVA (árbol real limpio) y NEGATIVA (anti-patrón sintético → la
regla detecta).

Fallar aquí = regresión de acoplamiento a un proveedor de mensajería, no bug
de lógica.
"""

from __future__ import annotations

import ast
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent.parent
PACKAGES = ROOT / "packages"
APPS = ROOT / "apps"
SHARED = ROOT / "shared"

# Núcleo que debe ser libre de clientes de mensajería (rutas relativas al repo).
CORE_DIRS = (
    "packages/market_data/domain",
    "packages/market_data/application",
    "packages/market_data/ports",
    "packages/trading/domain",
    "packages/trading/application",
    "packages/trading/ports",
    "packages/portfolio/services",
    "packages/portfolio/ports",
    "apps/app/use_cases",
    "shared/contracts",
)

# Clientes de mensajería vetados en el núcleo (BC-61).
# "kafka" = cliente kafka-python; "shared.kafka" (wire schemas, protocolo) NO
# matchea porque la raíz del módulo es "shared".
_FORBIDDEN_ROOTS = {"aiokafka", "confluent_kafka", "kafka"}


def _forbidden_imports_in(path: Path) -> list[str]:
    """Devuelve imports de clientes de mensajería (cualquier nivel, AST) en un fichero."""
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


def _core_files() -> list[Path]:
    files: list[Path] = []
    for dirname in CORE_DIRS:
        d = ROOT / dirname
        if d.is_dir():
            files.extend(f for f in d.rglob("*.py") if "__pycache__" not in f.parts)
    return files


class TestPositiveRealTree:
    """El árbol actual cumple BC-61 (cero falsos positivos)."""

    def test_core_is_messaging_client_free(self) -> None:
        violations: list[str] = []
        for f in _core_files():
            violations.extend(_forbidden_imports_in(f))
        assert not violations, (
            "BC-61: domain/application/ports no deben importar clientes de "
            "mensajería (aiokafka/confluent_kafka/kafka). Usar Ports/Protocols "
            "(shared.contracts.boundaries). Violaciones:\n" + "\n".join(violations)
        )

    def test_core_scan_is_not_empty(self) -> None:
        """No-vacuo: el guard escucha ficheros reales (un árbol vacío no valida nada)."""
        assert len(_core_files()) > 50, "guard vacío: CORE_DIRS no resolvió ficheros"


class TestNegativeAntiPattern:
    """Anti-patrones sintéticos → la regla detecta cada cliente vetado."""

    @pytest.mark.parametrize(
        "snippet",
        [
            "import aiokafka\n",
            "from aiokafka import AIOKafkaProducer\n",
            "from confluent_kafka import Producer\n",
            "import kafka\n",
            "def lazy():\n    import aiokafka  # lazy import también cuenta\n",
        ],
    )
    def test_forbidden_import_detected(self, tmp_path: Path, snippet: str) -> None:
        probe = tmp_path / "test_probe.py"
        probe.write_text(snippet, encoding="utf-8")
        violations = _forbidden_imports_in(probe)
        assert violations, f"BC-61 no detectó: {snippet!r}"
        assert "import" in violations[0]

    def test_protocol_module_not_flagged(self, tmp_path: Path) -> None:
        """shared.kafka (wire schemas, protocolo) y typing puro NO son violaciones."""
        probe = tmp_path / "test_probe.py"
        probe.write_text(
            "from shared.kafka.schemas.orders import OrderFilledPayload\n"
            "from typing import Protocol\n",
            encoding="utf-8",
        )
        assert _forbidden_imports_in(probe) == []


class TestContractNonVacuity:
    """BC-61 debe existir en importlinter.toml con sources/forbidden esperados."""

    def test_bc61_present_in_config(self) -> None:
        config_path = ROOT / "architecture_linter" / "importlinter.toml"
        data = tomllib.loads(config_path.read_text(encoding="utf-8"))
        contracts = data.get("tool", {}).get("importlinter", {}).get("contracts", [])
        bc61 = [c for c in contracts if str(c.get("name", "")).startswith("BC-61")]
        assert bc61, "BC-61 desapareció de architecture_linter/importlinter.toml"
        contract = bc61[0]
        assert contract["type"] == "forbidden"
        sources = set(contract["source_modules"])
        for expected in (
            "market_data.domain",
            "market_data.application",
            "trading.domain",
            "trading.application",
            "portfolio.services",
            "app.use_cases",
        ):
            assert expected in sources, f"BC-61 perdió el source {expected}"
        forbidden = set(contract["forbidden_modules"])
        assert {"aiokafka", "confluent_kafka", "kafka"} <= forbidden, (
            "BC-61 debilitó la lista de clientes vetados"
        )


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(pytest.main([__file__, "-v"]))