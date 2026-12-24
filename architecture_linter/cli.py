"""architecture_linter.cli — punto de entrada CLI.

Ejecución: `uv run python -m architecture_linter [--json] [--sarif] [--config PATH]`.

Exit codes:
  0 — todas las reglas PASS (o sin findings FAIL).
  1 — al menos una regla FAIL/PARTIAL.
  2 — error de ejecución (config inválida, syntax errors masivos, etc.).
"""

from __future__ import annotations

import argparse
import sys
import traceback
from pathlib import Path

from architecture_linter.config import ConfigError, load_config
from architecture_linter.engine import LinterEngine, RepoContext
from architecture_linter.models import Status
from architecture_linter.reporters import render_human, render_json, render_sarif
from architecture_linter.rules import build_rules, rule_ids


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="architecture_linter",
        description="Architecture Governance Linter para OCM (AST-based, stdlib-only).",
    )
    parser.add_argument("--config", type=Path, default=None, help="Ruta a architecture_linter.toml")
    parser.add_argument("--json", action="store_true", help="Emitir JSON (CI)")
    parser.add_argument("--sarif", action="store_true", help="Emitir SARIF 2.1.0")
    parser.add_argument("--root", type=Path, default=Path("."), help="Raíz del repositorio")
    parser.add_argument("--rules", type=str, default=None, help="Reglas a ejecutar (comma-separated); default todas")
    return parser


def _select_rules(requested: str | None, configured: list[str] | None) -> set[str] | None:
    """Reglas a ejecutar (None = todas); una selección vacía o desconocida es un error."""
    if requested is not None:
        enabled = {r.strip() for r in requested.split(",") if r.strip()}
    elif configured is not None:
        enabled = set(configured)
    else:
        return None
    if not enabled:
        raise ConfigError("no se seleccionó ninguna regla.")
    known = set(rule_ids())
    if unknown := enabled - known:
        raise ConfigError(
            f"regla(s) desconocida(s): {', '.join(sorted(unknown))}. "
            f"Reglas válidas: {', '.join(sorted(known))}."
        )
    return enabled


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        cfg = load_config(args.config, args.root)
        enabled = _select_rules(args.rules, cfg.enabled_rules)
    except ConfigError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    root = args.root.resolve()
    try:
        ctx = RepoContext(root=root, roots=cfg.roots, exclude_dirs=frozenset(cfg.exclude_dirs))
        if not ctx.files:
            print("ERROR: no hay archivos Python que analizar.", file=sys.stderr)
            return 2
        rules = build_rules(enabled=enabled, severity_overrides=cfg.severity_overrides, allow=cfg.allow)
        results = LinterEngine(ctx).run(rules)
    except Exception:
        traceback.print_exc()
        return 2

    output: str
    if args.sarif:
        output = render_sarif(results, root)
    elif args.json:
        output = render_json(results, root)
    else:
        output = render_human(results, root)
    print(output)

    if any(r.status in (Status.FAIL, Status.PARTIAL) for r in results):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
