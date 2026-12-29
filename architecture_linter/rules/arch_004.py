"""ARCH-004 — Balance State.

Detecta si Risk/Execution usa balance real consultado al exchange vs capital
configurado estáticamente (capital_usd). Distingue configured capital !=
exchange balance; no marca error solo porque existe capital_usd.
"""

from __future__ import annotations

import ast
from pathlib import Path

from architecture_linter.engine import RepoContext
from architecture_linter.models import Evidence, Finding, Status
from architecture_linter.rules.base import Rule


class Arch004Rule(Rule):
    rule_id = "ARCH-004"
    rule_name = "Balance State (configured vs exchange)"
    description = (
        "Detecta si Risk/Execution computa contra balance real del exchange o contra capital "
        "configurado estáticamente (capital_usd). configured capital != exchange balance."
    )

    def analyze(self, ctx: RepoContext) -> list[Finding]:
        # Solo cuenta el CONSUMO desde risk: definir el port o el adapter no basta.
        consumed = sorted(
            {
                (path, node.lineno)
                for path, _ in ctx.references("get_balance")
                if "trading/risk/" in str(path).replace("\\", "/")
                for node in ast.walk(ast.parse(ctx.text(path) or ""))
                if isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "get_balance"
            }
        )
        if consumed:
            return [
                self.finding(
                    Status.PASS,
                    "Risk consume el balance real (get_balance).",
                    evidence=[self._ev(ctx, p, n, "get_balance") for p, n in consumed],
                    related_files=sorted({str(p) for p, _ in consumed}),
                    confidence=0.9,
                    concept="balance",
                )
            ]

        capital = [(p, n) for p, n in ctx.references("capital_usd") if "risk" in str(p)]
        if capital:
            return [
                self.finding(
                    Status.FAIL,
                    "Risk no consume get_balance; calcula sizing/drawdown contra capital_usd (ADR-0030).",
                    file=str(capital[0][0]),
                    line=capital[0][1],
                    symbol="capital_usd",
                    confidence=0.95,
                    concept="balance",
                    consumer="RiskManager",
                )
            ]

        return [self.finding(Status.UNKNOWN, "Sin evidencia suficiente.", confidence=0.5, concept="balance")]

    def _ev(self, ctx: RepoContext, path: Path, line: int | None, sym: str) -> Evidence:
        text = ctx.text(path)
        if not text or line is None or line > len(text.splitlines()):
            return Evidence(str(path), line, sym, "")
        return Evidence(str(path), line, sym, text.splitlines()[line - 1].strip())
