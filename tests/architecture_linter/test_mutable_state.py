import pytest

from architecture_linter.analyzers.ast_walk import analyze_module
from architecture_linter.analyzers.mutable_state import analyze_owner_semantics


@pytest.mark.parametrize(
    ("op", "tags"),
    [("+=", {"accumulate"}), ("-=", {"accumulate", "reduce"}), ("=", {"replace"})],
)
def test_augassign_semantics(tmp_path, op, tags):
    path = tmp_path / "m.py"
    path.write_text(f"class A:\n    def f(self, s, q):\n        self._open[s] {op} q\n")
    cls = analyze_module(path).classes[0]
    assert analyze_owner_semantics(None, path, cls, "_open").tags == tags
