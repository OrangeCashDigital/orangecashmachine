import pytest

from architecture_linter.analyzers.ast_walk import analyze_module


def _analyze(tmp_path, source):
    path = tmp_path / "m.py"
    path.write_text(source)
    return analyze_module(path)


def test_syntax_error_is_not_silent(tmp_path):
    with pytest.raises(SyntaxError):
        _analyze(tmp_path, "def (:\n")


def test_method_mutations(tmp_path):
    info = _analyze(
        tmp_path,
        "class A:\n"
        "    def f(self):\n"
        "        x = self._a\n"
        "        y = self._a['k']\n"
        "        self._b['k'] += 1\n"
        "        self._c['k'] = 1\n"
        "        self._d.pop('k')\n",
    )
    attrs = info.classes[0].attrs
    counts = {n: len(attrs[n].mutations) if n in attrs else 0 for n in ("_a", "_b", "_c", "_d")}
    assert counts == {"_a": 0, "_b": 1, "_c": 1, "_d": 1}


def test_module_augassign(tmp_path):
    info = _analyze(tmp_path, "S = {}\nS['k'] += 1\n")
    assert info.global_stores[0].mutations == [2]
