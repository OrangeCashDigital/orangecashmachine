from architecture_linter.engine import RepoContext


def _context(tmp_path, source):
    pkg = tmp_path / "pkg"
    (pkg / "skip").mkdir(parents=True)
    (pkg / "m.py").write_text(source)
    (pkg / "skip" / "x.py").write_text("z = 1\n")
    return RepoContext(tmp_path, roots=["pkg"], exclude_dirs=frozenset({"skip"}))


def test_exclude_dirs(tmp_path):
    ctx = _context(tmp_path, "y = 1\n")
    assert [p.name for p in ctx.files] == ["m.py"]
    assert len(ctx.references("y")) == 1


def test_string_annotations(tmp_path):
    ctx = _context(tmp_path, "def f(a: 'Foo', *, b: 'Bar') -> list['Baz']: ...\nx: 'Qux'\n")
    assert all(len(ctx.references(n)) == 1 for n in ("Foo", "Bar", "Baz", "Qux"))
