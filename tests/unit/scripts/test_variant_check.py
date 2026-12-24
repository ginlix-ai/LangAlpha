"""The variant checks: path classification, and both commands over a real git repository."""

from __future__ import annotations

import importlib.util
import json
import subprocess
from pathlib import Path

import pytest

_SPEC = importlib.util.spec_from_file_location(
    "variant_check", Path(__file__).resolve().parents[3] / "scripts/variant/check.py"
)
check = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(check)

ROOTS = ("src/packs", "web/src/packs")
BASE_DIRS = {
    "src/packs/finance",
    "web/src/packs/finance",
    "tests/unit/packs/finance",
    "tests/unit/packs/server",
}


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("src/packs/finance/pack.py", "base"),
        ("src/packs/__init__.py", "base"),
        ("src/packs/mine/pack.py", "own"),
        ("web/src/packs/mine/index.ts", "own"),
        ("web/src/packs/finance/index.ts", "base"),
        ("web/src/packs/slots/a.ts", "base"),
        ("web/src/packs/__tests__/a.test.ts", "base"),
        ("web/src/packs/merge.ts", "base"),
        ("tests/unit/packs/mine/test_x.py", "own"),
        ("tests/unit/packs/finance/test_x.py", "base"),
        ("tests/unit/packs/test_loader.py", "base"),
        # A test folder the base has is the base's, named after a pack or not.
        ("tests/unit/packs/server/test_x.py", "base"),
        ("src/server/app/setup.py", "base"),
        ("config.yaml", "own"),
        ("web/public/icon.svg", "own"),
        ("src/packs/finance/extra.py", "base"),
    ],
)
def test_classify(path, expected):
    assert (
        check.classify(path, BASE_DIRS, ("config.yaml", "web/public/*"), ROOTS)
        == expected
    )


def test_classify_extra_pack_root():
    roots = (*ROOTS, "examples/packs")
    dirs = BASE_DIRS | {"examples/packs/example"}
    assert check.classify("examples/packs/example/a.py", dirs, (), roots) == "base"
    assert check.classify("examples/packs/new/a.py", dirs, (), roots) == "own"


def test_classify_nested_pack_root():
    """A root inside another wins for the paths under it, whichever is given first."""
    roots = ("src/packs", "src/packs/vendor")
    dirs = {"src/packs/finance", "src/packs/vendor", "src/packs/vendor/acme"}
    assert check.classify("src/packs/vendor/acme/a.py", dirs, (), roots) == "base"
    assert check.classify("src/packs/vendor/new/a.py", dirs, (), roots) == "own"
    assert check.classify("src/packs/vendor/__init__.py", dirs, (), roots) == "base"
    assert check.classify("src/packs/finance/a.py", dirs, (), roots) == "base"


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-c", "commit.gpgsign=false", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout


def _write(repo: Path, rel: str, text: str) -> None:
    p = repo / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(text)


def _commit(repo: Path, msg: str) -> None:
    _git(repo, "add", "-A")
    _git(repo, "commit", "-m", msg)


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    _git(tmp_path, "init", "-q", "-b", "main")
    _git(tmp_path, "config", "user.name", "t")
    _git(tmp_path, "config", "user.email", "t@example.com")
    _write(tmp_path, "src/server/a.py", "a\n")
    _write(tmp_path, "src/packs/finance/pack.py", "f\n")
    _write(tmp_path, "tests/unit/packs/example/test_e.py", "e\n")
    _write(tmp_path, "config.yaml", "base\n")
    _commit(tmp_path, "base")
    _git(tmp_path, "tag", "base")
    _write(tmp_path, "src/packs/mine/pack.py", "m\n")
    _write(tmp_path, "tests/unit/packs/mine/test_m.py", "t\n")
    _commit(tmp_path, "clean pack commit")
    _write(tmp_path, "src/server/a.py", "edited\n")
    _commit(tmp_path, "base edit")
    _write(tmp_path, "src/packs/mine/more.py", "m2\n")
    _write(tmp_path, "src/server/b.py", "b\n")
    _commit(tmp_path, "mixed commit")
    _write(tmp_path, "config.yaml", "variant\n")
    _write(tmp_path, "src/packs/mine/third.py", "m3\n")
    _write(tmp_path, "docs/note.md", "n\n")
    _commit(tmp_path, "own manifest and allowed doc")
    return tmp_path


def _run(repo: Path, capsys, *argv: str) -> tuple[int, str]:
    code = check.main([*argv, "--repo", str(repo)])
    return code, capsys.readouterr().out


def test_base_touch_fails_and_names_base_paths(repo, capsys):
    code, out = _run(
        repo, capsys, "base-touch", "--base", "base", "--own", "config.yaml"
    )
    assert code == 1
    assert "src/server/a.py" in out and "src/server/b.py" in out
    assert "src/packs/mine" not in out and "config.yaml" not in out


def test_base_touch_allow_shows_exceptions_and_passes(repo, capsys):
    code, out = _run(
        repo,
        capsys,
        "base-touch",
        "--base",
        "base",
        "--own",
        "config.yaml",
        "--allow",
        "src/server/*.py",
        "--allow",
        "docs/*",
    )
    assert code == 0
    assert "Allowed by --allow src/server/*.py" in out
    assert "  src/server/a.py" in out and "  docs/note.md" in out


def test_base_touch_json(repo, capsys):
    code, out = _run(repo, capsys, "base-touch", "--base", "base", "--json")
    data = json.loads(out)
    assert code == 1 and data["ok"] is False
    assert (
        "config.yaml" in data["touched"]
        and "src/packs/mine/pack.py" not in data["touched"]
    )


def test_commits_lists_only_the_mixed_one(repo, capsys):
    code, out = _run(repo, capsys, "commits", "--base", "base", "--own", "config.yaml")
    assert code == 1
    assert "mixed commit" in out
    assert "src/server/b.py" in out and "src/packs/mine/more.py" in out
    assert "clean pack commit" not in out and "base edit" not in out


def test_commits_allowed_only_does_not_fail(repo, capsys):
    code, out = _run(
        repo,
        capsys,
        "commits",
        "--base",
        "base",
        "--own",
        "config.yaml",
        "--allow",
        "src/server/b.py",
        "--allow",
        "docs/*",
    )
    data = json.loads(
        _run(
            repo,
            capsys,
            "commits",
            "--base",
            "base",
            "--own",
            "config.yaml",
            "--allow",
            "src/server/b.py",
            "--allow",
            "docs/*",
            "--json",
        )[1]
    )
    assert code == 0 and data["mixed"] == []
    assert {c["subject"] for c in data["allowed_only"]} == {
        "mixed commit",
        "own manifest and allowed doc",
    }
    assert "base paths all allowed" in out


def test_bad_base_exits_2(repo, capsys):
    assert check.main(["commits", "--base", "nope", "--repo", str(repo)]) == 2


def test_a_base_test_folder_edited_with_a_pack_is_a_mixed_commit(repo, capsys):
    _write(repo, "tests/unit/packs/example/test_e.py", "edited\n")
    _write(repo, "src/packs/mine/fourth.py", "m4\n")
    _commit(repo, "pack and base test")
    data = json.loads(_run(repo, capsys, "commits", "--base", "base", "--allow", "*", "--json")[1])
    mixed = {c["subject"]: c for c in data["allowed_only"]}
    assert "tests/unit/packs/example/test_e.py" in mixed["pack and base test"]["allowed"]["*"]
    assert "tests/unit/packs/example/test_e.py" not in mixed["pack and base test"]["own"]


def test_a_base_that_moved_on_is_compared_at_the_merge_base(repo, capsys):
    """Commits the base made after the variant branched are not the variant's."""
    fork = _git(repo, "rev-parse", "base").strip()
    _git(repo, "checkout", "-q", "-b", "upstream", "base")
    _write(repo, "src/server/newer.py", "n\n")
    _commit(repo, "base moves on")
    _git(repo, "checkout", "-q", "main")
    for command in ("base-touch", "commits"):
        code, out = _run(repo, capsys, command, "--base", "upstream", "--allow", "config.yaml")
        assert "src/server/newer.py" not in out and "base moves on" not in out
        assert f"at its merge base {fork[:10]}" in out.splitlines()[-1]
        assert code == 1  # the variant's own edits to src/server still fail


def test_a_shallow_clone_without_the_merge_base_is_refused(repo, capsys):
    """git marks a commit whose parents a shallow clone lacks in .git/shallow;
    the first variant commit marked so cuts HEAD off from the base."""
    first = _git(repo, "rev-list", "--reverse", "base..HEAD").split()[0]
    (repo / ".git" / "shallow").write_text(first + "\n")
    for command in ("base-touch", "commits"):
        assert check.main([command, "--base", "base", "--repo", str(repo)]) == 2
        err = capsys.readouterr().err
        assert "shallow" in err and "--unshallow" in err


def test_a_shallow_clone_that_cuts_a_side_branch_is_refused(repo, capsys):
    """The merge base is found along main, but a merged commit of the range
    has lost its parents and would read as adding every file it holds."""
    _git(repo, "checkout", "-q", "-b", "side", "base")
    _write(repo, "src/packs/mine/side.py", "s\n")
    _commit(repo, "side commit")
    side = _git(repo, "rev-parse", "HEAD").strip()
    _git(repo, "checkout", "-q", "main")
    _git(repo, "merge", "-q", "--no-ff", "-m", "merge side", "side")
    (repo / ".git" / "shallow").write_text(side + "\n")
    assert check.main(["commits", "--base", "base", "--repo", str(repo)]) == 2
    assert "cuts off history" in capsys.readouterr().err
