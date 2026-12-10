"""Every first-party import names a module that exists and a name it defines.

A linter reads the importing file alone, and an import inside a function body
fails only when that line runs, so a moved module or a renamed name can stay
broken in a script or a branch no test takes. This reads every import
statement under ``READ``, wherever it sits, and looks its target up in the
tree: the module has to be a file or a folder there, and each imported name
something the module binds at its top level or one of its submodules.

A module that makes names when it is imported (a module ``__getattr__``, a
star import, a write to ``globals()`` or ``sys.modules``) is held to existing
only, since a parse cannot list what it offers.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]

#: The folders whose import statements are read.
READ = ("src", "plugins", "mcp_servers", "scripts", "examples", "packs", "tests")

#: A first-party import's first package, and the folder it is looked up in.
PACKAGES = {
    "src": "src",
    "harness": "src/harness",
    # The package's old name, which resolves to the same modules.
    "ptc_agent": "src/harness",
    "mcp_servers": "mcp_servers",
    "plugins": "plugins",
    "scripts": "scripts",
    "tests": "tests",
}

#: Folders beside ``src/packs`` a pack is found in, each pack still imported
#: as ``src.packs.<name>``.
PACK_ROOTS = ("examples/packs", "packs")

_BLOCKS = (ast.If, ast.Try, ast.With, ast.For, ast.While)


def _at(path: Path) -> Path | None:
    """The package folder or module file a dotted path lands on."""
    if path.is_dir():
        return path
    file = path.with_name(path.name + ".py")
    return file if file.is_file() else None


class Tree:
    """The first-party modules under one root, and what each binds."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self._names: dict[Path, frozenset[str] | None] = {}

    def files(self) -> list[Path]:
        return sorted(
            path
            for folder in READ
            for path in (self.root / folder).rglob("*.py")
        )

    def module(self, dotted: str) -> Path | None:
        first, *rest = dotted.split(".")
        found = _at(self.root.joinpath(PACKAGES[first], *rest))
        if found is None and first == "src" and rest[:1] == ["packs"]:
            for pack_root in PACK_ROOTS:
                found = found or _at(self.root.joinpath(pack_root, *rest[1:]))
        return found

    def names(self, module: Path) -> frozenset[str] | None:
        """What a module binds, or ``None`` when it makes names at import."""
        if module not in self._names:
            self._names[module] = self._read_names(module)
        return self._names[module]

    def _read_names(self, module: Path) -> frozenset[str] | None:
        bound: set[str] = set()
        source = module
        if module.is_dir():
            bound.update(
                child.stem
                for child in module.iterdir()
                if child.is_dir() or child.suffix == ".py"
            )
            source = module / "__init__.py"
            if not source.is_file():
                return frozenset(bound)
        text = source.read_text()
        if "globals()" in text or "sys.modules[" in text:
            return None
        return frozenset(bound) if self._bind(ast.parse(text).body, bound) else None

    def _bind(self, body: list[ast.stmt], bound: set[str]) -> bool:
        """Adds the names ``body`` binds; False when one is made at import."""
        for node in body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                if node.name == "__getattr__":
                    return False
                bound.add(node.name)
            elif isinstance(node, ast.Import):
                bound.update((a.asname or a.name).split(".")[0] for a in node.names)
            elif isinstance(node, ast.ImportFrom):
                if any(a.name == "*" for a in node.names):
                    return False
                bound.update(a.asname or a.name for a in node.names)
            elif isinstance(node, (ast.Assign, ast.AnnAssign, ast.AugAssign)):
                targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                bound.update(
                    name.id
                    for target in targets
                    for name in ast.walk(target)
                    if isinstance(name, ast.Name)
                )
            elif isinstance(node, _BLOCKS):
                inner = [*node.body, *node.orelse, *getattr(node, "finalbody", [])]
                for handler in getattr(node, "handlers", []):
                    inner += handler.body
                if not self._bind(inner, bound):
                    return False
        return True

    def findings(self, file: Path) -> list[str]:
        """The imports in ``file`` that name nothing in the tree."""
        where = file.relative_to(self.root).as_posix()
        found = []
        for node in ast.walk(ast.parse(file.read_text())):
            if isinstance(node, ast.Import):
                found += [
                    f"{where}:{node.lineno}: import {alias.name}: no such module"
                    for alias in node.names
                    if alias.name.split(".")[0] in PACKAGES
                    and self.module(alias.name) is None
                ]
            elif isinstance(node, ast.ImportFrom):
                found += self._from(node, file, where)
        return found

    def _from(self, node: ast.ImportFrom, file: Path, where: str) -> list[str]:
        parts = node.module.split(".") if node.module else []
        if node.level:
            # One dot is the file's own package, each further dot its parent.
            package = file.parents[node.level - 1]
            module = _at(package.joinpath(*parts)) if parts else package
            shown = "." * node.level + (node.module or "")
        elif parts and parts[0] in PACKAGES:
            module, shown = self.module(node.module), node.module
        else:
            return []
        if module is None:
            return [f"{where}:{node.lineno}: from {shown} import ...: no such module"]
        bound = self.names(module)
        if bound is None:
            return []
        return [
            f"{where}:{node.lineno}: from {shown} import {alias.name}: no such name"
            for alias in node.names
            if alias.name != "*" and alias.name not in bound
        ]


def _tree(root: Path, files: dict[str, str]) -> Tree:
    for rel, text in files.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    return Tree(root)


_MODULE = {"src/a/__init__.py": "", "src/a/m.py": "X = 1\ndef f(): ...\n"}


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("from src.a.m import X, f", []),
        ("from src.a import m", []),
        ("import src.a.m", []),
        ("from . import m\nfrom .m import X", []),
        ("def late():\n    from src.a.m import Y", ["no such name"]),
        ("from src.a.gone import X", ["no such module"]),
        ("import src.a.gone", ["no such module"]),
        ("from .gone import X", ["no such module"]),
        ("from .m import Y", ["no such name"]),
        ("try:\n    from src.a.m import Y\nexcept ImportError:\n    Y = None", ["no such name"]),
        ("import os\nfrom json import nothing_here", []),
    ],
)
def test_the_check_sees_what_an_import_names(tmp_path, source, expected):
    tree = _tree(tmp_path, {**_MODULE, "src/a/use.py": source})
    found = tree.findings(tmp_path / "src/a/use.py")
    assert [line.rsplit(": ", 1)[1] for line in found] == expected


@pytest.mark.parametrize(
    "module",
    [
        "def __getattr__(name): ...",
        "from os import *",
        "globals().update(X=1)",
    ],
)
def test_a_module_that_makes_names_at_import_is_held_to_existing(tmp_path, module):
    tree = _tree(
        tmp_path,
        {"src/a/m.py": module, "src/a/use.py": "from src.a.m import anything"},
    )
    assert tree.findings(tmp_path / "src/a/use.py") == []


def test_a_pack_outside_src_is_found_under_its_root(tmp_path):
    tree = _tree(
        tmp_path,
        {
            "examples/packs/sample/pack.py": "PACK = 1",
            "src/packs/__init__.py": "",
            "src/use.py": "from src.packs.sample.pack import PACK, OTHER",
        },
    )
    assert [line.rsplit(": ", 1)[1] for line in tree.findings(tmp_path / "src/use.py")] == [
        "no such name"
    ]


def test_every_first_party_import_resolves():
    tree = Tree(REPO_ROOT)
    found = [line for file in tree.files() for line in tree.findings(file)]
    assert not found, (
        "These imports name a module or a name the tree does not have. Point "
        "each at where the code is now:\n" + "\n".join(found)
    )
