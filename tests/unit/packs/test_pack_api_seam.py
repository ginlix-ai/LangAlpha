"""The pack API's modules stay light and hold names only, and a pack speaks
under its own name alone.

The server imports some seam modules for every pack on disk, running or not
(the types behind ``wakeup_handlers``, ``connector_families``,
``outbox_alerts``, ``comment_anchors``, ``home_fold`` and ``command_outbox``),
so each of those loads nothing past the modules it re-exports from, and none
of the server's application, its request handlers, Redis, or (where the type's
own module does not need them) a database pool or FastAPI. A seam module is
names alone (a docstring, imports, ``__all__``), so a pack depends on the base's
code and never on code of the seam's own; ``runtime`` is the one exception,
since its handles are read when asked.

A pack's refusal codes and feed events are typed ``<pack>.<name>``, and the
namespace is the pack's own: every call a pack makes to ``pack_refusal`` or
``publish_pack_event`` names its own pack, as a literal or a constant of its own
bound to one.
"""

from __future__ import annotations

import ast
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from src.server.pack_api import PUBLIC_MODULES
from tests.unit.test_layer_boundaries import OUTSIDE_PACK_ROOTS, REPO_ROOT, SRC

#: What no seam module the server imports for a pack that does not run may
#: load.
FORBIDDEN = (
    "src.server.app",
    "src.server.handlers",
    "redis",
    "src.utils.cache",
    "src.server.database.pool",
    "psycopg_pool",
    "fastapi",
)

#: Seam module -> what of ``FORBIDDEN`` the type's own module already needs.
#: A refusal is an ``HTTPException``; an alert's owed SQL and a fold's run on
#: the database's own modules, which hold the pool.
NEEDED_BY_THE_TYPE = {
    "src.server.pack_api.wakeup_kinds": (),
    "src.server.pack_api.connectors": ("fastapi",),
    "src.server.pack_api.alerts": ("fastapi", "src.server.database.pool", "psycopg_pool"),
    "src.server.pack_api.anchors": (),
    "src.server.pack_api.home_fold": ("fastapi", "src.server.database.pool", "psycopg_pool"),
    "src.server.pack_api.commands": (),
}

#: Seam modules that may define functions: handles read when asked.
ACCESSOR_MODULES = ("src.server.pack_api.runtime",)

#: Each call a pack makes into its namespace -> where its pack argument sits.
NAMESPACED_CALLS = {"pack_refusal": 0, "publish_pack_event": 1}


def _seam_file(module: str) -> Path:
    return SRC.parent / (module.replace(".", "/") + ".py")


def _sources_of(module: str) -> list[str]:
    """The modules a seam module re-exports from."""
    tree = ast.parse(_seam_file(module).read_text())
    return sorted(
        {
            node.module
            for node in tree.body
            if isinstance(node, ast.ImportFrom)
            and node.module
            and node.module != "__future__"
        }
    )


_LOAD = r"""
import importlib, json, sys
seam, sources = sys.argv[1], sys.argv[2:]
for name in sources:
    importlib.import_module(name)
before = set(sys.modules)
importlib.import_module(seam)
print(json.dumps({"added": sorted(set(sys.modules) - before), "loaded": sorted(sys.modules)}))
"""


@pytest.mark.parametrize("seam", sorted(NEEDED_BY_THE_TYPE))
def test_a_seam_module_the_server_imports_for_every_pack_stays_light(seam):
    # A fresh interpreter: what this one already loaded would hide the cost.
    done = subprocess.run(
        [sys.executable, "-c", _LOAD, seam, *_sources_of(seam)],
        cwd=REPO_ROOT,
        env={**os.environ, "PYTHON_DOTENV_DISABLED": "1", "PYTHONPATH": str(REPO_ROOT)},
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert done.returncode == 0, done.stderr[-4000:]
    result = json.loads(done.stdout.strip().splitlines()[-1])

    assert set(result["added"]) <= {"src.server", "src.server.pack_api", seam}, (
        f"{seam} loads more than the modules it re-exports from: {result['added']}"
    )
    refused = tuple(p for p in FORBIDDEN if p not in NEEDED_BY_THE_TYPE[seam])
    heavy = sorted(
        name
        for name in result["loaded"]
        if any(name == p or name.startswith(f"{p}.") for p in refused)
    )
    assert not heavy, (
        f"{seam} is imported for a pack that does not run, so it imports little "
        f"beyond its types: {heavy}"
    )


def test_every_seam_module_the_server_imports_for_every_pack_is_held():
    assert set(NEEDED_BY_THE_TYPE) <= set(PUBLIC_MODULES)


def _code_of_its_own(module: str, source: str) -> list[str]:
    """What a seam module holds besides a docstring, imports and ``__all__``
    (and, in an accessor module, functions and imports kept for types)."""
    tree = ast.parse(source)
    accessors = module in ACCESSOR_MODULES
    found = []
    for index, node in enumerate(tree.body):
        if index == 0 and isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant):
            continue
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            continue
        if isinstance(node, ast.Assign) and [
            getattr(t, "id", None) for t in node.targets
        ] == ["__all__"]:
            continue
        if accessors and isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        if (
            accessors
            and isinstance(node, ast.If)
            and ast.unparse(node.test) == "TYPE_CHECKING"
            and all(isinstance(n, (ast.Import, ast.ImportFrom)) for n in node.body)
            and not node.orelse
        ):
            continue
        found.append(f"{module}:{node.lineno} {type(node).__name__}")
    return found


@pytest.mark.parametrize("module", sorted(PUBLIC_MODULES))
def test_a_seam_module_holds_names_and_no_code_of_its_own(module):
    assert not _code_of_its_own(module, _seam_file(module).read_text())


def test_the_code_check_sees_code_in_a_seam_module():
    source = (
        '"""A seam."""\nfrom a import b as b\nLIMIT = 3\ndef f():\n    return 1\n'
        '__all__ = ["b"]\n'
    )
    probe = "src.server.pack_api.probe"
    assert _code_of_its_own(probe, source) == [f"{probe}:3 Assign", f"{probe}:4 FunctionDef"]


# --- a pack's namespace is its own -----------------------------------------------


def _pack_files() -> dict[str, dict[str, Path]]:
    """Each pack on disk -> its modules, by dotted name under ``src.packs``."""
    packs: dict[str, dict[str, Path]] = {}
    for root in (SRC / "packs", *OUTSIDE_PACK_ROOTS):
        for marker in sorted(root.glob("*/pack.py")):
            folder = marker.parent
            modules = packs.setdefault(folder.name, {})
            for path in sorted(folder.rglob("*.py")):
                parts = list(path.relative_to(root).with_suffix("").parts)
                if parts[-1] == "__init__":
                    parts.pop()
                modules[".".join(["src", "packs", *parts])] = path
    return packs


def _strings(tree: ast.Module) -> dict[str, str]:
    """A module's top-level names bound to a string literal."""
    found = {}
    for node in tree.body:
        targets = (
            node.targets
            if isinstance(node, ast.Assign)
            else [node.target]
            if isinstance(node, ast.AnnAssign) and node.value is not None
            else []
        )
        value = getattr(node, "value", None)
        if isinstance(value, ast.Constant) and isinstance(value.value, str):
            found |= {t.id: value.value for t in targets if isinstance(t, ast.Name)}
    return found


def _bound_imports(tree: ast.Module, module: str, is_package: bool) -> dict[str, str]:
    """Names a module binds by importing, -> the dotted name they stand for."""
    package = module if is_package else module.rpartition(".")[0]
    bound = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            base = node.module or ""
            if node.level:
                anchor = package.rsplit(".", node.level - 1)[0] if node.level > 1 else package
                base = f"{anchor}.{base}" if base else anchor
            for alias in node.names:
                bound[alias.asname or alias.name] = f"{base}.{alias.name}"
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.asname:
                    bound[alias.asname] = alias.name
    return bound


def _namespace_misuses(pack: str, modules: dict[str, Path], root: Path = REPO_ROOT) -> list[str]:
    """Every call in the pack's modules to a namespaced function whose pack
    argument is not the pack's own name, placed relative to ``root``."""
    trees = {name: ast.parse(path.read_text()) for name, path in modules.items()}
    strings = {name: _strings(tree) for name, tree in trees.items()}

    def own_constant(dotted: str) -> str | None:
        holder, _, attr = dotted.rpartition(".")
        return strings.get(holder, {}).get(attr)

    found = []
    for name, tree in trees.items():
        path = modules[name]
        bound = _bound_imports(tree, name, path.name == "__init__.py")
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            called = getattr(node.func, "id", None) or getattr(node.func, "attr", None)
            if called not in NAMESPACED_CALLS:
                continue
            at = NAMESPACED_CALLS[called]
            arg = node.args[at] if len(node.args) > at else None
            if isinstance(arg, ast.Constant):
                value = arg.value
            elif isinstance(arg, ast.Name):
                value = strings[name].get(arg.id) or (
                    own_constant(bound[arg.id]) if arg.id in bound else None
                )
            elif isinstance(arg, ast.Attribute) and isinstance(arg.value, ast.Name):
                holder = bound.get(arg.value.id)
                value = own_constant(f"{holder}.{arg.attr}") if holder else None
            else:
                value = None
            if value != pack:
                where = f"{path.relative_to(root)}:{node.lineno}"
                found.append(f"{where} {called}({ast.unparse(arg) if arg else '?'})")
    return found


def test_a_pack_refuses_and_publishes_under_its_own_name_alone():
    packs = _pack_files()
    # The scan sees the packs on disk, the sample's calls among them.
    assert "example" in packs, packs
    misuses = [
        found for pack, modules in packs.items() for found in _namespace_misuses(pack, modules)
    ]
    assert not misuses, (
        "a pack's refusal codes and feed events are under its own name; pass "
        f"the pack's name as a literal or a constant of the pack's bound to one: {misuses}"
    )


@pytest.mark.parametrize(
    ("files", "found"),
    [
        # Another pack's name.
        ({"src.packs.notes.routes": 'raise pack_refusal("finance", "full", "Full.")\n'}, 1),
        # A name the module computes.
        (
            {
                "src.packs.notes.routes": (
                    "def f(pack):\n    raise pack_refusal(pack, 'full', 'Full.')\n"
                )
            },
            1,
        ),
        # A constant of another value.
        (
            {
                "src.packs.notes.feed": (
                    'PACK = "finance"\n'
                    "async def f(u):\n    await publish_pack_event(u, PACK, 'saved')\n"
                )
            },
            1,
        ),
        # The pack's own name, written out, bound here, or bound in another
        # module of the pack and read as an attribute or imported by name.
        (
            {
                "src.packs.notes.names": 'PACK = "notes"\n',
                "src.packs.notes.routes": (
                    "from src.packs.notes import names\n"
                    "from .names import PACK as OWN\n"
                    "HERE = 'notes'\n"
                    "raise pack_refusal('notes', 'a', 'A.')\n"
                    "raise pack_refusal(HERE, 'b', 'B.')\n"
                    "raise pack_refusal(names.PACK, 'c', 'C.')\n"
                    "raise pack_refusal(OWN, 'd', 'D.')\n"
                    "async def f(u):\n    await publish_pack_event(u, names.PACK, 'e')\n"
                ),
            },
            0,
        ),
    ],
    ids=["another-pack", "computed", "other-constant", "own-name"],
)
def test_the_namespace_check_sees_a_pack_speak_for_another(tmp_path, files, found):
    modules = {}
    for name, text in files.items():
        path = tmp_path / f"{name.rpartition('.')[2]}.py"
        path.write_text(text)
        modules[name] = path
    misuses = _namespace_misuses("notes", modules, root=tmp_path)
    assert len(misuses) == found, misuses
