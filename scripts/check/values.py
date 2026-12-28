"""Which files hold a value that a change to another file gives them at import.

A constant, a class field, a re-exported name and what a decorator builds are
made when a module is imported, not in a test, so testmon does not connect them
to one. This follows them by name, from the file that changed to each file that
imports the name and on through what that file makes of it.

A name stands for its value. The same name with ``()`` stands for what calling
it does, which matters where something calls it at import, and for a function
that caches: a test handed the cached result never ran the function.
"""

from __future__ import annotations

import ast
import hashlib
import re
from collections import defaultdict
from collections.abc import Iterable

# What a module does at import that binds no name: a call that registers
# something, say. Every file that imports the module relies on it.
EFFECT = "*"
# Something new that runs at import, and so may fail. A file that imports the
# module at its top fails to load; one that does so in a function fails in a test.
NEW = "+"
_FUNCTION = (ast.FunctionDef, ast.AsyncFunctionDef)


def describe(path: str, data: bytes) -> dict | None:
    """What a Python file makes at import: ``names``, each with a digest and the
    names it is made from; ``bound``, the origin of each name it imports;
    ``late``, the origins only its functions import; ``cached``, each name those
    that cache import, with its origin; ``alias``, each name that is another; and
    ``added``, each object decorators add to, as a route does to its router, with a
    digest of what they add."""
    if not path.endswith(".py"):
        return None
    try:
        tree = ast.parse(data)
    except (SyntaxError, ValueError):
        return {"names": {EFFECT: [hashlib.sha1(data).hexdigest(), []]}, "bound": {}, "late": [], "cached": [], "alias": {}, "added": {}}
    lines = data.splitlines()
    parts: dict[str, list[tuple[str, set[str]]]] = defaultdict(list)
    bound: dict[str, str] = {}
    alias = {node.targets[0].id: node.value.id for node in tree.body
             if isinstance(node, ast.Assign) and isinstance(node.value, ast.Name) and isinstance(node.targets[0], ast.Name)}
    for node in tree.body:
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            bound.update(_origins(node, path))
        elif isinstance(node, _FUNCTION):
            _function(node, parts, lines)
        elif isinstance(node, ast.ClassDef):
            _class(node, parts, lines)
        elif not (isinstance(node, ast.Pass) or _is_text(node)):
            # An if or a try binds what is inside it, imports and functions included.
            inner = {}
            for n in ast.walk(node):
                if isinstance(n, (ast.Import, ast.ImportFrom)):
                    inner.update(_origins(n, path))
            bound.update(inner)
            made = {n.id for n in ast.walk(node) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store)}
            made |= {n.name for n in ast.walk(node) if isinstance(n, (*_FUNCTION, ast.ClassDef))} | inner.keys()
            for name in made or {EFFECT}:
                parts[name].append((ast.dump(node), _uses([node]) - {name}))
    caching = [n for n in ast.walk(tree) if isinstance(n, _FUNCTION) and _caches(n)]
    late = {origin for _, origin in _imported([tree], path)} - {*bound.values()}
    cached = _imported(caching, path) - bound.items()
    # The rest are local names and builtins.
    known = {*parts, *bound, *(n for n, _ in cached)}
    known |= {n.split(".")[0] for n in known}
    known |= {f"{n}()" for n in known if not n.endswith("()")}
    names = {
        name: [hashlib.sha1("\n".join(d for d, _ in found).encode()).hexdigest()[:16], sorted(known & set().union(*(u for _, u in found)))]
        for name, found in parts.items()
    }
    return {"names": names, "bound": bound, "late": sorted(late), "cached": sorted(cached), "alias": alias, "added": _added(tree)}


def _added(tree: ast.Module) -> dict[str, str]:
    modules = {(a.asname or a.name).split(".")[0] for n in tree.body if isinstance(n, ast.Import) for a in n.names}
    added = defaultdict(list)
    for node in tree.body:
        for decorator in getattr(node, "decorator_list", ()):
            at = decorator.func if isinstance(decorator, ast.Call) else decorator
            if isinstance(at, ast.Attribute):
                while isinstance(at, ast.Attribute):
                    at = at.value
                if isinstance(at, ast.Name) and at.id not in modules:
                    signature = _signature(node) if isinstance(node, _FUNCTION) else []
                    added[at.id].append(f"{node.name} {_dump([decorator, *signature])}")
    return {name: hashlib.sha1("\n".join(what).encode()).hexdigest()[:16] for name, what in added.items()}


def _imported(nodes: list[ast.AST], path: str) -> set[tuple[str, str]]:
    found = (n for node in nodes for n in ast.walk(node) if isinstance(n, (ast.Import, ast.ImportFrom)))
    return {pair for n in found for pair in _origins(n, path).items()}


def _function(node, parts, lines: list[bytes]) -> None:
    # The signature, which a schema or a test may read without a call, and the
    # docstring when a decorator may read it.
    read = [*node.decorator_list, *(node.body[:1] if node.decorator_list and _is_text(node.body[0]) else ())]
    called = {f"{name}()" for name in _names(node.decorator_list)} | ({f"{node.name}()"} if _caches(node) else set())
    parts[node.name].append((_dump([*read, *_signature(node)]), _uses([*read, *_signature(node)]) | called))
    parts[f"{node.name}()"].append((_text(node, lines), _uses([node.args, *node.body])))


def _class(node: ast.ClassDef, parts, lines: list[bytes]) -> None:
    methods = [n for n in node.body if isinstance(n, _FUNCTION)]
    made = [*node.bases, *node.keywords, *node.decorator_list, *(n for n in node.body if n not in methods)]
    decorators = [d for n in (node, *methods) for d in n.decorator_list]
    made += [part for m in methods if m.decorator_list for part in (*m.decorator_list, *(m.body[:1] if _is_text(m.body[0]) else ()))]
    signatures = [part for m in methods for part in _signature(m)]
    # Not the types of a plain method, which hardly any test reads and which would
    # make a change to a common type pick most of the suite.
    read = [part for m in methods for part in (_signature(m) if m.decorator_list else [*m.args.defaults, *filter(None, m.args.kw_defaults)])]
    called = {f"{name}()" for name in _names(decorators)} | ({f"{node.name}()"} if any(map(_caches, methods)) else set())
    offers = [m.name for m in methods]
    parts[node.name].append(("\n".join([_dump([*made, *signatures]), *offers]), _uses([*made, *read]) | called))
    inherited = {f"{name}()" for name in _names(node.bases)}
    parts[f"{node.name}()"].append(("\n".join(_text(m, lines) for m in methods), _uses(methods) | inherited))


def _signature(node) -> list[ast.AST]:
    return [node.args, *([node.returns] if node.returns else [])]


def _caches(node) -> bool:
    return any("cache" in ast.dump(d) for d in node.decorator_list)


def _is_text(node: ast.AST) -> bool:
    return isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant)


def _dump(nodes: Iterable[ast.AST]) -> str:
    return "\n".join(ast.dump(n) for n in nodes)


def _text(node, lines: list[bytes]) -> str:
    """Its source, comments and all: quicker to take than a dump of a whole body."""
    return b"\n".join(lines[node.lineno - 1 : node.end_lineno]).decode(errors="replace")


def _names(nodes: Iterable[ast.AST]) -> set[str]:
    return {n.id for node in nodes for n in ast.walk(node) if isinstance(n, ast.Name)}


def _uses(nodes: Iterable[ast.AST]) -> set[str]:
    """The names some code uses; with ``()`` those it calls or hands to a call."""
    used: set[str] = set()
    waiting = [(node, False) for node in nodes]
    while waiting:
        node, called = waiting.pop()
        if isinstance(node, ast.Name):
            used.add(node.id)
            if called:
                used.add(f"{node.id}()")
        called = called or isinstance(node, ast.Call)
        waiting.extend((child, called) for child in ast.iter_child_nodes(node))
    return used


def _origins(node: ast.Import | ast.ImportFrom, path: str) -> dict[str, str]:
    """Each name an import binds, and the dotted name it stands for."""
    if isinstance(node, ast.Import):
        # ``import a.b`` binds ``a`` and is about ``a.b``.
        return {a.asname or a.name: a.name for a in node.names}
    package = path.removesuffix(".py").split("/")[:-1]
    base = package[: len(package) - node.level + 1] if node.level else []
    module = ".".join([*base, *([node.module] if node.module else [])])
    return {(a.asname or a.name) if a.name != "*" else f"*{module}": f"{module}.{a.name}" for a in node.names}


def module_names(path: str) -> set[str]:
    """The names a file is imported by: ``src/`` and each package folder in
    ``libs/`` are on the path beside the root."""
    module = path.removesuffix(".py").removesuffix("/__init__")
    return {name.replace("/", ".") for name in (module, re.sub(r"^(src|libs/[^/]+)/", "", module))}


def changed_names(was: dict, now: dict | None) -> set[str]:
    """The names whose value or behavior another version of a file may change,
    and NEW when more runs at import. A name that is only new is used by nobody yet."""
    before = {**{n: d for n, (d, _) in was["names"].items()}, **was["bound"]}
    after = {**{n: d for n, (d, _) in now["names"].items()}, **now["bound"]} if now else {}
    changed = {n for n, made in before.items() if after.get(n) != made} | added_to(was, now)
    if EFFECT in after and EFFECT not in before:
        changed.add(EFFECT)
    if now and any(n in now["bound"] or f"{n.removesuffix('()')}()" not in after for n in after.keys() - before.keys()):
        changed.add(NEW)
    return changed


def added_to(was: dict | None, now: dict | None) -> set[str]:
    """The objects another version of a file adds something else to."""
    one, other = (code["added"] if code else {} for code in (was, now))
    return {name for name in one.keys() | other.keys() if one.get(name) != other.get(name)}


class Holders:
    """The files that hold a value, over every Python file's description."""

    def __init__(self, files: dict[str, dict]) -> None:
        self.files = files
        self.modules = {m: path for path in files for m in module_names(path)}
        self.binders: dict[str, set[tuple[str, str]]] = defaultdict(set)  # origin: (file, its name there)
        self.importers: dict[str, set[str]] = defaultdict(set)  # origin: files, by an import anywhere
        self.late: dict[str, set[str]] = defaultdict(set)  # origin: files, by an import in a function
        self.inside: dict[str, set[str]] = defaultdict(set)  # module: the origins in it
        self.users: dict[tuple[str, str], set[str]] = defaultdict(set)  # (file, name): what is made from it
        for path, code in files.items():
            for name, origin in (*code["cached"], *code["bound"].items()):
                self.binders[origin].add((path, name))
            for origin in (*code["late"], *code["bound"].values()):
                self.importers[origin].add(path)
                self.inside[origin.rpartition(".")[0]].add(origin)
            for origin in code["late"]:
                self.late[origin].add(path)
            for name, other in code["alias"].items():
                self.users[path, f"{other}()"].add(f"{name}()")
            # ``import a.b`` is used as ``a``.
            whole = defaultdict(set)
            for n in (*code["bound"], *(n for n, _ in code["cached"])):
                if "." in n and not n.startswith("*"):
                    whole[n.split(".")[0]].add(n)
            for name, (_, uses) in code["names"].items():
                for used in uses:
                    self.users[path, used].add(name)
                    root = used.removesuffix("()")
                    for module in whole.get(root, ()):
                        self.users[path, module + used[len(root):]].add(name)

    def home(self, path: str, name: str) -> tuple[str, str] | None:
        """The file that makes an object ``path`` imports, and its name there."""
        module, _, there = self.files[path]["bound"].get(name, "").rpartition(".") if path in self.files else ("", "", "")
        return (self.modules[module], there) if module in self.modules else None

    def of(self, path: str, names: Iterable[str] | None = None) -> set[str]:
        """The files that hold one of these values of ``path``, or any it makes.
        ``path`` may be new: a file may have tried to import it before."""
        code = self.files.get(path, {"names": {}, "bound": {}})
        waiting = [(path, n) for n in (names if names is not None else {*code["names"], *code["bound"], EFFECT})]
        seen, holding = set(), set()
        while waiting:
            file, name = at = waiting.pop()
            if at in seen:
                continue
            seen.add(at)
            if name == NEW:
                for module in module_names(file):
                    for origin in (module, *self.inside.get(module, ())):
                        holding |= self.late.get(origin, set())
                continue
            root = name.removesuffix("()")
            call = name[len(root):]
            if not call:
                holding.add(file)
            # A bare call at import often sets up the whole app, and following what
            # its functions do would pick every test for most changes.
            waiting.extend((file, user) for user in self.users.get(at, ()) if not (call and user == EFFECT))
            if not call and root != EFFECT:
                waiting.extend((file, user) for user in self.users.get((file, f"{root}()"), ()))
            code = self.files.get(file, {"names": {}, "bound": {}, "cached": []})
            imported = code["bound"].get(root)
            if imported in self.modules or (imported is None and root not in code["names"] and any(n == root for n, _ in code["cached"])):
                continue  # a module it imports or a function's own import, neither a value of its own
            for module in module_names(file):
                origins = set(self.inside.get(module, ()) if root == EFFECT else (f"{module}.{root}", f"{module}.*"))
                # What imports the whole module uses what it makes, or re-exports.
                if imported is None or file.endswith("/__init__.py"):
                    origins.add(module)
                for origin in origins:
                    if not call:
                        holding |= self.importers.get(origin, set())
                    for importer, bound in self.binders.get(origin, ()):
                        # Through ``import *`` a name keeps its own.
                        waiting.append((importer, (root if bound.startswith("*") else bound) + call))
        return holding
