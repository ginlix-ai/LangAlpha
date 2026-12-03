"""Ratchets on the import boundaries: the agent harness, its public surface,
and the finance area.

The harness (the agent library and what it stands on) is meant to be usable
with no server beside it, so nothing in it should import the server, the
server-backed tools or the data clients. Finance is one product area among
several the same base can carry, so nothing outside it should import it: a
build without finance must not need to cut it out of generic files.

The agent package names the modules the layers above may import
(``PUBLIC_MODULES`` in ``harness/__init__.py``); the rest are its own. The
server, tools and packs still reach into those, and
``HARNESS_INTERNAL_IMPORTS`` counts it by importer and by area of the package,
so the total for each importer and area cannot grow. A row shrinks when a facade or a public module takes the
place of deep imports, and is then lowered. Adding a module to
``PUBLIC_MODULES`` is a decision about the package's contract, not a way to
make a count go down. Tests and scripts are not counted: tests reach
internals on purpose, and scripts are operators' tools.

The harness boundary holds, with no exception: a crossing found there is a
design to fix, never a row to add. Have the caller pass in what the harness
needs, give it to the agent through an agent part
(``harness/agent/parts.py``), or read it from the process's host
(``harness/agent/host.py``). ``test_harness_alone.py`` holds the same
boundary at run time, for imports a parse cannot see.

The finance boundary does not hold yet. Its table is today's crossings by
file with exact counts, compared by equality in both directions: a new
crossing fails until it is listed, and a repaired one fails until its row is
deleted, so the table only shrinks. Before adding a row, look for the
registration point that would let the finance code name itself to the
generic code instead: ``src/packs`` holds the contract, and
``src/packs/finance/pack.py`` what finance registers.

Inside the server, ``src/server/contracts`` is the bottom: the vocabulary
every domain shares imports only the configuration, the shared utils,
observability, the harness's public modules and itself, with no exception.
``src/server/ports``, the seams every domain calls, may also import the
database layer and the contracts, and holds the same way.
``DATABASE_UPWARD`` holds the database layer's imports of what sits above it
in the finance table's shape, so it only shrinks, and
``PORTS_THROUGH_DATABASE`` a port's imports of a database file listed there.

A pack reaches the server through ``src/server/pack_api`` (its
``PUBLIC_MODULES``, and ``ALSO_PUBLIC`` beside it), so the base can move the
code behind a name without breaking a pack it never sees, and takes from a
pack API module only the names its ``__all__`` lists. ``PACK_BASE_IMPORTS``
counts a pack's other imports of the base by pack and area in the finance
table's shape, so it only shrinks; finance's imports of ``FINANCE_PATHS`` are
finance importing finance and are not counted. A pack outside ``src`` imports
nothing under ``src`` but the surface, the harness's public modules and its
own code, with no exception, and the base never imports the pack API.
"""

from __future__ import annotations

import ast
import functools
from collections import Counter
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SRC = REPO_ROOT / "src"

#: The harness: the agent library, its old name's alias, and the packages it
#: stands on.
HARNESS_ROOTS = ("harness", "ptc_agent", "llms", "config", "utils", "observability")

#: What the harness must not reach, by the first package under ``src``.
ABOVE_HARNESS = ("server", "tools", "data_client", "packs")

#: The agent package, whose public surface ``HARNESS_INTERNAL_IMPORTS`` holds.
AGENT_PACKAGE = "harness"

#: The layers whose imports into the package's own modules are counted.
SURFACE_IMPORTERS = ("server", "tools", "packs")

#: (importer, area of the agent package) -> imports of modules not in
#: ``PUBLIC_MODULES``. An area is the package's first two levels
#: (``core.sandbox``, ``agent.middleware``).
HARNESS_INTERNAL_IMPORTS: Counter[tuple[str, str]] = Counter({
    ("packs", "agent.limits"): 1,
    ("packs", "agent.middleware"): 16,
    ("packs", "agent.pending_calls"): 1,
    ("packs", "agent.provenance"): 4,
    ("packs", "agent.state"): 1,
    ("packs", "agent.turn"): 1,
    ("packs", "core.sandbox"): 1,
    ("server", "agent.agent"): 2,
    ("server", "agent.backends"): 22,
    ("server", "agent.claude_code"): 40,
    ("server", "agent.filesystem_routes"): 1,
    ("server", "agent.limits"): 1,
    ("server", "agent.main_state"): 1,
    ("server", "agent.memo"): 7,
    ("server", "agent.middleware"): 112,
    ("server", "agent.prompts"): 5,
    ("server", "agent.provenance"): 5,
    ("server", "agent.state"): 1,
    ("server", "agent.subagents"): 15,
    ("server", "agent.tools"): 9,
    ("server", "agent.transcript"): 24,
    ("server", "core.claude_code_clis"): 5,
    ("server", "core.claude_code_managed"): 3,
    ("server", "core.mcp_composite"): 1,
    ("server", "core.mcp_sanitize"): 15,
    ("server", "core.mcp_schema"): 1,
    ("server", "core.path_fold"): 4,
    ("server", "core.sandbox"): 109,
    ("tools", "agent.backends"): 2,
    ("tools", "agent.limits"): 1,
    ("tools", "agent.middleware"): 11,
    ("tools", "agent.pending_calls"): 1,
    ("tools", "agent.tools"): 2,
    ("tools", "agent.transcript"): 1,
})

#: Finance, as paths under ``src``; a directory ends in ``/``. A finance file
#: found later is claimed by adding it here, which turns the generic files
#: importing it into crossings to list below.
FINANCE_PATHS = (
    "data_client/",
    "packs/finance/",
    "server/app/bars.py",
    "server/app/calendar.py",
    "server/app/chart_annotations.py",
    "server/app/insights.py",
    "server/app/logos.py",
    "server/app/market_data.py",
    "server/app/market_data_ws.py",
    "server/app/mcp_brokerages.py",
    "server/app/news.py",
    "server/app/orders.py",
    "server/app/portfolio.py",
    "server/app/sec_proxy.py",
    "server/app/thread_market_watch.py",
    "server/app/trading_permission.py",
    "server/app/watchlist.py",
    "server/models/calendar.py",
    "server/models/chart_layer.py",
    "server/models/chart_view.py",
    "server/models/market_data.py",
    "server/models/market_insight.py",
    "server/models/news.py",
    "server/models/orders.py",
    "server/services/brokerage_capabilities.py",
    "server/services/brokerage_orders/",
    "server/services/brokerage_tool_overlays.py",
    "server/services/brokerages.py",
    "server/services/cache/",
    "server/services/egress/order_ledger.py",
    "server/services/insight_service.py",
    "server/services/market_data_feed.py",
    "server/services/market_targets/",
    "server/services/news_refresh_service.py",
    "server/services/orders/",
    "server/services/price_monitor.py",
    "server/services/symbol_search.py",
    "server/services/trading_permission.py",
    "server/services/trading_rule.py",
    "server/services/wakeups/placed.py",
    "server/services/wakeups/price_reading.py",
    "server/utils/chart_selection_context.py",
    "server/utils/chart_view_context.py",
    "tools/chart_annotation/",
    "tools/market_data/",
    "tools/market_watch/",
    "tools/sec/",
    "tools/wakeups/orders.py",
    "tools/wakeups/price.py",
)

#: Pack roots this repository carries outside ``src``. A pack there is imported
#: as ``src.packs.<name>`` like any other, and is held to what a pack copied
#: from it may rely on: the harness's public modules, and no other pack.
OUTSIDE_PACK_ROOTS = (REPO_ROOT / "examples" / "packs",)

#: The base a pack imports, by the first package under ``src``.
PACK_BASE = ("server", "tools", "utils", "config", "llms", "observability", "data_client")

#: The server's surface for packs, as a path under ``src``.
PACK_API = "server/pack_api/"

#: (pack, area of the base) -> the import statements in the pack's files that
#: reach a base module other than the pack API's, ``ALSO_PUBLIC`` or, for
#: finance, ``FINANCE_PATHS``. An area is the package and, in the server and
#: the tools, its first subpackage. What they import is shaped by one product
#: area and left off the pack API so as not to make it contract; a count
#: falls as that code moves into its pack.
PACK_BASE_IMPORTS: Counter[tuple[str, str]] = Counter({
    ("finance", "config"): 5,
    ("finance", "llms"): 2,
    ("finance", "server.models"): 8,
    ("finance", "server.services"): 5,
    ("finance", "tools.wakeups"): 3,
})

#: generic file -> imports of finance modules.
FINANCE_CROSSINGS: Counter[str] = Counter({
    "src/server/app/artifacts/records.py": 1,
    "src/server/models/chat.py": 2,
    "src/server/models/workflow.py": 1,
})

#: What ``src/server/contracts`` may import besides the harness's public
#: modules, as paths under ``src``: the configuration, the shared utils,
#: observability, and itself.
CONTRACTS_REACH = ("config/", "utils/", "observability/", "server/contracts/")

#: What ``src/server/ports`` may import besides the harness's public modules:
#: what the contracts may, the database layer, and itself.
PORTS_REACH = CONTRACTS_REACH + ("server/database/", "server/ports/")

#: What the database layer sits beneath, as the walker's paths under ``src``:
#: the server's domains, every server package that reads the database or
#: reaches a domain, and the tools and packs.
ABOVE_DATABASE = (
    "server/services/",
    "server/handlers/",
    "server/app/",
    "server/dependencies/",
    "server/ports/",
    "server/models/",
    "server/agent_files/",
    "server/agent_runtime/",
    "server/auth/",
    "server/preview_proxy/",
    "server/ssh_gateway/",
    "tools/",
    "packs/",
)

#: database file -> imports of what ``ABOVE_DATABASE`` names. The rows of
#: ``src.packs`` (``home_fold``, ``mcp_servers``, ``runs/alerts``) and of the
#: wakeup kinds (``wakeups/arm``, ``wakeups/contract``) are by design: a read
#: a pack's table joins, or a kind a pack adds, asks the running packs, on the
#: database's own cursor. Every other row is a crossing to repair.
DATABASE_UPWARD: Counter[str] = Counter({
    "src/server/database/automation_executions.py": 1,
    "src/server/database/chat_attachments.py": 1,
    "src/server/database/computer.py": 2,
    "src/server/database/drive/texts.py": 1,
    "src/server/database/drive/uploads.py": 1,
    "src/server/database/egress_grants.py": 6,
    "src/server/database/home_fold.py": 1,
    "src/server/database/mcp_servers.py": 2,
    "src/server/database/plugins.py": 1,
    "src/server/database/runs/alerts.py": 2,
    "src/server/database/runs/command_runs.py": 2,
    "src/server/database/runs/lifecycle.py": 1,
    "src/server/database/user.py": 2,
    "src/server/database/wakeups/arm.py": 1,
    "src/server/database/wakeups/contract.py": 2,
    "src/server/database/workspace.py": 2,
    "src/server/database/workspace_file_uploads.py": 1,
})

#: port file -> imports of a database file in ``DATABASE_UPWARD``. Ports may
#: import the database layer, so a port reaches a domain at one remove through
#: such a file, which ``test_ports_import_nothing_above_them`` cannot see.
PORTS_THROUGH_DATABASE: Counter[str] = Counter()


def _is_finance(rel: str) -> bool:
    return any(
        rel.startswith(path) if path.endswith("/") else rel == path
        for path in FINANCE_PATHS
    )


@functools.cache
def _sources() -> dict[str, Path]:
    return {
        path.relative_to(SRC).as_posix(): path
        for path in sorted(SRC.rglob("*.py"))
    }


def _module_of(rel: str) -> str:
    """The dotted module a file under ``src`` is (a package's ``__init__`` is
    the package)."""
    parts = rel[: -len(".py")].split("/")
    if parts[-1] == "__init__":
        parts.pop()
    return ".".join(parts)


@functools.cache
def _modules() -> dict[str, str]:
    """Dotted module name (no ``src.`` prefix) -> file under ``src``."""
    return {_module_of(rel): rel for rel in _sources()}


def _split(dotted: str) -> tuple[str | None, str]:
    """The file a dotted name lands in (``None`` outside ``src``), and the
    rest of the name past that module.

    ``from pkg import name`` may name a submodule or an attribute, so the name
    is tried whole first and then shortened to the module that holds it.
    """
    dotted = dotted.removeprefix("src.")
    modules = _modules()
    rest: list[str] = []
    while dotted:
        if dotted in modules:
            return modules[dotted], ".".join(reversed(rest))
        dotted, _, last = dotted.rpartition(".")
        rest.append(last)
    return None, ""


def _resolve(dotted: str) -> str | None:
    """The file a dotted name lands in, or ``None`` outside ``src``."""
    return _split(dotted)[0]


@functools.cache
def _imports(rel: str) -> tuple[frozenset[str], ...]:
    """Per import statement in the file, the files under ``src`` it reaches."""
    return _imports_in(_sources()[rel].read_text(), rel)


def _imports_in(source: str, rel: str) -> tuple[frozenset[str], ...]:
    """``_imports`` over source text, as if it were the file ``rel``.

    Every import statement counts wherever it sits (under ``TYPE_CHECKING``,
    in a function, in a ``try``), since each is a dependency a reader takes on.
    """
    statements = []
    for names in _imported(source, rel):
        reached = frozenset(
            target
            for target in map(_resolve, names)
            if target is not None and target != rel
        )
        if reached:
            statements.append(reached)
    return tuple(statements)


def _imported(source: str, rel: str) -> list[list[str]]:
    """Per import statement in ``source``, read as the file ``rel`` under
    ``src``, the dotted names it imports."""
    tree = ast.parse(source, filename=rel)
    package = rel.split("/")[:-1]
    statements = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                base = package[: len(package) - (node.level - 1)]
                module = ".".join(base + ([node.module] if node.module else []))
            else:
                module = node.module or ""
            # ``from .. import server`` leaves no module part when the dots
            # reach ``src`` itself, and the alias is then the module.
            names = [
                f"{module}.{alias.name}" if module else alias.name
                for alias in node.names
            ]
        else:
            continue
        statements.append(names)
    return statements


def _compare(found: Counter, allowed: Counter, table: str, new_hint: str) -> None:
    new, stale = found - allowed, allowed - found
    msg = []
    if new:
        msg.append(f"NEW crossings ({new_hint}): {dict(new)}")
    if stale:
        msg.append(
            f"Stale rows in {table}: the crossing was repaired, so lower or "
            f"delete them: {dict(stale)}"
        )
    assert not msg, "\n".join(msg)


@pytest.mark.parametrize(
    ("rel", "source", "target"),
    [
        ("utils/error_text.py", "import src.server.app.setup", "server/app/setup.py"),
        ("utils/error_text.py", "import src.server.app.setup as s", "server/app/setup.py"),
        ("utils/error_text.py", "from src.server.app import setup", "server/app/setup.py"),
        ("utils/error_text.py", "from server.app import setup", "server/app/setup.py"),
        ("utils/cache/slot_guard.py", "from . import throttle", "utils/cache/throttle.py"),
        ("utils/error_text.py", "from ..server.app import setup", "server/app/setup.py"),
        ("utils/error_text.py", "from .. import server", "server/__init__.py"),
        ("utils/cache/slot_guard.py", "from ... import tools", "tools/__init__.py"),
        (
            "utils/error_text.py",
            "from typing import TYPE_CHECKING\n"
            "if TYPE_CHECKING:\n    from src.server.app import setup\n",
            "server/app/setup.py",
        ),
        (
            "utils/error_text.py",
            "def f():\n    from src.server.app import setup\n",
            "server/app/setup.py",
        ),
        (
            "utils/error_text.py",
            "try:\n    from src.server.app import setup\nexcept ImportError:\n    pass\n",
            "server/app/setup.py",
        ),
    ],
)
def test_the_walker_sees_every_import_form(rel, source, target):
    reached = set().union(*_imports_in(source, rel))
    assert target in reached


def test_the_finance_paths_exist():
    sources = _sources()
    missing = [
        path
        for path in FINANCE_PATHS
        if not (
            any(rel.startswith(path) for rel in sources)
            if path.endswith("/")
            else path in sources
        )
    ]
    assert not missing, f"FINANCE_PATHS names nothing under src/: {missing}"


def test_the_harness_imports_nothing_above_it():
    found: Counter[tuple[str, str]] = Counter()
    for rel in _sources():
        if rel.split("/")[0] not in HARNESS_ROOTS:
            continue
        for reached in _imports(rel):
            for above in {target.split("/")[0] for target in reached}:
                if above in ABOVE_HARNESS:
                    found[(f"src/{rel}", above)] += 1
    assert not found, (
        "The harness runs with no server beside it, so it imports nothing "
        "above it; have the caller pass in what this needs, give it through "
        f"an agent part, or read it from the host: {dict(found)}"
    )


def test_the_layers_above_reach_no_further_into_the_agent_package():
    from harness import PUBLIC_MODULES

    found: Counter[tuple[str, str]] = Counter()
    for rel in _sources():
        importer = rel.split("/")[0]
        if importer not in SURFACE_IMPORTERS:
            continue
        for reached in _imports(rel):
            areas = {
                ".".join(module.split(".")[1:3])
                for module in map(_module_of, reached)
                if module.split(".")[0] == AGENT_PACKAGE
                and module not in PUBLIC_MODULES
            }
            for area in areas:
                found[(importer, area)] += 1
    _compare(
        found,
        HARNESS_INTERNAL_IMPORTS,
        "HARNESS_INTERNAL_IMPORTS",
        "import what the area offers through a public module, or give the area "
        "a facade; widening PUBLIC_MODULES is a contract decision of its own",
    )


def test_nothing_outside_finance_imports_finance():
    found: Counter[str] = Counter()
    for rel in _sources():
        if _is_finance(rel):
            continue
        for reached in _imports(rel):
            if any(_is_finance(target) for target in reached):
                found[f"src/{rel}"] += 1
    _compare(
        found,
        FINANCE_CROSSINGS,
        "FINANCE_CROSSINGS",
        "generic code names no product area; let the finance code register "
        "itself with the generic code, or move the file into FINANCE_PATHS if "
        "it is finance",
    )


def _pack_surface() -> frozenset[str]:
    """The base modules a pack may import, as files under ``src``."""
    from src.server.pack_api import ALSO_PUBLIC, PUBLIC_MODULES

    modules = _modules()
    return frozenset(
        modules[name.removeprefix("src.")] for name in (*PUBLIC_MODULES, *ALSO_PUBLIC)
    )


@functools.cache
def _seam_exports() -> dict[str, frozenset[str]]:
    """Each pack API module, as a file under ``src``, -> the names its
    ``__all__`` lists, read from its source."""
    from src.server.pack_api import PUBLIC_MODULES

    modules = _modules()
    exports = {}
    for name in PUBLIC_MODULES:
        rel = modules[name.removeprefix("src.")]
        tree = ast.parse(_sources()[rel].read_text(), filename=rel)
        exports[rel] = frozenset(
            listed
            for node in tree.body
            if isinstance(node, ast.Assign)
            and any(isinstance(t, ast.Name) and t.id == "__all__" for t in node.targets)
            for listed in ast.literal_eval(node.value)
        )
    return exports


def _unexported(target: str, rest: str) -> bool:
    """Whether an import takes from a pack API module a name its ``__all__``
    does not list: what the module itself imports, such as the server module
    behind it, is not the module's to offer."""
    exports = _seam_exports().get(target)
    return exports is not None and bool(rest) and rest.split(".")[0] not in exports


@functools.cache
def _pack_names() -> frozenset[str]:
    """Every pack on disk, under ``src`` or an outside root."""
    return frozenset(
        path.parent.name
        for root in (SRC / "packs", *OUTSIDE_PACK_ROOTS)
        for path in root.glob("*/pack.py")
    )


def _base_area(target: str) -> str | None:
    """The area of the base a file under ``src`` is in, or None outside it."""
    parts = _module_of(target).split(".")
    if parts[0] not in PACK_BASE:
        return None
    return ".".join(parts[:2]) if parts[0] in ("server", "tools") else parts[0]


def _outside_pack_findings(source: str, rel: str, packs: frozenset[str]) -> list[str]:
    """The imports of a pack outside ``src`` that reach anything under ``src``
    (or the harness's old name) but the pack surface, the harness's public
    modules and the pack's own code, and the names it takes from a pack API
    module that the module does not export. ``rel`` is the file under its
    pack root, so its first part is the pack."""
    from harness import PUBLIC_MODULES

    own = rel.split("/")[0]
    surface = _pack_surface()
    found = []
    for names in _imported(source, f"packs/{rel}"):
        for dotted in names:
            parts = dotted.removeprefix("src.").split(".")
            if parts[0] == "packs" and len(parts) > 1 and parts[1] in packs:
                if parts[1] != own:
                    found.append(f"{rel}: {dotted}")
                continue
            target, rest = _split(dotted)
            if target is None:
                # The standard library or a dependency.
                continue
            public = target in surface or (
                parts[0] == AGENT_PACKAGE and _module_of(target) in PUBLIC_MODULES
            )
            if not public or _unexported(target, rest):
                found.append(f"{rel}: {dotted}")
    return found


def _pack_crossings(source: str, rel: str) -> tuple[Counter[str], list[str]]:
    """For a file of a pack under ``src``: its import statements that reach a
    base module beyond the pack surface, by area, and the names it takes from
    a pack API module that the module does not export."""
    pack = rel.split("/")[1]
    surface = _pack_surface()
    areas: Counter[str] = Counter()
    unexported = []
    for names in _imported(source, rel):
        reached = set()
        for dotted in names:
            target, rest = _split(dotted)
            if target is None or target == rel:
                continue
            if _unexported(target, rest):
                unexported.append(f"{rel}: {dotted}")
            reached.add(target)
        for area in {
            area
            for target in reached
            if not (pack == "finance" and _is_finance(target))
            and target not in surface
            and (area := _base_area(target)) is not None
        }:
            areas[area] += 1
    return areas, unexported


#: Imports a pack must not make, with the pack API module's own name held to
#: its ``__all__``.
_REFUSED_PACK_IMPORTS = (
    "from src.server.pack_api.runtime import _runtime",
    "from src.server.pack_api.db import Any",
    "from src.server.pack_api.runtime import Any",
)

#: What a pack may import, to show the checks pass the surface itself.
_ALLOWED_PACK_IMPORTS = (
    "from src.server.pack_api.db import get_db_connection",
    "from src.server.pack_api import db",
    "import src.server.pack_api.db",
    "from src.server.pack_api.runtime import long_term_store",
    "from src.packs import Pack",
)


@pytest.mark.parametrize("source", _REFUSED_PACK_IMPORTS)
def test_a_pack_takes_from_a_pack_api_module_only_what_it_exports(source):
    _areas, unexported = _pack_crossings(source, "packs/finance/probe.py")
    assert unexported
    assert _outside_pack_findings(source, "example/probe.py", _pack_names())


@pytest.mark.parametrize("source", _ALLOWED_PACK_IMPORTS)
def test_a_pack_imports_the_pack_api_by_the_names_it_lists(source):
    assert _pack_crossings(source, "packs/finance/probe.py") == (Counter(), [])
    assert not _outside_pack_findings(source, "example/probe.py", _pack_names())


@pytest.mark.parametrize(
    "source",
    [
        "import ptc_agent.agent.middleware.utils",
        "from ptc_agent import AgentBuilder",
        "import ptc_agent",
        "from src.observability import tracing",
        "import src.observability.tracing",
        "from harness.agent.middleware import utils",
        "from src.server import runtime",
        "from src.server.pack_api import PUBLIC_MODULES",
        "from src.packs.finance import pack",
        "from src.data_client import registry",
    ],
)
def test_a_pack_outside_src_is_refused_what_is_not_on_its_surface(source):
    assert _outside_pack_findings(source, "example/probe.py", _pack_names())


@pytest.mark.parametrize(
    "source",
    [
        "import fastapi",
        "from harness.agent.wire import store_label",
        "from src.packs.example import reading_list",
        "from . import reading_list",
        "from .reading_list import PACK",
        "from src.config.features import FeatureSpec",
    ],
)
def test_a_pack_outside_src_may_import_its_surface_and_its_own_code(source):
    assert not _outside_pack_findings(source, "example/probe.py", _pack_names())


def test_a_packs_import_of_observability_is_counted():
    areas, _ = _pack_crossings("from src.observability import tracing", "packs/finance/probe.py")
    assert areas == Counter({"observability": 1})


def test_a_pack_outside_src_reaches_only_the_pack_api_and_the_harness_public_modules():
    packs = _pack_names()
    scanned, found = 0, []
    for root in OUTSIDE_PACK_ROOTS:
        for path in sorted(root.rglob("*.py")):
            scanned += 1
            found += _outside_pack_findings(
                path.read_text(), path.relative_to(root).as_posix(), packs
            )
    assert scanned, f"no pack source under {OUTSIDE_PACK_ROOTS}"
    assert not found, (
        "A pack imports the server through src/server/pack_api (its "
        "PUBLIC_MODULES and ALSO_PUBLIC, and of each module the names its "
        "__all__ lists), the harness's public modules (PUBLIC_MODULES in "
        f"harness), its own code and nothing else under src: {found}"
    )


def test_packs_reach_the_server_through_its_pack_api():
    found: Counter[tuple[str, str]] = Counter()
    unexported: list[str] = []
    for rel, path in _sources().items():
        parts = rel.split("/")
        if parts[0] != "packs" or len(parts) < 3:
            continue
        areas, taken = _pack_crossings(path.read_text(), rel)
        found.update({(parts[1], area): n for area, n in areas.items()})
        unexported += taken
    assert not unexported, (
        "a pack takes from a pack API module only the names its __all__ "
        f"lists, never what the module itself imports: {unexported}"
    )
    _compare(
        found,
        PACK_BASE_IMPORTS,
        "PACK_BASE_IMPORTS",
        "import it from src/server/pack_api; if the name is not there and a "
        "pack with nothing to do with markets could want it, add it to the "
        "seam module for what the pack is doing",
    )


def test_the_base_does_not_import_the_pack_api():
    found = sorted(
        f"src/{rel} -> src/{target}"
        for rel in _sources()
        if not rel.startswith("packs/")
        for reached in _imports(rel)
        for target in reached
        if target.startswith(PACK_API)
    )
    assert not found, (
        "src/server/pack_api is the server's surface for packs; the base "
        f"imports the module behind the name instead: {found}"
    )


def test_every_pack_api_module_is_listed_and_exports_what_it_names():
    import importlib

    from src.server.pack_api import ALSO_PUBLIC, PUBLIC_MODULES

    package = SRC / PACK_API
    on_disk = {
        f"src.{_module_of(path.relative_to(SRC).as_posix())}"
        for path in package.glob("*.py")
        if path.name != "__init__.py"
    }
    assert on_disk == set(PUBLIC_MODULES), (
        "PUBLIC_MODULES in src/server/pack_api lists its modules: "
        f"unlisted {sorted(on_disk - set(PUBLIC_MODULES))}, "
        f"missing {sorted(set(PUBLIC_MODULES) - on_disk)}"
    )
    # Reading the lists imports nothing, so the package imports none of its
    # modules.
    assert not _imports(f"{PACK_API}__init__.py")

    modules = _modules()
    missing = [name for name in ALSO_PUBLIC if name.removeprefix("src.") not in modules]
    assert not missing, f"ALSO_PUBLIC names no module under src: {missing}"

    unexported = []
    for name in PUBLIC_MODULES:
        module = importlib.import_module(name)
        exported = getattr(module, "__all__", None)
        if not exported:
            unexported.append(f"{name}: no __all__")
            continue
        unexported += [
            f"{name}.{attr}" for attr in exported if not hasattr(module, attr)
        ]
    assert not unexported, f"a pack API module names what it does not export: {unexported}"


def test_contracts_import_nothing_above_them():
    from harness import PUBLIC_MODULES

    found = sorted(
        f"src/{rel} -> src/{target}"
        for rel in _sources()
        if rel.startswith("server/contracts/")
        for reached in _imports(rel)
        for target in reached
        if not target.startswith(CONTRACTS_REACH)
        and _module_of(target) not in PUBLIC_MODULES
    )
    assert not found, (
        "src/server/contracts is the vocabulary every domain of the server "
        "shares, so it imports no domain; move what it needs down beside it, "
        f"or keep the module in the domain that owns it: {found}"
    )


def test_ports_import_nothing_above_them():
    from harness import PUBLIC_MODULES

    found = sorted(
        f"src/{rel} -> src/{target}"
        for rel in _sources()
        if rel.startswith("server/ports/")
        for reached in _imports(rel)
        for target in reached
        if not target.startswith(PORTS_REACH)
        and _module_of(target) not in PUBLIC_MODULES
    )
    assert not found, (
        "src/server/ports holds the seams every domain of the server calls, "
        "so it imports no domain; move what it needs down beside it, or keep "
        f"the module in the domain that owns it: {found}"
    )


def test_the_database_reaches_no_further_into_the_domains():
    found: Counter[str] = Counter()
    for rel in _sources():
        if not rel.startswith("server/database/"):
            continue
        for reached in _imports(rel):
            if any(target.startswith(ABOVE_DATABASE) for target in reached):
                found[f"src/{rel}"] += 1
    _compare(
        found,
        DATABASE_UPWARD,
        "DATABASE_UPWARD",
        "the database layer sits beneath the domains; move the shared piece "
        "into src/server/contracts or have the caller pass it in",
    )


def test_ports_reach_no_domain_through_the_database():
    upward = {row.removeprefix("src/") for row in DATABASE_UPWARD}
    found: Counter[str] = Counter()
    for rel in _sources():
        if not rel.startswith("server/ports/"):
            continue
        for reached in _imports(rel):
            if reached & upward:
                found[f"src/{rel}"] += 1
    _compare(
        found,
        PORTS_THROUGH_DATABASE,
        "PORTS_THROUGH_DATABASE",
        "the database file imports a domain, so the port reaches it; read what "
        "the port needs from a database file that imports none, or keep the "
        "code in the domain",
    )
