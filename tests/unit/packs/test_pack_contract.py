"""The pack contract: what the loader refuses, what loading costs, and where a
pack's routes sit among the server's own."""

from __future__ import annotations

import os
import re
import subprocess
import sys
import types

import pytest

import src.packs as packs
from src.config.pack_roots import DEFAULT_ROOT
from src.packs import PackError, load_packs


@pytest.mark.parametrize("name", ["nope", "", "a.b", "finance.pack", "fin ance"])
def test_a_name_that_is_no_pack_folder_is_refused(deploy, name):
    with pytest.raises(PackError, match="config.yaml lists the pack"):
        deploy(name)


@pytest.mark.parametrize(
    "name", ["Finance", "fin-ance", "_finance", "1finance", "café", "base", "runtime"]
)
def test_a_name_the_web_build_would_not_take_is_refused(deploy, name):
    """The web plugin names packs by ``^[a-z][a-z0-9_]*$`` and reserves
    ``base``; ``runtime`` is the server's own agent part."""
    with pytest.raises(PackError, match="is named after its folder"):
        deploy(name)


@pytest.mark.parametrize(
    ("name", "ok"),
    [
        ("finance", True),
        ("market_data2", True),
        ("Finance", False),
        ("fin-ance", False),
        ("café", False),
        ("base", False),
        ("runtime", False),
        ("__pycache__", False),
    ],
)
def test_a_folder_on_disk_is_a_pack_only_by_the_same_rule(name, ok):
    assert packs._is_pack_name(name) is ok


def test_a_config_naming_no_packs_runs_finance():
    """The config model holds no packs key of its own; the loader reads it."""
    from src.config.models import InfrastructureConfig

    assert "packs" not in InfrastructureConfig.model_fields
    assert packs.packs_listed({}) == ("finance",)
    assert packs.packs_listed({"packs": []}) == ()
    assert packs.packs_listed({"packs": ["finance"]}) == ("finance",)


@pytest.mark.parametrize("listed", ["finance", [1], {"finance": True}])
def test_a_packs_key_that_is_no_list_of_names_is_refused(listed):
    with pytest.raises(PackError, match="list of pack names"):
        packs.packs_listed({"packs": listed})


def test_a_pack_listed_twice_is_refused(deploy):
    with pytest.raises(PackError, match="twice"):
        deploy("finance", "finance")


def test_an_empty_list_loads_nothing(deploy):
    deploy()
    assert load_packs() == ()


def test_a_pack_whose_agent_part_has_another_name_is_refused(monkeypatch):
    """The server hands a pack's turn inputs to the part by the pack's name."""
    from harness.agent.parts import AgentPart

    module = types.ModuleType("src.packs.probe.pack")
    module.PACK = packs.Pack(name="probe", agent=AgentPart(name="other"))
    monkeypatch.setitem(
        sys.modules, "src.packs.probe", types.ModuleType("src.packs.probe")
    )
    monkeypatch.setitem(sys.modules, "src.packs.probe.pack", module)

    with pytest.raises(PackError, match="src/packs/probe/pack.py names its agent part 'other'"):
        packs._load_pack("probe", DEFAULT_ROOT / "probe")


def test_reading_a_pack_imports_none_of_the_server():
    # In a clean interpreter: this process has usually imported the server
    # already. Code with no server beside it reads the pack list too, and so
    # does the drain, which must not build a pack's routes to stop its loops.
    probe = (
        "import sys, src.packs as p\n"
        "packs = p.load_packs()\n"
        "assert [x.name for x in packs] == ['finance'], packs\n"
        "assert [name for name, _ in packs[0].server.turn_starters] == ['PriceMonitorService']\n"
        "loaded = sorted(m for m in sys.modules if m.startswith('src.server'))\n"
        "assert not loaded, loaded[:5]\n"
    )
    # The committed config, not this machine's overlay of it.
    env = {k: v for k, v in os.environ.items() if k != "APP_ENV"}
    done = subprocess.run(
        [sys.executable, "-c", probe],
        capture_output=True,
        text=True,
        timeout=120,
        env=env,
    )
    assert done.returncode == 0, done.stderr


def _sample(path: str) -> str:
    """A request path the route pattern ``path`` matches."""
    path = re.sub(r"\{[^}:]+:path\}", "x/y", path)
    return re.sub(r"\{[^}]+\}", "x", path)


def _could_answer(route, other) -> bool:
    """Whether ``route`` matches a request meant for ``other``."""
    mine, theirs = getattr(route, "methods", None), getattr(other, "methods", None)
    if (mine is None) != (theirs is None):  # one is a WebSocket route
        return False
    if mine is not None and not (mine & theirs):
        return False
    return route.path_regex.match(_sample(other.path)) is not None


def _pack_routes(of) -> list:
    return [
        route
        for pack in of
        if pack.server is not None and pack.server.http is not None
        for router in pack.server.http().routers
        for route in router.routes
    ]


@pytest.mark.pack("finance")
def test_a_packs_routes_come_after_every_base_route():
    from src.server.app.setup import app

    pack_modules = {route.endpoint.__module__ for route in _pack_routes(load_packs())}
    routes = [r for r in app.routes if hasattr(r, "endpoint")]
    of_a_pack = [r.endpoint.__module__ in pack_modules for r in routes]
    assert any(of_a_pack), "the session runs a pack with routes"
    first = of_a_pack.index(True)
    assert all(of_a_pack[first:]), "a pack's routes come after every base route"


def test_no_base_route_and_pack_route_can_answer_the_same_request():
    """Pack routes are included after the server's own, so an overlap would be
    settled silently in the base route's favour, whichever was meant. Every
    pack on disk is checked, whichever the session runs."""
    from src.server.app.setup import app

    added = _pack_routes(packs.available_packs().values())
    assert added, "a pack on disk has routes"
    pack_modules = {route.endpoint.__module__ for route in added}
    base = [
        r
        for r in app.routes
        if hasattr(r, "endpoint") and r.endpoint.__module__ not in pack_modules
    ]
    overlaps = [
        f"{sorted(getattr(b, 'methods', None) or ['WS'])} {b.path} and {p.path}"
        for p in added
        for b in base
        if _could_answer(b, p) or _could_answer(p, b)
    ]
    assert not overlaps, "\n".join(overlaps)
