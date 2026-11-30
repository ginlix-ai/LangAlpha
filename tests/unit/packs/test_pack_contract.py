"""The pack contract: what the loader refuses, what loading costs, and where a
pack's routes sit among the server's own."""

from __future__ import annotations

import re
import subprocess
import sys

import pytest

import src.packs as packs
from src.packs import PackError, load_packs


@pytest.fixture
def listed(monkeypatch):
    """Load packs as if ``config.yaml`` listed the given names."""

    def _list(*names: str) -> None:
        monkeypatch.setattr(packs, "get_packs", lambda: names)
        load_packs.cache_clear()

    yield _list
    load_packs.cache_clear()


@pytest.mark.parametrize("name", ["nope", "", "a.b", "finance.pack", "fin ance"])
def test_a_name_that_is_no_pack_folder_is_refused(listed, name):
    listed(name)
    with pytest.raises(PackError, match="config.yaml lists the pack"):
        load_packs()


def test_a_pack_listed_twice_is_refused(listed):
    listed("finance", "finance")
    with pytest.raises(PackError, match="twice"):
        load_packs()


def test_an_empty_list_loads_nothing(listed):
    listed()
    assert load_packs() == ()


def test_loading_a_pack_imports_none_of_the_server():
    # In a clean interpreter: this process has usually imported the server
    # already. Code with no server beside it reads the pack list too, and a
    # pack that imported its routers on load would start the whole app there.
    probe = (
        "import sys, src.packs as p\n"
        "assert [x.name for x in p.load_packs()] == ['finance'], p.load_packs()\n"
        "loaded = sorted(m for m in sys.modules if m.startswith('src.server'))\n"
        "assert not loaded, loaded[:5]\n"
    )
    subprocess.run(
        [sys.executable, "-c", probe],
        capture_output=True,
        text=True,
        timeout=120,
        check=True,
    )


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


def test_no_base_route_and_pack_route_can_answer_the_same_request():
    """Pack routes are included after the server's own, so an overlap would be
    settled silently in the base route's favour, whichever was meant."""
    from src.server.app.setup import app

    pack_modules = {
        route.endpoint.__module__
        for pack in load_packs()
        if pack.server is not None
        for router in pack.server().routers
        for route in router.routes
    }
    routes = [r for r in app.routes if hasattr(r, "endpoint")]
    of_a_pack = [r.endpoint.__module__ in pack_modules for r in routes]
    assert any(of_a_pack), "the default config lists a pack with routes"
    first = of_a_pack.index(True)
    assert all(of_a_pack[first:]), "a pack's routes come after every base route"

    base, added = routes[:first], routes[first:]
    overlaps = [
        f"{sorted(getattr(b, 'methods', None) or ['WS'])} {b.path} and {p.path}"
        for p in added
        for b in base
        if _could_answer(b, p) or _could_answer(p, b)
    ]
    assert not overlaps, "\n".join(overlaps)
