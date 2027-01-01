"""Run a test as a deployment of other packs, or with other agent parts.

``deploy`` is the one way a test runs a given set of packs: it points
``config.yaml``'s list (and, for a made-up pack, the packs on disk) at what
the test names and installs their agent parts as a process does where it
starts. Everything the server derives from the packs is keyed on them, so
nothing else needs resetting. ``installing`` installs agent parts alone, for
a test of the agent rather than of a deployment, and leaves the session's
host; ``hosting`` installs another host of the agents, such as ``Host()`` for
an agent with no application behind it; ``alone`` does both, for the agent as
a process that installs nothing builds it.

The root ``conftest.py`` registers this module as a plugin, so every test
can ask for these fixtures by name.

Sessions. The suite runs as the deployment ``config.yaml`` names, or as the
one ``LANGALPHA_TEST_PACKS`` names (comma-separated, empty for none), which
is fixed for the session::

    uv run pytest tests/unit/                          # config.yaml's packs
    LANGALPHA_TEST_PACKS= uv run pytest tests/unit/    # no pack

CI runs both. A deployment with no pack is a working agent, so a test passes
in both sessions unless it is about a pack: mark one that asserts what a pack
adds (its tools, routes, subagents, skills, wakeup kinds, or the whole
product's agent or prompt) ``@pytest.mark.pack("finance")``, at the narrowest
level that holds (a param, a test, a class, or the module's ``pytestmark``),
and it is skipped in a session that does not run that pack. A generic test
that only uses a pack's names as its example derives its expectation from
what the session runs instead. A test that runs packs for its own duration
with ``deploy`` is not marked: it carries its own. ``runs`` answers whether
the deployment runs a pack, for a generic test whose expectation differs.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from contextlib import ExitStack, contextmanager
from types import MappingProxyType

import pytest

import src.packs as packs
from harness.agent import parts
from harness.agent.host import Host, host, install_host
from src.packs import Pack
from src.server.agent_runtime import install_agent_runtime


@contextmanager
def _running(names: tuple[str, ...], on_disk: Sequence[Pack] | None) -> Iterator[None]:
    with pytest.MonkeyPatch.context() as mp:
        before = parts.installed(), parts.absent(), host()
        if on_disk is not None:
            made = MappingProxyType({pack.name: pack for pack in on_disk})
            mp.setattr(packs, "available_packs", lambda: made)
        mp.setattr(packs, "get_packs", lambda: names)
        packs.load_packs.cache_clear()
        try:
            install_agent_runtime()
            yield
        finally:
            parts.install(before[0], absent=before[1])
            install_host(before[2])
            mp.undo()
            packs.load_packs.cache_clear()


def runs(name: str) -> bool:
    """Whether the deployment the test runs as (the session's, or one
    ``deploy`` set) runs the pack ``name``. For a generic test whose
    expectation differs with what the deployment runs; a test about the pack
    is marked instead."""
    return name in packs.get_packs()


@pytest.fixture
def deploy() -> Iterator[Callable[..., None]]:
    """``deploy(*names, on_disk=None)`` runs the packs ``names`` until the
    test ends, in that order; ``on_disk`` replaces the packs on disk. A later
    call replaces an earlier one."""
    with ExitStack() as stack:

        def _deploy(*names: str, on_disk: Sequence[Pack] | None = None) -> None:
            stack.enter_context(_running(names, on_disk))

        yield _deploy


@pytest.fixture
def made_up(deploy) -> Callable[..., None]:
    """Put the given packs on disk, the first ``running`` of them listed in
    ``config.yaml`` in that order (all of them by default)."""

    def _load(*made: Pack, running: int | None = None) -> None:
        listed = made if running is None else made[:running]
        deploy(*(p.name for p in listed), on_disk=made)

    return _load


@pytest.fixture
def without_finance(deploy) -> None:
    """No pack runs; finance is still on disk."""
    deploy()


@pytest.fixture
def installing() -> Iterator[Callable[..., None]]:
    """``parts.install`` for one test, then the session's parts again."""
    before = parts.installed(), parts.absent()
    yield parts.install
    parts.install(before[0], absent=before[1])


@pytest.fixture
def alone() -> Iterator[None]:
    """No agent part and ``Host()`` for one test, then the session's parts
    and host again."""
    before = parts.installed(), parts.absent(), host()
    parts.install(())
    install_host(Host())
    try:
        yield
    finally:
        parts.install(before[0], absent=before[1])
        install_host(before[2])


@pytest.fixture
def hosting() -> Iterator[Callable[[Host], None]]:
    """``install_host`` for one test, then the session's host again."""
    before = host()
    yield install_host
    install_host(before)


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Skips an item marked ``pack(...)`` with a pack this session does not run.

    A skip rather than a deselect, so a session's report counts what it left
    out and why.
    """
    running = set(packs.get_packs())
    on_disk = packs.available_packs()
    for item in items:
        for mark in item.iter_markers("pack"):
            if not mark.args:
                raise pytest.UsageError(f"{item.nodeid}: pack() names no pack")
            for name in mark.args:
                # A typo would otherwise skip the test in every session.
                if name not in on_disk:
                    raise pytest.UsageError(
                        f"{item.nodeid}: pack({name!r}) names no pack on disk"
                    )
            missing = [name for name in mark.args if name not in running]
            if missing:
                item.add_marker(
                    pytest.mark.skip(
                        reason=f"needs the {missing[0]} pack, which this session does not run"
                    )
                )
                break
