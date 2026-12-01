"""Run a test as a deployment of other packs, or with other agent parts.

``deploy`` is the one way a test runs a given set of packs: it points
``config.yaml``'s list (and, for a made-up pack, the packs on disk) at what
the test names and installs their agent parts as a process does where it
starts. Everything the server derives from the packs is keyed on them, so
nothing else needs resetting. ``installing`` installs agent parts alone, for
a test of the agent rather than of a deployment.

The root ``conftest.py`` registers this module as a plugin, so every test
can ask for these fixtures by name.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from contextlib import ExitStack, contextmanager
from types import MappingProxyType

import pytest

import src.packs as packs
from ptc_agent.agent import parts
from src.packs import Pack


@contextmanager
def _running(names: tuple[str, ...], on_disk: Sequence[Pack] | None) -> Iterator[None]:
    with pytest.MonkeyPatch.context() as mp:
        before = parts.installed(), parts.absent()
        if on_disk is not None:
            made = MappingProxyType({pack.name: pack for pack in on_disk})
            mp.setattr(packs, "available_packs", lambda: made)
        mp.setattr(packs, "get_packs", lambda: names)
        packs.load_packs.cache_clear()
        try:
            parts.install(packs.agent_parts(), absent=packs.absent_agent_parts())
            yield
        finally:
            parts.install(before[0], absent=before[1])
            mp.undo()
            packs.load_packs.cache_clear()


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
def without_finance(deploy) -> None:
    """No pack runs; finance is still on disk."""
    deploy()


@pytest.fixture
def installing() -> Iterator[Callable[..., None]]:
    """``parts.install`` for one test, then the session's parts again."""
    before = parts.installed(), parts.absent()
    yield parts.install
    parts.install(before[0], absent=before[1])
