"""Run a test as a server whose ``config.yaml`` lists other packs, the packs
on disk staying on disk."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

import pytest

import src.packs as packs
from src.server.services import connector_families


def _reload() -> None:
    packs.load_packs.cache_clear()
    connector_families.registry.cache_clear()


@contextmanager
def packs_running(*names: str) -> Iterator[None]:
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(packs, "get_packs", lambda: names)
        _reload()
        try:
            yield
        finally:
            mp.undo()
            _reload()


@pytest.fixture
def without_finance() -> Iterator[None]:
    """No pack runs; finance is still on disk."""
    with packs_running():
        yield
