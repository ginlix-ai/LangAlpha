"""A hand-off pair's clear and its phantom resolver: a clear on a run that
took several of one thread's watches in tears down under the newest, as the
report's own executor does; and the resolver's revalidation after its script
fails closed."""

from __future__ import annotations

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from src.server.contracts import handoff_keys as keys
from src.server.services.report_back.handoff import core, phantoms
from tests.unit.server.handlers.chat.redis_fakes import (
    FakeCache,
    analyst_payload,
    seed_dispatched,
)

HOME, ANALYST, USER, RUN = "cos-1", "ptc-1", "u-1", "run-1"


@pytest.fixture
def ledger():
    """Run ``RUN`` took the watches in ``run_gens``; the analyst's thread
    has rows for ``thread_gens``; no run is live."""
    state = SimpleNamespace(run_gens={"g-a", "g-b"}, thread_gens={"g-a", "g-b"})

    async def run_has(run_id, gen):
        return run_id == RUN and gen in state.run_gens

    async def thread_has(thread_id, gen):
        return gen in state.thread_gens

    with (
        patch("src.server.database.runs.lifecycle.run_has_dispatch_gen", run_has),
        patch("src.server.database.runs.lifecycle.thread_has_dispatch_gen", thread_has),
        patch("src.server.database.runs.lifecycle.get_active_run", AsyncMock(return_value=None)),
    ):
        yield state


def _clear(run_id: str | None, gen: str) -> dict:
    return {
        "hook_outbox_id": "job-wc",
        "hook_type": "watch_clear",
        "payload": analyst_payload(ANALYST, user_id=USER, error_wake=False, dispatch_gen=gen),
        "run_id": run_id,
        "attempts": 1,
        "ordering_key": HOME,
    }


async def _run_clear(cache, job: dict) -> None:
    @asynccontextmanager
    async def _owned(job_id, attempts):
        yield True

    with (
        patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache),
        patch("src.server.database.runs.outbox.fenced_job_guard", _owned),
    ):
        await core._exec_watch_clear(job)


@pytest.mark.asyncio
async def test_a_clear_covers_the_newest_watch_its_run_took(ledger):
    """The run took watches A and B from one Home; its clear carries A. B is
    the run's own, so the clear covers it: the pair falls instead of waiting
    out the origin's TTL."""
    cache = FakeCache()
    seed_dispatched(cache, HOME, [ANALYST], USER)
    cache.kv[keys.origin_key(ANALYST)]["dispatch_gen"] = "g-b"

    await _run_clear(cache, _clear(RUN, "g-a"))

    assert ANALYST not in cache.client.sets.get(keys.watch_key(HOME), set())
    assert ANALYST not in cache.client.sets.get(keys.user_pending_key(USER), set())
    assert keys.origin_key(ANALYST) not in cache.kv


@pytest.mark.asyncio
async def test_a_clear_never_covers_a_watch_its_run_did_not_take(ledger):
    """A newer watch C belongs to the run that admitted it: the clear stays
    fenced and the pair stays C's."""
    cache = FakeCache()
    seed_dispatched(cache, HOME, [ANALYST], USER)
    cache.kv[keys.origin_key(ANALYST)]["dispatch_gen"] = "g-c"
    ledger.thread_gens.add("g-c")

    await _run_clear(cache, _clear(RUN, "g-a"))

    assert ANALYST in cache.client.sets[keys.watch_key(HOME)]
    assert cache.kv[keys.origin_key(ANALYST)]["dispatch_gen"] == "g-c"
    assert keys.rb_resolved_key(ANALYST) not in cache.client.sets


@pytest.mark.asyncio
async def test_a_failed_read_after_the_script_puts_the_pair_back(ledger):
    """The revalidation after the script cannot read: a START may have raced
    it, so the memberships go back and the receipt lifts, as the read before
    the script suppresses on a failure. A watch kept for nothing waits out
    the origin's TTL; one dropped under its reader loses the report-back."""
    cache = FakeCache()
    seed_dispatched(cache, HOME, [ANALYST], USER)
    cache.kv[keys.origin_key(ANALYST)]["dispatch_gen"] = "g-b"
    reads = iter([False])

    async def thread_has(thread_id, gen):
        if next(reads, None) is None:
            raise RuntimeError("db down")
        return False

    with patch("src.server.database.runs.lifecycle.thread_has_dispatch_gen", thread_has):
        resolved = await phantoms.resolve_orphaned_watch(
            cache, ANALYST, HOME, USER, fencer_gen="g-b"
        )

    assert resolved == (False, None)
    assert ANALYST in cache.client.sets[keys.watch_key(HOME)]
    assert ANALYST in cache.client.sets[keys.user_pending_key(USER)]
    assert "g-b" not in cache.client.sets.get(keys.rb_resolved_key(ANALYST), set())
