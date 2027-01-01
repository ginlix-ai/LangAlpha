"""Hand-off report-back execution path (outbox-executor model, v4 2.3).

``execute_report_back`` runs one durable ``report_back`` outbox job: it POSTs
the summary turn (with a job-deterministic request_key), persists the
dispatched run id for crash-resume, and holds the job open — lease-heartbeated
— until the summary run's row reaches terminal. Per-thread ordering is enforced
by the outbox claim query's ordering-key gate (DB-level, exercised in E2E);
these tests lock the executor's half: dispatch idempotency, teardown paths,
and the hold-until-terminal contract.
"""

from __future__ import annotations

import asyncio
import uuid
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.server.services.report_back.handoff import core
from src.server.services.report_back import notify_turn
from src.server.contracts import handoff_keys as keys
from src.server.services.report_back.handoff import executor, leases, phantoms, pointer, reserve, status, wake
from tests.unit.server.handlers.chat.redis_fakes import (
    FakeCache as _FakeCache,
    analyst_payload,
    origin as _origin,
    seed_dispatched as _seed_dispatched,
)


def _job(
    analyst: str, job_id: str = "job-1", ordering_key: str = "cos-1", **payload_extra
) -> dict:
    return {
        "hook_outbox_id": job_id,
        "hook_type": "report_back",
        "payload": analyst_payload(analyst, **payload_extra),
        "run_id": "ptc-run-1",
        "attempts": 1,
        "ordering_key": ordering_key,
    }


def _run_row(status: str) -> dict:
    return {"conversation_response_id": "rb-run", "status": status}


class _ExecHarness:
    """Patches every collaborator of execute_report_back in one place."""

    def __init__(
        self,
        cache: _FakeCache,
        *,
        post_result=("dispatched", "rb-run"),
        run_statuses=("completed",),
        lease_ok=True,
        guard_owned=True,
        thread_busy=False,
        messages=((), False, False),
    ):
        self.cache = cache
        # What the run sent the dispatching thread: none unless a test says.
        self.messages = AsyncMock(return_value=messages)
        self.mark_as_report = AsyncMock()
        self.park = AsyncMock(return_value=thread_busy)
        self.away = AsyncMock(return_value=False)
        self.post = AsyncMock(return_value=post_result)
        self.get_run = AsyncMock(side_effect=[_run_row(s) if s else None for s in run_statuses])
        self.extend_lease = AsyncMock(return_value=lease_ok)
        self.merge_payload = AsyncMock(return_value=True)
        self.requeue = AsyncMock(return_value="pending")
        self.guard_owned = guard_owned
        self.guard_entries = 0
        # The fenced transaction's cursor, which a closing message is marked
        # on, in a savepoint of its connection's transaction.
        @asynccontextmanager
        async def _savepoint():
            yield

        self.cur = SimpleNamespace(connection=SimpleNamespace(transaction=_savepoint))

        harness = self

        @asynccontextmanager
        async def _guard(job_id, attempts):
            harness.guard_entries += 1
            yield SimpleNamespace(cur=harness.cur) if harness.guard_owned else None

        self.fenced_guard = _guard

    def patches(self):
        return [
            patch("src.utils.cache.redis_cache.get_cache_client", return_value=self.cache),
            patch.object(executor, "_post_report_back", self.post),
            patch("src.server.database.runs.lifecycle.get_run", self.get_run),
            # Idle unless a test says otherwise, so the job is not parked.
            patch.object(notify_turn, "park_while_thread_busy", self.park),
            # Its computer answers unless a test says otherwise.
            patch.object(notify_turn, "park_while_computer_away", self.away),
            patch("src.server.database.runs.outbox.extend_job_lease", self.extend_lease),
            patch("src.server.database.runs.outbox.merge_job_payload", self.merge_payload),
            patch("src.server.database.runs.outbox.requeue_job_with_key", self.requeue),
            patch("src.server.database.runs.outbox.fenced_job_guard", self.fenced_guard),
            # No hand-off waits on the analyst's thread.
            patch(
                "src.server.database.runs.steers.has_live_hand_off",
                AsyncMock(return_value=False),
            ),
            # The run admitted only the generation its report carries.
            patch(
                "src.server.database.runs.lifecycle.run_has_dispatch_gen",
                AsyncMock(return_value=False),
            ),
            patch.object(notify_turn, "_TERMINAL_POLL", 0.0),
            patch.object(executor, "_messages_to_dispatcher", self.messages),
            patch(
                "src.server.database.agent_messages.mark_as_report", self.mark_as_report
            ),
        ]

    async def run(self, job: dict) -> None:
        import contextlib

        with contextlib.ExitStack() as stack:
            for p in self.patches():
                stack.enter_context(p)
            await executor.execute_report_back(job)


# ---------------------------------------------------------------------------
# clear_handoff_report_back — full per-pair teardown
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_clear_tears_down_all_per_pair_state():
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])
    cache.kv[keys.rb_run_key(dispatcher, analyst)] = {"run_id": "rb-1"}

    await pointer.clear_handoff_report_back(cache, analyst, dispatcher)

    assert keys.origin_key(analyst) not in cache.kv
    assert keys.rb_run_key(dispatcher, analyst) not in cache.kv
    assert analyst not in cache.client.sets.get(keys.watch_key(dispatcher), set())
    assert analyst not in cache.client.sets.get("handoff_user_pending:u-1", set())


@pytest.mark.asyncio
async def test_clear_without_dispatcher_thread_id_only_deletes_origin():
    cache = _FakeCache()
    cache.kv[keys.origin_key("ptc-1")] = _origin("ptc-1")

    await pointer.clear_handoff_report_back(cache, "ptc-1", None)

    assert keys.origin_key("ptc-1") not in cache.kv


@pytest.mark.asyncio
async def test_clear_teardown_is_one_atomic_script_then_drained_record():
    """The whole gen-gated teardown is ONE Lua eval (a separate compare-then-
    pipeline would race a concurrent reserve()); the drained-run record
    follows in its own best-effort pipeline, never interleaved."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])
    cache.kv[keys.rb_run_key(dispatcher, analyst)] = {"run_id": "rb-1"}

    batches: list[list[str]] = []
    orig_pipeline = cache.client.pipeline

    def _recording_pipeline(transaction: bool = True):
        pipe = orig_pipeline(transaction=transaction)
        orig_execute = pipe.execute

        async def _execute():
            batches.append([op[0] for op in pipe._ops])
            return await orig_execute()

        pipe.execute = _execute
        return pipe

    cache.client.pipeline = _recording_pipeline

    cleared = await pointer.clear_handoff_report_back(cache, analyst, dispatcher)

    assert cleared
    assert keys.origin_key(analyst) not in cache.kv
    assert keys.rb_run_key(dispatcher, analyst) not in cache.kv
    assert analyst not in cache.client.sets.get(keys.watch_key(dispatcher), set())
    # Only the drained-run record uses a pipeline; the teardown itself is Lua.
    assert batches == [["lrem", "lpush", "ltrim", "expire"]]
    assert cache.client.lists[keys.rb_done_key(dispatcher)] == ["rb-1"]


@pytest.mark.asyncio
async def test_clear_with_stale_gen_is_skipped_entirely():
    """Incarnation fence: a clear carrying an OLD dispatch generation finds a
    re-dispatched origin and must leave origin/pointer/membership/cap intact."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])
    cache.kv[keys.origin_key(analyst)]["dispatch_gen"] = "g-NEW"
    cache.kv[keys.rb_run_key(dispatcher, analyst)] = {"run_id": "rb-NEW"}

    cleared = await pointer.clear_handoff_report_back(
        cache, analyst, dispatcher, expected_gen="g-OLD"
    )

    assert not cleared
    assert keys.origin_key(analyst) in cache.kv
    assert cache.kv[keys.rb_run_key(dispatcher, analyst)] == {"run_id": "rb-NEW"}
    assert analyst in cache.client.sets[keys.watch_key(dispatcher)]
    assert analyst in cache.client.sets["handoff_user_pending:u-1"]


@pytest.mark.asyncio
async def test_clear_with_matching_or_absent_gen_proceeds():
    """Same generation clears; a legacy origin without a generation (or a
    missing origin) never blocks the teardown."""
    cache = _FakeCache()
    dispatcher = "cos-1"
    _seed_dispatched(cache, dispatcher, ["ptc-1", "ptc-2"])
    cache.kv[keys.origin_key("ptc-1")]["dispatch_gen"] = "g-1"

    assert await pointer.clear_handoff_report_back(
        cache, "ptc-1", dispatcher, expected_gen="g-1"
    )
    # Legacy origin (no gen field) + fenced clear: proceeds.
    assert await pointer.clear_handoff_report_back(
        cache, "ptc-2", dispatcher, expected_gen="g-x"
    )
    assert not cache.client.sets.get(keys.watch_key(dispatcher))


@pytest.mark.asyncio
async def test_genless_clear_never_touches_a_generated_origin():
    """Codex round-4: a caller that cannot name the incarnation it means to
    destroy (legacy job, unresolvable crash context) must not clear a
    GENERATED origin — 'unknown' degrades to a TTL leak, never to erasure."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])
    cache.kv[keys.origin_key(analyst)]["dispatch_gen"] = "g-LIVE"

    cleared = await pointer.clear_handoff_report_back(cache, analyst, dispatcher)

    assert not cleared
    assert keys.origin_key(analyst) in cache.kv
    assert analyst in cache.client.sets[keys.watch_key(dispatcher)]
    assert analyst in cache.client.sets["handoff_user_pending:u-1"]


@pytest.mark.asyncio
async def test_offchain_clear_refuses_while_a_run_pointer_is_live():
    """Codex round-19 P1: a gen-MATCHED crash clear (off the dispatching thread's
    ordering chain) must not drain a pair whose summary admission another lineage
    already claimed — the pointer is that admission's consummation record,
    and only its serialized lifecycle may drain it. The refusal is atomic
    inside the teardown script and touches NOTHING (no tombstone: nothing
    was fenced by a generation, so no rollback may complete it)."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])
    cache.kv[keys.origin_key(analyst)]["dispatch_gen"] = "g-CRASHED"
    cache.kv[keys.rb_run_key(dispatcher, analyst)] = {"run_id": "rb-live"}

    outcome = await pointer.clear_handoff_report_back(
        cache, analyst, dispatcher, expected_gen="g-CRASHED", refuse_if_pointer=True
    )

    assert not outcome.cleared
    assert outcome.fencer_gen is None
    assert keys.origin_key(analyst) in cache.kv
    assert cache.kv[keys.rb_run_key(dispatcher, analyst)] == {"run_id": "rb-live"}
    assert analyst in cache.client.sets[keys.watch_key(dispatcher)]
    assert analyst in cache.client.sets["handoff_user_pending:u-1"]
    assert keys.teardown_tombstone_key(analyst) not in cache.client.sets


@pytest.mark.asyncio
async def test_offchain_clear_proceeds_when_no_pointer_exists():
    """The refusal is pointer-scoped: a rowless crash with no admission in
    flight still tears its own pair down."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])
    cache.kv[keys.origin_key(analyst)]["dispatch_gen"] = "g-CRASHED"

    assert await pointer.clear_handoff_report_back(
        cache, analyst, dispatcher, expected_gen="g-CRASHED", refuse_if_pointer=True
    )
    assert keys.origin_key(analyst) not in cache.kv
    assert analyst not in cache.client.sets.get(keys.watch_key(dispatcher), set())


# ---------------------------------------------------------------------------
# Teardown tombstone — a fenced-out teardown must survive a later rollback
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_fenced_clear_tombstones_and_rollback_completes_it():
    """Codex round-9 F3 (resurrection): G1's teardown arriving while
    provisional G2 holds the origin is gen-skipped; G2's rollback must then
    HONOR that teardown — full pair clear — not restore G1, whose only
    cleanup already ran and acked. Round-10 F5: the completed clear also
    records the consumed run pointer as drained (the fenced teardown never
    got to), preserving the client's discovery path."""
    cache = _FakeCache()
    dispatcher, analyst, user = "cos-1", "ptc-1", "u-1"
    _seed_dispatched(cache, dispatcher, [analyst], user)
    cache.kv[keys.origin_key(analyst)]["dispatch_gen"] = "g-1"
    cache.kv[keys.rb_run_key(dispatcher, analyst)] = {"run_id": "rb-1"}
    tomb = keys.teardown_tombstone_key(analyst)

    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
        async with reserve.reserve(dispatcher, analyst, "ws-1", "fws-1", user) as slot:
            assert slot.error is None
            # G1's terminal teardown lands mid-reservation: fenced + tombstoned.
            cleared = await pointer.clear_handoff_report_back(
                cache, analyst, dispatcher, expected_gen="g-1"
            )
            assert not cleared
            assert "g-1" in cache.client.sets[tomb]
            # No commit → the CM rolls back on exit.

    assert keys.origin_key(analyst) not in cache.kv
    assert tomb not in cache.client.sets
    assert keys.rb_run_key(dispatcher, analyst) not in cache.kv
    assert analyst not in cache.client.sets.get(keys.watch_key(dispatcher), set())
    assert analyst not in cache.client.sets.get(
        keys.user_pending_key(user), set()
    )
    assert cache.client.lists[keys.rb_done_key(dispatcher)] == ["rb-1"]


@pytest.mark.asyncio
async def test_two_fenced_clears_both_survive_in_the_tombstone_set():
    """Codex round-10 F4: a second stale clear (older G0) fenced in the same
    window must not overwrite G1's tombstone — the rollback must still see
    that the stashed predecessor G1's teardown arrived."""
    cache = _FakeCache()
    dispatcher, analyst, user = "cos-1", "ptc-1", "u-1"
    _seed_dispatched(cache, dispatcher, [analyst], user)
    cache.kv[keys.origin_key(analyst)]["dispatch_gen"] = "g-1"

    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
        async with reserve.reserve(dispatcher, analyst, "ws-1", "fws-1", user):
            assert not await pointer.clear_handoff_report_back(
                cache, analyst, dispatcher, expected_gen="g-1"
            )
            assert not await pointer.clear_handoff_report_back(
                cache, analyst, dispatcher, expected_gen="g-0"
            )
            # No commit → rollback must honor g-1 despite g-0 arriving later.

    assert keys.origin_key(analyst) not in cache.kv
    assert analyst not in cache.client.sets.get(keys.watch_key(dispatcher), set())


@pytest.mark.asyncio
async def test_legacy_predecessor_fenced_clear_completes_on_rollback():
    """Codex round-10 F6: a gen-less predecessor's clear leaves the legacy
    sentinel; the rollback recognizes a gen-less stashed predecessor as dead
    on ANY fenced clear (every teardown is authorized against a legacy
    origin) instead of resurrecting it."""
    cache = _FakeCache()
    dispatcher, analyst, user = "cos-1", "ptc-1", "u-1"
    _seed_dispatched(cache, dispatcher, [analyst], user)  # legacy: no dispatch_gen

    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
        async with reserve.reserve(dispatcher, analyst, "ws-1", "fws-1", user):
            # A legacy (gen-less) teardown lands mid-reservation: fenced.
            assert not await pointer.clear_handoff_report_back(
                cache, analyst, dispatcher
            )
            tomb = keys.teardown_tombstone_key(analyst)
            assert "__legacy__" in cache.client.sets[tomb]

    assert keys.origin_key(analyst) not in cache.kv
    assert analyst not in cache.client.sets.get(keys.watch_key(dispatcher), set())
    assert analyst not in cache.client.sets.get(
        keys.user_pending_key(user), set()
    )


@pytest.mark.asyncio
async def test_successful_clear_removes_stale_tombstone():
    """A completed teardown deletes any lingering tombstone so it can't
    poison a FUTURE incarnation's rollback into over-clearing."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])
    cache.kv[keys.origin_key(analyst)]["dispatch_gen"] = "g-1"
    tomb = keys.teardown_tombstone_key(analyst)
    cache.client.sets[tomb] = {"g-0"}

    cleared = await pointer.clear_handoff_report_back(
        cache, analyst, dispatcher, expected_gen="g-1"
    )

    assert cleared
    assert tomb not in cache.client.sets


@pytest.mark.asyncio
async def test_rollback_ignores_tombstone_for_a_different_generation():
    """Only the stashed predecessor's OWN teardown is honored: a tombstone
    naming some other generation must not stop the restore of a GENERATED
    predecessor."""
    cache = _FakeCache()
    dispatcher, analyst, user = "cos-1", "ptc-1", "u-1"
    _seed_dispatched(cache, dispatcher, [analyst], user)
    cache.kv[keys.origin_key(analyst)]["dispatch_gen"] = "g-1"
    cache.client.sets[keys.teardown_tombstone_key(analyst)] = {"g-OTHER"}

    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
        async with reserve.reserve(dispatcher, analyst, "ws-1", "fws-1", user):
            pass  # no commit → rollback

    assert cache.kv[keys.origin_key(analyst)]["dispatch_gen"] == "g-1"
    assert analyst in cache.client.sets[keys.watch_key(dispatcher)]


@pytest.mark.asyncio
async def test_claim_replaces_a_stale_incarnations_pointer():
    """Codex round-4 stranding: G1's terminal pointer survives its skipped
    gen-mismatch clear; G2's admission must REPLACE it, not adopt the dead
    run (adopting would ack G2's summary without ever running it). A retry
    of the SAME incarnation still dedups to the incumbent."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    key = keys.rb_run_key(dispatcher, analyst)
    cache.kv[key] = {"run_id": "rb-G1", "dispatch_gen": "g-1"}
    # G2's admission implies a live pair (its reserve created the membership).
    cache.client.sets.setdefault(keys.watch_key(dispatcher), set()).add(analyst)

    # New incarnation: stale pointer replaced, claim won.
    result = await pointer.claim_report_back_run(
        cache, dispatcher, analyst, "rb-G2", "g-2"
    )
    assert (result.winning_run_id, result.claimed) == ("rb-G2", True)
    assert cache.kv[key]["run_id"] == "rb-G2"
    assert cache.kv[key]["dispatch_gen"] == "g-2"

    # Same-incarnation retry: incumbent honored, no second run.
    result = await pointer.claim_report_back_run(
        cache, dispatcher, analyst, "rb-G2-retry", "g-2"
    )
    assert (result.winning_run_id, result.claimed) == ("rb-G2", False)

    # A legacy (gen-less) claimer keeps today's semantics: adopt whatever is
    # there — it cannot prove the pointer stale.
    result = await pointer.claim_report_back_run(
        cache, dispatcher, analyst, "rb-legacy", None
    )
    assert (result.winning_run_id, result.claimed) == ("rb-G2", False)


@pytest.mark.asyncio
async def test_clear_releases_cap_slot_via_explicit_user_id_when_origin_expired():
    """Origin TTL-expired: an explicit user_id still releases the per-user cap slot."""
    cache = _FakeCache()
    dispatcher, analyst, user = "cos-1", "ptc-1", "u-1"
    cache.client.sets[keys.watch_key(dispatcher)] = {analyst}
    cache.client.sets[f"handoff_user_pending:{user}"] = {analyst}
    # origin record intentionally absent (expired) -> can't be read for the user id.

    await pointer.clear_handoff_report_back(cache, analyst, dispatcher, user_id=user)

    assert analyst not in cache.client.sets.get(f"handoff_user_pending:{user}", set())
    assert analyst not in cache.client.sets.get(keys.watch_key(dispatcher), set())


@pytest.mark.asyncio
async def test_clear_warns_when_cap_slot_user_unresolvable():
    """No explicit user_id and no origin -> warn (leak observable) but still tear down."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    cache.client.sets[keys.watch_key(dispatcher)] = {analyst}

    with patch.object(core.logger, "warning") as warn:
        await pointer.clear_handoff_report_back(cache, analyst, dispatcher)

    assert warn.called
    assert analyst not in cache.client.sets.get(keys.watch_key(dispatcher), set())


# ---------------------------------------------------------------------------
# execute_report_back — gating
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_execute_skips_non_member_and_non_report_back():
    cache = _FakeCache()
    dispatcher = "cos-1"
    # origin present but the analyst was never a watch member (cap rollback / already cleared)
    cache.kv[keys.origin_key("ptc-gone")] = _origin("ptc-gone", dispatcher)
    # origin present, report_back disabled
    cache.kv[keys.origin_key("ptc-noflag")] = _origin("ptc-noflag", dispatcher)
    cache.kv[keys.origin_key("ptc-noflag")]["report_back"] = False
    cache.client.sets[keys.watch_key(dispatcher)] = {"ptc-noflag"}

    h = _ExecHarness(cache)
    await h.run(_job("ptc-gone"))
    await h.run(_job("ptc-noflag"))

    h.post.assert_not_called()
    h.merge_payload.assert_not_called()


@pytest.mark.asyncio
async def test_duplicate_job_execution_after_clear_is_a_noop():
    """At-least-once outbox delivery: a re-executed job whose member was
    already terminal-cleared returns without POSTing a second summary."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])
    await pointer.clear_handoff_report_back(cache, analyst, dispatcher)

    h = _ExecHarness(cache)
    await h.run(_job(analyst))

    h.post.assert_not_called()


# ---------------------------------------------------------------------------
# execute_report_back — dispatch + hold-until-terminal
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_execute_dispatches_with_deterministic_request_key_and_holds_open():
    """The POST carries uuid5(RB_REQUEST_NS, job_id); the job then stays open
    (run polled + lease heartbeated) until the summary run's row goes terminal.
    This is the executor half of the mark_completed(N) happens-before
    mark_active(N+1) invariant — the DB half is the claim query's
    ordering-key gate."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])

    h = _ExecHarness(
        cache, run_statuses=("in_progress", "in_progress", "completed")
    )
    await h.run(_job(analyst, job_id="job-42"))

    # POSTed exactly once, with the job-deterministic request_key and the
    # fenced heartbeat (so a long defer loop can't outlive the lease).
    h.post.assert_awaited_once()
    assert h.post.await_args.kwargs["request_key"] == str(
        uuid.uuid5(executor.RB_REQUEST_NS, "job-42")
    )
    assert callable(h.post.await_args.kwargs["heartbeat"])
    # Durable resume pointer merged onto the job payload.
    h.merge_payload.assert_awaited_once_with(
        "job-42", {"dispatched_run_id": "rb-run"}
    )
    # /status reattach pointer re-asserted while membership held, scoped to
    # this job's request identity.
    pointer = cache.kv[keys.rb_run_key(dispatcher, analyst)]
    assert pointer["run_id"] == "rb-run"
    assert pointer["request_key"] == str(
        uuid.uuid5(executor.RB_REQUEST_NS, "job-42")
    )
    # Wake published with the run id.
    assert any('"run_id": "rb-run"' in msg for _, msg in cache.client.published)
    # Held open until terminal: fence-extend precedes every poll, so three
    # polls (two in_progress + the terminal one) mean three heartbeats.
    assert h.get_run.await_count == 3
    assert h.extend_lease.await_count == 3


@pytest.mark.asyncio
async def test_execute_parks_while_the_watcher_thread_is_busy():
    """A live turn takes the report in as a steer, and a POST into an
    interrupted one would collide with its checkpoint: the job waits for the
    thread's next dead-turn finalize, posting nothing and tearing nothing
    down."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])

    h = _ExecHarness(cache, thread_busy=True)
    await h.run(_job(analyst, job_id="job-42"))

    h.park.assert_awaited_once()
    assert h.park.await_args.args == ("job-42", 1, dispatcher)
    h.post.assert_not_awaited()
    h.merge_payload.assert_not_awaited()
    assert analyst in cache.client.sets[keys.watch_key(dispatcher)]


@pytest.mark.asyncio
async def test_a_report_released_past_homes_idle_card_sets_it_aside():
    """The idle-card sweep released it past a card the user left in Home:
    the summary turn goes past the busy thread and sets that card aside."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])

    h = _ExecHarness(cache, thread_busy=True)
    with (
        patch(
            "src.server.database.runs.lifecycle.get_latest_attempt",
            AsyncMock(return_value={"conversation_response_id": "card-run"}),
        ),
        patch(
            "src.server.services.pending_work.awaits_app_answer",
            AsyncMock(return_value=False),
        ),
    ):
        await h.run(_job(analyst, job_id="job-42", card_released_for="card-run"))

    h.park.assert_not_awaited()
    assert h.post.await_args.kwargs["set_aside_card_of"] == "card-run"


@pytest.mark.asyncio
async def test_execute_parks_while_homes_computer_is_away():
    """Posted now, the summary turn would fail at the connect of Home's
    computer and the report would be lost: it waits, still owed, for that
    computer to connect."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])

    h = _ExecHarness(cache)
    h.away.return_value = True
    await h.run(_job(analyst, job_id="job-42"))

    h.away.assert_awaited_once()
    assert h.away.await_args.args == ("job-42", 1, dispatcher)
    assert h.away.await_args.kwargs["workspace_id"] == "fws-1"
    h.post.assert_not_awaited()
    assert analyst in cache.client.sets[keys.watch_key(dispatcher)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("payload", "told"),
    [({"final_status": "cancelled"}, "cancelled"), ({}, "completed")],
)
async def test_execute_tells_the_summary_how_the_run_ended(payload, told):
    """Jobs enqueued before the field existed carry no status, and only
    completed runs were enqueued then."""
    cache = _FakeCache()
    _seed_dispatched(cache, "cos-1", ["ptc-1"])
    h = _ExecHarness(cache, run_statuses=("completed",))
    await h.run(_job("ptc-1", **payload))
    assert h.post.await_args.args[1].final_status == told


@pytest.mark.asyncio
async def test_execute_reports_the_run_its_job_names():
    """The run rides the job the finalize enqueued, so the report reads no
    row to find it."""
    cache = _FakeCache()
    _seed_dispatched(cache, "cos-1", ["ptc-1"])
    h = _ExecHarness(cache, run_statuses=("completed",))
    await h.run(_job("ptc-1"))
    assert h.post.await_args.args[1].run_id == "ptc-run-1"


@pytest.mark.asyncio
async def test_execute_drop_clears_member_so_chain_advances():
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])

    h = _ExecHarness(cache, post_result=("drop", None))
    await h.run(_job(analyst))

    assert not cache.client.sets.get(keys.watch_key(dispatcher))
    assert keys.origin_key(analyst) not in cache.kv
    h.get_run.assert_not_called()  # no run to await


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("final_status", "wake"),
    [
        ("cancelled", {"error": "background_workflow_failed"}),
        ("error", {"error": "background_workflow_failed"}),
        ("completed", {"cleared": True}),
    ],
)
async def test_a_dropped_summary_still_wakes_the_watcher(final_status, wake):
    """With no summary to tell the user, the wake is what reconciles the card
    and drops the chat tip; a silent drop left the tip up until the watch
    recycled."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])

    h = _ExecHarness(cache, post_result=("cap", None))
    with patch.object(executor.wake, "publish_wake", AsyncMock()) as publish:
        await h.run(_job(analyst, final_status=final_status))

    assert not cache.client.sets.get(keys.watch_key(dispatcher))
    publish.assert_awaited_once_with(cache, dispatcher, **wake)


@pytest.mark.asyncio
async def test_a_report_back_overtaken_by_a_newer_run_leaves_it_the_pair():
    """The summary names only the thread and reads its latest turns, so once
    a newer run starts there (the user's retry, the Chief of Staff handing it
    more work while this report waited for the watcher) this one is no longer
    posted. The newer run carries the same pair and reports when it ends, so
    nothing is torn down and nothing is woken."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])
    # The watcher is busy at the first POST; the newer run starts meanwhile.
    busy = MagicMock(status=409)
    busy.__aenter__.return_value = busy
    busy.json = AsyncMock(return_value={"detail": "busy"})
    session = MagicMock()
    session.__aenter__.return_value = session
    session.post.return_value = busy
    latest = AsyncMock(
        side_effect=[
            {"conversation_response_id": uuid.UUID(int=1)},
            {"conversation_response_id": uuid.UUID(int=2)},
        ]
    )

    h = _ExecHarness(cache)
    h.post = executor._post_report_back  # the real defer loop, not a stub
    with (
        patch("aiohttp.ClientSession", MagicMock(return_value=session)),
        patch("asyncio.sleep", AsyncMock()),
        patch("src.server.database.runs.lifecycle.get_latest_attempt", latest),
        patch(
            "src.server.database.runs.lifecycle.find_run_by_request_key",
            AsyncMock(return_value=None),
        ),
        patch.object(executor.wake, "publish_wake", AsyncMock()) as publish,
    ):
        job = {**_job(analyst, final_status="cancelled"), "run_id": str(uuid.UUID(int=1))}
        await h.run(job)

    assert session.post.call_count == 1
    assert analyst in cache.client.sets[keys.watch_key(dispatcher)]
    assert keys.origin_key(analyst) in cache.kv
    publish.assert_not_called()
    h.merge_payload.assert_not_called()
    # Read once for how old its work is, and not to follow a run it started.
    h.get_run.assert_awaited_once_with(str(uuid.UUID(int=1)))


@pytest.mark.asyncio
async def test_drop_refused_by_live_pointer_nacks():
    """Codex round-5 F1: the last POST's server route can outlive the client
    socket timeout and still be pre-START inside a lawful admission hold when
    the busy-wait cap expires — its live pointer claim must fence the drop's
    teardown (nack, retry adopts/takes over/finds released), never be cleared
    out from under it. The chain lease binds the executor, not that route."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])
    # A route mid-admission holds the pointer claim for this pair.
    cache.kv[keys.rb_run_key(dispatcher, analyst)] = {
        "run_id": "rt-run",
        "claimed_at": 12345.0,
    }

    h = _ExecHarness(cache, post_result=("drop", None))
    with pytest.raises(RuntimeError, match="live run pointer"):
        await h.run(_job(analyst))

    # Everything intact: membership, origin, and the claim itself.
    assert analyst in cache.client.sets[keys.watch_key(dispatcher)]
    assert keys.origin_key(analyst) in cache.kv
    assert keys.rb_run_key(dispatcher, analyst) in cache.kv


@pytest.mark.asyncio
async def test_execute_deleted_discards_whole_dispatcher_thread():
    cache = _FakeCache()
    dispatcher = "cos-1"
    _seed_dispatched(cache, dispatcher, ["ptc-1", "ptc-2", "ptc-3"])

    h = _ExecHarness(cache, post_result=("deleted", None))
    await h.run(_job("ptc-1"))

    assert not cache.client.sets.get(keys.watch_key(dispatcher))
    for analyst in ["ptc-1", "ptc-2", "ptc-3"]:
        assert keys.origin_key(analyst) not in cache.kv


@pytest.mark.asyncio
async def test_discard_nacks_on_transient_origin_read_failure():
    """Codex round-5 F4: a transient origin-read failure mid-discard must
    nack the job (raise) with the watch set INTACT — degrading to a gen-less
    clear would refuse a generated origin and then delete the set (its only
    reference), stranding origin/pointer/cap state forever."""
    cache = _FakeCache()
    dispatcher = "cos-1"
    _seed_dispatched(cache, dispatcher, ["ptc-1", "ptc-2"])
    cache.kv[keys.origin_key("ptc-2")]["dispatch_gen"] = "g-live"

    real_get_strict = cache.get_strict

    async def _flaky(key):
        if key == keys.origin_key("ptc-2"):
            raise ConnectionError("redis blip")
        return await real_get_strict(key)

    cache.get_strict = _flaky
    with pytest.raises(ConnectionError):
        await executor._discard_dispatcher_thread(cache, dispatcher)

    # Watch set retained: the nacked job's retry re-reads remaining members.
    assert "ptc-2" in cache.client.sets[keys.watch_key(dispatcher)]
    assert keys.origin_key("ptc-2") in cache.kv


@pytest.mark.asyncio
async def test_discard_nacks_when_member_clear_is_refused():
    """A member whose clear is refused (generation moved between read and
    CAS, still owned by THIS thread) must nack the whole job rather than
    fall through to deleting the watch set."""
    cache = _FakeCache()
    dispatcher = "cos-1"
    _seed_dispatched(cache, dispatcher, ["ptc-1"])
    cache.kv[keys.origin_key("ptc-1")]["dispatch_gen"] = "g-1"

    real_get_strict = cache.get_strict

    async def _racing(key):
        origin = await real_get_strict(key)
        if key == keys.origin_key("ptc-1"):
            # A rival re-dispatch bumps the generation right after our read,
            # so the observed-gen CAS below will refuse.
            cache.kv[key] = {**origin, "dispatch_gen": "g-2"}
            return origin
        return origin

    cache.get_strict = _racing
    with pytest.raises(RuntimeError, match="refused"):
        await executor._discard_dispatcher_thread(cache, dispatcher)

    assert "ptc-1" in cache.client.sets[keys.watch_key(dispatcher)]
    assert cache.kv[keys.origin_key("ptc-1")]["dispatch_gen"] == "g-2"


@pytest.mark.asyncio
async def test_discard_drops_only_our_reference_for_cross_dispatcher_members():
    """A member whose origin moved to a different Chief of Staff thread loses only
    OUR stale watch reference — its live dispatch keeps origin/pointer/cap."""
    cache = _FakeCache()
    dispatcher = "cos-1"
    _seed_dispatched(cache, dispatcher, ["ptc-1", "ptc-x"])
    cache.kv[keys.origin_key("ptc-x")] = _origin("ptc-x", dispatcher="cos-OTHER")

    await executor._discard_dispatcher_thread(cache, dispatcher)

    assert not cache.client.sets.get(keys.watch_key(dispatcher))
    assert keys.origin_key("ptc-1") not in cache.kv  # ours: fully cleared
    assert keys.origin_key("ptc-x") in cache.kv  # theirs: untouched
    assert "ptc-x" in cache.client.sets[keys.user_pending_key("u-1")]


@pytest.mark.asyncio
async def test_discard_spares_a_member_reserved_after_the_snapshot():
    """Codex round-6 P2: a member SADDed by a concurrent reserve after the
    discard's SMEMBERS snapshot must survive — the old unconditional final
    DEL removed it, so its completion later acked as a non-member and the
    summary was dropped."""
    cache = _FakeCache()
    dispatcher = "cos-1"
    _seed_dispatched(cache, dispatcher, ["ptc-1"])
    watch_key = keys.watch_key(dispatcher)
    real_smembers = cache.client.smembers

    async def _snapshot_then_rival(key):
        snapshot = await real_smembers(key)
        if key == watch_key:
            # A concurrent reserve lands right after our snapshot (SADD +
            # origin write are one atomic script in prod).
            cache.client.sets[watch_key].add("ptc-2")
            cache.kv[keys.origin_key("ptc-2")] = _origin("ptc-2", dispatcher)
        return snapshot

    cache.client.smembers = _snapshot_then_rival

    await executor._discard_dispatcher_thread(cache, dispatcher)

    # The snapshotted member is fully cleared; the late one survives intact.
    assert keys.origin_key("ptc-1") not in cache.kv
    assert cache.client.sets[watch_key] == {"ptc-2"}
    assert keys.origin_key("ptc-2") in cache.kv


@pytest.mark.asyncio
async def test_stale_ordering_key_requeues_onto_dispatcher_chain():
    """A pre-deploy job claimed under its analyst-thread key must be requeued onto
    the dispatching thread's chain, not executed: N such jobs busy-wait their caps
    CONCURRENTLY against one thread's admission gate and can drop summaries."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])

    h = _ExecHarness(cache)
    await h.run(_job(analyst, job_id="job-7", ordering_key=analyst))

    h.requeue.assert_awaited_once_with(
        "job-7", attempts=1, ordering_key=dispatcher, max_attempts=5
    )
    h.post.assert_not_called()
    # Nothing touched: the requeued row runs later at the chain head.
    assert analyst in cache.client.sets[keys.watch_key(dispatcher)]
    assert not cache.client.published


@pytest.mark.asyncio
async def test_drop_clear_is_fenced_to_own_generation():
    """The drop-path clear carries the job's dispatch generation: when the
    pair was re-dispatched (origin holds a newer gen), the teardown skips."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])
    cache.kv[keys.origin_key(analyst)]["dispatch_gen"] = "g-NEW"

    h = _ExecHarness(cache, post_result=("drop", None))
    await h.run(_job(analyst, dispatch_gen="g-OLD"))

    assert analyst in cache.client.sets[keys.watch_key(dispatcher)]
    assert keys.origin_key(analyst) in cache.kv


@pytest.mark.asyncio
async def test_drop_without_guard_ownership_does_no_teardown():
    """The row-lock fence lost between POST and teardown: the reclaiming
    owner decides the teardown; the loser must leave everything intact."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])

    h = _ExecHarness(cache, post_result=("drop", None), guard_owned=False)
    await h.run(_job(analyst))

    assert h.guard_entries == 1
    assert analyst in cache.client.sets[keys.watch_key(dispatcher)]
    assert keys.origin_key(analyst) in cache.kv


@pytest.mark.asyncio
async def test_reassert_never_overwrites_a_different_runs_pointer():
    """ABA guard: a stale owner's re-assert must not repoint a re-dispatched
    pair at its own (dead) run — the Lua sets only absent-or-same run_id."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])
    # A newer incarnation already owns the pointer.
    cache.kv[keys.rb_run_key(dispatcher, analyst)] = {"run_id": "rb-NEW"}

    h = _ExecHarness(cache, run_statuses=("completed",))
    await h.run(_job(analyst))  # POSTs and re-asserts rb-run

    assert cache.kv[keys.rb_run_key(dispatcher, analyst)] == {
        "run_id": "rb-NEW"
    }
    # Pointer refused -> the wake is suppressed too: clients must never be
    # woken toward a run the pointer doesn't acknowledge.
    assert not cache.client.published


@pytest.mark.asyncio
async def test_reassert_replaces_a_stale_incarnations_pointer():
    """Converse of the ABA guard: when the executor DOES carry its dispatch
    generation, a pointer left behind by a PREVIOUS incarnation (its clear
    was gen-skipped) is replaced, so clients reattach to the live run."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])
    cache.kv[keys.origin_key(analyst)]["dispatch_gen"] = "g-2"
    # G1's terminal pointer survived its skipped gen-mismatch clear.
    cache.kv[keys.rb_run_key(dispatcher, analyst)] = {
        "run_id": "rb-G1", "dispatch_gen": "g-1",
    }

    h = _ExecHarness(cache, run_statuses=("completed",))
    await h.run(_job(analyst, dispatch_gen="g-2"))

    pointer = cache.kv[keys.rb_run_key(dispatcher, analyst)]
    assert pointer["run_id"] == "rb-run"
    assert pointer["dispatch_gen"] == "g-2"
    assert pointer["request_key"] == str(
        uuid.uuid5(executor.RB_REQUEST_NS, "job-1")
    )
    assert any('"run_id": "rb-run"' in msg for _, msg in cache.client.published)


@pytest.mark.asyncio
async def test_resume_without_guard_ownership_publishes_no_wake():
    """Stale resume: a reclaimed job's old owner waking clients toward its
    (possibly superseded) run id would race the live owner's delivery."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])

    h = _ExecHarness(cache, guard_owned=False)
    await h.run(_job(analyst, dispatched_run_id="rb-old"))

    h.post.assert_not_called()
    assert not cache.client.published
    h.get_run.assert_not_called()  # stands down before the terminal wait


@pytest.mark.asyncio
async def test_execute_resumes_dispatched_run_id_without_reposting():
    """A reclaimed job (worker crash mid terminal-wait) resumes via the merged
    dispatched_run_id instead of POSTing — and paying for — a second summary."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])

    h = _ExecHarness(cache, run_statuses=("completed",))
    await h.run(_job(analyst, dispatched_run_id="prior-run"))

    h.post.assert_not_called()
    h.merge_payload.assert_not_called()  # already persisted
    # Wake re-published (idempotent) with the resumed run id.
    assert any('"run_id": "prior-run"' in msg for _, msg in cache.client.published)


@pytest.mark.asyncio
async def test_reassert_skipped_when_membership_already_cleared():
    """A fast terminal during the POST must not have its deleted run pointer
    resurrected by the post-dispatch re-assert."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])

    async def _post_then_clear(*args, **kwargs):
        # Terminal fires during the POST: clears the run pointer AND the watch
        # membership before we return "dispatched".
        await pointer.clear_handoff_report_back(cache, analyst, dispatcher)
        return "dispatched", "rb-run"

    h = _ExecHarness(cache, run_statuses=("completed",))
    h.post = AsyncMock(side_effect=_post_then_clear)
    await h.run(_job(analyst))

    # Membership was gone at re-assert time, so the deleted pointer stays deleted.
    assert keys.rb_run_key(dispatcher, analyst) not in cache.kv


@pytest.mark.asyncio
async def test_execute_no_run_id_raises_to_nack():
    """A 2xx whose body yielded no run id can't be awaited — acking would
    release the chain early. Raise (nack): the retry re-POSTs the SAME
    request_key and recovers the id via 409 duplicate_request adoption."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])

    h = _ExecHarness(cache, post_result=("dispatched", None))
    with pytest.raises(RuntimeError, match="without a run_id"):
        await h.run(_job(analyst))

    h.get_run.assert_not_called()
    h.merge_payload.assert_not_called()
    # Nothing torn down, no wake — the retry owns the delivery.
    assert analyst in cache.client.sets[keys.watch_key(dispatcher)]
    assert not cache.client.published


# ---------------------------------------------------------------------------
# _await_run_terminal — the hold-open loop's exits
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_terminal_wait_cap_force_clears_stuck_member(monkeypatch):
    """A summary run that never reaches terminal must not wedge the Chief of
    Staff thread's chain forever."""
    monkeypatch.setattr(leases, "RB_TERMINAL_WAIT_CAP", -1.0)
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])

    h = _ExecHarness(cache, run_statuses=("in_progress",))
    await h.run(_job(analyst))

    assert not cache.client.sets.get(keys.watch_key(dispatcher))
    assert keys.origin_key(analyst) not in cache.kv


@pytest.mark.asyncio
async def test_lease_lost_stands_down_without_clearing():
    """A reclaimed lease means another drainer owns the job now; the loser
    must not tear anything down."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])

    h = _ExecHarness(cache, run_statuses=("in_progress",), lease_ok=False)
    await h.run(_job(analyst, dispatched_run_id="rb-run"))

    # Member intact — the new owner resumes the wait.
    assert analyst in cache.client.sets[keys.watch_key(dispatcher)]
    assert keys.origin_key(analyst) in cache.kv


@pytest.mark.asyncio
async def test_missing_run_row_is_polled_through_not_torn_down():
    """Dispatched admission returns the run id BEFORE the START transaction
    commits, so an early poll can legitimately see no row — the wait must
    poll through it, never treat it as deletion."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])

    h = _ExecHarness(cache, run_statuses=(None, None, "completed"))
    await h.run(_job(analyst, dispatched_run_id="rb-run"))

    assert h.get_run.await_count == 3
    # No teardown: the member awaits the summary run's own watch_clear job.
    assert analyst in cache.client.sets[keys.watch_key(dispatcher)]
    assert keys.origin_key(analyst) in cache.kv


@pytest.mark.asyncio
async def test_permanently_missing_run_row_force_cleared_at_cap(monkeypatch):
    """Thread deleted mid-summary (rows cascade): the row stays missing and
    the deadline — not the missing row itself — releases the watch + caps."""
    monkeypatch.setattr(leases, "RB_TERMINAL_WAIT_CAP", -1.0)
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])

    h = _ExecHarness(cache, run_statuses=(None,))
    await h.run(_job(analyst, dispatched_run_id="rb-run"))

    assert not cache.client.sets.get(keys.watch_key(dispatcher))
    assert keys.origin_key(analyst) not in cache.kv


# ---------------------------------------------------------------------------
# Consumption clear (1.7): the completed report-back run enqueues a
# watch_clear outbox job gated on report_back_analyst_thread_id, no in-process
# completion hook remains. Ordering keys follow the one rule: the watching
# dispatching thread (origin_home_thread_id, else the run's own thread).
# ---------------------------------------------------------------------------


def test_completed_summary_with_report_back_id_enqueues_consumption_clear():
    from src.server.database.runs.hook_jobs import build_finalize_jobs

    jobs = build_finalize_jobs(
        run_id="run-1",
        thread_id="cos-1",
        user_id="u-1",
        report_back_analyst_thread_id="ptc-1",
    )("completed")

    clears = [j for j in jobs if j.hook_type == "watch_clear"]
    assert len(clears) == 1
    assert clears[0].payload["analyst_thread_id"] == "ptc-1"
    assert clears[0].payload["error_wake"] is False  # consumption, not failure
    # The summary run IS the watching Chief of Staff thread — same chain as the
    # report_back job that dispatched it.
    assert clears[0].ordering_key == "cos-1"


def test_completed_summary_without_report_back_id_skips_clear():
    from src.server.database.runs.hook_jobs import build_finalize_jobs

    jobs = build_finalize_jobs(
        run_id="run-1",
        thread_id="cos-1",
        user_id="u-1",
    )("completed")

    assert not [j for j in jobs if j.hook_type == "watch_clear"]


# ---------------------------------------------------------------------------
# resolve_orphaned_watch — atomic decide+resolve+receipt for a pair whose
# teardown was fenced by a never-admitted reservation (Codex 2.3 round-13
# P0): the caller probes the ledger (fencer's origin_dispatch_gen row, then
# any live run on the thread) and the Lua CASes on the EXACT fenced
# generation and the pre-START intent stamp, so a live or admitted owner is
# never resolved; a resolved phantom is receipted so its late admission is
# refused.
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _stub_ledger():
    """resolve_orphaned_watch probes the ledger caller-side; default shape
    here is an idle thread with no admitted row (the phantom baseline)."""
    with (
        patch(
            "src.server.database.runs.lifecycle.thread_has_dispatch_gen",
            AsyncMock(return_value=False),
        ) as has_gen,
        patch(
            "src.server.database.runs.lifecycle.get_active_run",
            AsyncMock(return_value=None),
        ) as active,
        # A clear's run took no newer watch in.
        patch(
            "src.server.database.runs.lifecycle.run_has_dispatch_gen",
            AsyncMock(return_value=False),
        ),
    ):
        yield SimpleNamespace(has_gen=has_gen, active=active)


def _seed_phantom(cache, gen: str = "g-PHANTOM", ptr: dict | None = None):
    """Dispatched pair whose origin carries ``gen`` with no admission stamp
    and no ledger row — the lost-409 phantom shape."""
    _seed_dispatched(cache, "cos-1", ["ptc-1"])
    cache.kv[keys.origin_key("ptc-1")]["dispatch_gen"] = gen
    if ptr is not None:
        cache.kv[keys.rb_run_key("cos-1", "ptc-1")] = ptr


@pytest.mark.asyncio
async def test_resolve_phantom_resolves_pending_spares_origin_and_receipts():
    cache = _FakeCache()
    _seed_phantom(cache, ptr={"run_id": "rb-9", "request_key": "rk-9"})
    ptr_key = keys.rb_run_key("cos-1", "ptc-1")

    resolved, drained = await phantoms.resolve_orphaned_watch(
        cache, "ptc-1", "cos-1", "u-1", fencer_gen="g-PHANTOM"
    )

    assert (resolved, drained) == (True, "rb-9")
    assert "ptc-1" not in cache.client.sets.get(
        keys.watch_key("cos-1"), set()
    )
    assert "ptc-1" not in cache.client.sets.get(
        keys.user_pending_key("u-1"), set()
    )
    assert ptr_key not in cache.kv
    # The origin is SPARED: only an authorized gen-matched teardown may
    # destroy it. The receipt is what blocks the phantom's late admission.
    assert cache.kv[keys.origin_key("ptc-1")] is not None
    receipt_key = keys.rb_resolved_key("ptc-1")
    assert "g-PHANTOM" in cache.client.sets[receipt_key]
    assert cache.client.ttls[receipt_key] == phantoms.RESOLVED_RECEIPT_TTL
    from src.server.contracts.handoff_keys import rb_done_key

    assert cache.client.lists[rb_done_key("cos-1")] == ["rb-9"]


@pytest.mark.asyncio
async def test_resolve_is_idempotent():
    """A drainer retry (nack/crash between resolve and ack) re-runs safely:
    no duplicate drained record, receipt/memberships already settled."""
    cache = _FakeCache()
    _seed_phantom(cache, ptr={"run_id": "rb-9"})
    from src.server.contracts.handoff_keys import rb_done_key

    first = await phantoms.resolve_orphaned_watch(
        cache, "ptc-1", "cos-1", "u-1", fencer_gen="g-PHANTOM"
    )
    second = await phantoms.resolve_orphaned_watch(
        cache, "ptc-1", "cos-1", "u-1", fencer_gen="g-PHANTOM"
    )

    assert first == (True, "rb-9")
    assert second == (True, None)
    assert cache.client.lists[rb_done_key("cos-1")] == ["rb-9"]
    assert cache.kv[keys.origin_key("ptc-1")] is not None


@pytest.mark.asyncio
async def test_resolve_suppressed_when_origin_moved():
    """A newer reservation replaced the origin between the fenced clear and
    this resolve: the pair belongs to that reservation's lifecycle — nothing
    falls, nothing is receipted."""
    cache = _FakeCache()
    _seed_phantom(cache, gen="g-NEWER", ptr={"run_id": "rb-9"})

    resolved, drained = await phantoms.resolve_orphaned_watch(
        cache, "ptc-1", "cos-1", "u-1", fencer_gen="g-PHANTOM"
    )

    assert (resolved, drained) == (False, None)
    assert "ptc-1" in cache.client.sets[keys.watch_key("cos-1")]
    assert "ptc-1" in cache.client.sets[keys.user_pending_key("u-1")]
    assert keys.rb_run_key("cos-1", "ptc-1") in cache.kv
    assert keys.rb_resolved_key("ptc-1") not in cache.client.sets


@pytest.mark.asyncio
async def test_resolve_suppressed_when_fencer_was_admitted(_stub_ledger):
    """The fencing generation admitted between the fenced clear and this
    resolve: its START stamped ``origin_dispatch_gen`` on a ledger row, the
    durable admission record — it legitimately owns the pair. Suppress, no
    receipt (its admission already happened; a receipt would be a lie)."""
    cache = _FakeCache()
    _seed_phantom(cache, gen="g-2")
    _stub_ledger.has_gen.return_value = True

    resolved, _ = await phantoms.resolve_orphaned_watch(
        cache, "ptc-1", "cos-1", "u-1", fencer_gen="g-2"
    )

    assert resolved is False
    _stub_ledger.has_gen.assert_awaited_once_with("ptc-1", "g-2")
    assert "ptc-1" in cache.client.sets[keys.watch_key("cos-1")]
    assert keys.rb_resolved_key("ptc-1") not in cache.client.sets


@pytest.mark.asyncio
async def test_resolve_suppressed_by_live_foreign_run(_stub_ledger):
    """THE round-13 P0 pin (ledger form): origin carries the fenced
    generation but the ledger shows a LIVE run of another lineage on the
    thread. That lineage's own hooks settle the pair — a surrogate
    resolution here could erase the watch membership a live run's
    report-back depends on (execute_report_back acks WITHOUT posting when
    membership is gone)."""
    cache = _FakeCache()
    _seed_phantom(cache, gen="g-2", ptr={"run_id": "rb-9"})
    _stub_ledger.active.return_value = {
        "conversation_response_id": "run-1",
        "status": "in_progress",
    }

    resolved, drained = await phantoms.resolve_orphaned_watch(
        cache, "ptc-1", "cos-1", "u-1", fencer_gen="g-2"
    )

    assert (resolved, drained) == (False, None)
    assert "ptc-1" in cache.client.sets[keys.watch_key("cos-1")]
    assert "ptc-1" in cache.client.sets[keys.user_pending_key("u-1")]
    assert keys.rb_run_key("cos-1", "ptc-1") in cache.kv
    assert keys.rb_resolved_key("ptc-1") not in cache.client.sets


@pytest.mark.asyncio
async def test_resolve_suppressed_by_pre_start_intent_stamp():
    """Codex round-14 P0 pin, 2.4d form: the admission gate stamps
    ``admitted_gen`` on the origin BEFORE the run STARTs. In the gate→START
    window there is no ledger row and no live run yet, so the Lua's stamp
    check is the only thing standing between a stale fenced clear and
    resolving a generation that is about to legitimately own the pair."""
    cache = _FakeCache()
    _seed_phantom(cache, gen="g-2", ptr={"run_id": "rb-9"})
    cache.kv[keys.origin_key("ptc-1")]["admitted_gen"] = "g-2"
    # No ledger row, no active run — mid-window between gate and START.

    resolved, drained = await phantoms.resolve_orphaned_watch(
        cache, "ptc-1", "cos-1", "u-1", fencer_gen="g-2"
    )

    assert (resolved, drained) == (False, None)
    assert "ptc-1" in cache.client.sets[keys.watch_key("cos-1")]
    assert "ptc-1" in cache.client.sets[keys.user_pending_key("u-1")]
    assert keys.rb_run_key("cos-1", "ptc-1") in cache.kv
    assert keys.rb_resolved_key("ptc-1") not in cache.client.sets


@pytest.mark.asyncio
async def test_resolve_suppressed_when_ledger_probe_fails(_stub_ledger):
    """A failing ledger probe must fail CLOSED (suppress) — resolving blind
    could erase a live admitted lineage's membership. Nothing falls, nothing
    is receipted; the pair waits for a later, informed pass."""
    cache = _FakeCache()
    _seed_phantom(cache, ptr={"run_id": "rb-9"})
    _stub_ledger.has_gen.side_effect = RuntimeError("ledger unavailable")

    resolved, drained = await phantoms.resolve_orphaned_watch(
        cache, "ptc-1", "cos-1", "u-1", fencer_gen="g-PHANTOM"
    )

    assert (resolved, drained) == (False, None)
    assert "ptc-1" in cache.client.sets[keys.watch_key("cos-1")]
    assert keys.rb_run_key("cos-1", "ptc-1") in cache.kv
    assert keys.rb_resolved_key("ptc-1") not in cache.client.sets


@pytest.mark.asyncio
async def test_resolve_records_drained_run_inside_the_script():
    """Codex round-14 P1: pointer delete and the drained-run record happen
    in ONE script — a wrapper crash after the eval can no longer lose the
    drained run's only discovery record (a retry finds the pointer already
    gone and could never reconstruct it)."""
    cache = _FakeCache()
    _seed_phantom(cache, ptr={"run_id": "rb-9"})

    with patch.object(pointer, "record_drained_run", AsyncMock()) as rec:
        resolved, drained = await phantoms.resolve_orphaned_watch(
            cache, "ptc-1", "cos-1", "u-1", fencer_gen="g-PHANTOM"
        )

    assert (resolved, drained) == (True, "rb-9")
    rec.assert_not_awaited()
    from src.server.contracts.handoff_keys import rb_done_key

    assert cache.client.lists[rb_done_key("cos-1")] == ["rb-9"]


@pytest.mark.asyncio
async def test_resolve_consults_both_ledger_probes(_stub_ledger):
    """The resolver must ask the ledger both questions — fencer admitted?
    any live run? — before touching pair state. A terminal prior lineage
    (rows exist, none in_progress) is exactly this default shape and does
    not suppress: the phantom still resolves."""
    cache = _FakeCache()
    _seed_phantom(cache, ptr={"run_id": "rb-9"})

    resolved, drained = await phantoms.resolve_orphaned_watch(
        cache, "ptc-1", "cos-1", "u-1", fencer_gen="g-PHANTOM"
    )

    assert (resolved, drained) == (True, "rb-9")
    # Both questions are asked twice: once before the destructive script and
    # once after it (the post-resolve revalidation that catches a raced
    # START — the pre-probe's negatives aren't stable through the mutation).
    assert _stub_ledger.has_gen.await_count == 2
    _stub_ledger.has_gen.assert_awaited_with("ptc-1", "g-PHANTOM")
    assert _stub_ledger.active.await_count == 2
    _stub_ledger.active.assert_awaited_with("ptc-1")
    assert "g-PHANTOM" in cache.client.sets[keys.rb_resolved_key("ptc-1")]


@pytest.mark.asyncio
async def test_resolve_leaves_memberships_inherited_from_intermediate_lineage():
    """Codex round-15 P0 pin: a refresh phantom G3 inherited the pair state
    (owns nothing) from completed G2 whose report-back is still queued; a
    stale G1 clear fenced by G3 resolves G3 (receipted, so its admission
    refuses) but must NOT touch the memberships or G2's pointer — no
    rollback ever re-adds memberships, and execute_report_back acks without
    posting once membership is gone."""
    cache = _FakeCache()
    _seed_dispatched(cache, "cos-1", ["ptc-1"])
    cache.kv[keys.origin_key("ptc-1")].update(
        dispatch_gen="g-3", owns_watch=False, owns_user=False, prev_gen="g-2"
    )
    cache.kv[keys.rb_run_key("cos-1", "ptc-1")] = {
        "run_id": "rb-2",
        "dispatch_gen": "g-2",
    }

    resolved, drained = await phantoms.resolve_orphaned_watch(
        cache, "ptc-1", "cos-1", "u-1", fencer_gen="g-3", job_gen="g-1"
    )

    assert (resolved, drained) == (True, None)
    assert "g-3" in cache.client.sets[keys.rb_resolved_key("ptc-1")]
    assert "ptc-1" in cache.client.sets[keys.watch_key("cos-1")]
    assert "ptc-1" in cache.client.sets[keys.user_pending_key("u-1")]
    assert keys.rb_run_key("cos-1", "ptc-1") in cache.kv


@pytest.mark.asyncio
async def test_resolve_surrogate_clears_the_displaced_lineages_state():
    """The canonical lost-409 phantom directly displaced the dying lineage
    (prev_gen == the fenced clear's own generation): resolving it IS that
    lineage's blocked teardown — memberships fall and its pointer drains
    onto the discovery list."""
    cache = _FakeCache()
    _seed_dispatched(cache, "cos-1", ["ptc-1"])
    cache.kv[keys.origin_key("ptc-1")].update(
        dispatch_gen="g-2p", owns_watch=False, owns_user=False, prev_gen="g-1"
    )
    cache.kv[keys.rb_run_key("cos-1", "ptc-1")] = {
        "run_id": "rb-1",
        "dispatch_gen": "g-1",
    }

    resolved, drained = await phantoms.resolve_orphaned_watch(
        cache, "ptc-1", "cos-1", "u-1", fencer_gen="g-2p", job_gen="g-1"
    )

    assert (resolved, drained) == (True, "rb-1")
    assert "ptc-1" not in cache.client.sets.get(
        keys.watch_key("cos-1"), set()
    )
    assert "ptc-1" not in cache.client.sets.get(
        keys.user_pending_key("u-1"), set()
    )
    from src.server.contracts.handoff_keys import rb_done_key

    assert cache.client.lists[rb_done_key("cos-1")] == ["rb-1"]


@pytest.mark.asyncio
async def test_resolve_surrogate_drains_even_a_third_generations_pointer():
    """Codex round-16 P1 pin: a surrogate resolution IS the dying lineage's
    whole-pair teardown, and the gated teardown deletes the pointer
    regardless of generation — memberships must never fall while a pointer
    nobody can discover survives them (/status only reads the pointer behind
    membership, so a spared-but-orphaned pointer is unreachable forever)."""
    cache = _FakeCache()
    _seed_dispatched(cache, "cos-1", ["ptc-1"])
    cache.kv[keys.origin_key("ptc-1")].update(
        dispatch_gen="g-2p", owns_watch=False, owns_user=False, prev_gen="g-1"
    )
    cache.kv[keys.rb_run_key("cos-1", "ptc-1")] = {
        "run_id": "rb-0",
        "dispatch_gen": "g-0",
    }

    resolved, drained = await phantoms.resolve_orphaned_watch(
        cache, "ptc-1", "cos-1", "u-1", fencer_gen="g-2p", job_gen="g-1"
    )

    assert (resolved, drained) == (True, "rb-0")
    assert keys.rb_run_key("cos-1", "ptc-1") not in cache.kv
    assert "ptc-1" not in cache.client.sets.get(
        keys.watch_key("cos-1"), set()
    )
    assert "ptc-1" not in cache.client.sets.get(
        keys.user_pending_key("u-1"), set()
    )
    from src.server.contracts.handoff_keys import rb_done_key

    assert cache.client.lists[rb_done_key("cos-1")] == ["rb-0"]


@pytest.mark.asyncio
async def test_resolve_surrogate_matches_the_carried_owner_gen():
    """Codex round-16 P2 pin: chained retained phantoms — owner G1's clear is
    fenced by phantom G3, which displaced phantom G2, which displaced G1. G3
    carries owner_gen=G1 (G2 could never produce a clear), so G1's clear
    still surrogate-authorizes the pair teardown instead of stranding the
    memberships and cap slot to the 24h TTL."""
    cache = _FakeCache()
    _seed_dispatched(cache, "cos-1", ["ptc-1"])
    cache.kv[keys.origin_key("ptc-1")].update(
        dispatch_gen="g-3",
        owns_watch=False,
        owns_user=False,
        prev_gen="g-2",
        owner_gen="g-1",
    )

    resolved, drained = await phantoms.resolve_orphaned_watch(
        cache, "ptc-1", "cos-1", "u-1", fencer_gen="g-3", job_gen="g-1"
    )

    assert (resolved, drained) == (True, None)
    assert "ptc-1" not in cache.client.sets.get(
        keys.watch_key("cos-1"), set()
    )
    assert "ptc-1" not in cache.client.sets.get(
        keys.user_pending_key("u-1"), set()
    )
    assert "g-3" in cache.client.sets[keys.rb_resolved_key("ptc-1")]


@pytest.mark.asyncio
async def test_reserve_records_immediate_prev_and_carries_the_owner_anchor():
    """Codex round-16 P2 pin, via the REAL reserve(): ``prev_gen`` is always
    the immediately displaced gen (it may be mid-admission and still able to
    terminate), while ``owner_gen`` anchors to the nearest displaced ancestor
    certain to produce a clear — carried THROUGH an unadmitted non-owning
    phantom, taken verbatim from an admitted predecessor, and granted to a
    legacy blob without lineage flags (round-15 parity)."""
    cache = _FakeCache()
    dispatcher, analyst, user = "cos-1", "ptc-1", "u-1"
    origin_key = keys.origin_key(analyst)

    lineage_fields = ("owns_watch", "owns_user", "prev_gen", "owner_gen", "admitted_gen")

    async def _reserve_over(predecessor: dict) -> dict:
        _seed_dispatched(cache, dispatcher, [analyst], user)
        base = {
            k: v
            for k, v in cache.kv[origin_key].items()
            if k not in lineage_fields
        }
        cache.kv[origin_key] = {**base, **predecessor}
        with patch(
            "src.utils.cache.redis_cache.get_cache_client", return_value=cache
        ):
            async with reserve.reserve(dispatcher, analyst, "ws-1", "fws-1", user) as slot:
                assert slot.error is None
                stored = dict(cache.kv[origin_key])
                assert stored["dispatch_gen"] == slot.dispatch_gen
                return stored

    # Unadmitted, non-owning phantom: immediate prev, carried owner.
    stored = await _reserve_over(
        {
            "dispatch_gen": "g-2",
            "owns_watch": False,
            "owns_user": False,
            "prev_gen": "g-1",
            "owner_gen": "g-1",
        }
    )
    assert stored["prev_gen"] == "g-2"
    assert stored["owner_gen"] == "g-1"

    # Admitted predecessor: anchors itself.
    stored = await _reserve_over(
        {
            "dispatch_gen": "g-2",
            "admitted_gen": "g-2",
            "owns_watch": False,
            "owns_user": False,
            "prev_gen": "g-1",
        }
    )
    assert stored["prev_gen"] == "g-2"
    assert stored["owner_gen"] == "g-2"

    # Legacy blob without lineage flags: anchors itself (round-15 parity).
    stored = await _reserve_over({"dispatch_gen": "g-2"})
    assert stored["prev_gen"] == "g-2"
    assert stored["owner_gen"] == "g-2"


@pytest.mark.asyncio
async def test_refresh_reservation_phantom_resolution_spares_predecessor_delivery():
    """Codex round-15 P0 lifecycle repro, through the REAL reserve/clear/
    resolve/rollback paths: G2 admitted+completed with its report-back still
    queued; G3 refresh-reserves the pair; a stale G1 error clear is fenced
    by G3 and resolved (G3 receipted → its admission 503s → rollback). G2's
    origin AND both memberships must survive the whole dance — its queued
    summary still delivers."""
    cache = _FakeCache()
    dispatcher, analyst, user = "cos-1", "ptc-1", "u-1"
    _seed_dispatched(cache, dispatcher, [analyst], user)
    cache.kv[keys.origin_key(analyst)].update(
        dispatch_gen="g-2", admitted_gen="g-2"
    )

    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
        async with reserve.reserve(dispatcher, analyst, "ws-1", "fws-1", user) as slot:
            assert slot.error is None
            g3 = slot.dispatch_gen
            # G1's stale error clear lands mid-reservation: fenced by G3.
            outcome = await pointer.clear_handoff_report_back(
                cache, analyst, dispatcher, expected_gen="g-1"
            )
            assert not outcome
            assert outcome.fencer_gen == g3
            resolved, _ = await phantoms.resolve_orphaned_watch(
                cache, analyst, dispatcher, user, fencer_gen=g3, job_gen="g-1"
            )
            assert resolved
            assert g3 in cache.client.sets[keys.rb_resolved_key(analyst)]
            # Inherited pair state untouched mid-flight.
            assert analyst in cache.client.sets[keys.watch_key(dispatcher)]
            # No commit → G3's refused admission (receipt → 503) rolls back.

    restored = cache.kv[keys.origin_key(analyst)]
    assert restored["dispatch_gen"] == "g-2"
    assert restored["admitted_gen"] == "g-2"
    assert analyst in cache.client.sets[keys.watch_key(dispatcher)]
    assert analyst in cache.client.sets[keys.user_pending_key(user)]


@pytest.mark.asyncio
async def test_a_summarys_clear_fenced_by_a_phantom_continuation_still_drains_the_pair():
    """Lifecycle repro through the REAL reserve, teardown and resolver: G1
    was admitted and its summary ran, and meanwhile a continuation reserved
    G2 and lost its 409, so no run will ever back G2. The summary's
    consumption clear for G1 is fenced by G2, and nothing else would drain
    the pair before the origin expires: the clear itself must resolve it."""
    cache = _FakeCache()
    dispatcher, analyst, user = "cos-1", "ptc-1", "u-1"
    _seed_dispatched(cache, dispatcher, [analyst], user)
    cache.kv[keys.origin_key(analyst)].update(
        dispatch_gen="g-1", admitted_gen="g-1"
    )
    cache.kv[keys.rb_run_key(dispatcher, analyst)] = {
        "run_id": "rb-1",
        "request_key": "rk-1",
        "dispatch_gen": "g-1",
    }

    @asynccontextmanager
    async def _owned(job_id, attempts):
        yield True

    with (
        patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache),
        patch("src.server.database.runs.outbox.fenced_job_guard", _owned),
    ):
        async with reserve.reserve(dispatcher, analyst, "ws-1", "fws-1", user) as slot:
            assert slot.error is None
            g2 = slot.dispatch_gen
            slot.commit()  # the ambiguous POST retains the reservation

        await core._exec_watch_clear(
            {
                "hook_outbox_id": "job-wc",
                "hook_type": "watch_clear",
                "payload": analyst_payload(
                    analyst, user_id=user, error_wake=False, dispatch_gen="g-1"
                ),
                "run_id": "rb-1",
                "attempts": 1,
                "ordering_key": dispatcher,
            }
        )

    assert analyst not in cache.client.sets.get(keys.watch_key(dispatcher), set())
    assert analyst not in cache.client.sets.get(keys.user_pending_key(user), set())
    assert g2 in cache.client.sets[keys.rb_resolved_key(analyst)]
    assert cache.client.lists[keys.rb_done_key(dispatcher)] == ["rb-1"]
    ((_, wake_msg),) = cache.client.published
    assert '"cleared": true' in wake_msg
    assert "error" not in wake_msg


@pytest.mark.asyncio
async def test_resolve_suppressed_when_origin_gone():
    """Pair already cleared: nothing to resolve, nothing receipted."""
    cache = _FakeCache()

    resolved, drained = await phantoms.resolve_orphaned_watch(
        cache, "ptc-1", "cos-1", "u-1", fencer_gen="g-PHANTOM"
    )

    assert (resolved, drained) == (False, None)
    assert keys.rb_resolved_key("ptc-1") not in cache.client.sets


# ---------------------------------------------------------------------------
# admit_dispatch_gen / retract_dispatch_gen — the pre-START phantom-refusal
# gate (2.4d): ONE Lua refuses generations the orphan resolver receipted and
# stamps pre-START intent on the origin (first stamp wins per generation);
# the retract CAS releases only the exact (gen, run) that stamped.
# ---------------------------------------------------------------------------


def _gate_cache(gen: str = "g-1"):
    cache = _FakeCache()
    _seed_dispatched(cache, "cos-1", ["ptc-1"])
    cache.kv[keys.origin_key("ptc-1")]["dispatch_gen"] = gen
    return cache


@pytest.mark.asyncio
async def test_admit_stamps_pre_start_intent():
    cache = _gate_cache()
    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
        assert await reserve.admit_dispatch_gen("ptc-1", "g-1", "run-1") is True
    origin = cache.kv[keys.origin_key("ptc-1")]
    assert origin["admitted_gen"] == "g-1"
    assert origin["admitted_run"] == "run-1"


@pytest.mark.asyncio
async def test_admit_refuses_receipted_gen():
    """A generation the orphan resolver receipted as phantom must never
    admit late — its watch state is gone; the turn's report-back would
    silently drop."""
    cache = _gate_cache()
    cache.client.sets[keys.rb_resolved_key("ptc-1")] = {"g-1"}
    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
        assert await reserve.admit_dispatch_gen("ptc-1", "g-1", "run-1") is False
    assert "admitted_gen" not in cache.kv[keys.origin_key("ptc-1")]


@pytest.mark.asyncio
async def test_admit_first_stamp_wins_for_same_gen_retransmit():
    """A same-gen retransmit racing its sibling still admits (the START-txn
    dedup decides the winner) but must not re-token the stamp — else the
    loser's retract could strip it from under the live winner."""
    cache = _gate_cache()
    cache.kv[keys.origin_key("ptc-1")]["admitted_gen"] = "g-1"
    cache.kv[keys.origin_key("ptc-1")]["admitted_run"] = "run-A"
    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
        assert await reserve.admit_dispatch_gen("ptc-1", "g-1", "run-B") is True
    assert cache.kv[keys.origin_key("ptc-1")]["admitted_run"] == "run-A"


@pytest.mark.asyncio
async def test_admit_moved_origin_admits_without_stamping():
    """A newer reservation displaced this generation: that lifecycle isn't
    ours to write, so no stamp — but the dispatch still admits and runs as
    an ordinary turn whose report-back finds the pair settled."""
    cache = _gate_cache(gen="g-2")
    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
        assert await reserve.admit_dispatch_gen("ptc-1", "g-1", "run-1") is True
    assert "admitted_gen" not in cache.kv[keys.origin_key("ptc-1")]


@pytest.mark.asyncio
async def test_admit_fails_closed_when_gate_unavailable():
    disabled = _FakeCache()
    disabled.enabled = False
    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=disabled):
        assert await reserve.admit_dispatch_gen("ptc-1", "g-1", "run-1") is False

    broken = _gate_cache()
    broken.client.eval = AsyncMock(side_effect=ConnectionError("redis down"))
    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=broken):
        assert await reserve.admit_dispatch_gen("ptc-1", "g-1", "run-1") is False


@pytest.mark.asyncio
async def test_retract_releases_only_the_exact_stamp():
    """The retract CAS is scoped to the exact (gen, run) that stamped: a
    foreign run or foreign generation never strips a live sibling's stamp."""
    origin_key = keys.origin_key("ptc-1")
    cache = _gate_cache()
    cache.kv[origin_key]["admitted_gen"] = "g-1"
    cache.kv[origin_key]["admitted_run"] = "run-1"

    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
        await reserve.retract_dispatch_gen("ptc-1", "g-1", "run-2")
        assert cache.kv[origin_key]["admitted_run"] == "run-1"
        await reserve.retract_dispatch_gen("ptc-1", "g-2", "run-1")
        assert cache.kv[origin_key]["admitted_run"] == "run-1"
        await reserve.retract_dispatch_gen("ptc-1", "g-1", "run-1")

    assert "admitted_gen" not in cache.kv[origin_key]
    assert "admitted_run" not in cache.kv[origin_key]
    assert cache.kv[origin_key]["dispatch_gen"] == "g-1"


@pytest.mark.asyncio
async def test_resolve_spares_a_foreign_generations_pointer():
    """The pointer drain is gen-gated: a pointer a THIRD generation just
    re-established survives the phantom's resolution."""
    cache = _FakeCache()
    _seed_phantom(cache, ptr={"run_id": "rb-NEW", "dispatch_gen": "g-3"})
    ptr_key = keys.rb_run_key("cos-1", "ptc-1")

    resolved, drained = await phantoms.resolve_orphaned_watch(
        cache, "ptc-1", "cos-1", "u-1", fencer_gen="g-PHANTOM"
    )

    assert (resolved, drained) == (True, None)
    assert cache.kv[ptr_key] == {"run_id": "rb-NEW", "dispatch_gen": "g-3"}


@pytest.mark.asyncio
async def test_resolve_without_dispatcher_thread():
    """Unresolvable dispatching thread: only the user membership can fall — the ''
    KEYS guards keep the script off the watch/pointer keys entirely."""
    cache = _FakeCache()
    cache.kv[keys.origin_key("ptc-1")] = {
        **_origin("ptc-1"),
        "dispatch_gen": "g-PHANTOM",
        "owns_user": True,
    }
    cache.client.sets.setdefault(
        keys.user_pending_key("u-1"), set()
    ).add("ptc-1")

    resolved, drained = await phantoms.resolve_orphaned_watch(
        cache, "ptc-1", None, "u-1", fencer_gen="g-PHANTOM"
    )

    assert (resolved, drained) == (True, None)
    assert "ptc-1" not in cache.client.sets.get(
        keys.user_pending_key("u-1"), set()
    )


@pytest.mark.asyncio
async def test_failing_stampers_retract_spares_same_gen_siblings_intent(
    _stub_ledger,
):
    """Pre-START intent is per contender: same-gen admission B admits behind
    first-stamper A; A's priming-failure retract removes only A's own
    ``pending_runs`` entry, so the resolver still defers while B heads to
    START — the Redis first stamper is not necessarily the Postgres START
    winner. Only after B's own retract does the generation resolve as a
    true phantom."""
    cache = _gate_cache()
    watch_key = keys.watch_key("cos-1")
    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
        assert await reserve.admit_dispatch_gen("ptc-1", "g-1", "run-A") is True
        assert await reserve.admit_dispatch_gen("ptc-1", "g-1", "run-B") is True
        await reserve.retract_dispatch_gen("ptc-1", "g-1", "run-A")

    origin = cache.kv[keys.origin_key("ptc-1")]
    assert "admitted_gen" not in origin  # A's stamp CAS-released
    assert origin["pending_runs"] == {"run-B": True}  # B's protection survives

    resolved, _ = await phantoms.resolve_orphaned_watch(
        cache, "ptc-1", "cos-1", "u-1", fencer_gen="g-1"
    )
    assert resolved is False
    assert "ptc-1" in cache.client.sets[watch_key]

    with patch("src.utils.cache.redis_cache.get_cache_client", return_value=cache):
        await reserve.retract_dispatch_gen("ptc-1", "g-1", "run-B")
    resolved, _ = await phantoms.resolve_orphaned_watch(
        cache, "ptc-1", "cos-1", "u-1", fencer_gen="g-1"
    )
    assert resolved is True
    assert "ptc-1" not in cache.client.sets.get(watch_key, set())


@pytest.mark.asyncio
async def test_resolve_restores_memberships_when_same_gen_start_raced(
    _stub_ledger,
):
    """Cross-store TOCTOU: the pre-probe's negatives are not stable through
    the Redis mutation. When the fencer's own admission STARTs in the gap
    (row visible only at the post-resolve revalidation), the resolution is
    withdrawn: memberships restored with TTL, and the receipt un-receipted
    so the live run's retransmits aren't refused."""
    cache = _FakeCache()
    _seed_phantom(cache, gen="g-1")
    _stub_ledger.has_gen.side_effect = [False, True]  # pre-probe, revalidation

    resolved, drained = await phantoms.resolve_orphaned_watch(
        cache, "ptc-1", "cos-1", "u-1", fencer_gen="g-1"
    )

    assert (resolved, drained) == (False, None)
    watch_key = keys.watch_key("cos-1")
    user_key = keys.user_pending_key("u-1")
    assert "ptc-1" in cache.client.sets[watch_key]
    assert "ptc-1" in cache.client.sets[user_key]
    assert cache.client.ttls[watch_key] == keys.ORIGIN_TTL
    assert "g-1" not in cache.client.sets.get(
        keys.rb_resolved_key("ptc-1"), set()
    )


@pytest.mark.asyncio
async def test_resolve_restores_memberships_when_foreign_start_raced(
    _stub_ledger,
):
    """An ordinary continuation (never touches the admission gate) STARTing
    in the probe→script gap also withdraws the resolution — its report-back
    needs the memberships the script just dropped. The phantom stays
    receipted (it is still a phantom); the pair settles via the live run's
    own terminal lifecycle."""
    cache = _FakeCache()
    _seed_phantom(cache, gen="g-1")
    _stub_ledger.active.side_effect = [
        None,
        {"conversation_response_id": "run-LIVE"},
    ]

    resolved, drained = await phantoms.resolve_orphaned_watch(
        cache, "ptc-1", "cos-1", "u-1", fencer_gen="g-1"
    )

    assert (resolved, drained) == (False, None)
    assert "ptc-1" in cache.client.sets[keys.watch_key("cos-1")]
    assert "ptc-1" in cache.client.sets[keys.user_pending_key("u-1")]
    assert "g-1" in cache.client.sets[keys.rb_resolved_key("ptc-1")]


# ---------------------------------------------------------------------------
# watch_wakes: registration proven before the snapshot read
#
# The wire contract is unchanged by the move to a per-worker demux — snapshot
# first, then deltas, and an unproven registration closes rather than serving
# a snapshot it cannot keep current. Only the mechanism moved.
# ---------------------------------------------------------------------------


@pytest.fixture
def wake_listener():
    from src.server.services.report_back.handoff.wake_listener import ThreadWakeListener

    ThreadWakeListener._instance = None
    inst = ThreadWakeListener.get_instance()
    yield inst
    ThreadWakeListener._instance = None


_WAKE_CACHE = SimpleNamespace(enabled=True, client=SimpleNamespace())


@pytest.mark.asyncio
async def test_watch_wakes_snapshots_only_after_registration_is_proven(
    wake_listener,
):
    # The slice must not be read against a pattern the server hasn't
    # registered: a wake published in that window would miss both the queue
    # and the snapshot.
    calls: list[str] = []

    async def _slice(tid):
        calls.append("slice")
        return {"thread_id": tid}

    async def _go_live():
        await asyncio.sleep(0.05)
        calls.append("live")
        wake_listener._go_live()

    with patch.object(
        status, "read_report_back_slice", new=AsyncMock(side_effect=_slice)
    ):
        # Hold the handle: the loop only weak-references tasks, so a discarded
        # one can be collected before it runs and wait_live would time out.
        go_live = asyncio.create_task(_go_live())
        gen = core.watch_wakes(_WAKE_CACHE, "th-ack")
        first = await gen.__anext__()
        await gen.aclose()
        await go_live

    assert first.startswith(f"event: {wake.SNAPSHOT_EVENT}")
    assert calls == ["live", "slice"]
    assert "th-ack" not in wake_listener._subs  # detached on close


@pytest.mark.asyncio
async def test_watch_wakes_closes_when_listener_never_registers(wake_listener):
    # Registration unproven (Redis stalled, or the listener is down). Serving
    # a snapshot anyway leaves the client believing it is being watched; the
    # stream must CLOSE and let the paced client retry.
    with (
        patch.object(wake, "_LIVE_TIMEOUT_S", 0.05),
        patch.object(status, "read_report_back_slice", new=AsyncMock()) as sl,
    ):
        gen = core.watch_wakes(_WAKE_CACHE, "th-stall")
        with pytest.raises(StopAsyncIteration):
            await gen.__anext__()
    sl.assert_not_awaited()
    assert "th-stall" not in wake_listener._subs


@pytest.mark.asyncio
async def test_watch_wakes_delivers_a_wake_that_raced_the_snapshot(wake_listener):
    # Attach is await-free, so a wake published while the slice is being read
    # is already queued. It must NOT be swallowed: state first, then the delta.
    async def _slice(tid):
        # Publish mid-read, exactly as a racing report-back would.
        wake_listener._dispatch(
            {
                "type": "pmessage",
                "channel": b"thread:wake:th-race",
                "data": b'{"run_id": "rb-early"}',
            }
        )
        return {"thread_id": tid}

    wake_listener._go_live()
    with patch.object(
        status, "read_report_back_slice", new=AsyncMock(side_effect=_slice)
    ):
        gen = core.watch_wakes(_WAKE_CACHE, "th-race")
        first = await gen.__anext__()
        second = await gen.__anext__()
        await gen.aclose()

    assert first.startswith(f"event: {wake.SNAPSHOT_EVENT}")
    assert second.startswith(f"event: {wake.WAKE_EVENT}")
    assert "rb-early" in second


@pytest.mark.asyncio
async def test_watch_wakes_resnapshots_after_a_listener_reconnect(wake_listener):
    # A reconnect means deltas were lost — pub/sub has no replay — so the
    # viewer re-reads state instead of resuming.
    wake_listener._go_live()
    with (
        patch.object(wake, "_RESYNC_JITTER_S", 0.0),
        patch.object(wake, "WAKE_KEEPALIVE_INTERVAL", 0.05),
        patch.object(
            status,
            "read_report_back_slice",
            new=AsyncMock(return_value={"thread_id": "th-rs"}),
        ),
    ):
        gen = core.watch_wakes(_WAKE_CACHE, "th-rs")
        first = await gen.__anext__()
        wake_listener._go_dark()
        wake_listener._go_live()
        second = await gen.__anext__()
        await gen.aclose()

    assert first.startswith(f"event: {wake.SNAPSHOT_EVENT}")
    assert second.startswith(f"event: {wake.SNAPSHOT_EVENT}")


@pytest.mark.asyncio
async def test_watch_wakes_closes_when_a_resync_snapshot_fails(wake_listener):
    # Deltas were lost AND the state meant to replace them didn't arrive.
    # Resuming here leaves the client silently stale, so close instead.
    reads = [{"thread_id": "th-fail"}, RuntimeError("slice down")]

    async def _slice(_tid):
        item = reads.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    wake_listener._go_live()
    with (
        patch.object(wake, "_RESYNC_JITTER_S", 0.0),
        patch.object(wake, "WAKE_KEEPALIVE_INTERVAL", 0.05),
        patch.object(
            status, "read_report_back_slice", new=AsyncMock(side_effect=_slice)
        ),
    ):
        gen = core.watch_wakes(_WAKE_CACHE, "th-fail")
        assert (await gen.__anext__()).startswith(f"event: {wake.SNAPSHOT_EVENT}")
        wake_listener._go_dark()
        wake_listener._go_live()
        with pytest.raises(StopAsyncIteration):
            await gen.__anext__()
    assert "th-fail" not in wake_listener._subs


# ---------------------------------------------------------------------------
# A message to the dispatching thread as the analyst's last step is the report
# ---------------------------------------------------------------------------


def _latest_is(run_id: str):
    """The analyst thread's latest run, and no summary of this job started."""
    import contextlib

    stack = contextlib.ExitStack()
    stack.enter_context(
        patch(
            "src.server.database.runs.lifecycle.get_latest_attempt",
            AsyncMock(return_value={"conversation_response_id": run_id}),
        )
    )
    stack.enter_context(
        patch(
            "src.server.database.runs.lifecycle.find_run_by_request_key",
            AsyncMock(return_value=None),
        )
    )
    return stack


@pytest.mark.asyncio
async def test_a_message_as_the_last_step_closes_the_report_back():
    """Case 1: the message is the report. Nothing is posted; the pair is
    released as a summary turn's end would, and the message is marked as
    the report for the sender's slip."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])

    h = _ExecHarness(cache, messages=(("m-2",), True, False))
    with _latest_is("ptc-run-1"), patch.object(
        executor.wake, "publish_wake", AsyncMock()
    ) as publish:
        await h.run(_job(analyst))

    h.post.assert_not_awaited()
    h.park.assert_not_awaited()
    assert not cache.client.sets.get(keys.watch_key(dispatcher))
    assert keys.origin_key(analyst) not in cache.kv
    publish.assert_awaited_once_with(cache, dispatcher, cleared=True)
    h.mark_as_report.assert_awaited_once_with(["m-2"], cur=h.cur)


@pytest.mark.asyncio
async def test_a_closing_mark_that_fails_leaves_the_pair_for_the_retry():
    """The mark is written before the pair is released, so a failed one
    nacks the job with the pair still standing, which the retry closes."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])

    h = _ExecHarness(cache, messages=(("m-2",), True, False))
    h.mark_as_report.side_effect = RuntimeError("db down")
    with _latest_is("ptc-run-1"), patch.object(
        executor.wake, "publish_wake", AsyncMock()
    ) as publish:
        with pytest.raises(RuntimeError):
            await h.run(_job(analyst))

    assert analyst in cache.client.sets[keys.watch_key(dispatcher)]
    assert keys.origin_key(analyst) in cache.kv
    publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_closing_message_overtaken_by_a_newer_run_leaves_it_the_pair():
    """A newer run on the analyst's thread took the report over: it owes
    its own, so the close releases nothing."""
    cache = _FakeCache()
    dispatcher, analyst = "cos-1", "ptc-1"
    _seed_dispatched(cache, dispatcher, [analyst])

    h = _ExecHarness(cache, messages=(("m-2",), False, False))
    with _latest_is("newer-run"):
        await h.run(_job(analyst))

    h.post.assert_not_awaited()
    assert analyst in cache.client.sets[keys.watch_key(dispatcher)]
    h.mark_as_report.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_closing_message_still_posts_a_report_an_automation_sends_on():
    """Only the summary turn sends to the automation run's targets, so the
    report is posted, with the plain outcome."""
    cache = _FakeCache()
    _seed_dispatched(cache, "cos-1", ["ptc-1"])

    h = _ExecHarness(cache, messages=(("m-2",), False, False))
    with patch.object(executor.requested_from, "deliveries", return_value=[object()]):
        await h.run(_job("ptc-1"))
        h.post.assert_awaited_once()
        owed = h.post.await_args.args[1]
        assert owed.last_step_messages == ("m-2",) and not owed.closed_by_message


@pytest.mark.asyncio
@pytest.mark.parametrize("final_status", ["error", "cancelled"])
async def test_a_run_that_did_not_complete_reports_whatever_it_sent(final_status):
    """Case 4: a failed or stopped run reports as before; what it sent is
    not read."""
    cache = _FakeCache()
    _seed_dispatched(cache, "cos-1", ["ptc-1"])

    h = _ExecHarness(cache, messages=(("m-2",), True, False))
    await h.run(_job("ptc-1", final_status=final_status))

    h.messages.assert_not_awaited()
    h.post.assert_awaited_once()
    assert not h.post.await_args.args[1].closed_by_message


def _owed(**kwargs) -> executor.OwedAnalystReport:
    return executor.OwedAnalystReport(
        origin=_origin("ptc-1"),
        dispatcher_thread_id="cos-1",
        analyst_thread_id="ptc-1",
        final_status=kwargs.pop("final_status", "completed"),
        run_id="ptc-run-1",
        **kwargs,
    )


async def _told(owed) -> str:
    with (
        patch.object(executor, "_workspace_name", AsyncMock(return_value="Semis")),
        patch.object(executor, "_reported_runs", AsyncMock(return_value=["ptc-run-1"])),
        patch.object(executor, "_taken_hand_offs", AsyncMock(return_value=[])),
    ):
        message, _ = await executor.report_message(owed)
    return message


_H = (
    "<system>\n"
    'The work you sent to thread ptc-1 in the "Semis" workspace has '
    "completed. It last messaged you before more work, so its result may not be "
    "in that message; read it with `la threads output ptc-1`.\n"
    "</system>"
)


@pytest.mark.asyncio
async def test_a_message_before_more_work_points_the_report_at_the_result():
    """Case 2: wording H, verbatim."""
    assert await _told(_owed(messaged_before=True)) == _H


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "owed",
    [
        _owed(),
        # Ended on a message, but posted for an automation's sends.
        _owed(last_step_messages=("m-2",), messaged_before=True),
        _owed(final_status="error", messaged_before=True),
    ],
    ids=["no-message", "last-step-message", "failed"],
)
async def test_other_reports_keep_their_outcome(owed):
    told = await _told(owed)
    assert "messaged you" not in told
    assert told.startswith("<system>\nThe work you sent to thread ptc-1")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("sent", "last", "expected"),
    [
        # A message in the last step (anywhere in its batch), another before.
        ({"m-1", "m-2"}, {"m-9", "m-2"}, (("m-2",), True, False)),
        # Messaged, then a step that sent nothing.
        ({"m-1"}, set(), ((), True, False)),
        # The last step was an earlier run's of the chain: still the last.
        ({"m-1"}, {"m-1"}, (("m-1",), False, False)),
        # Its last step messaged another thread only.
        ({"m-1"}, {"m-7"}, ((), True, False)),
        # Nothing to the dispatching thread.
        (set(), {"m-7"}, ((), False, False)),
    ],
    ids=["last-and-before", "before-only", "across-interrupt", "other-thread", "none"],
)
async def test_what_the_run_sent_the_dispatching_thread(sent, last, expected):
    with (
        patch(
            "src.server.database.runs.lifecycle.get_continued_runs",
            AsyncMock(return_value=["run-a", "run-b"]),
        ),
        patch(
            "src.server.database.agent_messages.has_messaged", AsyncMock(return_value=True)
        ),
        patch(
            "src.server.database.agent_messages.still_going_by_runs", AsyncMock(return_value=False)
        ),
        patch(
            "src.server.database.agent_messages.delivered_by_runs", AsyncMock(return_value=sent)
        ) as sent_by,
        patch(
            "src.server.services.agent_messages.last_step_messages",
            AsyncMock(return_value=last),
        ) as last_step,
    ):
        got = await executor._messages_to_dispatcher("ptc-1", "cos-1", "run-b")

    assert got == expected
    sent_by.assert_awaited_once_with("ptc-1", "cos-1", ["run-a", "run-b"])
    if sent:
        last_step.assert_awaited_once_with("ptc-1")


@pytest.mark.asyncio
async def test_a_run_that_never_messaged_the_thread_costs_one_read():
    """The common report: one query rules messages out, so the continued runs
    and the checkpoint are never read."""
    with (
        patch(
            "src.server.database.agent_messages.has_messaged", AsyncMock(return_value=False)
        ) as messaged,
        patch(
            "src.server.database.runs.lifecycle.get_continued_runs", AsyncMock()
        ) as continued,
        patch("src.server.database.agent_messages.delivered_by_runs", AsyncMock()) as sent_by,
        patch("src.server.services.agent_messages.last_step_messages", AsyncMock()) as last,
    ):
        got = await executor._messages_to_dispatcher("ptc-1", "cos-1", "run-b")

    assert got == ((), False, False)
    messaged.assert_awaited_once_with("ptc-1", "cos-1")
    continued.assert_not_awaited()
    sent_by.assert_not_awaited()
    last.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("continued", "asked"),
    [(["run-a", "run-b"], ["run-a", "run-b"]), (None, ["run-b"])],
    ids=["continued-runs", "its-own-run"],
)
async def test_a_message_still_on_its_way_is_read_before_the_delivered_ones(continued, asked):
    """A message settles only forward, so asking what is still going first
    means the delivered read after it cannot miss one settling in between."""
    order = []
    with (
        patch("src.server.database.agent_messages.has_messaged", AsyncMock(return_value=True)),
        patch(
            "src.server.database.runs.lifecycle.get_continued_runs",
            AsyncMock(return_value=continued),
        ),
        patch(
            "src.server.database.agent_messages.still_going_by_runs",
            AsyncMock(side_effect=lambda *a: order.append("going") or True),
        ) as going,
        patch(
            "src.server.database.agent_messages.delivered_by_runs",
            AsyncMock(side_effect=lambda *a: order.append("delivered") or set()),
        ),
    ):
        got = await executor._messages_to_dispatcher("ptc-1", "cos-1", "run-b")

    assert got == ((), False, True)
    assert order == ["going", "delivered"]
    going.assert_awaited_once_with("ptc-1", "cos-1", asked)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "deliveries, payload_extra",
    [([object()], {}), ([], {"dispatched_run_id": "rb-1"})],
    ids=["summary-must-post", "summary-started"],
)
async def test_a_summary_no_message_can_replace_goes_when_the_messages_cannot_be_read(
    deliveries, payload_extra
):
    """An automation's deliveries need the summary, and a started summary is
    already the report: a failed read of the messages words it plainly
    instead of holding it back."""
    cache = _FakeCache()
    _seed_dispatched(cache, "cos-1", ["ptc-1"])
    with (
        patch.object(executor.requested_from, "deliveries", return_value=deliveries),
        patch.object(executor, "_messages_to_dispatcher", AsyncMock(side_effect=RuntimeError("db"))),
    ):
        owed = await executor.analyst_report_verdict(cache, _job("ptc-1", **payload_extra))

    assert isinstance(owed, executor.OwedAnalystReport)
    assert owed.last_step_messages == () and owed.messaged_before is False


@pytest.mark.asyncio
async def test_a_report_a_message_can_replace_waits_for_the_messages_to_be_read():
    cache = _FakeCache()
    _seed_dispatched(cache, "cos-1", ["ptc-1"])
    with (
        patch.object(executor.requested_from, "deliveries", return_value=[]),
        patch.object(executor, "_messages_to_dispatcher", AsyncMock(side_effect=RuntimeError("db"))),
        pytest.raises(RuntimeError),
    ):
        await executor.analyst_report_verdict(cache, _job("ptc-1"))


@pytest.mark.asyncio
async def test_a_steered_report_leaves_a_closing_message_to_its_executor():
    """A live turn never takes in a report its message already made."""
    from src.server.services.report_back import steer

    with patch.object(
        executor,
        "analyst_report_verdict",
        AsyncMock(return_value=_owed(last_step_messages=("m-2",))),
    ):
        offer = await steer._analyst_offer(
            {"hook_outbox_id": "job-1", "run_id": "ptc-run-1"}, "cos-1"
        )
    assert offer is None
