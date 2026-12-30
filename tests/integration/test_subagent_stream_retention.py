"""How long a subagent run's Redis streams outlive it, against real Postgres
and Redis.

A run is admitted, streamed, checkpointed and settled through the code a turn
uses, less the model, and its turn is then collected. Which streams shorten to
the reconnect window depends on a ledger UPDATE, a Lua ownership check and
EXPIRE's own rules, which fakes only imitate. Requires ``REDIS_URL``.
"""

from __future__ import annotations

import asyncio
import os
import time
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from langchain_core.messages import AIMessage, HumanMessage
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from harness.agent.middleware.background_subagent import run_executor
from harness.agent.middleware.background_subagent.redis_stream import (
    run_stream_key,
    task_stream_key,
)
from harness.agent.middleware.background_subagent.workflow.ui_snapshot import (
    task_namespace_graph,
)
from harness.agent.state import DeltaAgentState
from src.server import runtime
from src.server.database.runs import subagent_captures
from src.server.database.runs import subagent_runs as sr_db
from src.server.database.runs.subagent_captures import ArchivedRun
from src.server.services import (
    stream_retention_sweep,
    transcripts,
    workspace_manager,
)
from src.server.services.background_registry_store import BackgroundRegistryStore
from src.server.services.history.reader import CheckpointHistoryReader
from src.server.services.history.replay import refresh
from src.server.services.runs import (
    subagent_archive,
    subagent_collection,
    subagent_usage,
)
from src.server.services.runs.subagent_archive import TASK_STREAM_RETENTION_SECONDS
from src.server.services.stream_retention_sweep import StreamRetentionSweeper
from src.utils.cache import redis_cache, stream_pool
from tests.conftest import create_test_app
from tests.integration.fork_fixtures import start_turn

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

WINDOW = TASK_STREAM_RETENTION_SECONDS
FULL = 86400


class Turn:
    """One turn's subagents, driven the way the Task tool drives them."""

    def __init__(self, thread_id, workspace_id, user_id, saver, redis):
        self.thread_id, self.workspace_id, self.user_id = thread_id, workspace_id, user_id
        self.redis, self.registry, self.parent = redis, None, None
        self.orphans: list[asyncio.Task] = []
        self.graph = task_namespace_graph(DeltaAgentState, saver)

    async def open(self, text="go"):
        self.parent, _ = await start_turn(self.thread_id, text)
        self.registry = await BackgroundRegistryStore.get_instance().get_or_create_registry(
            self.thread_id
        )

    async def end(self):
        from src.server.database.runs.lifecycle import RunOutcome, finalize_run

        await finalize_run(
            run_id=self.parent, thread_id=self.thread_id,
            outcome=RunOutcome(status="completed"),
        )
        return await self.registry.claim_run_subagents(self.parent, self.parent)

    async def register(self, name, *, owner=None):
        return await self.registry.register(
            f"call-{uuid.uuid4()}", name, "work", "general-purpose",
            run_id=self.parent, owner_task_id=owner.task_id if owner else None,
        )

    async def launch(self, name, *, owner=None, **kwargs):
        task = await self.register(name, owner=owner)
        await self.run(task, cause="init", **kwargs)
        return task

    async def run(
        self, task, *, cause, checkpoint=True, answer="the answer",
        hold: asyncio.Event | None = None,
    ):
        ledger = self.registry.run_ledger
        task.task_run_id = await ledger.start_task_run(
            task_id=task.task_id, cause=cause,
            # As the workflow driver admits its children: they report to it.
            parent_run_id=None if task.owner_task_id else self.parent,
            launch_tool_call_id=f"{task.tool_call_id}-{cause}-{uuid.uuid4()}",
        )
        await self.registry.write_task_meta(task, "running")
        lane = f"task:{task.task_id}"
        for event, data in (
            ("user_message", {"role": "user", "content": "work"}),
            ("message_chunk", {"id": "m", "content_type": "text", "content": answer}),
            ("provenance", {"source_type": "web_fetch", "identifier": f"https://e.com/{task.task_id}"}),
        ):
            await self.registry.append_captured_event(
                task.tool_call_id,
                {"event": event, "data": {"agent": lane, **data}, "ts": time.time()},
            )

        async def writer():
            if hold is not None:
                await hold.wait()
            if checkpoint:
                await self.graph.aupdate_state(
                    {
                        "configurable": {"thread_id": self.thread_id, "checkpoint_ns": lane},
                        "metadata": {"task_run_id": task.task_run_id},
                    },
                    {"messages": [HumanMessage("work"), AIMessage(answer)]},
                    as_node="noop",
                )
            await run_executor._settle_terminal_run(
                task, ledger_status="completed", ledger_failure=None,
                registry=self.registry, namespace_owner=None,
            )
            return {"success": True, "result": "the answer"}

        task.asyncio_task = asyncio.create_task(writer())
        if hold is None:
            await task.asyncio_task
        task.sse_drain_complete.set()

    async def collect(self, tasks, *, timeout=30.0, sandbox=None):
        await subagent_collection.collect_subagent_results_for_turn(
            self.thread_id, self.parent, tasks, self.workspace_id, self.user_id,
            timeout, sandbox=sandbox, track_orphan_collector=lambda _t, _r, job: self.orphans.append(job),
        )

    async def ttls(self, task, run_id=None) -> tuple[int, int]:
        return (
            await self.redis.ttl(task_stream_key(self.thread_id, task.task_id)),
            await self.redis.ttl(run_stream_key(self.thread_id, run_id or task.task_run_id)),
        )

    async def archived(self, *tasks) -> list[bool]:
        rows = [await sr_db.get_task_run(t.task_run_id) for t in tasks]
        return [r["capture_archived_at"] is not None for r in rows]


def short(ttls) -> bool:
    return all(0 < t <= WINDOW for t in ttls)


def full(ttls) -> bool:
    return all(FULL - 120 < t <= FULL for t in ttls)


@pytest_asyncio.fixture(loop_scope="session")
async def turn(
    seed_workspace, test_db_pool, patched_get_db_connection, transcript_rows, monkeypatch
):
    url = os.getenv("REDIS_URL")
    if not url:
        pytest.skip("requires a test REDIS_URL")
    from src.server.database.conversation import create_thread

    cache = redis_cache.RedisCacheClient(url=url, max_connections=20)
    await cache.connect()
    monkeypatch.setattr(redis_cache, "_cache_client", cache)
    saver = AsyncPostgresSaver(test_db_pool)
    monkeypatch.setattr(runtime, "checkpointer", saver)
    # REDIS_URL may be a shared dev Redis: another ledger's live streams would
    # read as orphans here, and its workers' lease and cursors are not ours.
    thread_id = str(uuid.uuid4())
    for name, value in {
        "_STREAM_PATTERN": f"*:stream:{thread_id}:*",
        "_LEGACY_META_PATTERNS": (),
        "_LEASE_KEY": f"sweep:test:{thread_id}:lease",
        "_CURSOR_KEY": f"sweep:test:{thread_id}:cursor",
    }.items():
        monkeypatch.setattr(stream_retention_sweep, name, value)
    monkeypatch.setattr(CheckpointHistoryReader, "_instance", CheckpointHistoryReader(saver))
    # What a settle starts in the background would outlive the test, holding
    # the tables its teardown truncates.
    monkeypatch.setattr(transcripts, "schedule_thread_export", lambda _t: None)
    monkeypatch.setattr(workspace_manager, "prune_if_archived_soon", lambda _t: None)
    monkeypatch.setattr(refresh, "schedule_replay_refresh", lambda *_a: None)
    # The collector's fixed waits: an SSE consumer that never attached, and
    # the pause before a write is tried again.
    monkeypatch.setattr(subagent_collection, "get_sse_drain_timeout", lambda: 0.1)
    real_sleep = asyncio.sleep
    monkeypatch.setattr(
        subagent_archive, "asyncio",
        SimpleNamespace(gather=asyncio.gather, sleep=lambda _s: real_sleep(0)),
    )

    workspace_id = str(seed_workspace["workspace_id"])
    await create_thread(
        conversation_thread_id=thread_id, workspace_id=workspace_id,
        current_status="completed", msg_type="agent",
    )
    t = Turn(thread_id, workspace_id, str(seed_workspace["user_id"]), saver, cache.client)
    await t.open()
    yield t
    BackgroundRegistryStore.get_instance()._registries.pop(thread_id, None)
    keys = [k async for k in cache.client.scan_iter(match=f"*{thread_id}*")]
    if keys:
        await cache.client.delete(*keys)
    await saver.adelete_thread(thread_id)
    await stream_pool.close_stream_reader_pool()
    await cache.disconnect()


async def _truncate(turn, task):
    """Lose one captured record, as a trim or an eviction would."""
    key = task_stream_key(turn.thread_id, task.task_id)
    first = (await turn.redis.xrange(key, count=1))[0][0]
    await turn.redis.xdel(key, first)


async def _provenance_lanes(conn, response_id) -> set[str]:
    rows = await (
        await conn.execute(
            "SELECT agent FROM provenance_records WHERE conversation_response_id = %s",
            (response_id,),
        )
    ).fetchall()
    return {r["agent"].removeprefix("task:") for r in rows}


async def test_each_run_is_retired_on_its_own_proof(turn, db_conn, monkeypatch):
    """Every way a run can miss its archive leaves only that run's streams on
    the full expiry."""
    ok, truncated, no_checkpoint, refused, last = [
        await turn.launch(n, checkpoint=n != "no_checkpoint")
        for n in ("ok", "truncated", "no_checkpoint", "refused", "last")
    ]
    tasks = await turn.end()
    assert all([full(await turn.ttls(t)) for t in tasks])
    await _truncate(turn, truncated)
    write = subagent_archive.replace_lane_provenance

    async def refuse_one(response_id, events, lanes):
        if f"task:{refused.task_id}" in lanes:
            raise RuntimeError("write refused")
        return await write(response_id, events, lanes)

    monkeypatch.setattr(subagent_archive, "replace_lane_provenance", refuse_one)

    await turn.collect(tasks)

    assert short(await turn.ttls(ok)) and short(await turn.ttls(last))
    for kept in (truncated, no_checkpoint, refused):
        assert full(await turn.ttls(kept)), kept.description
    assert await turn.archived(ok, truncated, no_checkpoint, refused, last) == [
        True, False, False, False, True,
    ]
    # A run with no checkpoint still had its sources recorded.
    assert await _provenance_lanes(db_conn, turn.parent) == {
        t.task_id for t in (ok, no_checkpoint, last)
    }


async def test_a_run_whose_image_was_not_stored_keeps_its_streams(turn, monkeypatch):
    """A failed upload is logged and dropped from the capture's answer, never
    raised. The image that did land is recorded either way."""
    from src.server.services.persistence import image_capture
    from src.utils import storage

    kept = await turn.launch("lost", answer="![a](a.png) and ![b](b.png)")
    ok = await turn.launch("stored", answer="![a](a.png)")
    tasks = await turn.end()
    monkeypatch.setattr(storage, "is_storage_enabled", lambda: True)

    async def only_a(paths, _sandbox, **_kw):
        return {p: f"https://cdn.example.com/{p}" for p in paths if p == "a.png"}

    monkeypatch.setattr(image_capture, "capture_images", only_a)

    await turn.collect(tasks, sandbox=object())

    assert short(await turn.ttls(ok)) and full(await turn.ttls(kept))
    assert await turn.archived(ok, kept) == [True, False]
    for task in (ok, kept):
        facts = (await sr_db.get_task_run(task.task_run_id))["replay_facts"]
        assert "https://cdn.example.com/a.png" in str(facts)


async def test_archiving_leaves_the_replay_facts_a_turns_lines_are_keyed_on(turn):
    """Stored replay lines are keyed on the facts of the turn's runs, so the
    archive's own bookkeeping must not be among them."""
    task = await turn.launch("t")
    before = (await sr_db.get_task_run(task.task_run_id))["replay_facts"]

    await turn.collect(await turn.end())

    assert await turn.archived(task) == [True]
    assert (await sr_db.get_task_run(task.task_run_id))["replay_facts"] == before


async def test_a_fan_out_of_hundreds_is_archived_run_by_run(turn, db_conn):
    launched = []
    for start in range(0, 205, 41):
        launched += await asyncio.gather(
            *(
                turn.launch(f"t{i}", checkpoint=i != 7)
                for i in range(start, start + 41)
            )
        )
    tasks = await turn.end()
    await _truncate(turn, launched[100])

    await turn.collect(tasks)

    kept = [i for i, t in enumerate(launched) if not short(await turn.ttls(t))]
    assert kept == [7, 100]
    assert full(await turn.ttls(launched[7])) and full(await turn.ttls(launched[100]))
    assert len(await _provenance_lanes(db_conn, turn.parent)) == 204
    assert turn.registry._tasks == {}


async def test_an_orphan_collector_retires_what_it_collects(turn, monkeypatch):
    """A run still writing at the turn collector's deadline keeps streams with
    no expiry until it settles, and what the turn collector could not write is
    archived and retired by the orphan one."""
    hold = asyncio.Event()
    inherited, quick = await turn.launch("inherited"), await turn.launch("quick")
    slow = await turn.launch("slow", hold=hold)
    slow_truncated = await turn.launch("slow_truncated", hold=hold)
    write, down = subagent_archive.replace_lane_provenance, True

    async def refuse_for_now(response_id, events, lanes):
        if down and f"task:{inherited.task_id}" in lanes:
            raise RuntimeError("write refused")
        return await write(response_id, events, lanes)

    monkeypatch.setattr(subagent_archive, "replace_lane_provenance", refuse_for_now)
    tasks = await turn.end()

    # The orphan starts within the turn collector's own last steps.
    spawn = subagent_collection.collect_orphaned_subagent_results
    started = asyncio.Event()

    async def after_the_turn(**kwargs):
        await started.wait()
        await spawn(**kwargs)

    monkeypatch.setattr(
        subagent_collection, "collect_orphaned_subagent_results", after_the_turn
    )
    await turn.collect(tasks, timeout=0.05)
    assert short(await turn.ttls(quick))
    assert full(await turn.ttls(inherited))
    assert await turn.ttls(slow) == (-1, -1)

    down = False
    started.set()
    await _truncate(turn, slow_truncated)
    hold.set()
    await asyncio.gather(*turn.orphans)

    assert short(await turn.ttls(slow)) and short(await turn.ttls(inherited))
    assert full(await turn.ttls(slow_truncated))
    assert await turn.archived(inherited, slow, slow_truncated) == [True, True, False]


async def test_the_sweep_finishes_what_a_dead_collector_recorded(turn, monkeypatch):
    """The collector dies once the ledger says archived and before Redis
    hears of it. Any worker's sweep finishes, and doing it again moves no
    deadline."""
    both, no_run_key, no_task_key, nearly_gone, truncated = [
        await turn.launch(n) for n in ("a", "b", "c", "d", "e")
    ]
    tasks = await turn.end()
    await _truncate(turn, truncated)

    async def die(*_args, **_kwargs):
        raise asyncio.CancelledError

    with monkeypatch.context() as crash:
        crash.setattr(subagent_archive, "retire_archived_streams", die)
        with pytest.raises(asyncio.CancelledError):
            await turn.collect(tasks)
    assert full(await turn.ttls(both))
    assert await turn.archived(both, truncated) == [True, False]

    await turn.redis.delete(run_stream_key(turn.thread_id, no_run_key.task_run_id))
    await turn.redis.delete(task_stream_key(turn.thread_id, no_task_key.task_id))
    for key in (
        task_stream_key(turn.thread_id, nearly_gone.task_id),
        run_stream_key(turn.thread_id, nearly_gone.task_run_id),
    ):
        await turn.redis.expire(key, 60)

    first = await StreamRetentionSweeper().sweep_once()
    assert first["retired"] == 4
    assert short(await turn.ttls(both))
    task_ttl, run_ttl = await turn.ttls(no_run_key)
    assert short([task_ttl]) and run_ttl == -2
    task_ttl, run_ttl = await turn.ttls(no_task_key)
    assert task_ttl == -2 and short([run_ttl])
    assert max(await turn.ttls(nearly_gone)) <= 60
    assert full(await turn.ttls(truncated))

    for key in (
        task_stream_key(turn.thread_id, both.task_id),
        run_stream_key(turn.thread_id, both.task_run_id),
    ):
        await turn.redis.expire(key, 300)
    assert (await StreamRetentionSweeper().sweep_once())["retired"] == 0
    assert max(await turn.ttls(both)) <= 300


@pytest.mark.parametrize("by", ["collector", "sweep"])
async def test_an_ended_stream_that_missed_its_expiry_is_retired(turn, monkeypatch, by):
    """Redis took the end sentinel and not the expiry sent with it. The
    sentinel still says who ended it, so one still being written stays."""
    ended = await turn.launch("ended")
    live = await turn.launch("live", hold=asyncio.Event())
    await turn.end()
    for key in (
        task_stream_key(turn.thread_id, ended.task_id),
        run_stream_key(turn.thread_id, ended.task_run_id),
    ):
        await turn.redis.persist(key)

    if by == "collector":
        await turn.collect([ended])
    else:
        with monkeypatch.context() as crash:
            crash.setattr(
                subagent_archive, "retire_archived_streams", AsyncMock(side_effect=OSError)
            )
            await turn.collect([ended])
        await StreamRetentionSweeper().sweep_once()

    assert short(await turn.ttls(ended))
    assert await turn.ttls(live) == (-1, -1)
    live.asyncio_task.cancel()


async def test_a_run_with_more_sources_than_are_kept_is_not_archived(turn, monkeypatch):
    monkeypatch.setattr(subagent_archive, "MAX_RECORDS_PER_RESPONSE", 1, raising=False)
    within = await turn.launch("within")
    over = await turn.launch("over", hold=(hold := asyncio.Event()))
    await turn.registry.append_captured_event(
        over.tool_call_id,
        {
            "event": "provenance", "ts": time.time(),
            "data": {
                "agent": f"task:{over.task_id}",
                "source_type": "web_fetch", "identifier": "https://e.com/second",
            },
        },
    )
    hold.set()
    await over.asyncio_task

    await turn.collect(await turn.end())

    assert await turn.archived(within, over) == [True, False]
    assert full(await turn.ttls(over))


async def _resume(turn, task, **kwargs):
    """The next turn resumes ``task``, through the resume's own reset."""
    from harness.agent.middleware.background_subagent.middleware import (
        BackgroundSubagentMiddleware,
    )

    await turn.open("again")
    mw = SimpleNamespace(registry=turn.registry)
    await BackgroundSubagentMiddleware._reset_task_for_resume(
        mw, task, task_run_id=None, spawned_run_id=turn.parent
    )
    await turn.run(task, cause="resume", **kwargs)


async def test_a_resumed_task_keeps_its_new_runs_stream(turn, monkeypatch):
    """A sweep that still finds the first run archived may shorten that run's
    own stream, never the task-keyed one its successor now writes: not while
    the successor writes, nor once it has settled uncollected."""
    task = await turn.launch("t")
    first_run = task.task_run_id

    async def die(*_args, **_kwargs):
        raise asyncio.CancelledError

    with monkeypatch.context() as crash:
        crash.setattr(subagent_archive, "retire_archived_streams", die)
        with pytest.raises(asyncio.CancelledError):
            await turn.collect(await turn.end())

    hold = asyncio.Event()
    await _resume(turn, task, hold=hold)
    await StreamRetentionSweeper().sweep_once()
    assert await turn.ttls(task) == (-1, -1)
    assert short([(await turn.ttls(task, first_run))[1]])

    hold.set()
    await task.asyncio_task
    # A stale collector of the first turn, on a worker that never saw the resume.
    await subagent_archive.retire_archived_streams(
        turn.redis, [ArchivedRun(turn.thread_id, task.task_id, first_run)]
    )
    await StreamRetentionSweeper().sweep_once()
    assert full(await turn.ttls(task))

    await turn.collect(await turn.end())
    assert short(await turn.ttls(task))


@pytest.mark.parametrize("settled", [False, True], ids=["writing", "settled"])
async def test_a_resume_that_takes_the_task_mid_collection_keeps_its_stream(
    turn, monkeypatch, settled
):
    """The steal lands after the first run's capture is recorded and before its
    streams are retired. Nothing local holds the two apart, so only the check
    made in Redis keeps the successor's stream."""
    task = await turn.launch("t")
    first_run, tasks = task.task_run_id, await turn.end()
    hold = asyncio.Event()
    mark = subagent_archive.mark_captures_archived

    async def steal_then_return(*args):
        archived = await mark(*args)
        await _resume(turn, task, hold=hold)
        if settled:
            hold.set()
            await task.asyncio_task
        return archived

    with monkeypatch.context() as stolen:
        stolen.setattr(subagent_archive, "mark_captures_archived", steal_then_return)
        await subagent_collection.collect_subagent_results_for_turn(
            turn.thread_id, turn.parent, tasks, turn.workspace_id, turn.user_id,
            track_orphan_collector=lambda *_a: None,
        )

    assert short([(await turn.ttls(task, first_run))[1]])
    assert full(await turn.ttls(task)) if settled else await turn.ttls(task) == (-1, -1)
    hold.set()
    await task.asyncio_task
    await turn.collect(await turn.end())
    assert short(await turn.ttls(task))


@pytest.mark.parametrize("pinned", [True, False])
async def test_a_resume_that_saved_nothing_is_not_archived(turn, monkeypatch, pinned):
    """Its row points at a checkpoint that exists, the previous run's. When
    that run's own pin was lost, its successor's start pin does not say so."""
    if not pinned:
        coordinator = type(turn.registry.run_ledger)
        with monkeypatch.context() as lost:
            lost.setattr(
                coordinator, "_read_task_checkpoint_tip", AsyncMock(return_value=None)
            )
            task = await turn.launch("t")
    else:
        task = await turn.launch("t")
    await turn.collect(await turn.end())
    await _resume(turn, task, checkpoint=False)

    await turn.collect(await turn.end())

    row = await sr_db.get_task_run(task.task_run_id)
    assert row["final_checkpoint_id"] is not None
    assert (row["start_checkpoint_id"] == row["final_checkpoint_id"]) is pinned
    assert await turn.archived(task) == [False]
    assert full(await turn.ttls(task))


async def test_a_resume_whose_meta_writes_were_lost_keeps_its_stream(turn, monkeypatch):
    """The task's meta hash is best effort: with both of the successor's writes
    lost it still names the first run, which is archived."""
    task = await turn.launch("t")
    first_run = task.task_run_id
    await turn.collect(await turn.end())

    with monkeypatch.context() as lost:
        lost.setattr(turn.registry, "write_task_meta", AsyncMock())
        await _resume(turn, task)
    assert full(await turn.ttls(task))

    await subagent_archive.retire_archived_streams(
        turn.redis, [ArchivedRun(turn.thread_id, task.task_id, first_run)]
    )
    await turn.redis.expire(run_stream_key(turn.thread_id, first_run), FULL)
    await StreamRetentionSweeper().sweep_once()
    assert full(await turn.ttls(task))


async def test_a_stream_an_earlier_run_shares_is_not_shortened(turn, monkeypatch):
    """A torn first run writes no sentinel, and a resume that could not delete
    the stream continues above its records, which nobody has read back."""
    with monkeypatch.context() as torn:
        torn.setattr(turn.registry, "append_sentinel_for_task", AsyncMock())
        task = await turn.launch("t")
    await turn.end()

    # Late enough that the expiry the stream carries is nearly out.
    await turn.redis.expire(task_stream_key(turn.thread_id, task.task_id), 60)
    with monkeypatch.context() as refused:
        refused.setattr(turn.redis, "delete", AsyncMock(side_effect=OSError("refused")))
        await _resume(turn, task)
    await turn.collect(await turn.end())
    await StreamRetentionSweeper().sweep_once()

    task_ttl, run_ttl = await turn.ttls(task)
    assert full([task_ttl]) and short([run_ttl])
    assert await turn.archived(task) == [True]


async def test_a_stream_nothing_sealed_is_not_shortened(turn):
    """A resume that could not delete it appends under the expiry it finds."""
    task = await turn.launch("t")
    key = task_stream_key(turn.thread_id, task.task_id)
    await turn.redis.xdel(key, (await turn.redis.xrevrange(key, count=1))[0][0])

    await turn.collect(await turn.end())

    task_ttl, run_ttl = await turn.ttls(task)
    assert full([task_ttl]) and short([run_ttl])


@pytest.mark.parametrize("stuck", [False, True])
async def test_a_stopped_task_is_archived_only_once_its_writer_is_done(
    turn, db_conn, monkeypatch, stuck
):
    """A stop marks the task settled at once, while its writer has yet to end
    the streams: here it is held just after the ledger's terminal commit. One
    that never finishes is recorded and let go, with its streams kept."""
    committed, finish = asyncio.Event(), asyncio.Event()

    async def held(*_args):
        committed.set()
        await finish.wait()

    monkeypatch.setattr(run_executor, "_emit_returned_steering", held)
    hold = asyncio.Event()
    task = await turn.launch("t", hold=hold)
    hold.set()
    await committed.wait()
    task.terminal_status = "cancelled"

    if stuck:
        monkeypatch.setattr(subagent_collection, "_WRITER_UNWIND_S", 0.1)
    writer = task.asyncio_task
    collecting = asyncio.create_task(turn.collect(await turn.end()))
    await asyncio.sleep(0.3)
    assert await turn.ttls(task) == (-1, -1)
    assert await turn.archived(task) == [False]
    if stuck:
        await collecting
        assert turn.registry._tasks == {}
        assert await _provenance_lanes(db_conn, turn.parent) == {task.task_id}

    finish.set()
    await collecting
    await writer
    assert (full if stuck else short)(await turn.ttls(task))
    assert await turn.archived(task) == [not stuck]


async def test_stuck_writers_are_waited_for_together(turn, monkeypatch):
    monkeypatch.setattr(subagent_collection, "_WRITER_UNWIND_S", 0.3)
    tasks = [await turn.launch(f"t{i}") for i in range(10)]
    stuck = [asyncio.create_task(asyncio.Event().wait()) for _ in tasks]
    for task, writer in zip(tasks, stuck):
        task.handler_task = writer
    claimed = await turn.end()

    began = time.monotonic()
    await turn.collect(claimed)
    assert time.monotonic() - began < 2
    assert await turn.archived(*tasks) == [False] * 10
    for writer in stuck:
        writer.cancel()


async def test_a_workflows_children_are_retired(turn, monkeypatch):
    """A child's row names no parent run, and there is nowhere to record its
    images, so one that has some keeps its streams."""
    from src.server.services.persistence import image_capture
    from src.utils import storage

    monkeypatch.setattr(storage, "is_storage_enabled", lambda: True)

    async def stored(paths, *_a, **_kw):
        return {p: f"https://cdn.example.com/{p}" for p in paths}

    monkeypatch.setattr(image_capture, "capture_images", stored)
    driver = await turn.launch("driver")
    child = await turn.launch("child", owner=driver)
    pictured = await turn.launch("pictured", owner=driver, answer="![a](a.png)")
    tasks = await turn.end()

    await turn.collect(tasks, sandbox=object())

    assert short(await turn.ttls(driver)) and short(await turn.ttls(child))
    assert full(await turn.ttls(pictured))
    assert await turn.archived(driver, child, pictured) == [True, True, False]


@pytest.mark.parametrize("deadline", ["in time", "timed out"])
async def test_a_child_still_starting_at_turn_end_is_collected(
    turn, monkeypatch, deadline
):
    """Registered, with no writer yet: a claim then would leave it out of the
    collector's waits and hide it from the claim its owner's end makes."""
    billed = []

    async def bill(takes, *_a, **_kw):
        billed.extend(t.task.task_id for t in takes if t.records)

    monkeypatch.setattr(subagent_usage, "_persist_takes", bill)
    driver_ends, child_ends = asyncio.Event(), asyncio.Event()
    driver = await turn.launch("driver", hold=driver_ends)
    child = await turn.register("child", owner=driver)
    tasks = await turn.end()

    collecting = asyncio.create_task(
        turn.collect(tasks, timeout=30.0 if deadline == "in time" else 0.2)
    )
    if deadline == "in time":
        await asyncio.sleep(0.2)
    else:
        await collecting
    await turn.run(child, cause="init", hold=child_ends)
    driver_ends.set()
    await driver.asyncio_task
    await asyncio.sleep(0.2)
    # Neither evicted nor given an expiry while it writes.
    assert turn.registry._tasks.get(child.tool_call_id) is child
    assert await turn.ttls(child) == (-1, -1)

    child.per_call_records = [{"tokens": 1}]
    child_ends.set()
    await asyncio.gather(collecting, *turn.orphans)

    assert billed == [child.task_id]
    assert await turn.archived(driver, child) == [True, True]
    assert short(await turn.ttls(driver)) and short(await turn.ttls(child))
    assert not turn.registry._tasks


@pytest.mark.parametrize("snapshot", [True, False])
async def test_a_workflow_run_is_archived_by_its_snapshot(turn, monkeypatch, snapshot):
    """Its result is checkpointed first and is not its history: without the
    snapshot after it, only the stream holds the panel's frames."""
    from harness.agent.middleware.background_subagent.workflow import ui_snapshot
    from harness.agent.middleware.background_subagent.workflow.emitter import (
        WorkflowEmitter,
    )

    hold = asyncio.Event()
    task = await turn.launch("driver", checkpoint=False, hold=hold)
    saver = runtime.checkpointer
    await ui_snapshot.persist_task_result(
        saver, turn.thread_id, task.task_id, task_run_id=task.task_run_id, text="done"
    )
    if snapshot:
        emitter = WorkflowEmitter.__new__(WorkflowEmitter)
        emitter._checkpointer, emitter._run_task = saver, task
        emitter._thread_id, emitter._task_id = turn.thread_id, task.task_id
        emitter._frames = []
        await emitter.persist_snapshot()
    hold.set()
    await task.asyncio_task
    await turn.collect(await turn.end())

    assert await turn.archived(task) == [snapshot]
    assert (short if snapshot else full)(await turn.ttls(task))


async def test_checkpoints_may_live_in_another_database(turn, test_db_uri, monkeypatch):
    """``MEMORY_DB_*`` can point them away from the ledger. A schema of its
    own stands in: like a second database, the app's pool cannot see it."""
    async with AsyncConnectionPool(
        test_db_uri, open=False, min_size=1, max_size=2,
        kwargs={
            "autocommit": True, "prepare_threshold": 0, "row_factory": dict_row,
            "options": "-c search_path=separate_checkpoints",
        },
    ) as pool:
        async with pool.connection() as conn:
            await conn.execute("CREATE SCHEMA separate_checkpoints")
        try:
            saver = AsyncPostgresSaver(pool)
            await saver.setup()
            monkeypatch.setattr(runtime, "checkpointer", saver)
            turn.graph = task_namespace_graph(DeltaAgentState, saver)
            saved = await turn.launch("saved")
            unsaved = await turn.launch("unsaved", checkpoint=False)

            await turn.collect(await turn.end())

            assert await turn.archived(saved, unsaved) == [True, False]
            assert short(await turn.ttls(saved)) and full(await turn.ttls(unsaved))
        finally:
            async with pool.connection() as conn:
                await conn.execute("DROP SCHEMA separate_checkpoints CASCADE")


async def test_a_run_whose_worker_died_keeps_its_streams(turn):
    """Recovery settles the row, but nobody read the capture back."""
    task = await turn.launch("t", hold=asyncio.Event())
    task.asyncio_task.cancel()
    await turn.registry.stamp_terminal_retention_for_task(task)
    await turn.registry.run_ledger.finalize_task_run(
        task.task_run_id, "error", task_id=task.task_id,
        failure={"error": "worker_lost"},
    )

    await StreamRetentionSweeper().sweep_once()

    assert full(await turn.ttls(task))


async def test_a_failed_ledger_read_retires_nothing(turn, monkeypatch):
    task = await turn.launch("t")
    await turn.collect(await turn.end())
    for key in (
        task_stream_key(turn.thread_id, task.task_id),
        run_stream_key(turn.thread_id, task.task_run_id),
    ):
        await turn.redis.expire(key, FULL)

    async def boom(*_args):
        raise RuntimeError("ledger unavailable")

    monkeypatch.setattr(subagent_captures, "list_archived_captures", boom)
    assert (await StreamRetentionSweeper().sweep_once())["retired"] == 0
    assert full(await turn.ttls(task))


async def test_a_reader_reconnects_in_the_window_and_reads_history_after_it(
    turn, monkeypatch
):
    """Over HTTP: a cursor resumes on the shortened stream as before, and once
    the streams are gone the transcript is read from the checkpoint."""
    from src.server.app.threads import router
    from src.server.app.threads import tasks as task_routes

    async def owner(*_args, **_kwargs):
        return None

    monkeypatch.setattr(task_routes, "thread_access", owner)
    monkeypatch.setattr(
        task_routes, "ThreadWatch", SimpleNamespace(of=lambda *_args: None)
    )
    task = await turn.launch("t")
    await turn.collect(await turn.end())
    assert short(await turn.ttls(task))

    path = f"/api/v1/threads/{turn.thread_id}/tasks/{task.task_id}"
    async with AsyncClient(
        transport=ASGITransport(app=create_test_app(router)), base_url="http://test"
    ) as client:
        for cursor in ({"params": {"last_event_id": 1}}, {"headers": {"Last-Event-ID": "1"}}):
            resp = await client.get(path, **cursor)
            assert resp.status_code == 200
            assert "id: 2\n" in resp.text and "id: 3\n" in resp.text
            assert "id: 1\n" not in resp.text and "stream_gap" not in resp.text

        await turn.redis.delete(
            task_stream_key(turn.thread_id, task.task_id),
            run_stream_key(turn.thread_id, task.task_run_id),
        )
        resp = await client.get(f"{path}/history")

    assert resp.status_code == 200
    assert "the answer" in resp.text
