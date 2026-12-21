"""A message's report-back watch against real PostgreSQL and Redis
(``REDIS_URL``), on the shipped scripts: the send reserves nothing, and the
watch is reserved where the message is taken in, around the POST of its own
turn or around a live turn's hold. The run that takes it in reports back to
the sender when it finishes, is stopped or fails; a take-in that starts or
holds nothing gives the watch back."""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

import pytest
import pytest_asyncio

# On the session's loop, which the test pool's own tasks run on: a step that
# holds one connection while it takes another (a fenced teardown asking the
# ledger) needs the pool to grow.
pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

_POST = "src.server.services.report_back.notify_turn.post_notification_turn"


async def _ws(db, user_id: str) -> str:
    workspace_id = str(uuid4())
    async with db() as conn, conn.cursor() as cur:
        await cur.execute(
            "INSERT INTO workspaces (workspace_id, user_id, name, status)"
            " VALUES (%s, %s, %s, 'running')",
            (workspace_id, user_id, f"ws-{workspace_id[:4]}"),
        )
    return workspace_id


async def _thread(db, workspace_id: str) -> str:
    thread_id = str(uuid4())
    async with db() as conn, conn.cursor() as cur:
        await cur.execute(
            """
            INSERT INTO conversation_threads (
                conversation_thread_id, workspace_id, current_status, thread_index
            )
            VALUES (
                %s, %s, 'completed',
                (SELECT count(*) FROM conversation_threads WHERE workspace_id = %s)
            )
            """,
            (thread_id, workspace_id, workspace_id),
        )
    return thread_id


async def _start(
    thread: str,
    user: str,
    *,
    origin: dict | None = None,
    run_id: str | None = None,
    request_key: str | None = None,
) -> str:
    """A run started on ``thread`` as START stamps it: reporting to the
    origin it was posted with, if any."""
    from src.server.database.runs.lifecycle import start_run

    run_id = run_id or str(uuid4())
    await start_run(
        run_id=run_id,
        thread_id=thread,
        request_key=request_key or str(uuid4()),
        metadata={"msg_type": "agent", "user_id": user, **(origin or {})},
    )
    return run_id


async def _end(thread: str, run_id: str, status: str) -> None:
    from src.server.database.runs.lifecycle import RunOutcome, finalize_run

    await finalize_run(run_id=run_id, thread_id=thread, outcome=RunOutcome(status=status))


async def _meta(db, run_id: str) -> dict:
    async with db() as conn, conn.cursor() as cur:
        await cur.execute(
            "SELECT metadata FROM conversation_responses WHERE conversation_response_id = %s",
            (run_id,),
        )
        row = await cur.fetchone()
        return (row["metadata"] if isinstance(row, dict) else row[0]) or {}


@pytest_asyncio.fixture(loop_scope="session")
async def tuple_rows(patched_get_db_connection):
    """The test pool hands out dict rows; the app's pool hands out tuples,
    which the code under test indexes. Each connection taken through
    ``pool.get_db_connection`` reads tuples, as in production."""
    from contextlib import asynccontextmanager

    from psycopg.rows import dict_row, tuple_row

    @asynccontextmanager
    async def _tuples(conn=None):
        async with patched_get_db_connection(conn) as owned:
            owned.row_factory = tuple_row
            try:
                yield owned
            finally:
                owned.row_factory = dict_row

    with patch("src.server.database.pool.get_db_connection", _tuples):
        yield


@pytest_asyncio.fixture(loop_scope="session")
async def redis_cache():
    import os

    url = os.getenv("REDIS_URL", "")
    if not url.startswith("redis://"):
        pytest.skip("REDIS_URL not set to a real Redis instance")
    from src.utils.cache.redis_cache import RedisCacheClient

    cache = RedisCacheClient(url=url, max_connections=5)
    try:
        await cache.connect()
    except Exception as exc:
        pytest.skip(f"Redis is not reachable at REDIS_URL: {exc}")
    if not (cache.enabled and cache.client):
        pytest.skip("Redis client did not initialize")
    with patch("src.utils.cache.redis_cache.get_cache_client", lambda: cache):
        yield cache
    await cache.disconnect()


@pytest_asyncio.fixture(loop_scope="session")
async def pair(seed_user, patched_get_db_connection, tuple_rows, redis_cache):
    """An analyst's thread and two Chief of Staff threads that may watch it,
    with their Redis keys removed afterwards."""
    db = patched_get_db_connection
    user = seed_user["user_id"]
    thread = await _thread(db, await _ws(db, user))
    home = await _thread(db, await _ws(db, user))
    other = await _thread(db, await _ws(db, user))
    yield SimpleNamespace(user=user, thread=thread, home=home, other=other, db=db)
    for name in (thread, home, other, user):
        keys_ = [k async for k in redis_cache.client.scan_iter(match=f"*{name}*")]
        if keys_:
            await redis_cache.client.delete(*keys_)


async def _hand_off(p, home: str) -> tuple[str, str]:
    """A hand-off from ``home`` started a run on the analyst's thread, as
    ``delegate_to_analyst`` and the endpoint's gate leave it: the watch
    reserved and kept, the generation admitted, the run reporting to
    ``home``. Returns the run and its generation."""
    from src.server.services.report_back.handoff import reserve

    async with reserve.reserve(home, p.thread, None, None, p.user) as slot:
        slot.commit()
    run_id = str(uuid4())
    assert await reserve.admit_dispatch_gen(p.thread, slot.dispatch_gen, run_id)
    from src.server.database.runs.lifecycle import start_run

    await start_run(
        run_id=run_id,
        thread_id=p.thread,
        request_key=str(uuid4()),
        metadata={
            "msg_type": "agent",
            "user_id": p.user,
            "origin_home_thread_id": home,
            "origin_dispatch_gen": slot.dispatch_gen,
        },
    )
    return run_id, slot.dispatch_gen


async def _send(p, *, sender: str | None = None):
    from src.server.services import agent_messages as svc

    message_id = str(uuid4())
    result = await svc.send(
        user_id=p.user,
        sender_thread_id=sender or p.home,
        run_id=None,
        target_thread_id=p.thread,
        text="add the Q3 numbers",
        message_id=message_id,
        report_back=True,
        requested_from={"asked": "add the Q3 numbers"},
    )
    assert result.sent
    return result, message_id


# The job as an executor reads it; ``next_retry_at`` may be infinity, which
# no Python datetime holds.
_JOB_COLUMNS = (
    "hook_outbox_id, run_id, conversation_thread_id, hook_type, payload,"
    " ordering_key, idempotency_key, status, attempts, created_at"
)


async def _job(db, *, key: str) -> dict | None:
    async with db() as conn, conn.cursor() as cur:
        await cur.execute(
            f"SELECT {_JOB_COLUMNS} FROM hook_outbox WHERE idempotency_key = %s", (key,)
        )
        row = await cur.fetchone()
        return dict(row) if row else None


async def _claim(db, job_id) -> dict:
    """The job as the drainer hands it to its executor: claimed, leased."""
    async with db() as conn, conn.cursor() as cur:
        await cur.execute(
            f"""
            UPDATE hook_outbox
            SET status = 'claimed', attempts = attempts + 1,
                lease_expires_at = clock_timestamp() + interval '60 seconds'
            WHERE hook_outbox_id = %s RETURNING {_JOB_COLUMNS}
            """,
            (job_id,),
        )
        return dict(await cur.fetchone())


async def _report_for(db, run_id: str) -> dict | None:
    """The report-back the run's ending owes its Chief of Staff thread."""
    return await _job(db, key=f"{run_id}:report_back")


async def _origin(cache, thread: str) -> dict | None:
    from src.server.contracts import handoff_keys as keys

    return await cache.get_strict(keys.origin_key(thread))


async def _watching(cache, home: str, thread: str) -> bool:
    from src.server.contracts import handoff_keys as keys

    return bool(await cache.client.sismember(keys.watch_key(home), thread))


def _admitting(p, posted: list):
    """The endpoint as a POST of a message's own turn meets it: a request
    key that already started a run is answered with that run
    (``duplicate_request``, adopted as dispatched); otherwise the gate admits
    the generation the body carries, and START stamps the run with the
    origin it carries."""
    from src.server.database.runs.lifecycle import find_run_by_request_key
    from src.server.services.report_back.handoff import reserve

    async def post(**kw):
        body = kw["body"]
        posted.append(body)
        if existing := await find_run_by_request_key(body["request_key"]):
            return "dispatched", str(existing["conversation_response_id"])
        run_id = str(uuid4())
        origin = {}
        if body.get("origin_dispatch_gen"):
            assert await reserve.admit_dispatch_gen(p.thread, body["origin_dispatch_gen"], run_id)
            origin = {
                "origin_home_thread_id": body["origin_home_thread_id"],
                "origin_dispatch_gen": body["origin_dispatch_gen"],
            }
        await _start(
            p.thread, p.user, origin=origin, run_id=run_id, request_key=body["request_key"]
        )
        posted_runs.append(run_id)
        return "dispatched", run_id

    posted_runs: list = []
    post.runs = posted_runs
    return post


async def _latest_run(p) -> str:
    async with p.db() as conn, conn.cursor() as cur:
        await cur.execute(
            "SELECT conversation_response_id::text AS id FROM conversation_responses"
            " WHERE conversation_thread_id = %s ORDER BY created_at DESC LIMIT 1",
            (p.thread,),
        )
        return (await cur.fetchone())["id"]


async def _deliver(p, message_id: str, post, *, end: str | None = None):
    """Run the message job's executor with ``post`` as the endpoint; with
    ``end``, its turn ends so (finished, stopped or failed) once started."""
    from src.server.services.report_back import agent_message as rb
    from src.server.services.report_back import notify_turn

    job = await _claim(p.db, (await _job(p.db, key=f"agent_message:{message_id}"))["hook_outbox_id"])
    with (
        patch(_POST, post),
        patch.object(notify_turn, "_TERMINAL_POLL", 0.05),
    ):
        executing = asyncio.create_task(rb._EXECUTORS["agent_message"](job))
        if end is not None:
            while not post.runs and not executing.done():
                await asyncio.sleep(0.02)
            if post.runs:
                await _end(p.thread, post.runs[-1], end)
        await asyncio.wait_for(executing, 20)


# ---------------------------------------------------------------------------
# Around the POST of its own turn (an idle thread)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("end", ["completed", "cancelled", "error"])
async def test_an_idle_threads_turn_takes_the_watch_in_and_reports_how_it_ended(pair, redis_cache, end):
    """The send reserves nothing. The turn's POST carries the watch reserved
    around it, the gate admits it, and the run reports back to the sender
    under that generation when it finishes, is stopped or fails."""
    p = pair
    result, message_id = await _send(p)
    assert result.report_back == "requested"
    assert await _origin(redis_cache, p.thread) is None
    assert not await _watching(redis_cache, p.home, p.thread)

    post = _admitting(p, posted := [])
    await _deliver(p, message_id, post, end=end)

    (body,) = posted
    gen = body["origin_dispatch_gen"]
    assert body["origin_home_thread_id"] == p.home and gen
    assert body["query_type"] == "system" and body["report_source"]["kind"] == "agent_message"
    run = post.runs[0]
    meta = await _meta(p.db, run)
    assert (meta["origin_home_thread_id"], meta["origin_dispatch_gen"]) == (p.home, gen)
    assert (await _origin(redis_cache, p.thread))["dispatch_gen"] == gen
    assert await _watching(redis_cache, p.home, p.thread)
    report = await _report_for(p.db, run)
    assert report["hook_type"] == "report_back" and str(report["ordering_key"]) == p.home
    assert report["payload"]["dispatch_gen"] == gen


async def test_a_post_that_started_nothing_gives_the_watch_back(pair, redis_cache):
    """Every POST was refused while the thread stayed busy: no turn took the
    message in, so no watch stands, and the job waits for the next one."""
    p = pair
    _, message_id = await _send(p)
    posted = []

    async def refused(**kw):
        posted.append(kw["body"])
        assert await _watching(redis_cache, p.home, p.thread)  # held around the POST
        return "cap", None

    refused.runs = []
    await _deliver(p, message_id, refused)

    assert posted and posted[0]["origin_dispatch_gen"]
    assert await _origin(redis_cache, p.thread) is None
    assert not await _watching(redis_cache, p.home, p.thread)
    job = await _job(p.db, key=f"agent_message:{message_id}")
    assert job["status"] == "pending"


async def test_a_watch_another_thread_took_since_the_send_still_delivers(pair, redis_cache):
    """The analyst's watch became another Chief of Staff thread's: the
    message goes unwatched, and its reader is asked to write to the sender."""
    from src.server.services.report_back import agent_message as rb

    p = pair
    _, message_id = await _send(p)
    _, other_gen = await _hand_off(p, p.other)
    await _end(p.thread, await _latest_run(p), "completed")

    post = _admitting(p, posted := [])
    await _deliver(p, message_id, post, end="completed")

    (body,) = posted
    assert "origin_dispatch_gen" not in body
    assert body["messages"][0]["content"].endswith(rb.UNWIRED_NOTE)
    assert (await _origin(redis_cache, p.thread))["dispatch_gen"] == other_gen
    assert not await _watching(redis_cache, p.home, p.thread)
    # Its run reports to no one: its ending's report is keyed on its own thread.
    report = await _report_for(p.db, post.runs[0])
    assert str(report["ordering_key"]) == p.thread and not report["payload"].get("dispatch_gen")


async def test_a_message_archived_before_delivery_never_watches(pair, redis_cache):
    """The thread was archived before its message was read: no turn, so the
    sender's thread was never pending on it."""
    p = pair
    _, message_id = await _send(p)
    async with p.db() as conn, conn.cursor() as cur:
        await cur.execute(
            "UPDATE conversation_threads SET archived_at = NOW() WHERE conversation_thread_id = %s",
            (p.thread,),
        )

    post = _admitting(p, posted := [])
    await _deliver(p, message_id, post)

    assert posted == []
    assert await _origin(redis_cache, p.thread) is None
    assert not await _watching(redis_cache, p.home, p.thread)


async def test_a_stalled_worker_adopting_the_reclaimers_run_keeps_no_watch(pair, redis_cache):
    """Worker A finds no run under the job's request key, then stalls; B
    reclaims the job, dispatches, and the run's whole report-back ends with
    its pair cleared. A resumes, reserves a fresh generation and is answered
    with B's run (``duplicate_request``): that run carries B's generation,
    so A's reservation, which no run owns or will clear, goes back."""
    from src.server.database.runs import lifecycle
    from src.server.services.report_back import agent_message as rb
    from src.server.services.report_back import notify_turn
    from src.server.services.report_back.handoff import pointer

    p = pair
    _, message_id = await _send(p)
    job_id = (await _job(p.db, key=f"agent_message:{message_id}"))["hook_outbox_id"]
    stale = await _claim(p.db, job_id)
    find = lifecycle.find_run_by_request_key
    post = _admitting(p, posted := [])

    async def b_runs_the_whole_lifecycle():
        await _deliver(p, message_id, post, end="completed")
        gen_b = posted[0]["origin_dispatch_gen"]
        cleared = await pointer.clear_handoff_report_back(
            redis_cache, p.thread, p.home, p.user, expected_gen=gen_b
        )
        assert cleared and not await _watching(redis_cache, p.home, p.thread)

    stalled = []

    async def a_reads_then_stalls(key):
        found = await find(key)
        if not stalled:
            stalled.append(key)
            await b_runs_the_whole_lifecycle()
        return found

    with (
        patch.object(lifecycle, "find_run_by_request_key", a_reads_then_stalls),
        patch(_POST, post),
        patch.object(notify_turn, "_TERMINAL_POLL", 0.05),
    ):
        try:
            await asyncio.wait_for(rb._EXECUTORS["agent_message"](stale), 20)
        except Exception:
            pass  # A's lease is B's now; only what it left in Redis matters

    assert len(posted) == 2 and posted[1]["origin_dispatch_gen"] != posted[0]["origin_dispatch_gen"]
    assert len(post.runs) == 1  # A's POST adopted B's run
    assert await _origin(redis_cache, p.thread) is None
    assert not await _watching(redis_cache, p.home, p.thread)


# ---------------------------------------------------------------------------
# Around a live turn's hold
# ---------------------------------------------------------------------------


async def _take(p, run_id: str):
    from src.server.services.report_back.steer import SteeredReportInbox

    inbox = SteeredReportInbox()
    reports = await inbox._take_reports(p.thread, run_id)
    if reports:
        await inbox.confirm(run_id, [r.job_id for r in reports])
    return reports


@pytest.mark.parametrize("end", ["completed", "cancelled", "error"])
async def test_a_live_turn_takes_the_watch_in_with_its_hold_and_reports_how_it_ended(
    pair, redis_cache, end
):
    p = pair
    run = await _start(p.thread, p.user)
    _, message_id = await _send(p)

    (report,) = await _take(p, run)

    assert "add the Q3 numbers" in report.content
    gen = (await _origin(redis_cache, p.thread))["dispatch_gen"]
    meta = await _meta(p.db, run)
    assert (meta["origin_home_thread_id"], meta["origin_dispatch_gen"]) == (p.home, gen)
    assert meta["dispatch_gens"] == [gen]
    assert await _watching(redis_cache, p.home, p.thread)
    assert (await _job(p.db, key=f"agent_message:{message_id}"))["status"] == "done"

    await _end(p.thread, run, end)
    assert (await _report_for(p.db, run))["payload"]["dispatch_gen"] == gen


@pytest.mark.parametrize(
    ("end", "redelivered"),
    [("stop", False), ("error", False), ("completed", True)],
)
async def test_a_message_held_but_unread_when_the_run_ends(pair, redis_cache, end, redelivered):
    """The hold committed, then the run ended before its model step read the
    message. Stopped or failed, its report under the message's generation
    covers it, so the message is not delivered again to report a second
    time, as the run drops the hand-off steers it took; a run that ran out
    leaves it due for a turn of its own, as it leaves those steers."""
    from src.server.database import agent_messages as messages_db
    from src.server.database.runs.lifecycle import request_run_cancel
    from src.server.services.report_back.steer import SteeredReportInbox

    p = pair
    run = await _start(p.thread, p.user)
    _, message_id = await _send(p)
    assert len(await SteeredReportInbox()._take_reports(p.thread, run)) == 1  # held, unread
    gen = (await _origin(redis_cache, p.thread))["dispatch_gen"]

    if end == "stop":
        await request_run_cancel(run, p.thread)
        await _end(p.thread, run, "cancelled")
    else:
        await _end(p.thread, run, end)

    assert (await _report_for(p.db, run))["payload"]["dispatch_gen"] == gen
    job = await _job(p.db, key=f"agent_message:{message_id}")
    assert job["status"] == ("pending" if redelivered else "done")
    # Closed unread, it names no run as the one that read it: the sender's
    # slip opens the thread at its end, not at a turn that never saw it.
    assert "steered_run_id" not in job["payload"]
    (owned,) = await messages_db.get_owned_messages([message_id], p.user)
    assert owned["turn_index"] is None


async def test_an_unwired_message_held_by_a_run_reporting_to_its_sender_is_redelivered(
    pair, redis_cache
):
    """The run reports to the sender under a stamp it inherited, but this
    message's own watch could not be had when the run took it in (another
    thread holds the analyst's watch now): it was offered with the note to
    write back. Stopped before reading it, the run's report is not this
    message's, so the message is released for a turn of its own rather than
    dropped with no one told."""
    from src.server.database.runs.lifecycle import request_run_cancel
    from src.server.services.report_back import agent_message as rb
    from src.server.services.report_back.handoff import pointer, reserve
    from src.server.services.report_back.steer import SteeredReportInbox

    p = pair
    first, gen_a = await _hand_off(p, p.home)
    result, message_id = await _send(p)
    assert result.report_back == "requested"
    await _end(p.thread, first, "completed")
    assert await pointer.clear_handoff_report_back(
        redis_cache, p.thread, p.home, p.user, expected_gen=gen_a
    )
    async with reserve.reserve(p.other, p.thread, None, None, p.user) as slot:
        slot.commit()
    run = await _start(
        p.thread, p.user, origin={"origin_home_thread_id": p.home, "origin_dispatch_gen": gen_a}
    )

    (report,) = await SteeredReportInbox()._take_reports(p.thread, run)
    assert report.content.endswith(rb.UNWIRED_NOTE)
    await request_run_cancel(run, p.thread)
    await _end(p.thread, run, "cancelled")

    job = await _job(p.db, key=f"agent_message:{message_id}")
    assert job["status"] == "pending" and "watched_gen" not in job["payload"]


async def test_a_hold_that_loses_the_row_gives_the_watch_back(pair, redis_cache):
    """The run ended between the read and the hold: it holds nothing, so the
    watch goes back, and the message waits for a turn of its own."""
    from src.server.database.runs import report_holds

    p = pair
    run = await _start(p.thread, p.user)
    _, message_id = await _send(p)
    listed = report_holds.list_steerable_report_jobs

    async def list_then_end(thread_id, **kw):
        jobs = await listed(thread_id, **kw)
        await _end(p.thread, run, "completed")
        return jobs

    with patch.object(report_holds, "list_steerable_report_jobs", list_then_end):
        assert await _take(p, run) == []

    assert await _origin(redis_cache, p.thread) is None
    assert not await _watching(redis_cache, p.home, p.thread)
    assert (await _job(p.db, key=f"agent_message:{message_id}"))["status"] == "pending"


async def test_a_hold_recalls_only_the_requests_of_the_messages_it_won(pair, redis_cache):
    """Two watched messages are listed; the first is claimed for its own
    turn before the hold, which wins the second. The run's watch recalls the
    second's request alone, rewritten under its generation by the shipped
    script."""
    from src.server.database.runs import report_holds
    from src.server.services import agent_messages as svc
    from src.server.services.report_back.handoff import requested_from as RF

    p = pair
    run = await _start(p.thread, p.user)
    ids = []
    for asked in ("first", "second"):
        ids.append(str(uuid4()))
        result = await svc.send(
            user_id=p.user,
            sender_thread_id=p.home,
            run_id=None,
            target_thread_id=p.thread,
            text=asked,
            message_id=ids[-1],
            report_back=True,
            requested_from={"asked": asked},
        )
        assert result.report_back == "requested"
    listed = report_holds.list_steerable_report_jobs

    async def list_then_claim_the_first(thread_id, **kw):
        jobs = await listed(thread_id, **kw)
        async with p.db() as conn, conn.cursor() as cur:
            await cur.execute(
                "UPDATE hook_outbox SET status = 'claimed' WHERE idempotency_key = %s",
                (f"agent_message:{ids[0]}",),
            )
        return jobs

    with patch.object(report_holds, "list_steerable_report_jobs", list_then_claim_the_first):
        (report,) = await _take(p, run)

    origin = await _origin(redis_cache, p.thread)
    assert origin["dispatch_gen"] == (await _meta(p.db, run))["origin_dispatch_gen"]
    assert origin[RF.KEY] == [{"asked": "second"}]
    assert await _watching(redis_cache, p.home, p.thread)


async def test_a_hand_off_run_takes_its_homes_message_under_the_newest_generation(
    pair, redis_cache
):
    """The run a hand-off started takes in a watched message from the same
    Home: the run's own generation becomes the message's, the newest, as a
    hand-off steered in makes it. Stopped on a question and resumed, the
    resumed run inherits that generation, so its report's clear frees the
    pair rather than being fenced by the run's own watch."""
    from src.server.handlers.chat.agent_run import _resolve_origin_meta
    from src.server.services.report_back.handoff import core

    p = pair
    run, gen_a = await _hand_off(p, p.home)
    await _send(p)

    assert len(await _take(p, run)) == 1

    gen_b = (await _origin(redis_cache, p.thread))["dispatch_gen"]
    assert gen_b != gen_a
    meta = await _meta(p.db, run)
    assert meta["origin_dispatch_gen"] == gen_b
    assert meta["dispatch_gens"] == [gen_a, gen_b]

    await _end(p.thread, run, "interrupted")
    inherited = await _resolve_origin_meta(SimpleNamespace(), p.thread)
    assert inherited == {"origin_home_thread_id": p.home, "origin_dispatch_gen": gen_b}
    resumed = await _start(p.thread, p.user, origin=inherited)
    await _end(p.thread, resumed, "completed")
    report = await _report_for(p.db, resumed)
    assert report["payload"]["dispatch_gen"] == gen_b

    clear = {
        "hook_outbox_id": str(uuid4()),
        "hook_type": "watch_clear",
        "payload": {
            "analyst_thread_id": p.thread,
            "ptc_thread_id": p.thread,
            "error_wake": False,
            "dispatch_gen": report["payload"]["dispatch_gen"],
            "user_id": p.user,
        },
        "run_id": resumed,
        "attempts": 1,
        "ordering_key": p.home,
    }
    async with p.db() as conn, conn.cursor() as cur:
        await cur.execute(
            """
            INSERT INTO hook_outbox (hook_outbox_id, run_id, conversation_thread_id, hook_type,
                                     payload, ordering_key, idempotency_key, status, attempts,
                                     lease_expires_at)
            VALUES (%s, %s, %s, 'watch_clear', %s::jsonb, %s, %s, 'claimed', 1,
                    clock_timestamp() + interval '60 seconds')
            """,
            (
                clear["hook_outbox_id"],
                resumed,
                p.thread,
                json.dumps(clear["payload"]),
                p.home,
                f"{resumed}:watch_clear:test",
            ),
        )
    await core._exec_watch_clear(clear)
    assert not await _watching(redis_cache, p.home, p.thread)
    assert await _origin(redis_cache, p.thread) is None


async def test_a_message_from_another_home_waits_for_its_own_turn(pair, redis_cache):
    """A run reports back to one thread: a watched message from another one,
    sent while the analyst's watch was free, is left for a turn of its own,
    and that thread's watch is not taken."""
    p = pair
    result, message_id = await _send(p, sender=p.other)
    assert result.report_back == "requested"
    run, gen_a = await _hand_off(p, p.home)

    assert await _take(p, run) == []

    assert (await _origin(redis_cache, p.thread))["dispatch_gen"] == gen_a
    assert not await _watching(redis_cache, p.other, p.thread)
    assert (await _meta(p.db, run))["origin_dispatch_gen"] == gen_a
    assert (await _job(p.db, key=f"agent_message:{message_id}"))["status"] == "pending"


async def test_a_call_saved_before_ids_were_scoped_is_sent_once(pair, redis_cache):
    """A call that wrote its message under the id it had before message ids
    were scoped by their sender, run again under the scoped id, is answered
    as that write went (its report-back included) and writes nothing new;
    another of the user's threads is not answered from that row."""
    from src.server.services import agent_messages as svc

    p = pair
    _, unscoped = await _send(p)
    scoped = str(uuid4())

    async def again(sender):
        return await svc.send(
            user_id=p.user,
            sender_thread_id=sender,
            run_id=None,
            target_thread_id=p.thread,
            text="add the Q3 numbers",
            message_id=scoped,
            unscoped_message_id=unscoped,
        )

    result = await again(p.home.upper())
    assert (result.message_id, result.thread_id, result.report_back) == (
        unscoped,
        p.thread,
        "requested",
    )
    assert await _job(p.db, key=f"agent_message:{scoped}") is None

    result = await again(p.other)
    assert result.sent and result.message_id == scoped
    assert await _job(p.db, key=f"agent_message:{scoped}") is not None
