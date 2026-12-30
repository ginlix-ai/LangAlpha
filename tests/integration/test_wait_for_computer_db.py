"""A message sent while its computer is away, against real Postgres.

The wait is a settled run and a parked job, so only the rows the real START,
finalize, steer and stop write show that the machine connecting makes it due,
that a later message joins it or waits behind it, that the user's stop ends
it, and that a day ends it too.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from fastapi import HTTPException
from psycopg.rows import dict_row

from src.server.contracts.status import (
    COMPUTER_LOST_REASON,
    COMPUTER_WAIT_META,
    COMPUTER_WAIT_TTL,
    NOT_SENT_STOPPER,
    RESTART_INTERRUPTED_META,
    RESTART_REASON_META,
    RESUMED_LOST_META,
    WAITED_STEER_KEY,
    is_restart_interrupted,
    is_user_stop,
    restart_resume_expired,
    resume_open_sql,
    run_end_stopper,
    waits_for_computer,
)
from src.server.database import ssh_tunnels as tunnels_db
from src.server.database.runs import notification_parking as parking_db
from src.server.database.runs import outbox as ob
from src.server.database.runs import restart_resume as rr_db
from src.server.database.runs import resume_input, steers
from src.server.services.computer_wait import ComputerWait
from tests.integration.away_fixtures import machine, settled_gateway  # noqa: F401
from tests.integration.test_restart_waiting_turn_db import _fail_open, _waiting_turn

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]


@pytest_asyncio.fixture(loop_scope="session")
async def saver(test_db_pool, patched_get_db_connection, monkeypatch):
    from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

    from src.server import runtime

    monkeypatch.setattr(runtime, "checkpointer", AsyncPostgresSaver(test_db_pool), raising=False)


_SENT = {"llm_model": "m-1", "additional_context": [{"type": "skills", "name": "dcf"}]}


async def _waiting(machine, *, since: timedelta = timedelta(0), run_id=None) -> str:  # noqa: F811
    """A turn whose computer did not come back within its minute, settled as
    the chat path settles it, its job parked on the machine as its first run
    parks it; the run."""
    async with ob.pool.get_db_connection() as conn:
        await conn.execute(
            "UPDATE workspaces SET computer_id = %s WHERE workspace_id = %s",
            (machine.computer_id, machine.workspace_id),
        )
    run_id = run_id or await _waiting_turn(machine.thread_id)
    wait = ComputerWait(parks=True, since=datetime.now(timezone.utc) - since)
    metadata = wait.stop_metadata()
    metadata[COMPUTER_WAIT_META] |= {
        "code": "not_connected", "computer_id": machine.computer_id,
    }
    await _fail_open(machine.thread_id, run_id, metadata, sent_beside=_SENT)
    async with ob.pool.get_db_connection() as conn:
        await conn.execute(
            "UPDATE hook_outbox SET next_retry_at = 'infinity',"
            " payload = payload || jsonb_build_object('awaits_computer', %s::text)"
            " WHERE run_id = %s AND hook_type = 'restart_resume'",
            (machine.computer_id, run_id),
        )
        # Its wait began as it started.
        await conn.execute(
            "UPDATE conversation_responses SET created_at = NOW() - %s WHERE conversation_response_id = %s",
            (since, run_id),
        )
    return run_id


async def _job(db_conn, run_id: str) -> dict:
    async with db_conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT status, payload, next_retry_at < 'infinity' AS due FROM hook_outbox"
            " WHERE run_id = %s AND hook_type = 'restart_resume'",
            (run_id,),
        )
        rows = await cur.fetchall()
    assert len(rows) == 1
    return rows[0]


async def _join(machine, run_id: str, text: str) -> dict:  # noqa: F811
    from src.server.handlers.chat.steering import steer_payload

    key = str(uuid.uuid4())
    return await steers.admit_waiting_steer(
        thread_id=machine.thread_id,
        run_id=run_id,
        payload=steer_payload(
            text, machine.user_id, sender="user", platform="web", request_key=key
        ),
        idempotency_key=f"steer:{key}",
    )


async def _steer_job(db_conn, thread_id: str) -> dict:
    async with db_conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT status, payload, next_retry_at < 'infinity' AS due FROM hook_outbox"
            " WHERE conversation_thread_id = %s AND hook_type = 'steer'",
            (thread_id,),
        )
        rows = await cur.fetchall()
    assert len(rows) == 1
    return rows[0]


async def test_a_message_waits_until_its_machine_connects(saver, machine, db_conn):  # noqa: F811
    run_id = await _waiting(machine)
    waiting = await rr_db.waiting_run(machine.thread_id)
    assert str(waiting["conversation_response_id"]) == run_id
    assert (str(waiting["computer_id"]), waiting["computer_name"]) == (machine.computer_id, "mini")
    assert await resume_input.read(run_id) == _SENT

    # Away still: neither the sweep nor another machine's connect starts it.
    await parking_db.release_for_reachable_computers()
    assert await tunnels_db.release_waiting_turns(str(uuid.uuid4())) == 0
    assert (await _job(db_conn, run_id))["due"] is False

    assert await tunnels_db.release_waiting_turns(machine.tunnel_id) == 1
    job = await _job(db_conn, run_id)
    assert job["due"] and ob.AWAITS_COMPUTER not in job["payload"]
    assert await tunnels_db.release_waiting_turns(machine.tunnel_id) == 0


async def test_a_day_ends_the_wait_with_the_machine_still_away(saver, machine, db_conn):  # noqa: F811
    run_id = await _waiting(machine, since=COMPUTER_WAIT_TTL - timedelta(minutes=5))
    await parking_db.release_for_reachable_computers()
    assert (await _job(db_conn, run_id))["due"] is False

    late = await _waiting(machine, since=COMPUTER_WAIT_TTL + timedelta(minutes=1))
    assert await rr_db.waiting_run(machine.thread_id) is None
    await parking_db.release_for_reachable_computers()
    assert (await _job(db_conn, late))["due"] is True


async def test_a_message_sent_meanwhile_joins_the_waiting_turn(saver, machine, db_conn):  # noqa: F811
    run_id = await _waiting(machine)
    assert (await _join(machine, run_id, "and the margins"))["state"] == "accepted"
    # Kept for the turn that resumes, not started on its own.
    await parking_db.release_for_reachable_computers()
    steer = await _steer_job(db_conn, machine.thread_id)
    assert (steer["status"], steer["due"]) == ("pending", False)


async def test_a_message_never_joins_a_wait_that_ended(saver, machine):  # noqa: F811
    run_id = await _waiting(machine)
    await rr_db.cancel_wait(machine.thread_id, run_id)
    assert (await _join(machine, run_id, "and the margins"))["state"] != "accepted"


async def test_a_stop_ends_the_wait_and_gives_the_joined_message_back(
    saver, machine, db_conn  # noqa: F811
):
    from src.server.database.runs.lifecycle import get_run

    run_id = await _waiting(machine)
    await _join(machine, run_id, "and the margins")
    stopped = await rr_db.cancel_wait(machine.thread_id, run_id)

    assert [entry["content"] for entry in stopped.returned] == ["and the margins"]
    row = await get_run(run_id)
    assert is_user_stop(row) and not is_restart_interrupted(row)
    assert (await _job(db_conn, run_id))["status"] == "done"
    assert await rr_db.waiting_run(machine.thread_id) is None
    # Asked again, as a double click does: nothing waits, nothing is taken.
    assert await rr_db.cancel_wait(machine.thread_id, run_id) is None
    assert await tunnels_db.release_waiting_turns(machine.tunnel_id) == 0


async def _send(machine, text: str, *, file: bool = False, **over):  # noqa: F811
    """What admission answers a send with no turn running."""
    from types import SimpleNamespace

    from src.server.handlers.chat.admission_gate import wait_or_steer

    manager = SimpleNamespace(wait_for_admission=AsyncMock(return_value=("fresh", None)))
    own_turn = {"additional_context": [{"type": "directive", "content": "margins.csv"}]}
    return await wait_or_steer(
        manager, machine.thread_id, text, machine.user_id,
        **{
            "platform": "web", "request_key": str(uuid.uuid4()), "joins_waiting": True,
            **({"can_steer": False, "own_turn": own_turn, "own_turn_only": True} if file else {}),
            **over,
        },
    )


async def test_a_message_with_a_file_waits_its_turn_behind_the_waiting_one(
    saver, machine, db_conn  # noqa: F811
):
    """The turn that resumes reads what was typed after it, and leaves the one
    with a file to a turn of its own once it is done."""
    from src.server.database.runs.lifecycle import RunOutcome, finalize_run

    await _waiting(machine)
    ready, frame = await _send(machine, "and this file", file=True)
    accepted = json.loads(frame.split("data: ", 1)[1])
    assert not ready and accepted["next_turn"] and accepted["waiting_run_id"]
    assert not (await _send(machine, "keep it short"))[0]

    resumed = await _start(
        machine.thread_id, continues=await rr_db.waiting_run(machine.thread_id)
    )
    read = await steers.list_takeable_jobs(machine.thread_id, ["steer"], run_id=resumed)
    assert [j["payload"]["content"] for j in read] == ["keep it short"]
    await finalize_run(run_id=resumed, thread_id=machine.thread_id, outcome=RunOutcome(status="completed"))

    async with db_conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT payload FROM hook_outbox WHERE conversation_thread_id = %s"
            " AND hook_type = 'steer' AND payload ? 'own_turn' AND payload ? 'due_at'",
            (machine.thread_id,),
        )
        (due,) = await cur.fetchall()
    assert due["payload"]["content"] == "and this file" and due["payload"][WAITED_STEER_KEY]


async def test_a_queued_message_that_waited_is_given_back_to_the_queue_like_any(
    saver, machine, db_conn  # noqa: F811
):
    """Refused a place, failed, or lost with its worker, its row goes round
    again. The queue counts claims in the same payload, and a row it cannot
    read stops every job there is."""
    from src.server.database.runs import outbox_alerts
    from src.server.database.runs.lifecycle import RunOutcome, finalize_run

    run_id = await _waiting(machine)
    await _send(machine, "and this file", file=True)
    resumed = await _start(
        machine.thread_id, continues=await rr_db.waiting_run(machine.thread_id)
    )
    assert resumed != run_id
    await finalize_run(run_id=resumed, thread_id=machine.thread_id, outcome=RunOutcome(status="completed"))

    async def claim() -> tuple[str, int]:
        await db_conn.execute(
            "UPDATE hook_outbox SET payload = payload || jsonb_build_object('due_at', NOW() - interval '1 second')"
            " WHERE conversation_thread_id = %s AND hook_type = 'steer' AND status = 'pending'",
            (machine.thread_id,),
        )
        [job] = [j for j in await ob.claim_outbox_jobs(limit=50) if j["hook_type"] == "steer"]
        return str(job["hook_outbox_id"]), job["attempts"]

    job_id, attempts = await claim()
    assert await outbox_alerts.wait_for_room(job_id, attempts=attempts, wait_s=60)
    job_id, attempts = await claim()
    assert await ob.nack_outbox_job(job_id, attempts=attempts) == "pending"
    job_id, attempts = await claim()
    await db_conn.execute(
        "UPDATE hook_outbox SET lease_expires_at = NOW() - interval '1 second' WHERE hook_outbox_id = %s", (job_id,)
    )
    assert job_id not in {str(r["hook_outbox_id"]) for r in await ob.park_exhausted_jobs()}
    assert (await claim())[0] == job_id


async def test_a_message_queued_before_the_computer_dropped_is_known_to_have_waited(
    saver, machine, db_conn  # noqa: F811
):
    from src.server.handlers.chat.steering import steer_payload

    run_id = await _waiting_turn(machine.thread_id)
    await steers.admit_steer(
        thread_id=machine.thread_id, run_id=run_id, idempotency_key=f"steer:{uuid.uuid4()}",
        payload=steer_payload("buy 100 NVDA", machine.user_id, platform="web", own_turn={}),
    )
    assert WAITED_STEER_KEY not in (await _steer_job(db_conn, machine.thread_id))["payload"]
    # Claimed by its own executor just then: refused, it is parked again.
    await db_conn.execute(
        "UPDATE hook_outbox SET status = 'claimed', lease_expires_at = NOW() + interval '1 minute'"
        " WHERE conversation_thread_id = %s AND hook_type = 'steer'",
        (machine.thread_id,),
    )
    await _waiting(machine, run_id=run_id)
    assert (await _steer_job(db_conn, machine.thread_id))["payload"][WAITED_STEER_KEY] is True


async def test_an_edit_never_deletes_a_message_that_joins_as_it_starts(saver, machine):  # noqa: F811
    """Accepted by another worker between the edit's read of the queue and its
    truncation, it would go with the run it joined."""
    import asyncio

    run_id = await _waiting(machine)
    async with ob.pool.get_db_connection() as conn, conn.transaction():
        lifted, _ = await steers.lift_fork_steers(conn, machine.thread_id, 0, edit=True)
        joining = asyncio.create_task(_join(machine, run_id, "and the margins"))
        # Held by this transaction, not merely slow to get there.
        async with asyncio.timeout(10):
            while not (await (await conn.execute(
                "SELECT count(*) AS n FROM pg_locks"
                " WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid))"
            )).fetchone())["n"]:
                await asyncio.sleep(0.02)
        assert lifted == [] and not joining.done()
        await conn.execute(
            "DELETE FROM conversation_responses WHERE conversation_response_id = %s", (run_id,)
        )
    # Refused, so admission sends it round again to the turn the edit started.
    assert (await joining)["state"] == "not_running"


async def test_a_stop_of_the_wait_gives_back_the_message_with_a_file_too(saver, machine):  # noqa: F811
    run_id = await _waiting(machine)
    await _send(machine, "and this file", file=True)
    (back,) = (await rr_db.cancel_wait(machine.thread_id, run_id)).returned
    assert back["content"] == "and this file" and back["next_turn"]


async def test_what_can_neither_join_nor_queue_leaves_the_waiting_message_alone(
    saver, machine  # noqa: F811
):
    """A chat app's message: started now it would run past the waiting one,
    which no agent would then ever read. An edit of that one may."""
    run_id = await _waiting(machine)
    with pytest.raises(HTTPException) as refused:
        await _send(machine, "hello from the phone", joins_waiting=False)
    assert refused.value.detail["code"] == "computer_away"
    assert str((await rr_db.waiting_run(machine.thread_id))["conversation_response_id"]) == run_id
    assert await _send(machine, "hi, edited", joins_waiting=False, past_wait=True) == (True, None)


async def test_a_message_left_from_a_wait_is_known_by_its_age(saver, machine, db_conn):  # noqa: F811
    """The next turn reads it first, and may be a day later; an edit of that
    turn reads it again."""
    from types import SimpleNamespace

    from src.server.services.computer_wait_actions import waited_already

    async def waited(latest: str, **request) -> float:
        sent = SimpleNamespace(**{
            "waited_s": None, "fork_from_turn": None, "steer_job_id": None, "origin": None,
            "messages": ["edited"], **request,
        })
        found = await waited_already(sent, machine.thread_id, {"status": latest})
        return found.total_seconds() // 60

    run_id = await _waiting(machine)
    await _send(machine, "and this file", file=True)
    assert await waited("cancelled") == 0
    await _send(machine, "then sell half")
    await db_conn.execute(
        "UPDATE hook_outbox SET payload = jsonb_set(payload, '{timestamp}',"
        " to_jsonb(EXTRACT(EPOCH FROM NOW() - interval '20 minutes')))"
        " WHERE conversation_thread_id = %s AND hook_type = 'steer'",
        (machine.thread_id,),
    )
    assert await rr_db.settle_declined(machine.thread_id, run_id)
    # Nor does a turn that failed before it read it make it any newer.
    assert [await waited(end) for end in ("cancelled", "error", "completed")] == [20, 20, 0]
    async with db_conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT hook_outbox_id::text AS id FROM hook_outbox"
            " WHERE conversation_thread_id = %s AND payload ? 'own_turn'",
            (machine.thread_id,),
        )
        queued = (await cur.fetchone())["id"]
    assert await waited("completed", steer_job_id=queued) == 20

    # Read five minutes ago: an edit makes it no older than it was then.
    reader = await _start(machine.thread_id)
    await db_conn.execute(
        "UPDATE hook_outbox SET status = 'done', completed_at = NOW() - interval '5 minutes',"
        " payload = payload"
        " || jsonb_build_object('outcome', 'delivered', 'steered_run_id', %s::text)"
        " WHERE conversation_thread_id = %s AND hook_type = 'steer' AND NOT payload ? 'own_turn'",
        (reader, machine.thread_id),
    )
    assert [await waited("completed", fork_from_turn=turn) for turn in (1, 0)] == [15, 0]
    # One the turn read after its input goes with the turn.
    await db_conn.execute(
        "UPDATE hook_outbox SET created_at = NOW() + interval '1 minute'"
        " WHERE conversation_thread_id = %s AND payload->>'outcome' = 'delivered'",
        (machine.thread_id,),
    )
    assert await waited("completed", fork_from_turn=1) == 0

    # A regenerate runs the turn's own message again, as old as it was then.
    await db_conn.execute(
        "UPDATE conversation_responses SET status = 'completed',"
        " metadata = metadata || '{\"waited_s\": 2700}' WHERE conversation_response_id = %s",
        (reader,),
    )
    assert await waited("completed", fork_from_turn=1, messages=[]) == 45
    assert await waited("completed", fork_from_turn=1) == 0
    assert await waited("completed", fork_from_turn=2, messages=[]) == 0


async def test_a_send_admitted_as_another_began_to_wait_is_refused(saver, machine):  # noqa: F811
    """On another worker. Started, it would end that wait with nobody told."""
    from src.server.database.runs.lifecycle import QuerySpec, get_latest_attempt, start_run
    from src.server.handlers.chat.admission_gate import behind_no_wait

    async def start() -> None:
        run_id = str(uuid.uuid4())
        await start_run(
            run_id=run_id, thread_id=machine.thread_id, request_key=str(uuid.uuid4()),
            metadata={"msg_type": "agent"}, before_commit=behind_no_wait(run_id, None),
            query=QuerySpec(query_id=str(uuid.uuid4()), content="hi", query_type="follow_up"),
        )

    waiting = await _waiting(machine)
    with pytest.raises(HTTPException) as refused:
        await start()
    assert refused.value.detail["code"] == "computer_away"
    latest = await get_latest_attempt(machine.thread_id)
    assert str(latest["conversation_response_id"]) == waiting
    assert await rr_db.cancel_wait(machine.thread_id, waiting)
    await start()


async def _carry_comment(db_conn, machine, run_id: str) -> str:  # noqa: F811
    """A file comment that ``run_id``'s send claimed; its message."""
    from src.server.database.artifacts import comments

    artifact = str(uuid.uuid4())
    await db_conn.execute(
        "INSERT INTO share_links (code, workspace_id, kind, path, artifact_id)"
        " VALUES (%s, %s, 'file', %s, %s)",
        (artifact[:12], machine.workspace_id, f"{artifact}.html", artifact),
    )
    await db_conn.commit()
    comment = await comments.create_comment(
        user_id=machine.user_id, artifact_id=artifact,
        anchor={"kind": "text", "quote": "Revenue"}, body="check this", delivery="note",
        caller=machine.user_id,
    )
    message_id = comment.messages[0].message_id
    await db_conn.execute(
        "UPDATE artifact_comment_messages SET sent_at = NOW(), thread_id = %s, request_key ="
        " (SELECT request_key FROM conversation_responses WHERE conversation_response_id = %s)"
        " WHERE message_id = %s",
        (machine.thread_id, run_id, message_id),
    )
    await db_conn.commit()
    return message_id


async def _sent(db_conn, message_id: str) -> bool:
    async with db_conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            "SELECT sent_at IS NOT NULL AS sent FROM artifact_comment_messages WHERE message_id = %s",
            (message_id,),
        )
        sent = (await cur.fetchone())["sent"]
    await db_conn.commit()
    return sent


async def test_a_stop_gives_back_the_comments_of_the_message_it_leaves_unsent(
    saver, machine, db_conn  # noqa: F811
):
    """Marked sent, a comment no agent read would never go out again."""
    first = await _waiting(machine)
    own = await _carry_comment(db_conn, machine, first)
    # Tried once more since: the comments are under the first try's key.
    retried = await _start(
        machine.thread_id, continues=await rr_db.waiting_run(machine.thread_id)
    )
    await _waiting(machine, run_id=retried)

    assert len((await rr_db.cancel_wait(machine.thread_id, retried)).comments) == 1
    assert not await _sent(db_conn, own)


async def test_a_stop_of_begun_work_keeps_the_comments_it_read(saver, machine, db_conn):  # noqa: F811
    run_id = await _waiting(machine)
    read = await _carry_comment(db_conn, machine, run_id)
    await db_conn.execute(
        "UPDATE conversation_responses SET metadata = metadata - 'pending_input'"
        " WHERE conversation_response_id = %s",
        (run_id,),
    )
    await db_conn.commit()
    assert (await rr_db.cancel_wait(machine.thread_id, run_id)).comments == []
    assert await _sent(db_conn, read)


async def test_a_send_moments_after_the_day_ran_out_leaves_the_old_message_unsent(
    saver, machine  # noqa: F811
):
    """Its own job has not settled it yet, and would find the newer turn and
    leave it neither sent nor said to be unsent."""
    from src.server.database.runs.lifecycle import get_run

    run_id = await _waiting(machine, since=COMPUTER_WAIT_TTL + timedelta(minutes=1))
    assert await _send(machine, "and the margins") == (True, None)
    assert run_end_stopper(await get_run(run_id)) == NOT_SENT_STOPPER


async def test_an_answer_without_the_computer_starts_at_once(saver, machine, db_conn):  # noqa: F811
    run_id = await _waiting(machine)
    assert await rr_db.answer_without_computer(run_id)
    job = await _job(db_conn, run_id)
    assert job["due"] and job["payload"][rr_db.WITHOUT_COMPUTER] is True
    assert ob.AWAITS_COMPUTER not in job["payload"]


async def test_a_stopped_subagents_job_still_takes_what_the_message_carried(
    saver, machine, db_conn  # noqa: F811
):
    """The drop also stops a subagent an earlier turn left running, whose
    stop writes the thread's one resume job while the message still tries."""
    run_id = await _waiting_turn(machine.thread_id)
    await rr_db.enqueue_for_stopped_tasks(machine.thread_id)
    assert await resume_input.read(run_id) is None
    await _waiting(machine, run_id=run_id)
    assert (await _job(db_conn, run_id))["payload"]["run_id"] == run_id
    assert await resume_input.read(run_id) == _SENT


# ─── The turn that follows a wait ─────────────────────────────────────


async def _start(thread_id: str, *, continues=None, latest=None, resumes=None) -> str:
    """A run START admits with a wait before it, as the chat path starts one."""
    from src.server.database.runs.lifecycle import QuerySpec, start_run

    run_id = str(uuid.uuid4())
    wait = ComputerWait.begin(parks=True, continues=continues, latest=latest, resumes=resumes)
    turn = (
        {
            "turn_index": continues["turn_index"], "attempt_no": 2,
            "retry_of_run_id": str(continues["conversation_response_id"]),
        }
        if continues
        else {"query": QuerySpec(query_id=str(uuid.uuid4()), content="again", query_type="follow_up")}
    )
    await start_run(
        run_id=run_id, thread_id=thread_id, request_key=str(uuid.uuid4()),
        metadata={"msg_type": "agent", **wait.run_metadata()},
        before_commit=wait.in_start(run_id, None), **turn,
    )
    return run_id


async def test_a_message_sent_again_a_day_on_has_its_orders_put_to_the_user(
    saver, machine  # noqa: F811
):
    """Its wait is over, so the new try goes on from none, but what it asks
    is as old as before."""
    from types import SimpleNamespace

    from src.server.services.report_back.handoff import carry

    run_id = await _waiting(machine, since=COMPUTER_WAIT_TTL + timedelta(minutes=1))
    assert await rr_db.settle_declined(machine.thread_id, run_id)
    again = SimpleNamespace(retry_of_run_id=run_id)
    prior = await carry.prior_attempt(again, machine.thread_id)
    assert run_end_stopper(prior.retried) == NOT_SENT_STOPPER

    wait = ComputerWait.begin(parks=True, continues=carry.carried_wait(again, prior))
    assert wait.asks_orders and wait.goes_on_from is None
    assert datetime.now(timezone.utc) - wait.since < timedelta(minutes=1)


async def test_a_stop_that_lands_before_the_resume_starts_wins(saver, machine):  # noqa: F811
    from src.server.database.runs.lifecycle import get_latest_attempt

    run_id = await _waiting(machine)
    read_before_the_stop = await rr_db.waiting_run(machine.thread_id)
    assert await rr_db.cancel_wait(machine.thread_id, run_id)

    with pytest.raises(HTTPException) as refused:
        await _start(machine.thread_id, continues=read_before_the_stop)
    assert refused.value.status_code == 409
    latest = await get_latest_attempt(machine.thread_id)
    assert str(latest["conversation_response_id"]) == run_id


async def test_a_stop_wins_over_a_resume_that_read_the_thread_after_it(saver, machine):  # noqa: F811
    """Posted before the stop, it finds no wait to go on from."""
    run_id = await _waiting(machine)
    assert await rr_db.cancel_wait(machine.thread_id, run_id)

    with pytest.raises(HTTPException) as refused:
        await _start(machine.thread_id, resumes=run_id)
    assert refused.value.status_code == 409


async def test_a_resume_that_arrives_after_its_replacement_starts_nothing(
    saver, machine  # noqa: F811
):
    """Posted for the first wait, it lands once an edit has taken that one's
    place and waits in turn: it is neither's to go on from."""
    first = await _waiting(machine)
    second = await _start(
        machine.thread_id, latest=await rr_db.waiting_run(machine.thread_id)
    )
    await _waiting(machine, run_id=second)
    with pytest.raises(HTTPException) as refused:
        await _start(
            machine.thread_id, resumes=first,
            continues=await rr_db.waiting_run(machine.thread_id),
        )
    assert refused.value.status_code == 409
    assert str((await rr_db.waiting_run(machine.thread_id))["conversation_response_id"]) == second


@pytest.mark.parametrize("ended_by", ["replaced", "stopped"])
async def test_a_wait_that_ends_while_its_job_was_claimed_is_never_parked_again(
    saver, machine, db_conn, ended_by  # noqa: F811
):
    """Its executor read that it was owed and is about to park it, which would
    hold every later job of the thread until the machine is back."""
    first = await _waiting(machine)
    await db_conn.execute(
        "UPDATE hook_outbox SET next_retry_at = NOW() WHERE run_id = %s", (first,)
    )
    await db_conn.commit()
    (claimed,) = [
        j for j in await ob.claim_outbox_jobs(limit=50)
        if str(j["conversation_thread_id"]) == machine.thread_id
    ]
    if ended_by == "replaced":
        await _start(machine.thread_id, latest=await rr_db.waiting_run(machine.thread_id))
    else:
        assert await rr_db.cancel_wait(machine.thread_id, first) is not None
    parked = await parking_db.park_for_computer(
        str(claimed["hook_outbox_id"]), attempts=claimed["attempts"],
        computer_id=machine.computer_id,
    )
    job = await _job(db_conn, first)
    assert not parked and job["due"]
    assert job["status"] == ("pending" if ended_by == "replaced" else "done")


async def test_a_notification_remembers_when_it_first_waited_for_its_computer(
    saver, machine, db_conn  # noqa: F811
):
    """Its turn's orders are that old, however often it was looked at since."""
    ended = await _start(machine.thread_id)
    await db_conn.execute(
        "INSERT INTO hook_outbox (conversation_thread_id, run_id, hook_type, payload,"
        " ordering_key, idempotency_key) VALUES (%s, %s, 'task_report_back', '{}', %s, %s)",
        (machine.thread_id, ended, machine.thread_id, f"report:{ended}"),
    )
    await db_conn.commit()
    since = []
    for _ in range(2):
        (job,) = [
            j for j in await ob.claim_outbox_jobs(limit=50)
            if str(j["conversation_thread_id"]) == machine.thread_id
        ]
        assert await parking_db.park_for_computer(
            str(job["hook_outbox_id"]), attempts=job["attempts"], computer_id=machine.computer_id
        )
        async with db_conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "UPDATE hook_outbox SET next_retry_at = NOW(), payload = payload - 'awaits_computer'"
                " WHERE hook_outbox_id = %s RETURNING payload",
                (job["hook_outbox_id"],),
            )
            since.append((await cur.fetchone())["payload"]["awaited_computer_since"])
        await db_conn.commit()
    assert since[0] == since[1] > 0


async def test_a_stop_after_the_resume_started_is_no_stop_of_the_wait(saver, machine):  # noqa: F811
    run_id = await _waiting(machine)
    resumed = await _start(
        machine.thread_id, continues=await rr_db.waiting_run(machine.thread_id)
    )
    # The caller then stops the run that took over, as any running one.
    assert await rr_db.cancel_wait(machine.thread_id, run_id) is None
    # Should that run fail before it begins, a Retry of it finds what the
    # message carried where its first wait kept it.
    assert await resume_input.read(resumed) == _SENT


async def test_an_edit_of_a_waiting_message_does_not_wait_behind_it(
    saver, machine, db_conn  # noqa: F811
):
    """Both wait for the same machine, and the user answers the later one
    without it: the earlier one's job, first in line, must not hold it."""
    first = await _waiting(machine)
    second = await _start(
        machine.thread_id, latest=await rr_db.waiting_run(machine.thread_id)
    )
    await _waiting(machine, run_id=second)
    assert (await _job(db_conn, first))["due"] is True
    assert await rr_db.answer_without_computer(second)

    started = []
    for _ in range(2):
        jobs = [
            j for j in await ob.claim_outbox_jobs(limit=50)
            if str(j["conversation_thread_id"]) == machine.thread_id
        ]
        for job in jobs:
            started.append(job["payload"]["run_id"])
            await ob.ack_outbox_job(str(job["hook_outbox_id"]), attempts=job["attempts"])
    assert started == [first, second]


async def test_a_message_never_sent_says_so_and_keeps_the_ones_after_it(
    saver, machine, db_conn  # noqa: F811
):
    """What was sent after it answers to it, so it starts nothing alone."""
    from src.server.database.runs.lifecycle import get_run

    run_id = await _waiting(machine)
    await _join(machine, run_id, "use the second account instead")
    assert await rr_db.settle_declined(machine.thread_id, run_id)

    assert run_end_stopper(await get_run(run_id)) == NOT_SENT_STOPPER
    assert await rr_db.waiting_run(machine.thread_id) is None
    steer = await _steer_job(db_conn, machine.thread_id)
    assert steer["status"] == "pending" and "due_at" not in steer["payload"]
    claimed = [
        j["hook_type"] for j in await ob.claim_outbox_jobs(limit=50)
        if str(j["conversation_thread_id"]) == machine.thread_id
    ]
    assert "steer" not in claimed
    queued = await steers.list_pending_steers(machine.thread_id)
    assert [entry["content"] for entry in queued] == ["use the second account instead"]


async def test_a_message_sent_into_work_that_dropped_for_good_runs_on_its_own(
    saver, machine, db_conn  # noqa: F811
):
    """The work it was sent into is in the chat, so it stands by itself."""
    run_id = await _waiting(machine)
    await _join(machine, run_id, "never mind, what time is it?")
    await db_conn.execute(
        "UPDATE conversation_responses SET metadata = (metadata - 'pending_input') || %s::jsonb"
        " WHERE conversation_response_id = %s",
        (json.dumps({RESUMED_LOST_META: True}), run_id),
    )
    await db_conn.commit()
    assert await rr_db.settle_declined(machine.thread_id, run_id)
    # Due by its payload's clock, which the claim reads.
    assert "due_at" in (await _steer_job(db_conn, machine.thread_id))["payload"]


async def test_work_that_drops_a_second_time_does_not_read_as_waiting(saver, machine, db_conn):  # noqa: F811
    from src.server.database.runs.lifecycle import get_run

    run_id = await _waiting(machine)
    for marks, waits in (
        ({RESUMED_LOST_META: True}, True),  # its message is still unsent
        ({RESUMED_LOST_META: True, "pending_input": None}, False),
    ):
        await db_conn.execute(
            "UPDATE conversation_responses SET metadata = jsonb_strip_nulls(metadata || %s::jsonb)"
            " WHERE conversation_response_id = %s",
            (json.dumps(marks), run_id),
        )
        await db_conn.commit()
        assert (await rr_db.waiting_run(machine.thread_id) is not None) is waits
        assert waits_for_computer(await get_run(run_id)) is waits
    # The turn that offers back the subagents it stopped starts all the same.
    assert await _start(machine.thread_id, continues=await get_run(run_id))


@pytest.mark.parametrize(
    ("reason", "waited", "stopped", "open_"),
    [
        (COMPUTER_LOST_REASON, timedelta(hours=23), timedelta(0), True),
        (COMPUTER_LOST_REASON, timedelta(hours=25), timedelta(0), False),
        (COMPUTER_LOST_REASON, None, timedelta(hours=23), True),
        # A deploy cut short a turn that had waited: its hour is the deploy's.
        (None, timedelta(hours=5), timedelta(minutes=1), True),
        (None, timedelta(hours=5), timedelta(hours=2), False),
        (None, None, timedelta(hours=2), False),
    ],
)
async def test_the_database_and_the_server_agree_on_when_a_resume_is_too_late(
    db_conn, reason, waited, stopped, open_
):
    now = datetime.now(timezone.utc)
    metadata = {RESTART_INTERRUPTED_META: True}
    if reason:
        metadata[RESTART_REASON_META] = reason
    if waited is not None:
        metadata[COMPUTER_WAIT_META] = {"since": (now - waited).isoformat()}
    row = {"status": "cancelled", "metadata": metadata, "cancel_requested_at": now - stopped}
    assert restart_resume_expired(row) is not open_
    async with db_conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(
            f"SELECT {resume_open_sql('r')} AS open FROM"
            " (SELECT %s::jsonb AS metadata, %s::timestamptz AS cancel_requested_at) r",
            (json.dumps(metadata), now - stopped),
        )
        assert (await cur.fetchone())["open"] is open_
