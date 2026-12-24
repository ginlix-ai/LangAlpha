"""What the turns of a thread, or of spans another thread inherited, ran,
read from the run ledger against real PostgreSQL (``persistent_lineage``)."""

from __future__ import annotations

import pytest

from src.server.database.runs.persistent_lineage import InheritedSpan, runs_in
from tests.integration.fork_fixtures import checkpointed_thread, start_turn  # noqa: F401

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

PERSISTENT = ("gpt-6.3-astra", "persistent")
EVER = 2**62


async def _stamp(db, thread_id, model, effort, *, where="TRUE"):
    await db.execute(
        "UPDATE conversation_responses SET metadata = metadata || jsonb_build_object("
        "'llm_model', %s::text, 'reasoning_effort', %s::text) "
        f"WHERE conversation_thread_id = %s AND {where}",
        (model, effort, thread_id),
    )


async def test_a_borrowed_segment_reads_what_each_of_its_turns_ran(thread, test_db_pool):
    async with test_db_pool.connection() as db:
        await _stamp(db, thread.id, *PERSISTENT)
        await _stamp(db, thread.id, "gpt-6.3-astra", "medium", where="turn_index = 3")
    segment = InheritedSpan(thread.id, first_turn=0, through_turn=2, run_horizon=EVER)
    assert await runs_in([segment]) == {PERSISTENT}
    assert await runs_in([segment._replace(through_turn=3)]) == {PERSISTENT, ("gpt-6.3-astra", "medium")}


async def test_a_borrowed_turn_an_edit_deleted_ran_something_unknown(thread, test_db_pool):
    """The copy still holds the turn's output, so its missing row is never
    read as a turn that ran nothing."""
    async with test_db_pool.connection() as db:
        await _stamp(db, thread.id, *PERSISTENT)
        await db.execute(
            "DELETE FROM conversation_responses WHERE conversation_thread_id = %s AND turn_index = 2",
            (thread.id,),
        )
    segment = InheritedSpan(thread.id, first_turn=0, through_turn=3, run_horizon=EVER)
    assert await runs_in([segment]) == {PERSISTENT, (None, None)}
    # A parent span carries no horizon and reaches turns the parent borrowed
    # from elsewhere, which are not its rows: a gap there says nothing.
    assert await runs_in([InheritedSpan(thread.id, through_turn=3)]) == {PERSISTENT}


async def test_a_running_turn_counts_on_a_source_but_not_on_the_thread_about_to_run(
    thread, test_db_pool
):
    async with test_db_pool.connection() as db:
        await _stamp(db, thread.id, *PERSISTENT)
    run_id, _ = await start_turn(thread.id, "still going")
    async with test_db_pool.connection() as db:
        await _stamp(db, thread.id, "gpt-6.3-astra", "medium", where=f"conversation_response_id = '{run_id}'")
    span = InheritedSpan(thread.id)
    assert ("gpt-6.3-astra", "medium") in await runs_in([span])
    assert await runs_in([span], own=thread.id) == {PERSISTENT}


async def test_a_run_that_started_after_the_check_refuses_the_persistent_start(thread):
    """The history was judged up to the newest run; another worker's turn that
    started since is history this run would replay unjudged."""
    import uuid

    from src.server.database.runs.lifecycle import QuerySpec, StaleForkError, start_run
    from src.server.database.runs.persistent_lineage import newest_run
    from tests.integration.fork_fixtures import run_turn

    horizon = await newest_run(thread.id)
    assert horizon > 0
    run_id, index = await start_turn(thread.id, "another worker's medium turn")
    await run_turn(thread.graph, thread.id, run_id, index, None)

    with pytest.raises(StaleForkError):
        await start_run(
            run_id=str(uuid.uuid4()),
            thread_id=thread.id,
            request_key=str(uuid.uuid4()),
            query=QuerySpec(query_id=str(uuid.uuid4()), content="go", query_type="initial"),
            run_horizon=horizon,
            metadata={"msg_type": "agent"},
        )
    # Judged on the history as it now stands, it starts.
    await start_run(
        run_id=str(uuid.uuid4()),
        thread_id=thread.id,
        request_key=str(uuid.uuid4()),
        query=QuerySpec(query_id=str(uuid.uuid4()), content="go", query_type="initial"),
        run_horizon=await newest_run(thread.id),
        metadata={"msg_type": "agent"},
    )
