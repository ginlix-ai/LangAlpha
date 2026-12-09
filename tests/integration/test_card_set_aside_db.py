"""A report parked behind a question the user left, set aside against real
Postgres and a real checkpoint.

The report parks until a turn on its thread ends, and the card's own turn
ended when it paused, so the drainer's sweep is what releases it once the
card has waited ``CARD_IDLE``: once per card, so a report whose turn is then
refused parks again rather than coming round every pass. An answer sent to
the card after its turn set it aside finds nothing waiting and is refused.
"""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio

pytestmark = [pytest.mark.integration, pytest.mark.asyncio(loop_scope="session")]

MAX = 5
_POST = "src.server.services.report_back.notify_turn.post_notification_turn"


@pytest_asyncio.fixture(loop_scope="session")
async def thread(seed_workspace, patched_get_db_connection, monkeypatch):
    from tests.integration.test_report_back_park_db import _app_rows
    from src.server.database.conversation import create_thread

    thread_id = str(uuid.uuid4())
    await create_thread(
        conversation_thread_id=thread_id,
        workspace_id=str(seed_workspace["workspace_id"]),
        current_status="completed",
        msg_type="agent",
    )
    # Tuple rows, as the app's pool hands the outbox.
    _app_rows(monkeypatch)
    # No order waits unless a test says so: whether one does is the pack's.
    monkeypatch.setattr(
        "src.server.services.pending_work.awaits_app_answer", AsyncMock(return_value=False)
    )
    return SimpleNamespace(
        id=thread_id,
        user_id=seed_workspace["user_id"],
        workspace_id=str(seed_workspace["workspace_id"]),
    )


async def _run(thread) -> str:
    from src.server.database.runs.lifecycle import start_run

    run_id = str(uuid.uuid4())
    await start_run(
        run_id=run_id,
        thread_id=thread.id,
        request_key=str(uuid.uuid4()),
        metadata={"msg_type": "agent", "user_id": thread.user_id},
    )
    return run_id


async def _pause(thread, run_id: str, reason: str | None = "user_question") -> None:
    from src.server.database.runs.lifecycle import RunOutcome, finalize_run

    await finalize_run(
        run_id=run_id,
        thread_id=thread.id,
        outcome=RunOutcome(status="interrupted", interrupt_reason=reason),
    )


async def _age(db_conn, run_id: str, minutes: int) -> None:
    """Settle the run ``minutes`` ago, as if the card had waited that long."""
    await db_conn.execute(
        """
        UPDATE conversation_responses
        SET created_at = created_at - make_interval(mins => %s),
            usage_settled_at = usage_settled_at - make_interval(mins => %s)
        WHERE conversation_response_id = %s::uuid
        """,
        (minutes, minutes, run_id),
    )


async def _report(thread, db_conn, run_id: str) -> str:
    from src.server.database.runs import notification_parking

    key = f"{run_id}:task:abc123:{uuid.uuid4()}:report_back"
    await notification_parking.enqueue_compensation_job(
        run_id=run_id,
        thread_id=thread.id,
        hook_type="task_report_back",
        payload={
            "task_id": "abc123",
            "display_id": "Task-abc123",
            "subagent_type": "research",
            "description": "look things up",
            "user_id": thread.user_id,
            "workspace_id": thread.workspace_id,
        },
        ordering_key=thread.id,
        idempotency_key=key,
    )
    cur = await db_conn.execute(
        "SELECT hook_outbox_id::text AS id FROM hook_outbox WHERE idempotency_key = %s",
        (key,),
    )
    return (await cur.fetchone())["id"]


async def _claim() -> dict:
    from src.server.database.runs import outbox

    return {
        str(r["hook_outbox_id"]): r
        for r in await outbox.claim_outbox_jobs(limit=50, max_attempts=MAX)
    }


async def _execute(job: dict, outcome=("cap", None)) -> AsyncMock:
    from src.server.services.report_back.subagent import execute_task_report_back

    with patch(_POST, new=AsyncMock(return_value=outcome)) as post:
        await execute_task_report_back(job)
    return post


async def _parked_behind_card(thread, db_conn, reason="user_question") -> tuple[str, str]:
    """A turn that started a task and paused on a card, the task's report
    parked behind it; returns the card's run and the report's job."""
    card = await _run(thread)
    job_id = await _report(thread, db_conn, card)
    await _pause(thread, card, reason)
    post = await _execute((await _claim())[job_id])
    post.assert_not_awaited()
    return card, job_id


async def _released() -> set[str]:
    from src.server.database.runs.notification_parking import release_reports_behind_idle_cards

    return {str(r["hook_outbox_id"]) for r in await release_reports_behind_idle_cards()}


async def test_a_report_behind_an_idle_question_is_released_once(thread, db_conn):
    card, job_id = await _parked_behind_card(thread, db_conn)
    assert job_id not in await _released()

    await _age(db_conn, card, 11)
    assert job_id in await _released()

    # Its turn sets the card aside; refused (no credit, say), it parks again
    # and the sweep leaves it for a turn's ending or the week.
    post = await _execute((await _claim())[job_id])
    assert post.await_args.kwargs["body"]["set_aside_card_of"] == card
    assert job_id not in await _released()
    assert job_id not in await _claim()


async def test_a_report_behind_a_credit_pause_stays_parked(thread, db_conn):
    card, job_id = await _parked_behind_card(thread, db_conn, "credit_pause")
    await _age(db_conn, card, 60)

    assert job_id not in await _released()


async def test_a_report_behind_an_order_card_parks_again_once(thread, db_conn):
    """An order card is stamped as any approval, so the sweep releases the
    report; its pack says an order waits, and the claim parks it again
    without setting the card aside, which would refuse the order."""
    card, job_id = await _parked_behind_card(thread, db_conn, "approval_required")
    await _age(db_conn, card, 11)
    assert job_id in await _released()

    with patch(
        "src.server.services.pending_work.awaits_app_answer", AsyncMock(return_value=True)
    ):
        post = await _execute((await _claim())[job_id])

    post.assert_not_awaited()
    assert job_id not in await _released()
    assert job_id not in await _claim()


async def test_an_analysts_report_is_released_past_a_card_on_the_thread_it_reports_to(
    thread, db_conn, seed_workspace
):
    """Its row names the analyst's thread; the card waits on the thread it
    reports to, which keys its chain."""
    from src.server.database.conversation import create_thread
    from src.server.database.runs import notification_parking

    analyst = str(uuid.uuid4())
    await create_thread(
        conversation_thread_id=analyst,
        workspace_id=str(seed_workspace["workspace_id"]),
        current_status="completed",
        msg_type="agent",
    )
    card = await _run(thread)
    await _pause(thread, card)
    key = f"{analyst}:report_back:{uuid.uuid4()}"
    await notification_parking.enqueue_compensation_job(
        run_id=None,
        thread_id=analyst,
        hook_type="report_back",
        payload={"user_id": thread.user_id},
        ordering_key=thread.id,
        idempotency_key=key,
        defer=True,
    )
    cur = await db_conn.execute(
        "SELECT hook_outbox_id::text AS id FROM hook_outbox WHERE idempotency_key = %s",
        (key,),
    )
    job_id = (await cur.fetchone())["id"]
    assert job_id not in await _released()

    await _age(db_conn, card, 11)
    assert job_id in await _released()


async def test_a_card_waits_for_the_report_until_another_turn_starts(thread):
    from src.server.database.runs.notification_parking import card_still_waits

    card = await _run(thread)
    await _pause(thread, card)
    report = await _run(thread)
    assert await card_still_waits(thread.id, card, report)

    # A turn went past the card before this report's was admitted (the user
    # answered or sent first): the card is no longer this report's to settle.
    from src.server.database.runs.lifecycle import RunOutcome, finalize_run

    await finalize_run(run_id=report, thread_id=thread.id, outcome=RunOutcome(status="completed"))
    later = await _run(thread)
    assert not await card_still_waits(thread.id, card, later)


async def test_an_answer_to_a_card_a_report_set_aside_is_refused(
    thread, test_db_pool, monkeypatch
):
    from fastapi import HTTPException
    from langchain.agents import create_agent
    from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
    from langchain_core.messages import AIMessage, HumanMessage
    from langchain_core.tools import tool
    from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
    from langgraph.types import interrupt

    from harness.agent.state import DeltaAgentState
    from src.server.handlers.chat.agent_change import set_aside_card
    from src.server.handlers.checkpoint_handler import settle_resume_request
    from src.server.models.chat import ChatRequest

    class _Model(GenericFakeChatModel):
        def bind_tools(self, tools, **kwargs):
            return self

    @tool("ask_user")
    def _ask(question: str) -> str:
        """A question the user answers."""
        return str(interrupt({"question": question}))

    asks = AIMessage(
        content="",
        tool_calls=[{"name": "ask_user", "args": {"question": "Which?"}, "id": "c-1", "type": "tool_call"}],
    )
    saver = AsyncPostgresSaver(test_db_pool)
    agent = create_agent(
        _Model(messages=iter([asks])), tools=[_ask], checkpointer=saver, state_schema=DeltaAgentState
    )
    monkeypatch.setattr(
        "src.server.handlers.checkpoint_handler.get_checkpointer", lambda: saver
    )
    config = {"configurable": {"thread_id": thread.id}}
    try:
        await agent.ainvoke({"messages": [HumanMessage("go")]}, config)
        card = await _run(thread)
        await _pause(thread, card)
        (waiting,) = (await agent.aget_state(config)).interrupts
        answer = ChatRequest(
            messages=[], hitl_response={waiting.id: {"decisions": [{"type": "approve"}]}}
        )
        assert (await settle_resume_request(thread.id, answer)).resume_run_horizon is not None

        report = await _run(thread)
        assert await set_aside_card(
            agent, thread.id, card_run_id=card, run_id=report, user_id=thread.user_id
        )

        with pytest.raises(HTTPException) as refused:
            await settle_resume_request(thread.id, answer)
        assert refused.value.status_code == 409
    finally:
        await saver.adelete_thread(thread.id)
