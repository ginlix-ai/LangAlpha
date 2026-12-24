"""Which messages a thread's newest tool-calling step sent, read from its
checkpoint, with the ids the tool gave them."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

from src.server.services.agent_messages import last_step_messages
from src.tools.agent_messages.tool import calling_message_id, message_id_for


def _step(message_id: str | None, *calls: tuple[str, str]) -> AIMessage:
    return AIMessage(
        "",
        id=message_id,
        tool_calls=[{"name": name, "args": {}, "id": cid} for name, cid in calls],
    )


async def _last(*messages) -> set[str]:
    graph = SimpleNamespace(
        aget_state=AsyncMock(return_value=SimpleNamespace(values={"messages": list(messages)}))
    )
    with patch(
        "src.server.services.history.reader.CheckpointHistoryReader.get_instance",
        return_value=SimpleNamespace(graph=graph),
    ):
        return await last_step_messages("ptc-1")


@pytest.mark.asyncio
async def test_the_newest_step_names_its_messages_wherever_they_sit():
    got = await _last(
        HumanMessage("go"),
        _step("m-a", ("message_agent", "c0")),
        ToolMessage("Sent", tool_call_id="c0"),
        _step("m-b", ("Bash", "c1"), ("message_agent", "c2"), ("Read", "c3")),
        ToolMessage("ok", tool_call_id="c1"),
        AIMessage("done", id="m-c"),
    )
    assert got == {
        message_id_for("m-b", None, "c2", sender="ptc-1"),
        message_id_for("m-b", None, "c2"),
    }


@pytest.mark.asyncio
async def test_a_later_step_that_sent_nothing_names_none():
    got = await _last(_step("m-a", ("message_agent", "c0")), _step("m-b", ("Bash", "c1")))
    assert got == set()


@pytest.mark.asyncio
async def test_a_step_with_no_model_message_id_names_none():
    """The tool then keyed its message on the run, which the checkpoint does
    not hold, so the report is posted rather than closed on a guess."""
    assert await _last(_step(None, ("message_agent", "c0"))) == set()


def test_a_call_run_again_under_a_new_run_keeps_its_message_id():
    """A Retry runs the saved call again under a new run: the id comes from
    the model message that made the call, so the outbox takes it once and the
    checkpoint read names the same id."""
    call = _step("lc-msg-1", ("message_agent", "c1"))
    made_by = calling_message_id([HumanMessage("go"), call], "c1")
    assert made_by == "lc-msg-1"
    first = message_id_for(made_by, "run-1", "c1")
    assert message_id_for(made_by, "run-2", "c1") == first
    assert message_id_for(made_by, None, "c1") == first
    # A provider that reuses call ids across turns gets a new id per turn.
    assert message_id_for("lc-msg-2", "run-1", "c1") != first


@pytest.mark.asyncio
async def test_a_step_saved_before_ids_were_scoped_also_names_its_unscoped_ids():
    """A call made before message ids were scoped by their sender sent
    under the unscoped id; the caller keeps only the ids its run delivered."""
    got = await _last(_step("m-a", ("message_agent", "c0")))
    assert message_id_for("m-a", None, "c0") in got
