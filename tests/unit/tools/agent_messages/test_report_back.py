"""message_agent's report_back: only the Chief of Staff's tool takes it, and
the result says whether a report-back was requested, or why not."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest

from src.server.services import agent_messages
from src.tools.agent_messages.tool import DESCRIPTIONS, build_message_agent_tool

_THREAD = "0f8fad5b-d9cb-469f-a165-70867728950e"
_CONFIG = {"configurable": {"user_id": "u", "thread_id": "7c9e6679-7425-40de-944b-e07fc1f90ae7"}}


async def _call(role: str, result, **args):
    tool = build_message_agent_tool(role)
    send = AsyncMock(return_value=result)
    with (
        patch.object(agent_messages, "send", send),
        patch("src.server.services.thread_handles.shown_one", AsyncMock(return_value="q3-8812")),
    ):
        message = await tool.ainvoke(
            {
                "name": tool.name,
                "args": {"target": _THREAD, "text": "Add Q3.", **args},
                "id": "c1",
                "type": "tool_call",
            },
            config=_CONFIG,
        )
    return message.content, message.artifact, send.await_args


def test_only_the_chief_of_staff_may_ask_for_a_report_back():
    assert "report_back" in build_message_agent_tool("chief_of_staff").args
    assert "report_back" not in build_message_agent_tool("analyst").args
    assert "report_back" not in DESCRIPTIONS["analyst"]
    assert "only the hand-off reports back" not in DESCRIPTIONS["chief_of_staff"]


@pytest.mark.asyncio
async def test_a_requested_report_back_says_what_happens_if_it_cannot_be_had():
    sent = agent_messages.SendResult(_THREAD, message_id="m", report_back="requested")

    content, artifact, call = await _call("chief_of_staff", sent, report_back=True)

    assert call.kwargs["report_back"] is True
    assert call.kwargs["requested_from"] == {"asked": "Add Q3."}
    assert content == (
        "Sent to thread q3-8812. A report-back is requested for when the turn that reads"
        " this ends. If it cannot be arranged then, the analyst is asked to message you,"
        " which a stopped or failed turn cannot."
    )
    assert artifact["report_back"] == "requested"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("why", "says"),
    [
        ("not_analyst", "only an analyst's conversation reports back."),
        ("elsewhere", "that conversation already reports back to another one."),
        ("unavailable", "report-backs are unavailable right now."),
    ],
)
async def test_a_report_back_not_wired_says_none_is_coming(why, says):
    sent = agent_messages.SendResult(_THREAD, message_id="m", report_back=why)

    content, artifact, _ = await _call("chief_of_staff", sent, report_back=True)

    assert content == f"Sent to thread q3-8812. No report-back is coming: {says}"
    assert artifact["report_back"] == why


@pytest.mark.asyncio
async def test_a_full_watch_says_how_to_send_it_anyway():
    refused = agent_messages.SendResult(_THREAD, "report_back_cap_thread", limit=5)

    content, artifact, _ = await _call("chief_of_staff", refused, report_back=True)

    assert content == (
        "Not sent: 5 conversations are already due to report back here, the most "
        "allowed. Send it without report_back, or after one reports back."
    )
    assert artifact["status"] == "not_sent"


@pytest.mark.asyncio
async def test_a_message_asking_for_none_reads_as_before():
    content, _, call = await _call(
        "chief_of_staff", agent_messages.SendResult(_THREAD, message_id="m")
    )

    assert call.kwargs["report_back"] is False and call.kwargs["requested_from"] is None
    assert content == "Sent to thread q3-8812."


@pytest.mark.asyncio
async def test_a_send_names_the_id_its_call_had_before_ids_were_scoped():
    """A call saved before message ids were scoped by their sender is still
    found as sent when it runs again."""
    from src.tools.agent_messages.tool import message_id_for

    cfg = {"configurable": {**_CONFIG["configurable"], "run_id": "run-1"}}
    with patch.dict(_CONFIG, cfg):
        _, _, call = await _call("analyst", agent_messages.SendResult(_THREAD, message_id="m"))

    sender = cfg["configurable"]["thread_id"]
    assert call.kwargs["message_id"] == message_id_for(None, "run-1", "c1", sender=sender)
    assert call.kwargs["unscoped_message_id"] == message_id_for(None, "run-1", "c1")
