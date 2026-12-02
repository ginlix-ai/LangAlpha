"""Feed-local wire vocabulary contract.

The lifecycle feed is a SEPARATE SSE surface from the chat wire: no replay, no
checkpoint home, outside the event ledger's scan roots (like the workspace
bring-up stream). Classifying its events in the chat ledger would be a category
error — but the wire shape still needs a guard, because the client switches on
these exact strings. This is that guard.
"""

import ast
import re
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest

from src.server.app import user_events
from src.server.contracts.notices import Notice
from src.server.ports import thread_lifecycle_feed
from src.server.services import automation_settlement, thread_feed
from src.server.services.runs import user_feed

_FEED_SRC = Path(thread_lifecycle_feed.__file__)
_SERVER_SRC = _FEED_SRC.parents[1]
_ENDPOINT_SRC = Path(user_events.__file__)

# SSE `event:` names the endpoint emits.
SSE_EVENTS = {"snapshot", "thread_lifecycle", "timeout"}

# Inner `type` of every payload carried by a `thread_lifecycle` frame.
LIFECYCLE_TYPES = {
    "run_started",
    "run_settled",
    "thread_title",
    "thread_pinned",
    "thread_subagents",
    "thread_tuning",
    # A summary written while the thread sat idle, which no stream carries.
    "thread_compacted",
    "thread_deleted",
    "thread_archived",
    "thread_unarchived",
    "automation_waiting",
    "automation_waiting_ended",
    # A settle the push executor judged news, which the desktop app shows.
    "notification",
}


def test_endpoint_emits_exactly_the_pinned_sse_events():
    text = _ENDPOINT_SRC.read_text()
    emitted = set(re.findall(r'"?event: ([a-z_]+)', text))
    emitted |= set(
        re.findall(r'^LIFECYCLE_EVENT = "([a-z_]+)"', _FEED_SRC.read_text(), re.M)
    )
    # LIFECYCLE_EVENT is referenced by name in the f-string, not spelled out.
    assert emitted == SSE_EVENTS, emitted


def test_lifecycle_event_name_is_the_one_the_client_switches_on():
    assert thread_lifecycle_feed.LIFECYCLE_EVENT == "thread_lifecycle"


def _built_types() -> dict[str, set[str]]:
    """Every ``build_lifecycle_event`` call in the server, by file. A domain
    publishes its own events from its own module, so the scan is the whole
    server and a type that is not a literal fails here."""
    built: dict[str, set[str]] = {}
    for path in sorted(_SERVER_SRC.rglob("*.py")):
        text = path.read_text()
        if "build_lifecycle_event" not in text:
            continue
        for node in ast.walk(ast.parse(text)):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            name = getattr(func, "id", None) or getattr(func, "attr", None)
            if name != "build_lifecycle_event":
                continue
            kind = next((k.value for k in node.keywords if k.arg == "type"), None)
            assert isinstance(kind, ast.Constant) and isinstance(kind.value, str), (
                f"{path}:{node.lineno} builds a feed event whose type is not a literal"
            )
            built.setdefault(str(path.relative_to(_SERVER_SRC)), set()).add(kind.value)
    return built


def test_publishers_emit_exactly_the_pinned_inner_types():
    built = _built_types()
    emitted = set().union(*built.values())
    assert emitted == LIFECYCLE_TYPES, built


@pytest.mark.parametrize("type_name", sorted(LIFECYCLE_TYPES))
def test_every_pinned_type_builds_the_one_wire_shape(type_name):
    event = thread_lifecycle_feed.build_lifecycle_event(
        type=type_name, thread_id="t-1", workspace_id="ws-1"
    )
    assert set(event) == {
        "v",
        "type",
        "thread_id",
        "workspace_id",
        "run_id",
        "run_seq",
        "status",
        "interrupt_reason",
    }
    assert event["v"] == thread_lifecycle_feed.EVENT_VERSION


@pytest.mark.asyncio
@pytest.mark.parametrize("waiting", [True, False])
async def test_automation_wait_events_name_their_firing(waiting):
    with patch.object(automation_settlement, "publish_user_event", AsyncMock()) as sent:
        await automation_settlement.publish_automation_wait(
            user_id="user-1",
            thread_id="t-1",
            automation_execution_id="exec-1",
            waiting=waiting,
        )
    user_id, event = sent.await_args.args
    assert user_id == "user-1"
    assert event["type"] == (
        "automation_waiting" if waiting else "automation_waiting_ended"
    )
    assert event["automation_execution_id"] == "exec-1"
    assert set(event) == {
        "v",
        "type",
        "thread_id",
        "workspace_id",
        "run_id",
        "run_seq",
        "status",
        "interrupt_reason",
        "automation_execution_id",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("allowed", [True, False, None])
async def test_subagent_switch_event_carries_the_switch(allowed):
    with patch.object(thread_feed, "publish_user_event", AsyncMock()) as sent:
        await thread_feed.publish_thread_subagents(
            user_id="user-1", thread_id="t-1", workspace_id="ws-1", allowed=allowed
        )
    user_id, event = sent.await_args.args
    assert user_id == "user-1"
    assert event["type"] == "thread_subagents"
    # Present even as null, which tells a tab the thread follows the default.
    assert "subagents_allowed" in event
    assert event["subagents_allowed"] is allowed


def test_interrupt_reason_is_nulled_off_the_interrupted_status():
    settled = thread_lifecycle_feed.build_lifecycle_event(
        type="run_settled",
        thread_id="t-1",
        status="completed",
        interrupt_reason="user_question",
    )
    assert settled["interrupt_reason"] is None

    interrupted = thread_lifecycle_feed.build_lifecycle_event(
        type="run_settled",
        thread_id="t-1",
        status="interrupted",
        interrupt_reason="user_question",
    )
    assert interrupted["interrupt_reason"] == "user_question"


def test_the_feed_stays_out_of_the_chat_event_ledger():
    """If the feed ever lands inside a ledger scan root, its no-replay events
    would demand a replay home they can never have."""
    from tests.unit.server.services.history import test_event_ledger

    for root in test_event_ledger._SCAN_ROOTS:
        assert root not in _FEED_SRC.parents
        assert root not in _ENDPOINT_SRC.parents


@pytest.mark.asyncio
async def test_run_started_says_where_the_run_came_from():
    notice = Notice("started", "NVDA", "Checking back in…")
    with patch.object(user_feed, "publish_user_event", AsyncMock()) as sent:
        await user_feed.publish_run_started(
            user_id="user-1",
            thread_id="t-1",
            workspace_id="ws-1",
            run_id="r-1",
            run_seq=3,
            origin="wakeup",
            notification=notice,
        )
    _, event = sent.await_args.args
    assert event == {
        "v": thread_lifecycle_feed.EVENT_VERSION,
        "type": "run_started",
        "thread_id": "t-1",
        "workspace_id": "ws-1",
        "run_id": "r-1",
        "run_seq": 3,
        "status": "running",
        "interrupt_reason": None,
        "origin": "wakeup",
        "notification": {"kind": "started", "title": "NVDA", "body": "Checking back in…"},
    }
