"""A thread as Markdown for the knowledge base: rendered from the transcript's
own segments (``render_segment``), with each sender named, tool calls one
line each, attachments named, the server's own turns as notices, and a turn
not yet saved said so. How ``knowledge.thread_markdown`` reads a thread is in
``test_knowledge_thread.py``."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

from harness.agent.middleware.runtime_context.durable import RUNTIME_UPDATE_KEY
from harness.agent.middleware.runtime_context.turn import TURN_ROW_KIND
from harness.agent.middleware.steering import STEERS_AT, SteeredReport, _steering_message
from harness.agent.transcript.render import render_segment
from harness.agent.transcript.sender import MEMBER_SENDER_KEY
from src.server.services.drive.thread_markdown import (
    ThreadFacts,
    describe_call,
    first_message,
    parse_segment,
    render_thread,
)

FACTS = ThreadFacts(workspace="Semis", person="Alice")


def _turn_row(at: str) -> HumanMessage:
    return HumanMessage(
        content="",
        additional_kwargs={
            "lc_source": "runtime_update",
            RUNTIME_UPDATE_KEY: {"kind": TURN_ROW_KIND, "created_at": at},
        },
    )


def _segment(number: int, *messages) -> list[dict]:
    return parse_segment(render_segment(number, list(messages)).data)


def _call(call_id: str, name: str, **args) -> dict:
    return {"id": call_id, "name": name, "args": args}


def _first_turn() -> list[dict]:
    return _segment(
        1,
        HumanMessage(
            id="h1",
            content=[
                {"type": "text", "text": "Compare NVDA and AMD gross margins"},
                {"type": "image", "url": "data:..."},
                {"type": "file", "filename": "q3-deck.pdf"},
            ],
        ),
        _turn_row("2026-12-09T14:02:00+00:00"),
        AIMessage(
            id="a1",
            content="Pulling both income statements.",
            tool_calls=[
                _call("c1", "ExecuteCode", code="import pandas as pd\n" * 40, description="Fetch quarterly income statements"),
                _call("c2", "WebSearch", query="AMD MI300 gross margin commentary"),
                _call("c3", "Read", file_path="work/notes.md"),
                _call("c4", "Glob", pattern="**/*.csv"),
            ],
        ),
        ToolMessage(tool_call_id="c1", content="SECRET ROWS 1,2,3"),
        ToolMessage(tool_call_id="c2", content="results"),
        ToolMessage(tool_call_id="c3", content="notes"),
        ToolMessage(tool_call_id="c4", content="a.csv"),
        AIMessage(id="a2", content="NVDA runs at 75%, AMD at 53%."),
    )


def test_a_turn_names_its_sender_collapses_calls_and_names_attachments():
    title, markdown = render_thread([_first_turn()], FACTS)

    assert title == "Compare NVDA and AMD gross margins"
    assert markdown == (
        "# Compare NVDA and AMD gross margins\n\n"
        "Semis · 2026-12-09\n\n"
        "**Alice** · 2026-12-09 14:02 UTC\n\n"
        "Compare NVDA and AMD gross margins\n*(image attached)*\n*(file attached: q3-deck.pdf)*\n\n"
        "**Agent**\n\n"
        "Pulling both income statements.\n\n"
        "- `ExecuteCode`: Fetch quarterly income statements\n"
        "- `WebSearch`\n"
        "- `Read`: work/notes.md\n"
        "- `Glob`\n\n"
        "NVDA runs at 75%, AMD at 53%.\n"
    )
    # Neither a call's arguments nor any result is published.
    assert "pandas" not in markdown and "SECRET" not in markdown


@pytest.mark.parametrize(
    "args, shown",
    [
        ({"query": "token=sk-live-123"}, ""),
        ({"url": "https://api.example.com/v1?key=sk-live-123"}, ""),
        ({"path": "https://example.com/a.csv?sig=sk-live-123"}, ""),
        ({"file_path": "work/data.csv?sig=sk-live-123"}, ": work/data.csv"),
        ({"path": "work/notes.md#top"}, ": work/notes.md"),
        ({"query": "token=sk-live-123", "description": "Search filings"}, ": Search filings"),
    ],
)
def test_a_call_never_shows_a_query_or_url(args, shown):
    line = describe_call({"tool": "T", "args": args})
    assert line == f"- `T`{shown}"
    assert "sk-live" not in line


def test_a_long_description_is_cut_to_one_line():
    line = describe_call({"tool": "Bash", "args": {"description": "word\n" * 60}})
    assert "\n" not in line and line.endswith("…") and len(line) < 120


def test_a_shared_workspace_names_each_member_and_the_date_range():
    second = _segment(
        2,
        HumanMessage(
            id="h2",
            content="Add Intel too",
            additional_kwargs={MEMBER_SENDER_KEY: {"user_id": "u2", "name": "Bob"}},
        ),
        _turn_row("2026-12-11T09:30:00+00:00"),
        AIMessage(id="a3", content="Intel is at 41%."),
    )
    _, markdown = render_thread([_first_turn(), second], FACTS)

    assert "Semis · 2026-12-09 to 2026-12-11" in markdown
    assert "---\n\n**Bob** · 2026-12-11 09:30 UTC\n\nAdd Intel too\n\n**Agent**\n\nIntel is at 41%." in markdown


def test_the_servers_own_turns_and_steered_reports_are_notices_not_the_persons_words():
    report = "<system>\nBackground subagent a1 (research) finished.\n</system>"
    notice_turn = _segment(
        2,
        HumanMessage(id="h2", content="Wakeup w1 fired: check the open"),
        AIMessage(
            id="a3",
            content="Checked the open.",
        ),
        HumanMessage(
            id="steering-1",
            content=report,
            additional_kwargs={"lc_source": "steering", "steering_delivered": {"messages": []}, STEERS_AT: len(report)},
        ),
        AIMessage(id="a4", content="The research task is in."),
    )
    facts = ThreadFacts(person="Alice", notices={"Wakeup w1 fired: check the open": "wakeup"})
    _, markdown = render_thread([notice_turn], facts)

    assert "Wakeup w1" not in markdown and "<system>" not in markdown
    assert markdown.endswith(
        "_A scheduled wakeup fired._\n\n**Agent**\n\nChecked the open.\n\n"
        "_A background task reported back._\n\n**Agent**\n\nThe research task is in.\n"
    )


def test_a_report_rendered_before_reports_were_marked_is_still_a_notice():
    events = [
        {"type": "user", "text": "Fetch it", "at": "2026-12-09T14:02:00+00:00"},
        {"type": "user", "text": "<system>\nBackground command done\n</system>", "steering": True},
        {"type": "user", "text": "Also check the 10-K", "steering": True},
        {"type": "user", "text": "Go wider", "steering": True, "from": "chief_of_staff", "sender": "Bob"},
    ]
    _, markdown = render_thread([events], FACTS)
    assert "_A background task reported back._" in markdown
    assert "**Alice**\n\nAlso check the 10-K" in markdown
    assert "**Chief of Staff (for Bob)**\n\nGo wider" in markdown


@pytest.mark.parametrize(
    ("query_type", "notice"),
    [
        ("wakeup", "_A scheduled wakeup fired._"),
        # A pack's alert wakes the thread as its hook's type, which the base
        # does not word; a type no part runs any more reads the same.
        ("market_target", "_A notice arrived._"),
        ("retired_kind", "_A notice arrived._"),
    ],
)
def test_a_turn_the_server_posted_is_a_notice_and_one_the_base_does_not_word_is_a_plain_one(
    query_type, notice
):
    events = [{"type": "user", "text": "<alert>AAPL crossed 230</alert>"}]
    facts = ThreadFacts(person="Alice", notices={"<alert>AAPL crossed 230</alert>": query_type})
    _, markdown = render_thread([events], facts)
    assert markdown.endswith(f"\n\n{notice}\n") and "AAPL" not in markdown


def test_an_alert_a_live_turn_takes_in_is_a_notice_and_the_steer_beside_it_the_persons():
    alert = SteeredReport(
        job_id="job-alert",
        content="<market-alert>\nAAPL crossed 230.00\n</market-alert>",
        shown={"market_alert": {"target_id": "tg-1", "notice": "hit"}},
    )
    steer = SteeredReport(
        job_id="job-steer", content="also check MSFT", kind="steer", sender="user", timestamp=1.0
    )
    message, _ = _steering_message([alert, steer], "run-1", 1.0)
    turn = _segment(1, HumanMessage(id="h1", content="Watch AAPL"), message, AIMessage(id="a1", content="Done."))
    _, markdown = render_thread([turn], FACTS)

    assert "AAPL crossed" not in markdown
    assert "_A background task reported back._\n\n**Alice**\n\nalso check MSFT" in markdown


def test_a_steer_names_a_sender_the_base_knows_nobody_sent_as_a_notice():
    events = [
        {"type": "user", "text": "Fetch it"},
        {"type": "user", "text": "Wakeup w1 fired", "steering": True, "from": "wakeup"},
    ]
    _, markdown = render_thread([events], FACTS)
    assert markdown.endswith("Fetch it\n\n_A scheduled wakeup fired._\n")


def test_an_untitled_thread_takes_its_first_message_and_a_titled_one_its_title():
    events = [{"type": "user", "text": "  what   moved\nsemis today? " + "x" * 200}]
    title, _ = render_thread([events], FACTS)
    assert title.startswith("what moved semis today?") and len(title) == 120
    assert render_thread([events], ThreadFacts(title="Semis wrap"))[0] == "Semis wrap"
    assert render_thread([[]], ThreadFacts())[0] == "Thread"


@pytest.mark.parametrize(
    ("partial", "footer"),
    [
        ("running", "_A turn was still running when this was published; it is not included._\n"),
        ("behind", "_The newest turn was not saved yet when this was published; it is not included._\n"),
    ],
)
def test_a_thread_not_fully_saved_says_so_in_its_footer(partial, footer):
    _, markdown = render_thread([_first_turn()], ThreadFacts(partial=partial))
    assert markdown.endswith(f"---\n\n{footer}")


def test_with_no_time_on_a_segment_the_header_takes_the_threads_dates():
    facts = ThreadFacts(
        workspace="W",
        created_at=datetime(2026, 12, 1, tzinfo=timezone.utc),
        updated_at=datetime(2026, 12, 3, tzinfo=timezone.utc),
    )
    _, markdown = render_thread([[{"type": "user", "text": "hi"}]], facts)
    assert "\n\nW · 2026-12-01 to 2026-12-03\n\n" in markdown


def test_a_member_quoting_a_wakeups_text_is_the_member_and_the_title_is_theirs():
    wakeup = "Wakeup w1 fired: check the open"
    events = [
        {"type": "user", "text": wakeup},
        {"type": "assistant", "text": "Checked."},
        {"type": "user", "text": wakeup, "sender": "Bob"},
    ]
    facts = ThreadFacts(person="Alice", notices={wakeup: "wakeup"})
    title, markdown = render_thread([events], facts)

    assert markdown.count("_A scheduled wakeup fired._") == 1
    assert f"**Bob**\n\n{wakeup}" in markdown
    assert title == wakeup
    assert first_message([[events[0]]], facts) is None
    assert first_message([events], facts) == wakeup
