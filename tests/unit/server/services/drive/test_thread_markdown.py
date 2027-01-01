"""A thread as Markdown for the knowledge base: rendered from the transcript's
own segments (``render_segment``), with each sender named, tool calls one
line each, attachments named, the server's own turns as notices, and a turn
not yet saved said so. How ``knowledge.thread_markdown`` reads a thread is in
``test_knowledge_thread.py``."""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

from harness.agent.middleware.runtime_context.durable import RUNTIME_UPDATE_KEY
from harness.agent.middleware.runtime_context.turn import TURN_ROW_KIND
from harness.agent.middleware.skills.content import SkillRequest, build_skill_content
from harness.agent.middleware.skills.middleware import _append_body_to_last_human
from harness.agent.middleware.steering import STEERS_AT, SteeredReport, _steering_message
from harness.agent.transcript.render import render_segment
from harness.agent.transcript.sender import MEMBER_SENDER_KEY
from src.server.handlers.chat.request_prep import inject_inline_reminders
from src.server.models.additional_context import DirectiveContext
from src.server.models.chat_attachment import InlineSource, MissingAttachment, TurnAttachment
from src.server.services.artifacts.comments import render_message
from src.server.services.drive.thread_markdown import (
    ThreadFacts,
    describe_call,
    first_message,
    parse_segment,
    render_thread,
)

from src.server.services.drive.thread_words import QUERY, Message, match_queries
from src.server.utils.directive_context import build_directive_reminder
from src.server.utils.multimodal_context import (
    build_file_reminder,
    build_unsupported_reminder,
    file_note,
    inject_multimodal_context,
    missing_note,
)
from src.server.utils.widget_context import (
    build_widget_context_reminder,
    parse_widget_contexts,
)
from tests.unit.server.services.test_artifact_comment_render import _comment

FACTS = ThreadFacts(workspace="Semis", person="Alice")


def _query(content: str, *files: tuple[str, str], type: str = "initial", **metadata) -> dict:
    """A turn's stored query: what was sent, and its files as (name, kind)."""
    if files:
        metadata["attachments"] = [{"name": name, "type": kind} for name, kind in files]
    return {"content": content, "type": type, "metadata": metadata}


def _match(segments: list[list[dict]], *queries: dict) -> None:
    match_queries(segments, queries)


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
    _match([notice_turn], _query("Wakeup w1 fired: check the open", type="wakeup"))
    _, markdown = render_thread([notice_turn], ThreadFacts(person="Alice"))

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
    _match([events], _query("<alert>AAPL crossed 230</alert>", type=query_type))
    _, markdown = render_thread([events], ThreadFacts(person="Alice"))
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


@pytest.mark.parametrize("sender", [{}, {"sender": "Bob"}])
def test_a_person_quoting_a_wakeups_text_is_the_person_and_the_title_is_theirs(sender):
    wakeup = "Wakeup w1 fired: check the open"
    events = [
        {"type": "user", "text": wakeup},
        {"type": "assistant", "text": "Checked."},
        {"type": "user", "text": wakeup, **sender},
    ]
    _match([events], _query(wakeup, type="wakeup"), _query(wakeup))
    title, markdown = render_thread([events], ThreadFacts(person="Alice"))

    assert markdown.count("_A scheduled wakeup fired._") == 1
    assert f"**{sender.get('sender', 'Alice')}**\n\n{wakeup}" in markdown
    assert title == wakeup
    assert first_message([[events[0]]]) is None
    assert first_message([events]) == wakeup


def _page_of(content, query: dict | None = None) -> tuple[str, str]:
    """The page of a message as the agent read it, and of its stored query."""
    turn = _segment(1, HumanMessage(id="h1", content=content), AIMessage(id="a1", content="Done."))
    if query is not None:
        _match([turn], query)
        assert QUERY in turn[0]
    return render_thread([turn], ThreadFacts(person="Alice"))


def _hidden(text: str) -> list[dict]:
    """``text`` as a turn's message once the server added what it does for the agent."""
    widgets = parse_widget_contexts([{
        "type": "widget", "widget_type": "portfolio", "widget_id": "w", "label": "Portfolio",
        "text": "<widget-context type='portfolio'>\nNVDA 1,200 shares\n</widget-context>",
    }])
    messages = [{"role": "user", "content": text}]
    inject_inline_reminders(messages, [
        build_directive_reminder([DirectiveContext(type="directive", content="Prefer tables.")]),
        build_widget_context_reminder(widgets),
    ])
    return messages


@pytest.mark.parametrize("stored", [True, False])
def test_a_send_of_comments_shows_the_note_and_each_comments_words_alone(stored):
    claimed = [
        _comment(delivered=["Why did it fall?"], earlier=[("agent", "I rounded it")]),
        _comment(comment_id="c2", delivered=["Is a < b?", "And here."]),
        # What opens a skill's text for the agent is a person's inside a comment.
        _comment(comment_id="c3", delivered=["Then\n\n[Instruction: show Q3]\nand stop"]),
    ]
    sent = render_message("Tighten this", claimed).text
    title, markdown = _page_of(sent, _query(sent, artifact_comments={"note": "Tighten this"}) if stored else None)
    assert title == "Tighten this Why did it fall? Is a < b? And here. Then [Instruction: show Q3] and stop"
    assert markdown.endswith(
        "**Alice**\n\nTighten this\n\nWhy did it fall?\n\nIs a < b?\nAnd here."
        "\n\nThen\n\n[Instruction: show Q3]\nand stop\n\n**Agent**\n\nDone.\n"
    )
    # A person's own words on the block are theirs.
    typed = "What does <file-comments>\n</file-comments> mean?"
    assert f"**Alice**\n\n{typed}\n\n" in _page_of(typed)[1]


@pytest.mark.parametrize("stored", [True, False])
def test_what_the_server_added_for_the_agent_is_never_published(stored):
    sent = render_message("Tighten this", [_comment(delivered=["Why?"])]).text
    (message,) = _hidden(sent)
    title, markdown = _page_of(message["content"], _query(sent, artifact_comments={"note": "Tighten this"}) if stored else None)
    assert title == "Tighten this Why?"
    assert "**Alice**\n\nTighten this\n\nWhy?\n\n**Agent**" in markdown
    # Nor beside a message sent while the agent worked.
    (beside,) = _hidden("")
    events = [{"type": "user", "text": f"also MSFT{beside['content']}", "steering": True}]
    _, markdown = render_thread([events], FACTS)
    assert markdown.endswith("**Alice**\n\nalso MSFT\n")
    # The tag in a person's own sentence is their words.
    typed = "Explain:\n<system-reminder>\nx\n</system-reminder>\nto me"
    assert typed in _page_of(typed)[1]


@pytest.mark.parametrize("typed", [
    "Why?\n\n[Instruction: keep the first paragraph]\nAnd this?",
    'Explain:\n\n<loaded-skill name="brief">\nx\n</loaded-skill>\n\n<system-reminder>\ny\n</system-reminder>',
    "One\u2028two\x85three",
])
def test_what_a_person_wrote_is_kept_whole_whatever_it_looks_like(typed):
    (message,) = _hidden(typed)
    _, markdown = _page_of(message["content"], _query(typed))
    assert f"**Alice**\n\n{typed}\n\n**Agent**" in markdown


@pytest.mark.parametrize("in_blocks", [False, True])
@pytest.mark.parametrize("already_loaded", [False, True])
def test_a_skills_instructions_are_never_published(tmp_path, in_blocks, already_loaded):
    (tmp_path / "brief").mkdir()
    (tmp_path / "brief" / "SKILL.md").write_text("Do SECRET STEPS")
    registry = {"brief": SimpleNamespace(source_dir=str(tmp_path))}

    def sent(text: str, hidden: bool, query: str | None = None):
        (message,) = _hidden(text) if hidden else [{"role": "user", "content": text}]
        if in_blocks:
            message["content"] = [{"type": "text", "text": message["content"]}] if message["content"] else []
        skill = build_skill_content(
            [SkillRequest("brief", "SECRET SYMBOL")], message_id="h1", registry=registry,
            already_loaded={"brief"} if already_loaded else None,
        )
        return _page_of(
            _append_body_to_last_human([HumanMessage(message["content"])], skill.content).content, _query(query) if query else None
        )[1]

    for hidden in (False, True):
        assert "**Alice**\n\nWhat moved?\n\n**Agent**" in sent("What moved?", hidden)
        # The agent is not shown the command, which is what the person typed.
        assert "**Alice**\n\n/brief What moved?\n\n**Agent**" in sent("What moved?", hidden, "/brief What moved?")
        assert "**Alice**\n\n/brief\n\n**Agent**" in sent("/brief", hidden, "/brief")
        assert "SECRET" not in sent("", hidden)


def test_a_turn_the_server_posted_is_a_notice_with_context_added_to_it_too():
    (message,) = _hidden("Wakeup w1 fired")
    _, markdown = _page_of(message["content"], _query("Wakeup w1 fired", type="wakeup"))
    assert "Alice" not in markdown and "_A scheduled wakeup fired._\n" in markdown
    # One no query is found for is told by the tag nobody types.
    assert "_A background task reported back._" in _page_of("<system>\nDone\n</system>")[1]


def test_attached_files_are_named_without_where_the_agent_finds_them():
    def file(name, mime, **more):
        return TurnAttachment(name, mime, 1, InlineSource(b"x"), path=f".uploads/{name}", **more)

    pdf = file("deck,\nv2.pdf", "application/pdf", route="native", pages=12)
    sheet = file("data (1).xlsx", "application/vnd.ms-excel", route="file")
    photo = file("a, b.png", "image/png", route="unsupported")
    lost = MissingAttachment(name="gone.csv", kind="file", why="it was deleted")
    (message,) = inject_multimodal_context([{"role": "user", "content": "[file: x] or y?"}], [pdf])
    message["content"] += [
        {"type": "text", "text": build_unsupported_reminder([file_note(photo)])},
        {"type": "text", "text": build_file_reminder([file_note(sheet)])},
        {"type": "text", "text": build_file_reminder([missing_note(lost)])},
        # A card's own text can read like a note about a file.
        {"type": "text", "text": build_file_reminder(["The user attached a file (SECRET shares), but no"])},
    ]
    sent = [(pdf.name, "pdf"), (photo.name, "image"), (sheet.name, "file"), (lost.name, "file")]
    title, markdown = _page_of(message["content"], _query("[file: x] or y?", *sent))
    assert title == "[file: x] or y?"
    assert (
        "**Alice**\n\n[file: x] or y?\n*(file attached: deck, v2.pdf)*\n*(image attached: a, b.png)*\n"
        "*(file attached: data (1).xlsx)*\n*(file attached: gone.csv)*\n\n**Agent**"
    ) in markdown

    # With no query to name them, neither they nor their paths are shown.
    _, unnamed = _page_of(message["content"])
    assert "**Alice**\n\n[file: x] or y?\n\n**Agent**" in unnamed

    placed = "[Attached image: chart.png (saved to .uploads/chart.png)]\n[image]"
    assert "**Alice**\n\n*(image attached: chart.png)*\n\n" in _page_of(placed, _query("", ("chart.png", "image")))[1]


def test_each_message_takes_its_own_query_past_ones_that_opened_no_turn():
    pdf = "[Attached PDF: a.pdf (saved to x)]\n"
    texts = ["Go on", "Never stored", f"{pdf}Go on", "Go on now", f"{pdf}".strip()]
    segments = [[{"type": "user", "text": text}] for text in texts]
    queries = [
        _query("", type="resume_feedback"),
        # Its run never saved a turn.
        _query("Go on", ("lost.csv", "file")),
        _query("Go on"),
        _query("Go on", ("a.pdf", "pdf")),
        _query("Go on now"),
        _query("", type="resume_feedback"),
        _query("", ("a.pdf", "pdf")),
    ]
    _match(segments, *queries)
    found = [event.get(QUERY) for (event,) in segments]
    assert found == [queries[2], None, queries[3], queries[4], queries[6]]


def test_a_send_that_failed_before_it_began_does_not_stand_for_the_next_one():
    # Its query is kept, and says the start of what was sent after it.
    sent = render_message("please", [_comment(delivered=["Why?"], earlier=[("agent", "SECRET reply")])]).text
    turn = _segment(1, HumanMessage(id="h1", content=sent))
    _match([turn], _query("please"), _query(sent, artifact_comments={"note": "please"}))
    title, markdown = render_thread([turn], ThreadFacts(person="Alice"))
    assert title == "please Why?" and "SECRET" not in markdown

    # The command the agent is not shown does not put a later send first.
    twice = [[{"type": "user", "text": "summarize this"}], [{"type": "user", "text": "summarize this"}]]
    _match(twice, _query("summarize this"), _query("/pdf summarize this"))
    assert [e[QUERY]["content"] for (e,) in twice] == ["summarize this", "/pdf summarize this"]

    # Nor does one that failed stand in for the words sent again without it,
    # unlike one whose skill came with them.
    skill = {"additional_context": [{"type": "skills", "name": "pdf"}]}
    again = [[{"type": "user", "text": "summarize this"}]]
    _match(again, _query("/pdf summarize this", **skill), _query("summarize this"))
    assert again[0][0][QUERY]["content"] == "summarize this"
    skilled = "summarize this\n\n[Instruction: SECRET]"
    both = [[{"type": "user", "text": skilled}], [{"type": "user", "text": "summarize this"}]]
    _match(both, _query("/pdf summarize this", **skill), _query("summarize this"))
    assert [e[QUERY]["content"] for (e,) in both] == ["/pdf summarize this", "summarize this"]
    # A skill picked for the first is no sign of the second's command.
    both = [[{"type": "user", "text": skilled}], [{"type": "user", "text": skilled}]]
    _match(both, _query("summarize this", **skill), _query("/pdf summarize this", **skill))
    assert [e[QUERY]["content"] for (e,) in both] == ["summarize this", "/pdf summarize this"]
    # Words that failed and were sent again with a file are the send it names.
    note = "\n\n<system-reminder>\nThe user attached a file (q3.csv, text/csv).\n</system-reminder>"
    filed = [[{"type": "user", "text": f"read it{note}"}]]
    _match(filed, _query("read it"), _query("read it", ("q3.csv", "file")))
    assert Message.of(filed[0][0]).markdown == "read it\n*(file attached: q3.csv)*"

    # Words that name a file sent none by it, as when it was forgotten.
    forgot = [[{"type": "user", "text": "Read q3.csv"}], [{"type": "user", "text": f"Read q3.csv{note}"}]]
    _match(forgot, _query("Read q3.csv"), _query("Read q3.csv", ("q3.csv", "file")))
    assert [Message.of(e).files for (e,) in forgot] == [(), ("*(file attached: q3.csv)*",)]

    # A skill already loaded leaves no sign: the same words sent later do not
    # take the message, nor what was sent between the two.
    between = [[{"type": "user", "text": t}] for t in ("summarize this", "and the risks", "summarize this")]
    _match(between, _query("/pdf summarize this", **skill), _query("and the risks"), _query("summarize this"))
    assert [e[QUERY]["content"] for (e,) in between] == ["/pdf summarize this", "and the risks", "summarize this"]
    # A file whose name holds another's is not both.
    pair = [f"[Attached PDF: {n} (saved to x)]\n" for n in ("report.pdf (1)", "report.pdf")]
    more = [[{"type": "user", "text": f"{pair[0]}read it"}], [{"type": "user", "text": f"{''.join(pair)}read it"}]]
    _match(more, _query("read it", ("report.pdf (1)", "pdf")), _query("read it", ("report.pdf (1)", "pdf"), ("report.pdf", "pdf")))
    assert [len(Message.of(e).files) for (e,) in more] == [1, 2]
    # A person's words that failed do not pass for a notice that says the same.
    alike = [[{"type": "user", "text": "AAPL crossed 230"}]]
    _match(alike, _query("AAPL crossed 230"), _query("AAPL crossed 230", type="wakeup"))
    assert alike[0][0][QUERY]["type"] == "wakeup"

    # A notice stays one where the message before it took a later query.
    alert = "<alert>AAPL crossed 230 SECRET</alert>"
    passed = [[{"type": "user", "text": t}] for t in ("summarize this", alert)]
    _match(passed, _query("/pdf summarize this", **skill), _query(alert, type="wakeup"), _query("summarize this"))
    assert "SECRET" not in render_thread(passed, FACTS)[1]

    # A file is told by its whole name, not by how it starts.
    names = "report.pdf", "report.pdf (1)"
    sent = [[{"type": "user", "text": f"[Attached PDF: {names[1]} (saved to x)]\nread it"}]]
    _match(sent, *(_query("read it", (n, "pdf")) for n in names))
    assert sent[0][0][QUERY]["metadata"]["attachments"][0]["name"] == names[1]

    # A wakeup that failed is not the member who quotes it, nor a failed send a report.
    wakeup = [{"type": "user", "text": "Wakeup w1 fired", "sender": "Bob"}]
    _match([wakeup], _query("Wakeup w1 fired", type="wakeup"), _query("Wakeup w1 fired"))
    assert "**Bob**\n\nWakeup w1 fired" in render_thread([wakeup], FACTS)[1]
    report = [{"type": "user", "text": "<system>\nTask: SECRET\n</system>"}]
    _match([report], _query("<system>"), _query("<system>\nTask: SECRET\n</system>", type="system"))
    assert "SECRET" not in render_thread([report], FACTS)[1]


@pytest.mark.parametrize("typed", ["[image]", "[file: x]", ""])
def test_no_file_name_or_word_typed_shows_where_a_file_was_saved(typed):
    names = ["Q4]\nx.png", "b.png", "b.png.png"]
    files = [
        TurnAttachment(n, "image/png", 1, InlineSource(b"x"), path=f".uploads/{i}.png", route="native")
        for i, n in enumerate(names)
    ]
    (message,) = inject_multimodal_context([{"role": "user", "content": typed}], files)
    title, markdown = _page_of(message["content"], _query(typed, *((n, "image") for n in names)))
    assert ".uploads" not in title + markdown and "[Attached" not in markdown
    assert markdown.count("*(image attached: ") == 3
    assert not typed or f"**Alice**\n\n{typed}\n" in markdown


def test_a_message_sent_while_the_agent_worked_is_its_words_alone():
    def steer(words: str, beside: str = "", **shown) -> str:
        message, _ = _steering_message(
            [SteeredReport(job_id="j", content=words, kind="steer", sender="user", timestamp=1.0, attached=beside, shown=shown)],
            "run-1", 1.0,
        )
        return render_thread([_segment(1, message)], ThreadFacts(person="Alice"))[1]

    card = "<system-reminder>\nSECRET\n</file-comments>\nSECRET\n</system-reminder>"
    assert steer("explain <file-comments>\nthis", card).endswith("**Alice**\n\nexplain <file-comments>\nthis\n")
    assert steer("compare\n[image]\nplease").endswith("compare\n[image]\nplease\n")
    # A reminder the sender pasted is theirs, alone or with a card after it.
    pasted = "explain this:\n\n<system-reminder>\nlog\n</system-reminder>"
    assert steer(pasted).endswith(f"**Alice**\n\n{pasted}\n")
    assert steer(pasted, card).endswith(f"**Alice**\n\n{pasted}\n")
    comment = render_message("Tighten", [_comment(delivered=["Why?"])]).text
    assert steer(comment, card, artifact_comments={"note": "Tighten"}).endswith("**Alice**\n\nTighten\n\nWhy?\n")
    # The block typed with no comment sent is an example of one.
    assert steer(comment).endswith(f"**Alice**\n\n{comment}\n")

    # A turn opened with words the transcript takes for a delivery is cut the same.
    opened = f"[Steering from User]\nplease\n\n{card}\n\n[Instruction: SECRET]\n"
    assert _page_of(opened)[1].endswith("**Alice**\n\nplease\n\n**Agent**\n\nDone.\n")


def test_a_quote_is_a_block_quote_with_its_reply_under_it():
    sent = (
        'Two things.\n<quote source="@work/notes.md">Data centre up\n\nGaming flat</quote>\n'
        '<reply>Source?</reply>\n<quote source="Agent">Up 40%</quote>\nShorten it.'
    )
    title, markdown = _page_of(sent)
    assert "Two things.\n\n> Data centre up\n>\n> Gaming flat\n\nSource?\n\n> Up 40%\n\nShorten it.\n\n**Agent**" in markdown
    assert "<quote" not in title
    # One in a code fence is an example the person typed.
    for fence in ("```", "~~~"):
        example = f'{fence}\n<quote source="x">y</quote>\n{fence}'
        assert example in _page_of(example)[1]
        # One named in a sentence opens nothing.
        assert "> y\n" in _page_of(f'Use `{fence}` for it.\n<quote source="x">y</quote>')[1]
    # A fence ends at its own kind, as long, and what it holds is neither a
    # chip nor the end of what is read.
    nested = '````\n```\n<quote source="x">y</quote>\n~~~\n<details>\n<summary>@a</summary>\n\n````'
    assert _page_of(f'{nested}\n<quote source="x">z</quote>')[1].count(f"{nested}\n\n> z\n") == 1
    # What is typed around one keeps its indentation.
    assert "> y\n\n    print(1)\n" in _page_of('<quote source="x">y</quote>\n\n    print(1)')[1]
