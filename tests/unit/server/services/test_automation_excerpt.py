"""The one-line excerpt an automation card leads with, and what a completed
run said: its answer, and the result it sent."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

from src.server.services.automation_excerpt import (
    _HEAD_CHARS,
    EXCERPT_RAW_CHARS,
    RunAnswer,
    plain_excerpt,
    read_run_answer,
)


@pytest.mark.parametrize(
    "answer, excerpt",
    [
        ("## Summary\n\nStocks **rose** today.", "Summary Stocks rose today."),
        ("Intro:\n\n- one\n- two\n\n> quoted", "Intro: one two quoted"),
        ("| a | b |\n|---|:---:|\n| 1 | 2 |", "a b 1 2"),
        ("See [the filing](https://example.com) now.", "See the filing now."),
        ("Before\n```python\nprint(1)\n```\nAfter", "Before After"),
        # Escaped markup is stripped like markup, never revived by the unescape.
        ("Text &lt;b&gt;bold&lt;/b&gt; &amp; more", "Text bold & more"),
        # Markup is recognised within a line only.
        ("Total\n-\nNext", "Total - Next"),
        # Only a table's pipes are markup, and a table ends at a blank
        # line, a list item or a heading.
        ("A|OK|851\nB|LATE|12", "A|OK|851 B|LATE|12"),
        ("a | b\n---\ntext", "a | b text"),
        ("| a | b |\n|--|--|\n| 1 | 2 |\n\nA|OK|851", "a b 1 2 A|OK|851"),
        ("a|b\n-|-\n1|2\n- A|OK", "a b 1 2 A|OK"),
        ("a|b\n-|-\n1|2\n# A|OK", "a b 1 2 A|OK"),
        ("a|b\r\n-|-\r\n1|2\r\n", "a b 1 2"),
        # A cell's own characters are neither markup nor a border.
        ("| # | x |\n|---|---|\n| - | p\\|q |", "# x - p|q"),
        ("> | a | b |\n> |---|---|\n> | 1 | 2 |", "a b 1 2"),
    ],
)
def test_markup_flattens_to_prose(answer, excerpt):
    assert plain_excerpt(answer) == excerpt


def test_a_long_answer_is_cut_at_a_word():
    excerpt = plain_excerpt("word " * 400)
    assert excerpt.endswith("…")
    assert len(excerpt) <= 321
    assert not excerpt[:-1].endswith(" ")


# ─── What a completed run said ────────────────────────────────────────

_READER = "src.server.services.history.reader.CheckpointHistoryReader.get_instance"


@pytest.mark.parametrize("cut", range(0, 45, 4))
def test_a_table_across_the_cut_still_loses_its_borders(cut):
    """Regression: the head can end before the dashes that tell a table from
    text, once links have used it up."""
    table = "| Name | Price |\n| --- | --- |\n| A | 1 |\n"
    link = "[a](https://example.com/y) "
    before = _HEAD_CHARS - cut - 1
    answer = (link * (before // len(link))).ljust(before) + "\n" + table + "\nMore. " * 100

    excerpt = plain_excerpt(answer)

    assert "Name Price" in excerpt
    assert "|" not in excerpt


@pytest.mark.parametrize("start", ["A|OK|851 ", "|A|OK|851 "])
def test_a_cut_answer_in_one_paragraph_keeps_its_pipes(start):
    assert plain_excerpt(start + "word " * 300).startswith(start + "word")


def test_an_answer_read_one_past_the_most_still_reads_as_cut():
    assert plain_excerpt((" " * 200 + "word\n" + " " * 2000)[: EXCERPT_RAW_CHARS + 1]) == "word…"



def _send(call_id, text="", files=None, target=None):
    args = {
        "text": text,
        **({"files": files} if files else {}),
        **({"target": target} if target else {}),
    }
    return AIMessage(
        content="",
        tool_calls=[{"name": "send_message", "args": args, "id": call_id, "type": "tool_call"}],
    )


def _result(call_id, status, *, artifact=True, error=False):
    return ToolMessage(
        content=f"status: {status}\nto: slack:T/C",
        tool_call_id=call_id,
        artifact={"type": "message_delivery", "status": status} if artifact else None,
        status="error" if error else "success",
    )


async def _read(*messages, run_id="run-1"):
    turn = SimpleNamespace(run_id=run_id, messages=[HumanMessage("Brief me"), *messages])
    reader = SimpleNamespace(
        aget_run_turn=AsyncMock(
            side_effect=lambda _thread, run: turn if run == turn.run_id else None
        )
    )
    with patch(_READER, return_value=reader):
        return await read_run_answer("thread-1", "run-1")


@pytest.mark.asyncio
async def test_a_sign_off_after_a_send_leaves_the_send_as_what_it_sent():
    answer = await _read(
        _send("c1", "**Markets** rose."),
        _result("c1", "sent"),
        AIMessage("Sent the brief to #demo."),
    )

    assert answer == RunAnswer(text="Sent the brief to #demo.", sent="**Markets** rose.")


@pytest.mark.asyncio
async def test_an_answer_shows_its_images_as_their_captures():
    """Regression: the saved text keeps sandbox paths, which a chat cannot
    show, so the answer it is handed points at each capture."""
    answer = await _read(AIMessage(
        "Markets rose.\n\n![chart](charts/spx.png)",
        response_metadata={"captured_images": {"charts/spx.png": "https://cdn/spx.png"}},
    ))

    assert answer.text == "Markets rose.\n\n![chart](https://cdn/spx.png)"


def _posted(call_id):
    return ToolMessage(
        content="status: sent\nto: this conversation",
        tool_call_id=call_id,
        artifact={"type": "conversation_message"},
    )


@pytest.mark.asyncio
async def test_a_run_in_a_bots_conversation_answers_with_what_it_posted():
    """The chat shows the posted messages as the reply and hides the closing
    prose, so the answer is the messages, by the rule search reads
    (``committed.posted_messages``)."""
    answer = await _read(
        _send("c1", "On it."),
        _posted("c1"),
        _send("c2", "Revenue rose 12%."),
        _posted("c2"),
        AIMessage("Sent."),
    )

    assert answer.text == "On it.\n\nRevenue rose 12%."
    # The chats its agent did not reach are owed the whole reply, not the
    # last message of it.
    assert answer.sent is None


@pytest.mark.asyncio
async def test_a_send_to_a_chat_with_a_posted_messages_words_is_still_the_result():
    """Regression: the run ended on a send to a chat app, so the chats it
    didn't reach are owed that send, though its words match a post here.
    The send is told apart by its call, not its text."""
    answer = await _read(
        _send("c1", "On it."),
        _posted("c1"),
        _send("c2", "Revenue rose 12%."),
        _posted("c2"),
        _send("c3", "Revenue rose 12%.", target="slack:T/C"),
        _result("c3", "sent"),
        AIMessage("Sent."),
    )

    assert answer == RunAnswer(text="On it.\n\nRevenue rose 12%.", sent="Revenue rose 12%.")


@pytest.mark.asyncio
async def test_a_refused_post_here_after_posts_is_no_result():
    """Regression: the run posted, then ended on a send here the tool
    refused (it carried a file). The refused draft reached no one and no
    chat is owed it: the chats are owed what it posted."""
    answer = await _read(
        _send("c1", "On it."),
        _posted("c1"),
        _send("c2", "Revenue rose 12%."),
        _posted("c2"),
        _send("c3", "Here is the sheet.", files=["results/q3.xlsx"]),
        _result("c3", "failed", artifact=False),
        AIMessage("Sent."),
    )

    assert answer == RunAnswer(text="On it.\n\nRevenue rose 12%.", sent=None)


@pytest.mark.asyncio
async def test_a_refused_post_here_leaves_an_earlier_send_to_a_chat_the_result():
    answer = await _read(
        _send("c1", "On it."),
        _posted("c1"),
        _send("c2", "Revenue rose 12%.", target="slack:T/C"),
        _result("c2", "failed"),
        _send("c3", "Here is the sheet.", files=["results/q3.xlsx"]),
        _result("c3", "failed", artifact=False),
    )

    assert answer.sent == "Revenue rose 12%."


@pytest.mark.asyncio
async def test_a_run_that_sent_nothing_has_only_its_answer():
    answer = await _read(AIMessage("Markets rose."))

    assert answer == RunAnswer(text="Markets rose.", sent=None)


def _work(call_id, name="web_search"):
    return [
        AIMessage(
            content="",
            tool_calls=[{"name": name, "args": {}, "id": call_id, "type": "tool_call"}],
        ),
        ToolMessage(content="results", tool_call_id=call_id),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "missed",
    [
        _result("c2", "failed"),
        _result("c2", "unknown"),
        # The tool raised: nothing went out, whatever the text says.
        _result("c2", "sent", error=True),
    ],
    ids=["failed", "unknown", "raised"],
)
async def test_a_result_send_that_did_not_go_out_is_still_the_result(missed):
    """An update that went out earlier is not the result: the chats the
    result didn't reach are owed what the agent wrote for them."""
    answer = await _read(
        _send("c1", "Starting on the brief."),
        _result("c1", "sent"),
        *_work("w1"),
        _send("c2", "The brief."),
        missed,
        AIMessage("I couldn't send the brief."),
    )

    assert answer.sent == "The brief."


@pytest.mark.asyncio
async def test_a_send_followed_by_more_work_was_an_update():
    answer = await _read(
        _send("c1", "Starting on the brief."),
        _result("c1", "sent"),
        *_work("w1"),
        AIMessage("Markets rose."),
    )

    assert answer == RunAnswer(text="Markets rose.", sent=None)


def _lookup(call_id, command):
    call = {"name": "Bash", "args": {"command": command}, "id": call_id, "type": "tool_call"}
    return [
        AIMessage(content="", tool_calls=[call]),
        ToolMessage(content="...", tool_call_id=call_id),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("command, expected", [
    ("qbx message targets --json", "The brief."),
    ("qbx message targets && date", None),
    ("qbx-extra message targets", None),
])
async def test_rollback_recognizes_only_the_recorded_lookup(command, expected):
    lookup, result = _lookup("l1", command)
    lookup.response_metadata["cli_program_by_call"] = {"l1": "qbx"}
    answer = await _read(
        _send("c1", "The brief."), _result("c1", "failed"), lookup, result, AIMessage("Done.")
    )
    assert answer.sent == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "lookup",
    [
        _lookup("l1", "la message targets"),
        _lookup("l1", "  la  message targets --json \n"),
        # The program's other name, and the same read with its errors.
        _lookup("l1", "langalpha message targets"),
        _lookup("l1", "la message targets 2>&1"),
        _lookup("l1", "langalpha message targets --json 2>&1"),
        # The tool the command replaced, which older runs still hold.
        _work("l1", name="list_message_targets"),
    ],
)
async def test_a_lookup_after_the_send_leaves_it_the_result(lookup):
    answer = await _read(
        _send("c1", "The brief."),
        _result("c1", "failed"),
        *lookup,
        AIMessage("I couldn't send the brief."),
    )

    assert answer.sent == "The brief."


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "command",
    [
        "la message targets && python report.py",
        "la message targets > out.txt",
        "la message targets 2>&1 | tee out.txt",
        "ala message targets",
        "la message\ntargets",
        "la groups list",
    ],
)
async def test_a_command_that_does_more_than_look_up_is_work(command):
    answer = await _read(
        _send("c1", "Starting on the brief."),
        _result("c1", "sent"),
        *_lookup("w1", command),
        AIMessage("Markets rose."),
    )

    assert answer == RunAnswer(text="Markets rose.", sent=None)


@pytest.mark.asyncio
async def test_a_send_of_files_alone_is_passed_over():
    answer = await _read(
        _send("c1", "The brief."),
        _result("c1", "sent"),
        _send("c2", "  ", files=["results/brief.xlsx"]),
        _result("c2", "sent"),
    )

    assert answer.sent == "The brief."


@pytest.mark.asyncio
async def test_a_partial_send_went_out_and_a_result_without_its_artifact_reads_its_text():
    """On partial the text went and some files didn't; with no delivery
    artifact the status is the first line the model read."""
    answer = await _read(_send("c1", "The brief."), _result("c1", "partial", artifact=False))

    assert answer.sent == "The brief."


@pytest.mark.asyncio
async def test_another_runs_turn_says_nothing():
    answer = await _read(
        _send("c1", "The brief."), _result("c1", "sent"), AIMessage("Done."), run_id="run-2"
    )

    assert answer == RunAnswer()


@pytest.mark.asyncio
async def test_a_failed_read_raises_for_the_settle_to_judge():
    """Never an empty answer: a held run's settle would hand the chats its
    agent didn't reach nothing, and the service ends a run once."""
    reader = SimpleNamespace(aget_run_turn=AsyncMock(side_effect=RuntimeError("db")))
    with patch(_READER, return_value=reader), pytest.raises(RuntimeError, match="db"):
        await read_run_answer("thread-1", "run-1")


@pytest.mark.asyncio
async def test_a_turn_the_thread_took_since_does_not_hide_the_runs_answer():
    """The settle can run after a follow-up turn started on the thread: the
    run's own turn is still the one read."""
    from langgraph.checkpoint.memory import InMemorySaver
    from langgraph.graph import START, StateGraph

    from harness.agent.state import DeltaAgentState
    from src.server.services.history.reader import CheckpointHistoryReader

    def agent(state):
        asked = [m for m in state["messages"] if isinstance(m, HumanMessage)][-1]
        return {"messages": [AIMessage(f"Answer to {asked.content}", id=f"ai-{asked.id}")]}

    saver = InMemorySaver()
    graph = (
        StateGraph(DeltaAgentState)
        .add_node("agent", agent)
        .add_edge(START, "agent")
        .compile(checkpointer=saver)
    )
    for run, question in (("run-1", "Brief me"), ("run-2", "And bonds?")):
        await graph.ainvoke(
            {"messages": [HumanMessage(question, id=run)]},
            {"configurable": {"thread_id": "thread-1"}, "metadata": {"run_id": run}},
        )

    with patch(_READER, return_value=CheckpointHistoryReader(saver)):
        answer = await read_run_answer("thread-1", "run-1")

    assert answer == RunAnswer(text="Answer to Brief me", sent=None)


async def _two_runs(monkeypatch):
    from langgraph.checkpoint.memory import InMemorySaver
    from langgraph.graph import START, StateGraph

    from harness.agent.state import DeltaAgentState
    from src.server.services.history.reader import CheckpointHistoryReader

    saver = InMemorySaver()
    graph = (
        StateGraph(DeltaAgentState)
        .add_node(
            "agent",
            lambda s: {"messages": [AIMessage(f"**Answer** {len(s['messages'])}")]},
        )
        .add_edge(START, "agent")
        .compile(checkpointer=saver)
    )
    for n in range(2):
        await graph.ainvoke(
            {"messages": [HumanMessage(f"q{n}")]},
            {"configurable": {"thread_id": "t"}, "metadata": {"run_id": f"run-{n}"}},
        )
    monkeypatch.setattr(
        CheckpointHistoryReader, "get_instance", lambda: CheckpointHistoryReader(saver)
    )


@pytest.mark.asyncio
async def test_the_newest_run_reads_its_answer(monkeypatch):
    await _two_runs(monkeypatch)
    assert await read_run_answer("t", "run-1") == RunAnswer(text="**Answer** 3")


@pytest.mark.asyncio
async def test_a_run_a_newer_turn_followed_still_reads_its_own(monkeypatch):
    await _two_runs(monkeypatch)
    assert await read_run_answer("t", "run-0") == RunAnswer(text="**Answer** 1")


@pytest.mark.asyncio
async def test_a_run_with_no_turn_has_no_answer(monkeypatch):
    await _two_runs(monkeypatch)
    assert await read_run_answer("t", "run-9") == RunAnswer()


@pytest.mark.asyncio
async def test_a_send_the_reply_was_cut_off_in_is_never_the_result():
    """Its text is the half that was written, and the agent answered instead."""
    cut = _send("c1", "Partial")
    cut.response_metadata = {"normalized_finish_reason": "length"}
    turn = SimpleNamespace(messages=[
        HumanMessage("go"), cut, _result("c1", "refused", artifact=False, error=True), AIMessage("The whole answer."),
    ])
    with patch(_READER, return_value=SimpleNamespace(aget_run_turn=AsyncMock(return_value=turn))):
        assert await read_run_answer("t", "r") == RunAnswer(text="The whole answer.", sent=None)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "last, reason, note, words",
    [
        ("Revenue was $1", "length", "[This reply was cut off", "Revenue was $1"),
        # The words are an update from before the reply the model declined.
        ("", "refusal", "[The model declined", "Checking the data."),
    ],
)
async def test_a_run_whose_last_reply_stopped_short_says_so(last, reason, note, words):
    answer = await _read(
        AIMessage("Checking the data."),
        AIMessage(last, response_metadata={"normalized_finish_reason": reason}),
    )

    assert answer.text.startswith(note) and answer.text.endswith(words)


@pytest.mark.asyncio
async def test_an_answer_claude_code_went_on_from_is_delivered_whole():
    ids = {"claude_message_id": "m"}
    cut = AIMessage("Revenue was", response_metadata={"normalized_finish_reason": "length", **ids})

    assert (await _read(cut, AIMessage("$1bn.", response_metadata=ids))).text == "Revenue was\n\n$1bn."
    # Asked to go on, Claude wrote nothing.
    assert (await _read(cut, AIMessage("", response_metadata=ids))).text.startswith("[This reply was cut off")
