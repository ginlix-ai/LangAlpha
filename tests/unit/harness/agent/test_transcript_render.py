"""An incremental render leaves the files a full render would.

A turn end renders only the segments whose shape changed since the stored
manifest and carries the rest over, so what it carries has to be what a full
render would have written, byte for byte: the mount keys its cache on the
digest. A rewritten turn (a regenerate, a truncation) renders again with
every turn after it.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage

from harness.agent.middleware.large_result_eviction import TOO_LARGE_TOOL_MSG
from harness.agent.middleware.runtime_context.durable import (
    DurableUpdate,
    build_update_message,
)
from harness.agent.middleware.runtime_context.turn import TURN_ROW_KIND
from harness.agent.transcript import Window, build_directory, load_manifest
from harness.agent.transcript.render import message_turns
from src.llms.model_identity import CATALOG_MODEL_KEY


def _turn(n: int) -> list:
    call = f"call-{n}"
    return [
        HumanMessage(content=f"question {n}", id=f"h-{n}"),
        AIMessage(
            content="",
            id=f"a-{n}",
            tool_calls=[{"id": call, "name": "execute_code", "args": {"code": "1"}}],
        ),
        ToolMessage(content=f"result {n}", tool_call_id=call, id=f"t-{n}"),
        AIMessage(content="done", id=f"r-{n}"),
    ]


def _thread(turns: int) -> list:
    return [message for n in range(1, turns + 1) for message in _turn(n)]


def test_a_turn_end_renders_only_the_turn_that_grew():
    before = build_directory(_thread(3), window=Window())
    steering = HumanMessage(
        content="steer", id="h-3b", additional_kwargs={"lc_source": "steering"}
    )
    grown = [*_thread(3), steering]

    after = build_directory(grown, previous=load_manifest(before.manifest), window=Window())

    assert set(after.rendered) == {"turn-0003.jsonl"}
    full = build_directory(grown, window=Window())
    assert after.manifest == full.manifest
    assert after.files == full.files


def test_a_new_turn_renders_alone():
    before = build_directory(_thread(3), window=Window())
    after = build_directory(_thread(4), previous=load_manifest(before.manifest), window=Window())
    assert set(after.rendered) == {"turn-0004.jsonl"}
    assert after.files == build_directory(_thread(4), window=Window()).files


def test_a_rewritten_turn_renders_again_with_every_turn_after_it():
    before = build_directory(_thread(4), window=Window())
    rewritten = _thread(4)
    rewritten[7] = AIMessage(content="regenerated", id="r-2-new")

    after = build_directory(rewritten, previous=load_manifest(before.manifest), window=Window())

    assert set(after.rendered) == {"turn-0002.jsonl", "turn-0003.jsonl", "turn-0004.jsonl"}
    assert after.files == build_directory(rewritten, window=Window()).files


def test_a_message_replaced_under_its_id_with_same_length_text_renders_again():
    before = build_directory(_thread(3), window=Window())
    edited = _thread(3)
    # "question 2" -> "question 9": the reducer replaces by id, the length holds.
    edited[4] = HumanMessage(content="question 9", id="h-2")

    after = build_directory(edited, previous=load_manifest(before.manifest), window=Window())

    assert set(after.rendered) == {"turn-0002.jsonl", "turn-0003.jsonl"}
    assert b"question 9" in after.rendered["turn-0002.jsonl"]
    assert after.files == build_directory(edited, window=Window()).files


def test_a_reply_that_stopped_short_reads_so_and_renders_again():
    whole = [HumanMessage("Revenue?", id="u"), AIMessage("It was $1", id="a")]
    before = build_directory(whole, window=Window())
    cut = AIMessage("It was $1", id="a", response_metadata={"normalized_finish_reason": "length"})

    after = build_directory([whole[0], cut], previous=load_manifest(before.manifest), window=Window())

    assert b"cut off at the model's output limit" in after.rendered["turn-0001.jsonl"]


@pytest.mark.parametrize(
    "text, marks, short",
    [
        ("$1bn.", {"claude_message_id": "m2"}, False),
        # Asked to go on, Claude wrote nothing.
        ("", {"claude_message_id": "m2"}, True),
        # A chat request supplied it.
        ("$1bn.", {}, True),
    ],
)
def test_a_cut_reply_is_called_short_unless_claude_code_went_on_from_it(text, marks, short):
    cut = AIMessage("It was", id="a", response_metadata={"normalized_finish_reason": "length", "claude_message_id": "m1"})
    asked = [HumanMessage("Revenue?", id="u"), cut]
    before = build_directory(asked, window=Window())

    after = build_directory([*asked, AIMessage(text, id="b", response_metadata=marks)], previous=load_manifest(before.manifest), window=Window())

    assert b"cut off" in before.rendered["turn-0001.jsonl"]
    assert (b"cut off" in {**before.rendered, **after.rendered}["turn-0001.jsonl"]) is short


def test_a_hidden_close_out_cut_off_adds_no_line_to_a_whole_answer():
    call = {"name": "UpdatePlan", "args": {"done": [1]}, "id": "p1"}
    close_out = AIMessage(
        "", id="c", tool_calls=[call], additional_kwargs={"plan_close_out": True},
        response_metadata={"normalized_finish_reason": "length"},
    )
    built = build_directory([HumanMessage("Revenue?", id="u"), AIMessage("It was $1bn.", id="a"), close_out], window=Window())

    assert b"cut off" not in built.rendered["turn-0001.jsonl"]


def test_a_tool_call_whose_args_changed_renders_again():
    before = build_directory(_thread(2), window=Window())
    edited = _thread(2)
    edited[1] = AIMessage(
        content="",
        id="a-1",
        tool_calls=[{"id": "call-1", "name": "execute_code", "args": {"code": "2"}}],
    )

    after = build_directory(edited, previous=load_manifest(before.manifest), window=Window())

    assert set(after.rendered) == {"turn-0001.jsonl", "turn-0002.jsonl"}
    assert b'"code": "2"' in after.rendered["turn-0001.jsonl"]
    assert after.files == build_directory(edited, window=Window()).files


def test_a_manifest_of_another_schema_renders_everything():
    before = load_manifest(build_directory(_thread(2), window=Window()).manifest)
    before["schema"] = 1
    after = build_directory(_thread(2), previous=before, window=Window())
    assert set(after.rendered) == {"turn-0001.jsonl", "turn-0002.jsonl"}


def test_a_message_ahead_of_the_first_user_message_stays_with_the_first_turn():
    """The chat API takes a client's ``system`` message ahead of the first
    user message. Given a turn of its own, it would leave an empty first file
    and number every real turn one too high, the compaction pointer's too."""
    thread = [SystemMessage(content="Answer tersely.", id="s-0"), *_thread(2)]

    directory = build_directory(thread, window=Window())

    assert set(directory.files) == {"turn-0001.jsonl", "turn-0002.jsonl"}
    first = json.loads(directory.rendered["turn-0001.jsonl"].splitlines()[0])
    assert (first["type"], first["text"]) == ("user", "question 1")
    turns = message_turns(thread, base=0)
    assert (turns["s-0"], turns["h-1"], turns["h-2"]) == (1, 1, 2)


def test_a_lone_surrogate_renders_as_the_checkpoint_stores_it():
    """Compaction renders the messages in hand, before the checkpoint
    serializer has replaced a lone surrogate a tool returned."""
    thread = _thread(2)
    thread[2] = ToolMessage(content="bad \ud800 byte", tool_call_id="call-1", id="t-1")

    before = build_directory(thread[:4], window=Window())
    after = build_directory(thread, previous=load_manifest(before.manifest), window=Window())

    assert b"bad ? byte" in before.rendered["turn-0001.jsonl"]
    assert set(after.rendered) == {"turn-0002.jsonl"}
    full = build_directory(thread, window=Window())
    assert after.manifest == full.manifest
    assert after.files == full.files


def test_the_turn_row_and_the_eviction_pointer_read_as_their_producers_write_them():
    opened = datetime(2026, 9, 26, 12, 0, tzinfo=UTC)
    row = build_update_message(
        DurableUpdate(kind=TURN_ROW_KIND, schema_version=1, text="turn", created_at=opened)
    )
    row.id = "row-1"
    path = "/home/workspace/.agents/threads/11111111/large_tool_results/call-1.txt"
    pointer = TOO_LARGE_TOOL_MSG.format(
        tool_call_id="call-1", file_path=path, content_sample="1\tx"
    )
    messages = [
        HumanMessage(content="question", id="h-1"),
        row,
        AIMessage(
            content="",
            id="a-1",
            tool_calls=[{"id": "call-1", "name": "Bash", "args": {"command": "ls"}}],
        ),
        ToolMessage(content=pointer, tool_call_id="call-1", id="t-1"),
    ]

    data = build_directory(messages, window=Window()).rendered["turn-0001.jsonl"]
    events = [json.loads(line) for line in data.splitlines()]

    assert events[0]["type"] == "user"
    assert events[0]["at"] == opened.isoformat()
    [result] = [event for event in events if event["type"] == "tool_result"]
    assert result["evicted"] == path


def _on(model: str, message: AIMessage) -> AIMessage:
    message.response_metadata = {CATALOG_MODEL_KEY: model}
    return message


def test_the_first_line_names_the_model_and_a_line_names_it_again_where_it_changes():
    messages = [
        HumanMessage(content="question", id="h-1"),
        _on("m-a", AIMessage(
            content="",
            id="a-1",
            tool_calls=[{"id": "call-1", "name": "Bash", "args": {"command": "ls"}}],
        )),
        ToolMessage(content="out", tool_call_id="call-1", id="t-1"),
        _on("m-a", AIMessage(content="still a", id="a-2")),
        # A fallback took over.
        _on("m-b", AIMessage(content="now b", id="a-3")),
    ]

    directory = build_directory(messages, window=Window())
    events = [json.loads(line) for line in directory.rendered["turn-0001.jsonl"].splitlines()]

    assert [event.get("model") for event in events] == ["m-a", None, None, None, "m-b"]
    [entry] = load_manifest(directory.manifest)["segments"]
    assert entry["model"] == "m-a"


def test_a_turn_rendered_before_the_stamp_keeps_its_shape():
    """An unstamped turn renders as it did before models were recorded, so a
    stored copy from then is reused rather than rendered again; a stamp
    changes the shape."""
    before = load_manifest(build_directory(_thread(2), window=Window()).manifest)
    for entry in before["segments"]:
        assert entry.pop("model") is None
    assert b'"model"' not in b"".join(build_directory(_thread(2), window=Window()).rendered.values())

    again = build_directory(_thread(2), previous=before, window=Window())
    assert again.rendered == {}

    stamped = _thread(2)
    _on("m-a", stamped[7])
    after = build_directory(stamped, previous=before, window=Window())
    assert set(after.rendered) == {"turn-0002.jsonl"}


def test_an_answer_that_writes_no_line_names_no_model():
    """A stamped answer with nothing to show takes no line, so the answer
    that writes one is named once, on the first line."""
    messages = [
        HumanMessage(content="question", id="h-1"),
        _on("m-a", AIMessage(content="", id="a-1")),
        _on("m-b", AIMessage(content="from b", id="a-2")),
    ]

    directory = build_directory(messages, window=Window())
    events = [json.loads(line) for line in directory.rendered["turn-0001.jsonl"].splitlines()]

    assert [event.get("model") for event in events] == ["m-b", None]
    [entry] = load_manifest(directory.manifest)["segments"]
    assert entry["model"] == "m-b"


def test_a_steered_report_is_marked_apart_from_the_steers_beside_it():
    from harness.agent.middleware.steering import STEERS_AT
    from harness.agent.transcript.render import render_segment

    report, steer = "<system>\nBackground subagent a1 finished.\n</system>", "also check AMD"
    message = HumanMessage(
        content=f"{report}\n\n{steer}",
        id="steering-1",
        additional_kwargs={
            "lc_source": "steering",
            "steering_delivered": {"messages": [{"content": steer}]},
            STEERS_AT: len(report) + 2,
        },
    )
    lines = [json.loads(line) for line in render_segment(1, [message]).lines]
    assert [(e["text"], e.get("report")) for e in lines] == [(report, True), (steer, None)]
