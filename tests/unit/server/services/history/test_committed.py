"""A turn's committed text is read from its stored slice only while replay
would serve that slice: cut on the branch the thread now ends in, by the code
running now. Any other turn is projected first, as its settle would have, and
one the projection leaves for the thread's claims pass is read straight from
its checkpoints. A legacy turn its checkpoints never covered reads the stream
its row archived."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import psycopg
import pytest
from langchain_core.messages import AIMessage, HumanMessage
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer

from src.server.database.conversation.turn_slices import StoredSlice
from src.server.services.history import committed, slices
from src.server.services.history.reader import TurnAnchor

pytestmark = pytest.mark.asyncio

_SERDE = JsonPlusSerializer()
_ANCHOR = TurnAnchor(
    turn_ordinal=0, input_checkpoint_id="in-1", tail_checkpoint_id="tail-1", turn_index=1
)
_REFRESH = "src.server.services.history.replay.refresh.refresh_thread"


@pytest.fixture(autouse=True)
def _rows():
    """No row archived a stream unless a test says so."""
    with patch.object(
        committed, "get_replay_responses", AsyncMock(return_value={})
    ) as rows:
        yield rows


def _row(text: str, *, tail: str = "tail-1") -> StoredSlice:
    codec, data = _SERDE.dumps_typed(
        {"messages": [HumanMessage(content="q", id="h1"), AIMessage(content=text, id="a1")]}
    )
    return StoredSlice("in-1", tail, slices.SLICE_KEY, codec, data)


class _Reader:
    serde = _SERDE

    def __init__(self, anchors, turns=(), read_error=None):
        self.aget_turn_anchors = AsyncMock(return_value=(anchors, "tip"))
        self.aget_turn_slices = AsyncMock(
            return_value=list(turns), side_effect=read_error
        )


def _branch(stored, *, anchors=(_ANCHOR,), persisted=(1,), turns=(), read_error=None):
    """The thread's pointer, its branch, and its stored slices (a list is
    one read after another)."""
    reads = stored if isinstance(stored, list) else [stored]
    return (
        patch.object(
            committed,
            "get_branch_pointer",
            AsyncMock(return_value=("tip", list(persisted))),
        ),
        patch.object(
            committed.CheckpointHistoryReader,
            "get_instance",
            return_value=_Reader(list(anchors), turns, read_error),
        ),
        patch.object(committed.slices_db, "get_turn_slices", AsyncMock(side_effect=reads)),
    )


async def test_a_turn_reads_its_text_from_the_slice_replay_would_serve(_rows):
    refresh = AsyncMock()
    pointer, reader, rows = _branch({"r-1": _row("from the slice")})
    with pointer, reader, rows, patch(_REFRESH, refresh):
        texts = (await committed.read_committed_texts("t-1", {"r-1": 1})).replies
    assert texts == {"r-1": "from the slice"}
    refresh.assert_not_awaited()
    _rows.assert_not_awaited()


async def test_a_slice_cut_on_another_branch_is_projected_again_first():
    refresh = AsyncMock()
    pointer, reader, rows = _branch(
        [{"r-1": _row("old branch", tail="tail-0")}, {"r-1": _row("this branch")}]
    )
    with pointer, reader, rows, patch(_REFRESH, refresh):
        texts = (await committed.read_committed_texts("t-1", {"r-1": 1})).replies
    assert texts == {"r-1": "this branch"}
    refresh.assert_awaited_once_with(
        "t-1", {"r-1"}, claims_pass=False, schedule_claims_pass=True
    )


async def test_a_turn_still_without_a_slice_is_read_from_its_checkpoints():
    # Its lanes wait on the claims pass, which its main lane never needs.
    turn = slices.TurnSlice(
        anchor=_ANCHOR,
        messages=[
            HumanMessage(content="q", id="h1"),
            AIMessage(content="from the checkpoints", id="a1"),
        ],
    )
    pointer, reader, rows = _branch([{}, {}], turns=[turn])
    with pointer, reader, rows, patch(_REFRESH, AsyncMock()):
        texts = (await committed.read_committed_texts("t-1", {"r-1": 1})).replies
    assert texts == {"r-1": "from the checkpoints"}


async def test_a_turn_whose_checkpoints_cannot_be_read_is_left_to_the_caller():
    pointer, reader, rows = _branch([{}, {}], read_error=RuntimeError("pool closed"))
    with pointer, reader, rows, patch(_REFRESH, AsyncMock()):
        assert (await committed.read_committed_texts("t-1", {"r-1": 1})).replies == {}


async def test_an_unreadable_turn_is_told_apart_from_one_that_said_nothing():
    # r-1 has checkpoints whose read failed; r-2 has no boundary and archived
    # nothing, so there is nothing to read.
    pointer, reader, rows = _branch([{}, {}], read_error=RuntimeError("pool closed"))
    with pointer, reader, rows, patch(_REFRESH, AsyncMock()):
        read = await committed.read_committed_texts("t-1", {"r-1": 1, "r-2": 2})
    assert read.replies == {}
    assert read.unread == {"r-1"}


async def test_a_branch_that_cannot_be_read_leaves_every_unarchived_turn_unread():
    with patch.object(
        committed, "get_branch_pointer", AsyncMock(side_effect=RuntimeError("boom"))
    ):
        read = await committed.read_committed_texts("t-1", {"r-1": 1})
    assert read.replies == {} and read.unread == {"r-1"}


async def test_a_backfill_read_passes_on_not_scheduling_the_claims_pass():
    refresh = AsyncMock()
    pointer, reader, rows = _branch([{}, {"r-1": _row("projected")}])
    with pointer, reader, rows, patch(_REFRESH, refresh):
        read = await committed.read_committed_texts(
            "t-1", {"r-1": 1}, schedule_claims_pass=False
        )
    assert read.replies == {"r-1": "projected"} and not read.unread
    refresh.assert_awaited_once_with(
        "t-1", {"r-1"}, claims_pass=False, schedule_claims_pass=False
    )


async def test_a_database_fault_raises_rather_than_read_as_no_text():
    # A turn left out reads as one that said nothing, which a fault is not.
    fault = psycopg.OperationalError("server closed")
    pointer, reader, rows = _branch([{}, {}], read_error=fault)
    with pointer, reader, rows, patch(_REFRESH, AsyncMock()):
        with pytest.raises(psycopg.OperationalError):
            (await committed.read_committed_texts("t-1", {"r-1": 1})).replies

    pointer, reader, rows = _branch({})
    with (
        patch.object(committed, "get_branch_pointer", AsyncMock(side_effect=fault)),
        reader,
        rows,
    ):
        with pytest.raises(psycopg.OperationalError):
            (await committed.read_committed_texts("t-1", {"r-1": 1})).replies


async def test_a_branch_that_does_not_pair_reads_and_projects_nothing():
    refresh = AsyncMock()
    stamped_elsewhere = TurnAnchor(
        turn_ordinal=0, input_checkpoint_id="in-1", tail_checkpoint_id="tail-1", turn_index=7
    )
    pointer, reader, rows = _branch({}, anchors=(stamped_elsewhere,))
    with pointer, reader, rows as read, patch(_REFRESH, refresh):
        assert (await committed.read_committed_texts("t-1", {"r-1": 1})).replies == {}
    read.assert_not_awaited()
    refresh.assert_not_awaited()


def _chunk(content, *, agent="main", content_type="text"):
    return {
        "event": "message_chunk",
        "data": {"agent": agent, "content": content, "content_type": content_type},
    }


async def test_a_legacy_turn_its_checkpoints_never_covered_reads_its_archive(_rows):
    _rows.return_value = {
        "r-1": {
            "replay_facts": {
                "archive": [
                    _chunk("the answer, "),
                    _chunk("thinking", content_type="reasoning"),
                    _chunk("a subagent's words", agent="task:abc"),
                    {"event": "tool_calls", "data": {"agent": "main"}},
                    _chunk("in full"),
                ]
            }
        },
        "r-2": {"replay_facts": {}},
    }
    with patch.object(committed, "get_branch_pointer", AsyncMock(return_value=None)):
        texts = (await committed.read_committed_texts("t-1", {"r-1": 0, "r-2": 1})).replies
    assert texts == {"r-1": "the answer, in full"}
    _rows.assert_awaited_once_with(["r-1", "r-2"])


def _bot_row(messages) -> StoredSlice:
    codec, data = _SERDE.dumps_typed({"messages": [HumanMessage(content="q", id="h1"), *messages]})
    return StoredSlice("in-1", "tail-1", slices.SLICE_KEY, codec, data)


def _send(call_id: str, text: str, target: str | None = None) -> dict:
    args = {"text": text} if target is None else {"text": text, "target": target}
    return {"name": "send_message", "args": args, "id": call_id, "type": "tool_call"}


_POSTED = {"type": "conversation_message"}


async def test_a_bot_turn_that_posted_replies_with_its_messages_in_order():
    """Its closing prose stays its text; search reads the reply, the chat's
    answer. A refused send and one to a chat app are no posted message."""
    from langchain_core.messages import ToolMessage

    messages = [
        AIMessage(content="", id="a1", tool_calls=[_send("c1", "On it.")]),
        ToolMessage(content="status: sent", tool_call_id="c1", artifact=_POSTED, id="t1"),
        AIMessage(
            content="",
            id="a2",
            tool_calls=[
                _send("c2", "x" * 3),
                _send("c3", "To Slack.", target="slack"),
                _send("c4", "Revenue rose 12%."),
            ],
        ),
        ToolMessage(content="status: failed", tool_call_id="c2", id="t2"),
        ToolMessage(content="status: sent", tool_call_id="c3", id="t3"),
        ToolMessage(content="status: sent", tool_call_id="c4", artifact=_POSTED, id="t4"),
        AIMessage(content="Sent.", id="a3"),
    ]
    pointer, reader, rows = _branch({"r-1": _bot_row(messages)})
    with pointer, reader, rows, patch(_REFRESH, AsyncMock()):
        read = await committed.read_committed_texts("t-1", {"r-1": 1})
    assert read.replies == {"r-1": "On it.\n\nRevenue rose 12%."}


async def test_a_turn_that_posted_nothing_replies_with_its_text():
    pointer, reader, rows = _branch({"r-1": _row("The answer in prose.")})
    with pointer, reader, rows, patch(_REFRESH, AsyncMock()):
        read = await committed.read_committed_texts("t-1", {"r-1": 1})
    assert read.replies == {"r-1": "The answer in prose."}


def _delivered(*entries: dict) -> HumanMessage:
    return HumanMessage(
        content="what the model read",
        additional_kwargs={"lc_source": "steering", "steering_delivered": {"messages": list(entries)}},
    )


async def test_what_people_sent_mid_turn_is_read_with_the_reply():
    turn = slices.TurnSlice(
        anchor=_ANCHOR,
        messages=[
            HumanMessage(content="q", id="h1"),
            _delivered(
                {"content": "", "report_source": {"kind": "task"}},
                {"content": "skip Intel", "user_id": "u-1", "request_key": "k-1", "timestamp": 60},
                {"content": "from the Chief of Staff", "sender": "chief_of_staff"},
                {"content": "from another agent", "origin": {"type": "agent", "agent": "flash"}},
                {"content": "<system>A wakeup fired.</system>"},
                {
                    "content": "<system> is a tag",
                    "request_key": "k-2",
                    "member_sender": {"user_id": "u-2", "name": "Bo"},
                },
            ),
            _delivered({
                "content": "<file-comments>\n<comment><message>&lt;system> labels the axis</message>\n</comment>\n</file-comments>",
                "artifact_comments": {"note": "", "comments": [{"text": "<system>…"}]},
            }),
            AIMessage(content="done", id="a1"),
        ],
    )
    pointer, reader, rows = _branch([{}, {}], turns=[turn])
    with pointer, reader, rows, patch(_REFRESH, AsyncMock()):
        read = await committed.read_committed_texts("t-1", {"r-1": 1})
    assert read.replies == {"r-1": "done"}
    first, tagged, second = read.sent["r-1"]
    assert (first.id, first.text, first.user_id, first.sent_at.timestamp()) == ("k-1", "skip Intel", "u-1", 60)
    # A member's is theirs, whatever it opens with.
    assert (tagged.id, tagged.text) == ("k-2", "<system> is a tag")
    # A comment send is the words in it, whatever they open with. With no key it
    # is told apart by its place among the turn's bubbles that have none: two
    # agents' and a notice's here.
    assert (second.id, second.text, second.user_id, second.sent_at) == ("4", "<system> labels the axis", None, None)
