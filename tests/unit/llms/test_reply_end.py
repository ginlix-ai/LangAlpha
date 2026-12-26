"""An answer Claude Code wrote in several replies is read as one."""

import pytest
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

from src.llms.claude_code import MESSAGE_ID_KEY
from src.llms.reply_end import last_words


def _wrote(text: str, reason: str = "stop", **kwargs) -> AIMessage:
    """A reply as the Claude Code runtime commits it."""
    return AIMessage(text, response_metadata={"normalized_finish_reason": reason, MESSAGE_ID_KEY: "msg_1"}, **kwargs)


def _cut(text: str, **kwargs) -> AIMessage:
    return _wrote(text, "length", **kwargs)


_CALL = {"name": "Bash", "args": {}, "id": "c1"}


@pytest.mark.parametrize(
    "messages, words",
    [
        ([_cut("one"), _wrote("two")], "one\n\ntwo"),
        ([_cut("one"), _cut("two"), _cut("three"), _wrote("four")], "one\n\ntwo\n\nthree\n\nfour"),
        # Cut while it was still thinking, so that piece said nothing.
        ([_cut(""), _wrote("two")], "two"),
        ([_cut("one"), _cut(""), _wrote("three")], "one\n\nthree"),
        # Not the same reply: the cut one made a call, or someone spoke since.
        ([_cut("one", tool_calls=[_CALL]), ToolMessage("not run", tool_call_id="c1"), _wrote("two")], "two"),
        ([_cut("one"), HumanMessage("go on"), _wrote("two")], "two"),
        # A chat request supplied it.
        ([_cut("one"), AIMessage("two")], "two"),
        ([_wrote("one"), _wrote("two")], "two"),
        # An indent is part of the words; space at the end is not.
        ([_wrote("    x = 1\n")], "    x = 1"),
        ([HumanMessage("hi"), _wrote(" \n")], ""),
    ],
)
def test_the_pieces_of_a_continued_reply_are_one_answer(messages, words):
    assert last_words(messages) == words


# The last: asked to go on, Claude wrote nothing.
@pytest.mark.parametrize("last", [_cut("two"), _cut(""), _wrote("")])
def test_an_answer_cut_to_the_end_keeps_every_piece_under_one_note(last):
    said = last_words([_cut("one"), last])

    assert said.startswith("[This reply was cut off")
    assert said.partition("]\n\n")[2] == "\n\n".join(filter(None, ["one", last.text]))
