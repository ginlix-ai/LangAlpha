"""Whether a reply stopped before the model was done with it.

LangChain's clients map each provider's own stop reason onto
``normalized_finish_reason``, so this reads that and names no provider. The
OpenRouter client keeps only the raw ``finish_reason``, in OpenAI's words,
which are the same ones here. A reply Claude Code wrote carries the same fields,
since its events go through LangChain's converter. One with neither reads as
finished.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Any, Literal, get_args

from langchain_core.messages import AIMessage

from src.llms.claude_code import MESSAGE_ID_KEY

#: ``length``: the reply ran into its output limit or the end of the context
#: window. ``refusal``: the model declined, or its provider's filter stopped it.
#: Also the ``finish_reason`` a client is sent.
EarlyEnd = Literal["length", "refusal"]
EARLY_ENDS: frozenset[str] = frozenset(get_args(EarlyEnd))

_EARLY_ENDS: dict[str, EarlyEnd] = {
    "length": "length",
    "context_exceeded": "length",
    "refusal": "refusal",
    "content_filter": "refusal",
}

_NOTES: dict[EarlyEnd, str] = {
    "length": "[This reply was cut off at the model's output limit, so the rest is missing.]",
    "refusal": "[The model declined to finish this reply.]",
}


def early_end(metadata: Mapping[str, Any] | None) -> EarlyEnd | None:
    """How a reply with this ``response_metadata`` stopped short; None when it finished."""
    metadata = metadata or {}
    # Gemini answers a prompt it blocks with no reply, so with no finish either.
    if (metadata.get("prompt_feedback") or {}).get("block_reason"):
        return "refusal"
    reason = metadata.get("normalized_finish_reason") or metadata.get("finish_reason")
    return _EARLY_ENDS.get(reason or "")


def finished(metadata: Mapping[str, Any]) -> dict[str, Any]:
    """``metadata`` for a message that keeps only the finished part of its reply."""
    return {**metadata, "normalized_finish_reason": "tool_call"} if early_end(metadata) else dict(metadata)


def unfinished_call(message: AIMessage, call_id: str | None) -> EarlyEnd | None:
    """Why ``message``'s call ``call_id`` must not run; None when it may.

    A call cut off mid-argument looks whole: its partial JSON is closed into a
    valid object at any cut point, so a file's first half reads as the file.
    Only the last call can be the one that was cut, and nothing says whether
    the limit fell inside it or right after, so it is taken as cut. A declined
    reply runs none of its calls.
    """
    end = early_end(message.response_metadata)
    if end == "length" and message.tool_calls and message.tool_calls[-1]["id"] != call_id:
        return None
    return end


def noted_text(message: AIMessage, text: str) -> str:
    """``text``, what ``message`` said, under a note when it stopped short, for
    an agent that would otherwise take half an answer for the whole of one. The
    note leads, so a cap on the text's length leaves it standing."""
    end = early_end(message.response_metadata)
    return "\n\n".join(part for part in (_NOTES[end] if end else "", text) if part)


def _went_on(message: Any, after: Any) -> bool:
    """Whether Claude Code asked Claude to pick ``message`` up where it was
    cut, and ``after`` is what came back."""
    return (
        isinstance(message, AIMessage)
        and isinstance(after, AIMessage)
        and not message.tool_calls
        and early_end(message.response_metadata) == "length"
        # A chat request can supply a reply of its own behind a cut one.
        and all(MESSAGE_ID_KEY in m.response_metadata for m in (message, after))
    )


def _wrote_nothing(message: AIMessage) -> bool:
    return not (message.text.strip() or message.tool_calls or early_end(message.response_metadata))


def replies(messages: Sequence[Any]) -> Iterator[list[AIMessage]]:
    """The replies in ``messages``, newest first, each as the pieces it was
    written in, whose last says how it ended.

    That is one piece, but where Claude Code wrote it: it has Claude go on
    from a reply cut at its output limit, up to three times, and commits what
    comes back as a message of its own right behind. One that comes back with
    nothing is left out, so the reply still reads as cut."""
    pieces: list[AIMessage] = []
    for message in reversed(messages):
        if pieces and not _went_on(message, pieces[0]):
            yield pieces
            pieces = []
        if isinstance(message, AIMessage):
            pieces = [message] if pieces and _wrote_nothing(pieces[0]) else [message, *pieces]
    if pieces:
        yield pieces


def _said(message: AIMessage) -> str:
    # The start stays: it can be the indent of code.
    return message.text.rstrip()


def whole_text(pieces: Sequence[AIMessage], text_of: Callable[[AIMessage], str] = _said) -> str:
    """What a reply said across its ``pieces``. A blank line parts them, as a
    chat shows them: a cut can fall mid-sentence, but nothing says whether a
    space belongs there."""
    return "\n\n".join(text for piece in pieces if (text := text_of(piece)))


def last_words(messages: Sequence[Any]) -> str:
    """The last thing a run said, whole, under a note when it stopped short;
    empty when it said nothing."""
    return next((text for reply in replies(messages) if (text := noted_text(reply[-1], whole_text(reply)))), "")


def leading_note(text: str) -> str | None:
    """The note ``noted_text`` put on ``text``, for a reader handed only the text."""
    return next((note for note in _NOTES.values() if text.startswith(note)), None)
