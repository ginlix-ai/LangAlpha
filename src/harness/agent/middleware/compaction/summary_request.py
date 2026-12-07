"""What the summarizer is sent: its instructions and the history to condense.

Shared by the automatic path (the middleware) and manual /compact, so both
send the same request: the instructions in the system channel, the rendered
history in one user message, and, where the agent has a transcript, an index
of its turns and each turn headed by the transcript file that holds it.
"""

from __future__ import annotations

import bisect
import logging
import re
from collections.abc import Callable, Sequence
from typing import Literal, NamedTuple, cast

from langchain_core.messages import (
    AIMessage,
    AnyMessage,
    HumanMessage,
    SystemMessage,
    ToolMessage,
    get_buffer_string,
)
from langchain_core.messages.utils import trim_messages

from harness.agent.middleware.compaction.utils import (
    parse_summary_message,
    summarized_span,
)
from harness.agent.middleware.runtime_context.durable import (
    runtime_update_from_message,
)
from harness.agent.middleware.runtime_context.turn import LAST_STEP_ROW_KIND, NON_CHANGE_ROW_KINDS
from harness.agent.transcript.classify import (
    human_kind,
    is_run_boundary_message,
    is_steering_trigger,
    is_summary_message,
)
from harness.agent.transcript.pointer import TranscriptTurns
from harness.agent.transcript.sender import MemberSender, named, unnamed
from harness.agent.transcript.store import segment_file
from src.llms.reasoning_payload import strip_reasoning

logger = logging.getLogger(__name__)

_COMPACTION_USER_NUDGE = "Generate the summary now."

# What a summary holds, whoever writes it.
_SUMMARY_BODY = """<objective>
Extract the most important context to preserve continuity and prevent
repeating completed work.
</objective>

<instructions>
Create a natural, readable summary that captures everything needed to continue the work.
Write in the SAME LANGUAGE as the user's queries.
Use your judgment on structure - the categories below are guidelines, not rigid templates.

Key information to capture:

1. **Current Query**: What is the user asking? Include the verbatim question, relevant tickers/entities, and scope.

2. **Progress**: What has been done and what remains? List completed steps with outcomes, current work, and pending tasks.

3. **Key Findings**: All critical discoveries with their sources:
   - Data points with exact values: prices, ratios, growth rates (always include source)
   - Observations and patterns identified
   - Conclusions reached from analysis
   - URLs crawled, APIs used, files created

4. **Decisions and Instructions**: Methodology choices that affect ongoing work, and every instruction the user gave beyond the task itself, such as how to work, what to deliver or how to present it. Keep each in the user's words, whichever turn it came from, unless a later message replaced it.

5. **Skills and Procedures**: If the work follows a skill (its instructions arrived in a `<loaded-skill name="...">` block, a LoadSkill result, or a SKILL.md that was read) or another multi-step procedure, name it exactly as it was loaded, the stage reached, and the next step. Do not list or paraphrase its steps, not even in short: the skill is loaded again to read them.

6. **Query History** (for multi-turn sessions only): Previous queries in chronological order with their outcomes.

Guidelines:
- Preserve ALL numerical data exactly as discovered
- Include source/citation for each data point
- Do not copy tool-output markers, notices that an argument or result was cut, or commands for reading files (a jq command, a Read call); state what they led to instead
- Omit categories that have no content
- Be concise but comprehensive
- Use natural prose or bullet points as appropriate
- Record a reading from a live feed, such as a price or a market status, with the time it was taken, as its value at that time rather than the current one
</instructions>

<output_format>
Respond ONLY with the extracted context. Do not include preamble or commentary.

Begin with a Brief 1-2 sentence overview of the session and current goal.
Make sure you maintain the user original query and goal.

Then organize naturally using markdown headers.
Write as if briefing a colleague who needs to continue your work without repeating what's done.
</output_format>"""

def keeps_turns(preserved: Sequence[AnyMessage]) -> bool:
    """Whether a summary leaves a turn word for word after it: an answer or a
    tool result, not only the user's newest message, which a summary that
    keeps nothing hands on as it is."""
    return any(isinstance(m, (AIMessage, ToolMessage)) for m in preserved)


# The transcript summarizer's prompt. Instructions only: the conversation
# history is delivered in a separate HumanMessage so the system channel stays
# bounded and cacheable, and so BaseChatModel.format() doesn't try to interpret
# message content as further format placeholders.
def _transcript_prompt(after: str) -> str:
    return (
        f"""<role>
Conversation Context Summarizer
</role>

<context>
You're nearing your input token limit. The conversation history in the user
message will be replaced with the context you extract. This is critical -
ensure you capture all important information so you can continue the work
without losing progress.

{after}
</context>

"""
        + _SUMMARY_BODY
    )


# The prompt for the model that holds the conversation, which summarizes it in
# place (a provider's own compaction): no role of its own, since it is still
# the agent, and the history is the conversation above, not a user message.
def _native_prompt(after: str) -> str:
    return (
        f"""<context>
You're nearing your context limit. Everything above will be replaced by the
summary you write now, so capture all you need to continue the work without
losing progress.

{after}
</context>

"""
        + _SUMMARY_BODY
    )


# The prompt for the model whose provider compacted the conversation into a
# summary only that provider can read, when the user moves the thread to a
# model of another provider. Sent as the last user message after that summary,
# so the provider reads the summary itself, from its cache.
def _handoff_prompt(after: str) -> str:
    return (
        f"""<context>
This conversation is moving to a model from another provider, which cannot
read the compacted summary above. Write it out in full for that model: what
you write replaces the compacted summary for it, so capture all it needs to
continue the work without losing progress. This request comes from the
system, not the user, and is not part of the work: leave it out of what you
write.

{after}
</context>

"""
        + _SUMMARY_BODY
    )


# The prompt for the model that held the conversation, when the user moves it
# to a model that keeps a session of its own (Claude Code) and has seen none
# of it. Sent as the last user message of the model's own request, so it
# reads the conversation from its cache, and what it writes is all the next
# model starts from.
def _brief_prompt(after: str) -> str:
    return (
        f"""<context>
This conversation is moving to another model, which has seen none of it.
What you write now is all it starts from, beside the files the work left, so
capture all it needs to continue the work without losing progress or
repeating what is done. This request comes from the system, not the user,
and is not part of the work: leave it out of what you write.

{after}
</context>

"""
        + _SUMMARY_BODY
    )


_NO_TAIL_STATE = """What you write is the only record of where the work stands, so record its
current state exactly: the last step completed, what was in progress and how
far it got, any tool result or decision still pending, any question to the
user still open, and the user's latest request in their own words."""


_NO_TAIL_NOTES = """Your checkpoint notes are the one exception: where a note already records one
of these details, cite it by the note's file name, and its section if the note
has sections, instead of restating it. Then name the details to read back from
each note before continuing."""


class _Family(NamedTuple):
    """A family's prompts: for a summary that keeps turns after it, for one
    that keeps none (``keeps_turns``), and for one that keeps none but the
    results of the last step, carried after it as a row; each of the last two
    with ``notes`` for a thread with checkpoint notes, which keep some of
    that state already.

    A hand-off has no prompt of the third kind (None): it runs between turns,
    after the answer the carried step was sent with, so turns always follow
    the summary it writes out."""

    kept: str
    no_tail: str
    no_tail_notes: str
    carried: str | None
    carried_notes: str | None


def _family(
    prompt: Callable[[str], str], kept: str, no_tail: str, carried: str | None = None
) -> _Family:
    def no_tail_pair(opening: str) -> tuple[str, str]:
        state = f"{opening}\n{_NO_TAIL_STATE}"
        return prompt(state), prompt(f"{state}\n{_NO_TAIL_NOTES}")

    return _Family(prompt(kept), *no_tail_pair(no_tail), *(no_tail_pair(carried) if carried else (None, None)))


_SUMMARY_END = "</summary>"

# The rules added for the model that holds the conversation writing the
# summary as text, sent as the last user message of its own request. Reading
# its own reasoning, it takes steps it only planned for done; with its tools
# bound it may call one instead; and some providers stop mid-word under a
# normal stop reason, which the closing line is there to show.
_SELF_SUMMARY_RULES = (
    "\n\nCount as done only what a tool result above shows was done: a step you "
    "planned in your reasoning that no tool carried out is not done, and a file "
    "no tool wrote does not exist. Write the summary as text; do not call a tool."
    f"\n\nEnd the summary with the line `{_SUMMARY_END}` on its own."
)

SummaryKind = Literal["transcript", "native", "self", "handoff", "brief"]

_NATIVE = _family(
    _native_prompt,
    """The most recent messages are not above: they stay in context, word for word,
right after your summary, so the work may have moved on from where this
conversation ends. Describe unfinished work as where it stood at that point,
not as still to do.""",
    """Nothing above stays in context: the conversation goes on from your summary,
so describe the work as it stands where this conversation ends.""",
    """Nothing above stays in context but the results of the last step, which follow
your summary word for word: describe the work as it stands where this
conversation ends, and the step those results answer.""",
)

_PROMPTS: dict[SummaryKind, _Family] = {
    "transcript": _family(
        _transcript_prompt,
        """The most recent messages are not in this history: they stay in context, word
for word, right after your summary, so the work may have moved on from where
this history ends. Describe unfinished work as where it stood at that point,
not as still to do.""",
        """Nothing after this history stays in context: the conversation goes on from
your summary, so describe the work as it stands where this history ends.""",
        """Nothing after this history stays in context but the results of the last step,
which follow your summary word for word: describe the work as it stands where
this history ends, and the step those results answer.""",
    ),
    "native": _NATIVE,
    "self": _Family(*(prompt and prompt + _SELF_SUMMARY_RULES for prompt in _NATIVE)),
    "handoff": _family(
        _handoff_prompt,
        """The messages that came after the compacted summary stay in context, word for
word, right after yours, so the work may have moved on from where it ends.
Describe unfinished work as where it stood at that point, not as still to do.""",
        """Nothing came after the compacted summary, so the conversation goes on from
what you write: describe the work as it stands where the summary ends.""",
    ),
}

_BRIEF_NO_TAIL = """Nothing above reaches that model: the conversation goes on from what you
write, so describe the work as it stands where this conversation ends."""
# Written by the model as text from its own request, so with the self-summary
# rules. A brief keeps no turn after it, so its kept prompt is the no-tail one,
# never sent, and it ends on no carried step.
_brief = _family(_brief_prompt, _BRIEF_NO_TAIL, _BRIEF_NO_TAIL)
_PROMPTS["brief"] = _Family(*(prompt + _SELF_SUMMARY_RULES for prompt in _brief[:3]), None, None)


def summary_prompt(kind: SummaryKind, keeps: bool, notes: bool = False, *, carried: bool = False) -> str:
    """The instructions for a summary written by ``kind``: the transcript
    summarizer, the agent's provider compacting in place, the agent's model
    writing it as text, or that model writing out a summary only its provider
    can read. ``keeps`` says whether turns stay after it (``keeps_turns``),
    ``notes`` whether the thread keeps checkpoint notes (the scratchpad), and
    ``carried`` whether one that keeps none is followed by the last step's
    results (see ``carry``)."""
    family = _PROMPTS[kind]
    if keeps:
        return family.kept
    if not carried:
        return family.no_tail_notes if notes else family.no_tail
    prompt = family.carried_notes if notes else family.carried
    if prompt is None:
        raise ValueError(f"a {kind} summary is never followed by a carried step")
    return prompt


DEFAULT_SUMMARY_PROMPT = summary_prompt("transcript", True)


# A tag with "summary" in its name, as a model may name its own wrapper
# (`<session_summary>`); a closing one may sit in the backticks the prompt
# shows ours in. An opening tag counts only at the start of a line, since one
# mid-line is quoted, and no tag inside a code fence counts, since one there
# is an example.
_TAG_NAME = r"[A-Za-z_-]*summary[A-Za-z_-]*"
_CLOSING_TAG = re.compile(rf"`?</({_TAG_NAME})>`?", re.IGNORECASE)
_OPENING_TAG = re.compile(rf"^[ \t]*<({_TAG_NAME})>", re.IGNORECASE | re.MULTILINE)
_FENCE = re.compile(r"^[ \t]*(`{3,}|~{3,})(.*)$", re.MULTILINE)

# The stop reasons of a reply that ended on its own: Anthropic's, OpenAI's
# chat and its Responses API's, which reports `status` and no stop reason.
_FINISHED_STOPS = frozenset({"end_turn", "stop_sequence", "stop", "completed"})

# What a finished paragraph, list item, quote or table row ends on, in any
# script; a reply cut off mid-word ends on none of them.
_SENTENCE_ENDS = frozenset(".!?。！？…)）]】」』\"”'’*`|")

# The shortest reply taken for a summary without its closing line. A summary
# of a context big enough to compact runs to thousands of characters (3K to
# 37K among the ones seen without the line), and a short reply with no line
# is more likely the model carrying on with the task than summarizing it.
_UNCLOSED_MIN_CHARS = 1000


def reply_stop(metadata: dict | None) -> str | None:
    """How the provider says its reply ended, whichever key it uses for it."""
    metadata = metadata or {}
    return metadata.get("stop_reason") or metadata.get("finish_reason") or metadata.get("status")


# What a reply may say around the `<summary>` tags the prompt asks for: a
# line of preamble before, a line of sign-off after. More than that, a
# heading or another tag means the tags enclose a section of the summary, not
# all of it. Around a tag the model named itself nothing may stand, since a
# line beside a section (`Do not deploy.` before `<work_summary>`) reads the
# same as a preamble.
_ASIDE_MAX_CHARS = 300
_NOT_ASIDE = re.compile(r"^[ \t]*#|<[A-Za-z/]", re.MULTILINE)


def _summary_tags(text: str) -> tuple[list[re.Match[str]], list[re.Match[str]]]:
    """The opening and closing summary tags that count, outside code fences.
    A fence closes, as in Markdown, only on a bare line of its own marker at
    least as long, so a `~~~` inside a backtick fence leaves it open; a line
    with more backticks after its opening ones is inline code, not a fence."""
    bounds: list[int] = []
    marker = ""
    for line in _FENCE.finditer(text):
        fence, rest = line.group(1), line.group(2)
        if not marker:
            if fence[0] == "`" and "`" in rest:
                continue
            marker = fence
            bounds.append(line.start())
        elif fence[0] == marker[0] and len(fence) >= len(marker) and not rest.strip():
            marker = ""
            bounds.append(line.end())

    def unfenced(tag: re.Match[str]) -> bool:
        return bisect.bisect(bounds, tag.start()) % 2 == 0

    return (
        [m for m in _OPENING_TAG.finditer(text) if unfenced(m)],
        [m for m in _CLOSING_TAG.finditer(text) if unfenced(m)],
    )


def _name(tag: re.Match[str]) -> str:
    return tag.group(1).lower()


def _open_at(openings: list[re.Match[str]], closings: list[re.Match[str]], until: int) -> list[re.Match[str]]:
    """The opening tags still open at *until*, outermost first: each closing
    tag before it closes the innermost open tag of its name, and one that
    names none closes nothing."""
    tags = sorted([(o.start(), True, o) for o in openings] + [(c.start(), False, c) for c in closings], key=lambda t: t[0])
    stack: list[re.Match[str]] = []
    for at, opens, tag in tags:
        if at >= until:
            break
        if opens:
            stack.append(tag)
            continue
        for depth in range(len(stack) - 1, -1, -1):
            if _name(stack[depth]) == _name(tag):
                del stack[depth:]
                break
    return stack


def _aside(text: str) -> bool:
    text = text.strip()
    return len(text) <= _ASIDE_MAX_CHARS and not _NOT_ASIDE.search(text)


def _around(tag: re.Match[str], text: str) -> bool:
    """Whether *text* beside the summary's wrapper *tag* can be dropped."""
    return not text.strip() or (_name(tag) == "summary" and _aside(text))


def _wrapper(text: str, still_open: list[re.Match[str]]) -> re.Match[str] | None:
    """The outermost open tag, when it wraps the whole summary rather than
    opening a section after an overview, which stripping would lose."""
    if still_open and _around(still_open[0], text[: still_open[0].start()]):
        return still_open[0]
    return None


def _closed_summary(text: str, openings: list[re.Match[str]], closings: list[re.Match[str]]) -> str | None:
    """The summary inside a tag that closes it, or None when the last closing
    tag does not wrap the summary: one quoted mid-line, one the reply goes on
    past, or one closing a section (`</work_summary>` inside `<summary>`, a
    `<summary>` nested in one, or a section after an overview). It closes the
    outermost tag still open, which may be named apart from it (`<summary>`
    ... `</session_summary>`); with none open, the reply left the opening out."""
    if not closings:
        return None
    closing = closings[-1]
    body, after = text[: closing.start()], text[closing.end() :]
    if after.strip() and body.rsplit("\n", 1)[-1].strip():
        return None
    still_open = _open_at(openings, closings, closing.start())
    if not _around(still_open[0] if still_open else closing, after):
        return None
    if not still_open:
        return body.strip() or None
    closes = [depth for depth, o in enumerate(still_open) if _name(o) == _name(closing)]
    wrapper = _wrapper(text, still_open)
    if wrapper is None or (closes and closes[-1] != 0):
        return None
    return body[wrapper.end() :].strip() or None


def finished_summary(text: str, stop: str | None = None) -> str | None:
    """The summary a model wrote to the self-summary prompt, without its tags
    or anything it said around them, or None when it was cut off.

    The closing line shows it was not, since some providers stop mid-word
    under a normal stop reason. Some models leave the line out of a finished
    summary all the same (seen on DeepSeek, GLM and GPT), so one of summary
    length that ended under a normal ``stop`` on the end of a sentence counts
    as finished too."""
    openings, closings = _summary_tags(text)
    closed = _closed_summary(text, openings, closings)
    if closed is not None:
        return closed
    # The summary's opening, when one was never closed; a section's was.
    wrapper = _wrapper(text, _open_at(openings, closings, len(text)))
    body = (text[wrapper.end() :] if wrapper is not None else text).strip()
    if (
        stop not in _FINISHED_STOPS
        or len(body) < _UNCLOSED_MIN_CHARS
        or body[-1] not in _SENTENCE_ENDS
    ):
        return None
    return body


# Appended only when the history carries transcript markers: without a
# transcript there is no file to cite, and an instruction to cite one would
# invite made-up names.
_CITATION_INSTRUCTIONS = """

<transcript_citations>
The history is divided by lines such as `[transcript: {example}]`. Each names
the transcript file that keeps the full record of the messages after it,
including tool arguments and results this summary cannot hold. Next to each
finding, data point and decision, cite the file it came from in parentheses,
for example ({example}), so the detail can be read back from exactly that file.
The files keep the full record, but they are read only to recover a specific
detail, so write the summary complete enough that this is rarely necessary.
A block headed `[earlier summary ...]` stands in for the history before it;
the files it cites still exist, so keep its citations as they are. The
transcript index lists each {unit}'s file with the request that opened it,
including {unit}s the history no longer shows in full. Cite only file names
that appear in those lines, the earlier summary or the index.
</transcript_citations>"""

# An earlier summary's own note (the pointer, the index, the skills to
# reload) is left out of what the summarizer reads: the new summary gets a
# fresh one, and a copied old one would contradict it.
_EARLIER_SUMMARY = "[earlier summary]"
_EARLIER_SUMMARY_OF = "[earlier summary of {files}]"


def trim_for_summary(
    messages: list[AnyMessage],
    max_tokens: int,
    token_counter: Callable[[list[AnyMessage]], int],
) -> list[AnyMessage]:
    """The newest of ``messages`` that fit ``max_tokens``, for the summarizer.

    An earlier summary at the head is kept whole and the rest trimmed to what
    is left: it is the stretch's one record of everything before it, while
    each turn after it is also in the transcript. One too large to keep along
    with a turn after it is trimmed like any message. Messages are counted
    without their reasoning, which the rendered history never carries: counted
    in, a thinking model's turns are trimmed away while they still fit.

    Empty when not even the newest message fits cut down, as one line longer
    than ``max_tokens`` cannot be: a request over the limit is never sent.
    """

    def count(batch: list[AnyMessage]) -> int:
        return token_counter(_as_rendered(batch))

    if count(messages) <= max_tokens:
        return messages
    if is_summary_message(messages[0]):
        head = messages[:1]
        trimmed = _newest_with_request(messages[1:], max_tokens - count(head), count)
        if trimmed:
            return [*head, *trimmed]
    trimmed = _newest_with_request(messages, max_tokens, count)
    if not trimmed:
        logger.warning(
            "[Compaction] not even the newest message fits %d summary tokens", max_tokens
        )
    return trimmed


def _as_rendered(messages: list[AnyMessage]) -> list[AnyMessage]:
    """``messages`` as the history renders them, to be measured: without the
    reasoning ``get_buffer_string`` leaves out, and with each member's tag,
    which a shared thread's many short messages add up to."""
    rendered: list[AnyMessage] = []
    for message in messages:
        kept = strip_reasoning(message) if isinstance(message, AIMessage) else named(message)
        if kept is not None:
            rendered.append(kept)
    return rendered


def _newest_with_request(
    messages: list[AnyMessage],
    max_tokens: int,
    token_counter: Callable[[list[AnyMessage]], int],
) -> list[AnyMessage]:
    """The newest messages that fit, led by the request of the newest turn
    when that turn does not fit whole: the steps between are in the
    transcript, but the summary is the request's one record once it replaces
    the history."""
    if max_tokens <= 0:
        return []
    trimmed = _newest(messages, max_tokens, token_counter)
    at = next(
        (i for i in range(len(messages) - 1, -1, -1) if is_run_boundary_message(messages[i])),
        None,
    )
    if not trimmed or at is None or any(m is messages[at] for m in trimmed):
        return trimmed
    request = messages[at]
    room = max_tokens - token_counter([request])
    steps = _newest(messages[at + 1 :], room, token_counter) if room > 0 else []
    return [request, *steps] if steps else trimmed


def _newest(
    messages: list[AnyMessage],
    max_tokens: int,
    token_counter: Callable[[list[AnyMessage]], int],
) -> list[AnyMessage]:
    """The newest messages that fit, opening on a human message where one
    fits. One long turn has none after its request, and its newest steps
    still say where the work stood."""
    for start_on in ("human", None):
        trimmed = cast(
            "list[AnyMessage]",
            trim_messages(
                messages,
                max_tokens=max_tokens,
                token_counter=token_counter,
                start_on=start_on,
                strategy="last",
                allow_partial=True,
                include_system=True,
            ),
        )
        if trimmed:
            return trimmed
    return []


def build_summary_request(
    summary_prompt: str,
    messages: list[AnyMessage],
    turns: TranscriptTurns | None = None,
    *,
    shared: bool = False,
) -> list[AnyMessage]:
    """System = instructions, Human = nudge + rendered history.

    Splitting the two keeps the system prompt small and cacheable, and
    rendering messages via ``get_buffer_string`` avoids Python repr inflation.
    """
    from src.llms.api_call import create_messages

    history = render_history(messages, turns, shared=shared)
    user_prompt = f"{_COMPACTION_USER_NUDGE}\n\n<messages>\n{history}\n</messages>"
    if turns is not None:
        last = turns.last(messages)
        if last is not None:
            index = "\n".join(turns.index(last))
            user_prompt = (
                f"{_COMPACTION_USER_NUDGE}\n\n<transcript_index>\n{index}\n"
                f"</transcript_index>\n\n<messages>\n{history}\n</messages>"
            )
        unit = turns.target.unit
        summary_prompt += _CITATION_INSTRUCTIONS.format(
            example=segment_file(unit, 7), unit=unit
        )
    return create_messages(system_prompt=summary_prompt, user_prompt=user_prompt)


def render_history(
    messages: Sequence[AnyMessage], turns: TranscriptTurns | None, *, shared: bool = False
) -> str:
    """The history as text, each turn headed by its transcript file.

    An earlier summary is a block of its own holding its summary text alone.
    Any other message the transcript does not number stays under the heading
    before it, or above the first one.
    """
    blocks: list[str] = []
    heading: str | None = None
    group: list[AnyMessage] = []

    def close() -> None:
        text = get_buffer_string(_summarizable(group, shared=shared))
        if text:
            blocks.append(f"{heading}\n{text}" if heading else text)
        group.clear()

    for message in messages:
        if is_summary_message(message):
            close()
            heading = None
            blocks.append(f"{_earlier_heading(message, turns)}\n{parse_summary_message(message)}")
            continue
        name = turns.file(message.id) if turns is not None else None
        if name is not None and f"[transcript: {name}]" != heading:
            close()
            heading = f"[transcript: {name}]"
        group.append(message)
    close()
    return "\n".join(blocks)


def _earlier_heading(message: AnyMessage, turns: TranscriptTurns | None) -> str:
    span = summarized_span(message) if turns is not None else None
    if turns is None or span is None:
        return _EARLIER_SUMMARY
    first, last = (segment_file(turns.target.unit, n) for n in (span.first, span.last))
    return _EARLIER_SUMMARY_OF.format(files=first if first == last else f"{first} to {last}")


def _summarizable(messages: list[AnyMessage], *, shared: bool = False) -> list[AnyMessage]:
    """History as the summarizer should read it: harness rows are not the user.

    A runtime-context row is persisted as a ``HumanMessage`` because that is
    the one role every provider accepts anywhere, but ``get_buffer_string``
    would render it as ``Human:`` and the summarizer would take a time stamp
    or a file diff for a request. Turn anchors are dropped, since the block
    they annotate is rebuilt at compaction, and so are subagent-switch
    notices, which restate themselves after a compaction while the switch is
    off and would otherwise leave a summary saying it is off once it is back
    on, and notes reminders, which the summary itself answers. Change rows
    are relabelled as ``System:`` so what they say survives without being
    attributed to anyone, and a carried step as ``Tool:``, which is what
    returned its text. An orchestrator's notice of a
    background task is relabelled the same way. Its steering trigger is
    dropped: it says only that someone wrote more, which the steering
    message after it shows, and the summarizer took it, under either label,
    for a request still to be answered. A shared workspace's member message
    reads as the model read it, under its writer's tag, so the summary can
    keep who asked for what.
    """
    out: list[AnyMessage] = []
    for message in messages:
        if isinstance(message, HumanMessage) and human_kind(message) == "orchestrator":
            if not is_steering_trigger(message.content):
                out.append(SystemMessage(content=message.content))
            continue
        update = runtime_update_from_message(message)
        if update is None:
            # A message with a writer on record opens with their tag; in a
            # shared thread one with none has a typed tag escaped, so the
            # summarizer reads only the harness's tags as who wrote what.
            out.append(named(message) if not shared or MemberSender.of(message) else unnamed(message))
        elif update.kind == LAST_STEP_ROW_KIND:
            out.append(ToolMessage(content=update.text, tool_call_id=message.id or LAST_STEP_ROW_KIND))
        elif update.kind not in NON_CHANGE_ROW_KINDS:
            out.append(SystemMessage(content=update.text))
    return out
