"""An automation run's answer, and its head flattened to one line.

The automation list and the run feed lead with the head, so the answer is
read from the checkpoint once, as the run completes, and the head kept on the
execution row. A run that delivers through the messaging service hands the
chats its agent didn't reach the result it ended on sending, else the answer.
"""

import html
import re
from collections.abc import Callable, Collection
from typing import Any, NamedTuple, Optional

from langchain_core.messages import AIMessage

from src.config.cli import CLI_CALLS_KEY, RECORDED_CLI_NAMES
from harness.agent.middleware.image_capture import (
    recorded_images,
    resolve_image_paths,
)
from harness.agent.tools.plan import PLAN_TOOL_NAME
from src.llms.reply_end import noted_text, replies, unfinished_call, whole_text

# Markup is stripped from this raw head, so it leaves room for links and
# tables to collapse and still fill the excerpt, and a long answer never
# reaches the patterns whole.
_HEAD_CHARS = 800
#: The most of an answer ``plain_excerpt`` reads; a caller reading the answer
#: from the database can cut it one past this and lose nothing.
EXCERPT_RAW_CHARS = 1200
# The rest of the line the head ends in and the line after it, where the
# dashes stand that tell a table's header from text with pipes of its own.
_HEAD_END = re.compile(r".*\n?.*")
_EXCERPT_CHARS = 320

# Stands for a table's cell border until the last rules, which keep a cell
# holding "-" or "#" from reading as a list item or a heading meanwhile.
_CELL = "\x00"


def _mark_cells(rows: str) -> str:
    return re.sub(r"(?<!\\)\|", _CELL, rows).replace("\\|", "|")


# Line-anchored rules match within a line, [ \t] rather than \s, so a rule
# never reaches across a line break into the next line's markup. The table
# rule is the exception: only the dashes under its header tell a table from
# text that has pipes of its own, such as "A|OK|851".
_MD_RULES: list[tuple[re.Pattern[str], str | Callable[[re.Match[str]], str]]] = [
    (re.compile(r"^[ \t]*(```|~~~).*?(?:^[ \t]*\1[^\n]*$|\Z)", re.M | re.S), " "),
    (re.compile(r"</?[A-Za-z][^>]*>"), " "),
    (re.compile(r"!\[([^\]]*)\]\([^)]*\)"), r"\1"),
    (re.compile(r"\[([^\]]+)\](?:\([^)]*\)|\[[^\]]*\])"), r"\1"),
    (re.compile(r"^[ \t]*>[> \t]*", re.M), ""),
    # A header line, its dashes (which hold a pipe, or they underline a
    # heading), and the rows down to a blank line, a list item or a heading.
    (
        re.compile(
            r"^(.*)\n(?=.*\|)[ \t]*\|?[ \t]*:?-+:?[ \t]*(?:\|[ \t]*:?-+:?[ \t]*)*\|?[ \t]*$"
            r"((?:\n(?=.*\S)(?![ \t]*(?:[-*+]|\d+[.)]|#{1,6})[ \t]).*)*)",
            re.M,
        ),
        lambda table: _mark_cells(table[1] + table[2]),
    ),
    (re.compile(r"^[ \t]*([-*_])(?:[ \t]*\1){2,}[ \t]*$", re.M), " "),
    (re.compile(r"^[ \t]{0,3}#{1,6}[ \t]+|[ \t]+#+[ \t]*$", re.M), ""),
    (re.compile(r"^[ \t]*[-*+][ \t]+", re.M), ""),
    (re.compile(r"`([^`]*)`"), r"\1"),
    (re.compile(r"(\*\*|__|~~)(?=\S)(.+?)(?<=\S)\1"), r"\2"),
    (re.compile(r"(?<!\w)([*_])(?=\S)(.+?)(?<=\S)\1(?!\w)"), r"\2"),
    (re.compile(rf"[\s{_CELL}]+"), " "),
]


def plain_excerpt(answer: str) -> str:
    """Flatten an answer's markdown head to one line for a list card.

    Fenced code is dropped rather than flattened: a card reads the prose, and
    a code body collapsed onto one line is noise.
    """
    head = answer[:_HEAD_CHARS] + _HEAD_END.match(answer, _HEAD_CHARS, EXCERPT_RAW_CHARS)[0]
    truncated = len(answer) > len(head)
    # Unescaped first, so an escaped tag is stripped like a literal one
    # rather than turning into markup after the stripping.
    text = html.unescape(head).replace("\r\n", "\n")
    for pattern, repl in _MD_RULES:
        text = pattern.sub(repl, text)
    text = text.strip()
    if len(text) <= _EXCERPT_CHARS and not truncated:
        return text
    cut = text[:_EXCERPT_CHARS]
    space = cut.rfind(" ")
    if space > _EXCERPT_CHARS // 2:
        cut = cut[:space]
    return cut.rstrip(" ,;:-") + "…" if cut else ""


class RunAnswer(NamedTuple):
    """What a completed run said: ``text``, the last text its agent wrote,
    or in a bot's conversation the messages it posted there, and ``sent``,
    the text of the ``send_message`` it ended on."""

    text: Optional[str] = None
    sent: Optional[str] = None


# What a run may call after sending its result: looking up where to send,
# and sending again. Any other call after a send makes that send an update
# along the way. The lookup is `la message targets`; runs from before it
# hold the list_message_targets tool it replaced.
_MESSAGING_TOOLS = frozenset({"send_message", "list_message_targets"})
# One command on one line: a newline between words would start another.
# Under any of the program's names, with its errors read too or not.
_TARGETS_LOOKUP = re.compile(
    r"([a-z][a-z0-9-]*)[ \t]+message[ \t]+targets(?:[ \t]+--json)?(?:[ \t]+2>&1)?"
)


def _looks_up_targets(call: dict[str, Any], recorded: str | None = None) -> bool:
    """Whether the call is the Bash tool running `la message targets` and
    nothing else."""
    args = call.get("args")
    command = args.get("command") if isinstance(args, dict) else None
    if call.get("name") != "Bash" or not isinstance(command, str):
        return False
    match = _TARGETS_LOOKUP.fullmatch(command.strip())
    return match is not None and (match[1] in RECORDED_CLI_NAMES or match[1] == recorded)

# Calls that are no work of the run's: the plan's close-out marks steps after
# the answer, and a plan update anywhere only says where the work stands.
_NOT_WORK = frozenset({PLAN_TOOL_NAME})


def _result_sent(
    messages: list[Any], posted: Optional[Collection[Any]] = None
) -> Optional[tuple[Any, str]]:
    """The call id and text of the send a run ended on: its last
    ``send_message`` call with text, whether it went out or not, since a
    chat it didn't reach is owed the result the agent wrote for it. A call
    that sent only files is passed over. None when the run did other work
    after its last send: that send was an update along the way, and the
    answer is the result. The id tells a post here from a send elsewhere
    with the same words.

    ``posted`` holds the calls that posted in a bot's conversation, given for
    a run that posted there: a call with no target was then a post here, the
    result only if it posted. One the tool refused reached no one, so it is
    passed over too."""
    for message in reversed(messages):
        if not isinstance(message, AIMessage):
            continue
        programs = message.response_metadata.get(CLI_CALLS_KEY)
        for call in reversed(message.tool_calls or []):
            if unfinished_call(message, call.get("id")):
                continue  # Refused with its text half written: it did nothing.
            name = call.get("name")
            recorded = programs.get(call.get("id")) if isinstance(programs, dict) else None
            if name in _NOT_WORK or _looks_up_targets(call, recorded):
                continue
            if name not in _MESSAGING_TOOLS:
                return None
            if name != "send_message":
                continue
            args = call.get("args")
            text = args.get("text") if isinstance(args, dict) else None
            if not (isinstance(text, str) and text.strip()):
                continue
            target = args.get("target")
            here = not (isinstance(target, str) and target.strip())
            if posted is not None and here and call.get("id") not in posted:
                continue
            return call.get("id"), text
    return None


def _written(message: AIMessage) -> str:
    """The prose of a reply; empty when it has none."""
    from src.server.utils.assistant_content import visible_ai_content

    written, _, _ = visible_ai_content(message)
    if not (written and written.strip()):
        return ""
    # The chats it goes to have no sandbox: the images show as their captures.
    return resolve_image_paths(written, recorded_images(message))


async def read_run_answer(thread_id: str, run_id: str) -> RunAnswer:
    """What the run said: the last text its agent wrote, and the text of the
    send it ended on. Both are None when it has none. A run in a bot's
    conversation that posted messages there said those, a blank line apart,
    as the chat shows its reply; its own text is closing prose the chat hides.

    A run that sends its result writes something else last, such as a line
    saying where it sent it, so the send is the result a chat it didn't
    reach is handed.

    The run's own turn is read, found by its run: the thread can take another
    turn before the settle runs, and the newest turn is then that one's, not
    the run's. Only that turn is materialized. Background subagents
    checkpoint under their own ``task:`` namespaces, so these messages are
    the agent's own. A failed read raises: the caller knows whether the
    answer only heads a list or is what the chats its agent didn't reach are
    handed.
    """
    from src.server.services.history.committed import posted_in, reply_text
    from src.server.services.history.reader import CheckpointHistoryReader
    from src.server.utils.assistant_content import is_close_out_reply

    turn = await CheckpointHistoryReader.get_instance().aget_run_turn(thread_id, run_id)
    if turn is None:
        return RunAnswer()
    if posted := posted_in(turn.messages):
        posted_ids = dict(posted)
        sent = _result_sent(turn.messages, posted_ids)
        # A run that ended on a post here gave its reply as all its posts:
        # the chats are owed the whole of it, not its last message.
        if sent is not None and sent[0] in posted_ids:
            sent = None
        return RunAnswer(
            text=reply_text([text for _, text in posted], ""),
            sent=sent[1] if sent else None,
        )
    sent = _result_sent(turn.messages)
    written_by_agent = [r for r in replies(turn.messages) if not is_close_out_reply(r[-1])]
    text = next((said for r in written_by_agent if (said := whole_text(r, _written))), "")
    # The last reply says how the run ended, whichever one has the words.
    if written_by_agent:
        text = noted_text(written_by_agent[0][-1], text)
    return RunAnswer(text=text or None, sent=sent[1] if sent else None)
