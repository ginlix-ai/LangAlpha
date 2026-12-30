"""A thread's output: the reply each of its latest runs committed, one labeled block per run.

``GET /api/v1/threads/{id}/output`` serves it, which ``la threads output``
prints; the Chief of Staff reads its analysts' threads that way. A run's
reply is its text, except a bot's turn that posted messages, which replies
with them as the chat shows it (``committed.reply_text``), live or settled,
and one the chat draws nothing of, which has none. Relative file
links are qualified with their workspace, so the reader resolves them in the
right folder from anywhere. A fork made from a snapshot of another thread
holds no runs before its own, so a read that reaches past them says where
they are.
"""

import functools
import json
import logging
import re
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone as dt_timezone
from typing import Any, NamedTuple
from urllib.parse import quote, unquote

from harness.core.paths import WSREF_PREFIX, computer_roots
from src.llms.model_identity import model_label
from src.llms.reply_end import EarlyEnd
from src.server.database.computer import get_computer_for_workspace
from src.server.database.conversation.responses import get_recent_responses_for_thread
from src.server.database.conversation.threads_read import get_thread_by_id
from src.server.database.runs import lifecycle as tl_db
from src.server.services.forks.model import ForkLineage
from src.server.services.history.committed import (
    CommittedTexts,
    posted_messages,
    read_committed_texts,
    reply_text,
)
from src.server.services.runs.stream_writer import stream_key
from src.server.services.thread_handles import shown
from src.server.contracts.handoff_keys import report_back_thread_of
from src.server.contracts.status import drew_nothing
from src.server.contracts.wakeup_clock import Zone, user_zone_of
from src.utils.cache.redis_cache import get_cache_client

logger = logging.getLogger(__name__)

MAX_OUTPUT_CHARS = 8000

# Ceiling on how many turns a single read pulls from the DB (output is
# truncated to MAX_OUTPUT_CHARS regardless).
_MAX_HISTORY_TURNS = 50

# When the default single-turn read lands on a text-less newest turn (tool-only
# / chart-only), look back this many turns for the most-recent turn with text.
_EMPTY_LATEST_FALLBACK_TURNS = 5

# Inserted between turns when more than one turn is returned.
_TURN_SEPARATOR = "\n\n---\n\n"

# How a run's label words its stored status. A run that stopped on a question
# or an approval card is waiting on the user, not finished.
_REPLY_END: dict[EarlyEnd, str] = {
    "length": "reply cut off at the model's output limit",
    "refusal": "the model declined to finish its reply",
}
_RUN_STATUS = {
    "in_progress": "still running",
    "completed": "completed",
    "error": "failed",
    "cancelled": "stopped",
    "interrupted": "waiting on the user",
}

# Destinations worth rewriting into a workspace reference. Deliberately
# narrower than the web client, which treats any relative link as a file
# (`filePaths.isFilePath`) and leaves the panel to resolve the name: this text
# lands in the reading agent's thread and stays there, so it only claims
# destinations that look like files. Every extension the client's own tables
# name as one belongs here -- `filePaths.KIND_BY_EXT` (what a deliverable card
# can show) and `filePanel/fileMeta` (what the panel lists and offers to
# download) -- because a deliverable link left unqualified resolves against
# Home, which holds none of these files.
_FILE_EXTS = (
    r"md|markdown|txt|pdf|doc|docx|odt|rtf|"
    r"py|js|jsx|ts|tsx|html|htm|css|sh|bash|sql|r|rb|go|rs|java|ipynb|pptx|ppt|key|"
    r"csv|tsv|json|jsonl|yaml|yml|xml|toml|ini|cfg|log|env|xlsx|xlsm|xls|"
    r"png|jpg|jpeg|gif|svg|webp|bmp|"
    r"numbers|pages|"
    r"parquet|feather|pkl|pickle|npy|npz|h5|hdf5|db|sqlite|"
    r"mp3|wav|mp4|mov|webm|"
    r"zip|tar|tgz|gz|bz2|xz|7z|rar"
)

# A markdown link or image and its destination, bare or in angle brackets.
# A bare destination carries one level of balanced parens, as CommonMark says and
# the client's own `normalizeFileRefs.LINK_DEST_RE` already reads -- `report(1).pdf`
# is a real deliverable name. A title or a URL fails the file test below.
# A bare destination holds no angle bracket either, so an unclosed `<a.jsonl`
# fails to match rather than matching bare and losing its last character to the
# closing-bracket strip -- `.jsonl` shortened to `.json` is another live
# extension, so that link would have resolved to a different real file.
# The label is bounded because it is unanchored: on a run of `[` with no `]`,
# an unbounded `[^\]\n]*` rescans to the end of the line from every one of
# them, and this runs synchronously on a whole turn of agent text inside an
# async handler. 512 is past any real link label.
# A destination may carry a CommonMark title, which is not part of the path. The
# title cannot be found by cutting at the first space, because a bare
# `results/Q3 deck.pptx` is a name the agent really writes and the bracketed form
# above exists to keep it: the quote or paren is the only signal. So the
# destination stops as early as it can and the title rides in the closing group,
# which `_rewrite` already emits untouched. Left unqualified, a titled link is
# not safely ignored the way a URL is -- the parser hands the client the bare
# path, which then resolves against Home and opens nothing.
# The title starts only where a run of whitespace does, or one character into
# a destination that opens with whitespace: the lazy destination reaches that
# point first, and a title tried again from deeper in the run would rescan the
# rest of it each time, quadratic on an unclosed destination.
_DEST = r"<[^<>\n]+>|(?:[^()<>\n]|\([^()<>\n]*\))+?"
_TITLE = r"""(?:(?:(?<![ \t])|(?<=\]\([ \t]))[ \t]+(?:"[^"\n]*"|'[^'\n]*'|\([^()\n]*\)))?"""
_MD_LINK_RE = re.compile(r"(!?\[[^\]\n]{0,512}\]\()(" + _DEST + r")(" + _TITLE + r"\))")

# Fenced blocks and inline code spans: shown, not read. A link inside one is
# syntax the reply is displaying, so splicing a workspace id into it corrupts
# what the reader copies out, and the reader's thread keeps this text, so the
# corruption outlives the turn. The web client splits the same way before its
# own rewrites (`markdownSegments.mapOutsideCode`).
# A closing fence only has to be *at least* as long as the opener, so the
# closer is the opener plus any further run of its own character. Repeating
# the whole opener instead would accept only multiples of its length, and a
# three-backtick block closed by four would swallow the rest of the turn.
# An inline span is delimited by a whole run of backticks and closes on the
# next run of the same length, which is why both delimiters are fenced off by
# lookarounds: a run is only a delimiter if nothing longer contains it. Reading
# one backtick at a time instead paired the inner run of `` `[r](a.md)` `` with
# itself and handed the link in between to the rewrite, so an agent showing the
# citation syntax got a workspace id spliced into the example it was showing.
_CODE_RE = re.compile(
    r"^[ \t]*(?P<fence>(?P<fchar>[`~])(?P=fchar){2,})[^\n]*\n"
    r".*?(?:^[ \t]*(?P=fence)(?P=fchar)*[ \t]*$|\Z)"
    r"|(?<!`)(?P<tick>`+)(?!`)[^\n]*?(?<!`)(?P=tick)(?!`)",
    re.MULTILINE | re.DOTALL,
)


def _map_outside_code(text: str, rewrite) -> str:
    """Apply `rewrite` to the prose of `text`, leaving code spans untouched."""
    out: list[str] = []
    last = 0
    for m in _CODE_RE.finditer(text):
        out.append(rewrite(text[last : m.start()]))
        out.append(m.group(0))
        last = m.end()
    out.append(rewrite(text[last:]))
    return "".join(out)

# Path separators, encoded or not: `..%2f..%2f` climbs exactly as `../../` does.
_SEP_RE = re.compile(r"/|%2[fF]")

# The place inside a file a reference points at, in its `:line` forms:
# :line, :start-end, :line:col. The `#fragment` and `?query` forms are read by
# `_split_location`.
_LINE_LOCATION_RE = re.compile(r":\d+(?:-\d+|:\d+)?$")


@functools.lru_cache(maxsize=64)
def _roots_re(roots: tuple[str, ...]) -> re.Pattern[str]:
    """Any of ``roots`` in every spelling, with or without a `file://` scheme.

    A link is tested before it is decoded, so a root with characters that
    travel percent-encoded matches in that spelling too, the one the client's
    ``ownRootPatterns`` reads (``encodeURIComponent`` per segment).
    """
    spellings = dict.fromkeys(
        spelling
        for r in roots
        for spelling in (r, "/".join(quote(s, safe="!*'()") for s in r.split("/")))
    )
    alternation = "|".join(re.escape(s) for s in spellings)
    return re.compile(f"^(?:file://)?(?:{alternation})/", re.IGNORECASE)


class _Placement(NamedTuple):
    """Where a workspace's files are: its computer's root, None when it is on
    none, and its folder there; and where they were: the roots of the
    computers it moved off and the names its folder had."""

    root: str | None = None
    previous_roots: Sequence[str] = ()
    folder: str | None = None
    previous_folders: Sequence[str] = ()


def _without_root(path: str, where: _Placement) -> str:
    """``path`` without the computer root it is spelled under, current or legacy.

    The current root is the workspace's own computer's: a computer whose user
    cannot create the stock root keeps its workspaces under another one, and
    its analyst spells that out in an absolute link like any other. A turn
    from before a move spells its links under a root the workspace left,
    where only a path through its folder, by any name it had, is its own; the
    folder goes with that root, and the rest of the root held its siblings.
    A path through the current folder reads as the current one first, and
    without it, as the server's file routes and the client read it.
    """
    here = _roots_re(computer_roots(where.root)).match(path)
    rest = path[here.end() :] if here else None
    if rest is not None and where.folder:
        first, _, inside = rest.partition("/")
        if unquote(first) == where.folder:
            return inside
    names = {n.casefold() for n in (where.folder, *where.previous_folders) if n}
    left = {r.rstrip("/") for r in where.previous_roots} - {""}
    for root in sorted(left, key=len, reverse=True):
        there = _roots_re((root,)).match(path)
        if there:
            first, _, inside = path[there.end() :].partition("/")
            if unquote(first).casefold() in names:
                return inside
    return path if rest is None else rest


_BARE_DOMAIN_RE = re.compile(r"^www\.", re.IGNORECASE)
_FILE_NAME_RE = re.compile(r"\.(?:" + _FILE_EXTS + r")$", re.IGNORECASE)
# A colon introduces a scheme only before the first slash, which is the rule
# every URL reader on the client uses too (react-markdown's `defaultUrlTransform`
# and `hast-util-sanitize`). Rejecting every colon also rejected
# `results/Q3:final.pdf`, a name the sandbox allows and the resolver accepts, so
# the link went out unqualified and opened nothing in Home.
_SCHEME_RE = re.compile(r"^[^/]*:")


def _split_location(path: str) -> tuple[str, str]:
    """A reference split into the file and everything trailing it.

    A destination is a URL, so `#` opens the fragment and `?` the query, each
    at its first occurrence. That is the reading `agentPaths.normalizeAgentHref`
    does on the other side of the wire, and a name carrying either character
    travels percent-encoded, so `results/issue%231.md` arrives here whole and
    the client decodes it after the split. Reading a literal `#` as part of a
    name instead would make this the only reader in the chain that disagrees
    with the markdown its own client renders.

    Whitespace marks nothing, which is the half worth spelling out: the panel's
    `findHeadingIndex` matches a heading as written and not only as a slug, so
    `report.md#Valuation Assumptions` is a reference it opens. Cutting at the
    space left a head ending in `Assumptions`, which is no file, and the link
    went out unqualified, to resolve in Home, which does not hold it.
    """
    tail = ""
    # `#` first: everything after it is fragment, a `?` inside it included, so
    # the query pass then reads only what really precedes the fragment.
    for mark in ("#", "?"):
        cut = path.find(mark)
        if cut != -1:
            path, tail = path[:cut], path[cut:] + tail
    line = _LINE_LOCATION_RE.search(path)
    return (path[: line.start()], line.group(0) + tail) if line else (path, tail)


def _qualify_file_paths(
    text: str,
    workspace_id: str,
    root: str | None = None,
    previous_roots: Sequence[str] = (),
    folder: str | None = None,
    previous_folders: Sequence[str] = (),
) -> str:
    """Rewrite workspace file links to __wsref__/{workspace_id}/path.

    Transforms:
        [report.md](t/report.md) → [report.md](__wsref__/{wid}/t/report.md)
        [model](./model.py:42)        → [model](__wsref__/{wid}/model.py:42)
        [deck](<t/Q3 deck.pptx>) → [deck](<__wsref__/{wid}/t/Q3 deck.pptx>)

    The text is read from Home, which holds none of these files, so
    every relative file link has to carry where it lives, bare names included.
    A path-based prefix survives HTML sanitizers that strip unknown protocols.
    URLs, in-page anchors, paths outside the workspace and already-qualified
    links are left as written.
    """
    if not workspace_id or not text:
        return text
    where = _Placement(root, previous_roots, folder, previous_folders)

    def _rewrite(m: re.Match) -> str:
        prefix, dest, suffix = m.group(1), m.group(2), m.group(3)
        bracketed = dest.startswith("<")
        # `file_refs.clean_path` folds separators before it judges a path, so
        # the guards below read the same string the resolver will, or this
        # mints a reference that resolver then refuses.
        path = (dest[1:-1] if bracketed else dest).strip().replace("\\", "/")
        path, tail = _split_location(path)
        path = _without_root(path, where)
        while path.startswith("./"):
            path = path[2:]
        if (
            not path
            or path.startswith(("/", "#", f"{WSREF_PREFIX}/"))
            or _SCHEME_RE.match(path)
            # A destination that climbs out of the working directory names no
            # workspace file, and `file_refs.clean_path` refuses one, so
            # qualifying it would mint a reference the resolver rejects.
            or ".." in _SEP_RE.split(path)
            # A scheme-less bare domain is a link out, not a file. The client
            # says so itself (`filePaths.isFilePath`), but reads the `__wsref__`
            # prefix first, so a qualified one arrives already claimed.
            or _BARE_DOMAIN_RE.match(path)
            or not _FILE_NAME_RE.search(path)
        ):
            return m.group(0)
        qualified = f"{WSREF_PREFIX}/{workspace_id}/{path}{tail}"
        if bracketed or any(c.isspace() for c in qualified):
            qualified = f"<{qualified}>"
        return f"{prefix}{qualified}{suffix}"

    return _map_outside_code(text, lambda prose: _MD_LINK_RE.sub(_rewrite, prose))


def _parse_sse_string(raw: str) -> tuple[str, dict] | None:
    """Parse a raw SSE string into (event_type, data_dict).

    Raw SSE format: "id: 42\\nevent: message_chunk\\ndata: {...}\\n\\n"

    Args:
        raw: Raw SSE string from Redis

    Returns:
        Tuple of (event_type, data_dict) or None if parsing fails
    """
    try:
        event_type = ""
        data_str = ""

        for line in raw.split("\n"):
            line = line.strip()
            if line.startswith("event:"):
                event_type = line[len("event:"):].strip()
            elif line.startswith("data:"):
                data_str = line[len("data:"):].strip()

        if not event_type or not data_str:
            return None

        data = json.loads(data_str)
        return (event_type, data)
    except (json.JSONDecodeError, ValueError, AttributeError):
        return None


_TRUNCATED = "\n\n[truncated — full output available in workspace]"


def _truncate_single(text: str) -> str:
    """Head-truncate one turn's text to ``MAX_OUTPUT_CHARS`` (keeps the start)."""
    if len(text) <= MAX_OUTPUT_CHARS:
        return text
    return text[:MAX_OUTPUT_CHARS] + _TRUNCATED


def _truncate_within(text: str, size: int) -> str:
    """``text`` head-truncated so that it, marker included, fits ``size``."""
    if len(text) <= size:
        return text
    return text[: max(size - len(_TRUNCATED), 0)] + _TRUNCATED


def _join_recent_turns(turn_texts: list[str]) -> str:
    """Join turn texts oldest -> newest, capped at ``MAX_OUTPUT_CHARS``.

    Turn boundaries are known from the list (not rediscovered by scanning the
    joined text), so a turn whose own markdown contains ``---`` is never
    mistaken for a separator. When the cap is exceeded, whole older turns are
    dropped from the front so the most-recent turns survive; the newest turn is
    head-truncated if it alone overflows. A banner notes any dropped turns.
    """
    turn_texts = [t for t in turn_texts if t]
    if not turn_texts:
        return ""

    joined = _TURN_SEPARATOR.join(turn_texts)
    if len(joined) <= MAX_OUTPUT_CHARS:
        return joined

    # Keep the newest turns that fit, always retaining at least the newest one.
    kept: list[str] = []
    total = 0
    for text in reversed(turn_texts):
        extra = len(text) + (len(_TURN_SEPARATOR) if kept else 0)
        if kept and total + extra > MAX_OUTPUT_CHARS:
            break
        kept.append(text)
        total += extra
    kept.reverse()

    body = _truncate_single(_TURN_SEPARATOR.join(kept))
    if len(kept) < len(turn_texts):
        body = (
            "[earlier turns truncated — full output available in workspace]\n\n"
            + body
        )
    return body


async def _placement(workspace_id: str) -> _Placement:
    if not workspace_id:
        return _Placement()
    computer = await get_computer_for_workspace(workspace_id) or {}
    return _Placement(
        computer.get("root_dir"),
        tuple(computer.get("previous_root_dirs") or ()),
        computer.get("dir_name"),
        tuple(computer.get("previous_dir_names") or ()),
    )


class ThreadOutput(NamedTuple):
    workspace_id: str | None
    #: ``running`` while a turn streams, else the thread's stored status.
    status: str
    text: str


async def extract_text_from_thread(
    thread_id: str, turns: int = 1, timezone: str = "UTC"
) -> ThreadOutput | None:
    """Extract the text each run of a thread committed, one labeled block per run.

    Reads from Redis if the thread is actively running, otherwise reads
    from the database: each settled run's text comes from its turn slice.
    None when the thread is gone.

    Args:
        thread_id: The conversation thread ID
        turns: How many of the most-recent turns to include. 1 (default) =
            only the latest turn; N > 1 = the last N turns; <= 0 = the full
            thread history. The window applies to the persisted record; while
            a turn is actively streaming, only that live turn is returned.
        timezone: The user's IANA zone, which the run labels state times in.
    """
    thread = await get_thread_by_id(thread_id)
    if not thread:
        return None

    workspace_id = str(thread["workspace_id"]) if thread.get("workspace_id") else ""
    zone = user_zone_of(timezone)
    where = await _placement(workspace_id)

    # The ledger routes live-vs-settled (v4 2.4): an in_progress row means
    # the turn is still streaming into Redis on SOME worker; anything else
    # reads the finalized turns from the DB.
    active_run = await tl_db.get_active_run(thread_id)
    if active_run is not None:
        status = "running"
    else:
        status = thread.get("current_status", "unknown")

    # Qualify relative file paths with workspace context so the Chief of Staff
    # (and its frontend) can resolve them across workspaces, then cap length.
    if active_run is not None:
        # The active stream is always a single live turn — read the ledger
        # row's run stream directly. Resolving through local BTM state can
        # pick a retained terminal LocalRunExecution from a prior run on this worker
        # while the live run executes elsewhere (v4 2.4c review F6).
        text = await _extract_from_redis(
            thread_id, str(active_run["conversation_response_id"])
        )
        handles = await _handles([active_run], None)
        text = _truncate_single(
            _run_block(
                active_run,
                _qualify_file_paths(text, workspace_id, *where),
                zone,
                handles,
            )
        )
    else:
        runs = await _runs_to_read(thread_id, turns)
        lineage = ForkLineage.of(thread.get("metadata"))
        handles = await _handles(runs, lineage)
        blocks = [
            _run_block(
                run,
                _qualify_file_paths(run["main_text"], workspace_id, *where),
                zone,
                handles,
            )
            for run in runs
        ]
        if turns == 1 and len(blocks) == 2:
            # A newest run with no text, read with the last run that had some:
            # that run's text is what the read is for, so it is cut to the
            # room the newest run's label leaves rather than dropped whole.
            room = MAX_OUTPUT_CHARS - len(blocks[1]) - len(_TURN_SEPARATOR)
            blocks[0] = _truncate_within(blocks[0], room)
        text = _join_recent_turns(blocks)
        if lineage is not None and _reaches_borrowed(lineage, runs):
            line = _forked_from_line(lineage, handles)
            text = f"{line}\n\n{text}" if text else line

    return ThreadOutput(workspace_id=workspace_id or None, status=status, text=text)


def _reaches_borrowed(lineage: ForkLineage, runs: list[dict[str, Any]]) -> bool:
    """Whether a read of a snapshot fork reached its first own turn, past
    which its runs are the source's: it read none, or its oldest is there."""
    borrow = lineage.borrow
    if borrow is None or not borrow.ancestors:
        return False
    return not runs or (runs[0].get("turn_index") or 0) <= borrow.turn_base


async def _handles(runs: list[dict[str, Any]], lineage: ForkLineage | None) -> dict[str, str]:
    """The handles of the threads the output names: a fork's source and
    the analysts its runs report on."""
    from src.server.services.thread_handles import handles

    ids = [str(lineage.thread_id)] if lineage is not None else []
    for run in runs:
        metadata = run.get("metadata")
        if isinstance(metadata, dict) and (analyst := report_back_thread_of(metadata)):
            ids.append(str(analyst))
    return await handles(ids) if ids else {}


def _forked_from_line(lineage: ForkLineage, handles: Mapping[str, str] | None = None) -> str:
    """Where a snapshot fork's turns before its own are: the first
    ``turn_base`` turns of the thread it was forked from. The cut, not the
    fork's time, bounds them: that chat's later turns may predate the fork."""
    assert lineage.borrow is not None
    kept = lineage.borrow.turn_base
    source = shown(lineage.thread_id, handles or {})
    return (
        f"[This chat carries on from the first {kept} turns of chat "
        f"{source}, which it was forked from, and holds only its own "
        f"turns after them. `la threads output {source} --turns N` "
        f"prints that chat's newest N turns; any after its first {kept} are not "
        "part of this one.]"
    )


def _run_block(
    run: dict[str, Any], text: str, zone: Zone, handles: Mapping[str, str] | None = None
) -> str:
    """One run's text under a line saying which run it is and how it ended.

    Without the line, the text of an earlier run reads as the newest run's, a
    run that wrote nothing vanishes, and a report-back on an analyst's run
    reads as another attempt at the work.
    """
    started = run.get("created_at")
    if isinstance(started, str):
        started = datetime.fromisoformat(started)
    if isinstance(started, datetime):
        if started.tzinfo is None:
            started = started.replace(tzinfo=dt_timezone.utc)
        parts = [f"Run started {started.astimezone(zone):%Y-%m-%d %H:%M %Z}"]
    else:
        parts = ["Run"]
    status = str(run.get("status") or "")
    parts.append(_RUN_STATUS.get(status, status or "status unknown"))
    if end := run.get("reply_end"):
        parts.append(_REPLY_END[end])
    metadata = run.get("metadata")
    # The model the run was admitted on: a fallback may have written its text.
    if isinstance(metadata, dict) and (model := metadata.get("llm_model")):
        parts.append(f"started on {model_label(model)}")
    if (attempt := run.get("attempt_no") or 1) > 1:
        parts.append(f"attempt {attempt} of the same request")
    if isinstance(metadata, dict) and (
        analyst := report_back_thread_of(metadata)
    ):
        parts.append(f"a report-back on analyst thread {shown(analyst, handles or {})}")
    if not text:
        parts.append("no text yet" if status == "in_progress" else "no text")
    label = "[" + ", ".join(parts) + "]"
    return f"{label}\n{text}" if text else label


async def _extract_from_redis(thread_id: str, run_id: str) -> str:
    """Extract the live run's reply from Redis SSE event buffer: the
    messages it has posted so far, else its text.

    Reads the tail of the per-run Redis Stream
    (``workflow:stream:{tid}:{run_id}``) for the caller-resolved *run_id*
    (the ledger-active row — authoritative on every worker). XREVRANGE
    with COUNT yields the most-recent 500 entries cheaply, then we
    reverse to chronological order to mirror the old RPUSH semantics.
    """
    key = stream_key(thread_id, run_id)

    try:
        cache = get_cache_client()
        if not getattr(cache, "enabled", False) or cache.client is None:
            return ""
        entries = await cache.client.xrevrange(key, count=500)
    except Exception as e:
        logger.error(f"Failed to read Redis events for thread {thread_id}: {e}")
        return ""

    chunks: list[str] = []
    events: list[dict[str, Any]] = []
    # XREVRANGE returns newest first; reverse so chunks concatenate in order.
    for _entry_id, fields in reversed(entries or []):
        raw = fields.get(b"event")
        if raw is None:
            continue
        try:
            raw_str = raw.decode("utf-8") if isinstance(raw, bytes) else raw
        except UnicodeDecodeError:
            continue
        parsed = _parse_sse_string(raw_str)
        if parsed is None:
            continue
        event_type, data = parsed
        if event_type in ("tool_calls", "tool_call_result"):
            events.append({"event": event_type, "data": data})
        elif (
            event_type == "message_chunk"
            and isinstance(data, dict)
            and data.get("content_type") == "text"
        ):
            content = data.get("content", "")
            if content:
                chunks.append(content)

    return reply_text(posted_messages(events), "".join(chunks))


async def _with_main_text(
    thread_id: str, runs: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Copies of ``runs`` each carrying ``main_text``, the reply the turn
    committed (``CommittedTexts.replies``), and ``reply_end`` where that reply
    stopped short. A run with no committed text to
    read has none."""
    if not runs:
        return []
    # A turn the chat draws nothing of has no reply, whatever prose it wrote.
    told = {
        str(run["conversation_response_id"]): run.get("turn_index")
        for run in runs
        if not drew_nothing(run)
    }
    read = await read_committed_texts(thread_id, told) if told else CommittedTexts({}, frozenset())
    return [
        {
            **run,
            "main_text": read.replies.get(rid := str(run["conversation_response_id"]), ""),
            "reply_end": read.ends.get(rid),
        }
        for run in runs
    ]


async def _runs_to_read(thread_id: str, turns: int = 1) -> list[dict[str, Any]]:
    """The settled runs to show, oldest -> newest, for the most-recent ``turns`` turns.

    ``turns == 1`` is the newest run, plus the newest earlier run that has
    text when it has none (a tool-only or chart-only turn), so an empty read
    is not mistaken for "the agent produced nothing". ``turns > 1`` reads the
    last ``turns`` turns and ``<= 0`` recent history, clamped to
    ``_MAX_HISTORY_TURNS``; a run without text stays in, labeled as such. Read
    failures propagate so the caller surfaces an error instead of an empty,
    success-looking result.
    """
    if turns != 1:
        limit = _MAX_HISTORY_TURNS if turns <= 0 else min(turns, _MAX_HISTORY_TURNS)
        return await _with_main_text(
            thread_id, await get_recent_responses_for_thread(thread_id, limit=limit)
        )

    # Hot path is limit=1; a text-less newest run pays one wider read.
    runs = await _with_main_text(
        thread_id, await get_recent_responses_for_thread(thread_id, limit=1)
    )
    if not runs or runs[0]["main_text"]:
        return runs
    window = await _with_main_text(
        thread_id,
        await get_recent_responses_for_thread(
            thread_id, limit=_EMPTY_LATEST_FALLBACK_TURNS
        ),
    )
    if not window:
        return runs
    newest = window[-1]
    if newest["main_text"]:  # a newer run settled between the reads
        return [newest]
    for run in reversed(window[:-1]):
        if run["main_text"]:
            return [run, newest]
    return [newest]
