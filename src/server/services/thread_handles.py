"""Thread handles (``launch-plan-4821``): drawing them and resolving them.

A thread's handle is one to three lowercase ASCII words saying its subject,
plus a random number drawn here: four digits, five or six once the words are
crowded. The title call writes the words (``thread_title``); a thread with
none yet gets a placeholder, ``thread-4821``, which the words replace once
and which keeps resolving after. After that the handle never changes, not
when the title is edited, so a handle given out points at its thread for
good.

These issue handles, and nothing else does; a read never writes:

- the title call, with the words it wrote (:func:`write_words`);
- whoever makes a thread no title call will name (:func:`issue_new`): one
  made with a title of its own (by its caller, an automation, a bot), a
  fork, and one whose first message has no words to title it by;
- :func:`handle_now`, for the one surface that must show a handle at once:
  a hand-off's result, and ``GET /threads/by-handle`` with a wait.

All but the title call slug words from a title only once it is the
thread's own (:func:`words_for`); an untitled thread, or one still awaiting
its first real title, gets a placeholder the title call replaces. Threads
from before handles got theirs once, in migration 173.

A thread is left without a handle only when its title call was lost before
landing (its process died; it has no generated title either), when it was
made while the switch was off, or when the write where it was made failed.
It shows by its id, which every surface and tool accepts, and
:func:`handle_now` draws it one wherever a surface asks. By the user's
ruling nothing standing heals these.

The ``thread_handles`` switch gates issuance alone. Handles already given
are read and resolved whatever it says, so one given out keeps working.

:func:`resolve` is the only place a handle becomes a thread id. It answers
only a thread the caller may see, so a handle never reaches further than
the thread's id would.
"""

from __future__ import annotations

import asyncio
import logging
import re
import secrets
import unicodedata
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional

from src.server.contracts.message_refs import (
    in_another_chat,
    message_ref,
    no_message_id,
    quoted_ref,
)
from src.server.database import thread_handles as db
from src.server.utils.pg_sanitize import normalize_uuid

logger = logging.getLogger(__name__)

#: The deployment's switch for issuing handles, on unless config.yaml turns
#: it off.
FEATURE = "thread_handles"

#: The words of a handle: at most this many characters, hyphens included.
WORDS_MAX_CHARS = 24
WORDS_MAX_PARTS = 3
#: The words of a thread that has none yet.
PLACEHOLDER_WORDS = "thread"

#: A handle as it is stored: words, then the drawn number.
HANDLE_PATTERN = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*-[0-9]{4,}$")

#: How long a surface that needs a new thread's handle waits for its title
#: call's words before it takes a placeholder.
HANDLE_WAIT_S = 5.0
_AWAIT_POLL_S = 0.15

#: Words a title's slug leaves out: they say nothing of its subject.
_SLUG_SKIP = frozenset(
    "a an and are as at be by can could do does for from how i in is it its me "
    "my of on or our please the this to vs was what when where which who why "
    "will with you your".split()
)


def handles_on() -> bool:
    """Whether this deployment issues handles."""
    from src.config.features import is_feature_enabled_system

    return is_feature_enabled_system(FEATURE)


def clean_words(raw: object) -> str:
    """The words of a handle from what the model wrote: ASCII, lower case,
    hyphen-joined, parts that are only digits dropped, at most three parts
    and 24 characters. "" when nothing usable is left, or when the words
    would read as a placeholder."""
    text = unicodedata.normalize("NFKD", str(raw or ""))
    text = text.encode("ascii", "ignore").decode().lower()
    parts = [p for p in re.split(r"[^a-z0-9]+", text) if p and not p.isdigit()]
    words = ""
    for part in parts[:WORDS_MAX_PARTS]:
        joined = f"{words}-{part}" if words else part
        if len(joined) > WORDS_MAX_CHARS:
            if not words:
                words = part[:WORDS_MAX_CHARS]
            break
        words = joined
    return "" if words == PLACEHOLDER_WORDS else words


def slug_title(title: object) -> str:
    """The words of a handle from a thread's title, as :func:`clean_words`
    makes them, with filler words left out; "" when no English words are
    left (a title in another script, or none)."""
    text = unicodedata.normalize("NFKD", str(title or ""))
    text = text.encode("ascii", "ignore").decode().lower()
    parts = [p for p in re.split(r"[^a-z0-9]+", text) if p and p not in _SLUG_SKIP]
    return clean_words(" ".join(parts))


def words_for(row: Mapping[str, Any]) -> Optional[str]:
    """The words a thread with no handle gets from its title (a row of
    ``db.unhandled``), or None for a placeholder: the thread is untitled,
    still shows its first message as its title (the title call has not
    named it), or is a fork still showing the title it was made with (its
    first message retitles it). A title of its own is slugged."""
    from src.server.utils.thread_stamp import stamped_title

    title = row.get("title")
    if not isinstance(title, str) or not title.strip():
        return None
    first = row.get("first_query")
    if isinstance(first, str) and stamped_title(first) == title:
        return None
    if row.get("fork_title") == title:
        return None
    return slug_title(title) or None


def _number(attempt: int) -> str:
    """The ``attempt``-th number drawn for one handle: four digits, then five
    and six once that many draws were taken, so crowded words still get
    one."""
    digits = 4 if attempt < 6 else 5 if attempt < 10 else 6
    low = 10 ** (digits - 1)
    return str(low + secrets.randbelow(9 * low))


def _draw(words: Optional[str], attempt: int) -> str:
    return f"{words or PLACEHOLDER_WORDS}-{_number(attempt)}"


async def handles(thread_ids: Iterable[object]) -> dict[str, str]:
    """The current handle of each of ``thread_ids`` that has one, for a
    surface showing threads it did not read as thread rows. Never raises:
    on a failed read every thread shows by its id (:func:`shown`)."""
    try:
        return await db.current_handles(thread_ids)
    except Exception:
        logger.warning("[thread_handles] reading handles failed", exc_info=True)
        return {}


def shown(thread_id: object, handles: Mapping[str, str]) -> str:
    """How a thread is shown: its handle when it has one, else its id."""
    return handles.get(str(thread_id)) or str(thread_id)


async def shown_one(thread_id: object) -> str:
    """How one thread is shown (:func:`shown`), reading its handle."""
    return shown(thread_id, await handles([thread_id]))


async def issue_new(
    thread_id: str,
    title: Optional[str],
    *,
    fork_title: Optional[str] = None,
    conn: Any = None,
) -> Optional[str]:
    """Give a thread its handle where it is made, for one no title call will
    name, so it has its handle from the moment it exists: words from
    a ``title`` of its own, else a placeholder. A fork (``fork_title``, the
    title it was made with) takes a placeholder its first message's title
    call replaces. ``conn`` writes in the transaction that makes the thread.
    Where handles are off, nothing. Never raises: a thread this misses is
    left to :func:`handle_now`, and inside ``conn`` its
    savepoint keeps the creator's transaction whole."""
    if not handles_on():
        return None
    row = {"thread_id": thread_id, "title": title, "fork_title": fork_title}
    try:
        return await db.write(thread_id, words_for(row), _draw, conn=conn)
    except Exception:
        logger.warning(f"[thread_handles] giving new thread {thread_id} a handle failed", exc_info=True)
        return None


async def write_words(
    thread_id: str, words: object, *, born: Optional[datetime]
) -> Optional[str]:
    """Give the thread made at ``born`` a handle from the title call's
    words, replacing a placeholder it holds; with no usable words, a
    placeholder if it has no handle. Its current handle, or None when it is
    gone or none could be drawn."""
    return await db.write(
        thread_id, clean_words(words) or None, _draw, replace_placeholder=True, born=born
    )


async def handle_now(thread_id: str, *, wait: float = 0.0) -> Optional[str]:
    """The thread's handle for a surface that shows it at once: its current
    one, else the title call's once it lands within ``wait`` seconds, else
    one drawn here by :func:`words_for`, which the title call's words
    replace if it is a placeholder. Where handles are off, the current one or None."""
    key = str(normalize_uuid(thread_id))
    held = (await db.current_handles([thread_id])).get(key)
    if held or not handles_on():
        return held
    loop = asyncio.get_running_loop()
    deadline = loop.time() + wait
    while loop.time() < deadline:
        await asyncio.sleep(_AWAIT_POLL_S)
        held = (await db.current_handles([thread_id])).get(key)
        if held:
            return held
    rows = await db.unhandled([thread_id])
    drawn = await db.write(thread_id, words_for(rows[0]), _draw) if rows else None
    return drawn or (await db.current_handles([thread_id])).get(key)


def unknown(ref: object) -> str:
    """What the agent reads when ``ref`` names no thread it can reach: the
    same line on every tool and in ``la``."""
    return f'No thread has the handle "{ref}"; `la threads list` shows each thread\'s handle.'


def is_placeholder(handle: object) -> bool:
    """Whether ``handle`` is a placeholder, which its thread's words replace
    once the title call has written them."""
    words, _, number = str(handle or "").rpartition("-")
    return words == PLACEHOLDER_WORDS and number.isdigit()


def is_handle(text: str) -> bool:
    """Whether ``text`` is spelled as a handle (any case), not an id."""
    return bool(HANDLE_PATTERN.match((text or "").strip().lower()))


@dataclass(frozen=True)
class HandledThread:
    thread_id: str
    workspace_id: str
    handle: Optional[str]
    title: Optional[str]


async def resolve(
    caller: str, ref: str, *, shared: bool = True, within: Optional[Iterable[str]] = None
) -> Optional[HandledThread]:
    """The thread ``ref`` names for ``caller``, if they may see it.

    ``ref`` is a thread id, which names itself, or a handle, current or a
    superseded placeholder, in any case. A handle is the caller's own
    first; failing that, one another person drew for a thread the caller
    may see, such as another member's thread shared in a shared workspace,
    when exactly one such thread holds it. ``shared`` False looks in the
    caller's own workspaces alone, as a computer's token reaches no shared
    workspace; ``within`` names the shared workspaces to look in instead of
    those the caller reaches, for a workspace bot reading as itself. None
    otherwise, the same whether the handle exists or not.
    """
    text = (ref or "").strip()
    thread_id = normalize_uuid(text)
    handle = None if thread_id is not None else text.lower()
    if handle is not None and not HANDLE_PATTERN.match(handle):
        return None
    reached: Iterable[str] = sorted(within) if within is not None else ()
    if shared and within is None:
        from src.server.services.shared_workspaces.feed import reach_of

        reach = await reach_of(caller)
        reached = sorted(reach.workspace_ids) if reach else ()
    row = _named(
        await db.visible(
            caller, shared_workspace_ids=list(reached), handle=handle, thread_id=thread_id
        )
    )
    if row is None:
        return None
    return HandledThread(
        thread_id=row["thread_id"],
        workspace_id=row["workspace_id"],
        handle=row["handle"],
        title=row["title"],
    )


def _named(rows: Sequence[Mapping[str, Any]]) -> Optional[Mapping[str, Any]]:
    """The one thread a name's holders (the caller's own first) give: the
    caller's own, or the only other."""
    if not rows or (len(rows) > 1 and not rows[0]["own"]):
        return None
    return rows[0]


async def reaching(caller: str, held: Mapping[str, str]) -> set[str]:
    """Of the threads in ``held`` (thread id to its handle), those the handle
    names for ``caller`` as :func:`resolve` reads it, in one read. A handle
    that the caller's own thread, or a second thread they may see, also
    holds or held names that thread or none, so a listing gives the rest
    by their ids."""
    from src.server.services.shared_workspaces.feed import reach_of

    names = {t: h.lower() for t, h in held.items() if h and HANDLE_PATTERN.match(h.lower())}
    if not names:
        return set()
    reach = await reach_of(caller)
    holders = await db.holders(
        caller,
        shared_workspace_ids=sorted(reach.workspace_ids) if reach else [],
        handles=sorted(set(names.values())),
    )
    return {
        thread_id
        for thread_id, handle in names.items()
        if (row := _named(holders.get(handle, ()))) and row["thread_id"] == thread_id
    }


async def thread_id_of(caller: str, ref: str) -> Optional[str]:
    """The id of the thread ``ref`` names for ``caller``: a thread id names
    itself, unchecked, as its reader checks who may see it; a handle is
    resolved (:func:`resolve`). None for a handle that names no thread the
    caller may see."""
    thread_id = normalize_uuid((ref or "").strip())
    if thread_id is not None:
        return thread_id
    found = await resolve(caller, ref)
    return found.thread_id if found is not None else None


async def quoted_number(quote: str, handle: Optional[str], thread_id: str) -> int:
    """The number of the message ``quote`` names in the chat it is sent to,
    which has ``handle`` and ``thread_id``: ``12``, ``#12``, or a whole id
    naming the chat by its handle, one it had before, or its id. Raises
    ``NotQuotable`` with the line a bot reads."""
    named, number = quoted_ref(quote)
    if number is None:
        raise no_message_id(quote, message_ref(handle, 12))
    lower = named.lower()
    if (
        lower
        and lower not in ((handle or "").lower(), thread_id.lower())
        and not await db.held_by(lower, thread_id)
    ):
        raise in_another_chat(message_ref(named, number))
    return number
