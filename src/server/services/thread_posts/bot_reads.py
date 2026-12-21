"""What ``la groups`` answers a bot: its group chats, their messages, the
files one message names, and who is in one.

A bot reads the chats it was called in and may still post in
(``service.bot_may_read``), checked on every request. A read is every post,
comments included, in the order of its number, narrowed by whatever the
command names; the values are parsed and refused here, so the command line
passes them on as typed and every refusal says what to type instead.
Nothing cuts a read's length but its ``limit``: the agent's loop saves a
long result to a file itself.
"""

from __future__ import annotations

import asyncio
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from typing import Any, Optional

from src.server.contracts.group_chat import (
    GROUP_CHAT,
    GROUP_CHATS,
    GroupBot,
    group_address,
    group_ref,
)
from src.server.contracts.message_refs import message_ref, quoted_ref, split_ref
from src.server.contracts.wakeup_clock import Zone, zone_name
from src.server.database import shared_workspaces as shared_db
from src.server.database import thread_post_files as files_db
from src.server.database import thread_posts as posts_db
from src.server.database.conversation import get_thread_auth_meta
from src.server.database.shared_workspaces import SharedRow
from src.server.services import account
from src.server.services.report_back.agent_message import quote_name
from src.server.services.shared_workspaces import teams
from src.server.services.shared_workspaces.turn import member_label, short_id
from src.server.services.thread_posts import history
from src.server.services.thread_posts.bot_copies import carried_path
from src.server.services.thread_posts.bot_reach import Reached, Unreached, reach, refused
from src.server.services.thread_posts.context import bot_label, post_author

DEFAULT_LIMIT = 30
MAX_LIMIT = 200
MAX_CONTEXT = 20
#: The messages either side of ``around`` with no ``context`` given.
AROUND = 5
#: The most of one message in a read of several.
MESSAGE_CHARS = 2_000
#: How many group chats a list names, most recently active first, and how
#: many of its writers.
CHATS = 50
WRITERS = 12
#: How many people a list of who is in a chat names.
PEOPLE = 50


def _invalid(message: str) -> Unreached:
    return Unreached("invalid_request", message)


@dataclass(frozen=True)
class Chat:
    thread_id: str
    handle: str
    title: Optional[str]
    workspace_name: Optional[str]
    active_at: Optional[datetime] = None

    @property
    def line(self) -> str:
        """The chat's address and names. Its members chose the names, so
        each is quoted on one line."""
        title = f' "{quote_name(self.title)}"' if self.title else ""
        where = f'the "{quote_name(self.workspace_name)}"' if self.workspace_name else "a"
        return f"{group_address(self.handle)}{title} in {where} shared workspace"


async def _zone(bot: GroupBot) -> Zone:
    from src.server.services.report_back.mention import owner_zone

    return await owner_zone(bot.user)


async def _called(bot: GroupBot, limit: int | None) -> list[dict[str, Any]]:
    """The chats the bot may read now, as their rows (``called_threads``),
    most recently active first."""
    from src.server.services.bots import seats

    if bot.shared:
        # A workspace bot sits nowhere: it reads as itself the chats of its
        # own workspace.
        from src.server.database.shared_bots import callees
        from src.server.services.bots.shared_calls import readable_workspaces

        row = (await callees([bot.bot_id])).get(bot.bot_id)
        if row is None or bot.workspace_id is None:
            return []
        # Bound to the holder and workspace the request was let in for, in
        # both reads, so a move between them reads nothing.
        counted = await readable_workspaces(
            row, holder_id=bot.owner_id, workspace_id=bot.workspace_id
        )
        return await posts_db.called_threads(
            bot.bot_id, counted, limit=limit, bound=(bot.owner_id, bot.workspace_id)
        )
    counted = await seats.counting_seats_of_bot(bot.owner_id, bot.bot_id)
    return await posts_db.called_threads(bot.bot_id, counted, limit=limit)


async def named_chats(rows: list[dict[str, Any]]) -> list[Chat]:
    """Those rows as chats, each under its handle."""
    from src.server.services import thread_handles

    held = await thread_handles.handles(r["thread_id"] for r in rows)
    return [
        Chat(
            r["thread_id"],
            held.get(r["thread_id"])
            or await thread_handles.handle_now(r["thread_id"])
            or r["thread_id"],
            r.get("title"),
            r.get("workspace_name"),
            r["updated_at"],
        )
        for r in rows
    ]


async def _called_chats(bot: GroupBot) -> tuple[list[Chat], bool]:
    """The first :data:`CHATS` of those chats, and whether there are more."""
    rows = await _called(bot, CHATS + 1)
    return await named_chats(rows[:CHATS]), len(rows) > CHATS


async def _chat(found: Reached) -> Chat:
    from src.server.database.agent_messages import read_thread

    thread = await read_thread(found.thread_id) or {}
    return Chat(
        found.thread_id, found.handle, thread.get("title") or found.title,
        thread.get("workspace_name"),
    )


async def list_chats(bot: GroupBot) -> dict[str, Any]:
    chats, more = await _called_chats(bot)
    heading = f"{GROUP_CHATS} you were called in"
    if not chats:
        return {"text": f"{heading}: none", "chats": []}
    zone = await _zone(bot)
    written: dict[str, list[str]] = {}
    for row in await posts_db.writers([c.thread_id for c in chats]):
        written.setdefault(row["thread_id"], []).append(post_author(row))
    lines = [
        f"{heading}: {len(chats)}{', older ones not listed' if more else ''}, "
        f"latest active first; times in {zone_name(zone)}"
    ]
    out = []
    for chat in chats:
        who = written.get(chat.thread_id, [])
        over = f"; {len(who) - WRITERS} more" if len(who) > WRITERS else ""
        active = chat.active_at.astimezone(zone)
        lines += [
            "",
            f"{chat.line}, active {active:%Y-%m-%d %H:%M}",
            f"  writers: {'; '.join(who[:WRITERS])}{over}",
        ]
        out.append(
            {
                "handle": chat.handle,
                "title": chat.title,
                "workspace_name": chat.workspace_name,
                "active_at": chat.active_at.isoformat(),
                "writers": [{"label": w} for w in who],
            }
        )
    return {"text": "\n".join(lines), "chats": out}


# -- what a read asks for -------------------------------------------------------

_AGO = re.compile(r"(\d{1,4})\s*([mhdw])", re.IGNORECASE)
_UNITS = {"m": "minutes", "h": "hours", "d": "days", "w": "weeks"}


def when(text: str, zone: Zone, now: datetime, *, end: bool = False) -> datetime:
    """The time ``text`` names in ``zone``; a day is its start, or with
    ``end`` its end, so a read until a day includes it."""
    said = text.strip().lower()
    if ago := _AGO.fullmatch(said):
        return now - timedelta(**{_UNITS[ago[2].lower()]: int(ago[1])})
    today = now.astimezone(zone).date()
    day = {"today": today, "yesterday": today - timedelta(days=1)}.get(said)
    try:
        if day is None and re.fullmatch(r"\d{4}-?\d\d-?\d\d", said):
            day = date.fromisoformat(said)
        if day is not None:
            return datetime.combine(day + timedelta(days=int(end)), time(), zone)
        at = datetime.fromisoformat(text.strip())
    except (ValueError, OverflowError):
        raise _invalid(
            f'"{quote_name(text)}" is no time. Use today, yesterday, 2h, 3d, 2026-12-15 or '
            "2026-12-15T09:30."
        ) from None
    return at if at.tzinfo is not None else at.replace(tzinfo=zone)


#: The option that takes a time, for one that takes a message number.
_BY_TIME = {"after": "since", "before": "until"}


def _number(
    name: str, text: Optional[str], chat: Optional[str], reached: Optional[Reached]
) -> Optional[int]:
    """``41`` or ``#41``, as an entry shows it, or the whole id of a message
    of the chat being read, named as the read names it or by its handle."""
    if text is None:
        return None
    named, number = quoted_ref(group_ref(text))
    if number is None:
        by_time = f" For a time, use --{_BY_TIME[name]}." if name in _BY_TIME else ""
        raise _invalid(
            f'--{name} takes a message number, such as 41; it was "{quote_name(text)}".{by_time}'
        )
    if named and reached is not None:
        own = {(reached.handle or "").lower(), group_ref(chat or "").lower(), reached.thread_id}
        if named.lower() not in own:
            raise _invalid(
                f"--{name} takes a message of the {GROUP_CHAT} you are reading, and "
                f"{message_ref(named, number)} is in another."
            )
    return min(number, posts_db.NUMBER_MAX)


def _ref(row: dict[str, Any]) -> str:
    """What names one writer and nobody else to ``--from``."""
    owner = short_id(str(row["user_id"]))
    return f"@{row['bot_handle']}/{owner}" if row["author_kind"] == "bot" else owner


def pick_writer(rows: Sequence[dict[str, Any]], who: str, bot: GroupBot) -> tuple[str, str]:
    """The writer ``who`` names among ``rows`` (``posts_db.writers``): by
    their id, label or a bot's @handle first, then by whole words of their
    name, then by part of it, so a longer name never hides an exact one."""
    said = " ".join(who.split()).lower()
    if said == "me":
        return "bot", bot.bot_id
    people = {(r["author_kind"], r["key"]): r for r in reversed(rows)}

    def named(row: dict[str, Any]) -> tuple[set[str], str]:
        exact = {_ref(row).lower(), post_author(row).lower()}
        name = row.get("bot_name") if row["author_kind"] == "bot" else row.get("user_name")
        if row["author_kind"] == "bot":
            exact.add(f"@{row['bot_handle']}".lower())
            name = f"{name} {row['bot_handle']}"
        return exact, " ".join((name or "").split()).lower()

    names = {key: named(row) for key, row in people.items()}
    for fits in (
        lambda exact, name: said in exact,
        lambda exact, name: f" {said} " in f" {name} ",
        lambda exact, name: said in name,
    ):
        found = [key for key, (exact, name) in names.items() if said and fits(exact, name)]
        if len(found) == 1:
            return found[0]
        if found:
            options = "; ".join(f"{_ref(people[k])} for {post_author(people[k])}" for k in found)
            raise _invalid(f'More than one writer is "{quote_name(who)}". Pass {options}.')
    if said.removeprefix("#").isdecimal():
        raise _invalid(
            f'--from takes a writer; for messages past a number, use --after {said.removeprefix("#")}.'
        )
    wrote = "; ".join(post_author(r) for r in list(people.values())[::-1][:WRITERS]) or "nobody yet"
    raise _invalid(f'Nobody called "{quote_name(who)}" has written there. Writers: {wrote}.')


# -- reading ---------------------------------------------------------------------


def _plural(n: int, noun: str) -> str:
    ending = "" if n == 1 else "es" if noun.endswith("ch") else "s"
    return f"{n:,} {noun}{ending}"


async def read_messages(
    bot: GroupBot,
    chat: Optional[str] = None,
    *,
    writer: Optional[str] = None,
    grep: Optional[str] = None,
    context: Optional[int] = None,
    since: Optional[str] = None,
    until: Optional[str] = None,
    after: Optional[str] = None,
    before: Optional[str] = None,
    around: Optional[str] = None,
    with_files: bool = False,
    limit: Optional[int] = None,
) -> dict[str, Any]:
    """The newest ``limit`` messages that match, oldest first, of one group
    chat, of one message and its comments, or of every chat the bot was
    called in."""
    limit = DEFAULT_LIMIT if limit is None else limit
    if limit < 1 or (context or 0) < 0:
        raise _invalid("--limit takes 1 or more, and --context 0 or more.")
    # Past the most, the read gives the most; its header says what is left.
    limit = min(limit, MAX_LIMIT)
    context = None if context is None else min(context, MAX_CONTEXT)
    reached = await reach(bot, chat, to_read=True) if (chat or "").strip() else None
    low, high, middle = (
        _number(name, text, chat, reached)
        for name, text in (("after", after), ("before", before), ("around", around))
    )
    called: list[dict[str, Any]] | None = None
    if reached is not None:
        chats = [await _chat(reached)]
        ids = [reached.thread_id]
    else:
        if (low, high, middle) != (None, None, None):
            raise _invalid(
                f"Message numbers count within one {GROUP_CHAT}: name it before --after, "
                "--before or --around. `la groups list` shows yours."
            )
        # Every chat it was called in is searched, however many: only the
        # ones with a message to show are then named.
        called = await _called(bot, None)
        ids = [r["thread_id"] for r in called]
    single = len(ids) == 1
    zone = await _zone(bot)
    now = datetime.now(UTC)
    nearby = context or 0
    if middle is not None:
        # The messages either side are the read itself, not a match's.
        reach_of = AROUND if context is None else context
        low = max(low or 0, middle - reach_of - 1)
        high = min(high or posts_db.NUMBER_MAX, middle + reach_of + 1)
        nearby = 0
        limit = max(limit, high - low - 1)
    words = tuple(w for w in (" ".join(x.split()) for x in re.split(r"\\?\|", grep or "")) if w)
    if grep is not None and not words:
        raise _invalid("--grep needs some text to find.")
    post = reached.post if reached else None
    one = post is not None
    what = posts_db.Matching(
        writer=pick_writer(await posts_db.writers(ids), writer, bot) if writer else None,
        words=words,
        since=when(since, zone, now) if since else None,
        until=when(until, zone, now, end=True) if until else None,
        after=low,
        before=high,
        with_files=with_files,
        under=post["post_id"] if post else None,
    )
    rows, matched, hits = (
        await posts_db.matching(ids, what, limit=limit, around=nearby) if ids else ([], 0, frozenset())
    )
    narrowed = bool(writer or words or since or until or after or around or with_files)
    earliest = min((n for _, n in hits), default=0)
    if rows and one and not narrowed and all(r["post_id"] != post["post_id"] for r in rows):
        # More comments than the limit: the message they are on leads them.
        rows, hits = [post, *rows], hits | {(post["thread_id"], post["number"])}
    by_chat: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        by_chat.setdefault(row["thread_id"], []).append(row)
    if called is not None:
        chats = await named_chats(called if single else [r for r in called if r["thread_id"] in by_chat])

    count = _plural(len(hits), "match" if narrowed and nearby else "message")
    head = [chats[0].line] if single else []
    if not rows:
        none = "No messages match." if narrowed or before else "No messages yet."
        return {"text": "\n".join([*head, none]), "matched": 0, "shown": 0, "messages": []}
    beside = f", with up to {_plural(nearby, 'message')} either side of each" if nearby else ""
    across = "" if single else f" in {_plural(len(by_chat), GROUP_CHAT)}"
    head.append(f"{count}{across}{beside}, oldest first; times in {zone_name(zone)}")
    if matched > len(hits):
        how = (
            f"add --before {earliest}"
            if single
            else f"name one {GROUP_CHAT}, or narrow the search"
        )
        head.append(f"{matched - len(hits):,} earlier {'one' if matched - len(hits) == 1 else 'ones'}: {how}")

    body: list[str] = []
    out: list[dict[str, Any]] = []
    names_files = False
    for c in chats:
        if c.thread_id not in by_chat:
            continue
        messages = await history.with_comment_counts(by_chat[c.thread_id], c.handle)
        body.append("")
        if not single:
            body.append(c.line)
        last = None
        for m in messages:
            if nearby and last is not None and m.number > last + 1:
                body.append("--")
            last = m.number
            whole = one and m.number == post["number"]
            body.append(history.entry(m, zone, cap=None if whole else MESSAGE_CHARS))
            names_files = names_files or m.names_files
            out.append(
                {
                    "chat": c.handle,
                    "number": m.number,
                    "at": m.at.astimezone(zone).isoformat(),
                    "author": m.author,
                    "to": m.to,
                    "text": m.text,
                    "comment_on": m.comment_on,
                    "files": list(m.files),
                }
            )
    if names_files:
        where = group_address(chats[0].handle) if single else f"<{GROUP_CHAT}>"
        head.append(f"files: `la groups get {where}#<number>` downloads a message's")
    return {"text": "\n".join([*head, *body]), "matched": matched, "shown": len(hits), "messages": out}


async def message_files(bot: GroupBot, message: str) -> list[dict[str, Any]]:
    """The files one message's entry names, each with the path a call would
    copy it to, so a file either brings is in one place."""
    if split_ref(group_ref(message))[1] is None:
        raise _invalid(
            f'Name one message, such as group:<handle>#41; it was "{quote_name(message)}".'
        )
    found = await reach(bot, message, to_read=True)
    assert found.post is not None
    return [
        {
            "file_id": f["file_id"],
            "name": f["name"],
            "size": f["size"],
            "path": carried_path(f),
        }
        for f in await files_db.files_named(found.post["post_id"])
    ]


async def readable_file(bot: GroupBot, file_id: str) -> dict[str, Any]:
    """A file's row, while the bot may read the chat it is in."""
    from src.server.services.thread_posts.service import bot_may_read

    row = await files_db.file_in_chat(file_id)
    if row is None or await bot_may_read(
        bot.bot_id, bot.owner_id, row["thread_id"], caller=bot.caller
    ):
        raise Unreached("file_not_found", f"No file of a {GROUP_CHAT} you can reach has that id.")
    return row


# -- who is in a chat --------------------------------------------------------------


@dataclass
class _Person:
    user_id: str
    name: Optional[str]
    manager: bool = False
    posted: bool = False


async def _rosters(row: SharedRow) -> tuple[list[teams.Roster], list[str]]:
    """The people of each team the workspace names, as the auth service
    says now, and the teams it could not say for. A team it no longer has
    names nobody."""

    async def one(team_id: str) -> teams.Roster | str | None:
        try:
            return await teams.read_roster(team_id, row.org_id)
        except teams.TeamNotFound:
            return None
        except teams.RosterUnavailable:
            return team_id

    found = await asyncio.gather(*map(one, row.team_ids))
    return [r for r in found if isinstance(r, teams.Roster)], [t for t in found if isinstance(t, str)]


async def _unread_teams(bot: GroupBot, team_ids: list[str]) -> str:
    """Those teams as the bot's owner knows them by name, from their own
    account, since the auth service gave no roster to name them from."""
    from src.server.services.shared_workspaces.access import caller_seat

    try:
        seat = await caller_seat(bot.user)
    except (account.AccountUnknown, account.AccountSuspended):
        seat = None
    names = {t.id: t.name for t in (seat.teams if seat else ())}
    if not all(names.get(t) for t in team_ids):
        return "the team it names" if len(team_ids) == 1 else f"the {len(team_ids)} teams it names"
    quoted = ", ".join(f'"{quote_name(names[t])}"' for t in team_ids)
    return f"team {quoted}" if len(team_ids) == 1 else f"teams {quoted}"


async def chat_members(bot: GroupBot, chat: Optional[str]) -> dict[str, Any]:
    """Who is in one group chat: the people who can open it, as far as they
    can be named, and the bots whose seats cover it.

    The people are those listed on the workspace, those of the teams it
    names, the owners of its bots, and those who have posted in it, each
    while they still reach it. No list of an organization's people is kept here, so
    for a workspace open to everyone in it, or a team whose roster the auth
    service cannot give now, the list says who else can open it instead of
    naming them."""
    from src.server.services.bots import seats

    if not (chat or "").strip():
        raise _invalid(f"Name a {GROUP_CHAT}, such as group:<handle>. `la groups list` shows yours.")
    reached = await reach(bot, chat, to_read=True)
    meta = await get_thread_auth_meta(reached.thread_id)
    row = await shared_db.get_shared_workspace(str(meta["workspace_id"])) if meta else None
    if row is None:
        raise refused("thread_not_found", split_ref(group_ref(chat))[0])
    named, listed, written, bots, (rosters, unread) = await asyncio.gather(
        _chat(reached),
        shared_db.list_members(row.workspace_id),
        posts_db.writers([reached.thread_id]),
        seats.seated_bots(row.workspace_id, bot.user, reached.thread_id),
        _rosters(row),
    )

    people: dict[str, _Person] = {}

    def add(user_id: str, name: Optional[str], *, manager: bool = False) -> None:
        person = people.setdefault(user_id, _Person(user_id, name))
        person.name = person.name or name
        person.manager = person.manager or manager

    # A bot's seat counts only while its owner reaches the chat; a
    # workspace bot is nobody's.
    owners = [s for s in bots if s.get("kind", "person") == "person"]
    posters = [w for w in written if w["author_kind"] == "member"]
    # Someone else who posted can still open it where the workspace's reach
    # is wider than the names read here.
    named_ids = {
        *(m.user_id for r in rosters for m in r.members if m.active),
        *(s["owner_id"] for s in owners),
        bot.user,
    }
    unnamed = [w for w in posters if w["user_id"] not in named_ids] if row.everyone or unread else []
    # Whose access has ended, for everyone it is asked of at once: the
    # listed members and the other posters, each once.
    asked = list(dict.fromkeys([*(m["user_id"] for m in listed), *(w["user_id"] for w in unnamed)]))
    found_active = await asyncio.gather(*(account.active_in(u, row.org_id) for u in asked))
    # Unknown counts as in, as the workspace's own member list shows it.
    active = dict(zip(asked, found_active))
    for member in listed:
        if active.get(member["user_id"]) is not False:
            add(member["user_id"], member.get("name"), manager=member["role"] == "manager")
    for roster in rosters:
        for m in roster.members:
            if m.active:
                # A team's admins manage the workspaces it is named on.
                add(m.user_id, m.name, manager=m.role == "admin")
    for seated in owners:
        add(seated["owner_id"], seated.get("owner_name"))
    if not shared_db.is_holder(bot.user):
        # A workspace bot reads as itself: it has no user to add.
        add(bot.user, None)
    for w in unnamed:
        if w["user_id"] not in people and active.get(w["user_id"]) is not False:
            add(w["user_id"], w.get("user_name"))
    for w in posters:
        if w["user_id"] in people:
            people[w["user_id"]].posted = True

    found = sorted(people.values(), key=lambda p: not p.manager)
    head = f"People: {len(found)}"
    if row.everyone:
        head += " named; anyone else in the organization can open it too"
    elif unread:
        head += (
            f" named; the members of {await _unread_teams(bot, unread)} can open it too, and "
            "could not be listed now"
        )
    lines = [named.line, head]
    out_people = []
    # The JSON names the first ``PEOPLE`` too, and counts all of them.
    for p in found[:PEOPLE]:
        label = member_label(p.user_id, p.name)
        marks = [
            m for m, on in (
                ("manager", p.manager), ("your user", p.user_id == bot.user),
                ("has posted", p.posted),
            ) if on
        ]
        lines.append(f"  {label}{': ' + ', '.join(marks) if marks else ''}")
        out_people.append(
            {
                "label": label, "manager": p.manager, "your_user": p.user_id == bot.user,
                "posted": p.posted,
            }
        )
    if len(found) > PEOPLE:
        lines.append(f"  {len(found) - PEOPLE:,} more not listed")
    lines.append(f"Bots: {len(bots)}")
    out_bots = []
    for b in bots:
        label = bot_label(b.get("bot_name"), b["bot_handle"], b["owner_id"], b.get("owner_name"))
        you = b["bot_id"] == bot.bot_id
        kind = b.get("kind", "person")
        if kind != "person":
            # Nobody adds it: it lives in the workspace, and anyone here calls
            # it in any chat.
            lines.append(f"  {label}: {'you, ' if you else ''}the workspace's bot, called in any chat")
        else:
            place = "the whole workspace" if b["place"] == "workspace" else "this chat"
            lines.append(f"  {label}: {'you, ' if you else ''}added to {place}")
        out_bots.append(
            {
                "label": label, "handle": b["bot_handle"], "you": you,
                "place": "workspace" if b["place"] == "workspace" else "chat",
                "kind": kind,
            }
        )
    return {
        "text": "\n".join(lines),
        "people": out_people,
        "people_count": len(found),
        "complete": not (row.everyone or unread),
        "bots": out_bots,
    }
