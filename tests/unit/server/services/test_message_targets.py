"""``la message targets`` (``services.message_targets``): every place
``send_message`` can reach people, as the text the command prints.

The gateway is a fake transport and the reads are stubbed where the service
imports them (the thread, the bot row, the user's name, the seats, the chats
they cover, each workspace's folder), so the real ``BotTurn.of_row``,
``conversation_bot_id`` and section builders decide what is said.
"""

from __future__ import annotations

from datetime import UTC, datetime
from unittest.mock import AsyncMock

import httpx
import pytest

from src.config import env
from src.server.services import message_targets as mt
from src.server.services.thread_posts.bot_reads import Chat
from src.tools.messaging import tools as messaging

GATEWAY = "http://gateway.test/api/prefix"
USER = "user-1"
BOT = "b-1"
THREAD = "11111111-1111-4111-8111-111111111111"
SEMIS = "22222222-2222-4222-8222-222222222222"
DESK = "33333333-3333-4333-8333-333333333333"
NOW = 1_800_000_000
SETTINGS = "https://app.example.com/settings/integrations"

NOT_HERE = "This turn is not in a messaging conversation, so every send needs a target."
DM = [
    "== This conversation ==",
    "Your LangAlpha DM with the user. Private.",
    "Omit target to post here.",
]
GROUP_HEAD = [
    "== LangAlpha group chats ==",
    "Every member of a chat's shared workspace reads what you post.",
    "You can post in every chat listed, and read one with `la groups` once the user has "
    "called you there with @ada.",
]
POST_ONLY = "  not called yet, so post only:"
REACHES = (
    "Your Bash, ExecuteCode and file tools reach a workspace's folder when you pass its "
    "`computer`."
)
NO_APPS = ["== Messaging apps ==", "No app is connected."]
#: What the messaging service answers when it could not build the list.
LISTING_FAILED = {
    "current": None,
    "targets": [],
    "unavailable": [
        {"platform": app, "reason": "unavailable", "message": "Try later."}
        for app in ("slack", "discord")
    ],
}


class _World:
    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        self.reply: httpx.Response | Exception = httpx.Response(
            200, json={"current": None, "targets": [], "unavailable": []}
        )
        #: The thread the command filed, as ``get_thread_auth_meta`` reads it.
        self.meta = AsyncMock(return_value=None)
        #: The bot row, as ``get_turn_bot`` reads it.
        self.bot = AsyncMock(return_value=None)
        #: The user's names as ``names_of`` reads them, or what it raises.
        self.names = AsyncMock(return_value={})
        self.seats = AsyncMock(return_value=[])
        self.chats = AsyncMock(return_value=[])
        self.named = AsyncMock(side_effect=_named)
        #: The chats whose handle names them for the owner, as
        #: ``thread_handles.reaching`` reads them: every one, unless a test
        #: says which.
        self.reaching = AsyncMock(side_effect=lambda owner, held: set(held))
        self.folders: dict[str, tuple[str, str] | Exception] = {}

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if isinstance(self.reply, Exception):
            raise self.reply
        return self.reply

    async def folder(self, workspace_id: str) -> tuple[str, str] | None:
        found = self.folders.get(workspace_id)
        if isinstance(found, Exception):
            raise found
        return found


async def _named(rows: list[dict]) -> list[Chat]:
    """``named_chats`` minus the handle reads: each row carries its handle."""
    return [Chat(r["thread_id"], r["handle"], r.get("title"), None, r["updated_at"]) for r in rows]


@pytest.fixture
def world(monkeypatch) -> _World:
    state = _World()
    monkeypatch.setattr(env, "CHANNEL_GATEWAY_URL", GATEWAY)
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", "svc-token")
    transport = httpx.MockTransport(state.handle)
    monkeypatch.setattr(messaging, "_client", lambda: httpx.AsyncClient(transport=transport))
    monkeypatch.setattr(mt, "_now", lambda: float(NOW))
    monkeypatch.setattr(mt, "get_thread_auth_meta", state.meta)
    monkeypatch.setattr(mt, "get_turn_bot", state.bot)
    monkeypatch.setattr(mt, "names_of", state.names)
    monkeypatch.setattr(mt.seats, "counting_seats_of_bot", state.seats)
    monkeypatch.setattr(mt.posts_db, "seat_chats", state.chats)
    monkeypatch.setattr(mt, "named_chats", state.named)
    monkeypatch.setattr(mt.thread_handles, "reaching", state.reaching)
    monkeypatch.setattr(mt, "shared_folder", state.folder)
    return state


def _no_gateway(monkeypatch) -> None:
    monkeypatch.setattr(env, "CHANNEL_GATEWAY_URL", "")


def _asker(**changes) -> mt.Asker:
    return mt.Asker(USER, **{"thread_id": THREAD, "run_id": "run-1", "platform": "web", **changes})


def _thread(world: _World, *, bot_role: str | None = None) -> None:
    world.meta.return_value = {
        "user_id": USER,
        "bot_id": BOT if bot_role else None,
        "bot_role": bot_role,
        "workspace_id": "ws-1",
    }


def _bot_thread(world: _World, *, reply_style: str = "messages", bot_role: str = "conversation") -> None:
    """A bot's thread, with the bot row ``get_turn_bot`` reads."""
    _thread(world, bot_role=bot_role)
    world.bot.return_value = {
        "bot_id": BOT,
        "user_id": USER,
        "name": "Ada",
        "handle": "ada",
        "description": "Covers semis.",
        "reach": "workspace",
        "workspace_id": "ws-1",
        "workspace_name": "Research",
        "settings": {"reply_style": reply_style},
        "keeps_description": False,
    }


def _gateway(current: str | None = None, **data) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "current": {"address": current, "platform": current.split(":")[0]} if current else None,
            "targets": [],
            "unavailable": [],
            **data,
        },
    )


def _seat(workspace_id: str, name: str | None) -> dict:
    return {"workspace_id": workspace_id, "workspace_name": name, "thread_id": None}


def _chat(n: int, workspace_id: str, *, title: str | None = "Chat", called: bool = True,
          handle: str | None = None) -> dict:
    return {
        "thread_id": f"t-{workspace_id[:2]}-{n}",
        "handle": handle or f"chat-{n}",
        "title": title,
        "updated_at": datetime(2026, 12, 1, tzinfo=UTC),
        "workspace_id": workspace_id,
        "called": called,
    }


def _sections(text: str) -> list[list[str]]:
    return [block.split("\n") for block in text.split("\n\n")]


# -- this conversation ----------------------------------------------------------


@pytest.mark.asyncio
async def test_a_turn_from_a_chat_app_sends_there_with_no_target(world):
    _thread(world)
    world.reply = _gateway("slack:T1/C1/1.2")

    got = await mt.listing(_asker(platform="slack"))

    assert _sections(got)[:2] == [
        mt.INTRO.split("\n"),
        [
            "== This conversation ==",
            "slack:T1/C1/1.2   this conversation on Slack. Omit target to send here.",
        ],
    ]
    (request,) = world.requests
    assert request.url.path == "/api/prefix/agent/targets"
    assert dict(request.url.params) == {
        "thread_id": THREAD,
        "run_id": "run-1",
        "turn_platform": "slack",
    }
    assert request.headers["X-User-Id"] == USER


@pytest.mark.asyncio
async def test_a_bots_own_chat_is_its_dm_with_no_address(world):
    _bot_thread(world)

    got = await mt.listing(_asker())

    assert _sections(got)[1] == DM
    world.bot.assert_awaited_once_with(BOT, USER)


@pytest.mark.asyncio
async def test_the_dm_line_names_the_user_once_beside_the_role_word(world):
    """A bot reads several people's messages, so its own chat says which of
    them "the user" is; the name is a person's own words, so it is escaped."""
    _bot_thread(world)
    world.names.return_value = {USER: "Alan <Archer>"}

    got = await mt.listing(_asker())

    assert _sections(got)[1][1] == "Your LangAlpha DM with the user, Alan &lt;Archer>. Private."
    world.names.assert_awaited_once_with([USER])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "names", [{}, {USER: None}, {USER: "  "}, RuntimeError("down")], ids=repr
)
async def test_a_user_with_no_readable_name_is_just_the_user(world, names):
    _bot_thread(world)
    if isinstance(names, Exception):
        world.names.side_effect = names
    else:
        world.names.return_value = names

    got = await mt.listing(_asker())

    assert _sections(got)[1] == DM


@pytest.mark.asyncio
async def test_a_bots_turn_from_an_app_offers_that_conversation_as_a_target(world):
    """Its sends with no target still post in its own chat, so the app's
    conversation is one to name, after the DM."""
    _bot_thread(world)
    world.reply = _gateway("slack:T1/D1/1.2")

    got = await mt.listing(_asker(platform="slack"))

    assert _sections(got)[1] == [
        *DM,
        "slack:T1/D1/1.2   this turn's conversation on Slack. "
        "Pass it as target to answer there.",
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bot",
    [
        pytest.param({"reply_style": "one_answer"}, id="one-answer-bot"),
        # A thread the bot handed work to is not its conversation.
        pytest.param({"bot_role": "work"}, id="work-thread"),
    ],
)
async def test_a_bot_that_does_not_post_here_lists_as_an_ordinary_sender(world, bot):
    _bot_thread(world, **bot)
    world.seats.return_value = [_seat(SEMIS, "Semis coverage")]
    world.chats.return_value = [_chat(1, SEMIS)]

    got = await mt.listing(_asker())

    assert _sections(got) == [mt.INTRO.split("\n"), ["== This conversation ==", NOT_HERE], NO_APPS]
    world.seats.assert_not_awaited()
    world.chats.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_turn_in_no_conversation_says_every_send_needs_a_target(world):
    _thread(world)

    got = await mt.listing(_asker())

    assert _sections(got)[1] == ["== This conversation ==", NOT_HERE]


@pytest.mark.asyncio
async def test_a_command_outside_any_turn_lists_the_apps_alone(world):
    got = await mt.listing(mt.Asker(USER))

    assert _sections(got) == [mt.INTRO.split("\n"), ["== This conversation ==", NOT_HERE], NO_APPS]
    assert dict(world.requests[0].url.params) == {}
    world.meta.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_thread_that_is_not_the_askers_is_read_as_none(world):
    _bot_thread(world)
    world.meta.return_value = {**world.meta.return_value, "user_id": "someone-else"}

    got = await mt.listing(_asker())

    assert _sections(got)[1] == ["== This conversation ==", NOT_HERE]
    world.bot.assert_not_awaited()
    # Nothing of the other thread reaches the messaging service.
    assert dict(world.requests[0].url.params) == {}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "thread",
    [
        pytest.param(None, id="no-thread"),
        pytest.param({}, id="ordinary"),
        pytest.param({"reply_style": "one_answer"}, id="one-answer-bot"),
        pytest.param({"bot_role": "work"}, id="work-thread"),
    ],
)
async def test_with_no_gateway_and_no_chat_to_post_in_messaging_is_not_set_up(
    world, monkeypatch, thread
):
    _no_gateway(monkeypatch)
    if thread == {}:
        _thread(world)
    elif thread is not None:
        _bot_thread(world, **thread)

    got = await mt.listing(_asker() if thread is not None else mt.Asker(USER))

    assert got == mt.NOT_SET_UP
    assert world.requests == []


# -- group chats -------------------------------------------------------------------


@pytest.mark.asyncio
async def test_each_workspace_names_its_computer_and_folder_once(world):
    """Workspaces by name. Their names and the chats' titles are people's
    words, so each is quoted; the computer and folder print raw, since the
    bot passes them back as tool arguments. In a block the chats it may read
    come first and the post-only ones after one heading, each kind in the
    order the read gave; a block with none of the latter has no heading."""
    _bot_thread(world)
    world.seats.return_value = [_seat(SEMIS, "M&A desk"), _seat(DESK, 'Deals "desk"')]
    world.folders = {SEMIS: ("M&A desk", "/home/workspace/M&A desk")}
    # Latest active first, called or not, as ``seat_chats`` returns them.
    world.chats.return_value = [
        _chat(1, SEMIS, title="Memory desk", handle="memory-desk-2291"),
        _chat(2, SEMIS, title='Capex "watch"', called=False, handle="capex-watch-7310"),
        _chat(3, SEMIS, title=None),
        _chat(4, SEMIS, title=None, called=False),
        _chat(5, DESK, title=None, handle="deals-1"),
    ]

    got = await mt.listing(_asker())

    assert got == "\n".join(
        [
            mt.INTRO,
            "",
            *DM,
            "",
            *GROUP_HEAD,
            REACHES,
            "",
            "\"Deals 'desk'\"",
            "  group:deals-1",
            "",
            '"M&amp;A desk"',
            "  computer: M&A desk",
            "  folder:   /home/workspace/M&A desk",
            '  group:memory-desk-2291   "Memory desk"',
            "  group:chat-3",
            POST_ONLY,
            "  group:capex-watch-7310   \"Capex 'watch'\"",
            "  group:chat-4",
            "",
            *NO_APPS,
        ]
    )
    world.seats.assert_awaited_once_with(USER, BOT)
    world.chats.assert_awaited_once_with(
        BOT, world.seats.return_value, per_workspace=mt.CHATS_PER_WORKSPACE + 1
    )
    (rows,) = world.named.await_args.args
    assert sorted(r["thread_id"] for r in rows) == ["t-22-1", "t-22-2", "t-22-3", "t-22-4", "t-33-5"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "folder", [None, RuntimeError("computer gone")], ids=["on-no-computer", "unreadable"]
)
async def test_with_no_folder_anywhere_the_folder_sentence_is_left_out(world, folder):
    _bot_thread(world)
    world.seats.return_value = [_seat(SEMIS, "Semis coverage")]
    world.folders = {SEMIS: folder} if folder else {}
    world.chats.return_value = [_chat(1, SEMIS, title="Memory desk", handle="memory-desk-2291")]

    got = await mt.listing(_asker())

    assert _sections(got)[2:4] == [
        GROUP_HEAD,
        ['"Semis coverage"', '  group:memory-desk-2291   "Memory desk"'],
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("chats", "lines"),
    [
        ([], ["  no group chats yet"]),
        (
            [_chat(1, SEMIS, title="Memory desk", called=False, handle="memory-desk-2291"),
             _chat(2, SEMIS, title=None, called=False)],
            [POST_ONLY, '  group:memory-desk-2291   "Memory desk"', "  group:chat-2"],
        ),
    ],
    ids=["no-chat", "never-called"],
)
async def test_a_workspace_with_no_chat_it_was_called_in(world, chats, lines):
    """A seat posts in every chat it covers, so one it was never called in
    is still listed, post only."""
    _bot_thread(world)
    world.seats.return_value = [_seat(SEMIS, "Semis coverage")]
    world.folders = {SEMIS: ("Semis coverage", "/home/workspace/Semis coverage")}
    world.chats.return_value = chats

    got = await mt.listing(_asker())

    assert _sections(got)[3] == [
        '"Semis coverage"',
        "  computer: Semis coverage",
        "  folder:   /home/workspace/Semis coverage",
        *lines,
    ]


@pytest.mark.asyncio
async def test_a_chat_its_handle_does_not_reach_is_listed_by_id(world):
    """A handle is one person's to draw, so the owner's own thread, or a
    second thread they may see, listed here or not, can hold the same one.
    It then names that thread or none, so the chat goes by its id."""
    _bot_thread(world)
    world.seats.return_value = [_seat(SEMIS, "Semis coverage")]
    world.chats.return_value = [
        _chat(1, SEMIS, title="Capex", handle="capex-1234"),
        _chat(2, SEMIS, title="Capex", handle="capex-1234"),
        _chat(3, SEMIS, title="Memory desk", handle="memory-desk-2291"),
        _chat(4, SEMIS, title="Notes", handle="notes-7781"),
    ]
    one, two, three, four = (f"t-{SEMIS[:2]}-{n}" for n in (1, 2, 3, 4))
    # ``notes-7781`` is also a thread's that no listing shows.
    world.reaching.side_effect = None
    world.reaching.return_value = {three}

    got = await mt.listing(_asker())

    world.reaching.assert_awaited_once_with(
        USER,
        {one: "capex-1234", two: "capex-1234", three: "memory-desk-2291", four: "notes-7781"},
    )
    width = len("group:memory-desk-2291") + 3
    assert _sections(got)[3] == [
        '"Semis coverage"',
        f'  {f"group:{one}".ljust(width)}"Capex"',
        f'  {f"group:{two}".ljust(width)}"Capex"',
        '  group:memory-desk-2291   "Memory desk"',
        f'  {f"group:{four}".ljust(width)}"Notes"',
    ]


@pytest.mark.asyncio
async def test_past_twenty_chats_the_older_ones_are_not_listed_or_named(world):
    """Naming a chat may draw its handle, so only those the block shows are:
    the first twenty the read gave, called or not."""
    _bot_thread(world)
    world.seats.return_value = [_seat(SEMIS, "Semis coverage")]
    world.chats.return_value = [
        _chat(n, SEMIS, title=None, called=n % 2 == 1) for n in range(1, 22)
    ]

    got = await mt.listing(_asker())

    block = _sections(got)[3]
    called = [f"  group:chat-{n}" for n in range(1, 21, 2)]
    post_only = [f"  group:chat-{n}" for n in range(2, 21, 2)]
    assert block == [
        '"Semis coverage"', *called, POST_ONLY, *post_only, "  older ones not listed"
    ]
    (rows,) = world.named.await_args.args
    assert rows == world.chats.return_value[: mt.CHATS_PER_WORKSPACE]


@pytest.mark.asyncio
async def test_a_bot_with_no_seat_that_counts_has_no_group_section(world):
    _bot_thread(world)

    got = await mt.listing(_asker())

    assert _sections(got) == [mt.INTRO.split("\n"), DM, NO_APPS]
    world.chats.assert_not_awaited()


@pytest.mark.asyncio
async def test_with_no_gateway_a_bot_still_lists_its_dm_and_group_chats(world, monkeypatch):
    _no_gateway(monkeypatch)
    _bot_thread(world)
    world.seats.return_value = [_seat(SEMIS, "Semis coverage")]
    world.chats.return_value = [_chat(1, SEMIS, title=None, handle="memory-desk-2291")]

    got = await mt.listing(_asker())

    assert _sections(got) == [
        mt.INTRO.split("\n"),
        DM,
        GROUP_HEAD,
        ['"Semis coverage"', "  group:memory-desk-2291"],
    ]
    assert world.requests == []


# -- messaging apps ------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_full_apps_section(world):
    world.reply = _gateway(
        targets=[
            {"address": "feishu:@me", "platform": "feishu", "kind": "dm",
             "name": "Your Feishu chat with the bot", "preferred": True},
            {"address": "feishu:oc_9a41", "platform": "feishu", "kind": "group",
             "name": "Research", "thread": {"last_used_at": NOW - 3 * 3600}},
            {"address": "slack:T1", "platform": "slack", "kind": "dm",
             "name": "Your Slack DM (Acme)"},
            {"address": "slack:T2", "platform": "slack", "kind": "dm",
             "name": "Your Slack DM (Beta)"},
        ],
        unavailable=[
            {"platform": "discord", "reason": "not_linked", "message": "Link it."},
            {"platform": "telegram", "reason": "not_linked", "message": "Link it."},
            {"platform": "imessage", "reason": "disabled",
             "message": "The user switched iMessage off for the agent."},
            {"platform": "email", "reason": "opted_out"},
        ],
        settings_url=SETTINGS,
    )

    got = await mt.listing(mt.Asker(USER))

    assert _sections(got)[2:] == [
        [
            "== Messaging apps ==",
            "A DM is private to the user. A group or channel is read by its members.",
        ],
        [
            "Feishu",
            "  feishu:@me       DM, preferred",
            '  feishu:oc_9a41   group "Research"; this conversation\'s thread is here, '
            "last used 3h ago",
        ],
        [
            "Slack",
            '  slack:T1         DM "Your Slack DM (Acme)"',
            '  slack:T2         DM "Your Slack DM (Beta)"',
        ],
        [
            "Not connected: Discord, Telegram",
            "iMessage: The user switched iMessage off for the agent.",
            "Email: opted_out",
            f"Settings: {SETTINGS}",
        ],
    ]


@pytest.mark.asyncio
async def test_malformed_entries_are_left_out(world):
    world.reply = _gateway(
        targets=["slack:T9", {"kind": "dm"}, {"address": "", "kind": "dm"},
                 {"address": "slack:T1", "kind": "dm"}],
        unavailable=["discord", {"reason": "not_linked"}, {"platform": "", "reason": "x"}],
    )

    got = await mt.listing(mt.Asker(USER))

    assert _sections(got)[2:] == [
        [
            "== Messaging apps ==",
            "A DM is private to the user. A group or channel is read by its members.",
        ],
        ["Slack", "  slack:T1   DM"],
    ]


@pytest.mark.asyncio
async def test_only_unavailable_apps_say_so_with_no_dm_sentence(world):
    world.reply = _gateway(
        unavailable=[{"platform": "slack", "reason": "not_linked"}], settings_url=SETTINGS
    )

    got = await mt.listing(mt.Asker(USER))

    assert _sections(got)[2] == [
        "== Messaging apps ==",
        "Not connected: Slack",
        f"Settings: {SETTINGS}",
    ]


@pytest.mark.asyncio
async def test_no_app_connected_names_the_settings(world):
    world.reply = httpx.Response(200, json={"targets": [], "settings_url": SETTINGS})

    got = await mt.listing(mt.Asker(USER))

    assert _sections(got)[2] == [*NO_APPS, f"Settings: {SETTINGS}"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reply",
    [
        httpx.ConnectError("refused"),
        httpx.Response(503, json={}),
        httpx.Response(200, json=LISTING_FAILED),
    ],
    ids=["unreachable", "failed", "listing-failed"],
)
@pytest.mark.parametrize(
    ("bot", "here"),
    [
        (False, ["== This conversation ==", mt.HERE_UNKNOWN]),
        # Its own chat needs nothing of the service.
        (True, DM),
    ],
    ids=["sender", "bot"],
)
async def test_a_listing_that_failed_leaves_the_conversation_and_apps_unknown(
    world, reply, bot, here
):
    if bot:
        _bot_thread(world)
    else:
        _thread(world)
    world.reply = reply

    got = await mt.listing(_asker())

    assert _sections(got) == [mt.INTRO.split("\n"), here, ["== Messaging apps ==", mt.APPS_UNKNOWN]]


@pytest.mark.asyncio
async def test_one_app_down_is_still_a_listing(world):
    world.reply = _gateway(
        unavailable=[
            {"platform": "slack", "reason": "unavailable", "message": "Try later."},
            {"platform": "discord", "reason": "not_linked"},
        ],
    )

    got = await mt.listing(mt.Asker(USER))

    assert _sections(got)[1:] == [
        ["== This conversation ==", NOT_HERE],
        ["== Messaging apps ==", "Not connected: Discord", "Slack: Try later."],
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("ago", "phrase"),
    [(0, "just now"), (60, "1m ago"), (3600, "1h ago"), (48 * 3600, "2d ago"), (-5, "just now")],
)
async def test_each_age_bucket(world, ago, phrase):
    world.reply = _gateway(
        targets=[
            {"address": "slack:T1/C2", "kind": "channel", "name": "#research",
             "thread": {"last_used_at": NOW - ago}},
        ]
    )

    got = await mt.listing(mt.Asker(USER))

    assert _sections(got)[3][1] == (
        '  slack:T1/C2   channel "#research"; this conversation\'s thread is here, '
        f"last used {phrase}"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "thread", ["junk", [], {}, {"last_used_at": None}, {"last_used_at": True}, {"last_used_at": 1.5}]
)
async def test_a_malformed_thread_or_preferred_leaves_the_line_alone(world, thread):
    world.reply = _gateway(
        targets=[{"address": "slack:T1", "kind": "dm", "preferred": "true", "thread": thread}]
    )

    got = await mt.listing(mt.Asker(USER))

    assert _sections(got)[3] == ["Slack", "  slack:T1   DM"]
