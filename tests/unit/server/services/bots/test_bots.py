"""Bots: the conversation's thread, its title, and the work it hands off."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException

from src.server.database import bots as bots_db
from src.server.database.conversation.threads_write import BotConversation
from src.server.database.home_workspace import get_home_workspace_id
from src.server.models.bot import BotCreateIn, BotUpdateIn
from src.server.services.bots import service, suggest
from src.server.services.bots.suggest import _SuggestedName, checked_suggestions

USER = "u-1"
ORIGIN = "66666666-6666-4666-8666-666666666666"
BOT_ID = "22222222-2222-4222-8222-222222222222"


@pytest.mark.asyncio
async def test_a_bot_of_reach_all_gets_its_conversation_in_home_titled_with_its_name(
    mock_db_connection,
):
    home = get_home_workspace_id(USER)
    made = AsyncMock()
    with (
        patch.object(service, "get_or_create_home_workspace", AsyncMock(return_value={"workspace_id": home})),
        patch.object(service.bots_db, "insert_bot", AsyncMock()) as inserted,
        patch.object(service, "create_thread", made),
        patch.object(service, "issue_new", AsyncMock()) as issue,
        patch.object(service.bots_db, "get_bot", AsyncMock(return_value={"bot_id": BOT_ID})) as read,
    ):
        created = await service.create_bot(
            USER, BotCreateIn(description="Watch semis.", name="Mira", handle="mira")
        )
    # Read on the transaction that made it.
    assert created == {"bot_id": BOT_ID}
    assert read.await_args.kwargs["conn"] is mock_db_connection
    # Its title is the bot's name, so its handle is written in the same
    # transaction rather than by a title call.
    issue.assert_awaited_once_with(
        made.await_args.kwargs["conversation_thread_id"], "Mira", conn=mock_db_connection
    )

    thread = made.await_args.kwargs
    assert thread["workspace_id"] == home
    assert thread["title"] == "Mira"
    assert thread["conn"] is mock_db_connection
    assert thread["bot"] == BotConversation(inserted.await_args.kwargs["bot_id"])


@pytest.mark.asyncio
async def test_a_hand_off_from_an_agents_thread_is_created_with_handed_off_from(
    mock_db_connection, mock_cursor
):
    from src.server.database.conversation import thread_existence, threads_write
    from src.server.database.conversation.threads_write import HandedOff

    mock_cursor.fetchone.side_effect = [{"workspace_id": "ws-1"}, None]
    made = AsyncMock()
    with (
        patch.object(threads_write, "create_thread", made),
        patch(
            "src.utils.cache.redis_cache.get_cache_client",
            return_value=SimpleNamespace(enabled=False, client=None),
        ),
    ):
        await thread_existence.ensure_thread_exists(
            workspace_id="ws-1",
            conversation_thread_id="t-new",
            user_id=USER,
            initial_query="",
            handed_off_from=ORIGIN,
        )

    assert made.await_args.kwargs["bot"] == HandedOff(ORIGIN, USER)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "origin",
    [
        None,
        {"type": "automation", "id": ORIGIN},
        {"type": "agent", "id": None},
    ],
)
async def test_only_an_agents_origin_sets_handed_off_from(origin):
    from src.server.handlers.chat import request_prep
    from src.server.models.chat import ChatRequest

    request = ChatRequest.model_validate({"messages": [], "origin": origin})
    ensure = AsyncMock(return_value=True)
    with patch.object(request_prep.qr_db, "ensure_thread_exists", ensure):
        await request_prep._ensure_thread_row(
            request, "t-new", "ws-1", USER, initial_query=""
        )
    assert "handed_off_from" not in ensure.await_args.kwargs


@pytest.mark.asyncio
async def test_an_agents_origin_names_the_dispatching_thread():
    from src.server.handlers.chat import request_prep
    from src.server.models.chat import ChatRequest

    request = ChatRequest.model_validate(
        {"messages": [], "origin": {"type": "agent", "id": ORIGIN}}
    )
    ensure = AsyncMock(return_value=True)
    with patch.object(request_prep.qr_db, "ensure_thread_exists", ensure):
        await request_prep._ensure_thread_row(
            request, "t-new", "ws-1", USER, initial_query=""
        )
    assert ensure.await_args.kwargs["handed_off_from"] == ORIGIN


@pytest.mark.asyncio
async def test_a_handed_off_thread_takes_the_bot_only_where_the_sender_owns_everything(
    mock_db_connection, mock_cursor
):
    """The dispatching thread, its bot and the new thread's workspace are each
    the sender's, or the insert stamps no bot."""
    from src.server.database.conversation.threads_write import HandedOff, create_thread

    mock_cursor.fetchone.return_value = {"thread_index": 1}
    await create_thread(
        conversation_thread_id="66666666-6666-4666-8666-000000000001",
        workspace_id="ws-1",
        current_status="in_progress",
        bot=HandedOff(ORIGIN, USER),
    )

    sql, params = mock_cursor.execute.await_args.args
    assert "b.user_id = %s" in sql and "w.user_id = %s" in sql
    assert params[-4:] == [ORIGIN, USER, "ws-1", USER]


@pytest.mark.asyncio
async def test_a_hand_off_whose_origin_is_no_thread_id_stamps_no_bot(
    mock_db_connection, mock_cursor
):
    from src.server.database.conversation.threads_write import HandedOff, create_thread

    mock_cursor.fetchone.return_value = {"thread_index": 1}
    await create_thread(
        conversation_thread_id="66666666-6666-4666-8666-000000000001",
        workspace_id="ws-1",
        current_status="in_progress",
        bot=HandedOff("not-a-thread", USER),
    )

    assert "bot_id" not in mock_cursor.execute.await_args.args[0].split("VALUES")[0]


def _refused(coro_error):
    """The status and type an HTTPException of the service carries."""
    return coro_error.value.status_code, coro_error.value.detail["type"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("raised", "refusal"),
    [
        (lambda: bots_db.HandleTaken("mira"), (409, "handle_taken")),
        (lambda: bots_db.DescriptionRequired(), (422, "description_required")),
        (lambda: bots_db.WorkspaceFixed(), (422, "workspace_fixed")),
        (lambda: bots_db.WorkspaceGone(), (404, "workspace_not_found")),
    ],
)
async def test_update_maps_the_databases_refusals_to_http(raised, refusal):
    with patch.object(service.bots_db, "update_bot", AsyncMock(side_effect=raised())):
        with pytest.raises(HTTPException) as caught:
            await service.update_bot(USER, BOT_ID, BotUpdateIn(handle="mira"))
    assert _refused(caught) == refusal


@pytest.mark.asyncio
async def test_a_bot_that_is_not_the_persons_is_not_found():
    with patch.object(service.bots_db, "update_bot", AsyncMock(return_value=None)):
        with pytest.raises(HTTPException) as caught:
            await service.update_bot(USER, BOT_ID, BotUpdateIn(name="Mira"))
    assert _refused(caught) == (404, "bot_not_found")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("body", "sent"),
    [
        # A description of the person's own turns keeping off.
        (BotUpdateIn(description="Watch semis."), {"keeps_description": False}),
        (
            BotUpdateIn(description="Watch semis.", settings={"keeps_description": True}),
            {"keeps_description": True},
        ),
        (BotUpdateIn(description=""), {}),
        (BotUpdateIn(settings={"keeps_description": True}), {"keeps_description": True}),
    ],
)
async def test_a_description_the_person_sends_turns_keeping_off_unless_the_change_says_otherwise(
    body, sent
):
    update = AsyncMock(return_value={"bot_id": BOT_ID, "thread_id": None})
    with patch.object(service.bots_db, "update_bot", update):
        await service.update_bot(USER, BOT_ID, body)
    changes = update.await_args.kwargs
    assert {k: v for k, v in changes.items() if k == "keeps_description"} == sent


@pytest.mark.asyncio
async def test_a_rename_is_published_with_the_conversations_own_update_time():
    row = {
        "bot_id": BOT_ID,
        "thread_id": "t-1",
        "conversation": {"workspace_id": "ws-1", "updated_at": "2026-12-13T10:00:00Z"},
    }
    with (
        patch.object(service.bots_db, "update_bot", AsyncMock(return_value=row)),
        patch(
            "src.server.services.thread_feed.publish_thread_title", AsyncMock()
        ) as publish,
    ):
        await service.update_bot(USER, BOT_ID, BotUpdateIn(name="Mira"))
        await service.update_bot(USER, BOT_ID, BotUpdateIn(description="x"))

    publish.assert_awaited_once_with(
        user_id=USER,
        thread_id="t-1",
        workspace_id="ws-1",
        title="Mira",
        updated_at="2026-12-13T10:00:00Z",
        # A person's bot: its conversation's events are theirs alone.
        shared_org=None,
    )


@pytest.mark.asyncio
async def test_a_shared_bots_rename_is_published_to_everyone_it_is_for():
    row = {
        "bot_id": BOT_ID,
        "thread_id": "t-1",
        "conversation": {"workspace_id": "ws-sage", "updated_at": "2026-12-13T10:00:00Z"},
    }
    org_of = AsyncMock(return_value="org-n")
    with (
        patch.object(service.bots_db, "update_bot", AsyncMock(return_value=row)),
        patch("src.server.services.shared_workspaces.access.shared_org_of", org_of),
        patch(
            "src.server.services.thread_feed.publish_thread_title", AsyncMock()
        ) as publish,
    ):
        await service.update_bot("shared-sage", BOT_ID, BotUpdateIn(name="Sage"))

    org_of.assert_awaited_once_with("ws-sage")
    assert publish.await_args.kwargs["shared_org"] == "org-n"


def test_a_model_sent_on_the_bot_update_is_refused():
    """A bot's model lives on its conversation thread (PATCH /threads/{id})."""
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        BotUpdateIn.model_validate({"model": "gpt-x"})
    with pytest.raises(ValidationError):
        BotUpdateIn.model_validate({"effort": "high"})


@pytest.mark.asyncio
async def test_deleting_a_bot_ends_what_archiving_its_thread_ends_after_the_commit():
    archived = {"thread_id": "t-1", "workspace_id": "ws-1"}
    with (
        patch.object(service.bots_db, "delete_bot", AsyncMock(return_value=([archived], []))),
        patch(
            "src.server.services.thread_archive.thread_archived", AsyncMock()
        ) as ended,
    ):
        await service.delete_bot(USER, BOT_ID)
    ended.assert_awaited_once_with(
        user_id=USER, thread_id="t-1", workspace_id="ws-1", shared_org=None
    )


@pytest.mark.asyncio
async def test_a_deleted_bots_photo_goes_after_what_archiving_ends():
    """Object storage is called last, so a slow or failed call neither holds
    up nor skips the archive's notifications, wakeups and command stops."""
    archived = {"thread_id": "t-1", "workspace_id": "ws-1"}
    removed = [{"bot_id": BOT_ID, "avatar": {"kind": "photo", "url": "u"}}]
    order: list[str] = []
    with (
        patch.object(service.bots_db, "delete_bot", AsyncMock(return_value=([archived], removed))),
        patch(
            "src.server.services.thread_archive.thread_archived",
            AsyncMock(side_effect=lambda **_: order.append("archived")),
        ),
        patch(
            "src.server.services.bots.avatar.drop_removed",
            AsyncMock(side_effect=lambda rows: order.append("photos")),
        ) as dropped,
    ):
        await service.delete_bot(USER, BOT_ID)
    assert order == ["archived", "photos"]
    dropped.assert_awaited_once_with(removed)


@pytest.mark.asyncio
async def test_deleting_a_bot_with_no_thread_ends_nothing_and_a_missing_one_is_not_found():
    with (
        patch.object(service.bots_db, "delete_bot", AsyncMock(return_value=([], []))),
        patch(
            "src.server.services.thread_archive.thread_archived", AsyncMock()
        ) as ended,
    ):
        await service.delete_bot(USER, BOT_ID)
    ended.assert_not_awaited()

    with patch.object(service.bots_db, "delete_bot", AsyncMock(return_value=None)):
        with pytest.raises(HTTPException) as caught:
            await service.delete_bot(USER, BOT_ID)
    assert _refused(caught) == (404, "bot_not_found")


@pytest.mark.asyncio
async def test_the_work_a_bot_handed_off_is_read_as_the_thread_list_reads_it():
    reads = AsyncMock(return_value=([], 0))
    with (
        patch.object(service.bots_db, "has_bot", AsyncMock(return_value=True)),
        patch("src.server.database.conversation.get_threads_for_user", reads),
    ):
        assert await service.bot_work_threads(USER, BOT_ID, limit=10, offset=0) == ([], 0)
        assert reads.await_args.kwargs["work_of_bot"] == BOT_ID
        assert reads.await_args.kwargs["sort_by"] == "created_at"
        await service.bot_work_threads(
            USER, BOT_ID, limit=10, offset=0, sort_by="updated_at"
        )
        assert reads.await_args.kwargs["sort_by"] == "updated_at"


@pytest.mark.asyncio
async def test_a_rename_retitles_the_conversation_thread_in_the_same_transaction(
    mock_db_connection,
):
    mock_db_connection.execute = AsyncMock(return_value=MagicMock(rowcount=1))
    with patch.object(bots_db, "get_bot", AsyncMock(return_value={"bot_id": BOT_ID})):
        await bots_db.update_bot(BOT_ID, USER, name="Ada")

    (bot_sql, _), (thread_sql, thread_params) = (
        c.args for c in mock_db_connection.execute.await_args_list
    )
    assert bot_sql.startswith("UPDATE bots SET")
    assert "UPDATE conversation_threads" in thread_sql
    assert thread_params == ("Ada", BOT_ID)


def _workspace_read(live: bool) -> MagicMock:
    """What ``hold_live_workspace``'s read finds: the row, or nothing."""
    return MagicMock(rowcount=0, fetchone=AsyncMock(return_value=(1,) if live else None))


@pytest.mark.asyncio
async def test_a_bot_that_lives_in_a_workspace_refuses_another(mock_db_connection):
    mock_db_connection.execute = AsyncMock(return_value=_workspace_read(live=True))
    with patch.object(bots_db, "has_bot", AsyncMock(return_value=True)):
        with pytest.raises(bots_db.WorkspaceFixed):
            await bots_db.update_bot(BOT_ID, USER, workspace_id="ws-2")
    assert "reach = 'all' OR workspace_id IS NOT DISTINCT FROM" in (
        mock_db_connection.execute.await_args.args[0]
    )


@pytest.mark.asyncio
async def test_a_workspace_deleted_since_it_was_read_is_held_off_then_refused(mock_db_connection):
    """The row is held FOR KEY SHARE before any bot row, so a delete under way
    is waited out and its tombstone read; one after waits for this write and
    then removes or clears the bot (``retire_for_workspace``)."""
    mock_db_connection.execute = AsyncMock(return_value=_workspace_read(live=False))
    with pytest.raises(bots_db.WorkspaceGone):
        await bots_db.update_bot(BOT_ID, USER, workspace_id="ws-2")
    (sql, params), = (c.args for c in mock_db_connection.execute.await_args_list)
    assert "status <> 'deleted'" in sql and "FOR KEY SHARE" in sql and params == ("ws-2",)

    mock_db_connection.execute.reset_mock()
    with pytest.raises(bots_db.WorkspaceGone):
        await bots_db.insert_bot(
            mock_db_connection, bot_id=BOT_ID, user_id=USER, name="Mira", handle="mira",
            description="d", reach="workspace", workspace_id="ws-2", settings={},
            keeps_description=False,
        )
    assert not any("INSERT" in c.args[0] for c in mock_db_connection.execute.await_args_list)


@pytest.mark.asyncio
async def test_a_description_the_database_refuses_is_description_required(mock_db_connection):
    import psycopg

    mock_db_connection.execute = AsyncMock(
        side_effect=psycopg.errors.CheckViolation("ck_bots_description")
    )
    with (
        patch.object(bots_db.errors, "_unique_violation_constraint", lambda e: "ck_bots_description"),
        pytest.raises(bots_db.DescriptionRequired),
    ):
        await bots_db.update_bot(BOT_ID, USER, description="")


@pytest.mark.parametrize(
    ("row", "bot_id"),
    [
        ({"bot_id": BOT_ID, "bot_role": "conversation"}, BOT_ID),
        # Work the bot handed off is an ordinary thread to its agent.
        ({"bot_id": BOT_ID, "bot_role": "work"}, None),
        ({"bot_id": None, "bot_role": None}, None),
        # A role is read only beside its bot.
        ({"bot_id": None, "bot_role": "conversation"}, None),
        (None, None),
    ],
)
def test_only_a_bots_own_conversation_names_its_bot(row, bot_id):
    from src.server.models.bot import conversation_bot_id

    assert conversation_bot_id(row) == bot_id


def test_suggested_handles_are_repaired_and_never_one_the_person_holds():
    names = [
        _SuggestedName(name="Mira", handle="mira"),  # taken: numbered
        _SuggestedName(name="Kai Ito", handle="Kai Ito!"),  # cleaned
        _SuggestedName(name="小周", handle="xiaozhou"),
        _SuggestedName(name="mira", handle="mira-x"),  # the same name again
        _SuggestedName(name="Ledger", handle="ledger"),
    ]

    out = checked_suggestions(names, taken={"mira"})

    assert [(s.name, s.handle) for s in out] == [
        ("Mira", "mira-2"),
        ("Kai Ito", "kai-ito"),
        ("小周", "xiaozhou"),
    ]


def test_a_name_with_no_usable_handle_is_dropped():
    out = checked_suggestions([_SuggestedName(name="小周", handle="小周")], taken=set())
    assert out == []


def test_a_suggestion_whose_handle_would_be_cut_is_dropped():
    names = [
        _SuggestedName(name="Quarterly Earnings Analyst", handle="quarterly-earnings-analyst"),
        _SuggestedName(name="Morning Brief Desk", handle="morning-brief-desk"),
        _SuggestedName(name="Deal Flow Tracker Desks", handle="deal-flow-tracker-desks"),
    ]
    out = checked_suggestions(names, taken={"deal-flow-tracker-desks"})
    # The last is whole but taken, and numbered it would no longer fit.
    assert [(s.name, s.handle) for s in out] == [("Morning Brief Desk", "morning-brief-desk")]


def test_role_names_may_take_three_words_and_the_rest_two():
    role, playful = suggest.system_prompt("role"), suggest.system_prompt("playful")
    assert "one to three words, at most 24 characters" in role
    assert "one or two words, at most 24 characters" in playful
    pool = suggest.STYLE_POOLS["role"]
    assert any(len(n.split()) == 3 for n in pool) and any(len(n.split()) == 2 for n in pool)
    assert all(suggest.whole_handle_from(n) for p in suggest.STYLE_POOLS.values() for n in p)


def test_a_name_already_shown_is_never_suggested_again():
    names = [
        _SuggestedName(name="Scout", handle="scout"),
        _SuggestedName(name="ledger", handle="ledger"),
        _SuggestedName(name="Tape", handle="tape"),
    ]
    out = checked_suggestions(names, taken=set(), avoid=["scout", "Ledger"])
    assert [s.name for s in out] == ["Tape"]


def test_names_are_english_unless_the_note_says_otherwise_and_a_style_sets_the_kind():
    mixed, mythic = suggest.system_prompt(), suggest.system_prompt("mythic")
    assert "Is in English, unless the person's note asks for another language." in mixed
    assert "language of the description" not in mixed
    assert "a person-like first name, or a short role or task name" in mixed
    assert "a name from myth or legend, such as Juno or Atlas" in mythic
    assert "role or task name" not in mythic  # only the chosen style's line


def test_the_note_and_the_shown_names_ride_in_the_nonce_tags_and_only_when_given():
    bare = suggest.build_user_prompt("", [])
    assert "(none)" in bare and "<note_" not in bare and "names_already_shown" not in bare

    full = suggest.build_user_prompt("Watch semis.", ["Semis"], "Greek gods", ["Ada", "Max"])
    nonce = full.split("<bot_description_", 1)[1].split(" ", 1)[0]
    assert f'<note_{nonce} user_supplied="true">\nGreek gods\n</note_{nonce}>' in full
    assert f'<names_already_shown_{nonce} user_supplied="true">\nAda\nMax\n' in full


@pytest.mark.asyncio
@pytest.mark.parametrize("style", [None, "person", "role", "playful", "mythic"])
async def test_a_redraw_from_a_fixed_list_skips_shown_names_until_it_runs_out(style):
    pool = suggest.STYLE_POOLS[style]
    with patch.object(suggest.bots_db, "list_handles", AsyncMock(return_value=set())):
        shown: list[str] = []
        while True:
            out = await suggest.pooled_bot_names(USER, style=style, avoid=shown)
            if not out.suggestions:
                break
            names = [s.name for s in out.suggestions]
            assert not set(names) & set(shown)
            shown += names

    assert sorted(shown) == sorted(pool)


@pytest.mark.asyncio
async def test_a_name_in_use_is_drawn_last_from_a_fixed_list_whatever_its_length():
    pool = suggest.STYLE_POOLS["role"]
    taken = {suggest.whole_handle_from(name) for name in pool[:-3]}
    assert "deal-tracker" in taken
    with patch.object(suggest.bots_db, "list_handles", AsyncMock(return_value=taken)):
        out = await suggest.pooled_bot_names(USER, style="role")

    assert {s.name for s in out.suggestions} == set(pool[-3:])


@pytest.mark.asyncio
async def test_a_note_with_no_description_asks_the_model_with_no_workspaces():
    llm = SimpleNamespace(
        complete=AsyncMock(
            return_value=suggest.BotNamesSchema(
                names=[
                    _SuggestedName(name="Ada", handle="ada"),  # shown already
                    _SuggestedName(name="小安", handle="xiao-an"),
                ],
                workspace=1,
            )
        )
    )
    workspaces = AsyncMock(return_value=([{"workspace_id": "ws-1", "name": "Semis"}], 1))
    with (
        patch("src.server.runtime.llm_service", llm, create=True),
        patch.object(suggest.bots_db, "list_handles", AsyncMock(return_value=set())),
        patch.object(suggest, "get_workspaces_for_user", workspaces),
    ):
        out = await suggest.suggest_bot_names(
            USER, "", note="Chinese names", style="person", avoid=["Ada"]
        )

    assert [(s.name, s.handle) for s in out.suggestions] == [("小安", "xiao-an")]
    assert out.workspace_id is None
    workspaces.assert_not_awaited()
    call = llm.complete.await_args.kwargs
    assert call["slot"] == "background"
    assert "such as Ada or Mira" in call["system_prompt"]
    assert "Chinese names" in call["user_prompt"] and "\nAda\n" in call["user_prompt"]


@pytest.mark.asyncio
async def test_a_slow_names_call_answers_no_suggestions():
    async def slow(**_):
        await asyncio.sleep(1)

    llm = SimpleNamespace(complete=slow)
    with (
        patch("src.server.runtime.llm_service", llm, create=True),
        patch.object(suggest, "_LLM_TIMEOUT_S", 0.01),
        patch.object(suggest.bots_db, "list_handles", AsyncMock(return_value=set())),
        patch.object(suggest, "get_workspaces_for_user", AsyncMock(return_value=([], 0))),
    ):
        out = await suggest.suggest_bot_names(USER, "Watch semis.")

    assert out.suggestions == [] and out.workspace_id is None


def test_a_model_suggestion_already_one_of_their_bots_is_dropped_not_numbered():
    out = checked_suggestions(
        [
            _SuggestedName(name="Ada", handle="ada"),
            _SuggestedName(name="Deal Tracker", handle="deal-tracker"),
            _SuggestedName(name="Mira", handle="mira"),
        ],
        taken={"ada", "deal-tracker"},
        number_taken=False,
    )
    assert [(s.name, s.handle) for s in out] == [("Mira", "mira")]


@pytest.mark.asyncio
async def test_the_prompt_shows_a_bounded_number_of_the_persons_handles():
    llm = SimpleNamespace(complete=AsyncMock(return_value=suggest.BotNamesSchema(names=[])))
    taken = {f"bot-{i:04d}" for i in range(1000)}
    with (
        patch("src.server.runtime.llm_service", llm, create=True),
        patch.object(suggest.bots_db, "list_handles", AsyncMock(return_value=taken)),
        patch.object(suggest, "get_workspaces_for_user", AsyncMock(return_value=([], 0))),
    ):
        await suggest.suggest_bot_names(USER, "Watch semis.", avoid=["Ada"])

    prompt = llm.complete.await_args.kwargs["user_prompt"]
    shown = sum(1 for h in taken if f"\n{h}\n" in prompt)
    assert 0 < shown <= suggest.SHOWN_HANDLES_MAX
    assert "\nAda\n" in prompt


@pytest.mark.asyncio
async def test_a_bot_delete_reads_back_each_removed_bots_look_in_the_delete_itself():
    """The photo to delete comes from the row the delete removed, not a read
    before it that a new upload could pass."""
    cur = AsyncMock()
    cur.fetchall = AsyncMock(return_value=[{"bot_id": BOT_ID, "avatar": {"kind": "photo", "url": "u"}}])
    removed = await bots_db._delete_bots(cur, "bot_id = %s", (BOT_ID,))
    sql = cur.execute.await_args_list[-1].args[0]
    assert sql.startswith("DELETE FROM bots") and "RETURNING bot_id, settings->'avatar'" in sql
    assert removed == [{"bot_id": BOT_ID, "avatar": {"kind": "photo", "url": "u"}}]
