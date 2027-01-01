"""Calling a workspace bot in a group chat (``services/bots/shared_calls.py``).

From a chat of its own workspace anyone who reaches the chat calls it. From
another workspace's chat the bot's workspace must answer other workspaces'
calls (``bot_outside_calls``, off by default, read before anything else), the
caller must reach both workspaces, the chat's workspace must let members'
bots in and the bot's must let the caller take its work outside. Who else
reads either is not asked, as nothing of the chat is kept where the bot's
workspace reads. Otherwise the @ list greys the bot with why (``seats``) and
a post calling it is refused with the same reason (``thread_posts.service``).
``la groups`` reads as the bot itself, its own workspace's chats alone
(``readable``).
"""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException

from src.server.database.shared_workspaces import SharedRow
from src.server.services import account
from src.server.services.bots import seats, shared_calls
from src.server.services.shared_workspaces import access
from src.server.services.thread_posts import service as posts

ORG = "org-1"
CY = "u-cy"
HOME_HOLDER = "shared-home"
CHAT_HOLDER = "shared-chat"
HOME_WS = "w-home"
CHAT_WS = "w-chat"
THREAD = "11111111-1111-4111-8111-111111111111"
BOT = "b0b00000-0000-4000-8000-0000000000b0"
T0 = datetime(2026, 12, 17, 9, 0, tzinfo=timezone.utc)

HOME = SharedRow(
    HOME_WS, HOME_HOLDER, ORG, everyone=False, created_by="u-ana", share_out="members",
    bot_outside_calls=True,
)
#: ``HOME`` as a workspace is made: its bots answer no other workspace.
HOME_OFF = replace(HOME, bot_outside_calls=False)
CHAT = SharedRow(CHAT_WS, CHAT_HOLDER, ORG, everyone=False, created_by="u-ana", share_out="members")
#: A ``callees`` row of a bot living in ``HOME``.
CALLEE = {"bot_id": BOT, "holder_id": HOME_HOLDER, "workspace_id": HOME_WS, "name": "Desk"}
GROUP_CHAT = {"user_id": CHAT_HOLDER, "workspace_id": CHAT_WS, "group_chat": True}


#: Before the fixture below stands in for it.
_ORG_ALLOWS = shared_calls.org_allows


@pytest.fixture(autouse=True)
def _org_has_them():
    """The bots' organization has workspace bots on, unless a test says not."""
    with patch.object(shared_calls, "org_allows", AsyncMock(return_value=True)) as allows:
        yield allows


def _shared(row: SharedRow = CHAT) -> access.SharedAccess:
    return access.SharedAccess(row, CY, "member")


# -- the rule ------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("home", "chat", "rule", "expected"),
    [
        (HOME, CHAT, ("members", False), "callable"),
        # The chat's own rule on what leaves it is not asked: its words stay
        # with those who read both.
        (HOME, replace(CHAT, share_out="none"), ("members", False), "callable"),
        (HOME, CHAT, ("none", True), "kept_inside"),
        (HOME, CHAT, ("managers", False), "kept_inside"),
        (HOME, CHAT, ("managers", True), "callable"),
        (HOME, replace(CHAT, member_bots=False), None, "members_bots_off"),
        # Off is the default, and is read before any rule.
        (HOME_OFF, CHAT, None, "outside_calls_off"),
        (HOME_OFF, replace(CHAT, member_bots=False), None, "outside_calls_off"),
        # Its own workspace's chat, whatever that workspace says.
        (HOME_OFF, replace(HOME_OFF, member_bots=False), None, "callable"),
    ],
)
async def test_why_a_workspace_bot_may_or_may_not_be_called(home, chat, rule, expected):
    from src.server.services.shared_workspaces import share_out

    read = AsyncMock(return_value=rule)
    with patch.object(share_out, "rule_for", read):
        assert await shared_calls.verdict_from(_shared(home), _shared(chat)) == expected
    if rule is None:
        read.assert_not_awaited()
    else:
        read.assert_awaited_once_with(_shared(home))


@pytest.mark.asyncio
async def test_a_chat_of_the_bots_own_workspace_is_callable_with_nothing_read():
    reach = AsyncMock()
    with patch.object(access, "shared_access", reach):
        assert (await shared_calls.held_verdict(CALLEE, _shared(HOME)))[0] == "callable"
    reach.assert_not_awaited()


@pytest.mark.asyncio
async def test_its_own_workspaces_chat_calls_it_only_while_its_organization_has_them(_org_has_them):
    """Read through the caller's own account; one that cannot be read is an
    outage, which a delivery retries and a post answers 503 for."""
    _org_has_them.return_value = False
    assert (await shared_calls.held_verdict(CALLEE, _shared(HOME)))[0] == "not_for_you"
    _org_has_them.assert_awaited_once_with(HOME, sender=CY)
    _org_has_them.return_value = None
    with pytest.raises(account.AccountUnknown):
        await shared_calls.held_verdict(CALLEE, _shared(HOME))
    # A call from another workspace's chat asks it of the bot's workspace.
    home = access.Access(HOME_HOLDER, _shared(HOME))
    _org_has_them.return_value = False
    with patch.object(access, "shared_access", AsyncMock(return_value=home)):
        assert (await shared_calls.held_verdict(CALLEE, _shared()))[0] == "not_for_you"


@pytest.mark.asyncio
@pytest.mark.parametrize("allowed", [False, None], ids=["off", "unread"])
async def test_a_chat_lists_no_workspace_bot_its_organization_may_not_have(_org_has_them, allowed):
    _org_has_them.return_value = allowed
    assert "b-1" not in {b["bot_id"] for b in await _listed()}


@pytest.mark.asyncio
async def test_with_its_organization_off_a_chat_lists_no_workspace_bot(_org_has_them):
    _org_has_them.return_value = False
    assert await _listed() == []


@pytest.mark.asyncio
async def test_org_allows_reads_the_organizations_grant_through_the_sender():
    from src.server.services import features

    with patch.object(features, "shared_org_flags", AsyncMock(return_value={"workspace_bots": True})) as read:
        assert await _ORG_ALLOWS(HOME, sender=CY) is True
    with patch.object(features, "shared_org_flags", AsyncMock(return_value=None)):
        assert await _ORG_ALLOWS(HOME) is None
    read.assert_awaited_once_with(HOME, sender=CY)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "refusal",
    [access.NoAccess(status_code=404, detail="Workspace not found"), account.AccountSuspended(status_code=403, detail={"message": "suspended"})],
    ids=["not-reached", "suspended"],
)
async def test_a_caller_who_does_not_reach_the_bots_workspace_is_not_for_it(refusal):
    with patch.object(access, "shared_access", AsyncMock(side_effect=refusal)):
        assert (await shared_calls.held_verdict(CALLEE, _shared()))[0] == "not_for_you"


@pytest.mark.asyncio
async def test_a_caller_who_reaches_both_is_judged_by_the_bots_workspace():
    home = access.Access(HOME_HOLDER, _shared(HOME))
    judged = AsyncMock(return_value="kept_inside")
    with (
        patch.object(access, "shared_access", AsyncMock(return_value=home)) as reach,
        patch.object(shared_calls, "verdict_from", judged),
    ):
        assert (await shared_calls.held_verdict(CALLEE, _shared()))[0] == "kept_inside"
    reach.assert_awaited_once_with(HOME_WS, HOME_HOLDER, CY)
    judged.assert_awaited_once_with(home.shared, _shared())


@pytest.mark.asyncio
async def test_a_verdict_names_the_revisions_it_was_read_at():
    """A post holds both to its commit (``thread_posts.Member.revisions``)."""
    home = access.Access(HOME_HOLDER, _shared(replace(HOME, access_revision=7)))
    chat = _shared(replace(CHAT, access_revision=3))
    with (
        patch.object(access, "shared_access", AsyncMock(return_value=home)),
        patch.object(shared_calls, "verdict_from", AsyncMock(return_value="callable")),
    ):
        assert await shared_calls.held_verdict(CALLEE, chat) == ("callable", {HOME_WS: 7, CHAT_WS: 3})
    # Its own workspace's chat holds nothing of the kind.
    assert await shared_calls.held_verdict(CALLEE, _shared(HOME)) == ("callable", {})


# -- reached at a delivery -----------------------------------------------------


@pytest.fixture
def delivering():
    found = access.Access(CHAT_HOLDER, _shared())
    with (
        patch.object(shared_calls, "deployment_on", return_value=True),
        patch.object(access, "thread_access", AsyncMock(return_value=found)) as reach,
        patch.object(
            shared_calls, "held_verdict", AsyncMock(return_value=("callable", REVISIONS))
        ) as said,
    ):
        yield reach, said


#: What the verdict was read at, which the bot's post holds to its commit.
REVISIONS = {CHAT_WS: 3, HOME_WS: 7}


def _reached(meta=None, caller=CY, **kwargs):
    """``shared_calls.reached`` of a chat whose row reads ``meta``."""
    async def ask():
        with patch.object(
            shared_calls, "get_thread_auth_meta", AsyncMock(return_value=meta or GROUP_CHAT)
        ):
            return await shared_calls.reached(CALLEE, caller, THREAD, **kwargs)
    return ask()


@pytest.mark.asyncio
async def test_a_callable_bot_reaches_the_chat_as_its_caller(delivering):
    reach, _ = delivering
    found, revisions = await _reached()
    assert isinstance(found, access.Access) and revisions == REVISIONS
    reach.assert_awaited_once_with(THREAD, CY, meta=GROUP_CHAT)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "said",
    ["outside_calls_off", "kept_inside", "members_bots_off", "not_for_you"],
)
async def test_a_bot_no_longer_callable_there_is_not_seated(delivering, said):
    """A delivery drops a call whose bot's workspace turned outside calls
    off, or whose chat's workspace narrowed, while it waited."""
    delivering[1].return_value = said, REVISIONS
    assert await _reached() == "not_seated"


@pytest.mark.asyncio
async def test_a_chat_whose_workspace_was_deleted_is_over_with_nothing_read(delivering):
    """Terminal, not retried: no turn, no carried files (``mention._due``)."""
    reach, said = delivering
    meta = {**GROUP_CHAT, "workspace_status": "deleted"}
    found = await _reached(meta, unknown_raises=True)
    assert found == "thread_not_found"
    reach.assert_not_awaited()
    said.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_caller_who_lost_the_chat_reaches_nothing_and_an_outage_retries(delivering):
    reach, _ = delivering
    reach.side_effect = access.NoAccess(status_code=404, detail="Thread not found")
    assert await _reached() == "thread_not_found"
    reach.side_effect = account.AccountUnknown()
    assert await _reached() == "thread_not_found"
    with pytest.raises(account.AccountUnknown):
        await _reached(unknown_raises=True)


@pytest.mark.asyncio
async def test_nothing_is_reached_off_without_a_caller_or_outside_a_group_chat(delivering):
    reach, _ = delivering
    assert await _reached(caller=None) == "not_seated"
    found = await _reached({**GROUP_CHAT, "group_chat": False})
    assert found == "thread_not_found"
    with patch.object(shared_calls, "deployment_on", return_value=False):
        assert await _reached() == "not_seated"
    reach.assert_not_awaited()


# -- read as the bot itself ------------------------------------------------------


def _rows(*rows: SharedRow):
    by_id = {r.workspace_id: r for r in rows}
    return patch.object(
        shared_calls.shared_db, "get_shared_workspace", AsyncMock(side_effect=lambda w: by_id.get(w))
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("chat_ws", "expected"), [(HOME_WS, None), (CHAT_WS, "thread_not_found")], ids=["own", "other"]
)
async def test_a_workspace_bot_reads_its_own_workspaces_chats_alone(chat_ws, expected):
    """Even while its workspace answers other workspaces' calls: their chats
    are read in their own calls, never by ``la groups`` elsewhere."""
    meta = {**GROUP_CHAT, "workspace_id": chat_ws}
    with patch.object(shared_calls, "deployment_on", return_value=True), _rows(HOME, CHAT):
        assert await shared_calls.readable(CALLEE, THREAD, meta=meta) == expected
        found = await shared_calls.readable_workspaces(
            CALLEE, holder_id=HOME_HOLDER, workspace_id=HOME_WS
        )
    assert found == [{"workspace_id": HOME_WS, "thread_id": None}]


@pytest.mark.asyncio
async def test_a_bot_reads_no_chat_of_a_deleted_workspace():
    meta = {**GROUP_CHAT, "workspace_id": HOME_WS, "workspace_status": "deleted"}
    with patch.object(shared_calls, "deployment_on", return_value=True), _rows(HOME):
        assert await shared_calls.readable(CALLEE, THREAD, meta=meta) == "thread_not_found"


@pytest.mark.asyncio
async def test_a_bot_reads_no_chat_off_or_outside_a_group_chat():
    with patch.object(shared_calls, "deployment_on", return_value=False):
        assert await shared_calls.readable(CALLEE, THREAD, meta=GROUP_CHAT) == "not_seated"
    with patch.object(shared_calls, "deployment_on", return_value=True):
        found = await shared_calls.readable(CALLEE, THREAD, meta={**GROUP_CHAT, "group_chat": False})
    assert found == "thread_not_found"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("holder", "workspace"),
    [("shared-other", HOME_WS), (HOME_HOLDER, "w-other")],
    ids=["another-holder", "another-workspace"],
)
async def test_a_bot_moved_since_its_request_was_let_in_reads_nothing(holder, workspace):
    """A request its old workspace's computer filed never reads with the new
    workspace's reach: the row read now names the new holder and workspace."""
    read = AsyncMock(return_value=HOME)
    with (
        patch.object(shared_calls, "deployment_on", return_value=True),
        patch.object(shared_calls.shared_db, "get_shared_workspace", read),
    ):
        found = await shared_calls.readable_workspaces(CALLEE, holder_id=holder, workspace_id=workspace)
    assert found == []
    read.assert_not_awaited()


# -- the @ list ----------------------------------------------------------------


def _living(workspace_id: str, bot_id: str, holder: str) -> dict:
    return {
        "bot_id": bot_id, "name": "Desk", "handle": f"desk{bot_id[-1]}", "look": None,
        "holder_id": holder, "workspace_id": workspace_id, "workspace_name": workspace_id.title(),
        "created_at": T0,
    }


OWN = _living(CHAT_WS, "b-1", CHAT_HOLDER)
OTHER = _living(HOME_WS, "b-2", HOME_HOLDER)


def _listing(*, said: str = "callable", seat=None, caller_seat=None):
    from src.server.database import shared_bots as shared_bots_db
    from src.server.database import shared_workspaces as shared_db

    seat = seat if seat is not None else access.Seat(ORG)
    return (
        patch.object(shared_calls, "deployment_on", return_value=True),
        patch.object(shared_db, "get_shared_workspace", AsyncMock(return_value=CHAT)),
        patch.object(
            shared_bots_db, "living_in",
            AsyncMock(side_effect=lambda ids: [b for b in (OWN, OTHER) if b["workspace_id"] in ids]),
        ),
        patch.object(access, "caller_seat", caller_seat or AsyncMock(return_value=seat)),
        patch.object(shared_db, "list_for_member", AsyncMock(return_value=[(HOME, None), (CHAT, None)])),
        patch.object(shared_calls, "verdict_from", AsyncMock(return_value=said)),
    )


async def _listed(caller: str = CY, **kw) -> list[dict]:
    from src.server.database import shared_workspaces as shared_db

    a, b, c, d, e, f = _listing(**kw)
    with (
        a, b, c, d, e, f,
        patch.object(shared_db, "get_member_role", AsyncMock(return_value=None)),
        patch.object(shared_calls, "kept_from", AsyncMock(return_value=False)),
    ):
        return await seats._workspace_bots(CHAT_WS, caller)


@pytest.mark.asyncio
async def test_the_list_names_the_chats_own_bots_then_others_with_their_home():
    found = await _listed()
    assert [b["bot_id"] for b in found] == ["b-1", "b-2"]
    own, other = found
    assert (own["kind"], own["callable"], own["unavailable"]) == ("workspace", True, None)
    assert own["home_workspace"] == {"workspace_id": CHAT_WS, "name": "W-Chat"}
    assert other["home_workspace"] == {"workspace_id": HOME_WS, "name": "W-Home"}
    # Listed as a seat on this whole workspace, whose bot it is by its own.
    assert (other["workspace_id"], other["owner_id"], other["mine"]) == (CHAT_WS, HOME_HOLDER, False)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "said",
    ["outside_calls_off", "kept_inside", "members_bots_off"],
)
async def test_a_bot_greyed_out_says_why(said):
    other = (await _listed(said=said))[1]
    assert (other["callable"], other["unavailable"]) == (False, said)


@pytest.mark.asyncio
async def test_a_holder_or_a_caller_of_another_org_lists_only_the_chats_own():
    assert [b["bot_id"] for b in await _listed(caller=CHAT_HOLDER)] == ["b-1"]
    assert [b["bot_id"] for b in await _listed(seat=access.Seat("org-2"))] == ["b-1"]


@pytest.mark.asyncio
async def test_an_account_that_cannot_be_read_lists_only_the_chats_own():
    found = await _listed(caller_seat=AsyncMock(side_effect=account.AccountUnknown()))
    assert [b["bot_id"] for b in found] == ["b-1"]


@pytest.mark.asyncio
async def test_with_workspace_bots_off_the_list_has_none():
    with patch.object(shared_calls, "deployment_on", return_value=False):
        assert await seats._workspace_bots(CHAT_WS, CY) == []


# -- a post's refusal ----------------------------------------------------------


@pytest.mark.parametrize(
    ("said", "status", "type", "reason"),
    [
        ("not_for_you", 403, "bot_not_for_you", None),
        ("members_bots_off", 403, "member_bots_off", None),
        ("kept_inside", 403, "bot_unavailable", "kept_inside"),
        ("outside_calls_off", 403, "bot_unavailable", "outside_calls_off"),
    ],
)
def test_a_post_calling_a_bot_it_may_not_is_refused_with_why(said, status, type, reason):
    with pytest.raises(HTTPException) as refused:
        posts._refuse_unavailable(said, _shared())
    assert (refused.value.status_code, refused.value.detail["type"]) == (status, type)
    assert refused.value.detail.get("reason") == reason


def test_a_callable_bot_is_not_refused():
    assert posts._refuse_unavailable("callable", _shared()) is None


@pytest.mark.asyncio
async def test_a_post_asks_the_rule_of_every_workspace_bot_it_calls():
    with (
        patch.object(posts.posts_db, "bot_owners", AsyncMock(return_value={BOT: HOME_HOLDER})),
        patch.object(posts.shared_db, "callees", AsyncMock(return_value={BOT: CALLEE})),
        patch.object(shared_calls, "deployment_on", return_value=True),
        patch.object(
            shared_calls, "held_verdict", AsyncMock(return_value=("kept_inside", {}))
        ) as said,
        pytest.raises(HTTPException) as refused,
    ):
        await posts._others_called(CY, (BOT,), CHAT_WS, THREAD, join=False, shared=_shared())
    said.assert_awaited_once_with(CALLEE, _shared())
    assert refused.value.detail["reason"] == "kept_inside"


@pytest.mark.asyncio
async def test_a_post_carries_the_revisions_its_verdicts_were_read_at():
    other = {**CALLEE, "bot_id": "b-2"}
    read_at = iter([("callable", {HOME_WS: 4, CHAT_WS: 2}), ("callable", {HOME_WS: 5, CHAT_WS: 2})])
    with (
        patch.object(
            posts.posts_db, "bot_owners", AsyncMock(return_value={BOT: HOME_HOLDER, "b-2": HOME_HOLDER})
        ),
        patch.object(posts.shared_db, "callees", AsyncMock(return_value={BOT: CALLEE, "b-2": other})),
        patch.object(shared_calls, "deployment_on", return_value=True),
        patch.object(shared_calls, "held_verdict", AsyncMock(side_effect=lambda *_: next(read_at))),
    ):
        found = await posts._others_called(
            CY, (BOT, "b-2"), CHAT_WS, THREAD, join=False, shared=_shared()
        )
    # Read at two revisions of one workspace: no commit can hold both.
    assert found == (frozenset(), {HOME_WS: -1, CHAT_WS: 2})


@pytest.mark.asyncio
async def test_a_post_calling_a_workspace_bot_while_they_are_off_is_no_such_route():
    with (
        patch.object(posts.posts_db, "bot_owners", AsyncMock(return_value={BOT: HOME_HOLDER})),
        patch.object(posts.shared_db, "callees", AsyncMock(return_value={BOT: CALLEE})),
        patch.object(shared_calls, "deployment_on", return_value=False),
        pytest.raises(HTTPException) as refused,
    ):
        await posts._others_called(CY, (BOT,), CHAT_WS, THREAD, join=False, shared=_shared())
    assert refused.value.status_code == 404
