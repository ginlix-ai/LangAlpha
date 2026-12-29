"""A shared workspace's team: who it lets in, the roster read, and what
losing a team takes away.

A workspace may name several teams of its organization. Someone reaches it
when listed on it, when it is open to everyone, or when they are in the team
it names; the one rule exists twice, in Python for one workspace and in SQL
for lists, and the two must agree. Whoever stops reaching it loses what they
had running there through one path, however they lost it.
"""

from __future__ import annotations

import json
from dataclasses import replace
from unittest.mock import ANY, AsyncMock, MagicMock, call, patch

import pytest
from fastapi import HTTPException

from src.server.database.shared_workspaces import SharedRow, reach_sql, reaches
from src.server.services.account_contract import Team
from src.server.services.shared_workspaces import teams, turns
from src.server.services.shared_workspaces.access import Access, Seat



ORG = "org-n"
TEAM = "team-semis"
ROW = SharedRow("ws-1", "shared-0000", ORG, everyone=False, created_by="g", share_out="managers")


# -- the rule ---------------------------------------------------------------


@pytest.mark.parametrize(
    ("row", "role", "teams_in", "expected"),
    [
        (ROW, "member", (), True),
        (ROW, None, (), False),
        (replace(ROW, everyone=True), None, (), True),
        (replace(ROW, team_ids=(TEAM,)), None, (TEAM,), True),
        (replace(ROW, team_ids=(TEAM,)), None, ("team-macro",), False),
        (replace(ROW, team_ids=(TEAM,)), "manager", (), True),
        (ROW, None, (TEAM,), False),
    ],
    ids=["listed", "neither", "everyone", "in-its-team", "in-another-team", "listed-not-in-team", "names-none"],
)
def test_who_reaches_a_workspace(row, role, teams_in, expected):
    assert reaches(row, role, frozenset(teams_in)) is expected


def test_the_sql_rule_leaves_teams_out_for_someone_in_none():
    # A person in no team reads the clause shared workspaces had before teams.
    assert reach_sql("s", "m.user_id IS NOT NULL", None) == "(m.user_id IS NOT NULL OR s.everyone)"
    assert reach_sql("s", "listed", "%(teams)s") == (
        "(listed OR s.everyone OR EXISTS (SELECT 1 FROM shared_workspace_teams t"
        " WHERE t.workspace_id = s.workspace_id AND t.team_id = ANY(%(teams)s::text[])))"
    )


def test_a_seat_reaches_only_its_own_organizations_workspaces():
    seat = Seat(ORG, (Team(TEAM, "Semis desk", "admin"),))
    named = replace(ROW, team_ids=(TEAM,))
    assert seat.reaches(named, None)
    assert not seat.reaches(replace(named, org_id="org-h"), None)
    access = seat.access(named, "a", None)
    assert (access.role, access.listed, access.team_admin, access.may_manage) == ("member", False, True, True)
    member = Seat(ORG, (Team(TEAM, "Semis desk", "member"),)).access(named, "t", None)
    assert (member.team_admin, member.may_manage) == (False, False)
    assert seat.team_of(ROW) is None


def test_admin_of_a_secondary_team_manages_even_when_also_in_the_first():
    seat = Seat(ORG, (Team("macro", "Macro", "member"), Team(TEAM, "Semis", "admin")))
    named = replace(ROW, team_ids=("macro", TEAM))
    access = seat.access(named, "a", None)
    assert access.team_admin and access.may_manage
    # A first pin can race a switch from one team to the other.
    only_first = seat.access(replace(named, team_ids=("macro",)), "a", None)
    assert [t.id for t in only_first.named_teams] == ["macro"]
    assert Access(named.holder_id, only_first).team_ids == ("macro", TEAM)


# -- the roster -------------------------------------------------------------


def _answer(status: int, body: object = None) -> MagicMock:
    resp = MagicMock(status_code=status)
    resp.json.return_value = body
    return resp


def _roster_body(**team) -> dict:
    return {
        "team": {"id": TEAM, "name": "Semis desk", "organization_id": ORG, **team},
        "members": [
            {"user_id": "a", "name": "Adam", "email": "a@x.test", "role": "admin", "active": True},
            {"user_id": "t", "name": None, "email": None, "role": "member", "active": False},
        ],
    }


def _asked(resp_or_error):
    client = MagicMock()
    if isinstance(resp_or_error, Exception):
        client.get = AsyncMock(side_effect=resp_or_error)
    else:
        client.get = AsyncMock(return_value=resp_or_error)
    return (
        patch.object(teams, "get_http_client", AsyncMock(return_value=client)),
        patch.object(teams.platform_client, "platform_gating_active", return_value=True),
        patch.object(teams.platform_client, "service_token_missing", return_value=False),
        patch.object(teams.platform_client, "service_headers", return_value={"X-Service-Token": "s"}),
        client,
    )


async def _read(resp_or_error):
    *patches, client = _asked(resp_or_error)
    with patches[0], patches[1], patches[2], patches[3]:
        return await teams.read_roster(TEAM, ORG), client


@pytest.mark.asyncio
async def test_a_roster_reads_the_team_and_its_people():
    roster, client = await _read(_answer(200, _roster_body()))
    assert (roster.id, roster.name, roster.org_id) == (TEAM, "Semis desk", ORG)
    assert [(m.user_id, m.role, m.active) for m in roster.members] == [("a", "admin", True), ("t", "member", False)]
    assert client.get.await_args.kwargs["params"] == {"org_id": ORG}
    assert client.get.await_args.args[0].endswith(f"/api/auth/teams/{TEAM}/roster")


@pytest.mark.parametrize(
    ("answer", "error"),
    [
        (_answer(404), teams.TeamNotFound),
        (_answer(200, _roster_body(id="team-macro")), teams.TeamNotFound),
        (_answer(200, _roster_body(organization_id="org-h")), teams.TeamNotFound),
        (_answer(500), teams.RosterUnavailable),
        (_answer(200, {"team": {}}), teams.RosterUnavailable),
        (_answer(200, {**_roster_body(), "members": [{"user_id": "a", "role": "owner", "active": True}]}), teams.RosterUnavailable),
        (OSError("refused"), teams.RosterUnavailable),
    ],
    ids=["404", "another-team", "another-org", "500", "unreadable", "unknown-role", "unreachable"],
)
@pytest.mark.asyncio
async def test_a_roster_that_is_not_the_one_asked_for_is_none(answer, error):
    with pytest.raises(error):
        await _read(answer)


@pytest.mark.asyncio
async def test_with_no_auth_service_there_is_no_roster():
    with patch.object(teams.platform_client, "platform_gating_active", return_value=False):
        with pytest.raises(teams.RosterUnavailable):
            await teams.read_roster(TEAM, ORG)


@pytest.mark.parametrize(
    ("mine", "read", "status", "kind"),
    [
        ((), None, 403, teams.TEAM_NOT_YOURS),
        ((Team(TEAM, "Semis desk", "member"),), teams.TeamNotFound(TEAM), 400, teams.TEAM_NOT_FOUND),
        ((Team(TEAM, "Semis desk", "member"),), teams.RosterUnavailable("x"), 503, None),
    ],
    ids=["not-in-it", "gone", "unanswered"],
)
@pytest.mark.asyncio
async def test_only_a_team_you_are_in_and_that_exists_may_be_named(mine, read, status, kind):
    reader = AsyncMock(side_effect=read)
    with patch.object(teams, "read_roster", reader), pytest.raises(HTTPException) as e:
        await teams.require_nameable(mine, TEAM, ORG)
    assert e.value.status_code == status
    if kind:
        assert e.value.detail["type"] == kind
    if not mine:
        reader.assert_not_awaited()


# -- losing it --------------------------------------------------------------


@pytest.mark.parametrize(
    ("reach", "row", "listed", "expected"),
    [
        ("not", replace(ROW, team_ids=(TEAM,)), None, True),
        ("member", replace(ROW, team_ids=(TEAM,)), None, False),
        ("unknown", replace(ROW, team_ids=(TEAM,)), None, True),
        ("unknown", replace(ROW, team_ids=(TEAM,)), "member", False),
        ("unknown", replace(ROW, everyone=True), None, False),
    ],
    ids=["not", "member", "unknown-team-only", "unknown-listed", "unknown-everyone"],
)
@pytest.mark.asyncio
async def test_whether_someone_lost_a_workspace(reach, row, listed, expected):
    with (
        patch.object(turns, "verdict", AsyncMock(return_value=reach)),
        patch.object(turns, "shared_access", MagicMock()),
        patch.object(turns.db, "get_member_role", AsyncMock(return_value=listed)),
    ):
        assert await turns.lost(row, "t") is expected


@pytest.mark.asyncio
async def test_a_failed_read_loses_no_one():
    with (
        patch.object(turns, "verdict", AsyncMock(return_value="unknown")),
        patch.object(turns, "shared_access", MagicMock()),
        patch.object(turns.db, "get_member_role", AsyncMock(side_effect=OSError)),
    ):
        assert await turns.lost(replace(ROW, team_ids=(TEAM,)), "t") is None


@pytest.mark.asyncio
async def test_closing_to_everyone_or_changing_the_team_ends_only_who_lost_it():
    end = AsyncMock()
    actors = AsyncMock(return_value=["t", "l"])
    with (
        patch.object(turns, "_stop_work", end),
        patch.object(turns, "_revoke_previews", AsyncMock(return_value=True)),
        patch.object(turns.db, "unlisted_actors", actors),
    ):
        await turns.end_access_of_unreached(replace(ROW, everyone=True))
        end.assert_not_awaited()
        actors.assert_not_awaited()

        # No team: only the listed reach it, as before teams.
        await turns.end_access_of_unreached(ROW)
        assert end.await_args_list == [call(ROW.workspace_id, ROW.holder_id, None, revision=ROW.access_revision)]
        actors.assert_not_awaited()

        end.reset_mock()
        named = replace(ROW, team_ids=(TEAM,))
        with patch.object(turns, "lost", AsyncMock(side_effect=lambda row, user, **kw: user == "t")):
            await turns.end_access_of_unreached(named)
        assert end.await_args_list == [call(ROW.workspace_id, ROW.holder_id, "t", revision=ROW.access_revision)]


@pytest.mark.asyncio
async def test_end_access_is_one_path_for_turns_tokens_and_previews():
    with (
        patch.object(turns, "stop_turns_of_former_members", AsyncMock(side_effect=OSError)) as stop,
        patch.object(turns, "revoke_former_members_tokens", AsyncMock()) as tokens,
        patch.object(turns.workspace_db, "get_workspace", AsyncMock(return_value={"sandbox_id": "sb", "computer_id": "c"})),
        patch.object(turns.cli_tokens, "rotate_shared", AsyncMock()) as cli,
        patch.object(turns.preview_capabilities, "revoke", AsyncMock()) as previews,
    ):
        await turns.end_access("ws-1", "shared-0000", "t")
    # One step failing leaves the others to run.
    stop.assert_awaited_once_with("ws-1", "t", revision=None)
    tokens.assert_awaited_once_with("ws-1", "shared-0000", "t", revision=None)
    cli.assert_not_awaited()
    previews.assert_awaited_once_with("sb")


@pytest.mark.asyncio
@pytest.mark.parametrize("has_drive", [True, False])
async def test_retry_spares_the_replacement_cli_token(has_drive):
    with (
        patch.object(turns.db, "unlisted_actors", AsyncMock(return_value=[])),
        patch.object(turns.workspace_db, "get_workspace", AsyncMock(return_value={"computer_id": "c"})),
        patch.object(turns.cli_tokens, "rotate_shared", AsyncMock()) as cli,
    ):
        await turns.end_access_of_unreached(replace(ROW, has_drive=has_drive, team_ids=(TEAM,)))
    cli.assert_not_awaited()


@pytest.mark.asyncio
async def test_suspension_revokes_shared_cli_and_data_on_independent_computers():
    from src.server.services.account_contract import Account, Org

    member = Account(org=Org(ORG, "Org", suspended=True), teams=(Team(TEAM, "Research", "member"),))
    with (
        patch.object(turns.account, "read_standing", AsyncMock(return_value=turns.account.Standing(member, member))),
        patch.object(turns, "membership_epoch", AsyncMock(return_value=1)),
        patch.object(turns.db, "shared_cli_computers_for", AsyncMock(return_value=["idle"])) as computers,
        patch.object(turns, "shared_computers_minting_as", AsyncMock(return_value=[("ws", "holder", "active")])),
        patch.object(turns.cli_tokens, "rotate_shared", AsyncMock()) as cli,
        patch.object(turns.data_tokens, "revoke", AsyncMock()) as data,
        patch.object(turns, "end_access", AsyncMock()) as end,
    ):
        await turns.stop_shared_work_if_gone("member", 1)
    computers.assert_awaited_once_with("member", ORG, {TEAM}, departed_only=False)
    cli.assert_awaited_once_with("idle", ANY)
    data.assert_awaited_once_with("active", member="member")
    end.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("reinstate_during", ["lookup", "cli", "data"])
async def test_a_new_notice_stops_the_suspensions_remaining_revocations(reinstate_during):
    epoch = 1

    async def computers(*args, **kwargs):
        nonlocal epoch
        if reinstate_during == "lookup":
            epoch += 1
        return ["one", "two"]

    async def revoke_cli(*args):
        nonlocal epoch
        if reinstate_during == "cli":
            epoch += 1

    async def revoke_data(*args, **kwargs):
        nonlocal epoch
        epoch += 1

    with (
        patch.object(turns.account, "read_standing", AsyncMock(return_value=turns.account.Standing(None, None, True))),
        patch.object(turns, "membership_epoch", AsyncMock(side_effect=lambda _: epoch)),
        patch.object(turns.db, "shared_cli_computers_for", computers),
        patch.object(turns, "shared_computers_minting_as", AsyncMock(return_value=[
            ("ws1", "h1", "one"), ("ws2", "h2", "two"),
        ])),
        patch.object(turns.cli_tokens, "rotate_shared", AsyncMock(side_effect=revoke_cli)) as cli,
        patch.object(turns.data_tokens, "revoke", AsyncMock(side_effect=revoke_data)) as data,
    ):
        await turns.stop_shared_work_if_gone("member", epoch)
    assert cli.await_count == {"lookup": 0, "cli": 1, "data": 2}[reinstate_during]
    assert data.await_count == (1 if reinstate_during == "data" else 0)


@pytest.mark.asyncio
async def test_someone_out_of_the_team_loses_what_they_run_there():
    named = replace(ROW, team_ids=(TEAM,))
    standing = MagicMock(suspended=False, account=None)
    with (
        patch.object(turns.db, "shared_cli_computers_for", AsyncMock(return_value=["idle"])) as computers,
        patch.object(turns.cli_tokens, "rotate_shared", AsyncMock()) as revoke,
        patch.object(turns, "membership_epoch", AsyncMock(return_value=1)),
        patch.object(turns, "running_work", AsyncMock(return_value=([{"workspace_id": "ws-1"}], []))),
        patch.object(turns, "shared_computers_minting_as", AsyncMock(return_value=[("ws-2", "shared-2", "c2")])),
        patch.object(turns.db, "workspaces_running_commands_of", AsyncMock(return_value=["ws-3"])),
        patch.object(turns.account, "read_standing", AsyncMock(return_value=standing)),
        patch.object(turns.db, "get_shared_workspace", AsyncMock(side_effect=lambda ws: replace(named, workspace_id=ws))),
        patch.object(turns, "lost", AsyncMock(side_effect=lambda row, user: row.workspace_id != "ws-2")),
        patch.object(turns, "end_access", AsyncMock()) as end,
    ):
        await turns.stop_shared_work_if_gone("t", 1)
    computers.assert_awaited_once_with("t", None, (), departed_only=True)
    revoke.assert_awaited_once_with("idle", ANY)
    assert end.await_args_list == [
        call("ws-1", ROW.holder_id, "t"),
        call("ws-3", ROW.holder_id, "t"),
    ]


@pytest.mark.asyncio
async def test_the_notice_tells_their_open_feeds():
    from src.server.app import users
    from src.server.services import account

    acts: list[str] = []
    with (
        patch.object(account.membership, "forget_membership", AsyncMock(return_value=1)),
        patch.object(account, "is_feature_enabled_system", return_value=True),
        patch.object(account.mcp_config_version, "bump_user_workspaces_mcp_version", AsyncMock()),
        patch.object(account.membership, "teams_door_open", return_value=True),
        patch(
            "src.server.services.runs.account_stop.stop_if_suspended_soon",
            MagicMock(side_effect=lambda *_: acts.append("suspension")),
        ) as suspension,
        patch(
            "src.server.services.shared_workspaces.turns.stop_shared_work_if_gone_soon",
            MagicMock(side_effect=lambda *_: acts.append("shared")),
        ) as stop,
        patch(
            "src.server.services.shared_workspaces.feed.publish_user_event_strict",
            AsyncMock(side_effect=lambda *_: acts.append("feed")),
        ) as published,
    ):
        await users.membership_changed("t", MagicMock())
    suspension.assert_called_once_with("t", 1)
    stop.assert_called_once_with("t", 1)
    user, event = published.await_args.args
    assert user == "t" and event["type"] == "shared_reach"
    # The stops start before the feed is told, the suspension's first.
    assert acts == ["suspension", "shared", "feed"]


@pytest.mark.parametrize(("lost", "ended"), [(False, False), (True, True)], ids=["still-reaches", "lost"])
@pytest.mark.asyncio
async def test_removing_a_listed_person_ends_only_access_they_lost(lost, ended):
    # Someone also in its team, or in a workspace open to everyone, keeps
    # their turns, commands, token and previews.
    from src.server.services.shared_workspaces import service
    from src.server.services.shared_workspaces.access import SharedAccess

    named = replace(ROW, team_ids=(TEAM,))
    current = replace(named, access_revision=named.access_revision + 1)
    shared = SharedAccess(named, "g", "manager")
    with (
        patch.object(service.db, "list_members", AsyncMock(return_value=[{"user_id": "t", "role": "member"}])),
        patch.object(service.db, "get_shared_workspace", AsyncMock(return_value=current)),
        patch.object(service.db, "clear_cleanup", AsyncMock()) as clear,
        patch.object(turns, "_revoke_previews", AsyncMock(return_value=True)),
        patch.object(service, "_commit", AsyncMock()) as removed,
        patch("src.server.services.activity.record", MagicMock()),
        patch.object(service, "publish_members_changed", AsyncMock()),
        patch.object(turns, "lost", AsyncMock(return_value=lost)) as asked,
        patch.object(turns, "_stop_work", AsyncMock(return_value=True)) as end,
    ):
        await service.remove_member(shared, "t")
    assert removed.await_args.args[1].roles == {"t": None}
    asked.assert_awaited_once_with(current, "t", retry_unknown=True)
    clear.assert_awaited_once_with(current.workspace_id, current.access_revision)
    assert end.await_args_list == ([call(named.workspace_id, named.holder_id, "t", revision=current.access_revision)] if ended else [])


@pytest.mark.asyncio
async def test_gallery_resolves_each_team_and_manager_once(monkeypatch):
    from src.server.services.shared_workspaces import service

    rows = [replace(ROW, workspace_id=ws, team_ids=(TEAM,)) for ws in ("one", "two")]
    monkeypatch.setattr(service, "caller_seat", AsyncMock(return_value=Seat(ORG)))
    monkeypatch.setattr(service.db, "list_with_unread", AsyncMock(return_value=[
        (row, "member", False) for row in rows
    ]))
    monkeypatch.setattr(service.workspace_db, "get_workspaces", AsyncMock(return_value={
        row.workspace_id: {"name": row.workspace_id} for row in rows
    }))
    cards = AsyncMock(return_value={
        row.workspace_id: {"total": 10, "managers": ["g"], "avatars": []} for row in rows
    })
    monkeypatch.setattr(service.db, "card_people", cards)
    roster = AsyncMock(return_value=teams.Roster(TEAM, "Research", ORG, ()))
    active = AsyncMock(return_value=None)
    monkeypatch.setattr(teams, "read_roster", roster)
    monkeypatch.setattr(service.account, "active_in", active)
    found = await service.list_for("viewer")
    cards.assert_awaited_once_with(["one", "two"])
    roster.assert_awaited_once_with(TEAM, ORG)
    active.assert_awaited_once_with("g", ORG)
    assert len(found) == 2
    for _, block, _ in found:
        assert not block.can_manage and block.member_count == 10
        assert block.teams[0].name == "Research"


@pytest.mark.asyncio
@pytest.mark.parametrize("latest", [1, 2])
async def test_epoch_outage_retries_before_revoking_only_for_current_notice(latest):
    with (
        patch.object(turns.account, "read_standing", AsyncMock(return_value=turns.account.Standing(None, None, True))),
        patch.object(turns, "membership_epoch", AsyncMock(side_effect=[1, None, TimeoutError(), latest])),
        patch.object(turns.db, "shared_cli_computers_for", AsyncMock(return_value=["idle"])),
        patch.object(turns, "shared_computers_minting_as", AsyncMock(return_value=[])),
        patch.object(turns.cli_tokens, "rotate_shared", AsyncMock()) as rotate,
        patch.object(turns.asyncio, "sleep", AsyncMock()) as retry,
    ):
        await turns.stop_shared_work_if_gone("member", 1)
    assert retry.await_count == 2
    assert rotate.await_count == (1 if latest == 1 else 0)


@pytest.mark.asyncio
async def test_cli_rotation_failure_does_not_skip_preview_revocation(monkeypatch):
    workspace = {"computer_id": "c", "sandbox_id": "sb"}
    monkeypatch.setattr(turns.workspace_db, "get_workspace", AsyncMock(return_value=workspace))
    monkeypatch.setattr(turns.account, "read_standing", AsyncMock(return_value=turns.account.Standing(None, None)))
    monkeypatch.setattr(turns, "membership_epoch", AsyncMock(return_value=1))
    monkeypatch.setattr(turns.db, "shared_cli_computers_for", AsyncMock(return_value=["c"]))
    monkeypatch.setattr(turns, "running_work", AsyncMock(return_value=([{"workspace_id": ROW.workspace_id}], [])))
    monkeypatch.setattr(turns, "shared_computers_minting_as", AsyncMock(return_value=[]))
    monkeypatch.setattr(turns.db, "workspaces_running_commands_of", AsyncMock(return_value=[]))
    monkeypatch.setattr(turns.db, "get_shared_workspace", AsyncMock(return_value=ROW))
    monkeypatch.setattr(turns, "lost", AsyncMock(return_value=True))
    monkeypatch.setattr(turns, "_stop_work", AsyncMock())
    monkeypatch.setattr(turns, "_queue_rotation", AsyncMock(return_value=True))
    rotate = AsyncMock(side_effect=OSError)
    monkeypatch.setattr(turns.cli_tokens, "rotate_shared", rotate)
    revoke = AsyncMock(return_value=True)
    monkeypatch.setattr(turns.preview_capabilities, "revoke", revoke)
    await turns.stop_shared_work_if_gone("member", 1)
    rotate.assert_awaited_once_with("c", ANY)
    turns._queue_rotation.assert_awaited_once()
    revoke.assert_awaited_once_with("sb")


@pytest.mark.asyncio
@pytest.mark.parametrize("new_epoch", [1, 2])
@pytest.mark.parametrize("lookup_failed", [False, True])
async def test_failed_notice_rotation_retries_only_while_current(monkeypatch, new_epoch, lookup_failed):
    redis = AsyncMock()
    monkeypatch.setattr(turns, "get_cache_client", lambda: MagicMock(enabled=True, client=redis))
    standing = turns.account.Standing(None, None, True)
    monkeypatch.setattr(turns.account, "read_standing", AsyncMock(return_value=standing))
    epoch = AsyncMock(return_value=1)
    monkeypatch.setattr(turns, "membership_epoch", epoch)
    lookup = AsyncMock(return_value=["healthy", "failed"])
    monkeypatch.setattr(turns.db, "shared_cli_computers_for", lookup)
    rotate = AsyncMock(side_effect=[None, OSError()])
    monkeypatch.setattr(turns.cli_tokens, "rotate_shared", rotate)
    if lookup_failed:
        lookup.side_effect = OSError
    await turns._revoke_shared_cli("member", standing, 1)
    (ticket,) = redis.zadd.await_args.args[1]
    redis.eval.return_value = [ticket.encode()]
    epoch.return_value = None
    await turns._retry_rotations()
    redis.zrem.assert_not_awaited()
    epoch.return_value = new_epoch
    lookup.side_effect = None
    rotate.reset_mock(side_effect=True)
    await turns._retry_rotations()
    redis.zrem.assert_awaited_once_with(turns._ROTATIONS, ticket.encode())
    expected = [call("healthy", ANY), call("failed", ANY)] if lookup_failed else [call("failed", ANY)]
    assert rotate.await_args_list == (expected if new_epoch == 1 else [])


@pytest.mark.asyncio
async def test_partial_retry_keeps_only_failed_rotations_and_the_original_expiry(monkeypatch):
    standing = turns.account.Standing(None, None, True)
    monkeypatch.setattr(turns.account, "read_standing", AsyncMock(return_value=standing))
    monkeypatch.setattr(turns, "membership_epoch", AsyncMock(return_value=1))
    monkeypatch.setattr(turns.db, "shared_cli_computers_for", AsyncMock(return_value=["one", "two"]))
    queue = AsyncMock(return_value=True)
    monkeypatch.setattr(turns, "_queue_rotation", queue)
    rotate = AsyncMock(side_effect=[OSError(), OSError(), None, OSError(), None])
    monkeypatch.setattr(turns.cli_tokens, "rotate_shared", rotate)

    await turns._revoke_shared_cli("member", standing, 1)
    first = queue.await_args.args[0]
    assert await turns._retry_rotation(first)
    last = queue.await_args.args[0]
    assert json.loads(last)[2] == ["two"]
    assert await turns._retry_rotation(last)
    through = rotate.await_args_list[0].args[1]
    assert rotate.await_args_list == [call(c, through) for c in ("one", "two", "one", "two", "two")]
