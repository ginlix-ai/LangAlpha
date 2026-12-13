"""The Drive's one permission check, and the routes that lean on it."""

from dataclasses import replace
from unittest.mock import AsyncMock, patch

import pytest

from src.server.dependencies.principal import Principal
from src.server.services import account as accounts
from src.server.services.account_contract import Account, Org, Team
from src.server.services.drive import service as drive
from src.server.services.drive.access import reached
from src.server.services.drive.service import Actor, DriveError, Space, TrashItem, Usage, Version
from src.server.services.features import Member
from tests.unit.server.services.drive.conftest import NOW, entry, personal, team

USER = "user-1"
MINE = personal(USER)
THEIRS = personal("user-2", "22222222-2222-4222-8222-222222222222")
READS = "src.server.database.drive.spaces"
MEMBER_OF = "src.server.services.features.org_member"
SERVICE = "src.server.services.drive.service"

ORG = Space(
    "55555555-5555-4555-8555-555555555555", "org", None, NOW,
    org_id="o1", name="Acme", folder="org",
)
ALPHA = team("t1", "Alpha", space_id="66666666-6666-4666-8666-666666666666")
BETA = team("t2", "Beta", space_id="77777777-7777-4777-8777-777777777777")
ELSEWHERE = Space(
    "88888888-8888-4888-8888-888888888888", "org", None, NOW,
    org_id="o2", name="Other", folder="org",
)
_TEAM_NAMES = {"t1": "Alpha", "t2": "Beta"}


def _member(org: str = "o1", teams: tuple[str, ...] = ("t1",)) -> Member:
    org_ = Org(org, "Acme")
    account = Account(org=org_, teams=tuple(Team(t, _TEAM_NAMES.get(t, t), "member") for t in teams))
    return Member(account, org_, None)


@pytest.mark.asyncio
async def test_personal_names_the_callers_own_space():
    with patch(f"{READS}.personal_space", AsyncMock(return_value=MINE)) as made:
        assert await drive.reach(USER, "personal") == replace(MINE, manager=True)
    made.assert_awaited_once_with(USER)


@pytest.mark.asyncio
async def test_the_callers_space_by_id():
    with patch(f"{READS}.get_space", AsyncMock(return_value=MINE)):
        assert await drive.reach(USER, MINE.space_id) == replace(MINE, manager=True)


@pytest.mark.parametrize(
    ("ref", "found"),
    [
        (THEIRS.space_id, THEIRS),
        ("33333333-3333-4333-8333-333333333333", None),
        ("not-a-uuid", None),
    ],
)
@pytest.mark.asyncio
async def test_a_space_the_caller_cannot_reach_is_not_found(ref, found):
    """Someone else's space and one that does not exist answer alike."""
    with patch(f"{READS}.get_space", AsyncMock(return_value=found)):
        with pytest.raises(DriveError) as caught:
            await drive.reach(USER, ref)
    assert caught.value.code == "not_found"


@pytest.mark.parametrize(
    ("space", "member", "reached_"),
    [
        (MINE, None, True),
        (THEIRS, _member(), False),
        (ORG, _member(), True),
        (ORG, None, False),  # in no organization, or suspended there
        (ELSEWHERE, _member(), False),
        (ALPHA, _member(teams=("t1",)), True),
        (BETA, _member(teams=("t1",)), False),
        (ALPHA, _member(org="o2", teams=("t1",)), False),
        (ALPHA, None, False),
    ],
)
def test_who_reaches_a_space(space, member, reached_):
    assert (reached(space, USER, member) is not None) is reached_


@pytest.mark.asyncio
async def test_a_shared_space_by_id_follows_the_account():
    with (
        patch(f"{READS}.get_space", AsyncMock(side_effect=[ALPHA, BETA])),
        patch(MEMBER_OF, AsyncMock(return_value=_member())),
    ):
        assert await drive.reach(USER, ALPHA.space_id) == ALPHA
        with pytest.raises(DriveError) as refused:
            await drive.reach(USER, BETA.space_id)
    assert refused.value.code == "not_found"


@pytest.mark.asyncio
async def test_org_names_the_callers_organization():
    with (
        patch(f"{READS}.org_space", AsyncMock(return_value=ORG)) as made,
        patch(MEMBER_OF, AsyncMock(return_value=_member())),
    ):
        assert await drive.reach(USER, "org") == ORG
    made.assert_awaited_once_with("o1", "Acme")


@pytest.mark.asyncio
async def test_a_team_folder_opens_the_callers_team():
    with (
        patch(f"{READS}.team_by_folder", AsyncMock(return_value=ALPHA)),
        patch(MEMBER_OF, AsyncMock(return_value=_member())),
    ):
        assert await drive.reach(USER, "team-alpha") == ALPHA


@pytest.mark.asyncio
async def test_a_folder_no_row_holds_yet_is_made_from_the_account():
    """A team renamed since the last listing: its new folder is found by
    making the row of the caller's team whose name gives it, and only that
    one."""
    with (
        patch(f"{READS}.team_by_folder", AsyncMock(return_value=None)),
        patch(f"{READS}.team_space", AsyncMock(return_value=ALPHA)) as made,
        patch(MEMBER_OF, AsyncMock(return_value=_member(teams=("t2", "t1")))),
    ):
        assert await drive.reach(USER, "team-alpha") == ALPHA
    made.assert_awaited_once_with("o1", "t1", "Alpha")


@pytest.mark.asyncio
async def test_a_folder_no_team_of_the_callers_gives_makes_nothing():
    with (
        patch(f"{READS}.team_by_folder", AsyncMock(return_value=BETA)),
        patch(f"{READS}.team_space", AsyncMock(side_effect=AssertionError("made"))),
        patch(MEMBER_OF, AsyncMock(return_value=_member())),
    ):
        with pytest.raises(DriveError) as refused:
            await drive.reach(USER, "team-beta")
    assert refused.value.code == "not_found"


@pytest.mark.parametrize("ref", [MINE.space_id, "anything", "org2"])
@pytest.mark.asyncio
async def test_a_folder_name_is_never_taken_for_a_space_id(ref):
    with patch(f"{READS}.get_space", AsyncMock(side_effect=AssertionError("read"))):
        with pytest.raises(DriveError) as refused:
            await drive.reach_folder(USER, ref)
    assert refused.value.code == "not_found"


@pytest.mark.asyncio
async def test_a_folder_name_opens_its_space():
    with patch(f"{READS}.personal_space", AsyncMock(return_value=MINE)):
        assert await drive.reach_folder(USER, "personal") == replace(MINE, manager=True)


@pytest.mark.parametrize("ref", ["org", "team-alpha", ORG.space_id])
@pytest.mark.asyncio
async def test_outside_an_organization_its_spaces_are_not_found(ref):
    with (
        patch(f"{READS}.get_space", AsyncMock(return_value=ORG)),
        patch(f"{READS}.team_by_folder", AsyncMock(return_value=ALPHA)),
        patch(MEMBER_OF, AsyncMock(return_value=None)),
    ):
        with pytest.raises(DriveError) as refused:
            await drive.reach(USER, ref)
    assert refused.value.code == "not_found"


@pytest.mark.parametrize("ref", ["org", "team-alpha", ORG.space_id])
@pytest.mark.asyncio
async def test_an_account_that_cannot_be_read_is_unavailable_not_gone(ref, monkeypatch):
    monkeypatch.setattr(
        "src.server.services.account.platform_client.quota_service_unavailable",
        lambda: type("O", (), {"status_code": 503, "detail": "down", "headers": None})(),
    )
    with (
        patch(f"{READS}.get_space", AsyncMock(return_value=ORG)),
        patch(MEMBER_OF, AsyncMock(side_effect=accounts.AccountUnknown())),
    ):
        with pytest.raises(DriveError) as refused:
            await drive.reach(USER, ref)
    assert refused.value.code == "unavailable"


@pytest.mark.asyncio
async def test_a_personal_space_never_reads_the_account():
    with (
        patch(f"{READS}.personal_space", AsyncMock(return_value=MINE)),
        patch(f"{READS}.get_space", AsyncMock(return_value=MINE)),
        patch(MEMBER_OF, AsyncMock(side_effect=AssertionError("read"))),
    ):
        assert await drive.reach(USER, "personal") == replace(MINE, manager=True)
        assert await drive.reach(USER, MINE.space_id) == replace(MINE, manager=True)


@pytest.mark.asyncio
async def test_spaces_list_personal_then_the_organization_then_teams_by_name():
    member = _member(teams=())
    member = Member(
        Account(org=member.org, teams=(Team("t2", "beta", "member"), Team("t1", "Alpha", "admin"))),
        member.org,
        None,
    )

    async def team_space(org_id, team_id, name):
        return {"t1": ALPHA, "t2": BETA}[team_id]

    with (
        patch(f"{READS}.personal_space", AsyncMock(return_value=MINE)),
        patch(f"{READS}.org_space", AsyncMock(return_value=ORG)),
        patch(f"{READS}.team_spaces", AsyncMock(return_value=[])),
        patch(f"{READS}.team_space", team_space),
        patch(MEMBER_OF, AsyncMock(return_value=member)),
    ):
        assert await drive.spaces(USER) == [
            replace(MINE, manager=True),
            ORG,  # nothing says who an organization's admins are
            replace(ALPHA, manager=True),  # an admin of t1
            BETA,
        ]


@pytest.mark.asyncio
async def test_a_listing_makes_only_the_team_rows_it_lacks_in_name_order():
    """The rows are read at once; a team with no row, or one the account
    names differently, is made or refreshed one at a time in name order, so
    of two teams whose names give one folder the first by name takes it."""
    gamma = team("t3", "Gamma", space_id="99999999-9999-4999-8999-999999999999")
    member = Member(
        Account(org=Org("o1", "Acme"), teams=(
            Team("t3", "Gamma", "member"), Team("t2", "Beta", "member"), Team("t1", "Alpha", "member"),
        )),
        Org("o1", "Acme"),
        None,
    )
    made = []

    async def team_space(org_id, team_id, name):
        made.append(team_id)
        return {"t1": ALPHA, "t3": gamma}[team_id]

    read = AsyncMock(return_value=[BETA, replace(gamma, name="Old")])
    with (
        patch(f"{READS}.personal_space", AsyncMock(return_value=MINE)),
        patch(f"{READS}.org_space", AsyncMock(return_value=ORG)),
        patch(f"{READS}.team_spaces", read),
        patch(f"{READS}.team_space", team_space),
        patch(MEMBER_OF, AsyncMock(return_value=member)),
    ):
        listed = await drive.spaces(USER)
    assert listed[2:] == [ALPHA, BETA, gamma]
    assert made == ["t1", "t3"]  # Beta's row stands as read
    read.assert_awaited_once_with("o1", ["t1", "t2", "t3"])


@pytest.mark.asyncio
async def test_every_route_is_not_found_while_the_feature_is_off(drive_client):
    with (
        patch(f"{SERVICE}.enabled", AsyncMock(return_value=False)),
        patch(f"{SERVICE}.reach", AsyncMock(return_value=MINE)) as reach,
    ):
        async with drive_client(Principal(USER, "session")) as c:
            spaces = await c.get("/api/v1/drive/spaces")
            entries = await c.get("/api/v1/drive/personal/entries")
            put = await c.put("/api/v1/drive/personal/content?path=a.md", content=b"x")
    assert [spaces.status_code, entries.status_code, put.status_code] == [404, 404, 404]
    assert entries.json()["detail"]["type"] == "not_found"
    reach.assert_not_awaited()


@pytest.mark.parametrize("auth", ["pat", "oauth"])
@pytest.mark.asyncio
async def test_only_a_signed_in_person_empties_the_trash(auth, drive_client):
    principal = Principal(USER, auth, scopes=("drive:read", "drive:write"))
    with patch(f"{SERVICE}.purge", AsyncMock(return_value=1)) as purge:
        async with drive_client(principal) as c:
            resp = await c.delete("/api/v1/drive/personal/trash")
    assert resp.status_code == 403
    purge.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_token_without_the_drive_scopes_is_refused(drive_client):
    principal = Principal(USER, "pat", scopes=("agent:read",))
    async with drive_client(principal) as c:
        resp = await c.get("/api/v1/drive/personal/entries")
    assert resp.status_code == 403
    assert resp.json()["detail"]["type"] == "insufficient_scope"


_ENTRY = "44444444-4444-4444-8444-444444444444"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("found", "code"),
    [
        (entry(deleted_at=NOW, trash_id="t1"), "in_trash"),
        # A rename's tombstone: nothing restores it, so it is gone.
        (entry(deleted_at=NOW), "not_found"),
        (None, "not_found"),
    ],
)
async def test_a_file_by_id_is_in_the_trash_only_when_it_can_come_back(found, code):
    """A comment's link finds its file by id, and the owner is told it is in
    the trash only where a restore can bring it back."""
    with patch(f"{SERVICE}.reads.entry_by_id", AsyncMock(return_value=found)):
        with pytest.raises(DriveError) as refused:
            await drive.look_up(MINE, entry_id=_ENTRY)
    assert refused.value.code == code


def _usage(**fields) -> Usage:
    return Usage(**dict(
        bytes=0, trash_bytes=0, entries=0, max_bytes=1, max_entries=1,
        max_file_bytes=1, max_upload_bytes=1,
    ) | fields)


@pytest.mark.asyncio
async def test_spaces_and_trash_name_their_spaces_and_people(drive_client):
    usage = _usage(bytes=1, max_bytes=100, pool_bytes=40)
    gone = entry(
        space_id=ALPHA.space_id, deleted_at=NOW, trash_id="t", deleted_by="user-2",
        modified_by=Actor(kind="agent", user_id="user-3", via="tool"),
    )
    items = [
        TrashItem(trash_id="t", entry=gone, entries=1, deleted_at=NOW, deleted_by="user-2"),
        TrashItem(trash_id="u", entry=gone, entries=1, deleted_at=NOW, deleted_by=USER),
        TrashItem(trash_id="v", entry=gone, entries=1, deleted_at=NOW, deleted_by=None),
    ]
    names = AsyncMock(return_value={"user-2": "Bea", "user-3": "Cal", USER: "Me"})
    with (
        patch(f"{SERVICE}.listed", AsyncMock(return_value=[(MINE, _usage(), 0), (ALPHA, usage, 3)])),
        patch(f"{SERVICE}.reach", AsyncMock(return_value=ALPHA)),
        patch(f"{SERVICE}.trashed", AsyncMock(return_value=items)),
        patch("src.server.app.drive.former_memos.settle", lambda *a: None),
        patch("src.server.app.drive.fire_and_forget", lambda *a, **k: None),
        patch("src.server.services.drive.service.names_of", names),
    ):
        async with drive_client(Principal(USER, "session")) as c:
            listed = (await c.get("/api/v1/drive/spaces")).json()["spaces"]
            trash = (await c.get("/api/v1/drive/team-alpha/trash")).json()["items"]
    assert [(s["kind"], s["name"], s["folder"], s["change_seq"]) for s in listed] == [
        ("personal", None, "personal", 0),
        ("team", "Alpha", "team-alpha", 3),
    ]
    assert listed[1]["usage"]["pool_bytes"] == 40
    assert [i["deleter"] for i in trash] == [
        {"user_id": "user-2", "yours": False, "user_name": "Bea"},
        {"user_id": USER, "yours": True, "user_name": "Me"},
        None,
    ]
    assert trash[0]["deleted_by"] == "user-2"
    assert trash[0]["entry"]["modified_by"]["user_name"] == "Cal"
    names.assert_awaited_once()


@pytest.mark.parametrize(
    ("space", "member", "shown"),
    [
        (MINE, None, "personal"),
        (THEIRS, None, None),
        # A team of the caller's organization they are not in: one they left.
        (BETA, _member(teams=("t1",)), "team-beta"),
        (ELSEWHERE, _member(), None),
        (ALPHA, None, None),
    ],
)
@pytest.mark.asyncio
async def test_a_space_not_reached_shows_its_folder_only_to_its_own_side(space, member, shown):
    with (
        patch(f"{READS}.get_space", AsyncMock(return_value=space)),
        patch(MEMBER_OF, AsyncMock(return_value=member)),
    ):
        assert await drive.folder_shown(USER, space.space_id) == shown


@pytest.mark.asyncio
async def test_no_folder_is_shown_while_the_account_cannot_be_read():
    with (
        patch(f"{READS}.get_space", AsyncMock(return_value=BETA)),
        patch(MEMBER_OF, AsyncMock(side_effect=accounts.AccountUnknown())),
    ):
        assert await drive.folder_shown(USER, BETA.space_id) is None
    assert await drive.folder_shown(USER, "personal") is None


HOLDER = "shared-00000000-0000-4000-8000-000000000000"


@pytest.mark.parametrize("ref", ["personal", "org", "team-alpha", ORG.space_id])
@pytest.mark.asyncio
async def test_a_shared_workspaces_holder_reaches_no_space(ref):
    """A holder is no person: its synthetic account is in the workspace's
    organization, which must not hand it that organization's space, nor a
    personal space of its own. By id it reads the row, which is no
    knowledge base, and nothing else."""
    rows = {
        name: AsyncMock(side_effect=AssertionError(f"{name} read"))
        for name in ("personal_space", "org_space", "team_by_folder", "team_space", "team_spaces")
    }
    rows["get_space"] = AsyncMock(return_value=ORG)
    with (
        patch.multiple(READS, **rows),
        patch(
            "src.server.database.shared_workspaces.shared_of_holder",
            AsyncMock(side_effect=AssertionError("shared row read")),
        ),
        patch(MEMBER_OF, AsyncMock(return_value=_member())),
        patch(f"{SERVICE}.enabled", AsyncMock(return_value=True)),
    ):
        for call in (drive.reach, drive.open, drive.reach_folder):
            with pytest.raises(DriveError) as refused:
                await call(HOLDER, ref)
            assert refused.value.code == "not_found"
        assert await drive.spaces(HOLDER) == []
        with pytest.raises(DriveError) as refused:
            await drive.require(HOLDER)
        assert refused.value.code == "not_found"
        assert await drive.folder_shown(HOLDER, ORG.space_id) is None


def _admin_of(*teams: str) -> Member:
    org_ = Org("o1", "Acme")
    account = Account(
        org=org_,
        teams=(Team("t1", "Alpha", "admin" if "t1" in teams else "member"), Team("t2", "Beta", "member")),
    )
    return Member(account, org_, None)


@pytest.mark.parametrize(
    ("space", "member", "manager"),
    [
        (MINE, None, True),
        (ALPHA, _admin_of("t1"), True),
        (ALPHA, _admin_of(), False),
        (BETA, _admin_of("t1"), False),
        (ORG, _admin_of("t1"), False),
    ],
)
@pytest.mark.asyncio
async def test_who_manages_a_space_they_reach(space, member, manager):
    with (
        patch(f"{READS}.get_space", AsyncMock(return_value=space)),
        patch(MEMBER_OF, AsyncMock(return_value=member)),
    ):
        assert (await drive.reach(USER, space.space_id)).manager is manager


@pytest.mark.parametrize(
    ("space", "said"),
    [
        (ALPHA, "Only the team's admins can delete for good here."),
        (ORG, "Files here are deleted for good only when their time in the trash ends."),
    ],
)
@pytest.mark.asyncio
async def test_only_whoever_manages_a_space_deletes_there_for_good(space, said):
    with patch(f"{SERVICE}.writes.upkeep") as upkeep:
        for attempt in (
            drive.purge(space),
            drive.purge(space, "99999999-9999-4999-8999-999999999999"),
            drive.clear_history(space, "e1", actor=Actor(kind="person", user_id=USER, via="app")),
        ):
            with pytest.raises(DriveError) as refused:
                await attempt
            assert (refused.value.code, refused.value.message) == ("forbidden", said)
    upkeep.assert_not_called()


@pytest.mark.asyncio
async def test_the_routes_refuse_deleting_for_good_with_403(drive_client):
    with (
        patch(f"{SERVICE}.reach", AsyncMock(return_value=ALPHA)),
        patch(f"{SERVICE}.stat", AsyncMock(return_value=entry())),
        patch(f"{SERVICE}.writes.upkeep") as upkeep,
    ):
        async with drive_client(Principal(USER, "session")) as c:
            emptied = await c.delete("/api/v1/drive/team-alpha/trash")
            cleared = await c.post("/api/v1/drive/team-alpha/versions/clear", json={"path": "a.md"})
    for resp in (emptied, cleared):
        assert resp.status_code == 403
        assert resp.json()["detail"] == {
            "type": "forbidden", "message": "Only the team's admins can delete for good here.",
        }
    upkeep.assert_not_called()


@pytest.mark.asyncio
async def test_the_spaces_say_whether_the_caller_manages_each(drive_client):
    found = [replace(MINE, manager=True), ORG, replace(ALPHA, manager=True), BETA]
    with (
        patch(f"{SERVICE}.listed", AsyncMock(return_value=[(s, _usage(), 0) for s in found])),
        patch("src.server.app.drive.former_memos.settle", lambda *a: None),
        patch("src.server.app.drive.fire_and_forget", lambda *a, **k: None),
    ):
        async with drive_client(Principal(USER, "session")) as c:
            listed = (await c.get("/api/v1/drive/spaces")).json()["spaces"]
    assert [s["manager"] for s in listed] == [True, False, True, False]


def _version(actor_user: str, thread: str) -> Version:
    return Version(
        seq=1, sha256="0" * 64, size=1, content_type="text/markdown", created_at=NOW,
        note=None, restored_from=None, is_text=True,
        actor=Actor(kind="agent", user_id=actor_user, via="tool", agent="main",
                    thread_id=thread, run_id=f"run-{thread}", workspace_id=f"ws-{thread}"),
    )


@pytest.mark.asyncio
async def test_a_colleagues_actor_carries_only_a_thread_the_caller_may_see(drive_client):
    """In a shared space the versions list names who wrote each; a
    colleague's run and workspace are never handed out, and their thread
    only where the caller may open it."""
    found = [_version(USER, "mine"), _version("user-2", "shared"), _version("user-2", "private")]
    titles = AsyncMock(return_value={"mine": "Mine", "shared": "Shared"})
    with (
        patch(f"{SERVICE}.reach", AsyncMock(return_value=ALPHA)),
        patch(f"{SERVICE}.versions", AsyncMock(return_value=(entry(head_seq=3), found, False, 0, 0))),
        patch("src.server.app.drive.shared_access.thread_titles", titles),
        patch("src.server.services.drive.service.names_of", AsyncMock(return_value={})),
    ):
        async with drive_client(Principal(USER, "session")) as c:
            shown = (await c.get("/api/v1/drive/team-alpha/versions?path=a.md")).json()["versions"]
    actors = [
        (v["actor"]["thread_id"], v["actor"]["thread_title"], v["actor"]["run_id"],
         v["actor"]["workspace_id"])
        for v in shown
    ]
    assert actors == [
        ("mine", "Mine", "run-mine", "ws-mine"),
        ("shared", "Shared", None, None),
        (None, None, None, None),
    ]


@pytest.mark.asyncio
async def test_a_listing_reads_no_titles_so_a_colleagues_thread_stays_off(drive_client):
    def by(user: str):
        return entry(
            entry_id=user, space_id=ALPHA.space_id, path=f"{user}.md", name=f"{user}.md",
            modified_by=Actor(kind="agent", user_id=user, via="tool", thread_id=f"t-{user}"),
        )

    titles = AsyncMock(side_effect=AssertionError("titles read"))
    with (
        patch(f"{SERVICE}.reach", AsyncMock(return_value=ALPHA)),
        patch(f"{SERVICE}.list_dir", AsyncMock(return_value=[by(USER), by("user-2")])),
        patch("src.server.app.drive.shared_access.thread_titles", titles),
        patch("src.server.services.drive.service.names_of", AsyncMock(return_value={})),
    ):
        async with drive_client(Principal(USER, "session")) as c:
            listed = (await c.get("/api/v1/drive/team-alpha/entries")).json()["entries"]
    assert [e["modified_by"]["thread_id"] for e in listed] == [f"t-{USER}", None]


def test_a_space_of_an_unknown_kind_is_reached_by_no_one():
    """The kind decides what a caller may do there, so one this build does
    not know is left alone, the owner's and a member's alike."""
    odd = replace(ALPHA, kind="shelf")
    assert reached(odd, USER, _member()) is None
    assert reached(replace(MINE, kind="shelf"), USER, None) is None


@pytest.mark.asyncio
async def test_a_space_of_an_unknown_kind_is_not_found_by_id():
    odd = replace(ALPHA, kind="shelf")
    with (
        patch(f"{READS}.get_space", AsyncMock(return_value=odd)),
        patch(MEMBER_OF, AsyncMock(return_value=_member())),
    ):
        with pytest.raises(DriveError) as refused:
            await drive.reach(USER, odd.space_id)
    assert refused.value.code == "not_found"
