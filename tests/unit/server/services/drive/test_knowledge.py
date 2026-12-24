"""Knowledge bases on the Drive: refused every change but a publish, reached
where the feature is on and by a shared workspace's holder for its own
organization and team only, listed only when asked, who publishes, updates
and unpublishes (an entry named by its id or its path), and a takedown that
tries every entry. The database's side is in
``tests/integration/test_knowledge_db.py``."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from src.server.database.shared_workspaces import SharedRow
from src.server.dependencies.principal import Principal
from src.server.models.drive import UploadIn
from src.server.services.account_contract import Account, Org, Team
from src.server.services.drive import knowledge, knowledge_takedown, memo, uploads
from src.server.services.drive import service as drive
from src.server.services.drive.service import Actor, DriveError, Space, Usage
from src.server.services.features import Member
from src.server.services.policy import ORG_LIBRARY_PUBLISH, Policy, PolicyDenied
from tests.unit.server.services.drive.conftest import NOW, personal, team

USER = "user-1"
READS = "src.server.database.drive.spaces"
MEMBER_OF = "src.server.services.features.org_member"
KNOWS = "src.server.services.features.flags_for_account"
KB_ON = {"org_library": True, "drive": True}
SHARED_OF = "src.server.database.shared_workspaces.shared_of_holder"
HOLDER = "shared-00000000-0000-4000-8000-000000000000"

KB_ORG = Space(
    "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", "org", None, NOW,
    org_id="o1", name="Acme", folder="kb-org", purpose="knowledge",
)
KB_ALPHA = Space(
    "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb", "team", None, NOW,
    org_id="o1", team_id="t1", name="Alpha", folder="kb-team-alpha", purpose="knowledge",
)
KB_BETA = replace(
    KB_ALPHA, space_id="cccccccc-cccc-4ccc-8ccc-cccccccccccc", team_id="t2",
    name="Beta", folder="kb-team-beta",
)
FILES_ORG = Space(
    "55555555-5555-4555-8555-555555555555", "org", None, NOW, org_id="o1", name="Acme",
    folder="org",
)
ACTOR = Actor(kind="person", user_id=USER, via="app")
CAP = 1_000_000


def _member(teams=(("t1", "member"),), denied=frozenset()) -> Member:
    org = Org("o1", "Acme")
    account = Account(org=org, teams=tuple(Team(t, {"t1": "Alpha"}.get(t, t), r) for t, r in teams))
    return Member(account, org, Policy(denied=frozenset(denied)))


# --- read only -------------------------------------------------------------------------


def test_a_knowledge_base_is_not_writable():
    assert personal().writable and team().writable
    assert not KB_ORG.writable


def _refused(code_of):
    async def run():
        with pytest.raises(DriveError) as refused:
            await code_of()
        assert refused.value.code == "read_only"
        # Said with how one is changed, so an agent refused knows the way.
        assert refused.value.message.startswith(
            "kb-org is a knowledge base, which changes only by publishing to it."
        )
        assert "`la knowledge publish <drive path> --to kb-org`" in refused.value.message

    return run


@pytest.mark.parametrize(
    "change",
    [
        lambda: drive.write(KB_ORG, "a.md", b"x", actor=ACTOR),
        lambda: drive.mkdir(KB_ORG, "dir"),
        lambda: drive.move(KB_ORG, "a.md", "b.md"),
        lambda: drive.rename(KB_ORG, "a.md", "b.md", actor=ACTOR, replace=False),
        lambda: drive.trash(KB_ORG, "a.md", actor=ACTOR),
        lambda: drive.restore(KB_ORG, "11111111-1111-4111-8111-111111111111"),
        lambda: drive.clear_history(KB_ORG, "e1", actor=ACTOR),
        lambda: drive.restore_version(KB_ORG, "e1", 1, actor=ACTOR),
        lambda: drive.copy(personal(USER), "a.md", KB_ORG, "a.md", actor=ACTOR),
        lambda: drive.move_between(personal(USER), "a.md", KB_ORG, "a.md", actor=ACTOR),
        lambda: drive.move_between(KB_ORG, "a.md", personal(USER), "a.md", actor=ACTOR),
        lambda: memo.set_memo(KB_ORG, "e1", actor=ACTOR, change={"memo": True}),
        lambda: memo.undo(KB_ORG, "e1", actor=ACTOR),
        lambda: memo.explain(KB_ORG, "e1", None, "why", actor=ACTOR),
        lambda: memo.checkout(
            KB_ORG, "e1", actor=replace(ACTOR, kind="agent"), reason="r", carry_on=False
        ),
        lambda: uploads.begin(KB_ORG, ACTOR, UploadIn(path="a.bin", size=10), direct=True),
    ],
)
@pytest.mark.asyncio
async def test_every_change_but_a_publish_is_refused(change, monkeypatch):
    # Refused before the space's lock is taken or any bytes move.
    monkeypatch.setattr(
        drive, "limits",
        AsyncMock(return_value=SimpleNamespace(max_request_bytes=CAP, too_large=lambda *_: None)),
    )
    monkeypatch.setattr(
        drive.writes, "locked", lambda *a, **k: (_ for _ in ()).throw(AssertionError("locked"))
    )
    monkeypatch.setattr(drive._bytes, "upload", AsyncMock(side_effect=AssertionError("moved")))
    await _refused(change)()


@pytest.mark.asyncio
async def test_a_copy_out_of_a_knowledge_base_is_a_read_of_it(monkeypatch):
    """Copying from a knowledge base into a files space is allowed: only
    the destination is changed."""
    landed = AsyncMock(return_value=SimpleNamespace(entry="copied"))
    monkeypatch.setattr(drive, "landing", landed)
    assert await drive.copy(KB_ORG, "a.md", personal(USER), "a.md", actor=ACTOR) == "copied"


# --- reach and listing -------------------------------------------------------------------


@pytest.mark.asyncio
async def test_kb_org_opens_the_organizations_knowledge_base_where_it_is_on():
    with (
        patch(f"{READS}.org_space", AsyncMock(return_value=KB_ORG)) as made,
        patch(MEMBER_OF, AsyncMock(return_value=_member())),
        patch(KNOWS, AsyncMock(return_value=KB_ON)),
    ):
        assert await drive.reach(USER, "kb-org") == replace(KB_ORG, manager=False)
    made.assert_awaited_once_with("o1", "Acme", purpose="knowledge")
    with (
        patch(f"{READS}.org_space", AsyncMock(return_value=KB_ORG)),
        patch(MEMBER_OF, AsyncMock(return_value=_member())),
        patch(KNOWS, AsyncMock(return_value={**KB_ON, "drive": False})),
    ):
        with pytest.raises(DriveError) as off:
            await drive.reach(USER, "kb-org")
    assert off.value.code == "not_found"


@pytest.mark.parametrize(
    ("role", "manager"), [("admin", True), ("member", False)]
)
@pytest.mark.asyncio
async def test_a_teams_knowledge_base_is_managed_by_its_admins(role, manager):
    with (
        patch(f"{READS}.team_by_folder", AsyncMock(return_value=KB_ALPHA)),
        patch(MEMBER_OF, AsyncMock(return_value=_member(teams=(("t1", role),)))),
        patch(KNOWS, AsyncMock(return_value=KB_ON)),
    ):
        found = await drive.reach_folder(USER, "kb-team-alpha")
    assert (found.space_id, found.manager, found.writable) == (KB_ALPHA.space_id, manager, False)


@pytest.mark.asyncio
async def test_a_listing_names_knowledge_bases_only_when_asked():
    member = _member()
    rows = dict(
        personal_space=AsyncMock(return_value=personal(USER)),
        org_space=AsyncMock(side_effect=lambda org, name, purpose="files": (
            KB_ORG if purpose == "knowledge" else FILES_ORG
        )),
        team_spaces=AsyncMock(side_effect=lambda org, ids, purpose="files": (
            [KB_ALPHA] if purpose == "knowledge" else [team("t1", "Alpha")]
        )),
    )
    with (
        patch.multiple(READS, **rows),
        patch(MEMBER_OF, AsyncMock(return_value=member)),
        patch(KNOWS, AsyncMock(return_value=KB_ON)),
    ):
        files = await drive.spaces(USER)
        kb = await drive.spaces(USER, "knowledge")
        every = await drive.spaces(USER, "all")
    assert [s.folder for s in files] == ["personal", "org", "team-alpha"]
    assert [s.folder for s in kb] == ["kb-org", "kb-team-alpha"]
    assert [s.folder for s in every] == ["personal", "org", "team-alpha", "kb-org", "kb-team-alpha"]


SHARED = SharedRow(
    workspace_id="w", holder_id=HOLDER, org_id="o1", everyone=False, created_by="u",
    share_out="members", team_ids=("t1",),
)


@pytest.mark.parametrize(
    ("space", "reaches"),
    [
        (KB_ORG, True),
        (KB_ALPHA, True),
        (KB_BETA, False),  # another team's
        (FILES_ORG, False),  # a files space
        (replace(KB_ORG, org_id="o2", space_id="dddddddd-dddd-4ddd-8ddd-dddddddddddd"), False),
        (replace(team("t1", "Alpha"), org_id="o1"), False),
    ],
)
@pytest.mark.asyncio
async def test_a_holder_without_grants_reaches_only_its_knowledge_bases_by_id(space, reaches):
    door, flags, members, account = _holders_org(_org_account())
    with (
        door, flags, members, account,
        patch(SHARED_OF, AsyncMock(return_value=SHARED)),
        patch(f"{READS}.get_space", AsyncMock(return_value=space)),
        patch(f"{READS}.org_space", AsyncMock(return_value=KB_ORG)),
        patch(f"{READS}.team_spaces", AsyncMock(return_value=[KB_ALPHA])),
    ):
        if reaches:
            assert await drive.open(HOLDER, space.space_id) == space
        else:
            with pytest.raises(DriveError) as error:
                await drive.open(HOLDER, space.space_id)
            assert error.value.code == "not_found"


def _org_account(org_id="o1", *, features=("teams", "drive", "org_library"), suspended=False):
    return Account(
        org=Org(org_id, "Acme", suspended=suspended),
        features={k: True for k in features},
    )


def _holders_org(account, members=()):
    """The workspace's maker reads as ``account``; its listed members as
    their own. The organization's grants stand for its flags (the
    deployment's own switches and ``requires`` are ``effective_flags``')."""
    accounts = {"u": account, **dict(members)}
    return (
        patch("src.server.services.membership.teams_door_open", lambda: True),
        patch("src.server.services.features.org_flags", lambda a: dict(a.features)),
        _people(accounts),
        patch(
            "src.server.services.account.account_for",
            AsyncMock(side_effect=lambda user_id: accounts.get(user_id)),
        ),
    )


@contextmanager
def _people(accounts):
    """The workspace's people: listed, every one, and no thread started by
    anyone else."""
    with (
        patch(
            "src.server.database.shared_workspaces.list_members",
            AsyncMock(return_value=[{"user_id": u} for u in accounts]),
        ),
        patch("src.server.database.shared_workspaces.thread_starters", AsyncMock(return_value=[])),
    ):
        yield


@pytest.mark.asyncio
async def test_a_holder_opens_a_knowledge_base_read_only_with_no_drive_of_its_own():
    door, flags, members, account = _holders_org(_org_account())
    with (
        door, flags, members, account,
        patch(SHARED_OF, AsyncMock(return_value=SHARED)),
        patch(f"{READS}.org_space", AsyncMock(return_value=KB_ORG)) as made,
        patch(f"{READS}.team_spaces", AsyncMock(return_value=[KB_ALPHA])),
        patch(f"{READS}.get_space", AsyncMock(return_value=KB_BETA)),
        patch("src.server.services.drive.service.enabled", AsyncMock(side_effect=AssertionError)),
    ):
        org = await drive.open(HOLDER, "kb-org")
        alpha = await drive.open(HOLDER, "kb-team-alpha")
        listed = await drive.spaces(HOLDER, "all")
        with pytest.raises(DriveError) as beta:
            await drive.open(HOLDER, KB_BETA.space_id)
        with pytest.raises(DriveError) as files:
            await drive.open(HOLDER, "org")
        assert await drive.spaces(HOLDER) == []
    made.assert_awaited_with("o1", None, purpose="knowledge")
    assert (org.space_id, org.writable, alpha.space_id) == (KB_ORG.space_id, False, KB_ALPHA.space_id)
    assert [s.folder for s in listed] == ["kb-org", "kb-team-alpha"]
    assert beta.value.code == files.value.code == "not_found"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "account",
    [
        # With no Drive, ``org_library`` resolves off through its ``requires``
        # (tests/unit/config/test_features.py): no knowledge base either way.
        _org_account(features=("teams",)),  # no knowledge base
        _org_account(suspended=True),
        _org_account("o2"),  # its maker left for another organization, and so did this one
    ],
)
async def test_a_holder_reaches_nothing_and_makes_no_row_while_its_organization_has_it_off(account):
    door, flags, members, accounts = _holders_org(_org_account("o2"), [("m", account)])
    made = AsyncMock(return_value=KB_ORG)
    with (
        door, flags, members, accounts,
        patch(SHARED_OF, AsyncMock(return_value=SHARED)),
        patch(f"{READS}.org_space", made),
        patch(f"{READS}.team_spaces", AsyncMock(return_value=[KB_ALPHA])),
        patch(f"{READS}.get_space", AsyncMock(return_value=KB_ORG)),
    ):
        assert await drive.spaces(HOLDER, "all") == []
        for ref in ("kb-org", "kb-team-alpha", KB_ORG.space_id):
            with pytest.raises(DriveError) as refused:
                await drive.open(HOLDER, ref)
            assert refused.value.code == "not_found"
    made.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_holder_reads_through_another_member_once_its_maker_has_left():
    door, flags, members, accounts = _holders_org(_org_account("o2"), [("m", _org_account())])
    with (
        door, flags, members, accounts,
        patch(SHARED_OF, AsyncMock(return_value=SHARED)),
        patch(f"{READS}.org_space", AsyncMock(return_value=KB_ORG)),
        patch(f"{READS}.team_spaces", AsyncMock(return_value=[])),
    ):
        assert [s.folder for s in await drive.spaces(HOLDER, "all")] == ["kb-org"]


@pytest.mark.asyncio
async def test_a_holder_whose_people_cannot_be_read_is_told_unavailable():
    door, flags, members, accounts = _holders_org(None)
    with door, flags, members, accounts, patch(SHARED_OF, AsyncMock(return_value=SHARED)):
        with pytest.raises(DriveError) as refused:
            await drive.open(HOLDER, "kb-org")
    assert refused.value.code == "unavailable"


# --- rules ---------------------------------------------------------------------------------


def test_any_team_member_publishes_and_the_org_follows_its_rule():
    assert knowledge.can_publish(KB_ALPHA, _member(denied={ORG_LIBRARY_PUBLISH}))
    assert knowledge.can_publish(KB_ORG, _member())
    assert not knowledge.can_publish(KB_ORG, _member(denied={ORG_LIBRARY_PUBLISH}))
    knowledge.require_publish(KB_ALPHA, _member(denied={ORG_LIBRARY_PUBLISH}))
    with pytest.raises(PolicyDenied):
        knowledge.require_publish(KB_ORG, _member(denied={ORG_LIBRARY_PUBLISH}))


@pytest.mark.parametrize(
    ("caller", "manager", "may"),
    [(USER, False, True), ("other", False, False), ("other", True, True)],
)
def test_the_publisher_or_a_manager_changes_an_entry(caller, manager, may):
    assert knowledge.may_change(replace(KB_ALPHA, manager=manager), caller, USER) is may


@pytest.mark.parametrize(
    ("say", "managers", "holds"),
    [
        # Listed now; demoted, with another listed manager of unknown activity.
        (knowledge.ManagerSay(), [USER], True),
        (knowledge.ManagerSay(), ["m-1"], False),
        # Demoted as the only manager: any member acts as one.
        (knowledge.ManagerSay(), [], True),
        (knowledge.ManagerSay(team_admin=True), ["m-1"], True),
        # Acting while every listed manager was inactive; one listed since counts.
        (knowledge.ManagerSay(inactive=frozenset({"m-1"})), ["m-1"], True),
        (knowledge.ManagerSay(inactive=frozenset({"m-1"})), ["m-1", "m-2"], False),
    ],
)
def test_a_publishers_say_as_a_manager_is_read_with_the_managers_listed_at_commit(
    say, managers, holds
):
    assert say.holds(USER, managers) is holds


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("then", "now", "refused"),
    [(NOW, NOW, False), (NOW, None, True), (None, None, False)],
)
async def test_a_thread_a_fork_borrows_from_is_held_as_shared_as_it_was_read(then, now, refused):
    def held(shared_at):
        return {
            "live": True, "reached": True, "kept_in": False, "rule": None,
            "managers": [], "shared_at": shared_at,
        }

    found = {"fork": held(None), "src": held(now)}
    source = knowledge.ThreadSource("fork", {})
    with patch.object(knowledge.publications, "hold_threads", AsyncMock(return_value=found)):
        hold = knowledge._hold_threads(None, source, ["src"], USER, {"fork": None, "src": then})
        if not refused:
            await hold
            return
        with pytest.raises(DriveError) as e:
            await hold
    assert e.value.code == "changed" and "earlier turns" in e.value.message


def _rows(publisher=USER, unpublished=False):
    """``publications.versions``, which finds no unpublished entry."""
    if unpublished:
        return []
    return [
        {
            "root_entry_id": "dddddddd-dddd-4ddd-8ddd-dddddddddddd", "seq": 1,
            "publisher_id": publisher, "title": "T", "summary": "",
        }
    ]


@pytest.mark.asyncio
async def test_an_update_or_unpublish_by_someone_else_is_forbidden(monkeypatch):
    monkeypatch.setattr(knowledge.publications, "versions", AsyncMock(return_value=_rows("x")))
    root = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
    for verb in ("changes", "unpublishes"):
        with pytest.raises(DriveError) as refused:
            await knowledge.to_change(KB_ALPHA, USER, root, verb)
        assert refused.value.code == "forbidden" and verb in refused.value.message
    # The service checks the rows it is handed too.
    with pytest.raises(DriveError) as refused:
        await knowledge.unpublish(KB_ALPHA, _rows("x"), actor=ACTOR)
    assert refused.value.code == "forbidden"
    with pytest.raises(DriveError) as refused:
        await knowledge.publish(
            KB_ALPHA, ACTOR, knowledge.DriveSource(personal(USER), "a.md"), update=_rows("x")
        )
    assert refused.value.code == "forbidden"


@pytest.mark.asyncio
async def test_an_unpublished_entry_is_not_found(monkeypatch):
    monkeypatch.setattr(
        knowledge.publications, "versions", AsyncMock(return_value=_rows(unpublished=True))
    )
    with pytest.raises(DriveError) as gone:
        await knowledge.to_change(KB_ALPHA, USER, "dddddddd-dddd-4ddd-8ddd-dddddddddddd", "unpublishes")
    assert gone.value.code == "not_found"


@pytest.mark.asyncio
async def test_an_entry_is_read_by_its_path_as_by_its_id(monkeypatch):
    rows = _rows()
    root = rows[0]["root_entry_id"]
    versions = AsyncMock(return_value=rows)
    monkeypatch.setattr(knowledge.publications, "versions", versions)
    assert await knowledge.live_rows(KB_ALPHA, "/Playbook.md") == rows
    assert await knowledge.live_rows(KB_ALPHA, root.upper()) == rows
    assert [c.kwargs for c in versions.await_args_list] == [{"path": "Playbook.md"}, {"root": root}]


def test_an_entry_is_named_by_its_id_or_its_path_never_both():
    root = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
    assert knowledge.named(root) == {"root": root}
    assert knowledge.named(f"/{root}/") == {"path": root}
    assert knowledge.named("notes/a.md") == {"path": "notes/a.md"}


@pytest.mark.asyncio
async def test_an_unpublish_goes_to_the_trash(monkeypatch):
    rows = _rows()
    end = AsyncMock(return_value="trash-1")
    monkeypatch.setattr(knowledge, "_end", end)
    assert await knowledge.unpublish(KB_ALPHA, rows, ACTOR) == "trash-1"
    assert end.await_args.args[1] == rows
    # Unpublished, not taken down: it stays in the trash for its days.
    assert end.await_args.kwargs == {"seq": rows[-1]["seq"]}


@pytest.mark.asyncio
async def test_a_path_no_live_entry_has_is_not_found(monkeypatch):
    monkeypatch.setattr(knowledge.publications, "versions", AsyncMock(return_value=[]))
    with pytest.raises(DriveError) as gone:
        await knowledge.live_rows(KB_ALPHA, "gone.md")
    assert gone.value.code == "not_found"


@pytest.mark.asyncio
async def test_the_console_unpublishes_only_its_own_organizations_entry(monkeypatch):
    monkeypatch.setattr(
        knowledge_takedown.publications, "entry",
        AsyncMock(return_value={"org_id": "o2", "space_id": KB_ORG.space_id}),
    )
    with pytest.raises(DriveError) as other:
        await knowledge_takedown.unpublish_for_console(
            "dddddddd-dddd-4ddd-8ddd-dddddddddddd", org_id="o1", actor_id="admin"
        )
    assert other.value.code == "not_found"


@pytest.mark.asyncio
async def test_a_takedown_tries_every_entry_and_raises_its_first_failure_after(monkeypatch):
    found = [
        {"space_id": KB_ALPHA.space_id, "root_entry_id": r} for r in ("r1", "r2", "r3", "r4")
    ]
    monkeypatch.setattr(knowledge_takedown.space_rows, "get_space", AsyncMock(return_value=KB_ALPHA))
    tried = []

    async def take_down(space, root, actor, detail):
        tried.append(root)
        if root == "r1":
            raise RuntimeError("first")
        if root == "r2":
            return False  # nothing of it left: no failure
        if root == "r3":
            raise RuntimeError("second")
        assert (actor.kind, actor.user_id, detail) == (
            "system", "maya", {"by_system": True, "reason": "thread_private"}
        )
        return True

    monkeypatch.setattr(knowledge, "take_down_owed", take_down)
    with pytest.raises(RuntimeError, match="first"):
        await knowledge_takedown.run_job(
            {"payload": {"roots": found, "by": "maya", "reason": "thread_private"}}
        )
    assert tried == ["r1", "r2", "r3", "r4"]


# --- routes ---------------------------------------------------------------------------------


ROOT = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
_USAGE = Usage(
    bytes=0, trash_bytes=0, entries=0, max_bytes=None, max_entries=1000,
    max_file_bytes=CAP, max_upload_bytes=CAP,
)


@pytest.fixture
def kb_client(monkeypatch):
    from httpx import ASGITransport, AsyncClient

    from src.server.app.knowledge import router
    from src.server.dependencies.principal import _drive_principal, get_principal
    from tests.conftest import create_test_app

    monkeypatch.setattr(drive, "enabled", AsyncMock(return_value=True))

    def client(principal) -> AsyncClient:
        app = create_test_app(router)
        app.dependency_overrides[get_principal] = lambda: principal
        app.dependency_overrides[_drive_principal] = lambda: principal
        return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")

    return client


@pytest.mark.asyncio
async def test_every_route_is_not_found_while_the_knowledge_base_is_off(kb_client):
    with patch("src.server.services.drive.knowledge.org_member", AsyncMock(return_value=None)):
        async with kb_client(Principal(USER, "session")) as c:
            answers = [
                await c.get("/api/v1/knowledge/kb-org/entries"),
                await c.get("/api/v1/knowledge/kb-org/entries/playbook.md"),
                await c.get(f"/api/v1/knowledge/published-as?thread_id={ROOT}"),
                await c.post(
                    "/api/v1/knowledge/kb-org/publish",
                    json={"source": {"kind": "drive", "space": "personal", "path": "a.md"}},
                ),
            ]
    assert [a.status_code for a in answers] == [404, 404, 404, 404]


@pytest.mark.asyncio
async def test_the_drive_spaces_route_says_which_knowledge_bases_the_caller_publishes_to(
    drive_client,
):
    member = _member(denied={ORG_LIBRARY_PUBLISH})
    listed = [
        (space, _USAGE, 0) for space in (personal(USER), KB_ORG, replace(KB_ALPHA, manager=True))
    ]
    with (
        patch("src.server.services.drive.knowledge.org_member", AsyncMock(return_value=member)),
        patch("src.server.services.drive.service.listed", AsyncMock(return_value=listed)),
        patch("src.server.app.drive.former_memos.settle", lambda *a: None),
        patch("src.server.app.drive.fire_and_forget", lambda *a, **k: None),
    ):
        async with drive_client(Principal(USER, "session")) as c:
            resp = await c.get("/api/v1/drive/spaces?purpose=all")
    assert resp.status_code == 200
    assert [
        (s["folder"], s["can_publish"], s["manager"], s["team_id"], s["read_only"])
        for s in resp.json()["spaces"]
    ] == [
        ("personal", False, False, None, False),
        ("kb-org", False, False, None, True),
        ("kb-team-alpha", True, True, "t1", True),
    ]


@pytest.mark.asyncio
async def test_a_shared_workspaces_holder_publishes_to_no_knowledge_base(monkeypatch):
    member_of = AsyncMock(side_effect=AssertionError("its organization read"))
    monkeypatch.setattr(knowledge, "org_member", member_of)
    assert await knowledge.publishable(HOLDER, [KB_ORG, KB_ALPHA]) == set()
    assert await knowledge.publishable(USER, [personal(USER)]) == set()


@pytest.mark.asyncio
async def test_a_files_space_is_no_knowledge_base(kb_client):
    with (
        patch("src.server.services.drive.knowledge.org_member", AsyncMock(return_value=_member())),
        patch(KNOWS, AsyncMock(return_value=KB_ON)),
        patch("src.server.services.drive.service.reach", AsyncMock(return_value=FILES_ORG)),
    ):
        async with kb_client(Principal(USER, "session")) as c:
            resp = await c.get("/api/v1/knowledge/org/entries")
    assert resp.status_code == 404


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"title": "T"},
        {"source": {"kind": "drive", "space": "personal"}},
        {"source": {"kind": "thread"}},
        {"source": {"kind": "thread", "thread_id": "not-a-thread"}},
        {"source": {"kind": "folder", "space": "personal", "path": "a.md"}},
        # A thread's page is named by its title.
        {"source": {"kind": "thread", "thread_id": ROOT}, "path": "q3"},
        # An update stays where the entry is.
        {"source": {"kind": "drive", "space": "personal", "path": "a.md"}, "path": "x",
         "entry": ROOT},
        {"path": "x", "entry": ROOT},
    ],
)
@pytest.mark.asyncio
async def test_a_publish_names_a_source_or_an_entry_and_nothing_at_odds(body, kb_client):
    async with kb_client(Principal(USER, "session")) as c:
        resp = await c.post("/api/v1/knowledge/kb-org/publish", json=body)
    assert resp.status_code == 422


@pytest.mark.asyncio
async def test_the_drive_lists_knowledge_bases_only_when_asked(drive_client):
    listed = AsyncMock(return_value=[])
    with patch("src.server.services.drive.service.listed", listed):
        async with drive_client(Principal(USER, "session")) as c:
            plain = await c.get("/api/v1/drive/spaces")
            every = await c.get("/api/v1/drive/spaces?purpose=all")
    assert plain.status_code == every.status_code == 200
    assert [call.args for call in listed.await_args_list] == [(USER, "files"), (USER, "all")]


# --- what an unpublish took down --------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("space", "sees"),
    [(KB_ALPHA, False), (replace(KB_ALPHA, manager=True), True), (KB_ORG, False)],
)
async def test_a_knowledge_bases_trash_and_old_bytes_are_its_managers_alone(space, sees):
    trashed = AsyncMock(return_value=[])
    by_sha = AsyncMock(return_value=None)
    with (
        patch("src.server.database.drive.reads.trashed", trashed),
        patch("src.server.database.drive.reads.content_by_sha", by_sha),
    ):
        if sees:
            assert await drive.trashed(space) == []
        else:
            with pytest.raises(DriveError) as refused:
                await drive.trashed(space)
            assert refused.value.code == "forbidden"
        with pytest.raises(DriveError):
            await drive.content_by_sha(space, "a" * 64)
    assert by_sha.await_args.kwargs == {"live_only": not sees}


@pytest.mark.asyncio
async def test_a_manager_purges_a_knowledge_bases_trash_and_nothing_else_changes():
    from contextlib import asynccontextmanager

    tx = SimpleNamespace(changed=False)

    @asynccontextmanager
    async def upkeep(*_args):
        yield tx

    purge = AsyncMock(return_value=2)
    with (
        patch("src.server.database.drive.writes.upkeep", upkeep),
        patch("src.server.database.drive.trash.purge", purge),
        patch.object(drive, "limits", AsyncMock()),
    ):
        assert await drive.purge(replace(KB_ALPHA, manager=True), KB_ORG.space_id) == 2
        with pytest.raises(DriveError) as member:
            await drive.purge(KB_ALPHA, KB_ORG.space_id)
        with pytest.raises(DriveError) as restore:
            await drive.restore(replace(KB_ALPHA, manager=True), KB_ORG.space_id)
    assert member.value.code == "forbidden" and restore.value.code == "read_only"
