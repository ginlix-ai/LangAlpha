"""A shared computer's real CLI credential and Drive routes against Postgres."""

import asyncio
import uuid
from dataclasses import replace
from datetime import timedelta
from unittest.mock import AsyncMock

import psycopg
import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from psycopg.rows import tuple_row

from src.server.app import drive, shared_workspaces
from src.server.auth import computer_token_core
from src.server.database import computer_cli_tokens, shared_workspaces as db
from src.server.database.drive import spaces
from src.server.services import cli_tokens, features

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_workspace_token_follows_the_grant(
    patched_get_db_connection, cleanup_tables, monkeypatch, test_db_uri
):
    ws, computer, owner = (str(uuid.uuid4()) for _ in range(3))
    holder = db.new_holder_id()
    async with (
        patched_get_db_connection() as conn,
        conn.transaction(),
        conn.cursor(row_factory=tuple_row) as cur,
    ):
        await db.insert_holder(cur, holder, "Research")
        await cur.execute("INSERT INTO users (user_id) VALUES (%s)", (owner,))
        await cur.execute(
            "INSERT INTO computers (computer_id, user_id, status) VALUES (%s, %s, 'running')",
            (computer, holder),
        )
        await cur.execute(
            "INSERT INTO workspaces (workspace_id, user_id, computer_id, name, status)"
            " VALUES (%s, %s, %s, 'Research', 'running')",
            (ws, holder, computer),
        )
        row = await db.insert_shared(
            cur,
            workspace_id=ws,
            holder_id=holder,
            org_id="org",
            everyone=False,
            created_by=owner,
            members=[(owner, "manager")],
            team_ids=("research",),
        )
    assert not row.has_drive
    monkeypatch.setattr(
        features, "shared_org_flags", AsyncMock(return_value={"drive": True})
    )
    monkeypatch.setattr(cli_tokens, "_client", lambda: None)

    async def mint():
        seen = await computer_cli_tokens.current(computer)
        return await computer_token_core.mint(
            cli_tokens.KIND,
            computer,
            lambda digest, expiry: computer_cli_tokens.save_token(
                computer, holder, digest, expiry, seen.expires_at
            ),
        )

    assert await mint() is None
    team = await spaces.team_space("org", "trade", "Trading")
    other = await spaces.team_space("org", "research", "Research")
    hidden = [
        await spaces.personal_space(owner),
        await spaces.org_space("org", "Example", purpose="knowledge"),
        await spaces.org_space("another", "Elsewhere"),
    ]
    assert not await spaces.files_by_id("org", [s.space_id for s in hidden])
    async def change_grant(space, revision):
        async with patched_get_db_connection() as conn, conn.transaction(), conn.cursor() as cur:
            await db.advance_access(cur, ws, revision)
            if space is None:
                await spaces.remove_workspace_grant(cur, ws, team.space_id)
            else:
                await spaces.set_workspace_grant(cur, ws, space, owner)

    await change_grant(team, 0)
    assert (await db.shared_of_holder(holder)).has_drive
    with pytest.raises(db.AccessChanged):
        await db.set_audience(
            ws,
            everyone=True,
            by=owner,
            expected=row.access_revision,
        )
    assert not (await db.shared_of_holder(holder)).everyone
    assert await db.count_naming_team("org", "trade") == 1
    minted = await mint()
    app = FastAPI()
    app.include_router(drive.router)
    app.include_router(shared_workspaces.router)
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test/api/v1/",
        headers={"Authorization": f"Bearer {minted.token}"},
    ) as client:
        assert (await client.get("shared-workspaces")).status_code == 401
        [listed] = (await client.get("drive/spaces")).json()["spaces"]
        assert listed["folder"] == "team-trading" and not listed["manager"]
        # The invited Research team has a knowledge base but no files grant.
        # The connected Trading Drive does not confer its team's knowledge base.
        research_kb = await spaces.team_space("org", "research", "Research", purpose="knowledge")
        await spaces.team_space("org", "trade", "Trading", purpose="knowledge")
        with monkeypatch.context() as patch:
            patch.setattr(features, "shared_org_flags", AsyncMock(return_value={"drive": True, "org_library": True}))
            knowledge = (await client.get("drive/spaces?purpose=knowledge")).json()["spaces"]
            assert {s["id"] for s in knowledge} == {hidden[1].space_id, research_kb.space_id}
            assert all(s["read_only"] and not s["can_publish"] for s in knowledge)
            for kb in knowledge:
                refused = await client.put(
                    f"drive/{kb['id']}/content?path=note.txt", content=b"note", headers={"If-None-Match": "*"}
                )
                assert refused.status_code == 403
        for ref in ("org", "personal", other.folder, other.space_id):
            assert (await client.get(f"drive/{ref}/entries")).status_code == 404
        path = "drive/team-trading/content?path=report.txt"
        result = await client.put(
            path, content=b"draft", headers={"If-None-Match": "*"}
        )
        assert result.status_code == 200
        assert await db.shared_cli_computers_for("other", "org", ("trade",)) == []
        assert await db.shared_cli_computers_for("other", "elsewhere", ("research",)) == []
        assert await db.shared_cli_computers_for("other", "org", ("research",)) == [computer]
        await db.set_audience(ws, everyone=True, by=owner, expected=1)
        from src.server.services.drive import service as files
        from src.server.database.drive.records import DriveError

        [opened] = await spaces.workspace_grants(ws, "org")
        # When the write wins, a concurrent downgrade must wait for commit.
        async with await psycopg.AsyncConnection.connect(test_db_uri, autocommit=True) as editor:
            await editor.execute("SET lock_timeout = '100ms'")
            async with files.changing(opened):
                with pytest.raises(psycopg.errors.LockNotAvailable):
                    await editor.execute(
                        "UPDATE shared_workspace_drive SET writable = FALSE WHERE workspace_id = %s",
                        (ws,),
                    )
        # When the downgrade wins, an upload using its old snapshot cannot commit.
        await change_grant(replace(team, read_only=True), 2)
        with pytest.raises(DriveError) as denied:
            async with files.changing(opened):
                pytest.fail("a previously opened writable Drive survived downgrade")
        assert denied.value.code == "read_only"
        assert (await client.get(path)).content == b"draft"
        assert (await client.put(path, content=b"new")).status_code == 403
        assert (await client.get("drive/spaces")).json()["spaces"][0]["read_only"]
        await change_grant(None, 3)
        with pytest.raises(DriveError) as revoked:
            async with files.changing(opened):
                pytest.fail("a previously opened Drive survived revocation")
        assert revoked.value.code == "not_found"
        assert (await client.get(path)).status_code == 404
        assert (await client.get(f"drive/{team.space_id}/entries")).status_code == 404
        assert (await client.get("drive/spaces")).json()["spaces"] == []

        # An access edit must fence the copied token even if the editor
        # crashes before invalidating Redis. Reconnecting cannot revive it.
        from src.server.models.shared_workspace import WorkspaceEdits
        from src.server.services.shared_workspaces import service
        from src.server.services.shared_workspaces.access import SharedAccess

        await change_grant(team, 4)
        current = SharedAccess(await db.get_shared_workspace(ws), owner, "manager")
        narrow = WorkspaceEdits(
            access_revision=5, everyone=False, team_ids=["research"], drive={team.space_id: None},
        )
        await service._commit(current, narrow, {}, [], True)
        expired = await computer_cli_tokens.current(computer)
        assert expired.expires_at.timestamp() == 0
        assert expired.held_by is None
        assert not await computer_cli_tokens.mark_held(computer, "sb", minted.expires_at)
        await change_grant(team, 6)
        with monkeypatch.context() as patch:
            cached = AsyncMock()
            cached.eval.return_value = [1, f'0|"{holder}"', 0]
            patch.setattr(cli_tokens, "_client", lambda: cached)
            assert (await client.get("drive/spaces")).status_code == 401
            cached.eval.assert_awaited_once()
        minted = await mint()
        client.headers["Authorization"] = f"Bearer {minted.token}"
        assert (await client.get("drive/spaces")).status_code == 200
        await db.set_audience(ws, everyone=True, by=owner, expected=7)

        # An idle computer can hold a token copied by a former member.
        from src.server.services.shared_workspaces import turns
        from src.server.services.account import Standing

        assert await db.shared_cli_computers_for("other", "org", ()) == [computer]
        # A team-only sender can delete their sole thread before a
        # suspension arrives with neither org nor team information.
        from src.server.database.conversation.threads_write import delete_thread

        await db.set_audience(ws, everyone=False, team_ids=("trade",), by=owner, expected=8)
        thread, sender = uuid.uuid4(), str(uuid.uuid4())
        async with patched_get_db_connection() as conn, conn.transaction():
            await conn.execute("INSERT INTO users (user_id) VALUES (%s)", (sender,))
            assert not await db.reach_held(conn, holder, sender, "org", ())
            async with conn.transaction(force_rollback=True):
                assert await db.reach_held(conn, holder, sender, "org", ("trade",))
            remembered = await conn.execute(
                "SELECT 1 FROM shared_workspace_senders WHERE workspace_id = %s AND user_id = %s",
                (ws, sender),
            )
            assert await remembered.fetchone() is None
            assert await db.reach_held(conn, holder, sender, "org", ("trade",))
            assert await db.reach_held(conn, holder, sender, "org", ("trade",))
            await conn.execute(
                "INSERT INTO conversation_threads (conversation_thread_id, workspace_id, current_status, thread_index)"
                " VALUES (%s, %s, 'completed', 0)", (thread, ws),
            )
            await conn.execute(
                "INSERT INTO conversation_responses"
                " (conversation_response_id, conversation_thread_id, user_id, turn_index, status, created_at)"
                " VALUES (%s, %s, %s, 0, 'in_progress', NOW())", (uuid.uuid4(), thread, sender),
            )
            await conn.execute(
                "UPDATE conversation_responses SET status = 'completed' WHERE conversation_thread_id = %s",
                (thread,),
            )
            await delete_thread(str(thread), conn=conn)
            remaining = await conn.execute(
                "SELECT 1 FROM conversation_responses WHERE conversation_thread_id = %s", (thread,)
            )
            assert await remaining.fetchone() is None
        assert await db.shared_cli_computers_for(sender, None, ()) == [computer]
        assert await db.shared_cli_computers_for(sender, "org", ("trade",), departed_only=True) == []
        assert await db.shared_cli_computers_for(sender, "org", (), departed_only=True) == [computer]
        assert await db.shared_cli_computers_for(sender, "elsewhere", (), departed_only=True) == [computer]
        assert await db.shared_cli_computers_for(owner, None, ()) == [computer]
        assert await db.shared_computers_minting_as(owner) == []
        monkeypatch.setattr(
            turns.account, "read_standing",
            AsyncMock(return_value=Standing(None, None, suspended_hint=True)),
        )
        monkeypatch.setattr(turns, "membership_epoch", AsyncMock(return_value=1))
        await turns.stop_shared_work_if_gone(sender, 1)
        assert (await client.get("drive/spaces")).status_code == 401
        async with patched_get_db_connection() as conn:
            await conn.execute(
                "UPDATE computers SET provider_ref = 'sandbox' WHERE computer_id = %s", (computer,)
            )
        due = await computer_cli_tokens.claim_due(
            refresh_below=timedelta(minutes=5), retry_after=timedelta(minutes=5),
            settling=timedelta(0), limit=25,
        )
        assert computer in {str(r["computer_id"]) for r in due}
        replacement = await mint()
        assert (await client.get("drive/spaces")).status_code == 401
        client.headers["Authorization"] = f"Bearer {replacement.token}"
        assert (await client.get("drive/spaces")).status_code == 200

        # A failed notice can find its target in the previous slot. A retry
        # after partial success must also leave the replacement marked held.
        renewed = await mint()
        assert await computer_cli_tokens.mark_held(computer, "sandbox", renewed.expires_at)
        for _ in range(2):
            await cli_tokens.rotate_shared(computer, replacement.expires_at)
            assert (await client.get("drive/spaces")).status_code == 401
            assert (await computer_cli_tokens.current(computer)).held_by == "sandbox"
        client.headers["Authorization"] = f"Bearer {renewed.token}"
        assert (await client.get("drive/spaces")).status_code == 200


async def test_creating_for_one_team_with_another_teams_files(
    patched_get_db_connection, cleanup_tables, monkeypatch
):
    from unittest.mock import Mock

    from fastapi import HTTPException

    from src.server.models.shared_workspace import DriveGrant
    from src.server.services.account_contract import Account, Org, Team
    from src.server.services.shared_workspaces import service, teams
    from src.server.services.shared_workspaces.access import Seat
    from src.server.services.shared_workspaces import drive as grants

    org = Org(str(uuid.uuid4()), "Example")
    alice = str(uuid.uuid4())
    seat = Seat(
        org.id,
        (Team("research", "Research", "admin"), Team("trade", "Trading", "member")),
    )
    member = features.Member(Account(org=org, teams=seat.teams), org, Mock())
    async with patched_get_db_connection() as conn, conn.cursor() as cur:
        await cur.execute("INSERT INTO users (user_id) VALUES (%s)", (alice,))
    trading = await spaces.team_space(org.id, "trade", "Trading")
    manager = Mock()
    manager.config.filesystem.working_directory = "/home/user"
    manager.resolve_binding = AsyncMock()
    record = Mock()
    monkeypatch.setattr(features, "org_member", AsyncMock(return_value=member))
    monkeypatch.setattr(features, "org_flags", lambda _: {"drive": True})
    monkeypatch.setattr(service, "require_seat", AsyncMock(return_value=seat))
    monkeypatch.setattr(service, "require_policy", AsyncMock(return_value=Mock()))
    monkeypatch.setattr(service, "_deployment_kind", lambda: "docker")
    monkeypatch.setattr(
        service.workspace_manager.WorkspaceManager, "get_instance", lambda: manager
    )
    monkeypatch.setattr(teams, "require_nameable", AsyncMock())
    monkeypatch.setattr(service, "publish_members_changed", AsyncMock())
    monkeypatch.setattr(service.activity, "record", record)

    async def submit(key=None):
        return await service.create(
            alice,
            name="Research",
            description=None,
            everyone=False,
            member_emails=[],
            team_ids=("research",),
            grants=[DriveGrant(space_id=trading.space_id, writable=True)],
            confirmation=key,
        )

    with pytest.raises(HTTPException) as warning:
        await submit()
    assert warning.value.status_code == 409
    manager.resolve_binding.assert_not_awaited()
    _, shared = await submit(warning.value.detail["confirmation"])
    detail, refused = service.activity.clean_detail(record.call_args.kwargs["detail"])
    assert not refused and detail["drive_warning_accepted"]
    assert (
        detail["drive"]
        == detail["drive_warning_spaces"]
        == [f"{trading.space_id}:write"]
    )
    assert shared.row.has_drive and shared.row.team_ids == ("research",)
    [shown] = await grants.views(shared, {alice})
    assert shown.writable and shown.outside_team and shown.grantor_has_access
    # An invitee leaves Research after the fresh read, while the edit
    # waits to commit. Both paths must roll back the listing and revision.
    bob = str(uuid.uuid4())
    async with patched_get_db_connection() as conn:
        await conn.execute("INSERT INTO users (user_id, name) VALUES (%s, 'Bob')", (bob,))
    research = Account(org=org, teams=(Team("research", "Research", "member"),))
    for console in (False, True):
        with monkeypatch.context() as patch:
            patch.setattr(service, "_resolve_person", AsyncMock(return_value={"user_id": bob}))
            patch.setattr(service.account, "active_in", AsyncMock(return_value=True))
            read = AsyncMock(return_value=service.account.Standing(research, research))
            patch.setattr(service.account, "read_standing", read)
            patch.setattr(grants.membership, "membership_epochs", AsyncMock(side_effect=[(1,), (2,)]))
            with pytest.raises(HTTPException) as departed:
                if console:
                    await service.make_manager_for_console(shared.workspace_id, org.id, alice, bob)
                else:
                    await service.add_member(shared, "bob@example.org", "member")
            read.assert_awaited_once_with(bob, recheck=True, answered_only=True)
            assert departed.value.detail["type"] == "workspace_access_changed"
            assert await db.get_member_role(shared.workspace_id, bob) is None
            assert (await db.get_shared_workspace(shared.workspace_id)).access_revision == shared.row.access_revision

    # An invite alongside the last disconnection needs no team exemption.
    with monkeypatch.context() as patch:
        patch.setattr(service, "_resolve_person", AsyncMock(return_value={"user_id": bob}))
        epochs = AsyncMock(side_effect=OSError)
        patch.setattr(grants.membership, "membership_epochs", epochs)
        patch.setattr(grants, "newly_reached", AsyncMock(side_effect=AssertionError))
        edits = service._current(shared.row)
        edits.add = ["bob@example.org"]
        edits.drive = {uuid.UUID(trading.space_id): None}
        await service.save_edits(shared, edits)
        epochs.assert_not_awaited()
    assert await db.get_member_role(shared.workspace_id, bob) == "member"
    assert not (await db.get_shared_workspace(shared.workspace_id)).has_drive
    with pytest.raises(HTTPException) as stale:
        await service.change_drive(shared, uuid.UUID(trading.space_id), None, None)
    assert stale.value.detail["type"] == "workspace_access_changed"

async def test_people_draft_commits_once_or_rolls_back_every_change(
    patched_get_db_connection, cleanup_tables, monkeypatch, test_db_uri
):
    from fastapi import HTTPException

    from src.server.models.shared_workspace import WorkspaceEdits
    from src.server.services.shared_workspaces import service
    from src.server.services.shared_workspaces.access import SharedAccess

    ws, computer, owner, guest = (str(uuid.uuid4()) for _ in range(4))
    holder = db.new_holder_id()
    async with (
        patched_get_db_connection() as conn,
        conn.transaction(),
        conn.cursor(row_factory=tuple_row) as cur,
    ):
        await db.insert_holder(cur, holder, "Lab")
        await cur.execute("INSERT INTO users (user_id) VALUES (%s), (%s)", (owner, guest))
        await cur.execute(
            "INSERT INTO computers (computer_id, user_id, status) VALUES (%s,%s,'running')",
            (computer, holder),
        )
        await cur.execute(
            "INSERT INTO workspaces (workspace_id, user_id, computer_id, name, status)"
            " VALUES (%s,%s,%s,'Lab','running')", (ws, holder, computer),
        )
        row = await db.insert_shared(
            cur, workspace_id=ws, holder_id=holder, org_id="org", everyone=False,
            created_by=owner, members=[(owner, "manager")],
        )
    shared = SharedAccess(row, owner, "manager")
    files = await spaces.team_space("org", "research", "Research")
    other = await spaces.org_space("org", "Northfield")
    edits = WorkspaceEdits(
        name="Research", description="Weekly reports",
        access_revision=0, everyone=True, team_ids=[], add=["guest@example.org"],
        drive={files.space_id: True, other.space_id: True}, sharing="members", member_context=False,
        member_bots=False,
    )
    monkeypatch.setattr(service, "_resolve_person", AsyncMock(return_value={"user_id": guest}))
    monkeypatch.setattr(service.drive, "checked", AsyncMock(return_value=[files, other]))
    notify = AsyncMock()
    monkeypatch.setattr(service, "publish_members_changed", notify)
    monkeypatch.setattr(service, "publish_workspace_changed", AsyncMock())
    monkeypatch.setattr(service.activity, "record", lambda *a, **kw: None)

    with pytest.raises(HTTPException) as warning:
        await service.save_edits(shared, edits)
    assert warning.value.detail["type"] == "drive_warning"
    edits.drive_confirmation = warning.value.detail["confirmation"]
    with monkeypatch.context() as patch:
        write = spaces.set_workspace_grant

        async def fail_second(cur, workspace_id, space, caller):
            if space.space_id == max(files.space_id, other.space_id):
                raise RuntimeError("last write")
            await write(cur, workspace_id, space, caller)

        patch.setattr(spaces, "set_workspace_grant", fail_second)
        with pytest.raises(RuntimeError, match="last write"):
            await service.save_edits(shared, edits)
    assert await db.get_shared_workspace(ws) == row
    assert (await service.workspace_db.get_workspace(ws))["name"] == "Lab"
    assert await db.get_member_role(ws, guest) is None
    assert await spaces.workspace_grants(ws, "org") == []
    notify.assert_not_awaited()

    # A turn takes the workspace before the revision. A cross-space
    # writer takes both spaces before either grant. Prove the same order
    # from another connection, without depending on scheduler timing.
    async with await psycopg.AsyncConnection.connect(test_db_uri, autocommit=True) as probe:
        advance = db.advance_access

        async def check_workspace(*args):
            with pytest.raises(psycopg.errors.LockNotAvailable):
                await probe.execute("SELECT 1 FROM workspaces WHERE workspace_id = %s FOR SHARE NOWAIT", (ws,))
            # Publication cannot authorize under the old sharing rule or
            # hold the source space while we mark an entry for takedown.
            with pytest.raises(psycopg.errors.LockNotAvailable):
                await probe.execute(
                    "SELECT 1 FROM shared_workspaces WHERE workspace_id = %s FOR KEY SHARE NOWAIT", (ws,)
                )
            for space in (files, other):
                with pytest.raises(psycopg.errors.LockNotAvailable):
                    await probe.execute(
                        "SELECT 1 FROM drive_spaces WHERE space_id = %s FOR UPDATE NOWAIT", (space.space_id,)
                    )
            await advance(*args)

        with monkeypatch.context() as patch:
            patch.setattr(db, "advance_access", check_workspace)
            await service.save_edits(shared, edits)
    saved = await db.get_shared_workspace(ws)
    workspace = await service.workspace_db.get_workspace(ws)
    assert (workspace["name"], workspace["description"]) == ("Research", "Weekly reports")
    assert saved.everyone and saved.has_drive and saved.share_out == "members"
    assert not saved.member_context and not saved.member_bots and saved.access_revision == 1
    assert await db.get_member_role(ws, guest) == "member"
    notify.assert_awaited_once_with("org", ws)
    with pytest.raises(HTTPException) as stale:
        await service.save_edits(SharedAccess(saved, owner, "manager"), edits)
    assert stale.value.detail["type"] == "workspace_access_changed"

    # Even an unchanged submission must still refer to the current revision.
    await service.save_edits(SharedAccess(saved, owner, "manager"), service._current(saved))
    await service.set_role(SharedAccess(saved, owner, "manager"), guest, "member")
    assert (await db.get_shared_workspace(ws)).access_revision == saved.access_revision
    with pytest.raises(HTTPException) as unchanged:
        await service.save_edits(shared, service._current(row))
    assert unchanged.value.detail["type"] == "workspace_access_changed"

    # The request loaded its view before the competing save committed.
    with pytest.raises(HTTPException) as raced:
        await service.save_edits(shared, WorkspaceEdits(
            access_revision=0, everyone=False, team_ids=[], roles={guest: "manager"},
        ))
    assert raced.value.detail["type"] == "workspace_access_changed"
    assert await db.get_member_role(ws, guest) == "member"
    notify.assert_awaited_once_with("org", ws)

    current = SharedAccess(saved, owner, "manager")
    monkeypatch.setattr(service.account, "active_in", AsyncMock(return_value=False))
    with pytest.raises(HTTPException) as inactive:
        await service.transfer_and_leave(current, guest, 1)
    assert inactive.value.detail["type"] == "invalid_successor"
    monkeypatch.setattr(service.account, "active_in", AsyncMock(return_value=True))
    with pytest.raises(HTTPException) as last:
        await service.save_edits(current, WorkspaceEdits(
            access_revision=1, everyone=True, team_ids=[], roles={owner: "member"},
        ))
    assert last.value.detail["type"] == "last_manager"
    with pytest.raises(HTTPException) as stale:
        await service.transfer_and_leave(shared, guest, 0)
    assert stale.value.detail["type"] == "workspace_access_changed"
    assert await db.get_member_role(ws, owner) == "manager"
    assert await db.get_member_role(ws, guest) == "member"
    await service.transfer_and_leave(current, guest, 1)
    assert await db.get_member_role(ws, owner) is None
    assert await db.get_member_role(ws, guest) == "manager"
    assert (await db.get_shared_workspace(ws)).access_revision == 2


async def test_cleanup_survives_failure_worker_loss_and_a_later_edit(
    patched_get_db_connection, cleanup_tables, monkeypatch
):
    from src.server.services.shared_workspaces import service, turns
    from src.server.services.shared_workspaces.access import SharedAccess

    ws, owner, guest, thread = (str(uuid.uuid4()) for _ in range(4))
    holder = db.new_holder_id()
    async with (
        patched_get_db_connection() as conn,
        conn.transaction(),
        conn.cursor(row_factory=tuple_row) as cur,
    ):
        await db.insert_holder(cur, holder, "Lab")
        await cur.execute("INSERT INTO users (user_id) VALUES (%s), (%s)", (owner, guest))
        await cur.execute(
            "INSERT INTO workspaces (workspace_id, user_id, name, status) VALUES (%s,%s,'Lab','running')",
            (ws, holder),
        )
        row = await db.insert_shared(
            cur, workspace_id=ws, holder_id=holder, org_id="org", everyone=False,
            created_by=owner, members=[(owner, "manager"), (guest, "member")], team_ids=("research",),
        )
        await cur.execute(
            "INSERT INTO conversation_threads (conversation_thread_id,workspace_id,current_status,thread_index)"
            " VALUES (%s,%s,'completed',0)", (thread, ws),
        )
        await cur.execute(
            "INSERT INTO hook_outbox (conversation_thread_id,hook_type,idempotency_key,payload)"
            " VALUES (%s,'steer',%s,jsonb_build_object('member', %s::text))", (thread, thread, guest),
        )

    async def make_due():
        async with patched_get_db_connection() as conn:
            result = await conn.execute(
                "UPDATE shared_workspaces SET cleanup_due_at = now() - interval '1 second' "
                "WHERE workspace_id = %s AND cleanup_due_at IS NOT NULL", (ws,),
            )
            assert result.rowcount == 1

    async def state():
        async with patched_get_db_connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
            await cur.execute(
                "SELECT cleanup_due_at IS NOT NULL, payload->>'outcome' "
                "FROM shared_workspaces, hook_outbox WHERE workspace_id = %s AND idempotency_key = %s",
                (ws, thread),
            )
            return await cur.fetchone()

    monkeypatch.setattr(service, "publish_members_changed", AsyncMock())
    monkeypatch.setattr(service.activity, "record", lambda *a, **kw: None)
    monkeypatch.setattr(turns, "lost", AsyncMock(return_value=True))
    with monkeypatch.context() as failure:
        failure.setattr(turns, "stop_turns_of_former_members", AsyncMock(side_effect=OSError))
        await service.remove_member(SharedAccess(row, owner, "manager"), guest)
    assert await db.get_member_role(ws, guest) is None
    assert await state() == (True, None)
    assert await db.unlisted_actors(ws, holder) == [guest]

    # One worker claims the row and dies. An older completion can't clear
    # the marker after the guest is invited back.
    await make_due()
    first, second = await asyncio.gather(db.claim_cleanup(), db.claim_cleanup())
    assert first + second == [(ws, 1)]
    async with patched_get_db_connection() as conn, conn.transaction(), conn.cursor() as cur:
        await db.advance_access(cur, ws, 1)
        await db.edit_members(cur, ws, owner, {guest: "member"}, {})
    assert await turns._stop_work(ws, holder, guest, revision=1)
    assert await state() == (True, None)
    await db.clear_cleanup(ws, 1)
    await make_due()
    await turns.AccessCleanupSweeper().sweep_once()
    assert await state() == (False, None)

    # Now the only remaining evidence of work is the member's queued message.
    async with patched_get_db_connection() as conn, conn.transaction(), conn.cursor() as cur:
        await db.advance_access(cur, ws, 2)
        await db.edit_members(cur, ws, owner, {}, {guest: None})
        assert await db.owe_cleanup(cur, ws)
        assert not await db.owe_cleanup(cur, ws)
    await make_due()
    await turns.AccessCleanupSweeper().sweep_once()
    assert await state() == (False, "dropped")
