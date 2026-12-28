"""Creating a shared workspace, its members, listing and deleting it.

A shared workspace is made in one transaction: its holder, a cloud computer
of the holder's (never an own machine, never primary, never always-on), the
workspace on it, its ``shared_workspaces`` row and its member rows. The
machine is brought up by the first turn, as for any new workspace.

Who is in it: its listed people, and members of any selected team
(``teams``), or everyone in its organization instead of selected teams. Someone
reaches it if any of those holds, so taking a person off the list keeps
them in through the team, and the other way round.
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager, contextmanager
from dataclasses import replace
from typing import Any, Optional
from uuid import UUID

from fastapi import HTTPException
from psycopg.rows import tuple_row

from harness.core.sandbox.providers import BROUGHT_KINDS
from src.config import settings
from src.server.database import pool
from src.server.database.drive import spaces
from src.server.database.drive.records import Space
from src.server.database import shared_workspaces as db
from src.server.database import user as users_db
from src.server.database import workspace as workspace_db
from src.server.database.computer import create_computer
from src.server.database.workspace_names import checked_workspace_name
from src.server.models.shared_workspace import (
    MAX_MEMBERS_AT_CREATE,
    CardAvatar,
    DriveGrant,
    Member,
    MembersView,
    SharedBlock,
    SharingUpdate,
    TeamPerson,
    TeamRef,
    TeamView,
    WorkspaceEdits,
    You,
)
from src.server.models.workspace import WorkspaceUpdate
from src.server.ports.outbox import nudge
from src.server.services import account, activity, platform_client, workspace_manager
from src.server.services.activity import Action
from src.server.contracts.computer_errors import ComputerRemovalRefused
from src.server.services.policy import SHARED_WORKSPACES_CREATE
from src.server.services.account import require_policy
from src.server.services.shared_workspaces import drive, member_context, share_out, teams
from src.server.services.shared_workspaces.access import (
    SharedAccess,
    acts_as_manager,
    manager_only,
    caller_seat,
    org_admin_reaches,
)
from src.server.services.shared_workspaces.feed import (
    publish_members_changed,
    publish_workspace_changed,
)
from src.server.database import computer_cli_tokens
from src.server.database.shared_workspaces import SharedRow, is_holder, new_holder_id
from src.utils.refusals import refused
from src.server.services.shared_workspaces.turns import finish_cleanup

logger = logging.getLogger(__name__)


@contextmanager
def _updating():
    try:
        yield
    except db.AccessChanged:
        raise HTTPException(
            409,
            detail={
                "type": "workspace_access_changed",
                "message": "Workspace access changed. Review the current settings and try again.",
            },
        ) from None


def not_available() -> HTTPException:
    """What a caller who cannot have shared workspaces sees: the answer to a
    route that does not exist, word for word."""
    return HTTPException(status_code=404, detail="Not Found")


def _refusal(status: int, kind: str, message: str, **extra: Any) -> HTTPException:
    return HTTPException(
        status_code=status, detail={"type": kind, "message": message, **extra}
    )


async def require_seat(caller: str):
    seat = await caller_seat(caller)
    if seat is None:
        raise not_available()
    return seat


async def _resolve_person(email: str, org_id: str) -> dict[str, Any]:
    """The account an address names, once it is an active member of
    ``org_id``. No roster crosses: the address is looked up here and the
    account is read the way any account is."""
    person = await users_db.user_by_email(email)
    active = await account.active_in(person["user_id"], org_id) if person is not None else False
    if active is None:
        raise account.AccountUnknown()
    if not active:
        raise _refusal(
            400, "member_not_found",
            "No account with that email address is in your organization.",
            email=email,
        )
    return person


def _deployment_kind() -> str:
    config = workspace_manager.WorkspaceManager.get_instance().config
    kind = config.sandbox.provider
    if kind in BROUGHT_KINDS or kind not in config.sandbox.creatable_providers():
        # A shared workspace runs only on a computer the deployment provides.
        raise _refusal(
            409, "no_cloud_computer",
            "This deployment has no cloud computer a shared workspace can run on.",
        )
    return kind


async def create(
    caller: str,
    *,
    name: str,
    description: Optional[str],
    everyone: bool,
    member_emails: list[str],
    team_ids: tuple[str, ...] = (),
    grants: list[DriveGrant] | None = None,
    confirmation: str | None = None,
) -> tuple[dict[str, Any], SharedAccess]:
    """The workspace as created, and the caller's access to it as its first
    manager."""
    seat = await require_seat(caller)
    org_id = seat.org_id
    (await require_policy(caller)).require(SHARED_WORKSPACES_CREATE)
    await asyncio.gather(*(teams.require_nameable(seat.teams, t, org_id) for t in team_ids))
    name = checked_workspace_name(name)
    emails = list(dict.fromkeys(e.strip() for e in member_emails if e and e.strip()))
    if len(emails) > MAX_MEMBERS_AT_CREATE:
        raise _refusal(400, "too_many_members", "Add at most 50 people at once.")
    people = await asyncio.gather(*(_resolve_person(e, org_id) for e in emails))
    members: list[tuple[str, db.Role]] = [(caller, "manager")] + [
        (p["user_id"], "member") for p in people if p["user_id"] != caller
    ]
    files = await drive.checked(caller, org_id, grants or [])
    warning = await drive.confirm(
        files, {u for u, _ in members if u != caller}, confirmation,
        everyone=everyone, team_ids=team_ids,
    )
    kind = _deployment_kind()
    manager = workspace_manager.WorkspaceManager.get_instance()
    cap = settings.get_infrastructure_config().shared_workspaces.max_per_organization
    holder_id = new_holder_id()

    async with pool.get_db_connection() as conn, conn.transaction():
        async with conn.cursor(row_factory=tuple_row) as cur:
            await db.lock_org(cur, org_id)
            if await db.count_live_for_org(cur, org_id) >= cap:
                raise _refusal(
                    409, "shared_workspace_limit",
                    f"Your organization has the most shared workspaces it can have ({cap}).",
                    limit=cap,
                )
            await db.insert_holder(cur, holder_id, name)
        computer = await create_computer(
            holder_id,
            kind=kind,
            name=name,
            is_primary=False,
            status="stopped",
            resource_tier="standard",
            root_dir=manager.config.filesystem.working_directory,
            conn=conn,
        )
        workspace = await workspace_db.create_workspace_on_computer(
            holder_id,
            name,
            str(computer["computer_id"]),
            description=description,
            conn=conn,
        )
        if workspace is None:
            raise RuntimeError("shared workspace's computer was gone at creation")
        workspace_id = str(workspace["workspace_id"])
        async with conn.cursor(row_factory=tuple_row) as cur:
            row = await db.insert_shared(
                cur,
                workspace_id=workspace_id,
                holder_id=holder_id,
                org_id=org_id,
                everyone=everyone,
                created_by=caller,
                members=members,
                team_ids=team_ids,
            )

            for space in files:
                await spaces.set_workspace_grant(cur, workspace_id, space, caller)

    row = replace(row, has_drive=bool(files))
    await manager.resolve_binding(workspace_id, workspace=workspace)
    detail: dict[str, Any] = {"members": len(members), "everyone": everyone}
    if files:
        detail.update(
            drive=drive.summary(files)[:activity.MAX_DETAIL_LIST], drive_count=len(files), **warning,
        )
    if team_ids:
        detail.update(team_id=team_ids[0], team_ids=list(team_ids))
    activity.record(
        caller, Action.SHARED_WORKSPACE_CREATED, resource=("workspace", workspace_id),
        workspace_id=workspace_id, detail=detail,
    )
    for user_id, _ in members[1:]:
        activity.record(
            caller, Action.SHARED_WORKSPACE_MEMBER_ADDED,
            resource=("workspace", workspace_id), workspace_id=workspace_id,
            detail={"member_id": user_id, "role": "member"},
        )
    logger.info(
        "Created shared workspace %s (holder %s, org %s) for %s with %d members",
        workspace_id, holder_id, org_id, caller, len(members),
    )
    await publish_members_changed(org_id, workspace_id)
    return workspace, seat.access(row, caller, "manager")


async def shared_block(shared: SharedAccess) -> SharedBlock:
    """What a client is told of a shared workspace beside its row. Whether
    the caller manages is the decision every manager's act is gated on
    (``acts_as_manager``), so a member acting for absent managers is shown
    the controls those acts answer."""
    return _block(shared, await acts_as_manager(shared), _team_refs(shared))


def _block(shared: SharedAccess, manager: bool, refs: list[TeamRef]) -> SharedBlock:
    rule = share_out.in_force(shared.row)
    return SharedBlock(
        role=shared.role,
        can_manage=manager,
        everyone=shared.row.everyone,
        created_by=shared.row.created_by,
        sharing=shared.row.share_out,
        can_share_out=share_out.may_share_out(rule, manager),
        can_change_links=share_out.may_change_links(rule, manager),
        listed=shared.listed,
        team=refs[0] if refs else None,
        teams=refs,
        team_admin=shared.team_admin,
        member_bots=shared.row.member_bots,
        bot_makers=shared.row.bot_makers,
        bot_outside_calls=shared.row.bot_outside_calls,
    )


def _team_refs(shared: SharedAccess) -> list[TeamRef]:
    names = {t.id: t.name for t in shared.named_teams}
    if shared.team:
        names[shared.team.id] = shared.team.name
    return [TeamRef(id=t, name=names.get(t)) for t in shared.row.team_ids]


async def list_for(caller: str) -> list[tuple[dict[str, Any], SharedBlock, bool]]:
    """The caller's shared workspaces, each as its workspace row, the shared
    block and whether the caller has a thread there unread. Empty with the
    feature off or no organization."""
    seat = await caller_seat(caller)
    if seat is None:
        return []
    listed = await db.list_with_unread(caller, seat.org_id, seat.team_ids)
    if not listed:
        return []
    ids = [row.workspace_id for row, _, _ in listed]
    workspaces, cards = await asyncio.gather(workspace_db.get_workspaces(ids), db.card_people(ids))
    entries = [
        (seat.access(row, caller, role), unread)
        for row, role, unread in listed if row.workspace_id in workspaces
    ]
    names = {team.id: team.name for team in seat.teams}
    missing = {t for shared, _ in entries for t in shared.row.team_ids if t not in names}
    managers = {
        uid for shared, _ in entries if not shared.may_manage
        for uid in cards.get(shared.workspace_id, {}).get("managers") or ()
    }

    async def name_team(team_id: str) -> None:
        try:
            names[team_id] = (await teams.read_roster(team_id, seat.org_id)).name
        except (teams.TeamNotFound, teams.RosterUnavailable):
            pass

    # Resolve each missing name and each potential manager once across all cards.
    active: set[str] = set()

    async def check_manager(uid: str) -> None:
        if await account.active_in(uid, seat.org_id) is not False:
            active.add(uid)

    await asyncio.gather(*(name_team(t) for t in missing), *(check_manager(uid) for uid in managers))
    found = []
    for shared, unread in entries:
        card = cards.get(shared.workspace_id, {})
        manager = shared.may_manage or active.isdisjoint(card.get("managers") or ())
        refs = [TeamRef(id=t, name=names.get(t)) for t in shared.row.team_ids]
        block = _block(shared, manager, refs)
        block.member_count = card.get("total", 0)
        block.avatars = [CardAvatar(**person) for person in card.get("avatars", [])]
        found.append((workspaces[shared.workspace_id], block, unread))
    return found


async def members_view(shared: SharedAccess) -> MembersView:
    """The member list a client shows, each with whether their access through
    the organization has ended (suspended or removed)."""
    rows = await db.list_members(shared.workspace_id)
    workspace, block, set_bots, context, *active = await asyncio.gather(
        workspace_db.get_workspace(shared.workspace_id),
        shared_block(shared),
        may_set_bots(shared),
        member_context.view_for(shared.caller, shared.row),
        *(account.active_in(row["user_id"], shared.org_id) for row in rows),
    )
    if not workspace:
        raise not_available()
    people = {r["user_id"] for r, a in zip(rows, active) if a is not False}
    return MembersView(
        name=workspace["name"],
        description=workspace.get("description"),
        drive=await drive.views(shared, people),
        workspace_id=shared.workspace_id,
        everyone=block.everyone,
        sharing=block.sharing,
        members=[Member(**row, active=a) for row, a in zip(rows, active)],
        you=You.model_validate(block, from_attributes=True).model_copy(
            update={"can_set_bots": set_bots}
        ),
        team=block.team,
        teams=block.teams,
        access_revision=shared.row.access_revision,
        member_context=context,
        member_bots=shared.row.member_bots,
        bot_makers=shared.row.bot_makers,
        bot_outside_calls=shared.row.bot_outside_calls,
    )


async def team_view(shared: SharedAccess, team_id: str | None = None) -> TeamView:
    """The team the workspace names and its people, read from the auth
    service now, each marked when they are also on the workspace's own
    list. 404 when it names none; the 503 when the roster cannot be read,
    which a client shows without losing the rest of the people view."""
    team_id = team_id or next(iter(shared.row.team_ids), None)
    if team_id not in shared.row.team_ids:
        raise HTTPException(status_code=404, detail="No team")
    try:
        roster = await teams.read_roster(team_id, shared.org_id)
    except teams.TeamNotFound:
        raise _refusal(404, teams.TEAM_NOT_FOUND, "Team not found.") from None
    except teams.RosterUnavailable:
        raise platform_client.quota_service_unavailable() from None
    listed = {m["user_id"] for m in await db.list_members(shared.workspace_id)}
    avatars = await users_db.avatars_of([m.user_id for m in roster.members])
    return TeamView(
        id=roster.id,
        name=roster.name,
        people=[
            TeamPerson(
                user_id=m.user_id, name=m.name, email=m.email,
                avatar_url=avatars.get(m.user_id), role=m.role, active=m.active,
                listed=m.user_id in listed,
            )
            for m in roster.members
        ],
    )


def _current(row: SharedRow) -> WorkspaceEdits:
    return WorkspaceEdits(
        access_revision=row.access_revision, everyone=row.everyone, team_ids=list(row.team_ids)
    )


async def update_sharing(shared: SharedAccess, patch: SharingUpdate) -> None:
    """Resolve omitted fields against the same revision the transaction will check."""
    row = shared.row
    if len(row.team_ids) > 1 and "team_id" in patch.model_fields_set:
        raise _refusal(
            409, "workspace_access_changed",
            "This workspace has multiple teams. Reload and edit the full team list.",
        )
    selected = patch.selected_teams if patch.changes_team else row.team_ids
    everyone = patch.everyone if patch.everyone is not None else row.everyone
    if patch.changes_team and selected:
        everyone = False
    await save_edits(shared, WorkspaceEdits(
        access_revision=row.access_revision if patch.access_revision is None else patch.access_revision,
        everyone=everyone, team_ids=[] if everyone else list(selected),
        sharing=patch.sharing, member_context=patch.member_context,
        member_bots=patch.member_bots, bot_makers=patch.bot_makers,
        bot_outside_calls=patch.bot_outside_calls,
        drive_confirmation=patch.drive_confirmation,
    ))


async def may_set_bots(shared: SharedAccess, *, recheck: bool = False) -> bool:
    """Whether the caller may set who makes the workspace's bots and whether
    they answer other workspaces: one of its managers, or an admin of its
    organization who reaches it, asked of the auth service now with
    ``recheck`` (:func:`org_admin_reaches`)."""
    return await acts_as_manager(shared) or await org_admin_reaches(shared, recheck=recheck)


async def set_bot_settings(
    shared: SharedAccess, *, bot_makers: db.BotMakers | None = None,
    bot_outside_calls: bool | None = None,
) -> None:
    """Set who may make the workspace's bots and whether they answer calls
    from other workspaces' group chats, as someone who may
    (:func:`may_set_bots`; 403 ``managers_only`` otherwise).
    Neither grants reach, yet each advances the access revision, so a create
    or a post that read the old rule is refused at its commit
    (``db.set_bot_settings``)."""
    if not await may_set_bots(shared, recheck=True):
        raise _refusal(
            403, "managers_only",
            "Only a manager of this workspace or an admin of its organization can "
            "change its bot settings.",
        )
    await _write_bot_settings(
        shared.row, shared.caller, bot_makers=bot_makers, bot_outside_calls=bot_outside_calls
    )


async def _write_bot_settings(
    row: SharedRow, actor_id: str, *, bot_makers: db.BotMakers | None = None,
    bot_outside_calls: bool | None = None, from_console: bool = False,
) -> None:
    detail: dict[str, Any] = {}
    if bot_makers is not None and bot_makers != row.bot_makers:
        detail.update(bot_makers=bot_makers, was_bot_makers=row.bot_makers)
    else:
        bot_makers = None
    if bot_outside_calls is not None and bot_outside_calls != row.bot_outside_calls:
        detail.update(
            bot_outside_calls=bot_outside_calls, was_bot_outside_calls=row.bot_outside_calls
        )
    else:
        bot_outside_calls = None
    if not detail:
        return
    if not await db.set_bot_settings(
        row.workspace_id, bot_makers=bot_makers, bot_outside_calls=bot_outside_calls
    ):
        raise not_available()
    if from_console:
        detail["from_console"] = True
    activity.record(
        actor_id, Action.SHARED_WORKSPACE_SHARING_CHANGED,
        resource=("workspace", row.workspace_id), workspace_id=row.workspace_id, detail=detail,
    )
    await publish_workspace_changed(row.org_id, row.workspace_id, "updated")


async def add_member(
    shared: SharedAccess, email: str, role: db.Role, confirmation: str | None = None
) -> None:
    edits = _current(shared.row)
    edits.add = [email]
    edits.drive_confirmation = confirmation
    await save_edits(shared, edits, added_role=role)


async def change_drive(
    shared: SharedAccess, space_id: UUID, writable: bool | None, confirmation: str | None
) -> None:
    edits = _current(shared.row)
    edits.drive = {space_id: writable}
    edits.drive_confirmation = confirmation
    await save_edits(shared, edits)


async def set_role(shared: SharedAccess, user_id: str, role: db.Role) -> None:
    edits = _current(shared.row)
    edits.roles = {user_id: role}
    await save_edits(shared, edits, target=user_id)


async def remove_member(shared: SharedAccess, user_id: str) -> None:
    edits = _current(shared.row)
    edits.roles = {user_id: None}
    await save_edits(shared, edits, target=user_id)


async def transfer_and_leave(shared: SharedAccess, successor: str, revision: int) -> None:
    if shared.role != "manager" or not shared.listed:
        raise manager_only()
    edits = _current(shared.row)
    edits.access_revision = revision
    edits.roles = {successor: "manager", shared.caller: None}
    await save_edits(shared, edits, target=shared.caller, successor=successor)


async def _require_manager(
    shared: SharedAccess, before: dict[str, db.Role], roles: dict[str, db.Role | None], successor: str | None,
) -> None:
    """A departure needs a confirmed active manager in the final membership."""
    if successor is not None:
        candidates = [successor] if before.get(successor) == "member" else []
    elif any(before.get(uid) == "manager" and role != "manager" for uid, role in roles.items()):
        candidates = [uid for uid, role in before.items() if roles.get(uid, role) == "manager"]
    else:
        return
    active = await asyncio.gather(*(account.active_in(uid, shared.org_id, recheck=True) for uid in candidates))
    if any(active):
        return
    if None in active:
        raise account.AccountUnknown()
    if successor is not None:
        raise _refusal(409, "invalid_successor", "Choose another active workspace member.")
    refused(
        logger, "shared_workspace.last_manager",
        "user %s cannot remove the last manager from shared workspace %s",
        shared.caller, shared.workspace_id, key=(shared.caller, shared.workspace_id),
    )
    raise _refusal(
        409, "last_manager",
        "Transfer management to another active member or delete the workspace before leaving.",
    )


async def update_details(shared: SharedAccess, request: WorkspaceUpdate) -> dict[str, Any] | None:
    """An inline rename must invalidate any open workspace editor too."""
    with _updating():
        async with pool.get_db_connection() as conn, conn.transaction(), conn.cursor() as cur:
            updated = await workspace_db.update_workspace(
                shared.workspace_id, name=request.name, description=request.description,
                config=request.config, is_pinned=request.is_pinned, conn=conn,
            )
            if updated:
                await db.advance_access(cur, shared.workspace_id, shared.row.access_revision)
            return updated


async def save_edits(
    shared: SharedAccess, edits: WorkspaceEdits, *, added_role: db.Role = "member",
    target: str | None = None, successor: str | None = None,
) -> None:
    """Check the final audience before writing. A changed revision invalidates all checks."""
    ws, caller, row = shared.workspace_id, shared.caller, shared.row
    with _updating():
        if edits.access_revision != row.access_revision:
            raise db.AccessChanged()

    selected = tuple(edits.team_ids)
    new_teams = set(selected) - set(row.team_ids)
    if new_teams:
        seat = await require_seat(caller)
        await asyncio.gather(*(teams.require_nameable(seat.teams, t, shared.org_id) for t in new_teams))

    if successor is not None and successor == caller:
        raise _refusal(409, "invalid_successor", "Choose another active workspace member.")
    removed = {uid for uid, role in edits.roles.items() if role is None}
    if caller in removed and target != caller:
        raise HTTPException(400, "Use Leave workspace to remove yourself.")
    opening = edits.everyone and not row.everyone
    needs_members = edits.roles or edits.add or any(v is not None for v in edits.drive.values())
    before: dict[str, db.Role] = {}
    if needs_members or (row.has_drive and (opening or new_teams)):
        before = {m["user_id"]: m["role"] for m in await db.list_members(ws)}
    if target is not None and target not in before:
        raise HTTPException(404, "Member not found")
    await _require_manager(shared, before, edits.roles, successor)
    if edits.roles.keys() - before.keys():
        raise _refusal(409, "workspace_access_changed", "Workspace access changed.")
    if edits.roles:
        changes = {uid: role for uid, role in edits.roles.items() if before[uid] != role}
        edits = edits.model_copy(update={"roles": changes})
    people = await asyncio.gather(*(_resolve_person(email.strip(), shared.org_id) for email in edits.add))
    added = {person["user_id"]: added_role for person in people}
    if added.keys() & before.keys() or len(added) != len(people):
        raise _refusal(409, "already_member", "That person is already a member.")
    final_people = (before.keys() - removed) | added.keys()

    grants, warning, epochs = await drive.review_edits(shared, edits, final_people, added=tuple(added))
    audience_changed = row.everyone != edits.everyone or row.team_ids != selected
    details_changed = edits.name is not None or edits.description is not None
    sharing_changed = edits.sharing is not None and edits.sharing != row.share_out
    context_changed = edits.member_context is not None and edits.member_context != row.member_context
    bots_changed = edits.member_bots is not None and edits.member_bots != row.member_bots
    makers_changed = edits.bot_makers is not None and edits.bot_makers != row.bot_makers
    outside_changed = (
        edits.bot_outside_calls is not None and edits.bot_outside_calls != row.bot_outside_calls
    )
    settings_changed = (
        sharing_changed or context_changed or bots_changed or makers_changed or outside_changed
    )
    if not (details_changed or settings_changed or audience_changed or added or edits.roles or edits.drive):
        # A no-op skips the conditional revision update in _commit.
        current = await db.get_shared_workspace(ws)
        with _updating():
            if current is None or current.access_revision != edits.access_revision:
                raise db.AccessChanged()
        return
    fresh = await _commit(
        shared, edits, added, grants, audience_changed or settings_changed,
        epochs=epochs,
    )

    _record_edits(shared, edits, before, added, grants, warning)
    if audience_changed or edits.drive or added or edits.roles:
        await publish_members_changed(shared.org_id, ws)
    if settings_changed or details_changed:
        await publish_workspace_changed(shared.org_id, ws, "updated")
    if audience_changed or sharing_changed:
        _keep_in(replace(row, everyone=edits.everyone, share_out=edits.sharing or row.share_out))
    narrowed = not edits.everyone and (row.everyone or set(row.team_ids) - set(selected))
    if narrowed or (removed and not edits.everyone):
        # A pending marker can cover more than this edit's removals.
        await finish_cleanup(ws, edits.access_revision + 1, removed if fresh and not narrowed else None)


def _record_edits(
    shared: SharedAccess, edits: WorkspaceEdits, before: dict[str, db.Role],
    added: dict[str, db.Role], grants: list[Space], warning: dict[str, Any],
) -> None:
    ws, caller, row = shared.workspace_id, shared.caller, shared.row
    selected = tuple(edits.team_ids)

    def record(action: Action, **detail: Any) -> None:
        activity.record(caller, action, resource=("workspace", ws), workspace_id=ws, detail=detail)

    for uid, role in added.items():
        record(Action.SHARED_WORKSPACE_MEMBER_ADDED, member_id=uid, role=role)
    for uid, role in edits.roles.items():
        if role is None:
            record(Action.SHARED_WORKSPACE_MEMBER_REMOVED, member_id=uid, left=uid == caller)
        elif before[uid] != role:
            record(Action.SHARED_WORKSPACE_ROLE_CHANGED, member_id=uid, role=role, was=before[uid])
    detail = dict(warning)
    if row.everyone != edits.everyone:
        detail["everyone"] = edits.everyone
    if row.team_ids != selected:
        detail.update(team_ids=list(selected), was_team_ids=list(row.team_ids))
    if edits.sharing is not None and edits.sharing != row.share_out:
        detail.update(sharing=edits.sharing, was=row.share_out)
    if edits.member_context is not None and edits.member_context != row.member_context:
        detail.update(member_context=edits.member_context, was_member_context=row.member_context)
    if edits.member_bots is not None and edits.member_bots != row.member_bots:
        detail.update(member_bots=edits.member_bots, was_member_bots=row.member_bots)
    if edits.bot_makers is not None and edits.bot_makers != row.bot_makers:
        detail.update(bot_makers=edits.bot_makers, was_bot_makers=row.bot_makers)
    if edits.bot_outside_calls is not None and edits.bot_outside_calls != row.bot_outside_calls:
        detail.update(
            bot_outside_calls=edits.bot_outside_calls,
            was_bot_outside_calls=row.bot_outside_calls,
        )
    if edits.drive:
        detail.update(
            drive=drive.summary(grants)[: activity.MAX_DETAIL_LIST],
            disconnected=[str(key) for key, mode in edits.drive.items() if mode is None][: activity.MAX_DETAIL_LIST],
        )
    if detail:
        record(Action.SHARED_WORKSPACE_SHARING_CHANGED, **detail)


@asynccontextmanager
async def _access_write(users: tuple[str, ...], epochs: tuple[int, ...]):
    # An exemption based on team access can go stale while this transaction
    # waits for a workspace lock. Check the notice counters as the final step
    # under that lock, before either the listing or its revision is published.
    with _updating():
        async with pool.get_db_connection() as conn, conn.transaction():
            yield conn
            if epochs and await drive.invite_epochs(users) != epochs:
                raise db.AccessChanged()


async def _commit(
    shared: SharedAccess, edits: WorkspaceEdits, added: dict[str, db.Role],
    grants: list[Space], update_audience: bool, *, epochs: tuple[int, ...] = (),
) -> bool:
    fresh = False
    ws, caller = shared.workspace_id, shared.caller
    async with _access_write(tuple(added), epochs) as conn:
        async with conn.cursor() as cur:
            # Publication takes its spaces before the workspace and entry
            # rows. Even one grant insert needs the FK lock on its space.
            checked = {space.space_id: space for space in grants}
            if checked:
                await spaces.lock_grant_spaces(cur, checked)
            # Turn admission takes the workspace before the shared row. A
            # revision conflict rolls the metadata write back with the edit.
            if edits.name is not None or edits.description is not None:
                updated = await workspace_db.update_workspace(
                    ws, name=edits.name, description=edits.description, conn=conn,
                )
                if not updated:
                    raise not_available()
            if update_audience:
                await db.set_audience(
                    ws, everyone=edits.everyone, team_ids=tuple(edits.team_ids), by=caller,
                    expected=edits.access_revision, sharing=edits.sharing,
                    member_context=edits.member_context, member_bots=edits.member_bots,
                    bot_makers=edits.bot_makers, bot_outside_calls=edits.bot_outside_calls,
                    conn=conn,
                )
            else:
                await db.advance_access(cur, ws, edits.access_revision)
            await db.edit_members(cur, ws, caller, added, edits.roles)
            # Invalidate both token slots in the same commit as the removal.
            # A later reconnect must not revive a copied credential.
            if not edits.everyone and (
                shared.row.everyone
                or set(shared.row.team_ids).difference(edits.team_ids)
                or None in edits.roles.values()
            ):
                await computer_cli_tokens.expire_workspace(cur, ws)
                fresh = await db.owe_cleanup(cur, ws)
            for key, mode in sorted(edits.drive.items()):
                if mode is None:
                    await spaces.remove_workspace_grant(cur, ws, str(key))
                else:
                    await spaces.set_workspace_grant(cur, ws, checked[str(key)], caller)
    return fresh


def _keep_in(row: Optional[SharedRow]) -> None:
    """While the workspace's managers keep its work inside it (its rule in
    force is "no one"), nothing of it stays published: the change that left
    it so owed, in its own transaction, the takedown of each of its threads'
    knowledge base entries (``publications.owe_takedown_of_workspace``), as a
    publish from it is refused (``share_out.refuse_publish``); this wakes the
    outbox that runs it."""
    if share_out.in_force(row) == share_out.NONE:
        nudge()


async def delete(workspace_id: str, caller: str, *, from_console: bool = False) -> None:
    """Delete the workspace with its computer and sandbox, through the
    computer's removal; the holder row stays as an inert owner of record.
    ``from_console`` marks an organization admin's act in the console, which
    deletes the workspace's bots with it; any other delete is refused while
    bots live in it (``WorkspaceHasBots``), asked before anything stops and
    again under the delete's lock."""
    workspace = await workspace_db.get_workspace(workspace_id)
    if workspace is None:
        raise HTTPException(status_code=404, detail="Workspace not found")
    if not from_console:
        await workspace_db.refuse_if_bots(workspace_id)
    shared = await db.get_shared_workspace(workspace_id)
    computer_id = workspace.get("computer_id")
    manager = workspace_manager.WorkspaceManager.get_instance()
    if computer_id:
        try:
            await manager.remove_computer_with_workspaces(
                str(computer_id), [workspace_id], delete_files=False,
                force_bots=from_console,
            )
        except ComputerRemovalRefused as e:
            # The computer is this workspace's alone, so what holds its
            # removal holds the delete, and is answered as a workspace's is.
            raise workspace_db.WorkspaceBusyError(
                await _delete_refusal(workspace_id, str(e))
            ) from None
    else:
        await manager.delete_workspace(workspace_id, force_bots=from_console)
    activity.record(
        caller, Action.SHARED_WORKSPACE_DELETED, resource=("workspace", workspace_id),
        workspace_id=workspace_id,
        detail={"from_console": True} if from_console else None,
    )
    if shared is not None:
        await publish_workspace_changed(shared.org_id, workspace_id, "deleted")
        # The takedown of what was published from it, owed with its tombstone
        # (``workspace_db.delete_workspace``).
        nudge()


async def _delete_refusal(workspace_id: str, removal: str) -> str:
    if await workspace_db.workspace_is_moving(workspace_id):
        return workspace_db.MOVING_DELETE_REFUSAL
    if await workspace_db.workspace_has_active_work(workspace_id):
        return workspace_db.ACTIVE_WORK_DELETE_REFUSAL
    return removal


# --- the console -------------------------------------------------------------


async def count_naming_team(org_id: str, team_id: str) -> int:
    return await db.count_naming_team(org_id, team_id)


async def make_manager_for_console(
    workspace_id: str, org_id: str, actor_id: str, user_id: str,
    confirmation: str | None = None,
) -> None:
    """Make ``user_id`` a manager of one of ``org_id``'s shared workspaces,
    as the owner or admin ``actor_id`` asked in the console. Someone not
    listed is added as a manager, once they are an active member of the
    organization; a listed member's standing is the workspace's business
    and is not re-read."""
    row = await db.get_live_in_org(workspace_id, org_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Not found")
    before = await db.get_member_role(workspace_id, user_id)
    if before == "manager":
        return
    if before is None:
        known = not is_holder(user_id) and bool(await users_db.names_of([user_id]))
        active = await account.active_in(user_id, org_id) if known else False
        if active is None:
            raise account.AccountUnknown()
        if not active:
            raise _refusal(
                400, "member_not_found",
                "That person is not an active member of the organization.",
            )
    warning = {}
    users = (user_id,) if before is None else ()
    epochs = ()
    if users and row.has_drive:
        grants = await spaces.workspace_grants(workspace_id, org_id)
        if any(space.team_id for space in grants):
            recipients, epochs = await drive.newly_reached(org_id, row.everyone, row.team_ids, users)
            if recipients:
                warning = await drive.confirm(grants, recipients, confirmation)
    if epochs:
        async with _access_write(users, epochs) as conn:
            before = await db.make_manager(workspace_id, user_id, actor_id, expected=row.access_revision, conn=conn)
    else:
        with _updating():
            before = await db.make_manager(workspace_id, user_id, actor_id, expected=row.access_revision)
    if before != "manager":
        await publish_members_changed(org_id, workspace_id)
    if before is None:
        activity.record(
            actor_id, Action.SHARED_WORKSPACE_MEMBER_ADDED,
            resource=("workspace", workspace_id), workspace_id=workspace_id,
            detail={"member_id": user_id, "role": "manager", "from_console": True, **warning},
        )
    elif before != "manager":
        activity.record(
            actor_id, Action.SHARED_WORKSPACE_ROLE_CHANGED,
            resource=("workspace", workspace_id), workspace_id=workspace_id,
            detail={
                "member_id": user_id, "role": "manager", "was": before,
                "from_console": True,
            },
        )


async def set_bot_settings_for_console(
    workspace_id: str, org_id: str, actor_id: str, *, bot_makers: db.BotMakers | None = None,
    bot_outside_calls: bool | None = None,
) -> None:
    """Set who may make one of ``org_id``'s shared workspaces' bots and
    whether they answer other workspaces' calls, as the owner or admin
    ``actor_id`` asked in the console. 404 for another organization's."""
    row = await db.get_live_in_org(workspace_id, org_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Not found")
    await _write_bot_settings(
        row, actor_id, bot_makers=bot_makers, bot_outside_calls=bot_outside_calls,
        from_console=True,
    )


async def delete_for_console(workspace_id: str, org_id: str, actor_id: str) -> None:
    """Delete one of ``org_id``'s shared workspaces with its bots, as the
    owner or admin ``actor_id`` asked in the console. 404 for another
    organization's."""
    if await db.get_live_in_org(workspace_id, org_id) is None:
        raise HTTPException(status_code=404, detail="Not found")
    await delete(workspace_id, actor_id, from_console=True)
