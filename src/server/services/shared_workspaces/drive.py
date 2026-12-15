"""A manager may lend the workspace a files space they reach themselves.

A team's files can reach people outside that team. Check both directions:
when a space is connected, and when the audience grows. A warning is a
decision for the manager, even when the roster cannot be read. The grant
belongs to the workspace until disconnected. Losing the grantor's own
access is flagged in the editor and does not interrupt workspace work.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from dataclasses import replace

from fastapi import HTTPException

from src.server.database.drive import spaces
from src.server.database.drive.records import Space
from src.server.models.shared_workspace import DriveGrant, DriveGrantView, WorkspaceEdits
from src.server.services import account, activity, features, membership
from src.server.services.drive.access import reached
from src.server.services.shared_workspaces import teams
from src.server.services.shared_workspaces.access import SharedAccess, manager_only


async def _authority(
    caller: str, org_id: str, admin_of: tuple[str, ...] | None,
) -> features.Member:
    member = await features.org_member(caller, "drive", recheck=True)
    if (
        member is None
        or member.org.id != org_id
        or not features.org_flags(member.account).get("drive")
    ):
        raise _denied()
    if admin_of is not None and not any(
        t.id in admin_of and t.role == "admin" for t in member.account.teams
    ):
        raise manager_only()
    return member


async def checked(
    caller: str,
    org_id: str,
    grants: list[DriveGrant],
    *,
    admin_of: tuple[str, ...] | None = None,
) -> list[Space]:
    if not grants:
        return []
    member = await _authority(caller, org_id, admin_of)
    found = await spaces.files_by_id(org_id, [str(g.space_id) for g in grants])
    result = []
    for grant in grants:
        space = found.get(str(grant.space_id))
        if space is None or reached(space, caller, member) is None:
            raise _denied()
        result.append(replace(space, read_only=not grant.writable))
    return result


def _denied() -> HTTPException:
    return HTTPException(
        403,
        detail={
            "type": "drive_access_required",
            "message": "Choose an organization or team Drive you can use yourself.",
        },
    )


async def outside(
    space: Space,
    people: set[str],
    *,
    everyone: bool = False,
    team_ids: tuple[str, ...] = (),
) -> bool | None:
    if not space.team_id:
        return False
    # Even if today's rosters overlap, new people joining another team
    # will get access through that team without a workspace invitation.
    if everyone or any(t != space.team_id for t in team_ids):
        return True
    if not people:
        return False
    try:
        roster = await teams.read_roster(space.team_id, space.org_id)
    except (teams.TeamNotFound, teams.RosterUnavailable):
        return None
    return not people.issubset({m.user_id for m in roster.members if m.active})


def summary(files: list[Space]) -> list[str]:
    # Activity details accept only scalars and flat lists. Keep modes paired
    # with ids even when the list in the log has to be shortened.
    return [f"{s.space_id}:{'write' if s.writable else 'read'}" for s in files]


async def confirm(
    files: list[Space],
    people: set[str],
    confirmation: str | None,
    *,
    everyone: bool = False,
    team_ids: tuple[str, ...] = (),
) -> dict:
    exposed = await _exposed(files, people, everyone, team_ids)
    return _confirm_exposed(exposed, people, confirmation, everyone, team_ids)


async def _exposed(
    files: list[Space], people: set[str], everyone: bool, team_ids: tuple[str, ...],
) -> list[Space]:
    if not files:
        return []
    checks = await asyncio.gather(
        *(outside(s, people, everyone=everyone, team_ids=team_ids) for s in files)
    )
    return [s for s, check in zip(files, checks) if check is not False]


def _confirm_exposed(
    exposed: list[Space], people: set[str], confirmation: str | None,
    everyone: bool, team_ids: tuple[str, ...],
) -> dict:
    if not exposed:
        return {}
    warnings = summary(exposed)
    raw = json.dumps([warnings, sorted(people), everyone, team_ids])
    key = hashlib.sha256(raw.encode()).hexdigest()
    if confirmation != key:
        raise HTTPException(
            409,
            detail={
                "type": "drive_warning",
                "message": "People outside these teams may gain access through the workspace.",
                "spaces": [
                    {"name": s.name or s.folder, "writable": s.writable}
                    for s in exposed
                ],
                "confirmation": key,
            },
        )
    return {
        "drive_warning_accepted": True,
        "drive_warning_count": len(warnings),
        "drive_warning_spaces": warnings[: activity.MAX_DETAIL_LIST],
    }


async def _grantor(user_id: str) -> features.Member | None | account.AccountUnknown:
    try:
        return await features.org_member(user_id, "drive")
    except account.AccountUnknown as exc:
        return exc


async def views(shared: SharedAccess, people: set[str]) -> list[DriveGrantView]:
    files = await spaces.workspace_grants(shared.workspace_id, shared.org_id)
    if not files:
        return []
    grantors = sorted({s.grantor for s in files if s.grantor})
    holders = dict(
        zip(
            grantors, await asyncio.gather(*(_grantor(user_id) for user_id in grantors))
        )
    )
    checks = await asyncio.gather(
        *(
            outside(s, people, everyone=shared.row.everyone, team_ids=shared.row.team_ids)
            for s in files
        )
    )
    result = []
    for s, check in zip(files, checks):
        who = holders.get(s.grantor)
        holds = (
            None
            if isinstance(who, account.AccountUnknown)
            else reached(s, s.grantor, who) is not None
        )
        result.append(
            DriveGrantView(
                space_id=s.space_id,
                name=s.name or s.folder,
                team_id=s.team_id,
                writable=s.writable,
                outside_team=check,
                grantor_has_access=holds,
            )
        )
    return result


async def _checked_changes(shared: SharedAccess, grants: list[DriveGrant]) -> list[Space]:
    # A fallback manager may disconnect a Drive, but cannot grant new access.
    if not grants:
        return []
    if shared.role != "manager" and not shared.team_admin:
        raise manager_only()
    return await checked(
        shared.caller, shared.org_id, grants,
        admin_of=shared.row.team_ids if shared.role != "manager" else None,
    )


async def invite_epochs(users: tuple[str, ...]) -> tuple[int, ...]:
    try:
        return await membership.membership_epochs(users)
    except Exception as exc:
        raise account.AccountUnknown() from exc


async def newly_reached(
    org_id: str, everyone: bool, team_ids: tuple[str, ...], added: tuple[str, ...],
) -> tuple[set[str], tuple[int, ...]]:
    """Return new recipients and the notice counters protecting team exemptions."""
    if everyone or not added:
        return set(), ()
    if not team_ids:
        return set(added), ()
    # The invite lookup can predate a departure. Only a live answer can
    # exempt an invitee from confirmation for an existing team grant.
    async def already_in(uid: str) -> bool:
        standing = await account.read_standing(uid, recheck=True, answered_only=True)
        org = standing.member_org  # Unknown standing aborts the save for retry.
        if org is None or org.id != org_id or standing.suspended:
            raise HTTPException(400, detail={"type": "member_not_found", "message": "Inactive member."})
        return bool(standing.account and any(t.id in team_ids for t in standing.account.teams))

    epochs = await invite_epochs(added)
    known = await asyncio.gather(*(already_in(uid) for uid in added))
    return {uid for uid, reached_before in zip(added, known) if not reached_before}, epochs


async def review_edits(
    shared: SharedAccess, edits: WorkspaceEdits, people: set[str], *, added: tuple[str, ...],
) -> tuple[list[Space], dict, tuple[int, ...]]:
    """Review upgrades against everyone and retained access against new recipients."""
    changes = {str(key): mode for key, mode in edits.drive.items()}
    grants = await _checked_changes(shared, [
        DriveGrant(space_id=key, writable=mode) for key, mode in changes.items() if mode is not None
    ])
    row = shared.row
    selected = tuple(edits.team_ids)
    new_teams = tuple(t for t in selected if t not in row.team_ids and not row.everyone)
    opening = edits.everyone and not row.everyone
    existing = []
    if row.has_drive and (opening or new_teams or added or grants):
        existing = await spaces.workspace_grants(shared.workspace_id, shared.org_id)
    previous = {s.space_id: s for s in existing}
    wider = [
        s for s in grants
        if s.space_id not in previous or (s.writable and not previous[s.space_id].writable)
    ]
    # Only a retained grant can rely on an invitee's existing reach. A
    # disconnected Drive exposes nobody, and wider grants check everyone.
    retained = [s for s in existing if s.space_id not in changes]
    wider_ids = {s.space_id for s in wider}
    retained.extend(s for s in grants if s.space_id not in wider_ids)
    # Every eligible invitee is already in the organization. Only a team
    # Drive can expose files outside its existing audience.
    retained = [space for space in retained if space.team_id]
    epochs = ()
    new_people = set()
    if retained and added:
        new_people, epochs = await newly_reached(shared.org_id, row.everyone, row.team_ids, added)
    if not (opening or new_teams or new_people):
        retained = []
    # Changed modes already went through checked(), including its live admin check.
    if retained and not grants and shared.role != "manager":
        if not shared.team_admin:
            raise manager_only()
        await _authority(shared.caller, shared.org_id, row.team_ids)

    if not wider and not retained:
        return grants, {}, epochs
    full, incremental = await asyncio.gather(
        _exposed(wider, people, edits.everyone, selected),
        _exposed(retained, new_people, opening, new_teams),
    )
    # The confirmation stays bound to the entire submitted audience.
    return grants, _confirm_exposed(
        full + incremental, people, edits.drive_confirmation, edits.everyone, selected
    ), epochs
