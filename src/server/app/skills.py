"""Skills API — the merged platform + user + workspace tiers.

Anonymous callers keep the original platform-only listing (auth is optional,
not required, so no existing caller breaks); an identified caller gets the
merged view plus CRUD over their own tier. Builtin skills can be disabled per
user (stored in preferences) but never deleted; user and workspace skills are
full CRUD backed by ``user_skills`` rows + archive storage.

The workspace tier mirrors workspace MCP servers: a second router under
``/api/v1/workspaces/{id}/skills`` manages rows scoped to one workspace,
which shadow same-named user skills there; inherited skills (platform + user
tier) can be disabled per workspace but not deleted. The main ``GET`` accepts
``workspace_id`` to return the workspace-effective merged view — that is what
the slash-command menu inside a workspace reads.

The default ``GET`` returns enabled rows only — it feeds the slash-command
menu. The management surface passes ``include_disabled=true`` to render
re-enable toggles.
"""

import asyncio
import logging
import re
from typing import Literal, Optional

from fastapi import APIRouter, File, HTTPException, Query, Request, Response, UploadFile

from harness.agent.middleware.skills import (
    build_effective_skill_registry,
    resolve_skill_dir,
)
from src.server.database.computer import get_computer_for_workspace
from src.server.database.home_workspace import get_home_stand_in_id, is_home_id
from src.server.database.user_skills import (
    delete_user_skill,
    get_user_skill,
    move_user_skill,
    set_user_skill_enabled,
    set_workspace_skill_disable,
)
from src.server.database.workspace import get_workspace as db_get_workspace
from src.server.models.skill import (
    SkillContentResponse,
    SkillEnabledInput,
    SkillInfo,
    SkillLimitsResponse,
    SkillMoveInput,
    SkillSaveResult,
    SkillsResponse,
)
from src.server.models.workspace_selection import WorkspaceSelectionInput
from src.server.services import skill_archive_storage
from src.server.services.features import (
    get_disabled_builtin_skills,
    get_skill_command_overrides,
    set_builtin_skill_disabled,
)
from src.server.services.user_skills import (
    computer_withheld_skills,
    configured_skill_dirs,
    drop_archive_if_unused,
    fetch_skill_archive,
    reserved_skill_names,
    skill_audience,
)
from src.server.services.user_skills.browse import (
    DiskFolder,
    SkillFolder,
    ZipFolder,
    skill_content_response,
)
from src.server.services.user_skills.commands import free_overrides
from src.server.services.user_skills.command_edits import (
    apply_user_command_edit,
    apply_workspace_command_edit,
)
from src.server.services.user_skills.listing import (
    assemble_all_scopes,
    assemble_skills,
    builtin_info,
    builtin_skill,
    BundleState,
    bundle_state,
    catalog_info,
    offered_platform_skills,
    own_row_info,
    platform_info,
    user_row_info,
)
from src.server.services.user_skills.validate import name_refusal
from src.server.services.user_skills.store import (
    refused,
    store_skill_archive,
)
from src.server.services.user_skills.limits import (
    MAX_SKILL_ARCHIVE_BYTES,
    MAX_SKILL_FILES,
    MAX_SKILL_INLINE_BLOB_BYTES,
    MAX_SKILL_MD_BYTES,
    MAX_SKILL_SINGLE_FILE_BYTES,
    MAX_SKILL_UNCOMPRESSED_BYTES,
)
from src.server.dependencies.principal import WorkspaceWriteUserId, computer_call
from src.server.services.org_catalog.delivery import catalog_delivery
from src.server.services.workspace_files import sandbox_if_running
from src.server.services.workspace_manager import WorkspaceManager
from src.server.services.workspace_selection import apply_workspace_selection
from src.server.utils.api import (
    CurrentUserId,
    OptionalUserId,
    handle_api_exceptions,
    require_workspace_owner,
)
from src.server.utils.uploads import read_capped

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/skills", tags=["Skills"])
workspace_router = APIRouter(prefix="/api/v1/workspaces", tags=["Skills"])

# The Agent Skills name charset; also keeps {name} path params away from any
# DB or filesystem use before validation.
_NAME_RE = re.compile(r"^[a-z0-9]+(-[a-z0-9]+)*$")


def _validate_name_param(name: str) -> None:
    if len(name) > 64 or not _NAME_RE.match(name):
        raise HTTPException(status_code=404, detail="Skill not found")


def _validated_patch_fields(body: SkillEnabledInput) -> set[str]:
    """400 on an empty PATCH; 422 on an explicit ``enabled: null`` (only
    ``command`` is nullable — null means "back to the name")."""
    fields = body.model_fields_set & {"enabled", "command"}
    if not fields:
        raise HTTPException(status_code=400, detail="Nothing to update")
    if "enabled" in fields and body.enabled is None:
        raise HTTPException(status_code=422, detail="enabled must be true or false")
    return fields


async def _require_owned_workspace(workspace_id: str, user_id: str) -> None:
    require_workspace_owner(await db_get_workspace(workspace_id), user_id=user_id)


@router.get("", response_model=SkillsResponse)
@handle_api_exceptions("list skills", logger)
async def get_skills(
    user_id: OptionalUserId,
    include_disabled: bool = Query(
        False,
        description="Include disabled entries (management view); the default "
        "enabled-only response feeds the slash-command menu.",
    ),
    workspace_id: Optional[str] = Query(
        None,
        description="Return the workspace-effective view (workspace rows "
        "shadow user rows, workspace disables apply). Requires auth and "
        "workspace ownership.",
    ),
    all_scopes: bool = Query(
        False,
        description="Return every scope at once (user tier plus every "
        "workspace's rows, unfiltered) for scope management. Requires auth; "
        "mutually exclusive with workspace_id.",
    ),
):
    """List skills: platform tier always, plus the caller's own tiers."""
    if all_scopes:
        if user_id is None:
            raise HTTPException(status_code=401, detail="Authentication required")
        if workspace_id is not None:
            raise HTTPException(
                status_code=400,
                detail="all_scopes and workspace_id are mutually exclusive",
            )
        return await assemble_all_scopes(user_id, include_disabled)
    if workspace_id is not None:
        if user_id is None:
            raise HTTPException(status_code=401, detail="Authentication required")
        await _require_owned_workspace(workspace_id, user_id)
    if user_id is None:
        # No attribution here: the bundle a skill came from is only meaningful
        # next to the switch that turns it off, and this view has no account.
        return {"skills": [platform_info(s) for s in await offered_platform_skills(None)]}
    return await assemble_skills(user_id, include_disabled, workspace_id)


@router.get("/limits", response_model=SkillLimitsResponse)
async def get_skill_limits() -> SkillLimitsResponse:
    """What one skill upload may hold on this server.

    Two size ceilings, because they weigh different bytes: the wire cap the
    zip as sent, the stored cap the skill as kept, re-zipped once hidden
    files and dependencies are set aside. Folding them into one refuses a zip
    whose set-aside files are all that put it over. The stored cap is
    deployment configuration: without object storage an archive is kept in
    its database row, where the smaller inline cap applies.
    """
    return SkillLimitsResponse(
        max_upload_bytes=MAX_SKILL_ARCHIVE_BYTES,
        max_stored_bytes=(
            None
            if skill_archive_storage.is_configured()
            else MAX_SKILL_INLINE_BLOB_BYTES
        ),
        max_files=MAX_SKILL_FILES,
        max_file_bytes=MAX_SKILL_SINGLE_FILE_BYTES,
        max_unpacked_bytes=MAX_SKILL_UNCOMPRESSED_BYTES,
        max_skill_md_bytes=MAX_SKILL_MD_BYTES,
    )


async def _upload_skill_archive(
    user_id: str, file: UploadFile, *, workspace_id: str | None = None
) -> SkillInfo:
    """Shared upload pipeline for both scopes."""
    try:
        raw = await read_capped(file, MAX_SKILL_ARCHIVE_BYTES)
    except HTTPException as e:
        if e.status_code != 413:
            raise
        raise refused(
            413,
            "upload_too_large",
            str(e.detail),
            size=file.size,
            max=MAX_SKILL_ARCHIVE_BYTES,
        ) from e
    names = await _catalog_names(user_id)
    return own_row_info(
        await store_skill_archive(user_id, raw, workspace_id=workspace_id), names
    )


def _refuse_bundle_off(bundles: BundleState, name: str) -> None:
    if bundles.of(name)[1] is False:
        raise HTTPException(status_code=409, detail=_BUNDLE_DISABLED)


async def _catalog_names(user_id: str) -> frozenset[str]:
    """The organization's skill names that mark a row of the user's own as
    shadowed in the answer. Read ahead of a write, so a failed read cannot
    answer 500 for a change that committed."""
    return (await catalog_delivery(user_id)).names


@router.post("", response_model=SkillInfo, status_code=201)
@handle_api_exceptions("upload skill", logger, conflict_on_value_error=True)
async def upload_skill(
    user_id: CurrentUserId,
    file: UploadFile = File(...),
):
    """Upload a user-tier skill zip (SKILL.md at the root or in a single
    top-level dir); visible in every workspace."""
    return await _upload_skill_archive(user_id, file)


@router.patch("/{name}", response_model=SkillInfo)
@handle_api_exceptions("update skill", logger)
async def patch_skill(
    name: str,
    body: SkillEnabledInput,
    user_id: CurrentUserId,
):
    """Enable/disable and/or re-alias a skill; dispatches on tier by name.

    A user-skill name updates its row; a builtin name writes the per-user
    disable or command override in preferences. Builtin changes take effect
    on the next agent build and the next sandbox sync.
    """
    _validate_name_param(name)
    fields = _validated_patch_fields(body)

    # One read ahead of either write, so a failed read cannot answer 500 for
    # a change that committed.
    catalog = await catalog_delivery(user_id)
    info: SkillInfo | None = None
    if "command" in fields:
        info = await apply_user_command_edit(user_id, name, body.command, catalog)
    if "enabled" not in fields:
        return info

    row = await set_user_skill_enabled(user_id, name, body.enabled)
    if row is not None:
        return own_row_info(row, catalog.names)

    skill = builtin_skill(name)
    if skill is None:
        raise HTTPException(status_code=404, detail="Skill not found")
    disabled = await set_builtin_skill_disabled(user_id, name, disabled=not body.enabled)
    # A rename an organization's skill holds gives way, as in the listings.
    overrides = free_overrides(await get_skill_command_overrides(user_id), catalog.names)
    return builtin_info(skill, enabled=name not in disabled, overrides=overrides)


@router.patch("/{name}/workspaces", status_code=204)
@handle_api_exceptions("choose workspaces for skill", logger)
async def set_skill_workspaces(
    name: str, body: WorkspaceSelectionInput, user_id: CurrentUserId
) -> None:
    """Choose the workspaces this skill is on in, new ones included.

    For any skill every workspace gets: platform, the user's own or the
    organization's. A workspace's own copy of the name is another skill, and
    keeps its switch.
    """
    _validate_name_param(name)
    row_id = None
    # An organization's skill takes its name from the user's own.
    if name not in await _catalog_names(user_id):
        row = await get_user_skill(user_id, name)
        if row is not None:
            off = not row["enabled"]
            row_id = row["user_skill_id"]
            if body.switches_on and row["plugin_enabled"] is False:
                raise HTTPException(status_code=409, detail=_BUNDLE_DISABLED)
        elif builtin_skill(name) is not None:
            off = body.switches_on and name in await get_disabled_builtin_skills(user_id)
        else:
            raise HTTPException(status_code=404, detail="Skill not found")
        if off and body.switches_on:
            raise HTTPException(status_code=409, detail=_USER_LEVEL_DISABLED)
        if row is None and body.switches_on:
            _refuse_bundle_off(await bundle_state(user_id), name)
    await apply_workspace_selection(
        user_id, "skill", name, body, missing="Skill not found", row_id=row_id
    )


@router.post("/{name}/move", response_model=SkillInfo)
@handle_api_exceptions("move skill", logger)
async def move_skill(name: str, body: SkillMoveInput, user_id: CurrentUserId):
    """Re-scope a skill: user tier (every workspace) ↔ one workspace.

    The row moves in place, carrying its archive and enabled flag. Plugin
    provenance does not travel: a plugin-owned row cannot move into a
    workspace at all (409 — the plugin manages it at the account level), and
    one moving back up is detached. 409 too when the destination scope
    already has the name, since shadowing is created by uploading a workspace
    copy, never implicitly by a move. Platform skills have no row and cannot
    move.
    """
    _validate_name_param(name)
    if body.from_workspace_id == body.to_workspace_id:
        raise HTTPException(
            status_code=400, detail="The skill is already in that scope"
        )
    for ws in (body.from_workspace_id, body.to_workspace_id):
        if ws is not None:
            await _require_owned_workspace(ws, user_id)
    catalog = await catalog_delivery(user_id)
    try:
        row = await move_user_skill(
            user_id,
            name,
            from_workspace_id=body.from_workspace_id,
            to_workspace_id=body.to_workspace_id,
            name_is_orgs=catalog.may_hold(name),
        )
    except ValueError as e:
        raise HTTPException(status_code=409, detail=str(e))
    if row is None:
        raise HTTPException(status_code=404, detail="Skill not found")
    for ws in (body.from_workspace_id, body.to_workspace_id):
        if ws is not None:
            WorkspaceManager.schedule_skill_reconcile(ws, user_id, source="ws_move")
    return own_row_info(row, catalog.names)


async def _refuse_plugin_owned(user_id: str, name: str) -> None:
    owned = await get_user_skill(user_id, name)
    if owned is not None and owned["plugin_id"]:
        raise refused(
            409,
            "skill_plugin_owned",
            "This skill came with a plugin and goes with it: uninstall the "
            "plugin, or switch the skill off",
            plugin=owned["plugin_name"],
        )


@router.delete("/{name}", status_code=204)
@handle_api_exceptions("delete skill", logger)
async def delete_skill(name: str, user_id: CurrentUserId):
    """Delete a user skill. Builtins can be disabled, not deleted, and a
    plugin's skill goes with its plugin."""
    _validate_name_param(name)
    if name in reserved_skill_names():
        raise HTTPException(
            status_code=409,
            detail="Built-in skills can be disabled, not deleted",
        )
    await _refuse_plugin_owned(user_id, name)
    row = await delete_user_skill(
        user_id, name, hand_made=True,
        name_is_orgs=(await catalog_delivery(user_id)).may_hold(name),
    )
    if row is None:
        # A plugin may have taken the name since it was read.
        await _refuse_plugin_owned(user_id, name)
        raise HTTPException(status_code=404, detail="Skill not found")
    await drop_archive_if_unused(user_id, row.get("archive_key"))
    return Response(status_code=204)


@router.get("/{name}/content", response_model=SkillContentResponse)
@handle_api_exceptions("read skill content", logger)
async def get_skill_content(
    name: str,
    user_id: CurrentUserId,
    workspace_id: Optional[str] = Query(
        None, description="Prefer this workspace's row over the user tier."
    ),
    path: str = Query(
        "SKILL.md",
        max_length=512,
        description="A file in the skill's folder, as listed in ``files``.",
    ),
    origin: Optional[Literal["org"]] = Query(
        None,
        description="``org`` reads the organization's skill of that name that "
        "reaches the caller, not their own.",
    ),
):
    """One file of a skill, SKILL.md by default, with the list of every file
    in its folder."""
    _validate_name_param(name)
    if origin == "org":
        folder = await _catalog_folder(user_id, name)
    else:
        folder = await _skill_folder(user_id, name, workspace_id)
    response = await asyncio.to_thread(skill_content_response, folder, name, path)
    if response is None:
        raise HTTPException(status_code=404, detail="File not found")
    return response


async def _catalog_folder(user_id: str, name: str) -> SkillFolder:
    """The organization's skill of that name, the version the caller's agent
    gets."""
    row = (await catalog_delivery(user_id)).get(name)
    if row is None:
        raise HTTPException(status_code=404, detail="Skill not found")
    return ZipFolder(await fetch_skill_archive(user_id, row), name)


async def _skill_folder(
    user_id: str, name: str, workspace_id: str | None
) -> SkillFolder:
    """The folder a skill's page reads. Most specific tier first (workspace →
    user → platform; reserved names keep the platform tier collision-free, so
    the tier walk is belt-and-braces)."""
    row = None
    if workspace_id is not None:
        await _require_owned_workspace(workspace_id, user_id)
        row = await get_user_skill(user_id, name, workspace_id=workspace_id)
    if row is None:
        row = await get_user_skill(user_id, name)
    if row is not None:
        folder = ZipFolder(await fetch_skill_archive(user_id, row), name)
        if "SKILL.md" not in folder.files:
            logger.error(
                "stored skill archive unreadable (user=%s name=%s)", user_id, name
            )
            raise HTTPException(
                status_code=502, detail="Stored skill archive is unreadable"
            )
        return folder

    # Platform tier: resolve through the effective registry so a hidden skill,
    # or one the account has disabled, is not readable here. Deliberately the
    # account tier only, matching the row branch above: this reads a skill's
    # source for management, and a workspace deny-list scopes where a skill
    # runs, not whether its owner may look at it.
    # One withheld from the reader answers as a name that is no skill.
    registry = build_effective_skill_registry(
        disabled_skills=await get_disabled_builtin_skills(user_id),
        withheld=computer_withheld_skills(await skill_audience(user_id)),
    )
    skill = registry.get(name)
    # The configured drop-in root, not the field default: an operator who
    # overrode a shipped skill has to see their own copy here, or the page
    # shows one set of instructions while the agent runs another.
    root = (
        resolve_skill_dir(
            name, [str(d) for d in configured_skill_dirs()], registry=registry
        )
        if skill is not None and not skill.hidden
        else None
    )
    folder = await asyncio.to_thread(DiskFolder, root) if root is not None else None
    if folder is None or "SKILL.md" not in folder.files:
        raise HTTPException(status_code=404, detail="Skill not found")
    return folder


# ---------------------------------------------------------------------------
# Workspace tier
# ---------------------------------------------------------------------------

_USER_LEVEL_DISABLED = (
    "This skill is disabled at the user level; enable it in Plugins first"
)
_BUNDLE_DISABLED = (
    "This skill's plugin is switched off; enable the plugin in Plugins first"
)
_INHERITED_DELETE = (
    "This skill is inherited from your Plugins. Delete it there, or "
    "disable it for this workspace."
)


# The workspace-effective *listing* is `GET /api/v1/skills?workspace_id=` —
# one merged view across all three tiers, so it belongs on the merged endpoint.
# The routes below own what is genuinely workspace-scoped: this workspace's own
# rows, and its disables of inherited ones.


@workspace_router.post(
    "/{workspace_id}/skills", response_model=SkillInfo, status_code=201
)
@handle_api_exceptions("upload workspace skill", logger, conflict_on_value_error=True)
async def upload_workspace_skill(
    workspace_id: str,
    user_id: CurrentUserId,
    file: UploadFile = File(...),
):
    """Upload a skill zip scoped to this workspace; it shadows a same-named
    user-tier skill here. Platform names stay reserved in both scopes."""
    await _require_owned_workspace(workspace_id, user_id)
    info = await _upload_skill_archive(user_id, file, workspace_id=workspace_id)
    WorkspaceManager.schedule_skill_reconcile(workspace_id, user_id, source="ws_upload")
    return info


@router.post("/{name}/save", response_model=SkillSaveResult)
@handle_api_exceptions("save workspace skill", logger)
async def save_workspace_skill_folder(
    name: str,
    request: Request,
    user_id: WorkspaceWriteUserId,
    workspace_id: Optional[str] = Query(None),
):
    """Save the skill folder ``name`` as it stands on a workspace's computer,
    and answer with what came of it.

    For whoever wrote the folder there, the agent included: the save a turn's
    end makes anyway, made now, with a refusal in the answer rather than in
    the folder's ledger. With no ``workspace_id`` it is the workspace the
    calling command ran in. A refusal of the folder is a 200 that says why;
    only a request that names nothing saveable is an error.
    """
    if workspace_id is None:
        workspace_id = await _workspace_a_command_ran_in(request, user_id)
    if (err := name_refusal(name)) is not None:
        raise HTTPException(status_code=422, detail=f"Not a skill name: {err}")
    await _require_owned_workspace(workspace_id, user_id)
    # A save reads the folder off the computer, and is not a reason to start
    # one: what a stopped computer holds is saved when it starts.
    sandbox = await sandbox_if_running(workspace_id, user_id)
    if sandbox is None:
        raise HTTPException(
            status_code=409,
            detail="The workspace's computer is not running; its skills are saved when it starts",
        )
    result = await WorkspaceManager.get_instance().save_skill(
        workspace_id, user_id, sandbox, name
    )
    return SkillSaveResult(
        name=name, saved=result.saved, changed=result.changed, reason=result.reason
    )


async def _workspace_a_command_ran_in(request: Request, user_id: str) -> str:
    """The workspace whose folder the calling command ran in.

    A command files the workspace its turn works for, which for a Home turn
    is Home wherever it runs, and it runs in Home's stand-in on any computer
    but Home's own.
    """
    call = computer_call(request.scope)
    if call is None or not call.workspace_id:
        raise HTTPException(
            status_code=400,
            detail="Name the workspace: this command did not run inside one",
        )
    if is_home_id(user_id, call.workspace_id):
        home = await get_computer_for_workspace(call.workspace_id)
        if home is None or str(home["computer_id"]) != call.principal.computer_id:
            return get_home_stand_in_id(user_id)
    return call.workspace_id


def _schedule_disable_reconcile(workspace_id: str, user_id: str) -> None:
    """Converge the workspace's link view after a disable of an inherited skill.

    The shared skill directory keeps the skill for the siblings, so the only
    place this workspace's disable takes effect on disk is the link pass. The
    delivery view no longer moves for it either, so nothing else on the next
    turn would prune the link before the post-turn pass.
    """
    WorkspaceManager.schedule_skill_reconcile(
        workspace_id, user_id, source="ws_disable"
    )


@workspace_router.patch("/{workspace_id}/skills/{name}", response_model=SkillInfo)
@handle_api_exceptions("update workspace skill", logger)
async def patch_workspace_skill(
    workspace_id: str,
    name: str,
    body: SkillEnabledInput,
    user_id: CurrentUserId,
):
    """Enable/disable or re-alias a skill within one workspace.

    A workspace row updates its own flags; an inherited name (platform or
    user tier) can only be workspace-disabled here, never renamed. A
    user-level disable is not workspace-reversible — mirrors the MCP
    builtin-disable asymmetry.
    """
    _validate_name_param(name)
    await _require_owned_workspace(workspace_id, user_id)
    fields = _validated_patch_fields(body)

    # One read ahead of either write, as in ``patch_skill``.
    catalog = await catalog_delivery(user_id)
    info: SkillInfo | None = None
    if "command" in fields:
        info = await apply_workspace_command_edit(
            user_id, workspace_id, name, body.command, catalog
        )
    if "enabled" not in fields:
        return info

    # An organization's skill takes its name from any row of the user's own,
    # so the switch is the workspace's disable of the name.
    catalog_row = catalog.get(name)
    if catalog_row is not None:
        await set_workspace_skill_disable(workspace_id, name, not body.enabled)
        _schedule_disable_reconcile(workspace_id, user_id)
        info = catalog_info(catalog_row)
        if not body.enabled:
            info.enabled = False
            info.disabled_scope = "workspace"
        return info

    row = await set_user_skill_enabled(
        user_id, name, body.enabled, workspace_id=workspace_id
    )
    if row is not None:
        # A workspace row's dir is the reconciler's alone to write or remove —
        # the prune path preserves linked names on purpose — so without this a
        # skill the user just disabled keeps its SKILL.md on disk and stays
        # readable for the whole of the next turn. Same call the upload and
        # delete paths make, and best-effort in the same way.
        WorkspaceManager.schedule_skill_reconcile(
            workspace_id, user_id, source="ws_toggle"
        )
        # No catalog skill takes this name (that answered above), but one may
        # hold the row's alias, which then gives way as in the listings.
        return user_row_info(row, held=catalog.names)

    user_row = await get_user_skill(user_id, name)
    if user_row is not None:
        if not user_row["enabled"] and body.enabled:
            raise HTTPException(status_code=409, detail=_USER_LEVEL_DISABLED)
        await set_workspace_skill_disable(workspace_id, name, not body.enabled)
        _schedule_disable_reconcile(workspace_id, user_id)
        info = user_row_info(
            user_row, editable=False, deletable=False, held=catalog.names
        )
        if not user_row["enabled"]:
            info.disabled_scope = "user"
        elif not body.enabled:
            info.enabled = False
            info.disabled_scope = "workspace"
        return info

    skill = builtin_skill(name)
    if skill is None:
        raise HTTPException(status_code=404, detail="Skill not found")
    user_disabled = name in await get_disabled_builtin_skills(user_id)
    if user_disabled and body.enabled:
        raise HTTPException(status_code=409, detail=_USER_LEVEL_DISABLED)
    # A switched-off bundle subtracts its skills by name at materialize time,
    # into the same set the per-skill disable writes to, but it never lands in
    # that set here. Without this the toggle answers 200 and the skill stays
    # gone, which is the one outcome worse than refusing: the same asymmetry a
    # user-level disable already has, so it answers the same way.
    if body.enabled:
        _refuse_bundle_off(await bundle_state(user_id), name)
    await set_workspace_skill_disable(workspace_id, name, not body.enabled)
    _schedule_disable_reconcile(workspace_id, user_id)
    overrides = free_overrides(await get_skill_command_overrides(user_id), catalog.names)
    return builtin_info(
        skill,
        enabled=body.enabled,
        overrides=overrides,
        disabled_scope=None if body.enabled else "workspace",
    )


@workspace_router.delete("/{workspace_id}/skills/{name}", status_code=204)
@handle_api_exceptions("delete workspace skill", logger)
async def delete_workspace_skill(
    workspace_id: str, name: str, user_id: CurrentUserId
):
    """Delete a workspace-scoped skill. Inherited skills (platform or user
    tier) can only be disabled for the workspace, not deleted through it."""
    _validate_name_param(name)
    await _require_owned_workspace(workspace_id, user_id)
    row = await delete_user_skill(user_id, name, workspace_id=workspace_id)
    if row is None:
        if name in reserved_skill_names():
            raise HTTPException(
                status_code=409,
                detail="Built-in skills can be disabled, not deleted",
            )
        if await get_user_skill(user_id, name) is not None:
            raise HTTPException(status_code=409, detail=_INHERITED_DELETE)
        raise HTTPException(status_code=404, detail="Skill not found")
    await drop_archive_if_unused(user_id, row.get("archive_key"))
    WorkspaceManager.schedule_skill_reconcile(workspace_id, user_id, source="ws_delete")
    return Response(status_code=204)
