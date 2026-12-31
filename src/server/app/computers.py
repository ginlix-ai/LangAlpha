"""Computer lifecycle routes shared with workspace aliases.

Aliases resolve workspace to computer and call these actions so transitions
cannot drift while both API paths remain live.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import Any, Dict, Optional

from fastapi import APIRouter, HTTPException, Query, Request, Response
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, ValidationError

from harness.core.sandbox.providers import provider_class
from harness.core.sandbox.providers.local import NoFreeRootFolder
from harness.core.sandbox.providers.ssh_errors import (
    SSHConnectError,
    SSHFolderMarked,
    connect_failure,
)
from harness.core.sandbox.runtime import SandboxGoneError, SandboxTransientError
from src.config.product import get_product
from src.server.models.computer_ssh import (
    ComputerSSHAutomaticStart,
    ComputerSSHInstallation,
    RuntimeDetails,
    RuntimePreview,
    RuntimeSelection,
    SystemDependencies,
)
from src.server.services.persistence.sync_result import BackupIncomplete
from src.server.services import account, browser_settings
from src.server.services.background_starts import schedule_start
from src.server.services.computer_usage.causes import computer_cause
from src.server.services.computer_usage.transitions import resolve_spec
from src.server.app.status_stream import (
    SSE_HEADERS,
    sse_status_event,
    status_event_stream,
)
from src.server.database.computer import (
    MAKE_PRIMARY_INTENT,
    REMOVAL_INTENT,
    RETURNS_STOPPED_KEY,
    computer_capacity_lock,
    get_computer,
    get_computers_for_user,
    get_home_computer,
    observed_layout_version,
    removal_held,
    rename_computer as db_rename_computer,
    set_computer_files_backup,
    returns_stopped,
)
from src.server.database.computer_kind_move import KIND_MOVE_KEY, MOVED_FROM_KEY
from src.server.database.computer_names import ComputerNameTaken, name_taken
from src.server.database.home_stand_in import read_stand_in, stand_in_needed
from src.server.database.workspace import (
    count_live_workspaces_by_computer,
    get_live_workspace_folders_for_computer,
)
from src.server.database.workspace_move import MoveRefused
from src.server.services.idle_policy import stays_offered
from src.server.services.platform_client import platform_gating_active
from src.server.dependencies.usage_limits import (
    assert_provider_allowed,
    assert_spec_allowed,
    enforce_computer_count,
    enforce_computer_limit,
    get_provider_allowances,
    tier_rank,
)
from src.server.database.user import get_user
from src.server.models.computer import (
    CLAIMABLE_FOR_START,
    ComputerActionResponse,
    ComputerAlwaysOnRequest,
    ComputerCreate,
    ComputerFilesBackupRequest,
    ComputerListResponse,
    ComputerMakePrimaryIntent,
    ComputerRemovalIntent,
    ComputerProviderOption,
    ComputerProvidersResponse,
    ComputerReconnectRequest,
    ComputerReinstallRequest,
    ComputerTierSpec,
    ComputerRemoveRequest,
    IdleStayMinutes,
    IdleStopProfiles,
    ComputerRemoveResponse,
    ComputerRenameRequest,
    ComputerRuntimeChoice,
    ComputerResponse,
    ComputerSessionResponse,
    ComputerSize,
    ComputerSizeRange,
    ComputerSpecRequest,
    ComputerStorageResponse,
    HomePlanSizeResponse,
)
from src.server.models.workspace_move import (
    MakePrimaryRequest,
    MakePrimaryResponse,
    WorkspaceMoveOut,
)
from src.server.services.computer_disk import (
    STORAGE_BREAKDOWN_MAX_AGE_SECONDS,
    disk_from_row,
    storage_breakdown,
)
from src.server.services import computer_allowance, computer_start
from src.server.services.computer_start_failure import start_failure_from_row
from src.server.services.computer_choices import custom_tier, kinds_open_to, open_kinds
from src.server.services.features import OWN_SIZES, user_feature_enabled_or
from src.server.contracts.computer_errors import (
    ComputerBusyError,
    ComputerRemovalRefused,
    ComputerRepairRefused,
    MachineBusyError,
    NeedsComputer,
    ProviderNotOffered,
    UnknownResourceTier,
)
from src.server.services.removal_moves import RemovalPlan
from src.server.services.runs.computer_stop import running_threads, stop_work_on_computer
from src.server.services.spec_change import (
    SIZED_BY_OWNER,
    SPEC_CHANGE_IN_PROGRESS,
    sized_by_owner,
    spec_change_from_row,
    spec_refusal,
)
from src.server.services.ssh_computers import (
    SSH_KIND,
    is_own_computer,
    SSHComputerLimit,
    SSHFolderTaken,
    SSHKeyMissing,
    SSHCreatePlan,
    SSHUnavailable,
    plan_create,
)
from src.server.services.ssh_runtime_settings import RuntimeSettingsConflict, save_runtime_choice
from src.server.services.ssh_tunnel_reach import tunnel_of
from src.server.services.system_dependencies import system_dependencies
from src.server.services.windows_start import is_windows
from src.server.services.own_machine_status import may_try_again
from src.server.services.ssh_computer_info import ssh_info, tunnels_for
from src.server.services.ssh_dial_budget import SSHDialBudgetExceeded
from src.server.services.ssh_tunnel_sweep import release_tunnel
from src.server.services.ssh_pairing import windows_helper
from src.server.services.ssh_tunnels import tunnels_enabled
from src.server.services.workspace_move import (
    claim_workspace_move,
    move_error_detail,
    move_from_row,
)
from src.server.ports.workspace_status_pubsub import (
    subscribe_to_computer_status,
)
from src.server.dependencies import cli_approval
from src.server.dependencies.principal import (
    ComputerAddPrincipal,
    ComputerWritePrincipal,
    ComputerEndUserId,
    ComputerRemovePrincipal,
    ComputerWriteUserId,
    ReadPrincipal,
    ReadUserId,
)
from src.server.utils.api import CurrentUserId
from src.server.utils.error_sanitization import sandbox_failure_http
from src.server.services.shared_workspaces.access import computer_access
from src.utils.refusals import refused

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/computers", tags=["Computers"])

# The server lays a hosted machine's folders again from the backup whenever it
# rebuilds one, so only a machine its owner brought may go without.
_FILES_BACKUP_REQUIRED = (
    "File backup can only be turned off on a computer you brought yourself."
)
# What a row's config holds for the server's own work, never told to its owner.
_OPERATORS_CONFIG = frozenset(
    {"runtime_upgrade", KIND_MOVE_KEY, MOVED_FROM_KEY, RETURNS_STOPPED_KEY}
)
_PRIMARY_IN_THE_APP = "Choosing your primary computer is done in the app."
_MOVE_IN_THE_APP = "Moving a computer's workspaces to remove it is done in the app."
_STOP_IN_THE_APP = "Stopping the work on a computer to remove it is done in the app."
_RENAME_IN_THE_APP = "Renaming a computer is done in the app."
_PRIMARY_BACKUP_REQUIRED = (
    "File backup stays on for your primary computer, since Home lives on it. "
    "Make another computer primary first."
)


@contextlib.asynccontextmanager
async def _computer_quota_decision(user_id: str, *, always: bool = False):
    """Serialize platform quota reads with the mutation that consumes the slot.

    ``always`` takes the lock without platform gating too, for a create whose
    own checks (a name, a folder) must hold until its insert.
    """
    if not (always or platform_gating_active()):
        yield
        return
    async with computer_capacity_lock(user_id):
        yield


class ComputerRuntimeUnavailable(RuntimeError):
    """Workspace aliases fall back when the runtime is absent; computer routes return 503."""


def _computer_manager() -> Any:
    """Defer provider-stack imports so read routes remain loadable without the runtime."""
    try:
        from src.server.services.computer_manager import ComputerManager
    except ImportError as e:
        raise ComputerRuntimeUnavailable(str(e)) from None
    return ComputerManager.get_instance()


def _sandbox_config() -> Any:
    """The deployment's sandbox settings, the same the manager builds computers from."""
    return _computer_manager().config.sandbox


@contextlib.asynccontextmanager
async def _computer_action_errors(action: str, computer_id: str, *, spec: bool = False):
    """Let sandbox failures reach the app-level handler that owns their wording.

    A refusal the client can act on is a 409 in the spec change's error shape,
    the same one an accepted change's outcome carries. ``spec`` also names the
    unsaved files of an incomplete backup; elsewhere that stays a 400 sentence.
    """
    try:
        yield
    except (HTTPException, NeedsComputer):
        raise
    except ComputerRuntimeUnavailable as e:
        logger.warning("Computer runtime unavailable for %s: %s", action, e)
        raise HTTPException(
            status_code=503, detail="Computer runtime is not available"
        ) from None
    except (SandboxGoneError, SandboxTransientError) as e:
        # An owner's machine that refused is a refusal however the failure
        # was wrapped on its way here, or one start path answers 503 and
        # another 422 for the same machine.
        if connect_failure(e) is not None:
            raise sandbox_failure_http(e) from None
        raise
    except MachineBusyError as e:
        raise HTTPException(
            status_code=409, detail=spec_refusal("turn_active", str(e))
        ) from None
    except ComputerBusyError as e:
        raise HTTPException(status_code=409, detail=spec_refusal("busy", str(e))) from None
    except ComputerNameTaken as e:
        # Names the holder, so a client words it in its own language.
        raise HTTPException(
            status_code=409,
            detail={
                "code": "name_taken",
                "message": str(e),
                "name": e.name,
                "computer_id": e.computer_id,
            },
        ) from None
    except ComputerRemovalRefused as e:
        logger.warning("Refused to %s computer %s: %s", action, computer_id, e.code)
        detail = {"code": e.code, "message": str(e)}
        if e.deleted:
            detail["workspaces_deleted"] = e.deleted
        raise HTTPException(status_code=409, detail=detail) from None
    except (ProviderNotOffered, UnknownResourceTier) as e:
        raise HTTPException(status_code=400, detail=str(e)) from None
    except NoFreeRootFolder as e:
        raise HTTPException(status_code=409, detail=str(e)) from None
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except BackupIncomplete as e:
        # The ids and causes are the operator's; the person asking gets files.
        logger.warning(f"Refused to {action}: {e}")
        if spec:
            raise HTTPException(
                status_code=409,
                detail=spec_refusal("backup_incomplete", e.user_message, e.unsaved),
            ) from None
        raise HTTPException(status_code=400, detail=e.user_message) from None
    except RuntimeError as e:
        if connect_failure(e) is not None:
            raise sandbox_failure_http(e) from None
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        logger.exception(f"Error {action} computer {computer_id}: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to {action} computer")


def require_computer_owner(computer: Optional[dict], *, user_id: str) -> None:
    if not computer:
        raise HTTPException(status_code=404, detail="Computer not found")
    if computer.get("user_id") != user_id:
        raise HTTPException(status_code=403, detail="Forbidden")


@contextlib.contextmanager
def move_refusals():
    """A move that cannot start answers in the shape its failure would be read in."""
    try:
        yield
    except MoveRefused as e:
        logger.warning("Refused a move: %s", e.code)
        status = 404 if e.code == "not_found" else 409
        detail = move_error_detail(e.code)
        if e.workspace_name:
            detail["workspace_name"] = e.workspace_name
        raise HTTPException(status_code=status, detail=detail) from None


# The refusals of a removal that work on the computer can be the cause of.
_HELD_BY_WORK = frozenset({"busy", "turn_active", "command_running"})


@contextlib.asynccontextmanager
async def _removal_errors(computer_id: str, user_id: str):
    """``_computer_action_errors``, with a refusal that work on the computer
    may have caused naming the threads it runs in (``running``), which is what
    a client offers to stop."""
    try:
        async with _computer_action_errors("remove", computer_id):
            yield
    except HTTPException as e:
        if isinstance(e.detail, dict) and e.detail.get("code") in _HELD_BY_WORK:
            try:
                running = await running_threads(computer_id, user_id)
            except Exception:
                logger.warning("Could not read the work on computer %s", computer_id, exc_info=True)
                running = []
            if running:
                e.detail["running"] = running
        raise


async def accept_workspace_move(
    user_id: str,
    workspace_id: str,
    computer_id: str,
    *,
    make_primary: bool = False,
    from_backup: bool = False,
) -> WorkspaceMoveOut:
    """Claim a move and run it after answering; its outcome is read back from the row.

    Keyed by the move: the claim already refuses a second one for the user,
    and a move whose runner dies is finished by the sweep, not rerun here.
    """
    try:
        manager = _computer_manager()
    except ComputerRuntimeUnavailable as e:
        logger.warning("Computer runtime unavailable for a move: %s", e)
        raise HTTPException(
            status_code=503, detail="Computer runtime is not available"
        ) from None
    with move_refusals():
        move = await claim_workspace_move(
            user_id=user_id,
            workspace_id=workspace_id,
            target_computer_id=computer_id,
            make_primary=make_primary,
            from_backup=from_backup,
        )
    schedule_start(
        f"workspace-move:{move['move_id']}", lambda: manager.run_accepted_move(move)
    )
    logger.info(
        "Accepted move %s of workspace %s to computer %s for user %s",
        move["move_id"],
        workspace_id,
        computer_id,
        user_id,
    )
    return move_from_row(move)  # type: ignore[return-value]


def _spec_in_progress() -> HTTPException:
    return HTTPException(
        status_code=409,
        detail=spec_refusal("spec_in_progress", SPEC_CHANGE_IN_PROGRESS),
    )


def computer_to_response(
    computer: Dict[str, Any],
    *,
    owner: bool = True,
    workspace_count: int = 0,
    tunnels: Optional[Dict[str, Dict[str, Any]]] = None,
    stand_in_host: Optional[str] = None,
) -> ComputerResponse:
    """Withhold provider_ref and config from non-owners (a shared workspace's
    members): the ref addresses a real billed machine, and config is the
    owner's settings and intents."""
    return ComputerResponse(
        computer_id=str(computer["computer_id"]),
        user_id=computer["user_id"],
        kind=computer["kind"],
        name=computer.get("name") or "",
        status=computer["status"],
        resource_tier=computer.get("resource_tier") or "standard",
        spec=_spec_of(computer),
        is_always_on=bool(computer.get("is_always_on")),
        files_backup=computer.get("files_backup", True) is not False,
        is_primary=bool(computer.get("is_primary")),
        root_dir=computer.get("root_dir") or "",
        workspace_count=workspace_count,
        stands_in_for_home=str(computer["computer_id"]) == stand_in_host,
        layout_version=observed_layout_version(computer),
        provider_ref=computer.get("provider_ref") if owner else None,
        created_at=computer["created_at"],
        updated_at=computer["updated_at"],
        last_activity_at=computer.get("last_activity_at"),
        stopped_at=computer.get("stopped_at"),
        config=({k: v for k, v in computer["config"].items() if k not in _OPERATORS_CONFIG}
                if owner and computer.get("config") is not None else None),
        disk=disk_from_row(computer),
        spec_change=spec_change_from_row(computer),
        ssh=ssh_info(computer, tunnels),
        make_primary=_intent(computer, MAKE_PRIMARY_INTENT, ComputerMakePrimaryIntent),
        removal=_intent(computer, REMOVAL_INTENT, ComputerRemovalIntent),
        start_failure=start_failure_from_row(computer),
        browser=browser_settings.shown(computer),
    )


def _spec_of(computer: Dict[str, Any]) -> Optional[ComputerSize]:
    """The size of a computer the deployment builds, in numbers."""
    if not provider_class(computer["kind"]).recreatable:
        return None
    cpu, memory, disk = resolve_spec(computer)
    if cpu is None or memory is None or disk is None:
        return None
    return ComputerSize(cpu=int(cpu), memory_gib=int(memory), disk_gib=int(disk))


def _intent(computer: Dict[str, Any], key: str, model: type[BaseModel]) -> Any:
    """An intent the row's config keeps (``database.computer``), as its model."""
    value = (computer.get("config") or {}).get(key)
    try:
        return model.model_validate(value) if value else None
    except ValidationError:
        logger.warning("Computer %s has an unreadable %s", computer.get("computer_id"), key)
        return None


async def owned_computer(computer_id: str, user_id: str) -> Dict[str, Any]:
    """The user's own computer *computer_id*, as the routes only its owner
    may use take it: 404 when there is none, 403 when it is another's."""
    computer = await get_computer(computer_id)
    require_computer_owner(computer, user_id=user_id)
    return computer  # type: ignore[return-value]


async def _reached_computer(
    computer_id: str, user_id: str, *, manage: bool = False
) -> Dict[str, Any]:
    """:func:`owned_computer`, or a shared workspace's computer for one of
    its members (a manager for ``manage``)."""
    computer = await get_computer(computer_id)
    await computer_access(computer, user_id, manage=manage)
    return computer  # type: ignore[return-value]


OWN_MACHINE = "own_machine"


def _refuse_own_machine(computer: Dict[str, Any], done: str) -> None:
    """A machine of the user's own is not started or stopped by asking.

    Its status is its connection's: it runs while it is connected, or while
    the server reaches it, and stops when it goes away, and work on it brings
    it back as work on a stopped cloud computer starts it.
    """
    if is_own_computer(computer):
        raise HTTPException(
            status_code=409,
            detail={
                "code": OWN_MACHINE,
                "message": (
                    f"Your own machine can't be {done} here. It runs while it "
                    "is on and connected, and stops when it goes away."
                ),
            },
        )


def schedule_computer_start(computer_id: str) -> asyncio.Task:
    return computer_start.schedule(_computer_manager(), computer_id)


async def _schedule_claimed_start(computer_id: str) -> str:
    manager = _computer_manager()
    try:
        return await computer_start.schedule_claimed(manager, computer_id)
    except HTTPException:
        raise
    except Exception as exc:
        raise sandbox_failure_http(exc) from None


@router.post("", response_model=ComputerResponse, status_code=201)
async def create_computer(
    request: ComputerCreate,
    principal: ComputerAddPrincipal,
):
    """Create a computer and prepare its sandbox in the background.

    Building a sandbox takes long enough that whoever first used the computer
    would wait through it, so it starts now and the client watches its events.
    Preparing holds a running slot from the insert, so the limit is asked here.
    A ``name`` another of the user's live computers has, compared trimmed and
    case-folded, is a 409 ``name_taken``; an unnamed one is numbered past them.
    ``make_primary`` is the app's alone, as Make primary is (403 otherwise).
    """
    x_user_id = principal.user_id
    if request.make_primary and not principal.unlimited:
        raise HTTPException(status_code=403, detail=_PRIMARY_IN_THE_APP)
    async with _computer_action_errors("create", "new"):
        sandbox = _sandbox_config()
        kind = request.kind or sandbox.provider
        if kind not in await kinds_open_to(x_user_id, sandbox):
            # The manager refuses it too, but an ssh create dials the machine
            # it names first, which only a kind on offer may cause.
            raise ProviderNotOffered("Provider not offered")
        settings = sandbox.settings_for(kind)
        tier = (
            await custom_tier(x_user_id, settings, request.spec)
            if request.spec
            else request.resource_tier
        )
        if not settings.offers(tier):
            # Ahead of the plan gate, which would offer an upgrade for a size
            # this provider never builds (xlarge on Daytona).
            raise UnknownResourceTier(f"This provider does not offer the {tier!r} spec")
        if not sandbox.needs_grant(kind):
            await assert_provider_allowed(x_user_id, kind, default_kind=sandbox.provider)
        plan: Optional[SSHCreatePlan] = None
        if request.ssh is not None:
            if request.name and (taken := await name_taken(x_user_id, request.name)):
                # Ahead of the probe, which dials the machine, and asked again
                # under the lock below, ahead of a take-over.
                raise taken
            with _ssh_create_refusals():
                plan = await plan_create(
                    x_user_id, request.ssh, settings=sandbox.settings_for(SSH_KIND)
                )
        if not request.files_backup and provider_class(kind).recreatable:
            raise HTTPException(
                status_code=422,
                detail=_FILES_BACKUP_REQUIRED,
            )
        # A size the owner picked here is never changed for the plan, even as
        # Home; one left to the default (a CLI add with no tier) takes the
        # plan's size at its first build if it becomes Home.
        sized_here = (
            {"config": {SIZED_BY_OWNER: True}}
            if request.spec is not None or "resource_tier" in request.model_fields_set
            else {}
        )
        held_to_totals = provider_class(kind).metered and bool(
            await computer_allowance.applies(x_user_id)
        )
        # Every create and rename holds this lock, so a name still free under
        # it is free at the insert, after a take-over that cannot be undone.
        async with _computer_quota_decision(x_user_id, always=True):
            if plan is not None:
                if request.name and (taken := await name_taken(x_user_id, request.name)):
                    raise taken
                with _ssh_create_refusals():
                    await plan.recheck(x_user_id)
            if provider_class(kind).metered:
                size = settings.size_of(tier)
                if not await computer_allowance.admit(
                    x_user_id, _computer_manager().settings_of, size,
                    held_to_totals=held_to_totals,
                ):
                    computer_allowance.refuse_outsized(settings, size)
                    # The cap first: a user at it who asked for a size their plan
                    # refuses would step down only to be refused again.
                    await enforce_computer_count(x_user_id)
                    await assert_spec_allowed(x_user_id, settings.plan_tier(tier))
                    await enforce_computer_limit(x_user_id)
            create_kwargs = plan.create_kwargs() if plan is not None else sized_here
            if request.make_primary:
                # Kept on the row until its first start completes, which
                # applies it (ComputerManager.apply_make_primary_intent).
                create_kwargs["config"] = {
                    **(create_kwargs.get("config") or {}),
                    MAKE_PRIMARY_INTENT: {"state": "pending"},
                }
            computer = await _computer_manager().create_computer_for_user(
                x_user_id,
                kind=kind,
                name=request.name,
                resource_tier=tier,
                # The insert squashes this to FALSE when a live primary already
                # exists, so it reads as "primary if they have none". Without it a
                # user's first, named machine is not primary and their first project
                # mints a second one. A machine of the user's own is taken too,
                # so one who works only on it gets no cloud computer; the insert
                # declines it for a machine whose files are not backed up.
                is_primary=True,
                prepare=True,
                files_backup=request.files_backup,
                **create_kwargs,
            )
        computer_id = str(computer["computer_id"])
        with computer_cause("create"):
            status = await _schedule_claimed_start(computer_id)
        logger.info(
            "Created computer %s for user %s, preparing it (%s)",
            computer_id, x_user_id, status,
        )
        return computer_to_response(
            {**computer, "status": status},
            tunnels=await tunnels_for(x_user_id, [computer]),
        )


@contextlib.contextmanager
def _ssh_create_refusals():
    """An ssh create refused before its row exists, in a sentence the client shows as is.

    A machine that did not answer is a 422 too, unlike a start's 503: there is
    no computer yet to try again, only the dialog that named the machine.
    """
    try:
        yield
    except SSHComputerLimit as e:
        raise HTTPException(status_code=409, detail=e.detail()) from None
    except (SSHKeyMissing, SSHFolderTaken) as e:
        raise HTTPException(status_code=409, detail=str(e)) from None
    except SSHDialBudgetExceeded as e:
        raise HTTPException(
            status_code=429,
            detail=str(e),
            headers={"Retry-After": str(e.retry_after)},
        ) from None
    except SSHFolderMarked as e:
        raise HTTPException(status_code=409, detail=e.detail()) from None
    except SSHConnectError as e:
        raise HTTPException(status_code=422, detail=str(e)) from None
    except SSHUnavailable as e:
        raise HTTPException(status_code=503, detail=str(e)) from None


@router.get("", response_model=ComputerListResponse)
async def list_computers(principal: ReadPrincipal):
    x_user_id = principal.user_id
    rows = await get_computers_for_user(x_user_id)
    # One query for the whole list: stopping a machine takes every project on it
    # down, so the count is what the card needs to say so before asking.
    counts = await count_live_workspaces_by_computer(
        [str(row["computer_id"]) for row in rows]
    )
    tunnels = await tunnels_for(x_user_id, rows)
    stand_in_host = await _stand_in_host(x_user_id)
    return ComputerListResponse(
        computers=[
            computer_to_response(
                row,
                workspace_count=counts.get(str(row["computer_id"]), 0),
                tunnels=tunnels,
                stand_in_host=stand_in_host,
            )
            for row in rows
        ],
        total=len(rows),
    )


# Registered ahead of /{computer_id}, which would otherwise read "providers" as an id.
@router.get("/providers", response_model=ComputerProvidersResponse)
async def list_computer_providers(x_user_id: ReadUserId):
    """The providers a new computer may be created on, and which the caller may pick."""
    try:
        sandbox = _sandbox_config()
    except ComputerRuntimeUnavailable as e:
        logger.warning("Computer runtime unavailable for providers: %s", e)
        raise HTTPException(
            status_code=503, detail="Computer runtime is not available"
        ) from None
    own_sizes = await user_feature_enabled_or(x_user_id, OWN_SIZES, on_error=False)
    kinds = open_kinds(sandbox, granted=own_sizes)
    by_plan = tuple(kind for kind in kinds if not sandbox.needs_grant(kind))
    allowed = await get_provider_allowances(x_user_id, by_plan, default_kind=sandbox.provider)
    stays = stays_offered(sandbox)
    return ComputerProvidersResponse(
        providers=[
            ComputerProviderOption(
                kind=kind,
                is_default=kind == sandbox.provider,
                # What a grant opens, no plan closes.
                allowed=allowed.get(kind, True),
                tiers=_tier_specs(sandbox, kind),
                sizes=_size_range(sandbox, kind) if own_sizes else None,
                default_name=provider_class(kind).default_computer_name,
                keeps_disk_on_resize=provider_class(kind).copies_disk,
            )
            for kind in kinds
        ],
        tunnels=tunnels_enabled(),
        windows=windows_helper.available(),
        idle_stop=stays and IdleStopProfiles(
            **{
                name: IdleStayMinutes(**{use: s // 60 for use, s in profile})
                for name, profile in stays.items()
            }
        ),
    )


@router.get("/home/plan-size", response_model=HomePlanSizeResponse)
async def get_home_plan_size(x_user_id: ReadUserId):
    """Home's size beside the one the plan gives it, for a plan page that says
    what an upgrade does to Home before checkout. Home takes the plan's size
    only at its first build, unless its owner chose one (``follows_plan``);
    built at the size it was given, a bigger one the plan grants is its
    owner's to take (``can_resize``). Without a platform there is no plan to read."""
    async with _computer_action_errors("read the plan size of", "home"):
        manager = _computer_manager()
        computer = await get_home_computer(x_user_id)
        gating = platform_gating_active()
        if computer is None:
            # A user who chose to work on their own machine gets no cloud Home.
            cloud = provider_class(manager.config.sandbox.provider).recreatable and (
                (await get_user(x_user_id) or {}).get("computer_choice") != "own_machine"
            )
            built = owner_sized = primary = False
            held = None
        else:
            cloud = provider_class(computer["kind"]).recreatable
            built = bool(computer.get("provider_ref"))
            owner_sized = sized_by_owner(computer)
            primary = bool(computer.get("is_primary"))
            held = computer.get("resource_tier") or "standard"
        planned = await manager.plan_tier(x_user_id, computer) if cloud and gating else None
        follows_plan = gating and cloud and not built and not owner_sized
        # The resize the app offers opens Home's primary, so only a cloud one
        # built already counts.
        can_resize = (
            cloud
            and built
            and primary
            and not owner_sized
            and (tier_rank(planned) or 0) > (tier_rank(held) or 0)
        )
        largest_tier = manager.largest_tier(computer if cloud else None)
    return HomePlanSizeResponse(
        computer_id=str(computer["computer_id"]) if computer else None,
        resource_tier=held,
        plan_tier=planned or manager.named_tier(computer) or "standard",
        largest_tier=largest_tier,
        follows_plan=follows_plan,
        can_resize=can_resize,
    )


def _size_range(sandbox: Any, kind: str) -> Optional[ComputerSizeRange]:
    """The values ``kind`` lets a user size a computer with; None for presets only."""
    if not provider_class(kind).recreatable:
        return None
    custom = sandbox.settings_for(kind).custom_sizes
    if custom is None:
        return None
    return ComputerSizeRange(
        cpu=custom.cpu, memory_gib=custom.memory, disk_gib=custom.disk
    )


def _tier_specs(sandbox: Any, kind: str) -> list[ComputerTierSpec]:
    """The sizes ``kind`` offers, from the settings its sandboxes are built from.

    Empty for a machine its owner sizes, whose one tier is a placeholder.
    """
    if not provider_class(kind).recreatable:
        return []
    tiers = sandbox.settings_for(kind).resource_tiers
    return [
        ComputerTierSpec(
            tier=name, cpu=preset.cpu, memory_gib=preset.memory, disk_gib=preset.disk
        )
        for name, preset in sorted(
            tiers.items(), key=lambda item: (item[1].cpu, item[1].memory, item[1].disk)
        )
    ]


async def _stand_in_host(user_id: str) -> Optional[str]:
    """The computer kept for Home's stand-in (``stand_in_needed``), which its
    card says, as a retirement would keep it."""
    stand_in = await read_stand_in(user_id)
    if stand_in is None or not await stand_in_needed(user_id):
        return None
    return str(stand_in.computer["computer_id"])


async def _counted_response(
    computer: Dict[str, Any], *, owner: bool = True
) -> ComputerResponse:
    """A single machine's response with its live project count.

    Every route that answers with a whole machine carries the count, including
    the ones that just changed it: a response is what the client replaces its
    row with, so one answering zero erases the number the card warns with.
    Whether its tunnel is up rides along for the same reason.
    """
    computer_id = str(computer["computer_id"])
    counts = await count_live_workspaces_by_computer([computer_id])
    return computer_to_response(
        computer,
        owner=owner,
        workspace_count=counts.get(computer_id, 0),
        tunnels=await tunnels_for(computer["user_id"], [computer]),
        stand_in_host=await _stand_in_host(str(computer["user_id"])),
    )


@router.get("/{computer_id}", response_model=ComputerResponse)
async def get_computer_details(computer_id: str, x_user_id: ReadUserId):
    computer = await _reached_computer(computer_id, x_user_id)
    return await _counted_response(computer, owner=computer["user_id"] == x_user_id)


@router.put("/{computer_id}/ssh/runtime", response_model=ComputerResponse)
async def set_ssh_runtime(
    computer_id: str, request: ComputerRuntimeChoice, principal: ComputerWritePrincipal
):
    """Change the next start's recipe only while no workspace is running."""
    if not principal.unlimited:
        raise HTTPException(status_code=403, detail="Change the runtime in the app.")
    computer = await owned_computer(computer_id, principal.user_id)
    try:
        updated = await save_runtime_choice(computer, user_id=principal.user_id, choice=request)
    except RuntimeSettingsConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return await _counted_response(updated)


async def _owned_machine(computer_id: str, principal: ComputerWritePrincipal) -> dict:
    if not principal.unlimited:
        raise HTTPException(status_code=403, detail="Manage the runtime in the app.")
    computer = await owned_computer(computer_id, principal.user_id)
    await account.refuse_machine_use(computer["kind"], principal.user_id)
    return computer


async def _owned_ssh(computer_id: str, principal: ComputerWritePrincipal) -> dict:
    computer = await _owned_machine(computer_id, principal)
    if computer["kind"] != SSH_KIND:
        raise HTTPException(status_code=409, detail="An SSH computer is required.")
    return computer


async def _owned_runtime(computer_id: str, principal: ComputerWritePrincipal) -> dict:
    computer = await _owned_machine(computer_id, principal)
    info = ssh_info(computer)
    if not info or not info.runtime_profile:
        raise HTTPException(status_code=409, detail="A configurable Linux runtime is required.")
    return computer


@router.get("/{computer_id}/ssh/runtime/dependencies")
async def ssh_system_dependencies(
    computer_id: str, principal: ComputerWritePrincipal
) -> SystemDependencies | None:
    computer = await _owned_machine(computer_id, principal)
    config = computer.get("provider_config") or {}
    if (
        computer["kind"] != "ssh"
        or computer["status"] != "running"
        or config.get("helper") is not True
        or (config.get("os") or "").lower() != "linux"
    ):
        raise HTTPException(
            status_code=409, detail="A running Linux helper is required."
        )
    async with _computer_action_errors("inspect system dependencies", computer_id):
        with _repair_refusals():
            return await system_dependencies(
                computer, principal.user_id, _computer_manager()
            )


@router.get("/{computer_id}/ssh/runtime/details", response_model=RuntimeDetails)
async def ssh_runtime_details(computer_id: str, principal: ComputerWritePrincipal):
    computer = await _owned_runtime(computer_id, principal)
    async with _computer_action_errors("inspect runtime", computer_id):
        with _repair_refusals():
            return await _computer_manager().ssh_runtime_details(computer)


@router.post("/{computer_id}/ssh/runtime/preview", response_model=RuntimePreview)
async def preview_ssh_runtime(computer_id: str, principal: ComputerWritePrincipal, request: RuntimeSelection):
    computer = await _owned_runtime(computer_id, principal)
    async with _computer_action_errors("preview runtime", computer_id):
        with _repair_refusals():
            return await _computer_manager().preview_ssh_runtime(computer, request.selection)


@router.post("/{computer_id}/ssh/runtime/check")
async def check_ssh_runtime(computer_id: str, principal: ComputerWritePrincipal) -> ComputerSSHInstallation:
    """Check the installation without starting the computer or changing files."""
    computer = await _owned_ssh(computer_id, principal)
    async with _computer_action_errors("check runtime", computer_id):
        with _repair_refusals():
            return await _computer_manager().check_ssh_runtime(computer)


@router.post("/{computer_id}/ssh/automatic-start")
async def turn_on_automatic_start(computer_id: str, principal: ComputerWritePrincipal) -> ComputerSSHAutomaticStart:
    """Have Windows start the computer by itself again, on a PC that no longer
    does. Nothing on it restarts. Null when the PC did not say how it went."""
    computer = await _owned_machine(computer_id, principal)
    if not is_windows(computer):
        raise HTTPException(status_code=409, detail="A Windows PC is required.")
    async with _computer_action_errors("turn on automatic start", computer_id):
        with _repair_refusals():
            return ComputerSSHAutomaticStart(
                automatic_start=await _computer_manager().turn_on_automatic_start(computer)
            )


@router.post("/{computer_id}/ssh/runtime/repair", response_model=ComputerActionResponse, status_code=202)
async def repair_ssh_runtime(computer_id: str, principal: ComputerWritePrincipal):
    """Install Python and its packages anew, whatever the check says, then start."""
    computer = await _owned_ssh(computer_id, principal)
    async with _computer_action_errors("repair runtime", computer_id):
        start = _RepairStart(computer_id)
        with _repair_refusals(), computer_cause("repair"):
            await _computer_manager().repair_ssh_runtime(computer, start=start)
        return await start.accepted("Runtime repair requested")


@router.post("/{computer_id}/ssh/runtime/upgrade", response_model=ComputerActionResponse, status_code=202)
async def upgrade_ssh_runtime(computer_id: str, principal: ComputerWritePrincipal, request: RuntimeSelection | None = None):
    """Only the owner can restart all workspaces with extra packages."""
    computer = await _owned_runtime(computer_id, principal)
    async with _computer_action_errors("upgrade", computer_id):
        info = ssh_info(computer)
        if not info or info.runtime_profile != "minimal":
            raise HTTPException(status_code=409, detail="Minimal runtime required.")
        from src.server.database import runtime_upgrade as jobs
        from src.server.services.runtime_upgrade import schedule

        options = request.selection if request else ()
        if options and not set(info.runtime_options) < set(options):
            raise HTTPException(status_code=409, detail="Refresh the current selection.")
        if computer["status"] == "running":
            manager = _computer_manager()
            async with manager._machine_decision_lock(computer_id) as locked:
                if not locked:
                    raise HTTPException(status_code=409, detail="Computer busy.")
                if not await jobs.enqueue(computer, options):
                    current = jobs.pending(await get_computer(computer_id) or {})
                    if not current or set(current["options"]) != set(options):
                        raise HTTPException(status_code=409, detail="Runtime changed. Refresh and retry.")
            schedule(computer_id)
            return ComputerActionResponse(computer_id=computer_id, status="running", message="Preparing runtime")
        if jobs.pending(computer):
            raise HTTPException(status_code=409, detail="Runtime upgrade in progress.")
        start = _RepairStart(computer_id)
        with _repair_refusals(), computer_cause("repair"):
            await _computer_manager().upgrade_ssh_runtime(computer, start=start, options=options)
        return await start.accepted("Runtime upgrade requested")


@router.patch("/{computer_id}", response_model=ComputerResponse)
async def rename_computer(
    computer_id: str,
    request: ComputerRenameRequest,
    principal: ComputerWritePrincipal,
):
    """A name another of the user's live computers has is a 409 ``name_taken``;
    the computer's own name in another case is a rename like any other.

    Only a person renames a computer: its name is what the app shows the
    user about which computer asks."""
    if not principal.unlimited:
        refused(
            logger,
            "computers.rename",
            "Refused a rename of computer %s for user %s: it came with a %s "
            "token, and only a signed-in session renames a computer",
            computer_id,
            principal.user_id,
            principal.auth,
            key=principal.user_id,
        )
        raise HTTPException(status_code=403, detail=_RENAME_IN_THE_APP)
    x_user_id = principal.user_id
    async with _computer_action_errors("rename", computer_id):
        await owned_computer(computer_id, x_user_id)
        # Under the lock a create holds from its last name check to its insert.
        async with computer_capacity_lock(x_user_id):
            updated = await db_rename_computer(
                computer_id, request.name, user_id=x_user_id
            )
        if updated is None:
            raise HTTPException(status_code=404, detail="Computer not found")
    return await _counted_response(updated)


@router.delete("/{computer_id}", response_model=ComputerRemoveResponse)
async def remove_computer(
    computer_id: str,
    principal: ComputerRemovePrincipal,
    request: Request,
    response: Response,
    home_to: Optional[str] = Query(
        None,
        description=(
            "For the primary: the computer Home moves to first, as Make primary "
            "would move it; the removal follows once the move commits"
        ),
    ),
    remove_key: bool = Query(
        True,
        description=(
            "On an ssh computer, take the key's line off its machine too, "
            "unless another of the user's computers logs in through the same file"
        ),
    ),
    delete_workspaces: list[str] = Query(
        default=[],
        description=(
            "As the body's delete_workspaces, which this joins; kept for clients "
            "that name them here"
        ),
    ),
    delete_files: bool = Query(
        False,
        description=(
            f"On an ssh computer, also delete {get_product().name}'s files from its machine: "
            "the folders of the workspaces deleted with it, its folders in the root, "
            "and the runtime it used in ~/.langalpha unless another computer uses it "
            "(all of ~/.langalpha when no other computer is on the login). Left unset, "
            "that runtime still goes, at the next runtime install on the login"
        ),
    ),
    stop_running: bool = Query(
        False,
        description=(
            "Stop the chats, subagents and commands running on it first, which "
            "would otherwise refuse the removal; nothing is stopped if something "
            "else refuses it. Only the app may ask"
        ),
    ),
    body: Optional[ComputerRemoveRequest] = None,
):
    """Remove a computer and its sandbox for good.

    Every workspace on it is named, in the body's ``move`` or in
    ``delete_workspaces``, or the remove is refused: a removal never takes a
    workspace its owner was not shown (one created meanwhile, in another tab).
    The body carries them, as the query would overflow a request line limit on
    a full computer; the query an older client names them in still counts. The
    primary is refused unless ``home_to`` names where Home goes, as Make
    primary moves it.

    With something to move the answer is 202 with the first ``move_id``. The
    workspaces go one after another, then Home, then the ones to delete, and
    then the computer, here or by a later sweep. A move that fails ends it
    there: what moved stays moved, nothing is deleted, the computer stays, and
    its ``removal`` says why. ``workspaces_deleted`` answers the ones that
    went, for the client to forget. Their folders, and on an ssh computer
    anything else LangAlpha put on the machine, stay unless ``delete_files``
    says to delete them too.

    A refusal the user can act on is a 409 whose ``code`` the client words. One
    for work running there names its threads in ``running``, and
    ``stop_running`` stops them first; one for a move names its workspace in
    ``workspace_name``. On an ssh computer, ``key`` says what became of the
    key's line on its machine, and ``token`` names a Claude Code token left
    there by a machine not reached. The tunnel of a machine left with no
    computer goes on the connection the delete ran on, or without one in the
    background, where a machine that does not answer holds up nobody.
    """
    x_user_id = principal.user_id
    if home_to and not principal.unlimited:
        # Moving Home makes ``home_to`` primary, which only the app may ask.
        raise HTTPException(status_code=403, detail=_PRIMARY_IN_THE_APP)
    move = body.move if body else None
    moving = list(dict.fromkeys(move.workspaces)) if move else []
    if move and not principal.unlimited:
        raise HTTPException(status_code=403, detail=_MOVE_IN_THE_APP)
    if stop_running and not principal.unlimited:
        # The approval a token's removal waits on does not say what would stop.
        raise HTTPException(status_code=403, detail=_STOP_IN_THE_APP)
    named = [
        i
        for i in dict.fromkeys([*delete_workspaces, *(body.delete_workspaces if body else ())])
        if i not in moving
    ]
    async with _removal_errors(computer_id, x_user_id):
        computer = await owned_computer(computer_id, x_user_id)
        manager = _computer_manager()
        home_leaves = bool(home_to) and bool(computer.get("is_primary"))
        # Read before anyone is asked, so the user never approves a removal
        # the manager then refuses; the manager reads it again, decisively.
        held = await manager.removal_refusal(
            computer, [*named, *moving], home_leaves=home_leaves, stopping_work=stop_running
        )
        if held is not None:
            raise ComputerRemovalRefused(held)
        await cli_approval.computer_remove(
            request,
            principal,
            computer,
            remove_key=remove_key,
            delete_files=delete_files,
            delete_workspaces=delete_workspaces,
            body=body,
        )
        plan = RemovalPlan(
            move_to=move.to if move else None,
            move_workspaces=moving,
            home_to=home_to if home_leaves else None,
            # Home alone comes from its last backup whenever its computer
            # can't be reached, as Make primary moves it.
            from_backup=move.from_backup if move else True,
            delete_workspaces=named,
            delete_files=delete_files,
            remove_key=remove_key,
        )
        for target in filter(None, (plan.move_to, plan.home_to)):
            await owned_computer(target, x_user_id)
        with move_refusals():
            if stop_running:
                await manager.check_removal_moves(computer, plan)
                await stop_work_on_computer(computer_id)
            started = await manager.move_then_remove(computer, plan)
        if started is not None:
            response.status_code = 202
            return ComputerRemoveResponse(move_id=str(started["move_id"]))
        removed = await manager.remove_computer_for_owner(
            computer, named, delete_files=delete_files, remove_key=remove_key
        )
    return removed.response()


@router.get("/{computer_id}/removal", response_model=ComputerRemovalIntent)
async def get_computer_removal(computer_id: str, x_user_id: ReadUserId):
    """How a remove that waits on workspaces' or Home's moves off the computer
    goes, and ended.

    A computer removed leaves the list, and this is where what its removal
    left behind is told. One gone without that recorded (removed by another
    request, or by a worker lost before it recorded it) reads removed, with
    nothing said. One a worker is still leaving the machine of reads waiting,
    so the owner is told what it left.
    """
    computer = await get_computer(computer_id, include_deleted=True)
    require_computer_owner(computer, user_id=x_user_id)
    removal = _intent(computer, REMOVAL_INTENT, ComputerRemovalIntent)
    if removal is None:
        raise HTTPException(status_code=404, detail="No removal waited on a move off this computer")
    if (
        computer["status"] == "deleted"
        and removal.state != "removed"
        and not removal_held(computer["config"][REMOVAL_INTENT])
    ):
        return ComputerRemovalIntent(state="removed", move_id=removal.move_id)
    return removal


@router.get("/{computer_id}/storage", response_model=ComputerStorageResponse)
async def get_computer_storage(computer_id: str, x_user_id: ReadUserId):
    """Measure now when the machine runs; otherwise answer the last reading.

    A stopped machine is never started for this: the stored reading is what
    the warning already shows, and a folder breakdown is not worth a boot. A
    breakdown taken in the last minute is answered again: the panel asks on
    every open, and each measurement is a du over the whole root.
    """
    computer = await owned_computer(computer_id, x_user_id)
    try:
        manager = _computer_manager()
    except ComputerRuntimeUnavailable:
        return ComputerStorageResponse(disk=disk_from_row(computer), live=False)
    if not manager.measures_disk(computer):
        return ComputerStorageResponse(disk=None, live=False)

    computer, sizes = await manager.refresh_computer_disk(
        computer,
        breakdown=True,
        breakdown_max_age_s=STORAGE_BREAKDOWN_MAX_AGE_SECONDS,
    )
    if sizes is None:
        return ComputerStorageResponse(disk=disk_from_row(computer), live=False)
    folders = await get_live_workspace_folders_for_computer(computer_id)
    workspaces, other = storage_breakdown(computer, folders, sizes)
    return ComputerStorageResponse(
        disk=disk_from_row(computer),
        workspaces=workspaces,
        other_bytes=other,
        live=True,
    )


@router.get("/{computer_id}/session", response_model=ComputerSessionResponse)
async def get_computer_session(computer_id: str, x_user_id: ReadUserId):
    """Resolve sessions only when Postgres says running so this read cannot provision."""
    computer = await _reached_computer(computer_id, x_user_id)
    # A shared workspace's member learns whether it is up, never which
    # vendor machine it is (``computer_to_response``).
    owner = computer["user_id"] == x_user_id
    response = ComputerSessionResponse(
        computer_id=str(computer["computer_id"]),
        status=computer["status"],
        provider_ref=computer.get("provider_ref") if owner else None,
    )
    if computer["status"] != "running":
        return response

    try:
        session = _computer_manager().cached_session_for_computer(computer)
    except ComputerRuntimeUnavailable:
        return response

    sandbox = getattr(session, "sandbox", None) if session is not None else None
    if sandbox is None:
        return response
    ref = getattr(sandbox, "sandbox_id", None)
    return response.model_copy(
        update={
            "ready": getattr(sandbox, "runtime", None) is not None,
            "session_provider_ref": ref if owner and isinstance(ref, str) and ref else None,
        }
    )


@router.get("/{computer_id}/events")
async def computer_status_events(computer_id: str, x_user_id: ReadUserId):
    computer = await _reached_computer(computer_id, x_user_id)

    def _frame(
        status: str,
        sandbox_state: str | None = None,
        error: str | None = None,
        stage: str | None = None,
        start_failure: dict | None = None,
        runtime_progress: dict | None = None,
    ) -> str:
        return sse_status_event(
            {"computer_id": computer_id},
            status,
            sandbox_state,
            error,
            stage,
            start_failure,
            runtime_progress,
        )

    async def _read_status() -> str | None:
        row = await get_computer(computer_id)
        return row["status"] if row else None

    return StreamingResponse(
        status_event_stream(
            initial_status=computer["status"],
            read_status=_read_status,
            subscribe=lambda: subscribe_to_computer_status(computer_id),
            frame=_frame,
        ),
        media_type="text/event-stream",
        headers=SSE_HEADERS,
    )


@router.post("/{computer_id}/start", response_model=ComputerActionResponse)
async def start_computer(
    computer_id: str,
    x_user_id: ComputerWriteUserId,
    lazy: bool = Query(
        False,
        description=(
            "If true, schedule the start in the background and return 202 "
            "immediately with status='starting'. If false (default), block "
            "until the computer is up and return status='running'."
        ),
    ),
):
    async with _computer_action_errors("start", computer_id):
        manager = _computer_manager()
        computer = await _reached_computer(computer_id, x_user_id)
        if not may_try_again(computer):
            _refuse_own_machine(computer, "started")
        if computer["status"] == "stopping":
            await manager.reconcile_stopping_computer(computer_id)
            computer = await _reached_computer(computer_id, x_user_id)
        status = computer["status"]

        if status == "running":
            return ComputerActionResponse(
                computer_id=computer_id,
                status=status,
                message=f"Computer is already {status}",
            )
        if status == "starting" and lazy:
            if returns_stopped(computer):
                # Held for a new sandbox, not a start: this one waits it out.
                schedule_computer_start(computer_id)
            payload = ComputerActionResponse(
                computer_id=computer_id,
                status=status,
                message="Computer start already in progress",
            )
            return Response(
                status_code=202,
                content=payload.model_dump_json(),
                media_type="application/json",
            )
        if status not in CLAIMABLE_FOR_START and status != "starting":
            raise HTTPException(
                status_code=400,
                detail=f"Cannot start computer in '{status}' state",
            )

        with computer_cause("button"):
            if lazy:
                status = await _schedule_claimed_start(computer_id)
            else:
                updated = await manager.start_computer(computer_id)
        if lazy:
            payload = ComputerActionResponse(
                computer_id=computer_id,
                status=status,
                message="Computer start initiated",
            )
            return Response(
                status_code=202,
                content=payload.model_dump_json(),
                media_type="application/json",
            )
        return ComputerActionResponse(
            computer_id=computer_id,
            status=(updated or {}).get("status") or "running",
            message="Computer started successfully",
        )


@router.post("/{computer_id}/stop", response_model=ComputerActionResponse)
async def stop_computer(computer_id: str, x_user_id: ComputerEndUserId):
    async with _computer_action_errors("stop", computer_id):
        computer = await _reached_computer(computer_id, x_user_id, manage=True)
        _refuse_own_machine(computer, "stopped")
        with computer_cause("user"):
            updated = await _computer_manager().stop_computer(computer_id)
        logger.info(f"Stopped computer {computer_id}")
        return ComputerActionResponse(
            computer_id=computer_id,
            status=(updated or {}).get("status") or "stopped",
            message="Computer stopped successfully",
        )


@router.post("/{computer_id}/archive", response_model=ComputerActionResponse)
async def archive_computer(computer_id: str, x_user_id: ComputerEndUserId):
    async with _computer_action_errors("archive", computer_id):
        await _reached_computer(computer_id, x_user_id, manage=True)
        with computer_cause("archive"):
            updated = await _computer_manager().archive_computer(computer_id)
        logger.info(f"Archived computer {computer_id}")
        return ComputerActionResponse(
            computer_id=computer_id,
            status=(updated or {}).get("status") or "stopped",
            message="Computer archived successfully",
        )


@router.post(
    "/{computer_id}/spec", response_model=ComputerResponse, status_code=202
)
async def set_computer_spec(
    computer_id: str,
    request: ComputerSpecRequest,
    response: Response,
    x_user_id: CurrentUserId,
    plan_changed: bool = Query(
        False, description="The client is back from the plan page: read the plan's scopes again."
    ),
):
    """Accept a spec change and run it after answering; the outcome lands on ``spec_change``.

    A recreate takes minutes, longer than an edge proxy holds a request open,
    so the refusals a client can act on are answered here (403 off-plan, 429
    over quota, 409 ``turn_active``, ``spec_in_progress`` or ``busy``) and
    everything after is read back from the row. The current tier skips the
    count check so retries at quota remain valid, and answers 200 unchanged.
    """
    async with _computer_action_errors("set spec for", computer_id, spec=True):
        computer = await owned_computer(computer_id, x_user_id)
        running = spec_change_from_row(computer)
        if running is not None and running.state == "in_progress":
            # Ahead of the same-tier shortcut: a running change persists its
            # target tier early, so a repeat would otherwise read as done.
            raise _spec_in_progress()
        manager = _computer_manager()
        settings = manager.settings_of(computer)
        tier = (
            await custom_tier(
                x_user_id, settings, request.spec, held=computer.get("resource_tier")
            )
            if request.spec
            else request.tier
        )
        if await manager.precheck_computer_spec(computer, tier):
            response.status_code = 200
            return await _counted_response(computer)
        if platform_gating_active():
            await computer_allowance.assert_size_allowed(
                x_user_id, manager.settings_of, tier, computer=computer,
                plan_changed=plan_changed,
            )
        claimed = await manager.claim_computer_spec(computer_id, tier)
        if claimed is None:
            if await get_computer(computer_id) is None:
                raise HTTPException(status_code=404, detail="Computer not found")
            raise _spec_in_progress()
        claim_id = claimed["spec_change"]["claim_id"]
        # Keyed by the claim, not the machine: the row already refuses a second
        # fresh change, and a stale takeover must get a runner of its own
        # rather than be deduplicated onto the one it replaced.
        with computer_cause("spec_change"):
            schedule_start(
                f"computer-spec:{computer_id}:{claim_id}",
                lambda: manager.run_accepted_spec_change(
                    computer_id, tier, user_id=x_user_id, claim_id=claim_id
                ),
            )
        logger.info(
            "Accepted spec change of computer %s to %r for user %s",
            computer_id,
            tier,
            x_user_id,
        )
        return await _counted_response(claimed)


@router.post("/{computer_id}/make-primary", response_model=MakePrimaryResponse)
async def make_primary_computer(
    computer_id: str,
    response: Response,
    principal: ComputerWritePrincipal,
    request: Optional[MakePrimaryRequest] = None,
):
    """Make this the computer new workspaces and Home land on.

    Home lives on the primary. With Home on no computer yet, or already on
    this one, the flip lands now (200). Otherwise Home's files move first,
    which outlasts a request: the move is accepted (202), the flip lands
    when it commits, and both are read back from Home's move. ``from_backup``
    lays Home from its last backup, for a machine of the user's own that
    can't be reached. A computer whose files are not backed up is refused
    (409 ``not_backed_up``): Home would live only on its disk, unless
    ``turn_on_backup`` turns it on first, in this request. A machine whose
    tunnel is down is refused (409 ``target_unreachable``).
    """
    if not principal.unlimited:
        raise HTTPException(status_code=403, detail=_PRIMARY_IN_THE_APP)
    x_user_id = principal.user_id
    request = request or MakePrimaryRequest()
    async with _computer_action_errors("make primary", computer_id):
        computer = await owned_computer(computer_id, x_user_id)
        if request.turn_on_backup and not computer.get("files_backup", True):
            if await set_computer_files_backup(computer_id, True) is None:
                raise HTTPException(status_code=404, detail="Computer not found")
            logger.info("Turned on file backup of computer %s to make it primary", computer_id)
        with move_refusals():
            move = await _computer_manager().make_primary(
                x_user_id, computer_id, from_backup=request.from_backup
            )
        if move is None:
            return MakePrimaryResponse(computer_id=computer_id, is_primary=True)
        response.status_code = 202
        return MakePrimaryResponse(
            computer_id=computer_id, is_primary=False, move=move_from_row(move)
        )


@router.post("/{computer_id}/files-backup", response_model=ComputerResponse)
async def set_computer_files_backup_route(
    computer_id: str,
    request: ComputerFilesBackupRequest,
    x_user_id: CurrentUserId,
):
    """Turn routine backups of a machine owner's workspaces on or off.

    Off keeps the last backup as it is: a project's backup already under way
    finishes, and none starts once this answers, since each reads the switch
    under its project's sync lock. On, the next turn's backup brings it up to
    date. Nothing on the machine changes, so it answers at once.
    """
    async with _computer_action_errors("set file backup for", computer_id):
        computer = await owned_computer(computer_id, x_user_id)
        if not request.enabled and provider_class(computer["kind"]).recreatable:
            raise HTTPException(status_code=409, detail=_FILES_BACKUP_REQUIRED)
        updated = await set_computer_files_backup(computer_id, request.enabled)
        if updated is None:
            # The write refuses a primary; this read only words the refusal.
            if await get_computer(computer_id) is None:
                raise HTTPException(status_code=404, detail="Computer not found")
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "primary_backup_required",
                    "message": _PRIMARY_BACKUP_REQUIRED,
                },
            )
        logger.info(
            f"Set computer {computer_id} file backup to {request.enabled} "
            f"for user {x_user_id}"
        )
        return await _counted_response(updated)


@router.post("/{computer_id}/always-on", response_model=ComputerResponse)
async def set_computer_always_on(
    computer_id: str,
    request: ComputerAlwaysOnRequest,
    x_user_id: CurrentUserId,
):
    """Disabling and idempotent enabling consume no slot and must not fail at quota.

    Start stopped machines in the background because always-on takes effect immediately.
    """
    async with _computer_action_errors("set always-on for", computer_id):
        await owned_computer(computer_id, x_user_id)
        with computer_cause("always_on"):
            updated = await _computer_manager().set_computer_always_on(
                computer_id, request.enabled, user_id=x_user_id
            )
            if updated is None:
                raise HTTPException(status_code=404, detail="Computer not found")
            if request.enabled and updated.get("status") in CLAIMABLE_FOR_START:
                status = await _schedule_claimed_start(computer_id)
                logger.info(
                    f"Always-on enabled: scheduled start for computer {computer_id}"
                )
                updated = {**updated, "status": status}

        logger.info(
            f"Set computer {computer_id} always-on to {request.enabled} "
            f"for user {x_user_id}"
        )
        return await _counted_response(updated)


@contextlib.contextmanager
def _repair_refusals():
    """A reinstall or reconnect refused before it changed anything, as a detail
    with the ``code`` the client words its copy from.

    A machine that answered and refused is a 422, one that did not a 503, as
    a start answers them; a folder another computer holds is a 409.
    """
    try:
        yield
    except ComputerRepairRefused as e:
        raise HTTPException(status_code=e.status, detail=e.detail()) from None
    except SSHDialBudgetExceeded as e:
        raise HTTPException(
            status_code=429,
            detail={"code": e.code, "message": str(e), "retry_after": e.retry_after},
            headers={"Retry-After": str(e.retry_after)},
        ) from None
    except SSHKeyMissing as e:
        raise HTTPException(
            status_code=409, detail={"code": "key_missing", "message": str(e)}
        ) from None
    except SSHUnavailable as e:
        raise HTTPException(
            status_code=503, detail={"code": "ssh_unavailable", "message": str(e)}
        ) from None
    except SSHFolderMarked as e:
        raise HTTPException(status_code=409, detail=e.detail()) from None
    except SSHConnectError as e:
        if e.answered:
            raise HTTPException(
                status_code=422, detail={"code": e.code, "message": str(e)}
            ) from None
        raise HTTPException(
            status_code=503, detail={"code": e.code, "message": e.for_owner}
        ) from None


class _RepairStart:
    """The repaired computer's start, scheduled as a lazy start is and handed
    to the repair, which claims it before letting the machine's decision lock
    go; ``status`` is the row's once the claim is on it."""

    def __init__(self, computer_id: str) -> None:
        self.computer_id = computer_id
        self.status: Optional[str] = None

    async def __call__(self) -> None:
        self.status = await _schedule_claimed_start(self.computer_id)

    async def accepted(self, message: str) -> ComputerActionResponse:
        if self.status is None:
            # A repair that returned without starting (none of its paths do
            # today) still answers with a start.
            with computer_cause("repair"):
                await self()
        return ComputerActionResponse(
            computer_id=self.computer_id, status=self.status, message=message
        )


@router.post(
    "/{computer_id}/reinstall", response_model=ComputerActionResponse, status_code=202
)
async def reinstall_computer(
    computer_id: str,
    request: ComputerReinstallRequest,
    x_user_id: CurrentUserId,
):
    """Give an ssh computer a folder it may have, then start it.

    For a start refused because the computer's folder is another computer's
    (``start_failure.remedy`` ``reinstall``). ``take_back`` clears that other
    computer, which ``take_over`` names as ``start_failure.owner`` did, from
    the machine, as its removal would have, under this computer's own login; a
    mark of any other computer, or of that one once its setup finished where
    ``take_over_unfinished`` said it had not, refuses with 409
    ``folder_marked`` and its ``owner``, one of the caller's own live computers is never cleared (409
    ``folder_owned``), and a folder no other computer marks just starts.
    ``new`` moves this computer to ``root_dir``, which must be missing or empty
    (422 ``root_dir``) and no other computer's (409 ``folder_marked`` with its
    ``owner``, unless ``take_over`` names it, or ``folder_owned``); each
    workspace's files are then restored there from its backup. A computer
    found running or errored is stopped first, since its owner has no stop to
    ask for. Refused with 400 ``not_ssh``, 409 ``not_stopped`` (starting,
    stopping or being removed), ``spec_in_progress`` or ``busy`` (changed
    meanwhile, or work still running on it), and 503 when the machine does not
    answer. Accepted, the start is scheduled as a lazy start is and its outcome
    lands on the row.
    """
    async with _computer_action_errors("reinstall", computer_id):
        await owned_computer(computer_id, x_user_id)
        settings = _sandbox_config().settings_for(SSH_KIND)
        start = _RepairStart(computer_id)
        with _repair_refusals():
            with computer_cause("repair"):
                await _computer_manager().reinstall_computer(
                    computer_id,
                    folder=request.folder,
                    root_dir=request.root_dir,
                    settings=settings,
                    take_over=request.take_over,
                    take_over_unfinished=request.take_over_unfinished,
                    start=start,
                )
        logger.info(
            "Reinstalled computer %s (%s) for user %s",
            computer_id,
            request.folder,
            x_user_id,
        )
        return await start.accepted("Computer reinstalled; starting")


@router.post(
    "/{computer_id}/reconnect", response_model=ComputerActionResponse, status_code=202
)
async def reconnect_computer(
    computer_id: str,
    request: ComputerReconnectRequest,
    x_user_id: CurrentUserId,
):
    """Point an ssh computer at its machine as a pairing reached it again, then start it.

    For a start refused because the machine no longer answers as it was paired
    (``start_failure.remedy`` ``reconnect``). ``ssh`` is the ready pairing's
    target and its probe's host key; a pairing bound to this computer
    (``POST /ssh/pairings`` with its ``computer_id``) suggests its folder. The
    folder is checked as this computer's: its own mark passes, another computer's
    refuses with 409 ``folder_marked`` and its ``owner``, which
    ``ssh.take_over`` naming takes the folder from once the new target is
    saved. A machine that is not the computer's (another host key, and neither
    the computer's own folder in the login's home nor its mark) is refused with
    409 ``different_machine`` unless ``ssh.move`` says the owner chose to move
    it there, where each backed-up workspace is restored. A tunnel the computer
    no longer names is taken off its machine afterwards. Refusals as for a
    reinstall, 422 for a machine that refused, and 503 for one that did not
    answer or a tunnel that is not the caller's.
    """
    async with _computer_action_errors("reconnect", computer_id):
        await owned_computer(computer_id, x_user_id)
        settings = _sandbox_config().settings_for(SSH_KIND)
        start = _RepairStart(computer_id)
        with _repair_refusals():
            with computer_cause("repair"):
                updated, before = await _computer_manager().reconnect_computer(
                    computer_id, request.ssh, settings=settings, start=start
                )
        left = tunnel_of(before)
        if left and left != tunnel_of(updated):
            schedule_start(
                f"tunnel-release:{computer_id}:{left}",
                lambda: release_tunnel(x_user_id, before, settings=settings),
            )
        logger.info("Reconnected computer %s for user %s", computer_id, x_user_id)
        return await start.accepted("Computer reconnected; starting")
