"""
Automations API Router.

Provides REST endpoints for creating, managing, and monitoring
scheduled automations (cron and one-time triggers).

Endpoints (/api/v1/automations):
- POST   /automations                              - Create automation
- GET    /automations                              - List automations
- GET    /automations/executions                   - Run feed across automations
- GET    /automations/delivery-options             - Chats an automation's runs can reach
- PUT    /automations/delivery-default             - Set a workspace's default chat
- GET    /automations/{automation_id}              - Get automation
- PATCH  /automations/{automation_id}              - Update automation
- DELETE /automations/{automation_id}              - Delete automation
- POST   /automations/{automation_id}/trigger      - Manual trigger
- POST   /automations/{automation_id}/pause        - Pause
- POST   /automations/{automation_id}/resume       - Resume
- GET    /automations/{automation_id}/executions    - Execution history
- POST   /automations/{automation_id}/executions/{execution_id}/skip
                                                   - Skip a waiting run
- POST   /automations/{automation_id}/executions/{execution_id}/dismiss
                                                   - Dismiss a failed run
"""

import logging
from typing import Any, Literal, Optional
from uuid import UUID

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import JSONResponse, Response
from pydantic import ValidationError

from src.server.contracts.automation_keys import SAVED_FROM_THREAD_KEY
from src.server.database import automation as auto_db
from src.server.database import automation_executions as exec_db
from src.server.database.home_workspace import is_home_row
from src.server.database.workspace import get_workspace
from src.server.services.automations import lifecycle as handler
from src.server.services.automations import delivery
from src.server.models.automation import (
    AutomationCreate,
    AutomationResponse,
    AutomationRunResponse,
    AutomationRunsListResponse,
    AutomationsListResponse,
    AutomationUpdate,
    DeliveryDefaultUpdate,
    ExecutionStatus,
)
from src.server.dependencies import cli_approval
from src.server.dependencies.principal import (
    ReadPrincipal,
    ReadUserId,
    RunPrincipal,
    WorkspaceDeletePrincipal,
    WorkspaceSendPrincipal,
    WorkspaceWriteUserId,
)
from src.server.utils.api import (
    CurrentUserId,
    handle_api_exceptions,
    raise_not_found,
    require_workspace_owner,
)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1", tags=["Automations"])


# =============================================================================
# CRUD Endpoints
# =============================================================================


def _caller_metadata(metadata: dict[str, Any]) -> dict[str, Any]:
    """A caller's metadata without the conversation an automation was saved
    from, which only the save that made it states (``automations/file.py``):
    its runs may message that conversation, and its stop tells it."""
    return {k: v for k, v in metadata.items() if k != SAVED_FROM_THREAD_KEY}


@router.post("/automations", response_model=AutomationResponse, status_code=201)
@handle_api_exceptions("create automation", logger, conflict_on_value_error=True)
async def create_automation(
    request: AutomationCreate,
    principal: WorkspaceSendPrincipal,
    http_request: Request,
):
    """Create a new scheduled automation."""
    await cli_approval.automation_runs(http_request, principal, "create", body=request)
    if request.metadata:
        request = request.model_copy(update={"metadata": _caller_metadata(request.metadata)})
    try:
        automation = await handler.create_automation(user_id=principal.user_id, data=request)
    except handler.DeliveryRefused as e:
        return _delivery_refused(e)
    return AutomationResponse.model_validate(automation)


@router.get("/automations", response_model=AutomationsListResponse)
@handle_api_exceptions("list automations", logger)
async def list_automations(
    principal: ReadPrincipal,
    status: str | None = Query(None, description="Filter by status"),
    saved_from_thread_id: UUID | None = Query(
        None, description="Only automations saved from this thread"
    ),
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0),
):
    """List automations for the current user, each with its newest execution."""
    saved_from = str(saved_from_thread_id) if saved_from_thread_id else None
    automations, total = await auto_db.list_automations(
        principal.user_id,
        status=status,
        saved_from_thread_id=saved_from,
        limit=limit,
        offset=offset,
    )
    return AutomationsListResponse(
        automations=[AutomationResponse.model_validate(a) for a in automations],
        total=total,
    )


# Declared before /automations/{automation_id}, which would otherwise capture
# "executions" as an id.
@router.get("/automations/executions", response_model=AutomationRunsListResponse)
@handle_api_exceptions("list automation runs", logger)
async def list_automation_runs(
    user_id: CurrentUserId,
    limit: int = Query(20, ge=1, le=100),
    offset: int = Query(0, ge=0),
    thread_id: Optional[UUID] = Query(None),
    status: Optional[ExecutionStatus] = Query(None),
    wait_reason: Literal["thread_busy", "computer_unreachable"] | None = Query(None),
):
    """List executions across all of the current user's automations.

    ``wait_reason`` narrows on the server, before the page is cut, so runs
    waiting for one reason cannot push those waiting for the other off it.
    """
    return await _runs_page(
        user_id,
        thread_id=str(thread_id) if thread_id else None,
        status=status,
        wait_reason=wait_reason,
        limit=limit,
        offset=offset,
    )


# =============================================================================
# Delivery through the messaging service
# =============================================================================


def _delivery_refused(e: handler.DeliveryRefused) -> JSONResponse:
    """A write refused for its delivery: the 409 it has always been, with the
    sentence in ``detail`` and each entry's reason in ``problems``."""
    return JSONResponse(
        status_code=409,
        content={
            "detail": str(e),
            "problems": [{"entry": entry, "message": why} for entry, why in e.refusals],
        },
    )


def _unavailable(detail: str) -> HTTPException:
    return HTTPException(status_code=503, detail=detail)


async def _delivery_workspace(user_id: str, workspace_id: Optional[UUID]) -> Optional[str]:
    """The workspace whose default chat an entry naming only an app follows,
    once the user is checked as its owner. None without one, and for Home,
    which is none of the user's workspaces: its runs deliver as a run with no
    workspace does."""
    if workspace_id is None:
        return None
    workspace = await get_workspace(str(workspace_id))
    require_workspace_owner(workspace, user_id=user_id)
    return None if is_home_row(workspace) else str(workspace_id)


# Declared before /automations/{automation_id}, which would otherwise capture
# the path as an id.
@router.get("/automations/delivery-options")
@handle_api_exceptions("list delivery options", logger)
async def get_delivery_options(
    user_id: ReadUserId,
    workspace_id: Optional[UUID] = Query(None),
) -> dict[str, Any]:
    """The chats each linked app offers an automation's runs, and the one an
    entry naming only the app reaches. Asked with the automation's workspace,
    or with none for one that has none. ``workspace_id`` is the workspace the
    answer was made for: null without one and for Home, which has no default
    chat. ``enabled`` is false, with no apps, on a server with no messaging
    service."""
    workspace = await _delivery_workspace(user_id, workspace_id)
    try:
        return await delivery.options(user_id, workspace)
    except delivery.Unavailable as e:
        raise _unavailable(str(e))


@router.put("/automations/delivery-default")
@handle_api_exceptions("set delivery default", logger)
async def set_delivery_default(
    request: DeliveryDefaultUpdate,
    user_id: CurrentUserId,
):
    """Set the chat on one app that a workspace's automations deliver to when
    an entry names only the app, or clear it with a null address. Answers
    the chat as saved. Home has none to set."""
    workspace = await _delivery_workspace(user_id, request.workspace_id)
    try:
        return await delivery.set_default(
            user_id, workspace, request.platform, request.address
        )
    except delivery.Refused as e:
        return JSONResponse(
            status_code=400, content={"detail": str(e), "problems": e.problems}
        )
    except delivery.NoService as e:
        raise HTTPException(status_code=404, detail=str(e))
    except delivery.Busy as e:
        raise HTTPException(status_code=409, detail=str(e))
    except delivery.Unavailable as e:
        raise _unavailable(str(e))


@router.get("/automations/{automation_id}", response_model=AutomationResponse)
@handle_api_exceptions("get automation", logger)
async def get_automation(
    automation_id: UUID,
    user_id: ReadUserId,
):
    """Get a specific automation."""
    automation = await auto_db.get_automation(str(automation_id), user_id)
    if not automation:
        raise_not_found("Automation")
    return AutomationResponse.model_validate(automation)


@router.patch("/automations/{automation_id}", response_model=AutomationResponse)
@handle_api_exceptions("update automation", logger, conflict_on_value_error=True)
async def update_automation(
    automation_id: UUID,
    request: AutomationUpdate,
    principal: WorkspaceSendPrincipal,
    http_request: Request,
):
    """Partial update of an automation."""
    user_id = principal.user_id
    await cli_approval.automation_runs(
        http_request, principal, "edit", automation_id=str(automation_id), body=request
    )
    try:
        fields = request.model_dump(exclude_none=True)
        if fields.get("metadata"):
            fields["metadata"] = _caller_metadata(fields["metadata"])
        automation = await handler.update_automation(
            automation_id=str(automation_id),
            user_id=user_id,
            fields=fields,
        )
    except handler.DeliveryRefused as e:
        return _delivery_refused(e)
    except ValidationError as e:
        # The body parsed, then failed against the stored kind of trigger:
        # a 422 shaped like the one FastAPI answers a bad body with.
        raise HTTPException(
            status_code=422,
            detail=e.errors(include_url=False, include_context=False, include_input=False),
        )
    if not automation:
        raise_not_found("Automation")
    return AutomationResponse.model_validate(automation)


@router.delete("/automations/{automation_id}", status_code=204)
@handle_api_exceptions("delete automation", logger)
async def delete_automation(
    automation_id: UUID,
    principal: WorkspaceDeletePrincipal,
    http_request: Request,
):
    """Delete an automation (cascade deletes executions)."""
    await cli_approval.automation_delete(http_request, principal, str(automation_id))
    deleted = await auto_db.delete_automation(str(automation_id), principal.user_id)
    if not deleted:
        raise_not_found("Automation")
    return Response(status_code=204)


# =============================================================================
# Control Endpoints
# =============================================================================


@router.post("/automations/{automation_id}/trigger")
@handle_api_exceptions("trigger automation", logger, conflict_on_value_error=True)
async def trigger_automation(
    automation_id: UUID,
    principal: RunPrincipal,
    http_request: Request,
):
    """Manually trigger an automation immediately (doesn't affect next_run_at)."""
    checked = await cli_approval.automation_runs(
        http_request, principal, "trigger", automation_id=str(automation_id)
    )
    result = await handler.trigger_automation(
        str(automation_id), principal.user_id, checked_computer_id=checked
    )
    return result


@router.post("/automations/{automation_id}/pause", response_model=AutomationResponse)
@handle_api_exceptions("pause automation", logger, conflict_on_value_error=True)
async def pause_automation(
    automation_id: UUID,
    user_id: WorkspaceWriteUserId,
):
    """Pause an active automation."""
    automation = await handler.pause_automation(str(automation_id), user_id)
    if not automation:
        raise_not_found("Automation")
    return AutomationResponse.model_validate(automation)


@router.post("/automations/{automation_id}/resume", response_model=AutomationResponse)
@handle_api_exceptions("resume automation", logger, conflict_on_value_error=True)
async def resume_automation(
    automation_id: UUID,
    # Re-arms runs into the automation's thread, so not the call's own.
    principal: WorkspaceSendPrincipal,
    http_request: Request,
):
    """Resume a paused or disabled automation."""
    # Its runs start again where it runs, so off the token's computer it asks.
    await cli_approval.automation_runs(
        http_request, principal, "resume", automation_id=str(automation_id)
    )
    automation = await handler.resume_automation(str(automation_id), principal.user_id)
    if not automation:
        raise_not_found("Automation")
    return AutomationResponse.model_validate(automation)


@router.post("/automations/{automation_id}/executions/{execution_id}/skip")
@handle_api_exceptions("skip execution", logger, conflict_on_value_error=True)
async def skip_execution(
    automation_id: UUID,
    execution_id: UUID,
    user_id: WorkspaceWriteUserId,
):
    """Skip a run that is waiting for its thread's current turn to end."""
    result = await handler.skip_execution(
        str(automation_id), str(execution_id), user_id
    )
    if result is None:
        raise_not_found("Automation")
    return result


@router.post(
    "/automations/{automation_id}/executions/{execution_id}/dismiss",
    response_model=AutomationResponse,
)
@handle_api_exceptions("dismiss execution", logger, conflict_on_value_error=True)
async def dismiss_execution(
    automation_id: UUID,
    execution_id: UUID,
    user_id: WorkspaceWriteUserId,
):
    """Take a failed run out of Needs attention until another run fails."""
    automation = await handler.dismiss_execution(
        str(automation_id), str(execution_id), user_id
    )
    if not automation:
        raise_not_found("Automation")
    return AutomationResponse.model_validate(automation)


# =============================================================================
# Execution History
# =============================================================================


@router.get(
    "/automations/{automation_id}/executions",
    response_model=AutomationRunsListResponse,
)
@handle_api_exceptions("list executions", logger)
async def list_executions(
    automation_id: UUID,
    user_id: ReadUserId,
    limit: int = Query(20, ge=1, le=100),
    offset: int = Query(0, ge=0),
):
    """List execution history for an automation."""
    return await _runs_page(
        user_id, automation_id=str(automation_id), limit=limit, offset=offset,
    )


async def _runs_page(user_id: str, **filters) -> AutomationRunsListResponse:
    """The feed and one automation's history: one query, one page shape."""
    executions, has_more = await exec_db.list_executions(user_id, **filters)
    return AutomationRunsListResponse(
        executions=[AutomationRunResponse.model_validate(e) for e in executions],
        has_more=has_more,
    )
