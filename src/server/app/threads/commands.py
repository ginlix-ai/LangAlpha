"""A thread's background commands: the Bash and ExecuteCode jobs handed off
past the tool's wait, running or ended, and the user's stop; the live
progress of every job of the thread still followed; and what a running call or
a command has printed so far."""

from typing import List, Optional

from fastapi import HTTPException, Query

from src.server.database.runs import command_runs as cr_db
from src.server.models.command import (
    CommandOut,
    CommandOutputOut,
    CommandsResponse,
    CommandStatus,
    CommandStopResponse,
    ThreadProgressResponse,
)
from src.server.services import job_progress
from src.server.services.job_progress.registry import ProgressUnavailable
from src.server.services.commands import control, output
from src.server.dependencies.principal import ReadUserId, RunUserId
from src.server.services.shared_workspaces.access import thread_access

from ._deps import router


@router.get("/{thread_id}/commands", response_model=CommandsResponse)
async def list_commands(
    thread_id: str,
    x_user_id: ReadUserId,
    status: Optional[List[CommandStatus]] = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
):
    """The thread's commands: every running one, then the ``limit`` newest
    started of those that ended; ``status`` (repeatable) keeps only those
    statuses."""
    await thread_access(thread_id, x_user_id)
    rows = await cr_db.list_for_thread(thread_id, statuses=status, limit=limit)
    return CommandsResponse(
        thread_id=thread_id, commands=[CommandOut.model_validate(r) for r in rows]
    )


@router.get(
    "/{thread_id}/progress",
    response_model=ThreadProgressResponse,
    response_model_exclude_none=True,
    responses={503: {"description": "The progress registry could not be read"}},
)
async def thread_progress(thread_id: str, x_user_id: ReadUserId):
    """Every job of the thread whose live progress is followed, running in a
    call (the main agent's or a subagent's) or handed off, with each slot's
    latest record and its age. 503 when the registry cannot be read, never
    an empty list, which a page would take as every job ended."""
    await thread_access(thread_id, x_user_id)
    try:
        jobs = await job_progress.thread_progress(thread_id)
    except ProgressUnavailable as e:
        raise HTTPException(status_code=503, detail="Live progress is unavailable") from e
    return ThreadProgressResponse(jobs=jobs)


_OUTPUT_UNREAD = {503: {"description": "The output could not be read now"}}


@router.get(
    "/{thread_id}/call-output", response_model=CommandOutputOut, responses=_OUTPUT_UNREAD
)
async def running_call_output(
    thread_id: str,
    x_user_id: ReadUserId,
    tool_call_id: str = Query(min_length=1, max_length=256),
    agent: str = Query(default="main", max_length=128),
    ended: bool = Query(default=False),
):
    """What the command of a Bash or ExecuteCode call still running has
    printed so far. ``agent`` is the lane the call runs on (``main``, or
    ``task:<id>`` for a subagent's), since call ids repeat across lanes. Not
    running and empty where the call has no command running. ``ended`` asks for
    a call that is over with no result, as when its turn was stopped, whose
    command's log can be read for a week while the computer has it."""
    access = await thread_access(thread_id, x_user_id)
    try:
        return await output.call_output(
            thread_id, tool_call_id, agent, owner_id=access.owner_id, ended=ended
        )
    except output.OutputUnavailable as e:
        raise HTTPException(status_code=503, detail="Output is unavailable") from e


@router.get(
    "/{thread_id}/commands/{command_id}/output",
    response_model=CommandOutputOut,
    responses=_OUTPUT_UNREAD,
)
async def thread_command_output(thread_id: str, command_id: str, x_user_id: ReadUserId):
    """What a command has printed: a background one, running or ended, or one
    a subagent set aside. Empty once its computer is stopped or its log is
    gone; 404 when the command is not this thread's."""
    access = await thread_access(thread_id, x_user_id)
    try:
        read = await output.command_output(thread_id, command_id, owner_id=access.owner_id)
    except output.OutputUnavailable as e:
        raise HTTPException(status_code=503, detail="Output is unavailable") from e
    if read is None:
        raise HTTPException(status_code=404, detail="Command not found")
    return read


@router.post(
    "/{thread_id}/commands/{command_id}/stop", response_model=CommandStopResponse
)
async def stop_thread_command(
    thread_id: str, command_id: str, x_user_id: RunUserId
):
    """Stop a running command. The agent is told at the thread's next turn.

    ``stopped`` is False for one that had already ended; the row in the
    answer says how. 404 when the command is not this thread's."""
    await thread_access(thread_id, x_user_id)
    result = await control.stop_thread_command(thread_id, command_id, by="user")
    if result.outcome == "not_found":
        raise HTTPException(status_code=404, detail="Command not found")
    return CommandStopResponse(
        stopped=result.outcome == "stopped",
        command=CommandOut.model_validate(result.row),
    )
