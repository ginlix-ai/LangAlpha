"""What a command has printed so far, read off its log on demand.

A job writes its output to its log as it runs, so a person who opens a call
still running, or one that moved to the background, can see it before the
call answers with it. Nothing follows the log: each read is one exec on the
job's computer, asked for by a page with that call open. It reads what the
result will say, so it is redacted as a result is; the model sees none of it.
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Mapping, Optional

from src.server.database.computer import get_computer
from src.server.database.conversation import get_thread_auth_meta
from src.server.database.runs import command_runs as cr_db
from src.server.models.command import CommandOutputOut
from src.server.services.commands.computer_jobs import jobs
from src.server.services.commands.control import computer_jobs_runtime
from src.server.services.job_progress import registry
from src.server.utils.secret_redactor import get_redactor, get_vault_secrets_of

logger = logging.getLogger(__name__)

#: The newest bytes of the log a read carries: a few screens. The whole log is
#: the result's to show.
TAIL_BYTES = 32 * 1024
#: One read's whole budget, from the lookup of its job to the redaction.
READ_BUDGET_S = 10.0

_LINE_END = re.compile(r"\r\n|\n|\r")


class OutputUnavailable(RuntimeError):
    """The output could not be read now, which says nothing of the command."""


@asynccontextmanager
async def _reading(what: str) -> AsyncIterator[None]:
    """One read, its lookups included, held to ``READ_BUDGET_S``."""
    try:
        async with asyncio.timeout(READ_BUDGET_S):
            yield
    except Exception as e:  # noqa: BLE001 - a page asks again
        logger.debug(f"[COMMANDS] output of {what} not read: {type(e).__name__}: {e}")
        raise OutputUnavailable(f"{type(e).__name__}: {e}") from e


async def call_output(
    thread_id: str, tool_call_id: str, agent: str, *, owner_id: str, ended: bool = False
) -> CommandOutputOut:
    """The output of the job a tool call is waiting on: the newest of that id
    in its lane, unless it was handed off, which ended its call. A provider
    may number calls afresh each turn, so that one is an earlier call's. Not
    running and empty for a call with no job: one that has yet to launch, or
    whose job ended, which its result covers. ``ended`` says the call is over
    with no result, as when its turn was stopped: its job may still be ending,
    and is read by what the cancel left (``registry.keep_unanswered``) after."""
    async with _reading(f"call {tool_call_id}"):
        job = next(
            (
                f
                for f in reversed(await registry.thread_jobs(thread_id))
                if f.address.tool_call_id == tool_call_id and f.address.agent == agent
            ),
            None,
        )
        if job is None or await cr_db.get_thread_command(thread_id, job.address.command_id):
            # Only for a call that is over: one yet to launch may have the id
            # of an earlier call that was cancelled.
            name = registry.call_name(agent, tool_call_id)
            left = await _left_by(thread_id, name, owner_id) if ended else None
            return left or CommandOutputOut(running=False)
        read = await _read(job.address.job_ref, job.address.computer_id, owner_id)
    if read.running and job.at:
        read.elapsed_s = max(time.time() - job.at, 0.0)
    return read


async def command_output(
    thread_id: str, command_id: str, *, owner_id: str
) -> Optional[CommandOutputOut]:
    """The output of one of the thread's commands: one that moved to the
    background, running or ended, whose log outlives it, or one with no row of
    its own: still running, such as a command a subagent set aside and waits
    on again, or stopped with the call that waited on it. Empty once its
    computer is stopped or its log is gone; None when the thread has no such
    command."""
    async with _reading(command_id):
        row = await cr_db.get_thread_command(thread_id, command_id)
        if row is not None:
            return await _read(row["job_ref"], str(row["computer_id"]), owner_id)
        for job in await registry.thread_jobs(thread_id):
            if job.address.command_id == command_id:
                return await _read(job.address.job_ref, job.address.computer_id, owner_id)
        return await _left_by(thread_id, command_id, owner_id)


async def _left_by(thread_id: str, name: str, owner_id: str) -> Optional[CommandOutputOut]:
    """The output of a command whose call was cancelled
    (``registry.unanswered_job``); None when none is kept. A deleted thread's
    id can be taken again, by another account too, so one kept before the
    thread began is not its to show."""
    left = await registry.unanswered_job(thread_id, name)
    if left is None:
        return None
    thread = await get_thread_auth_meta(thread_id)
    if thread is None or left.at < thread["created_at"].timestamp():
        return None
    return await _read(left.address.job_ref, left.address.computer_id, owner_id)


async def _read(job_ref: Mapping[str, Any], computer_id: str, owner_id: str) -> CommandOutputOut:
    ref = jobs.JobRef.from_dict(dict(job_ref))
    computer = await get_computer(computer_id)
    async with computer_jobs_runtime(computer) as runtime:
        if runtime is None:
            return CommandOutputOut(running=False)
        states = await jobs.read_job_states(runtime.exec, [ref], tail_bytes=TAIL_BYTES + 1)
    state = states[ref.command_id]
    output, truncated = _from_a_line_start(state.tail)
    return CommandOutputOut(
        running=state.running,
        output=await _redacted(output, owner_id, computer),
        truncated=truncated,
    )


def _from_a_line_start(tail: str) -> tuple[str, bool]:
    """The tail without the line its start cuts, and whether it was cut.
    Dropping that line also keeps out the end of a secret whose start was
    cut off, which no redaction would match. The read asks for a byte more
    than it shows, so a log of just that size is known to be whole."""
    if len(tail.encode("utf-8", "surrogateescape")) <= TAIL_BYTES:
        return tail, False
    # A progress bar redraws one line with carriage returns, so either ends a
    # line; one longer than the whole read has no part safe to show.
    cut = _LINE_END.search(tail)
    return (tail[cut.end():] if cut else ""), True


async def _redacted(
    output: str, owner_id: str, computer: Optional[Mapping[str, Any]]
) -> str:
    """``output`` without the secrets of the thread's owner, nor of the
    computer's, whose environment a call run on a shared one prints from. The
    log may stop inside one the command is still writing."""
    if not output:
        return output
    secrets = await get_vault_secrets_of(
        [owner_id, str((computer or {}).get("user_id") or owner_id)]
    )
    return get_redactor().redact_excerpt(output, secrets)
