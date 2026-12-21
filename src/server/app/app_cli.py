"""``la <app>`` (``la slack`` and the like): what the agent runs, from its Bash
tool, to act in a messaging app, in the chat its turn came from.

Only a computer's own command reaches it, tied to the turn whose call ran
it: the messaging service acts for that conversation, so a command that
names none, or comes from a subagent, which never talks to the user, is
refused here. The words after ``la <app>`` pass through unread
(``services.app_cli``), and which apps have commands is the messaging
service's to say, so any well-formed app name is passed on.
"""

from __future__ import annotations

import logging
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path, Request
from pydantic import BaseModel, Field

from src.server.database import turn_targets
from src.server.dependencies.principal import (
    CliCall,
    Principal,
    computer_call,
    forbidden,
    require_scopes,
)
from src.server.services import app_cli
from src.config.settings import channel_gateway_configured

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/apps", tags=["Apps"])

#: What the CLI reads of its stdin for a command, 64 KB.
MAX_STDIN = 64 * 1024

#: A messaging app's name, as ``la <app>`` gives it.
APP_PATTERN = r"^[a-z][a-z0-9-]{0,31}$"

_Word = Annotated[str, Field(max_length=8192)]


class AppCommand(BaseModel):
    #: Everything after ``la <app>``, as typed.
    argv: list[_Word] = Field(max_length=256)
    #: The command's stdin, sent only when ``argv`` holds a lone ``-``.
    stdin: str | None = Field(default=None, max_length=MAX_STDIN)


class AppCommandOutput(BaseModel):
    exit_code: int
    stdout: str
    stderr: str


async def _in_shared_workspace(call: CliCall) -> bool:
    """As the messaging tools read it: a chat the sender alone owns is not
    for a turn other members steer, and unknown counts as shared. Read by the
    thread too, since a command run on another computer files no workspace."""
    try:
        return await turn_targets.in_shared_workspace(
            workspace_id=call.workspace_id, thread_id=call.thread_id
        )
    except Exception:
        logger.warning("[app_cli] shared workspace check failed", exc_info=True)
        return True


def refuse_unless_main(call: CliCall, name: str) -> None:
    """Refuse ``name``, a command about what the main agent sends, from a
    subagent's turn, which never talks to the user."""
    # The call is whichever one the command names (a sibling's too): a role kept, not a boundary.
    if call.agent != "main":
        raise forbidden(
            f"Only the main agent runs {name}, since it alone talks to the user; "
            "return what you have, and the main agent acts on it",
            "subagent",
        )


async def refuse_unless_senders_main(call: CliCall, name: str) -> None:
    """Refuse ``name``, a command about the sender's own chats, from a turn
    that has none of them: a subagent's, which never talks to the user, and
    one in a shared workspace."""
    refuse_unless_main(call, name)
    if await _in_shared_workspace(call):
        raise forbidden(f"{name} is not available in a shared workspace", "shared_workspace")


@router.post("/{app}/cli", response_model=AppCommandOutput)
async def run_app_command(
    app: Annotated[str, Path(pattern=APP_PATTERN)],
    body: AppCommand,
    request: Request,
    principal: Annotated[Principal, Depends(require_scopes("agent:run"))],
) -> AppCommandOutput:
    """Run one ``la <app>`` command on the messaging service, for the
    conversation whose command it is, and answer with its exit code and
    output. A failure to reach the service is a 200 too: a command that
    failed, saying why."""
    name = f"`la {app}`"
    if principal.computer_id is None:
        raise forbidden(f"{name} runs only as a command inside a computer")
    if not channel_gateway_configured():
        raise HTTPException(
            status_code=503,
            detail={
                "message": f"Messaging is not set up on this server, so {name} has "
                "nothing to act on",
                "type": "not_configured",
            },
        )
    call = computer_call(request.scope)
    # A command filed under its call names its thread; one that names no
    # call, or whose filing is gone, is tied to none.
    if call is None or call.thread_id is None:
        raise forbidden(
            f"This command is tied to no conversation, so {name} has no chat to act "
            "in; run it from the conversation's own Bash tool",
            "no_conversation",
        )
    await refuse_unless_senders_main(call, name)
    turn = app_cli.Turn(
        user_id=principal.user_id,
        thread_id=call.thread_id,
        run_id=call.run_id,
        workspace_id=call.workspace_id,
        platform=call.platform,
        call_id=call.call_id,
    )
    return AppCommandOutput(**await app_cli.run(app, turn, body.argv, body.stdin))
