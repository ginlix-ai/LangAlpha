"""``la message targets``: where ``send_message`` can reach people, for the
turn whose command asks (``services.message_targets``).

The turn is the one the command filed (``CliCall``): its main agent's, since
a subagent sends nothing, and never one in a shared workspace, as ``la
<app>`` holds it. A person's command, or one run outside any turn, is
answered for no conversation. Every agent may ask, whatever features the
deployment has on: what a section needs is checked where it is built.
"""

from __future__ import annotations

from fastapi import APIRouter, Request

from src.server.app.app_cli import refuse_unless_senders_main
from src.server.dependencies.principal import ReadPrincipal, filed_call
from src.server.services import message_targets

router = APIRouter(prefix="/api/v1/message-targets", tags=["Messaging"])


@router.get("")
async def list_targets(request: Request, principal: ReadPrincipal) -> dict[str, str]:
    call = filed_call(request.scope)
    if call is not None and call.thread_id is not None:
        await refuse_unless_senders_main(call, "`la message targets`")
    asker = message_targets.Asker(
        user_id=principal.user_id,
        thread_id=call.thread_id if call else None,
        run_id=call.run_id if call else None,
        platform=call.platform if call else None,
    )
    return {"text": await message_targets.listing(asker)}
