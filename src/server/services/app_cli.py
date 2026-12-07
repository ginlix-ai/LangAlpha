"""``la <app>``: a command the messaging service runs for the agent, in one
messaging app.

The service owns every app's commands, their help and their output, and
answers an app it has none for; this server only ties a command to the turn
whose Bash call ran it and hands back what the service printed. Every
failure on the way comes back as a command that failed, with the reason on
stderr, so the agent reads it as it reads any other command's.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import httpx

from src.tools.messaging import tools as messaging

logger = logging.getLogger(__name__)

#: The word in a command's arguments that tells it to read its stdin.
STDIN_WORD = "-"

#: A write to the app, plus a file the service fetches from the workspace to post.
_TIMEOUT = httpx.Timeout(90.0, connect=5.0)

#: What a command that may have run is told, whatever stopped the answer.
_UNKNOWN = (
    "Whether the command took effect is unknown. Do not run it again; "
    "tell the user it couldn't be confirmed."
)


@dataclass(frozen=True)
class Turn:
    """The turn a command ran in, as its Bash call filed it."""

    user_id: str
    thread_id: str
    run_id: str | None
    workspace_id: str | None
    platform: str | None
    call_id: str | None


def failed(message: str) -> dict[str, Any]:
    """A command that failed with ``message`` on stderr."""
    return {"exit_code": 1, "stdout": "", "stderr": f"{message}\n"}


def _output(data: dict[str, Any]) -> dict[str, Any] | None:
    """The service's answer as a command's output, or None when it is not one."""
    code, stdout, stderr = data.get("exit_code"), data.get("stdout"), data.get("stderr")
    if isinstance(code, bool) or not isinstance(code, int) or not 0 <= code <= 255:
        return None
    if not isinstance(stdout, str) or not isinstance(stderr, str):
        return None
    return {"exit_code": code, "stdout": stdout, "stderr": stderr}


def path(app: str) -> str:
    """Where the messaging service takes ``app``'s commands."""
    return f"/agent/apps/{app}/cli"


async def run(app: str, turn: Turn, argv: Sequence[str], stdin: str | None) -> dict[str, Any]:
    """Run ``argv`` (the words after ``la <app>``) on the messaging service
    for ``turn``. ``stdin`` goes only with a lone ``-`` among the words, the
    one form that reads it."""
    body = {
        "argv": list(argv),
        "stdin": stdin if STDIN_WORD in argv else None,
        "thread_id": turn.thread_id,
        "run_id": turn.run_id,
        "workspace_id": turn.workspace_id,
        "turn_platform": turn.platform,
        "call_id": turn.call_id,
    }
    try:
        data = await messaging.gateway_call(
            "POST", path(app), user_id=turn.user_id, timeout=_TIMEOUT, body=body
        )
    except messaging.GatewayError as e:
        if e.delivered_unknown:
            return failed(f"{e.message} {_UNKNOWN}")
        return failed(f"{e.message} The command did not run.")
    output = _output(data)
    if output is None:
        logger.warning(
            "[app_cli] messaging service answer is not a command's output: keys=%s",
            sorted(data),
        )
        return failed(f"The messaging service sent an answer that could not be read. {_UNKNOWN}")
    return output
