"""How a tunneled machine's helper says what is wrong, and what its owner
asks of it.

Endpoints:
- POST /api/v1/computers/ssh/tunnels/{tunnel_id}/report (the helper's signed
  failure report; the tunnel's own key is the credential)
- POST /api/v1/computers/{computer_id}/ssh/diagnostics (the owner's ask)
- GET  /api/v1/computers/{computer_id}/ssh/diagnostics (what came back)
- PUT  /api/v1/computers/{computer_id}/ssh/keep-awake (the owner's choice)
- PATCH /api/v1/computers/{computer_id}/ssh/limits (the owner's choice)
- PUT  /api/v1/computers/{computer_id}/ssh/helper-updates (the owner's choice)

A helper whose tunnel cannot come up has no control channel to say why, so
it reports over HTTPS instead (``helper/contract/report``), signed with the
key its tunnel logs in with. The owner's asks go the other way: each is
written to the tunnel's row and the gateway is kicked to send what the row
now says over the control channel, where the helper's answer comes back and
is stored for these routes to read.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import logging
import re
import time
import uuid

from fastapi import APIRouter, HTTPException, Request, Response
from pydantic import ValidationError
from starlette.requests import ClientDisconnect

from src.config.product import get_product
from src.server.app import computers
from src.server.contracts import tunnel_health
from src.server.database import helper_updates
from src.server.database import ssh_tunnel_health as health_db
from src.server.database import ssh_tunnels as tunnels_db
from src.server.models.computer_ssh import (
    ComputerLimits,
    ComputerSSHDiagnostics,
    ComputerSSHDiagnosticsAsked,
    ComputerSSHDiagnosticsRequest,
    ComputerSSHHelperUpdatesRequest,
    ComputerSSHKeepAwakeRequest,
    HelperReport,
)
from src.server.ports.thread_lifecycle_feed import publish_user_event
from src.server.services import computer_limits
from src.server.services.ssh_tunnel_status import HEALTH_EVENT
from src.server.services.ssh_tunnel_report import signed_text, verifies
from src.server.services.ssh_tunnel_reach import not_connected_for, tunnel_of
from src.server.utils.api import CurrentUserId
from src.utils.cache.throttle import throttle

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/computers", tags=["Computers"])

# Far past any report a helper sends: a few fields and its checks, never logs.
_MAX_REPORT_BODY = 16 * 1024
# The body is read before its signature can be checked, so a caller that
# stalls it is cut off rather than holding the request open.
_REPORT_BODY_TIMEOUT_S = 10.0
# A report's timestamp may be this far from the server's clock, either way.
_MAX_SKEW_S = 300
# Unix seconds; ASCII digits only, which str.isdigit is not.
_TIMESTAMP = re.compile(r"[0-9]{1,12}")
# A helper reports every ten minutes while its tunnel keeps failing, so more
# than one a minute is a flood, refused before the database is asked.
_REPORT_WINDOW_S = 60
# Each ask has the machine run its network checks and write the answer, so
# one per tunnel this often, the client polling for its answer in between.
_ASK_WINDOW_S = 10


async def _report_body(request: Request) -> bytes:
    too_large = HTTPException(status_code=413, detail="The report is too large.")
    declared = request.headers.get("content-length", "")
    if declared.isdigit() and int(declared) > _MAX_REPORT_BODY:
        raise too_large
    body = bytearray()
    try:
        async with asyncio.timeout(_REPORT_BODY_TIMEOUT_S):
            async for chunk in request.stream():
                body += chunk
                if len(body) > _MAX_REPORT_BODY:
                    raise too_large
    except ClientDisconnect:
        raise HTTPException(status_code=400, detail="The report was cut off.") from None
    except TimeoutError:
        raise HTTPException(status_code=408, detail="The report took too long to send.") from None
    return bytes(body)


@router.post("/ssh/tunnels/{tunnel_id}/report", status_code=204)
async def report_tunnel_failure(tunnel_id: str, request: Request) -> Response:
    """A helper's report that its tunnel has failed to come up, with its checks.

    No user signs in: the signature, by the tunnel's own key over the
    tunnel id, ``X-Helper-Timestamp`` and the body's SHA-256, is the
    credential, checked against the key the tunnel logs in with. 401 for a
    signature that does not verify (or a tunnel there is not), 400 for a
    timestamp more than 5 minutes off or a body that is not a report, 429 for
    a second report within a minute. The machine's health then reads
    ``blocked`` when its checks show the gateway unreachable, else ``failing``.
    """
    refused = HTTPException(status_code=401, detail="The report's signature does not verify.")
    timestamp = request.headers.get("x-helper-timestamp", "").strip()
    try:
        signature = base64.b64decode(
            request.headers.get("x-helper-signature", ""), validate=True
        )
        canonical = str(uuid.UUID(tunnel_id))
    except (binascii.Error, ValueError):
        raise refused from None
    if not _TIMESTAMP.fullmatch(timestamp):
        raise HTTPException(status_code=400, detail="The report's timestamp is missing.")
    if abs(time.time() - int(timestamp)) > _MAX_SKEW_S:
        raise HTTPException(
            status_code=400,
            detail="The report's timestamp is more than 5 minutes off this server's clock.",
        )
    body = await _report_body(request)
    public_key = await health_db.tunnel_public_key(canonical)
    if public_key is None or not verifies(
        public_key, signature, signed_text(tunnel_id, timestamp, body)
    ):
        raise refused
    # Counted only once signed, so nobody who merely knows the tunnel's id can
    # use up its reports; a forged one costs one read of the key by its id.
    if not await throttle(f"ssh_tunnel_report:{canonical}", 1, _REPORT_WINDOW_S):
        raise HTTPException(
            status_code=429,
            detail="A report from this tunnel came within the last minute.",
            headers={"Retry-After": str(_REPORT_WINDOW_S)},
        )
    try:
        report = HelperReport.model_validate_json(body)
    except ValidationError:
        raise HTTPException(status_code=400, detail="The body is not a report.") from None
    owner = await health_db.record_report(canonical, report.model_dump(mode="json"))
    if owner is None:
        raise refused  # the tunnel was removed meanwhile
    # A machine already stopped makes no status event, so an open view of it
    # would show the report only at its next read: its owner's feed says so.
    await publish_user_event(owner, {"type": HEALTH_EVENT})
    failed = sorted(check.name for check in report.checks if not check.ok)
    logger.info(
        "Tunnel %s reported its failure: checks failed %s", canonical, failed or "none"
    )
    return Response(status_code=204)


async def _owned_tunnel(computer_id: str, user_id: str, *, does: str) -> str:
    """The tunnel of the user's computer; 409 for one reached directly, which
    *does* says cannot be done."""
    tunnel_id = tunnel_of(await computers.owned_computer(computer_id, user_id))
    if not tunnel_id:
        raise HTTPException(
            status_code=409,
            detail=f"Only a machine that connects through a tunnel can {does}.",
        )
    return tunnel_id


@router.post(
    "/{computer_id}/ssh/diagnostics",
    response_model=ComputerSSHDiagnosticsAsked,
    status_code=202,
)
async def ask_for_diagnostics(
    computer_id: str, body: ComputerSSHDiagnosticsRequest, x_user_id: CurrentUserId
):
    """Ask the machine's helper for its checks, and with ``logs`` its last log
    lines, which only the machine's owner may ask for.

    Answers the ask's id at once; the helper's answer lands on ``GET`` with
    the same id, which the client polls for. 409, with why in one sentence,
    when the machine is not connected or its connection takes no asks.
    """
    tunnel_id = await _owned_tunnel(computer_id, x_user_id, does="send diagnostics")
    down, row = await tunnels_db.computer_tunnel(computer_id, tunnel_id)
    if down or not (row and row.get("live")):
        raise HTTPException(status_code=409, detail=str(not_connected_for(row)))
    if row.get("health") != tunnel_health.CONNECTED:
        raise HTTPException(
            status_code=409,
            detail=(
                f"The machine connects without {get_product().name}'s helper, or with "
                "one too old to send diagnostics."
            ),
        )
    if not await throttle(f"ssh_tunnel_diagnostics:{tunnel_id}", 1, _ASK_WINDOW_S):
        raise HTTPException(
            status_code=429,
            detail="Diagnostics were asked of this machine a moment ago.",
            headers={"Retry-After": str(_ASK_WINDOW_S)},
        )
    asked = str(uuid.uuid4())
    if not await health_db.ask_diagnostics(tunnel_id, asked, logs=body.logs):
        raise HTTPException(status_code=409, detail=str(not_connected_for(None)))
    logger.info(
        "Asked tunnel %s for diagnostics %s (logs: %s)", tunnel_id, asked, body.logs
    )
    return ComputerSSHDiagnosticsAsked(id=asked)


@router.get("/{computer_id}/ssh/diagnostics", response_model=ComputerSSHDiagnostics)
async def get_diagnostics(computer_id: str, x_user_id: CurrentUserId):
    """The diagnostics the machine's helper last sent back; 404 before any,
    and while an ask since is unanswered."""
    tunnel_id = await _owned_tunnel(computer_id, x_user_id, does="send diagnostics")
    found = await health_db.get_diagnostics(tunnel_id)
    if found is None:
        raise HTTPException(status_code=404, detail="No diagnostics yet.")
    stored = found["diagnostics"] or {}
    return ComputerSSHDiagnostics(
        id=stored.get("id"),
        collected_at=found["diagnostics_at"],
        checks=stored.get("checks") or [],
        log_tail=stored.get("log_tail"),
    )


@router.put("/{computer_id}/ssh/keep-awake", status_code=204)
async def set_keep_awake(
    computer_id: str, body: ComputerSSHKeepAwakeRequest, x_user_id: CurrentUserId
) -> Response:
    """Whether the machine is kept awake while plugged in, so the agent can
    reach it. The person's to make, so a computer's own token is refused. A
    machine's choice: every computer on its tunnel shares it, and
    its helper is sent it at once when connected, else at its next connect.
    409 for a machine reached directly, which has no helper to keep it so.
    """
    tunnel_id = await _owned_tunnel(computer_id, x_user_id, does="be kept awake")
    if not await health_db.set_keep_awake(tunnel_id, body.keep_awake):
        raise HTTPException(
            status_code=409, detail="This machine's connection was removed."
        )
    return Response(status_code=204)


@router.patch("/{computer_id}/ssh/limits", response_model=ComputerLimits)
async def change_limits(
    computer_id: str, body: ComputerLimits, x_user_id: CurrentUserId
) -> ComputerLimits:
    """The most of the machine the agent may use. A limit left out stays as it
    is, and null lifts one. The person's to make, so a computer's own token is
    refused. A machine's choice: every computer on its tunnel shares it.

    The machine takes them before this answers, its running work included:
    work over a new memory limit is ended. 409 for a machine that cannot be
    limited, or that did not take these, which then keeps the ones it had, and
    503 for one that is not connected.
    """
    computer = await computers.owned_computer(computer_id, x_user_id)
    if not computer_limits.available(computer):
        raise HTTPException(status_code=409, detail="This computer can't be limited.")
    changes = body.model_dump(exclude_unset=True)
    async with computers._computer_action_errors("limit", computer_id):
        try:
            limits = await computer_limits.change(computer, changes)
        except computer_limits.LimitsRefused:
            raise HTTPException(
                status_code=409, detail="This machine's Linux can't set these limits."
            ) from None
    if limits is None:
        raise HTTPException(status_code=409, detail="This machine's connection was removed.")
    logger.info(f"Changed computer {computer_id} limits by {changes} for user {x_user_id}")
    await publish_user_event(x_user_id, {"type": HEALTH_EVENT})
    return limits


@router.put("/{computer_id}/ssh/helper-updates", status_code=204)
async def set_helper_updates(
    computer_id: str, body: ComputerSSHHelperUpdatesRequest, x_user_id: CurrentUserId
) -> Response:
    """Whether this server updates the machine's standalone Linux helper. The
    person's to make, so a computer's own token is refused. Turned on, a
    helper that is behind is updated once the machine is next quiet. 409 for
    a machine reached directly, which has no helper.
    """
    tunnel_id = await _owned_tunnel(computer_id, x_user_id, does="have its helper updated")
    if not await helper_updates.set_auto_update(tunnel_id, body.auto_update):
        raise HTTPException(
            status_code=409, detail="This machine's connection was removed."
        )
    return Response(status_code=204)
