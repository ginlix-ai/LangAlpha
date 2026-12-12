"""How a tunneled machine's helper says what is wrong, and what its owner
asks of it.

Endpoints:
- POST /api/v1/computers/ssh/tunnels/{tunnel_id}/report (the helper's signed
  failure report; the tunnel's own key is the credential)
- POST /api/v1/computers/{computer_id}/ssh/diagnostics (the owner's ask)
- GET  /api/v1/computers/{computer_id}/ssh/diagnostics (what came back)
- PUT  /api/v1/computers/{computer_id}/ssh/keep-awake (the owner's choice)

A helper whose tunnel cannot come up has no control channel to say why, so
it reports over HTTPS instead (``helper/contract/report``), signed with the
key its tunnel logs in with. The owner's asks go the other way: each is
written to the tunnel's row and the gateway is kicked to send what the row
now says over the control channel, where the helper's answer comes back and
is stored for these routes to read.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import logging
import re
import time
import uuid

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from cryptography.hazmat.primitives.asymmetric.utils import encode_dss_signature
from cryptography.hazmat.primitives.serialization import load_ssh_public_key
from fastapi import APIRouter, HTTPException, Request, Response
from pydantic import ValidationError
from starlette.requests import ClientDisconnect

from src.config.product import get_product
from src.server.app import computers
from src.server.contracts import tunnel_health
from src.server.database import ssh_tunnel_health as health_db
from src.server.database import ssh_tunnels as tunnels_db
from src.server.models.computer_ssh import (
    ComputerSSHDiagnostics,
    ComputerSSHDiagnosticsAsked,
    ComputerSSHDiagnosticsRequest,
    ComputerSSHKeepAwakeRequest,
)
from src.server.services.ssh_tunnel_reach import not_connected_for, tunnel_of
from src.server.utils.api import CurrentUserId
from src.utils.cache.throttle import throttle

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/computers", tags=["Computers"])

# Far past any report a helper sends: a few fields and its checks, never logs.
_MAX_REPORT_BODY = 16 * 1024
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


def _signed(tunnel_id: str, timestamp: str, body: bytes) -> bytes:
    """The text a report's signature covers: the tunnel id, the timestamp
    and the body's SHA-256 in lowercase hex, joined by newlines with none
    after the last (``helper/contract/report``)."""
    return f"{tunnel_id}\n{timestamp}\n{hashlib.sha256(body).hexdigest()}".encode()


# SSH's ECDSA hashes with the size its curve names (RFC 5656 section 6.2.1).
_ECDSA_HASHES = {
    "secp256r1": hashes.SHA256,
    "secp384r1": hashes.SHA384,
    "secp521r1": hashes.SHA512,
}


def _ecdsa_der(blob: bytes) -> bytes | None:
    """An SSH ECDSA signature blob, ``r`` and ``s`` each an mpint (RFC 5656
    section 3.1.2), as the DER that ``cryptography`` verifies; None for one
    that is not exactly two."""
    values = []
    rest = blob
    for _ in range(2):
        if len(rest) < 4:
            return None
        size = int.from_bytes(rest[:4], "big")
        if len(rest) < 4 + size:
            return None
        values.append(int.from_bytes(rest[4 : 4 + size], "big"))
        rest = rest[4 + size :]
    return None if rest else encode_dss_signature(*values)


def _verified(public_key: str, signature: bytes, signed: bytes) -> bool:
    """Whether *signature*, as SSH encodes it for the key's type, is the
    tunnel key's over *signed*: an Ed25519 key's raw 64 bytes, or for an
    ECDSA key (a helper makes P-384 ones) its blob of ``r`` and ``s``."""
    try:
        key = load_ssh_public_key(public_key.encode())
    except (ValueError, TypeError):
        return False
    try:
        if isinstance(key, Ed25519PublicKey):
            key.verify(signature, signed)
        elif isinstance(key, ec.EllipticCurvePublicKey) and key.curve.name in _ECDSA_HASHES:
            der = _ecdsa_der(signature)
            if der is None:
                return False
            key.verify(der, signed, ec.ECDSA(_ECDSA_HASHES[key.curve.name]()))
        else:
            return False
    except (InvalidSignature, ValueError):
        return False
    return True


async def _report_body(request: Request) -> bytes:
    too_large = HTTPException(status_code=413, detail="The report is too large.")
    declared = request.headers.get("content-length", "")
    if declared.isdigit() and int(declared) > _MAX_REPORT_BODY:
        raise too_large
    body = bytearray()
    try:
        async for chunk in request.stream():
            body += chunk
            if len(body) > _MAX_REPORT_BODY:
                raise too_large
    except ClientDisconnect:
        raise HTTPException(status_code=400, detail="The report was cut off.") from None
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
    if public_key is None or not _verified(
        public_key, signature, _signed(tunnel_id, timestamp, body)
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
        report = tunnel_health.HelperReport.model_validate_json(body)
    except ValidationError:
        raise HTTPException(status_code=400, detail="The body is not a report.") from None
    if not await health_db.record_report(canonical, report):
        raise refused  # the tunnel was removed meanwhile
    failed = sorted(check.name for check in report.checks if not check.ok)
    logger.info(
        "Tunnel %s reported its failure: checks failed %s", canonical, failed or "none"
    )
    return Response(status_code=204)


async def _owned_tunnel(computer_id: str, user_id: str, *, does: str) -> str:
    """The tunnel of the user's computer; 409 for one reached directly, which
    *does* says cannot be done."""
    tunnel_id = tunnel_of(await computers._owned_computer(computer_id, user_id))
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
