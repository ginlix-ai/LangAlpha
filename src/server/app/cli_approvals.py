"""What a computer's ``la`` waits on the user to approve, and the answer.

A person's surface: only a signed-in session (or the server's own call)
lists or answers these, never a token, since an agent approving its own
requests would defeat them. The request waiting on an answer is held by
``dependencies.cli_approval``; answering here releases it.

A request for a secret is answered with its value, which is saved to the
vault before the request is approved, and never with a bare yes, which would
tell the agent a secret was saved that was not.

The server's own call answers none of the requests that write or delete a
secret: as on the vault's own routes, no service changes a user's secrets.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from uuid import UUID

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, StrictBool

from src.server.dependencies.principal import CurrentPrincipal, Principal, forbidden
from src.server.app.errors import SECRET_BODY
from src.server.database.user_vault_secrets import VaultRefusal
from src.server.models.vault import SecretAnswer
from src.server.services import cli_approvals, vault_writes
from src.utils.refusals import refused

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/cli/approvals", tags=["CLI approvals"])

#: The requests whose answer writes or deletes a secret.
_VAULT_ACTIONS = frozenset({cli_approvals.SECRET_REQUEST, "secret_import", "secret_delete"})


class ApprovalDecision(BaseModel):
    approve: StrictBool


def _person(principal: Principal) -> str:
    if not principal.unlimited:
        raise HTTPException(
            status_code=403,
            detail={
                "type": "forbidden_for_token",
                "message": "Only you, signed in to the app, answer what a computer asks",
            },
        )
    return principal.user_id


def _refuse_service(principal: Principal, route: str) -> None:
    if principal.auth == "service":
        refused(
            logger,
            "vault.service_token",
            "service token refused on %s for user %s: only the signed-in user "
            "answers a request that writes or deletes a vault secret",
            route,
            principal.user_id,
            key=(principal.user_id, route),
        )
        raise forbidden("Vault secrets are reached only by the signed-in user")


@router.get("")
async def list_approvals(principal: CurrentPrincipal) -> dict[str, Any]:
    """The requests waiting on the user's answer, oldest first; none, and
    logged, while Redis cannot be read."""
    user_id = _person(principal)
    try:
        waiting = await cli_approvals.pending(user_id)
    except cli_approvals.Unavailable:
        logger.warning("cli approvals not listed (user=%s): Redis unavailable", user_id)
        waiting = []
    return {"approvals": [approval.to_wire() for approval in waiting]}


@contextmanager
def _answering() -> Iterator[None]:
    """The store's refusals of an answer, as the app reads them."""
    try:
        yield
    except cli_approvals.Unknown:
        raise HTTPException(status_code=404, detail="Approval not found") from None
    except cli_approvals.AlreadyDecided:
        raise _refusal(
            409, "approval_decided", "This request was already answered or has expired"
        ) from None
    except cli_approvals.WrongAnswer as e:
        raise _refusal(400, e.kind, str(e)) from None
    except cli_approvals.Unavailable:
        raise _refusal(
            503, "approval_unavailable", "Can't record your answer right now. Try again shortly."
        ) from None
    except VaultRefusal as e:
        raise _refusal(e.status, e.kind, **e.detail()) from None


def _refusal(status: int, kind: str, message: str, **extra: Any) -> HTTPException:
    return HTTPException(status_code=status, detail={"type": kind, "message": message, **extra})


@router.post("/{approval_id}/decision")
async def decide_approval(
    approval_id: UUID, body: ApprovalDecision, principal: CurrentPrincipal
) -> dict[str, Any]:
    user_id = _person(principal)
    with _answering():
        if principal.auth == "service":
            approval = await cli_approvals.get(user_id, str(approval_id))
            if approval is not None and approval.action in _VAULT_ACTIONS:
                _refuse_service(principal, f"{router.prefix}/{{approval_id}}/decision")
        return await cli_approvals.decide(user_id, str(approval_id), approve=body.approve)


@router.post("/{approval_id}/secret", openapi_extra=SECRET_BODY)
async def answer_with_secret(
    approval_id: UUID, body: SecretAnswer, principal: CurrentPrincipal
) -> dict[str, Any]:
    """Save the value the user typed for a computer's request, then approve
    it. The name and description are the request's, never the client's. A
    secret saved under the name since the dialog said "add" is refused
    (``secret_taken``), so the user sees the replacement before it happens."""
    user_id = _person(principal)
    _refuse_service(principal, f"{router.prefix}/{{approval_id}}/secret")
    with _answering():
        approval = await cli_approvals.waiting(user_id, str(approval_id), with_value=True)
        name = approval.summary["target"]["name"]
        description = approval.summary["details"]["description"]
        await vault_writes.save(
            user_id,
            {name: body.value},
            description=description,
            may_replace=(name,) if body.replacing else (),
        )
    try:
        await cli_approvals.decide(user_id, str(approval_id), approve=True, with_value=True)
    except (cli_approvals.Unknown, cli_approvals.AlreadyDecided, cli_approvals.Unavailable):
        # It lapsed or was answered elsewhere while the value was saved; the
        # user typed it on purpose, so it stays.
        logger.info("secret saved for an approval no longer waiting (%s)", approval_id)
        return {"delivered": False}
    return {"delivered": True}
