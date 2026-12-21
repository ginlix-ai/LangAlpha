"""The vault as a computer's ``la`` reaches it: ``la vault``.

An agent reads the names it may use and asks the user for a secret it lacks;
it never sends or reads a value. Its request waits in the app's approval
dialog until the user types the value, which the app's answer saves straight
to the vault (``app.cli_approvals``), so the value reaches neither the
agent's command nor Redis. A delete waits on the user's OK like any other,
and so does an import of a .env file already on the computer, which the user
approves by its names. An import only adds: its values are the agent's to
choose, so it never replaces a secret the user saved, and a key the user
must replace is one they type (``la vault request``).

Only a computer's token reaches these, whatever its scopes, since no scope
grants secrets (``dependencies.principal``); a person uses the app's own
vault routes (``app.user_vault``).
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request

from src.config.cli import CLI_COMMAND
from src.server.app.errors import SECRET_BODY
from src.server.database.user_vault_secrets import (
    MAX_SECRETS_PER_USER,
    VaultRefusal,
    get_user_secret_meta,
    get_user_secret_names,
)
from src.server.dependencies import cli_approval
from src.server.dependencies.principal import (
    CurrentPrincipal,
    ReadPrincipal,
    WorkspaceDeletePrincipal,
    WorkspaceWritePrincipal,
    forbidden,
)
from src.server.models.vault import CliEnvImport, SecretAsk, SecretName
from src.server.services import vault_import, vault_writes
from src.server.services.vault_invalidation import push_secrets


async def _computer(principal: CurrentPrincipal) -> None:
    """Before any scope is read, so a token no scope could let in is told so."""
    if not cli_approval.held_for_approval(principal):
        raise forbidden(f"{CLI_COMMAND} vault runs only on a computer; manage secrets in the app")


router = APIRouter(
    prefix="/api/v1/cli/vault",
    tags=["CLI vault"],
    dependencies=[Depends(_computer)],
)


@contextmanager
def _refusals() -> Iterator[None]:
    try:
        yield
    except VaultRefusal as e:
        raise HTTPException(status_code=e.status, detail={"type": e.kind, **e.detail()}) from None


@router.get("/secrets")
async def list_secrets(principal: ReadPrincipal) -> dict[str, Any]:
    """Names and descriptions, never a value or any part of one."""
    secrets = await get_user_secret_meta(principal.user_id)
    return {
        "secrets": secrets,
        "remaining_slots": max(0, MAX_SECRETS_PER_USER - len(secrets)),
    }


@router.post("/secrets/{name}/request")
async def request_secret(
    name: SecretName, body: SecretAsk, request: Request, principal: WorkspaceWritePrincipal
) -> dict[str, Any]:
    """Held until the user saves the secret in the app, or declines."""
    with _refusals():
        await cli_approval.secret_request(request, principal, name, body)
    # The app's answer pushed the vault from the worker it reached; this one
    # may hold the asking agent's sandbox.
    await push_secrets(principal.user_id)
    return {"name": name}


@router.delete("/secrets/{name}")
async def delete_secret(
    name: str, request: Request, principal: WorkspaceDeletePrincipal
) -> dict[str, Any]:
    approved = await cli_approval.secret_delete(request, principal, name)
    if not await vault_writes.delete(principal.user_id, name, written=approved):
        if name in await get_user_secret_names(principal.user_id):
            raise HTTPException(
                status_code=409,
                detail={
                    "type": "secret_changed",
                    "message": f"{name} was saved again after the user approved deleting it; "
                    "nothing was deleted. Run the command again to ask again.",
                },
            )
        raise HTTPException(status_code=404, detail="Secret not found")
    return {"ok": True}


@router.post("/import", openapi_extra=SECRET_BODY)
async def import_env(
    body: CliEnvImport, request: Request, principal: WorkspaceWritePrincipal
) -> dict[str, Any]:
    """A .env file's variables saved as secrets, once the user approves."""
    user_id = principal.user_id
    with _refusals():
        plan = vault_import.plan_import(body, keep_out=await get_user_secret_names(user_id))
        await cli_approval.secret_import(request, principal, body, plan)
        saved = await vault_writes.save(user_id, plan.secrets, replace=False)
    # Saved by the user while the request waited: theirs stays.
    taken = [
        {"name": name, "reason": "already_saved"}
        for name in plan.secrets
        if name not in saved["created"]
    ]
    return {"created": saved["created"], "skipped": [*plan.skipped, *taken]}
