"""The vault: a secret asked for, a .env file imported, a secret deleted."""

from __future__ import annotations

from pathlib import PurePosixPath

from fastapi import HTTPException, Request
from pydantic import BaseModel

from src.server.database.user_vault_secrets import (
    check_room,
    get_user_secret_meta,
    get_user_secret_names,
)
from src.server.dependencies.cli_approval import core
from src.server.dependencies.cli_approval.core import Ask, _ask
from src.server.dependencies.principal import CliCall, Principal
from src.server.models.vault import CliEnvImport, SecretAsk
from src.server.services import cli_approvals as store
from src.server.services import vault_import


async def secret_request(
    request: Request, principal: Principal, name: str, body: SecretAsk
) -> None:
    """Before a computer's agent is told a secret it asked for is saved. The
    request is approved only by the app's answer, which saves the value
    first, so the route returns once the vault holds it."""

    async def build(call: CliCall | None) -> Ask:
        names = await get_user_secret_names(principal.user_id)
        check_room(names, [name])
        return _ask(
            store.SECRET_REQUEST,
            path={"name": name},
            body=body,
            # Shown only: the same request asks once whether or not the
            # secret exists by the time it is sent again.
            target={"name": name, "exists": name in names},
            details={"description": body.description, "reason": body.reason},
            waiting=f"enter {name}",
            declined=f"entering {name}",
        )

    await core.gate(request, principal, build)


class _ImportIntent(BaseModel):
    """What an import is for, with each value only as its keyed fingerprint."""

    source: str
    reason: str
    secrets: dict[str, str]


async def secret_import(
    request: Request, principal: Principal, body: CliEnvImport, plan: vault_import.EnvPlan
) -> None:
    """Before a computer's agent saves a .env file's variables as secrets. The
    user sees every name, and which ones replace a saved value, never a value."""

    async def build(call: CliCall | None) -> Ask:
        held = await get_user_secret_names(principal.user_id)
        check_room(held, plan.secrets)
        intent = _ImportIntent(
            source=body.source,
            reason=body.reason,
            secrets=vault_import.fingerprints(plan.secrets),
        )
        return _ask(
            "secret_import",
            body=intent,
            target={"secrets": vault_import.preview(held, plan)},
            details={"source": body.source, "reason": body.reason, "skipped": plan.skipped},
            waiting="approve the import",
            declined=f"importing {PurePosixPath(body.source).name or 'the file'}",
        )

    await core.gate(request, principal, build)


async def secret_delete(request: Request, principal: Principal, name: str) -> str | None:
    """Asks whenever called. The secret's last write is what the OK is for, so
    one saved again while an approval waits untaken needs a new OK. Returns
    that write's ``updated_at`` for the route to delete only it (None when
    nothing was asked).

    Raises:
        HTTPException: 404 when there is no such secret, before asking or
            after the OK, so a secret made under the name later is never the
            one deleted.
    """
    approved: str | None = None

    async def build(call: CliCall | None) -> Ask:
        nonlocal approved
        written = {s["name"]: s["updated_at"] for s in await get_user_secret_meta(principal.user_id)}
        if name not in written:
            raise HTTPException(status_code=404, detail="Secret not found")
        approved = written[name]
        return _ask(
            "secret_delete",
            path={"name": name},
            target={"name": name},
            details={},
            acts_on={"updated_at": approved},
            declined=f"deleting {name}",
        )

    await core.gate(request, principal, build)
    # The gate's last build matched the approved digest, so this is the write
    # the user said yes to.
    return approved
