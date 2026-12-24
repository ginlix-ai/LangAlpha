"""Vault Secrets API Router (Plugins backing store).

CRUD for per-user encrypted secrets, the one vault every workspace of the user
resolves ``${vault:NAME}`` refs against. Convergence after a mutation is
``services/vault_invalidation``.

Endpoints:
- GET    /api/v1/mcp/vault/secrets
- GET    /api/v1/mcp/vault/blueprints
- POST   /api/v1/mcp/vault/secrets
- PUT    /api/v1/mcp/vault/secrets/{name}
- GET    /api/v1/mcp/vault/secrets/{name}/reveal
- DELETE /api/v1/mcp/vault/secrets/{name}
- POST   /api/v1/mcp/vault/import

A person's surface: only a signed-in session reaches it. ``CurrentUserId``
already refuses every token (personal, an outside app's, a computer's), and
the server's own service token too: no service reads or writes a user's
secrets through these routes. The
secrets reach each computer by injection (``computer_manager``'s
``push_user_vault``), not here.
"""

from __future__ import annotations

import logging

from fastapi import APIRouter, Depends, HTTPException

from src.server.services import activity
from src.server.services.activity import Action
from src.server.database.user_vault_secrets import (
    MAX_SECRETS_PER_USER,
    SecretExists,
    SecretLimitReached,
    VaultRefusal,
    create_user_secret,
    get_user_secret_names,
    get_user_secrets,
    reveal_user_secret,
    update_user_secret,
)
from src.server.app.errors import SECRET_BODY
from src.server.models.vault import AppEnvImport, CreateSecretRequest, UpdateSecretRequest
from src.server.services import vault_import, vault_writes
from src.server.services.vault_invalidation import after_secret_change
from src.server.utils.api import (
    CurrentUserId,
    handle_api_exceptions,
    refuse_service_token,
)

logger = logging.getLogger(__name__)

router = APIRouter(
    prefix="/api/v1/mcp",
    tags=["User Vault Secrets"],
    dependencies=[Depends(refuse_service_token)],
)


def _collect_config_blueprints(withheld: frozenset[str]) -> dict[str, dict]:
    """Vault blueprints declared by the enabled builtin MCP servers, by name,
    less those of ``withheld`` servers, which the reader goes without (no
    default, so no caller lists them without asking).

    First-declaration wins on metadata; duplicate blueprint names across
    servers are treated as aliases: the second server's description/docs_url/
    regex are discarded, but its name is appended to `sources` so the UI can
    show which integrations share the credential.
    """
    # `runtime.agent_config` is populated in `lifespan()` at startup.
    from src.server import runtime

    collected: dict[str, dict] = {}
    if runtime.agent_config is None:
        # Startup race: request landed before lifespan completed.
        return collected
    for server in runtime.agent_config.mcp.servers:
        if not server.enabled or server.name in withheld:
            continue
        for bp in server.vault_blueprints:
            entry = collected.get(bp.name)
            if entry is None:
                collected[bp.name] = {
                    "name": bp.name,
                    "label": bp.label,
                    "description": bp.description,
                    "docs_url": bp.docs_url,
                    "regex": bp.regex,
                    "sources": [server.name],
                }
            else:
                entry["sources"].append(server.name)
    return collected


@router.get("/vault/secrets")
@handle_api_exceptions("list user vault secrets", logger)
async def list_secrets(user_id: CurrentUserId):
    secrets = await get_user_secrets(user_id)
    return {
        "secrets": secrets,
        "remaining_slots": max(0, MAX_SECRETS_PER_USER - len(secrets)),
    }


@router.get("/vault/blueprints")
@handle_api_exceptions("list user vault blueprints", logger)
async def list_blueprints(user_id: CurrentUserId):
    """The 'recommended but not yet set' credential list.

    Config blueprints (builtin MCP servers, less those the user goes
    without, ``mcp_audience``) plus every enabled plugin's declared
    ``ai.langalpha`` secrets, minus what the vault already holds. First
    declaration wins on metadata; later declarers just extend ``sources``.
    """
    from src.server.database.plugins import list_plugins
    from src.server.database.user_vault_secrets import get_user_secret_names
    from src.server.services.mcp_audience import withheld_for
    from src.server.services.plugins.extension import NAMESPACE, parse_extension
    from src.server.services.plugins.manifest import manifest_extension

    existing_names = await get_user_secret_names(user_id)
    remaining_slots = max(0, MAX_SECRETS_PER_USER - len(existing_names))

    collected = _collect_config_blueprints((await withheld_for(user_id)).names)
    for plugin in await list_plugins(user_id):
        if not plugin["enabled"]:
            continue
        extension = parse_extension(
            manifest_extension(plugin.get("manifest") or {}, NAMESPACE)
        )
        for secret in extension.secrets:
            sources = sorted({b.server for b in secret.bind}) or [plugin["name"]]
            entry = collected.get(secret.name)
            if entry is None:
                collected[secret.name] = {
                    "name": secret.name,
                    "label": secret.label,
                    "description": secret.description,
                    "docs_url": secret.docs_url,
                    "regex": secret.regex,
                    "sources": sources,
                    "plugin_name": plugin["name"],
                }
            else:
                entry["sources"] = sorted(set(entry["sources"]) | set(sources))

    blueprints = [
        bp for name, bp in collected.items() if name not in existing_names
    ]
    return {"blueprints": blueprints, "remaining_slots": remaining_slots}


@router.post("/vault/secrets", status_code=201, openapi_extra=SECRET_BODY)
@handle_api_exceptions("create user vault secret", logger)
async def create_secret(body: CreateSecretRequest, user_id: CurrentUserId):
    try:
        await create_user_secret(user_id, body.name, body.value, body.description)
    except SecretExists as e:
        raise HTTPException(
            status_code=409,
            detail={"code": "secret_exists", "message": str(e), "name": body.name},
        ) from e
    except SecretLimitReached as e:
        raise _refused(e) from e

    await after_secret_change(user_id, body.name)
    activity.record(
        user_id, Action.SECRET_CREATED, resource=("vault_secret", body.name),
        detail={"name": body.name},
    )
    return {"name": body.name}


@router.put("/vault/secrets/{name}", openapi_extra=SECRET_BODY)
@handle_api_exceptions("update user vault secret", logger)
async def update_secret(name: str, body: UpdateSecretRequest, user_id: CurrentUserId):
    found = await update_user_secret(
        user_id, name, value=body.value, description=body.description
    )
    if not found:
        raise HTTPException(status_code=404, detail="Secret not found")

    await after_secret_change(user_id, name, value_changed=body.value is not None)
    if body.value is not None:
        activity.record(
            user_id, Action.SECRET_REPLACED, resource=("vault_secret", name),
            detail={"name": name},
        )
    return {"name": name}


@router.get("/vault/secrets/{name}/reveal")
@handle_api_exceptions("reveal user vault secret", logger)
async def reveal_secret(name: str, user_id: CurrentUserId):
    value = await reveal_user_secret(user_id, name)
    if value is None:
        raise HTTPException(status_code=404, detail="Secret not found")
    return {"value": value}


@router.delete("/vault/secrets/{name}")
@handle_api_exceptions("delete user vault secret", logger)
async def delete_secret(name: str, user_id: CurrentUserId):
    if not await vault_writes.delete(user_id, name):
        raise HTTPException(status_code=404, detail="Secret not found")
    return {"ok": True}


@router.post("/vault/import", openapi_extra=SECRET_BODY)
@handle_api_exceptions("import user vault secrets", logger)
async def import_secrets(body: AppEnvImport, user_id: CurrentUserId):
    """A .env file's variables saved as secrets; ``dry_run`` answers with
    what would be saved, which names replace a saved value, and the room left,
    so the user can pick fewer when the vault can't take them all. ``replacing``
    holds the import to the replacements that preview showed (``secret_taken``)."""
    try:
        plan = vault_import.plan_import(body)
        if body.dry_run:
            held = await get_user_secret_names(user_id)
            return {
                "secrets": vault_import.preview(held, plan),
                "skipped": plan.skipped,
                "remaining_slots": max(0, MAX_SECRETS_PER_USER - len(held)),
            }
        saved = await vault_writes.save(user_id, plan.secrets, may_replace=body.replacing)
    except VaultRefusal as e:
        raise _refused(e) from e
    return {**saved, "skipped": plan.skipped}


def _refused(e: VaultRefusal) -> HTTPException:
    return HTTPException(status_code=e.status, detail={"code": e.kind, **e.detail()})
