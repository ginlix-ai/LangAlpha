"""A vault write and what follows it: the database write, then convergence
(``vault_invalidation``), then the activity log, so every door does all three
the same way. The Secrets page's own create and edit keep their stricter
writes (a taken name refused, a description changed alone)."""

from __future__ import annotations

from collections.abc import Collection

from src.server.database.user_vault_secrets import delete_user_secret, put_user_secrets
from src.server.services import activity
from src.server.services.activity import Action
from src.server.services.vault_invalidation import after_secret_change, after_secrets_changed


async def save(
    user_id: str,
    secrets: dict[str, str],
    *,
    description: str = "",
    replace: bool = True,
    may_replace: Collection[str] | None = None,
) -> dict[str, list[str]]:
    """Create or replace each secret, all or none; without ``replace``, a name
    already held is left as it is. With ``may_replace``, only those held names
    are replaced (``put_user_secrets``).

    Raises:
        SecretTaken: a held name would be replaced that ``may_replace`` lacks.
        SecretLimitReached: the new names would take the vault past the cap.
    """
    created, replaced = await put_user_secrets(
        user_id, secrets, description, replace=replace, may_replace=may_replace
    )
    await after_secrets_changed(user_id, [*created, *replaced])
    for action, names in ((Action.SECRET_CREATED, created), (Action.SECRET_REPLACED, replaced)):
        for name in names:
            _record(user_id, action, name)
    return {"created": created, "replaced": replaced}


async def delete(user_id: str, name: str, *, written: str | None = None) -> bool:
    """False when there was no such secret, or, with ``written``, when it was
    saved again since that write."""
    if not await delete_user_secret(user_id, name, written=written):
        return False
    await after_secret_change(user_id, name)
    _record(user_id, Action.SECRET_DELETED, name)
    return True


def _record(user_id: str, action: Action, name: str) -> None:
    activity.record(user_id, action, resource=("vault_secret", name), detail={"name": name})
