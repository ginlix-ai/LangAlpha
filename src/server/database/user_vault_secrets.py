"""
Database CRUD for the vault: a user's secrets, shared by all of their workspaces.

Values are encrypted at rest with pgcrypto (pgp_sym_encrypt/decrypt).
Encryption is transparent to callers: functions accept and return plaintext.
"""

import logging
from collections.abc import Collection, Iterable
from typing import Any, ClassVar

from psycopg.rows import dict_row

from src.config.encryption import (
    encryption_configured,
    get_encryption_key as _get_encryption_key,
)
from src.server.database.encrypted_columns import PGP_SYM_OPTIONS
from src.server.database.pool import get_db_connection
from src.server.database.user_lock import lock_user_writes
from src.server.utils.secret_mask import visible_ends

logger = logging.getLogger(__name__)

MAX_SECRETS_PER_USER = 50


class SecretExists(ValueError):
    """The account already holds a secret by this name."""


class VaultRefusal(ValueError):
    """A vault write refused for a reason the caller can act on. Each router
    renders it under its own key for the kind (``code`` or ``type``)."""

    status: ClassVar[int]
    kind: ClassVar[str]

    def detail(self) -> dict[str, Any]:
        return {"message": str(self)}


class SecretLimitReached(VaultRefusal):
    """The vault can't take the new names a write would add."""

    status = 409
    kind = "secret_limit"

    def __init__(self, held: int, adding: int) -> None:
        self.remaining = max(0, MAX_SECRETS_PER_USER - held)
        super().__init__(
            f"The vault holds {held} of its {MAX_SECRETS_PER_USER} secrets, so it "
            f"can't take {adding} more"
        )

    def detail(self) -> dict[str, Any]:
        """What a refusal tells the client, besides its kind."""
        return {"message": str(self), "max": MAX_SECRETS_PER_USER, "remaining_slots": self.remaining}


class SecretTaken(VaultRefusal):
    """A write would replace secrets the user was not shown as replaced: each
    was saved elsewhere after the user looked, so this write must not pass
    for one that adds them."""

    status = 409
    kind = "secret_taken"

    def __init__(self, names: Iterable[str]) -> None:
        self.names = sorted(names)
        super().__init__(
            "Saved since you looked, so this would replace them: " + ", ".join(self.names)
        )

    def detail(self) -> dict[str, Any]:
        return {"message": str(self), "names": self.names}


def check_room(held: Collection[str], names: Iterable[str]) -> None:
    """Raise ``SecretLimitReached`` when writing ``names`` would take a vault
    holding ``held`` past the cap. Replacing a held name takes no room."""
    adding = len(set(names).difference(held))
    if len(held) + adding > MAX_SECRETS_PER_USER:
        raise SecretLimitReached(len(held), adding)


async def get_user_secrets(user_id: str) -> list[dict[str, Any]]:
    """List all secrets for a user (decrypted server-side for masking)."""
    enc_key = _get_encryption_key()
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT user_vault_secret_id, name, description,
                       pgp_sym_decrypt(value, %s) AS plaintext,
                       created_at, updated_at
                FROM user_vault_secrets
                WHERE user_id = %s
                ORDER BY name
                """,
                (enc_key, user_id),
            )
            rows = await cur.fetchall()
            return [
                {
                    "user_vault_secret_id": str(r["user_vault_secret_id"]),
                    "name": r["name"],
                    "description": r["description"] or "",
                    "masked_value": _mask(r["plaintext"]),
                    "created_at": r["created_at"].isoformat(),
                    "updated_at": r["updated_at"].isoformat(),
                }
                for r in rows
            ]


async def get_user_secret_meta(user_id: str) -> list[dict[str, Any]]:
    """Each secret's name, description and times, for a reader that may see
    no part of a value (a computer's ``la``). No decryption."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT name, description, created_at, updated_at
                FROM user_vault_secrets
                WHERE user_id = %s
                ORDER BY name
                """,
                (user_id,),
            )
            rows = await cur.fetchall()
            return [
                {
                    "name": r["name"],
                    "description": r["description"] or "",
                    "created_at": r["created_at"].isoformat(),
                    "updated_at": r["updated_at"].isoformat(),
                }
                for r in rows
            ]


async def reveal_user_secret(user_id: str, name: str) -> str | None:
    """Return the plaintext value of a single secret, or None if not found."""
    enc_key = _get_encryption_key()
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                """
                SELECT pgp_sym_decrypt(value, %s) AS plaintext
                FROM user_vault_secrets
                WHERE user_id = %s AND name = %s
                """,
                (enc_key, user_id, name),
            )
            row = await cur.fetchone()
            return row["plaintext"] if row else None


async def get_user_secrets_decrypted(
    user_id: str, names: Collection[str] | None = None
) -> dict[str, str]:
    """Return {name: plaintext_value} for sandbox injection, or only ``names``.

    The one secret set every consumer reads: the sandbox push decides what a
    server can authenticate with, the redactor what gets scrubbed from output,
    and the two must agree. Each row decrypted is a full S2K derivation, so a
    caller that knows which names it needs (the relay, per request) names
    them rather than paying for the whole vault.
    """
    only = "" if names is None else " AND name = ANY(%s)"
    scope = (user_id,) if names is None else (user_id, list(names))
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            # Without the key, "no secrets" is true only when none is stored.
            # A restored database or a key dropped from the config still holds
            # rows, and reading them as absent would leave the redactor
            # scrubbing nothing, so those fail on the missing key instead.
            if not encryption_configured():
                await cur.execute(
                    f"SELECT 1 FROM user_vault_secrets WHERE user_id = %s{only} LIMIT 1",
                    scope,
                )
                if await cur.fetchone() is None:
                    return {}
            enc_key = _get_encryption_key()
            await cur.execute(
                f"""
                SELECT name, pgp_sym_decrypt(value, %s) AS plaintext
                FROM user_vault_secrets
                WHERE user_id = %s{only}
                """,
                (enc_key, *scope),
            )
            rows = await cur.fetchall()
            return {r["name"]: r["plaintext"] for r in rows}


# Over the ciphertext, which every write re-salts, so noticing a change costs
# no decrypt. An empty vault reads as ''.
_VAULT_FINGERPRINT = (
    "COALESCE(md5(string_agg(name || ':' || md5(value), ',' ORDER BY name)), '')"
)


#: ``_VAULT_FINGERPRINT`` with each description too, which the vault push
#: leaves out (a description changes nothing a computer reads).
_VAULT_GENERATION = (
    "COALESCE(md5(string_agg(name || ':' || md5(value) || ':' || md5(COALESCE(description, '')),"
    " ',' ORDER BY name)), '')"
)


async def get_user_vault_generation(user_id: str) -> str:
    """A string that moves with every committed write to the user's vault:
    a value, a name, a description or a delete. Read from the rows, never a
    timestamp, since ``NOW()`` is a transaction's start and a write
    committing late can land under an older one. Reads no value."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"SELECT {_VAULT_GENERATION} AS generation FROM user_vault_secrets WHERE user_id = %s",
                (user_id,),
            )
            return (await cur.fetchone())["generation"]


async def get_user_vault_snapshot(user_id: str) -> tuple[dict[str, str], str]:
    """The whole vault decrypted, with the fingerprint of the rows it came from.

    One statement reads both, so they describe one committed state: a writer
    whose fingerprint still matches :func:`get_user_vault_fingerprint` after
    it published knows what it wrote is the vault.
    """
    if not encryption_configured():  # {} when nothing is stored, else its error
        return await get_user_secrets_decrypted(user_id), ""
    params = {"key": _get_encryption_key(), "user_id": user_id}
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                SELECT fp.fingerprint, v.name,
                       pgp_sym_decrypt(v.value, %(key)s) AS plaintext
                FROM (SELECT {_VAULT_FINGERPRINT} AS fingerprint
                      FROM user_vault_secrets WHERE user_id = %(user_id)s) fp
                LEFT JOIN user_vault_secrets v ON v.user_id = %(user_id)s
                """,
                params,
            )
            rows = await cur.fetchall()
    secrets = {r["name"]: r["plaintext"] for r in rows if r["name"] is not None}
    return secrets, rows[0]["fingerprint"]


async def get_user_vault_fingerprint(user_id: str) -> str:
    """Moves on every committed create, value write or delete; a description edit leaves it."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"SELECT {_VAULT_FINGERPRINT} AS fingerprint "
                "FROM user_vault_secrets WHERE user_id = %s",
                (user_id,),
            )
            return (await cur.fetchone())["fingerprint"]


async def get_user_secret_names(user_id: str) -> set[str]:
    """Return the set of secret names for a user. No decryption."""
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT name FROM user_vault_secrets WHERE user_id = %s",
                (user_id,),
            )
            rows = await cur.fetchall()
            return {r["name"] for r in rows}


async def create_user_secret(
    user_id: str, name: str, value: str, description: str = "", *, conn=None
) -> None:
    """Insert a new secret (encrypted). Raises ValueError on duplicate or limit."""
    enc_key = _get_encryption_key()
    async with get_db_connection(conn) as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                # Serialize concurrent creates for the same user
                await lock_user_writes(cur, user_id)
                await cur.execute(
                    "SELECT COUNT(*) AS cnt FROM user_vault_secrets "
                    "WHERE user_id = %s",
                    (user_id,),
                )
                row = await cur.fetchone()
                if row["cnt"] >= MAX_SECRETS_PER_USER:
                    raise SecretLimitReached(row["cnt"], 1)

                await cur.execute(
                    f"""
                    INSERT INTO user_vault_secrets
                        (user_id, name, value, description, created_at, updated_at)
                    VALUES (%s, %s, pgp_sym_encrypt(%s, %s, '{PGP_SYM_OPTIONS}'), %s, NOW(), NOW())
                    ON CONFLICT (user_id, name) DO NOTHING
                    RETURNING user_vault_secret_id
                    """,
                    (user_id, name, value, enc_key, description),
                )
                inserted = await cur.fetchone()
                if not inserted:
                    raise SecretExists(f"Secret with name {name!r} already exists")
                logger.info(
                    f"[user_vault_db] create_secret user_id={user_id} name={name}"
                )


async def put_user_secrets(
    user_id: str,
    secrets: dict[str, str],
    description: str = "",
    *,
    replace: bool = True,
    may_replace: Collection[str] | None = None,
) -> tuple[list[str], list[str]]:
    """Write each value under its name, creating the secret or replacing its
    value, all or none: the names it created, and the names it replaced. A
    replaced secret keeps its description unless it had none. Without
    ``replace``, a name already held is left as it is, in neither list.
    ``may_replace`` names the held secrets the user saw this write replace;
    checked under the lock, so a name saved since they looked is never
    overwritten unseen. ``None`` allows any.

    Raises:
        SecretTaken: a held name the write would replace is not in ``may_replace``.
        SecretLimitReached: the new names would take the vault past the cap.
    """
    enc_key = _get_encryption_key()
    created: list[str] = []
    replaced: list[str] = []
    async with get_db_connection() as conn:
        async with conn.transaction():
            async with conn.cursor(row_factory=dict_row) as cur:
                # The cap is counted under the lock every create takes.
                await lock_user_writes(cur, user_id)
                await cur.execute(
                    "SELECT name FROM user_vault_secrets WHERE user_id = %s",
                    (user_id,),
                )
                held = {r["name"] for r in await cur.fetchall()}
                if not replace:
                    secrets = {k: v for k, v in secrets.items() if k not in held}
                elif may_replace is not None:
                    unseen = held.intersection(secrets).difference(may_replace)
                    if unseen:
                        raise SecretTaken(unseen)
                check_room(held, secrets)
                for name, value in secrets.items():
                    await cur.execute(
                        f"""
                        INSERT INTO user_vault_secrets
                            (user_id, name, value, description, created_at, updated_at)
                        VALUES (%s, %s, pgp_sym_encrypt(%s, %s, '{PGP_SYM_OPTIONS}'), %s, NOW(), NOW())
                        ON CONFLICT (user_id, name) DO UPDATE SET
                            value = EXCLUDED.value,
                            description = CASE
                                WHEN COALESCE(user_vault_secrets.description, '') = ''
                                THEN EXCLUDED.description
                                ELSE user_vault_secrets.description
                            END,
                            updated_at = NOW()
                        """,
                        (user_id, name, value, enc_key, description),
                    )
                    (replaced if name in held else created).append(name)
    logger.info(
        f"[user_vault_db] put_secrets user_id={user_id} "
        f"created={len(created)} replaced={len(replaced)}"
    )
    return created, replaced


async def update_user_secret(
    user_id: str,
    name: str,
    *,
    value: str | None = None,
    description: str | None = None,
) -> bool:
    """Partial update of a secret. Returns True if row was found."""
    if value is None and description is None:
        return True  # nothing to update

    enc_key = _get_encryption_key()
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            parts: list[str] = []
            params: list[Any] = []
            if value is not None:
                parts.append(f"value = pgp_sym_encrypt(%s, %s, '{PGP_SYM_OPTIONS}')")
                params.extend([value, enc_key])
            if description is not None:
                parts.append("description = %s")
                params.append(description)
            parts.append("updated_at = NOW()")
            params.extend([user_id, name])

            await cur.execute(
                f"UPDATE user_vault_secrets SET {', '.join(parts)} "
                "WHERE user_id = %s AND name = %s",
                params,
            )
            if cur.rowcount == 0:
                return False
            logger.info(
                f"[user_vault_db] update_secret user_id={user_id} name={name}"
            )
            return True


async def delete_user_secret(user_id: str, name: str, *, written: str | None = None) -> bool:
    """Delete a secret by name; with ``written`` (an ``updated_at`` as
    ``get_user_secret_meta`` gives it), only that write of it. Returns True if
    a row was deleted."""
    async with get_db_connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "DELETE FROM user_vault_secrets WHERE user_id = %s AND name = %s"
                " AND (%s::timestamptz IS NULL OR updated_at = %s::timestamptz)",
                (user_id, name, written, written),
            )
            if cur.rowcount == 0:
                return False
            logger.info(
                f"[user_vault_db] delete_secret user_id={user_id} name={name}"
            )
            return True


def _mask(value: str) -> str:
    """Mask a secret value for display, showing its ends only when long enough to spare them."""
    ends = visible_ends(value)
    if ends is None:
        return "••••••••"
    return ends[0] + "••••" + ends[1]
