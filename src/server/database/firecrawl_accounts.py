"""Database access for each user's Firecrawl account key (``user_firecrawl_accounts``).

The key is encrypted at rest with pgcrypto, under the key the vault uses, and
only the egress relay ever reads it back.
"""

from dataclasses import dataclass, field

from psycopg.rows import dict_row

from src.config.encryption import get_encryption_key
from src.server.database.encrypted_columns import PGP_SYM_OPTIONS
from src.server.database.pool import get_db_connection


@dataclass(frozen=True)
class Account:
    api_key: str = field(repr=False)
    contact_email: str | None
    external_user_id: str | None


async def get_account(user_id: str) -> Account | None:
    """Read the key and the identity it belongs to in the same snapshot."""
    enc_key = get_encryption_key()
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT pgp_sym_decrypt(api_key, %s) AS api_key, contact_email, external_user_id "
                "FROM user_firecrawl_accounts WHERE user_id = %s",
                (enc_key, user_id),
            )
            row = await cur.fetchone()
            return Account(**row) if row else None


async def get_account_key(user_id: str) -> str | None:
    account = await get_account(user_id)
    return account.api_key if account else None


async def save_account(
    user_id: str,
    *,
    api_key: str,
    contact_email: str | None,
    external_user_id: str | None,
    gateway_status: str | None,
) -> str:
    """Keep the first saved key and identity together on concurrent accepts.

    Repeat requests for the same account issue distinct keys. Return the one
    stored here to every caller.
    """
    enc_key = get_encryption_key()
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                INSERT INTO user_firecrawl_accounts
                    (user_id, api_key, contact_email, external_user_id, gateway_status)
                VALUES (%s, pgp_sym_encrypt(%s, %s, '{PGP_SYM_OPTIONS}'), %s, %s, %s)
                ON CONFLICT (user_id) DO NOTHING
                """,
                (user_id, api_key, enc_key, contact_email, external_user_id, gateway_status),
            )
            await cur.execute(
                "SELECT pgp_sym_decrypt(api_key, %s) AS api_key "
                "FROM user_firecrawl_accounts WHERE user_id = %s",
                (enc_key, user_id),
            )
            row = await cur.fetchone()
            return row["api_key"]


async def replace_account_key(user_id: str, *, rejected: str, api_key: str) -> str | None:
    """Store ``api_key`` in place of ``rejected``, and answer the key held.

    Only while ``rejected`` is still the stored key, so a slow worker cannot
    write over a newer key with the one it fetched; two workers saving the
    same replacement both answer it. None when the row is gone.
    """
    enc_key = get_encryption_key()
    async with get_db_connection() as conn:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                f"""
                UPDATE user_firecrawl_accounts
                SET api_key = pgp_sym_encrypt(%s, %s, '{PGP_SYM_OPTIONS}'), updated_at = NOW()
                WHERE user_id = %s AND pgp_sym_decrypt(api_key, %s) = %s
                """,
                (api_key, enc_key, user_id, enc_key, rejected),
            )
            await cur.execute(
                "SELECT pgp_sym_decrypt(api_key, %s) AS api_key "
                "FROM user_firecrawl_accounts WHERE user_id = %s",
                (enc_key, user_id),
            )
            row = await cur.fetchone()
            return row["api_key"] if row else None
