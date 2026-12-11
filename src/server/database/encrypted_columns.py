"""How secrets are encrypted at rest, and which columns hold them. Import-free by design.

Every secret the server stores is pgcrypto's ``pgp_sym_encrypt`` under
``BYOK_ENCRYPTION_KEY`` (:mod:`src.config.encryption`). The options every such
call passes, and the registry of columns that hold its output, live here so
``scripts/ops/reencrypt_secrets.py`` can rewrite every one without importing
the app: ``database.pool`` -> ``src.config`` -> ``load_dotenv()`` would retarget
a mutating script at whatever ``.env`` is on disk (as in :mod:`blob_keys`).
``tests/unit/server/database/test_encrypted_columns.py`` fails when a
``pgp_sym_encrypt`` leaves out the options or writes a column missing here.
"""

from __future__ import annotations

from dataclasses import dataclass

#: Written into each call's SQL as a literal: ``pgp_sym_encrypt(%s, %s,
#: '{PGP_SYM_OPTIONS}')``. AES-256 for the data and SHA-256 for the S2K key
#: derivation, which is also GnuPG's default, where pgcrypto's own is aes128
#: and sha1. pgcrypto's docs list only md5 and sha1 for ``s2k-digest-algo``,
#: but its digest table (``pgp.c``) has taken sha256/384/512 since it was
#: written, on every PostgreSQL this repo supports. The S2K iteration count
#: stays pgcrypto's random default: the key is meant to be random, so more
#: iterations buy little, and every decrypt pays the count its value was
#: written with (the maximum costs tens of milliseconds per call). An OpenPGP
#: message names its own cipher and digest, so ``pgp_sym_decrypt`` reads values
#: written under these options and under pgcrypto's defaults alike.
PGP_SYM_OPTIONS = "cipher-algo=aes256, s2k-digest-algo=sha256"


@dataclass(frozen=True)
class EncryptedColumn:
    table: str
    column: str
    #: The table's primary key, which the re-encrypt command pages by.
    key: tuple[str, ...]


#: Every column holding ``pgp_sym_encrypt`` output. ``workspace_vault_secrets``
#: is not here: migration 055 moved its rows to ``user_vault_secrets``, emptied
#: it, and a trigger refuses any write to it since.
ENCRYPTED_COLUMNS: tuple[EncryptedColumn, ...] = (
    EncryptedColumn("user_api_keys", "api_key", ("user_id", "provider")),
    EncryptedColumn("user_oauth_tokens", "access_token", ("user_id", "provider")),
    EncryptedColumn("user_oauth_tokens", "refresh_token", ("user_id", "provider")),
    EncryptedColumn("user_vault_secrets", "value", ("user_vault_secret_id",)),
    EncryptedColumn("user_mcp_oauth_connections", "access_token", ("connection_id",)),
    EncryptedColumn("user_mcp_oauth_connections", "refresh_token", ("connection_id",)),
    EncryptedColumn("user_mcp_oauth_connections", "client_secret", ("connection_id",)),
    EncryptedColumn("mcp_oauth_pending", "payload", ("state_sha256",)),
    EncryptedColumn("user_ssh_keys", "private_key", ("user_id",)),
    EncryptedColumn("ssh_gateway_keys", "private_key", ("name",)),
    EncryptedColumn("user_firecrawl_accounts", "api_key", ("user_id",)),
    EncryptedColumn("deployment_settings", "value", ("name",)),
)
