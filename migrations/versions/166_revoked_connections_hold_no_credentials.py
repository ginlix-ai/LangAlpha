"""Migration 166: a revoked MCP OAuth connection holds no credential.

A disconnect now drops the row's access and refresh tokens and its client
secret as it marks the row ``revoked``, and with the secret the registration
it belongs to (``client_info``), which a later connect could not use without
it; a public client's registration, which needs no secret, is kept for the
next connect to reuse. Rows revoked before this build still hold all of it,
though nothing reads a revoked row's tokens, so the rows revoked when this
runs are cleared the same way. Those tokens are not revoked at the vendor: they expire there on
their own, as every disconnect before this build left them.

The ``client_info`` arm reads ``client_secret`` as the row held it, since an
UPDATE's right-hand sides all see the row before the statement.

Data only, no schema change. Rollback: ``alembic downgrade 165`` is a no-op,
since the cleared values cannot be brought back and the previous build reads
a revoked row's NULL tokens as no tokens, which is what it does after its own
disconnects of a row that never had a refresh token.
"""

from alembic import op

revision = "166"
down_revision = "165"
branch_labels = None
depends_on = None

_LOCK_TIMEOUT = "5s"


def upgrade() -> None:
    op.execute(f"SET LOCAL lock_timeout = '{_LOCK_TIMEOUT}'")
    op.execute("""
        UPDATE user_mcp_oauth_connections
           SET access_token = NULL,
               refresh_token = NULL,
               client_info = CASE WHEN client_secret IS NULL
                                  THEN client_info ELSE NULL END,
               client_secret = NULL
         WHERE status = 'revoked'
           AND (access_token IS NOT NULL
                OR refresh_token IS NOT NULL
                OR client_secret IS NOT NULL)
    """)


def downgrade() -> None:
    # Nothing to restore: the credentials are gone, and a revoked row without
    # them is one the previous build already handles.
    pass
