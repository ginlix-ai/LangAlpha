"""Free the ``exness`` name for the connector shipped with it.

The pass ``037_free_webull_name`` did for one name, done for one more, for the
same reason: a brokerage's name is its identity, every surface joins a row to
the shipped definition by name, and the write paths that now refuse the name
cannot repair a row already sitting on it.

Unlike 037 there is no address exemption. The connector's server is the
deployment's own (``EXNESS_MCP_URL``), so no row that exists before this runs
can be the connector; the likeliest one is Exness's own read-only MCP server
added by hand, which keeps working under its new name.

Revision ID: 165
Revises: 164
"""

from alembic import op

revision = "165"
down_revision = "164"
branch_labels = None
depends_on = None

# Pinned, as 030 explains, rather than read from BROKERAGES.
_RESERVED = "('exness')"


def upgrade() -> None:
    # --- user tier -------------------------------------------------------
    # The suffix is checked free against the three tables this writes a name
    # into, each with its own UNIQUE over it (037's reasoning).
    op.execute(f"""
        CREATE TEMP TABLE mcp_user_renames_165 ON COMMIT DROP AS
        SELECT u.user_id,
               u.name AS old_name,
               CASE WHEN EXISTS (
                        SELECT 1 FROM user_mcp_servers x
                         WHERE x.user_id = u.user_id
                           AND x.name = u.name || '_legacy'
                    ) OR EXISTS (
                        SELECT 1
                          FROM workspace_mcp_servers w
                          JOIN workspaces ws USING (workspace_id)
                         WHERE ws.user_id = u.user_id
                           AND w.name = u.name || '_legacy'
                    ) OR EXISTS (
                        SELECT 1 FROM user_mcp_oauth_connections c
                         WHERE c.user_id = u.user_id
                           AND c.server_name = u.name || '_legacy'
                    )
                    THEN u.name || '_legacy_'
                         || replace(u.user_mcp_server_id::text, '-', '')
                    ELSE u.name || '_legacy'
               END AS new_name
          FROM user_mcp_servers u
         WHERE u.name IN {_RESERVED}
    """)

    op.execute("""
        UPDATE user_mcp_servers u SET name = r.new_name
          FROM mcp_user_renames_165 r
         WHERE u.user_id = r.user_id AND u.name = r.old_name
    """)
    # Moves with the row, or the freed name inherits a live grant.
    op.execute("""
        UPDATE user_mcp_oauth_connections c SET server_name = r.new_name
          FROM mcp_user_renames_165 r
         WHERE c.user_id = r.user_id AND c.server_name = r.old_name
    """)
    op.execute("""
        UPDATE user_mcp_tool_schemas s SET server_name = r.new_name
          FROM mcp_user_renames_165 r
         WHERE s.user_id = r.user_id AND s.server_name = r.old_name
    """)
    # A tombstone left under the name would switch off the connector later,
    # in a workspace nobody chose that for.
    op.execute("""
        UPDATE workspace_mcp_servers w SET name = r.new_name
          FROM mcp_user_renames_165 r, workspaces ws
         WHERE w.workspace_id = ws.workspace_id
           AND ws.user_id = r.user_id
           AND w.source = 'user'
           AND w.name = r.old_name
    """)

    # --- workspace tier --------------------------------------------------
    op.execute(f"""
        CREATE TEMP TABLE mcp_workspace_renames_165 ON COMMIT DROP AS
        SELECT w.workspace_mcp_server_id,
               w.workspace_id,
               w.name AS old_name,
               CASE WHEN EXISTS (
                        SELECT 1 FROM workspace_mcp_servers x
                         WHERE x.workspace_id = w.workspace_id
                           AND x.name = w.name || '_local'
                    )
                    THEN w.name || '_local_'
                         || replace(w.workspace_mcp_server_id::text, '-', '')
                    ELSE w.name || '_local'
               END AS new_name
          FROM workspace_mcp_servers w
         WHERE w.source = 'workspace' AND w.name IN {_RESERVED}
    """)
    op.execute("""
        UPDATE workspace_mcp_servers w SET name = r.new_name
          FROM mcp_workspace_renames_165 r
         WHERE w.workspace_mcp_server_id = r.workspace_mcp_server_id
    """)
    op.execute("""
        UPDATE workspace_mcp_tool_schemas s SET server_name = r.new_name
          FROM mcp_workspace_renames_165 r
         WHERE s.workspace_id = r.workspace_id AND s.server_name = r.old_name
    """)

    op.execute("""
        UPDATE workspaces ws SET mcp_config_version = ws.mcp_config_version + 1
         WHERE ws.workspace_id IN (SELECT workspace_id FROM mcp_workspace_renames_165)
            OR ws.user_id IN (SELECT user_id FROM mcp_user_renames_165)
    """)


def downgrade() -> None:
    # Empty, as 030's, 032's and 037's are: a renamed row is indistinguishable
    # from one a user named that way.
    pass
