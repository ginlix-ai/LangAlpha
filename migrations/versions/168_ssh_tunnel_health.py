"""Migration 168: what a machine's helper last said of itself, per tunnel.

``ssh_tunnels`` gains the latest health the gateway or a signed failure
report wrote (``health``, its ``health_detail`` and ``health_since``), the
helper's version and system as its ``hello`` named them, the starts of its
runs that followed an unclean end (``unclean_runs``, the last day's), when its
last signed report came (``reported_at``), the diagnostics its owner last
asked of it (``diagnostics``, the ask and then its answer, ``diagnostics_at``
once answered), and whether its owner wants the machine kept awake
(``keep_awake``, NULL until asked). The latest state only: the history stays
in the gateway's ``tunnel-events``.

Nullable columns with no default rewrite no rows, and a build from before
reads none of them, so the two run side by side. A short lock timeout keeps
a busy table from queueing the gateway's liveness writes behind the ALTER.

Rollback: ``alembic downgrade 167`` drops the columns. Run it only once no
build that writes them is serving.
"""

from alembic import op

revision = "168"
down_revision = "167"
branch_labels = None
depends_on = None

_COLUMNS = (
    ("helper_version", "TEXT"),
    ("helper_os", "TEXT"),
    ("health", "TEXT"),
    ("health_detail", "JSONB"),
    ("health_since", "TIMESTAMPTZ"),
    ("unclean_runs", "TIMESTAMPTZ[]"),
    ("reported_at", "TIMESTAMPTZ"),
    ("diagnostics", "JSONB"),
    ("diagnostics_at", "TIMESTAMPTZ"),
    ("keep_awake", "BOOLEAN"),
)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        "ALTER TABLE ssh_tunnels "
        + ", ".join(f"ADD COLUMN IF NOT EXISTS {name} {kind}" for name, kind in _COLUMNS)
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        "ALTER TABLE ssh_tunnels "
        + ", ".join(f"DROP COLUMN IF EXISTS {name}" for name, _ in _COLUMNS)
    )
