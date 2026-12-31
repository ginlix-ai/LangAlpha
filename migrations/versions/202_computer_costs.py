"""Migration 202: what the provider bills for each computer, by the clock hour.

``computer_runs`` says how long a computer ran and at what size, which is all
the bill there is where a provider prices by size. Daytona's second platform
bills what a computer used while it ran, and the memory it keeps after a stop,
an amount only the bill gives. ``computer_cost_hours`` keeps that bill: a row
for each hour a sandbox cost anything, split into running (vCPU, memory, disk),
stopped with its memory kept, and stopped with its disk alone, in US dollars at
the provider's list price. ``usd_other`` is anything else billed to it, so the
parts always add up to the bill. ``priced`` is false while the provider has yet
to price part of the hour.

A row names the sandbox alone. Whose it was is ``computer_runs``' to say, by the
same two columns.

``computer_cost_reads`` is how far each sandbox's bill has been read. A bill is
restated for a while, so the last two days are read again each
time (``services/computer_usage/costs.py``), and ``finished_at`` is set once the
sandbox is gone and its bill has stopped growing.

Both tables are new, and the previous build names neither. Rollback:
``alembic downgrade 201`` drops them; the provider still has the bill, so
reading starts over on the next upgrade.

The release this comes with also keeps sizes people make up in
``computers.resource_tier`` ("c4-m6-d30"), which the one before rebuilds at its
default size. So grant ``computer_sizes`` once every server runs this release,
and before rolling it back, move those computers to a named size.
"""

from alembic import op

revision = "202"
down_revision = "201"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        CREATE TABLE IF NOT EXISTS computer_cost_hours (
            provider_kind VARCHAR(32) NOT NULL,
            provider_sandbox_id VARCHAR(255) NOT NULL,
            hour TIMESTAMPTZ NOT NULL,
            running_seconds DOUBLE PRECISION NOT NULL,
            vcpu_seconds DOUBLE PRECISION NOT NULL,
            memory_gib_seconds DOUBLE PRECISION NOT NULL,
            paused_gib_seconds DOUBLE PRECISION NOT NULL,
            stopped_gib_seconds DOUBLE PRECISION NOT NULL,
            usd_cpu NUMERIC(20, 12) NOT NULL,
            usd_memory NUMERIC(20, 12) NOT NULL,
            usd_disk NUMERIC(20, 12) NOT NULL,
            usd_paused NUMERIC(20, 12) NOT NULL,
            usd_stopped NUMERIC(20, 12) NOT NULL,
            usd_other NUMERIC(20, 12) NOT NULL,
            priced BOOLEAN NOT NULL,
            PRIMARY KEY (provider_kind, provider_sandbox_id, hour)
        )
    """)
    op.execute("""
        CREATE TABLE IF NOT EXISTS computer_cost_reads (
            provider_kind VARCHAR(32) NOT NULL,
            provider_sandbox_id VARCHAR(255) NOT NULL,
            read_through TIMESTAMPTZ,
            checked_at TIMESTAMPTZ NOT NULL,
            finished_at TIMESTAMPTZ,
            error TEXT,
            PRIMARY KEY (provider_kind, provider_sandbox_id)
        )
    """)


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS computer_cost_reads")
    op.execute("DROP TABLE IF EXISTS computer_cost_hours")
