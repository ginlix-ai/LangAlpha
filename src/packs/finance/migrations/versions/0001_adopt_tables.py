"""Finance 0001: the chain takes on the nine tables finance owns.

The base chain's history creates these tables, so on a database built by it
this revision only records itself. On one with none of them, it creates them
as the base chain's history leaves them. A database with some and not others is
refused, since which half is the damage cannot be told from here.

Four triggers call ``update_updated_at_column()``, a base function many base
tables share; it is referenced, not defined here.

Stepping back removes only this chain's record and no table: on every database
this chain adopts its tables from, they are older than the chain.

Rollback: ``python -m src.packs.migrate downgrade finance base``
"""

from alembic import op
from sqlalchemy import text

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

requires_base = "159"
adopts_existing = True

TABLES = (
    "order_attempts",
    "watchlists",
    "watchlist_items",
    "market_watch_targets",
    "user_portfolios",
    "market_insights",
    "chart_annotations",
    "trading_permissions",
    "trading_permission_events",
)

#: In dependency order: ``watchlist_items`` references ``watchlists``.
_CREATE = (
    """
    CREATE TABLE order_attempts (
        attempt_id uuid DEFAULT gen_random_uuid() NOT NULL,
        user_id character varying(255) NOT NULL,
        workspace_id uuid,
        thread_id uuid,
        conversation_response_id uuid,
        turn_index integer,
        message_id text NOT NULL,
        tool_call_id text NOT NULL,
        server text,
        vendor text NOT NULL,
        tool text,
        action text,
        mode text,
        account_ref text,
        args jsonb,
        args_sha256 text,
        order_json jsonb,
        approval_required boolean DEFAULT false NOT NULL,
        status text NOT NULL,
        decided_at timestamp with time zone,
        decision_message text,
        executed_at timestamp with time zone,
        dispatched_at timestamp with time zone,
        completed_at timestamp with time zone,
        vendor_order_id text,
        route jsonb,
        parent_attempt_id uuid,
        action_url text,
        filled_qty numeric,
        avg_fill_price numeric,
        fees jsonb,
        result_sha256 text,
        failure jsonb,
        created_at timestamp with time zone DEFAULT now() NOT NULL,
        updated_at timestamp with time zone DEFAULT now() NOT NULL,
        swept_at timestamp with time zone,
        unlisted_at timestamp with time zone,
        CONSTRAINT order_attempts_pkey PRIMARY KEY (attempt_id),
        CONSTRAINT order_attempts_user_id_message_id_tool_call_id_key
            UNIQUE (user_id, message_id, tool_call_id),
        CONSTRAINT order_attempts_status_check CHECK (status IN (
            'proposed', 'approved', 'rejected_by_user', 'refused', 'submitting',
            'submitted', 'pending_confirm', 'working', 'partially_filled',
            'filled', 'cancelled', 'rejected_by_vendor', 'failed', 'unknown',
            'handed_off', 'expired'
        ))
    )
    """,
    """
    CREATE INDEX idx_order_attempts_stale ON order_attempts
        (swept_at NULLS FIRST, updated_at)
        WHERE status IN (
            'submitting', 'submitted', 'pending_confirm', 'working',
            'partially_filled', 'unknown'
        )
    """,
    """
    CREATE INDEX idx_order_attempts_thread ON order_attempts
        (thread_id, created_at DESC, attempt_id DESC)
    """,
    """
    CREATE INDEX idx_order_attempts_undecided ON order_attempts
        (conversation_response_id) WHERE status IN ('proposed', 'approved')
    """,
    """
    CREATE INDEX idx_order_attempts_user ON order_attempts
        (user_id, created_at DESC, attempt_id DESC)
    """,
    """
    CREATE INDEX idx_order_attempts_vendor_order ON order_attempts
        (user_id, vendor, vendor_order_id)
    """,
    """
    CREATE TABLE watchlists (
        watchlist_id uuid DEFAULT gen_random_uuid() NOT NULL,
        user_id character varying(255) NOT NULL,
        name character varying(100) NOT NULL,
        description text,
        is_default boolean DEFAULT false NOT NULL,
        display_order integer DEFAULT 0,
        created_at timestamp with time zone DEFAULT now() NOT NULL,
        updated_at timestamp with time zone DEFAULT now() NOT NULL,
        CONSTRAINT watchlists_pkey PRIMARY KEY (watchlist_id),
        CONSTRAINT unique_user_watchlist_name UNIQUE (user_id, name),
        CONSTRAINT watchlists_user_id_fkey FOREIGN KEY (user_id)
            REFERENCES users (user_id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX idx_watchlists_user_id ON watchlists (user_id)",
    """
    CREATE TRIGGER trg_watchlists_updated_at BEFORE UPDATE ON watchlists
        FOR EACH ROW EXECUTE FUNCTION update_updated_at_column()
    """,
    """
    CREATE TABLE watchlist_items (
        watchlist_item_id uuid DEFAULT gen_random_uuid() NOT NULL,
        watchlist_id uuid NOT NULL,
        user_id character varying(255) NOT NULL,
        symbol character varying(50) NOT NULL,
        instrument_type character varying(30) NOT NULL,
        exchange character varying(50),
        name character varying(255),
        notes text,
        alert_settings jsonb DEFAULT '{}'::jsonb,
        metadata jsonb DEFAULT '{}'::jsonb,
        created_at timestamp with time zone DEFAULT now() NOT NULL,
        updated_at timestamp with time zone DEFAULT now() NOT NULL,
        CONSTRAINT watchlist_items_pkey PRIMARY KEY (watchlist_item_id),
        CONSTRAINT unique_watchlist_item UNIQUE (watchlist_id, symbol, instrument_type),
        CONSTRAINT watchlist_items_watchlist_id_fkey FOREIGN KEY (watchlist_id)
            REFERENCES watchlists (watchlist_id) ON DELETE CASCADE,
        CONSTRAINT watchlist_items_user_id_fkey FOREIGN KEY (user_id)
            REFERENCES users (user_id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX idx_watchlist_items_created_at ON watchlist_items (created_at DESC)",
    "CREATE INDEX idx_watchlist_items_symbol ON watchlist_items (symbol)",
    "CREATE INDEX idx_watchlist_items_user_id ON watchlist_items (user_id)",
    """
    CREATE INDEX idx_watchlist_items_user_symbol ON watchlist_items
        (user_id, symbol, instrument_type)
    """,
    "CREATE INDEX idx_watchlist_items_watchlist_id ON watchlist_items (watchlist_id)",
    """
    CREATE TRIGGER trg_watchlist_items_updated_at BEFORE UPDATE ON watchlist_items
        FOR EACH ROW EXECUTE FUNCTION update_updated_at_column()
    """,
    """
    CREATE TABLE market_watch_targets (
        target_id uuid DEFAULT gen_random_uuid() NOT NULL,
        conversation_thread_id uuid NOT NULL,
        user_id character varying(255) NOT NULL,
        symbol character varying(20) NOT NULL,
        market character varying(10) DEFAULT 'stock' NOT NULL,
        kind character varying(20) NOT NULL,
        value numeric NOT NULL,
        pct_from character varying(20),
        armed_price numeric,
        status character varying(20) DEFAULT 'armed' NOT NULL,
        expires_at timestamp with time zone NOT NULL,
        warn_at timestamp with time zone NOT NULL,
        warned_at timestamp with time zone,
        fired_at timestamp with time zone,
        fired_price numeric,
        hit_delivered_at timestamp with time zone,
        hit_delivered_run_id uuid,
        warn_delivered_at timestamp with time zone,
        warn_delivered_run_id uuid,
        created_at timestamp with time zone DEFAULT now() NOT NULL,
        updated_at timestamp with time zone DEFAULT now() NOT NULL,
        CONSTRAINT market_watch_targets_pkey PRIMARY KEY (target_id),
        CONSTRAINT market_watch_targets_conversation_thread_id_fkey
            FOREIGN KEY (conversation_thread_id)
            REFERENCES conversation_threads (conversation_thread_id) ON DELETE CASCADE,
        CONSTRAINT market_watch_targets_market_check
            CHECK (market IN ('stock', 'index')),
        CONSTRAINT market_watch_targets_kind_check
            CHECK (kind IN ('above', 'below', 'pct_up', 'pct_down')),
        CONSTRAINT market_watch_targets_value_check CHECK (value > 0),
        CONSTRAINT market_watch_targets_pct_from_check
            CHECK (pct_from IN ('previous_close', 'armed')),
        CONSTRAINT market_watch_targets_status_check
            CHECK (status IN ('armed', 'fired', 'expired', 'cancelled')),
        CONSTRAINT market_watch_targets_pct_from_iff_pct_kind
            CHECK ((kind IN ('pct_up', 'pct_down')) = (pct_from IS NOT NULL))
    )
    """,
    """
    CREATE INDEX idx_market_watch_targets_armed ON market_watch_targets (warn_at)
        WHERE status = 'armed'
    """,
    """
    CREATE INDEX idx_market_watch_targets_thread ON market_watch_targets
        (conversation_thread_id, created_at DESC)
    """,
    """
    CREATE UNIQUE INDEX uq_market_watch_targets_armed_kind ON market_watch_targets
        (conversation_thread_id, symbol, market, kind) WHERE status = 'armed'
    """,
    """
    CREATE TABLE user_portfolios (
        user_portfolio_id uuid DEFAULT gen_random_uuid() NOT NULL,
        user_id character varying(255) NOT NULL,
        symbol character varying(50) NOT NULL,
        instrument_type character varying(30) NOT NULL,
        exchange character varying(50),
        name character varying(255),
        quantity numeric(28,8) NOT NULL,
        average_cost numeric,
        currency character varying(10) DEFAULT 'USD',
        account_name character varying(100),
        notes text,
        metadata jsonb DEFAULT '{}'::jsonb,
        first_purchased_at timestamp with time zone,
        created_at timestamp with time zone DEFAULT now() NOT NULL,
        updated_at timestamp with time zone DEFAULT now() NOT NULL,
        CONSTRAINT user_portfolios_pkey PRIMARY KEY (user_portfolio_id),
        CONSTRAINT unique_user_holding UNIQUE (user_id, symbol, instrument_type, account_name),
        CONSTRAINT user_portfolios_user_id_fkey FOREIGN KEY (user_id)
            REFERENCES users (user_id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX idx_portfolios_account ON user_portfolios (account_name)",
    "CREATE INDEX idx_portfolios_instrument_type ON user_portfolios (instrument_type)",
    "CREATE INDEX idx_portfolios_symbol ON user_portfolios (symbol)",
    "CREATE INDEX idx_portfolios_user_id ON user_portfolios (user_id)",
    """
    CREATE INDEX idx_portfolios_user_instrument ON user_portfolios
        (user_id, symbol, instrument_type)
    """,
    """
    CREATE TRIGGER trg_user_portfolios_updated_at BEFORE UPDATE ON user_portfolios
        FOR EACH ROW EXECUTE FUNCTION update_updated_at_column()
    """,
    """
    CREATE TABLE market_insights (
        market_insight_id uuid NOT NULL,
        user_id character varying(255),
        type character varying(30) DEFAULT 'daily_brief' NOT NULL,
        status character varying(20) DEFAULT 'pending' NOT NULL,
        headline text,
        summary text,
        content jsonb,
        topics jsonb,
        sources jsonb,
        model character varying(10),
        error_message text,
        generation_time_ms integer,
        metadata jsonb,
        created_at timestamp with time zone DEFAULT now() NOT NULL,
        completed_at timestamp with time zone,
        CONSTRAINT market_insights_pkey PRIMARY KEY (market_insight_id)
    )
    """,
    """
    CREATE INDEX idx_market_insights_latest ON market_insights (type, created_at DESC)
        WHERE status = 'completed' AND user_id IS NULL
    """,
    """
    CREATE INDEX idx_market_insights_user ON market_insights
        (user_id, type, created_at DESC)
        WHERE status = 'completed' AND user_id IS NOT NULL
    """,
    """
    CREATE UNIQUE INDEX idx_market_insights_user_generating ON market_insights (user_id)
        WHERE status = 'generating'
    """,
    """
    CREATE TABLE chart_annotations (
        workspace_id uuid NOT NULL,
        chart_id character varying(128) NOT NULL,
        symbol character varying(32) NOT NULL,
        timeframe character varying(16) NOT NULL,
        annotation_id character varying(64) NOT NULL,
        payload jsonb NOT NULL,
        created_at timestamp with time zone DEFAULT now() NOT NULL,
        updated_at timestamp with time zone DEFAULT now() NOT NULL,
        CONSTRAINT chart_annotations_pkey
            PRIMARY KEY (workspace_id, chart_id, annotation_id),
        CONSTRAINT chart_annotations_workspace_id_fkey FOREIGN KEY (workspace_id)
            REFERENCES workspaces (workspace_id) ON DELETE CASCADE
    )
    """,
    """
    CREATE INDEX idx_chart_annotations_view ON chart_annotations
        (workspace_id, symbol, timeframe)
    """,
    """
    CREATE TRIGGER update_chart_annotations_updated_at BEFORE UPDATE ON chart_annotations
        FOR EACH ROW EXECUTE FUNCTION update_updated_at_column()
    """,
    """
    CREATE TABLE trading_permissions (
        user_id character varying(255) NOT NULL,
        level text NOT NULL,
        agreement_version integer,
        agreed_at timestamp with time zone,
        updated_at timestamp with time zone DEFAULT now() NOT NULL,
        CONSTRAINT trading_permissions_pkey PRIMARY KEY (user_id),
        CONSTRAINT trading_permissions_user_id_fkey FOREIGN KEY (user_id)
            REFERENCES users (user_id) ON DELETE CASCADE,
        CONSTRAINT trading_permissions_level_check CHECK (level IN (
            'no_trading', 'approve_each', 'plan_first', 'autonomous'
        ))
    )
    """,
    """
    CREATE TABLE trading_permission_events (
        event_id bigserial NOT NULL,
        user_id character varying(255) NOT NULL,
        level text NOT NULL,
        agreement_version integer,
        created_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
        CONSTRAINT trading_permission_events_pkey PRIMARY KEY (event_id)
    )
    """,
    """
    CREATE INDEX idx_trading_permission_events_user ON trading_permission_events
        (user_id, created_at DESC)
    """,
)


def _present(bind) -> set[str]:
    rows = bind.execute(
        text(
            "SELECT name FROM unnest(CAST(:names AS text[])) AS name "
            "WHERE to_regclass(name) IS NOT NULL"
        ),
        {"names": list(TABLES)},
    )
    return {row[0] for row in rows}


def upgrade() -> None:
    present = _present(op.get_bind())
    if len(present) == len(TABLES):
        return
    if present:
        missing = [name for name in TABLES if name not in present]
        found = [name for name in TABLES if name in present]
        raise RuntimeError(
            "finance's tables are partly present, so this database is damaged "
            "and finance 0001 will not guess which half to trust. "
            f"Present: {', '.join(found)}. Missing: {', '.join(missing)}."
        )
    for statement in _CREATE:
        op.execute(statement)


def downgrade() -> None:
    pass
