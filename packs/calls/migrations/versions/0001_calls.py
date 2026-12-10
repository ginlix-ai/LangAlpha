"""Calls 0001: booked meetings, earnings-call summaries and the calendar's preferences.

``calls_meetings`` holds the calls a user books for the meeting agent, with
the transcript and summary once the call is over. ``calls_summaries`` caches
an earnings-call summary per call and language, so a second ask is free.
``calls_preferences`` is one row per user: the tickers whose earnings calls
the calendar shows and the defaults the forms open with.

Rollback: ``python -m src.packs.migrate downgrade calls base``
"""

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

requires_base = "163"


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE calls_meetings (
            meeting_id uuid DEFAULT gen_random_uuid() PRIMARY KEY,
            user_id character varying(255) NOT NULL
                REFERENCES users (user_id) ON DELETE CASCADE,
            title text NOT NULL,
            meeting_url text NOT NULL,
            platform character varying(32) NOT NULL,
            passcode character varying(128),
            starts_at timestamptz NOT NULL,
            attendees jsonb NOT NULL DEFAULT '[]'::jsonb,
            language character varying(16) NOT NULL DEFAULT 'auto',
            custom_guide text,
            status character varying(16) NOT NULL DEFAULT 'scheduled'
                CHECK (status IN ('scheduled', 'joining', 'recording', 'processing',
                                  'done', 'failed', 'cancelled')),
            bot_id character varying(128),
            transcript text,
            summary text,
            error text,
            created_at timestamptz NOT NULL DEFAULT now(),
            updated_at timestamptz NOT NULL DEFAULT now()
        )
        """
    )
    op.execute(
        "CREATE INDEX calls_meetings_user_starts_idx ON calls_meetings (user_id, starts_at)"
    )
    op.execute(
        """
        CREATE TRIGGER calls_meetings_updated_at
            BEFORE UPDATE ON calls_meetings
            FOR EACH ROW EXECUTE FUNCTION update_updated_at_column()
        """
    )
    op.execute(
        """
        CREATE TABLE calls_summaries (
            summary_id uuid DEFAULT gen_random_uuid() PRIMARY KEY,
            user_id character varying(255) NOT NULL
                REFERENCES users (user_id) ON DELETE CASCADE,
            symbol character varying(32) NOT NULL,
            company text,
            year integer NOT NULL,
            quarter smallint NOT NULL,
            call_date date,
            language character varying(16) NOT NULL DEFAULT 'auto',
            guide_digest character varying(64) NOT NULL DEFAULT '',
            summary text NOT NULL,
            created_at timestamptz NOT NULL DEFAULT now(),
            UNIQUE (user_id, symbol, year, quarter, language, guide_digest)
        )
        """
    )
    op.execute(
        """
        CREATE TABLE calls_preferences (
            user_id character varying(255) PRIMARY KEY
                REFERENCES users (user_id) ON DELETE CASCADE,
            tickers jsonb NOT NULL DEFAULT '[]'::jsonb,
            default_language character varying(16) NOT NULL DEFAULT 'auto',
            custom_guide text,
            show_earnings boolean NOT NULL DEFAULT true,
            show_meetings boolean NOT NULL DEFAULT true,
            week_starts_on smallint NOT NULL DEFAULT 0 CHECK (week_starts_on IN (0, 1)),
            created_at timestamptz NOT NULL DEFAULT now(),
            updated_at timestamptz NOT NULL DEFAULT now()
        )
        """
    )
    op.execute(
        """
        CREATE TRIGGER calls_preferences_updated_at
            BEFORE UPDATE ON calls_preferences
            FOR EACH ROW EXECUTE FUNCTION update_updated_at_column()
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE calls_preferences")
    op.execute("DROP TABLE calls_summaries")
    op.execute("DROP TABLE calls_meetings")
