"""Migration 199: a run has one of three speeds, not fast mode on or off.

``conversation_threads.speed`` is what the user picked in the thread's
composer: ``flex``, ``standard`` or ``fast``. It replaces ``fast_mode``, whose
rows are copied across. NULL follows Settings, as before.
``automations.speed`` is an automation's own, NULL for the account's setting
for automations. Both hold a word the code checks at each write, so a speed
added later needs no migration.

``user_preferences.model_preference`` holds the same choice for the account and
per model (``profiles``): ``fast_mode`` becomes ``speed`` in place, true as
``fast``. The account's false goes, being the default; a model's false stays as
``standard``, which holds it off an account that runs Fast. A ``fast_mode`` a
client left in ``other_preference``, where readers no longer look for it, moves
over first.

``conversation_threads.fast_mode`` stays, unread by this build, because the
previous one still running beside it reads and writes it. A speed picked on
that build after this ran is not carried over.

Locking: nullable columns rewrite no row, under a lock whose wait
``lock_timeout`` bounds. The copy touches only threads with a pick of their
own. Everything here may run again.

Rollback: roll the code back, then ``alembic downgrade 198``, which gives
``fast_mode`` back its values. Flex, which that build does not know, reads as
following Settings.
"""

from alembic import op

revision = "199"
down_revision = "198"
branch_labels = None
depends_on = None


def _renamed(old: str, new: str, cases: dict[str, str]) -> str:
    """The SQL for the object ``{o}`` with key ``old`` as ``new``, its value by
    ``cases``; a value it does not list leaves no key."""
    whens = " ".join(
        f"""WHEN '{was}'::jsonb THEN '{{"{new}": {now}}}'::jsonb""" for was, now in cases.items()
    )
    return f"(({{o}}) - '{old}') || CASE ({{o}})->'{old}' {whens} ELSE '{{}}'::jsonb END".replace(
        "'{}'::jsonb", "jsonb_build_object()"
    )


def _rewrite_preferences(old: str, new: str, account: dict[str, str], profile: dict[str, str]) -> None:
    whole = _renamed(old, new, account).replace("{o}", "model_preference")
    op.execute(
        f"UPDATE user_preferences SET model_preference = {whole} WHERE jsonb_exists(model_preference, '{old}')"
    )
    each = _renamed(old, new, profile).replace("{o}", "p.value")
    op.execute(
        f"""
        UPDATE user_preferences
        SET model_preference = jsonb_set(model_preference, '{{profiles}}', (
            SELECT jsonb_object_agg(p.key, CASE
                WHEN jsonb_typeof(p.value) = 'object' AND jsonb_exists(p.value, '{old}') THEN {each}
                ELSE p.value
            END)
            FROM jsonb_each(model_preference->'profiles') p
        ))
        WHERE jsonb_typeof(model_preference->'profiles') = 'object'
          AND jsonb_path_exists(model_preference, '$.profiles.*.{old}')
        """
    )


def upgrade() -> None:
    # Own transaction, so the ACCESS EXCLUSIVE locks are released at once.
    with op.get_context().autocommit_block():
        op.execute("SET lock_timeout = '5s'")
        op.execute("ALTER TABLE conversation_threads ADD COLUMN IF NOT EXISTS speed TEXT")
        op.execute("ALTER TABLE automations ADD COLUMN IF NOT EXISTS speed TEXT")
        op.execute("RESET lock_timeout")
    op.execute(
        "UPDATE conversation_threads "
        "SET speed = CASE WHEN fast_mode THEN 'fast' ELSE 'standard' END "
        "WHERE fast_mode IS NOT NULL AND speed IS NULL"
    )
    op.execute(
        "UPDATE user_preferences SET "
        "model_preference = jsonb_build_object('fast_mode', other_preference->'fast_mode') || model_preference, "
        "other_preference = other_preference - 'fast_mode' "
        "WHERE jsonb_exists(other_preference, 'fast_mode')"
    )
    _rewrite_preferences(
        "fast_mode", "speed",
        account={"true": '"fast"'},
        profile={"true": '"fast"', "false": '"standard"'},
    )


def downgrade() -> None:
    back = {'"fast"': "true", '"standard"': "false"}
    _rewrite_preferences("speed", "fast_mode", account=back, profile=back)
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        "UPDATE conversation_threads "
        "SET fast_mode = CASE speed WHEN 'fast' THEN TRUE WHEN 'standard' THEN FALSE END "
        "WHERE speed IS NOT NULL OR fast_mode IS NOT NULL"
    )
    op.execute("ALTER TABLE automations DROP COLUMN IF EXISTS speed")
    op.execute("ALTER TABLE conversation_threads DROP COLUMN IF EXISTS speed")
