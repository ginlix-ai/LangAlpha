"""Migration 193: retire the Claude sign-in and the model choices made on it.

The ``claude-oauth`` provider, which called Claude directly on a sign-in to
the user's Claude account, is gone, and with it every ``claude-*-oauth``
model. Claude Code runs a Claude plan now. A choice of a model that no longer
exists refuses the first turn that meets it, so each one stored is taken back
to unset, which follows the user's default:

- preferences: a model slot holding one (``model_preference``, and the copy a
  row from before 034 keeps in ``other_preference``) is cleared, and it leaves
  the fallback list, the saved settings per model, the favorites and the
  hidden models. A fallback list this empties stays empty: deleting it would
  hand the user the deployment's list, which they never picked. A custom model
  the user added on the sign-in, or on a custom provider built on it, goes
  too, with that provider and the slots naming either; a custom model on another
  provider, or a custom provider built on one, stays under such a name, slots
  and all.
- workspace bots, threads, automations and subagents naming one, a custom one
  included, name none.
- the feature override 121 wrote and the earlier notice's dismissal go.
- a user with a sign-in stored gets ``claude_sign_in_retired`` in
  ``other_preference``, which the app shows a notice on until they dismiss it.
- the stored sign-ins are deleted. A setup token for Claude Code, kept in the
  same table under ``claude-code``, is not one.

Rows are written in raw SQL, past the application's cache, so what it caches
of them moves to a new key with it: the preferences (``_USER_PREFS_SHAPE``) and
whether a user has a working sign-in (``oauth_active``). Each preferences row
is locked as it is read, so a write from the build still serving lands before
the rewrite or after it, never under it.

Rollback: ``alembic downgrade 192`` drops the notice's flag and nothing else.
The deleted sign-ins and cleared choices do not come back: on the previous
build a user signs in and picks a model again, which needs the deployment to
open the ``claude_oauth`` feature.
"""

import json
import logging
import re

from alembic import op
from sqlalchemy import text

revision = "193"
down_revision = "192"
branch_labels = None
depends_on = None

_log = logging.getLogger("alembic.runtime.migration")

_PROVIDER = "claude-oauth"
_NOTICE = "claude_sign_in_retired"
#: Every model name the provider had, those retired before it included, some of
#: them with the 1M context window. One spelling for Python and PostgreSQL.
_NAME = "^claude-[a-z0-9.-]+-oauth(-1m)?$"

_SLOTS = (
    "preferred_model",
    "preferred_background_model",
    "fetch_model",
    "compaction_model",
    "summarization_model",
)
_LISTS = ("starred_models", "hidden_quick_access_models")

# Whether ``{name}`` is retired for its owner: a name of the provider's, unless
# the user has a custom model or provider of their own under it (read after the
# preferences were rewritten), or one they gave a custom model or a custom
# provider on it.
_RETIRED = f"""(
    {{name}} ~ '{_NAME}' AND NOT EXISTS (
        SELECT 1 FROM user_preferences p WHERE p.user_id = {{owner}} AND jsonb_path_exists(
            COALESCE(p.model_preference->'custom_models', p.other_preference->'custom_models', '[]')
            || COALESCE(p.model_preference->'custom_providers', p.other_preference->'custom_providers', '[]'),
            '$[*] ? (@.name == $name)', jsonb_build_object('name', {{name}})
        )
    )
    OR ({{owner}}, {{name}}) IN (SELECT * FROM unnest(CAST(:users AS text[]), CAST(:names AS text[])))
)"""

_NAMED = (
    # A workspace bot's model was picked from its maker's. Before the threads:
    # each new conversation copies it, and an edit writes the two in this order.
    (
        "bots",
        f"""
        UPDATE bots b SET llm_model = NULL
        WHERE {_RETIRED.format(owner="b.created_by", name="b.llm_model")}
        """,
    ),
    # A shared workspace belongs to a holder who is no person: its threads name
    # the models of whoever started them (``created_by``, NULL elsewhere).
    (
        "threads",
        f"""
        UPDATE conversation_threads t SET llm_model = NULL
        FROM workspaces w
        WHERE t.llm_model IS NOT NULL AND w.workspace_id = t.workspace_id
          AND {_RETIRED.format(owner="COALESCE(t.created_by, w.user_id)", name="t.llm_model")}
        """,
    ),
    (
        "automations",
        f"""
        UPDATE automations a SET llm_model = NULL
        WHERE {_RETIRED.format(owner="a.user_id", name="a.llm_model")}
        """,
    ),
    (
        "subagents",
        f"""
        UPDATE user_subagents s SET fields = s.fields - 'model'
        WHERE {_RETIRED.format(owner="s.user_id", name="s.fields->>'model'")}
        """,
    ),
)


def _object(value) -> dict:
    return dict(value) if isinstance(value, dict) else {}


def without_sign_in(model_preference, other_preference) -> tuple[dict, dict, set[str]]:
    """Both preference columns with every trace of the sign-in taken out, and
    the names the user had given custom models and providers on it."""
    model, other = _object(model_preference), _object(other_preference)

    def entries(key: str) -> tuple[dict, list[dict]]:
        """The column ``key`` is read from, ``other_preference`` only where the
        newer one lacks it, and its entries that are objects."""
        bag = model if key in model else other
        saved = bag.get(key)
        return bag, [entry for entry in saved if isinstance(entry, dict)] if isinstance(saved, list) else []

    bag, providers = entries("custom_providers")
    built_on = [p for p in providers if p.get("parent_provider") == _PROVIDER]
    # Lists, not sets: the provider looked up in one may be any JSON value.
    built_names = [p["name"] for p in built_on if isinstance(p.get("name"), str)]
    retired = [_PROVIDER, *built_names]
    kept_names = {p["name"] for p in providers if p not in built_on and isinstance(p.get("name"), str)}
    if built_on:
        bag["custom_providers"] = [p for p in bag["custom_providers"] if p not in built_on]
    bag, customs = entries("custom_models")
    on_it = [c for c in customs if c.get("provider") in retired]
    if on_it:
        bag["custom_models"] = [c for c in bag["custom_models"] if c not in on_it]
    own = {c["name"] for c in customs if c not in on_it and isinstance(c.get("name"), str)}
    # A custom provider's own name can be picked as a model too.
    gone = {*built_names, *(c["name"] for c in on_it if isinstance(c.get("name"), str))} - own

    def dead(name) -> bool:
        return isinstance(name, str) and (
            name in gone or (name not in own | kept_names and re.match(_NAME, name) is not None)
        )

    for slot in _SLOTS:
        if dead(model.get(slot)):
            del model[slot]
            # The pre-034 copy is read underneath: cleared alone, the slot
            # would bring back a choice the user replaced long ago.
            other.pop(slot, None)
        elif dead(other.get(slot)):
            del other[slot]
    for bag, keys in ((model, ("fallback_models",)), (other, ("fallback_models", *_LISTS))):
        for key in keys:
            if isinstance(bag.get(key), list):
                bag[key] = [name for name in bag[key] if not dead(name)]
    if isinstance(model.get("profiles"), dict):
        model["profiles"] = {name: entry for name, entry in model["profiles"].items() if not dead(name)}
    if isinstance(other.get("feature_overrides"), dict):
        other["feature_overrides"] = {k: v for k, v in other["feature_overrides"].items() if k != "claude_oauth"}
    other.pop("claude_sign_in_notice_dismissed", None)
    return model, other, gone


def _rewrite_preferences(bind) -> list[tuple[str, str]]:
    """Rewrite every row the sign-in left something in; returns each custom
    name that went, with its user."""
    rows = bind.execute(
        text(
            r"""
            SELECT p.user_id, p.model_preference, p.other_preference
            FROM user_preferences p
            WHERE p.model_preference::text ~ 'claude-[^"]*oauth'
               OR p.other_preference::text ~ 'claude-[^"]*oauth|claude_oauth|claude_sign_in_notice_dismissed'
            FOR UPDATE
            """
        )
    ).fetchall()
    rewritten, gone = 0, []
    for user_id, model_was, other_was in rows:
        model, other, names = without_sign_in(model_was, other_was)
        gone += [(user_id, name) for name in sorted(names)]
        if (model, other) == (_object(model_was), _object(other_was)):
            continue
        bind.execute(
            text(
                """
                UPDATE user_preferences
                SET model_preference = CAST(:model AS jsonb), other_preference = CAST(:other AS jsonb)
                WHERE user_id = :user_id
                """
            ),
            {"user_id": user_id, "model": json.dumps(model), "other": json.dumps(other)},
        )
        rewritten += 1
    _log.info(f"193: preferences rewritten {rewritten}")
    return gone


def upgrade() -> None:
    bind = op.get_bind()
    bind.execute(text("SET LOCAL lock_timeout = '5s'"))
    gone = _rewrite_preferences(bind)
    owned = {"users": [user for user, _ in gone], "names": [name for _, name in gone]}
    counts = {name: bind.execute(text(sql), owned).rowcount for name, sql in _NAMED}
    # One statement, so a sign-in stored a moment before is never deleted untold.
    counts["sign_ins"] = bind.execute(
        text(
            f"""
            WITH signed_in AS (
                DELETE FROM user_oauth_tokens WHERE provider = '{_PROVIDER}' RETURNING user_id
            )
            INSERT INTO user_preferences (user_id, other_preference)
            SELECT t.user_id, '{{"{_NOTICE}": true}}'::jsonb
            FROM signed_in t JOIN users u ON u.user_id = t.user_id
            ON CONFLICT (user_id) DO UPDATE SET other_preference =
                CASE WHEN jsonb_typeof(user_preferences.other_preference) = 'object'
                     THEN user_preferences.other_preference ELSE '{{}}'::jsonb END
                || EXCLUDED.other_preference
            """
        )
    ).rowcount
    _log.info(f"193: Claude sign-in retired {counts}")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        f"UPDATE user_preferences SET other_preference = other_preference - '{_NOTICE}' "
        f"WHERE other_preference ? '{_NOTICE}'"
    )
