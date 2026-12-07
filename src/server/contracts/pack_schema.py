"""What a pack's own migration chain may rely on in the base's schema.

A pack's revisions change only the pack's tables (``ServerPart.tables``); the
base's they may only point at, through the columns and call the functions
listed here, which the variant contract prints (``src/packs/CONTRACT.txt``) so
a base change to one reaches every pack's upgrade notes. A new entry is a
promise the base makes, reviewed as a base change.
"""

#: The base revision from which packs keep chains of their own: no later base
#: revision names a pack's table, and every pack revision requires the base at
#: or past it.
BASE_CUT = "159"

#: (table, column) a pack's table may hold a foreign key to.
PACK_FOREIGN_KEYS: tuple[tuple[str, str], ...] = (
    ("users", "user_id"),
    ("workspaces", "workspace_id"),
    ("conversation_threads", "conversation_thread_id"),
)

#: Base functions a pack's trigger may execute; a pack never defines one.
PACK_BASE_FUNCTIONS: tuple[str, ...] = ("update_updated_at_column",)
