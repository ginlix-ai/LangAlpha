"""The user's profile as JSON files: the agent's preferences and the account
itself (``user.json``, the ``users`` row), beside the files the running packs
add to the folder.

Served by ``UserDataBackend`` (`.agents/user/profile/`). ``user_data_io``
parses, diffs and writes each file's rows; this adds what a save needs on top:
the rows as the save's own transaction reads them, the lock every writer of the
profile takes, the rows each plan would delete, named for a refusal, and what
every save that wrote does after its commit. A pack's file builds on
``ProfileFile`` for the same.
"""

from __future__ import annotations

from collections.abc import Mapping
from functools import lru_cache
from types import MappingProxyType
from typing import Any, ClassVar, NamedTuple

from psycopg.rows import dict_row

import src.packs as packs
from src.server.agent_files.db_json_route import README_FILE, DbJsonFile, Plan
from harness.core.paths import USER_DATA_FILES, SandboxLayout
from harness.core.sandbox.livefs_mount import CallContext
from src.packs import PackError
from src.server.database import user as user_db
from src.server.database.user_lock import lock_user_profile
from src.server.services import user_data_io as io
from src.server.services.onboarding import maybe_complete_onboarding

PREFERENCE_FILE = "preference.json"
USER_FILE = "user.json"
# The folder's files in the order it lists them, the packs' among them, which
# the web's path classifier is generated from.
_ORDER = USER_DATA_FILES[SandboxLayout.USER_PROFILE_DIR]

Rows = list[dict[str, Any]]
Preferences = dict[str, Any] | None
UserRow = dict[str, Any] | None


def render_payload(payload: dict[str, Any]) -> tuple[str, str]:
    """A serialized payload as the file and its version."""
    # The agent sees the business content only; the version goes beside it.
    version = payload.pop("__version__")
    return io.serialize_json(payload), version


async def fetch_rows(conn: Any, query: str, user_id: str) -> Rows:
    """The user's rows ``query`` selects, on ``conn``'s transaction."""
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(query, (user_id,))
        return [dict(row) for row in await cur.fetchall()]


async def _drop_caches(user_id: str) -> None:
    # The prompt's profile holds the account and the agent's preferences,
    # and the preference cache is what the onboarding rule reads next.
    await user_db.invalidate_user_profile_cache(user_id)
    await user_db.invalidate_user_prefs_cache(user_id)


class ProfileFile[R, P, C](DbJsonFile[R, P, C]):
    """A file of the profile folder: the lock and the after-commit every one
    of them shares, a pack's included."""

    #: A pack's file's section of the folder's README, which documents only
    #: the files a deployment serves.
    readme: ClassVar[str] = ""

    async def lock(self, user_id: str, conn: Any) -> None:
        """Same key for every file of the folder, so an in-flight write of
        any one blocks the others: the version is per file, and interleaved
        writes across files can still produce inconsistent reads. The
        dashboard writers of the others take it too, which is why they need
        no ``hold``."""
        async with conn.cursor() as cur:
            await lock_user_profile(cur, user_id)

    async def committed(self, user_id: str, changes: C) -> None:
        """After a save that wrote: drop what caches the rows, then complete
        onboarding by its fallback rule, since a save can be the one that
        meets it. Dropped after the commit, or a reader could cache the old
        rows again."""
        if changes:
            await _drop_caches(user_id)
            await maybe_complete_onboarding(user_id)


# What a save writes: the values, over the row the version check read.
PreferenceChanges = tuple[dict[str, Any], Preferences] | None


class PreferenceFile(ProfileFile[Preferences, dict[str, Any], PreferenceChanges]):
    async def fetch(self, user_id: str, conn: Any = None) -> Preferences:
        if conn is None:
            return await io.fetch_preferences_for_user(user_id)
        found = await fetch_rows(
            conn,
            """
            SELECT user_preference_id, user_id, risk_preference, investment_preference,
                   agent_preference, other_preference, created_at, updated_at
            FROM user_preferences
            WHERE user_id = %s
            """,
            user_id,
        )
        return found[0] if found else None

    def render(self, rows: Preferences) -> tuple[str, str]:
        return render_payload(io.serialize_preferences(rows))

    async def parse(
        self, user_id: str, call: CallContext, content: str, served: str | None
    ) -> dict[str, Any]:
        return io.parse_preferences(content)

    def plan(self, call: CallContext, parsed: dict[str, Any], rows: Preferences) -> Plan[PreferenceChanges]:
        # Checked here rather than in ``parse``: a structured value the row
        # already holds passes, so the check needs the row the save locked.
        parsed = io.check_preferences(parsed, rows)
        # A rewrite with identical content opens no write.
        if io.preferences_equal(rows, parsed):
            return Plan(None)
        cleared = sorted(k for k, v in parsed.items() if not v and (rows or {}).get(k))
        return Plan((parsed, rows), cleared)

    async def commit(self, user_id: str, changes: PreferenceChanges, conn: Any) -> None:
        if changes is not None:
            async with conn.cursor() as cur:
                await io.write_preferences(cur, *changes, user_id)


# The columns a save sets, by name; empty when it sets none.
UserChanges = dict[str, Any]


class UserFile(ProfileFile[UserRow, dict[str, Any], UserChanges]):
    async def fetch(self, user_id: str, conn: Any = None) -> UserRow:
        """During a save, the row is locked too: the account's own endpoint
        writes it without the profile lock, and a save must not land over a
        change its version check never saw."""
        if conn is None:
            return await io.fetch_user_for_user(user_id)
        found = await fetch_rows(
            conn,
            """
            SELECT name, timezone, locale, onboarding_completed
            FROM users
            WHERE user_id = %s
            FOR NO KEY UPDATE
            """,
            user_id,
        )
        return found[0] if found else None

    def render(self, rows: UserRow) -> tuple[str, str]:
        return render_payload(io.serialize_user(rows))

    async def parse(
        self, user_id: str, call: CallContext, content: str, served: str | None
    ) -> dict[str, Any]:
        return io.parse_user(content)

    def plan(self, call: CallContext, parsed: dict[str, Any], rows: UserRow) -> Plan[UserChanges]:
        return Plan(io.diff_user(parsed, rows))

    async def commit(self, user_id: str, changes: UserChanges, conn: Any) -> None:
        if changes:
            async with conn.cursor() as cur:
                await io.write_user(cur, changes, user_id)

    async def committed(self, user_id: str, changes: UserChanges) -> None:
        if "onboarding_completed" in changes:
            # The writer set it, and the fallback rule would undo a reset.
            await _drop_caches(user_id)
        else:
            await super().committed(user_id, changes)


#: The files every deployment serves, by name.
BASE_FILES: Mapping[str, DbJsonFile[Any, Any, Any]] = MappingProxyType(
    {PREFERENCE_FILE: PreferenceFile(), USER_FILE: UserFile()}
)


class _Table(NamedTuple):
    files: Mapping[str, DbJsonFile[Any, Any, Any]]
    # File name -> the pack on disk that adds it and does not run here.
    absent: Mapping[str, str]
    # The running packs' files' sections of the README, in declared order.
    readme: str


def profile_files() -> Mapping[str, DbJsonFile[Any, Any, Any]]:
    """The folder's files by name, the base's and the running packs', in the
    order ``USER_DATA_FILES`` lists them; a name it does not list follows, in
    pack order. Every reader sorts the names, so the order only keeps the
    table as the folder has always listed it."""
    return _table(packs.declared("profile_files"), packs.declared("user_data")).files


def readme_sections() -> str:
    """The running packs' sections of the folder's README, one for each file
    they add, packs in order and each pack's files as it declares them."""
    return _table(packs.declared("profile_files"), packs.declared("user_data")).readme


def unserved(name: str) -> str | None:
    """Why ``name`` is not served here when a pack on disk that does not run
    adds it; None for any other name."""
    pack = _table(packs.declared("profile_files"), packs.declared("user_data")).absent.get(name)
    if pack is None:
        return None
    return f"it is the {pack} pack's, and this deployment does not run that pack"


@lru_cache(maxsize=8)
def _table(names: packs.Declared, data: packs.Declared) -> _Table:
    # Keyed on what the packs declare, so a test that runs other packs reads
    # its own table and nothing has to be reset; the server builds it at boot,
    # so a clash stops the start rather than the first read.
    owner: dict[str, str] = {}
    for pack_name, declared in names.all:
        for name in declared:
            # The base's file would never be read under that name again.
            if name in BASE_FILES or name == README_FILE:
                raise PackError(
                    f"{packs.owner_words(pack_name)} adds the profile file {name!r}, "
                    f"which is a base file"
                )
            # A save would land in whichever pack's rows came first.
            if name in owner:
                raise PackError(
                    f"{packs.owner_words(owner[name], pack_name)} both add the "
                    f"profile file {name!r}"
                )
            owner[name] = pack_name
    makers = dict(data.running)
    files: dict[str, DbJsonFile[Any, Any, Any]] = {}
    sections: list[str] = []
    for pack_name, declared in names.running:
        if pack_name not in makers:
            raise PackError(
                f"{packs.owner_words(pack_name)} adds profile files and no user_data to serve them"
            )
        served = makers[pack_name]().profile_files()
        if set(served) != set(declared):
            raise PackError(
                f"{packs.owner_words(pack_name)} adds the profile files {sorted(declared)!r} "
                f"and serves {sorted(served)!r}"
            )
        files.update((name, served[name]) for name in declared)
        sections.extend(getattr(served[name], "readme", "") for name in declared)
    files.update(BASE_FILES)
    listed = {name: at for at, name in enumerate(_ORDER)}
    ordered = sorted(files, key=lambda name: listed.get(name, len(listed)))
    running = {pack_name for pack_name, _ in names.running}
    absent = {name: pack for name, pack in owner.items() if pack not in running}
    return _Table(
        MappingProxyType({name: files[name] for name in ordered}),
        MappingProxyType(absent),
        "".join(sections),
    )
