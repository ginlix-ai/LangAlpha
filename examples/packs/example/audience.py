"""An audience source: which roles each user holds for the sample reading
service, which an operator's built-in names as its audience's
``role_source`` (``audience: {roles: [reader], role_source: example_roles}``)
to offer the service only to users holding one of those roles.

The roles are kept on each user's row in the same file as their token
(``reader_store``), and given or taken away from the command line, in the
backend's environment with this pack's root configured. A pack outside
``src/packs`` is found under ``src.packs`` once the roots are read, so the
command reads them first::

    python -c 'import sys, src.packs; src.packs.available_packs(); \
        from src.packs.example.audience import main; sys.exit(main())' \
        grant|revoke USER_ID ROLE

Each run bumps every workspace of the user's MCP config version, so the
server comes or goes on their next turn; the relay refuses their calls to it
from the moment the role is gone, whatever their computer still has. The
version is bumped after the file is written, so a turn that resolves in
between can only pair the new roles with the old version, which the next
turn resolves again. It connects with the database settings the server
reads (``DB_HOST``, ``DB_PORT``, ``DB_NAME``, ``DB_USER``, ``DB_PASSWORD``,
``DB_SSLMODE``).

``_roles`` imports ``reader_store`` where it runs, as a source's functions
import their readers: the pack's declaration is read where the pack does not
run too.
"""

from __future__ import annotations

import asyncio
import os
import sys
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Any

from src.server.pack_api.relay import AudienceSource

PROG = "src.packs.example.audience"


async def _roles(user_id: str) -> frozenset[str] | None:
    from src.packs.example.reader_store import roles_of, store_path

    path = store_path()
    if path is None:
        # Not set up here: no answer, which withholds the service.
        return None
    return await asyncio.to_thread(roles_of, path, user_id)


ROLES = AudienceSource(roles=_roles)


@asynccontextmanager
async def connect() -> AsyncIterator[Any]:
    """One connection set as the server's pool sets its own: autocommit, no
    prepared statements."""
    import psycopg
    from psycopg.conninfo import make_conninfo

    conninfo = make_conninfo(
        host=os.getenv("DB_HOST", "localhost"),
        port=os.getenv("DB_PORT", "5432"),
        dbname=os.getenv("DB_NAME", "postgres"),
        user=os.getenv("DB_USER", "postgres"),
        password=os.getenv("DB_PASSWORD", "postgres"),
        sslmode=os.getenv("DB_SSLMODE", "prefer"),
        connect_timeout=10,
    )
    conn = await psycopg.AsyncConnection.connect(
        conninfo, autocommit=True, prepare_threshold=None
    )
    try:
        yield conn
    finally:
        await conn.close()


Connect = Callable[[], AbstractAsyncContextManager[Any]]


async def change_role(
    user_id: str, role: str, *, held: bool, connect: Connect = connect
) -> bool:
    """Give ``user_id`` the ``role`` or take it away, and bump their
    workspaces' MCP config version; whether it changed what they hold. The
    bump is made either way, so a run whose bump failed after the file was
    written is mended by running it again."""
    from src.packs.example.reader_store import set_role, store_path
    from src.server.pack_api.db import get_db_connection, lock_user_writes
    from src.server.pack_api.mcp_catalog import bump_user_versions

    path = store_path()
    if path is None:
        raise RuntimeError("EXAMPLE_READER_STORE is not set")
    changed = await asyncio.to_thread(set_role, path, user_id, role, held=held)
    async with connect() as conn, get_db_connection(conn) as db, db.transaction():
        async with db.cursor() as cur:
            # Before the bump, as every bump takes it: a workspace inserted
            # after the bump's snapshot would otherwise keep the old version.
            await lock_user_writes(cur, user_id)
            await bump_user_versions(cur, user_id)
    return changed


def main(argv: Sequence[str] | None = None, *, connect: Connect = connect) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if len(args) != 3 or args[0] not in ("grant", "revoke") or not args[2].strip():
        print(f"usage: {PROG} grant|revoke USER_ID ROLE", file=sys.stderr)
        return 2
    verb, user_id, role = args[0], args[1], args[2].strip()
    try:
        changed = asyncio.run(
            change_role(user_id, role, held=verb == "grant", connect=connect)
        )
    except Exception as e:  # noqa: BLE001 - said, and the exit code says it
        print(f"{PROG}: {type(e).__name__}: {e}", file=sys.stderr)
        return 1
    done = "gave" if verb == "grant" else "took from"
    print(
        f"{done} {user_id} the role {role!r}" if changed else f"{user_id}'s roles are unchanged",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
