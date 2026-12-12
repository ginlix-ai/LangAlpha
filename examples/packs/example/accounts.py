"""Readers the operator enrolls: a person the operator gave a login at the
sign-in server that is not their mailbox (a user name, or a shared reading
room's device), whose account is written here under the address their
tenant knows them by. The app then knows them by that address, as it finds
members by it, rather than by the login's.

The pack declares the provider these accounts record (``ENROLLED``, in
``ServerPart.auth_providers``), so a sign-in leaves the address alone and
only another enrolment changes it, also while the pack is left out of
``packs``. The operator enrolls a person after making their login and
before they first sign in. Enrolment writes a new account, an account
enrolled before, or a stub that records no provider and holds no email; it
refuses, writing nothing, an account that records another provider (one
that has signed in already records the sign-in server's) and one that
records none but holds an address, since its sign-in owns that address. It
also refuses on a deployment that does not run the pack. The operator
writes only an address they know is the reader's: the account stores it
lower-cased, and one another account already holds is not refused, though
a lookup by it then finds neither.

Run from the command line, in the backend's environment with this pack's
root configured and the pack in ``packs``; a pack outside ``src/packs`` is
found under ``src.packs`` once the roots are read, so the command reads them
first::

    python -c 'import sys, src.packs; src.packs.available_packs(); \
        from src.packs.example.accounts import main; sys.exit(main())' \
        USER_ID EMAIL [NAME [PICTURE_URL]]

``USER_ID`` is the sign-in server's id for the login. A name and an
``https`` picture, the tenant directory's, are filled in only where the
account has none, so ones the reader set stay theirs.

The command runs outside the server, so it connects the shared cache itself
(``pack_api.cache``) for the pack API to drop the account's cached prompt
profile. Where the cache cannot be reached, it enrolls all the same, and a
profile cached before lasts until it expires.
"""

from __future__ import annotations

import asyncio
import sys
from collections.abc import Callable, Sequence
from typing import Any

from src.packs.example.audience import Connect, connect

PROG = "src.packs.example.accounts"

#: The provider an enrolled reader's account records; ``pack.py`` spells it
#: out, so the pack loads without this module.
ENROLLED = "example_enrolled"


#: The shared cache's client, as ``pack_api.cache`` gives it.
Cache = Callable[[], Any]


def _cache() -> Any:
    from src.server.pack_api.cache import get_cache_client

    return get_cache_client()


async def enroll(
    user_id: str,
    email: str,
    name: str | None = None,
    picture: str | None = None,
    *,
    connect: Connect = connect,
    cache: Cache = _cache,
) -> dict[str, Any]:
    """Write ``user_id``'s account under ``ENROLLED`` with ``email``, and
    ``name`` and ``picture`` where it has none; the account's row. Raises
    ``AccountRefused`` when this deployment does not run the pack or the
    account is the sign-in server's. For a process the server does not run
    in: it connects the shared cache for the length of the call."""
    from src.server.pack_api.users import create_user_from_auth, fill_profile

    client = cache()
    try:
        await client.connect()
        connected = True
    except Exception:  # noqa: BLE001 - the enrolment does not need the cache
        connected = False
    try:
        async with connect() as conn:
            row = await create_user_from_auth(
                user_id, auth_provider=ENROLLED, email=email, conn=conn
            )
            if name or picture:
                await fill_profile(
                    user_id, auth_provider=ENROLLED, name=name, avatar_url=picture, conn=conn
                )
    finally:
        if connected:
            await client.disconnect()
    return row


def main(
    argv: Sequence[str] | None = None, *, connect: Connect = connect, cache: Cache = _cache
) -> int:
    from src.server.pack_api.users import AccountRefused

    args = [arg.strip() for arg in (sys.argv[1:] if argv is None else argv)]
    picture = args[3] if len(args) == 4 else None
    if (
        len(args) not in (2, 3, 4)
        or not args[0]
        or args[1].count("@") != 1
        or (picture is not None and not picture.startswith("https://"))
    ):
        print(f"usage: {PROG} USER_ID EMAIL [NAME [PICTURE_URL]]", file=sys.stderr)
        return 2
    user_id, email = args[0], args[1]
    name = args[2] if len(args) >= 3 and args[2] else None
    try:
        row = asyncio.run(enroll(user_id, email, name, picture, connect=connect, cache=cache))
    except AccountRefused as e:
        print(f"{PROG}: not enrolled: {e}", file=sys.stderr)
        return 1
    except Exception as e:  # noqa: BLE001 - said, and the exit code says it
        print(f"{PROG}: {type(e).__name__}: {e}", file=sys.stderr)
        return 1
    # The address as stored, which is not always as typed.
    print(f"enrolled {user_id} as {row.get('email') or email}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
