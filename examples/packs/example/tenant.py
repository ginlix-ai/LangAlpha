"""An argument source: the tenant the reading service answers a call for,
filled by the host from the caller, which an operator's built-in names in its
``host_arguments`` (``{tenant: example_tenant}``).

The service scopes what it reads by the ``tenant`` a call carries and trusts
it, so the model is never shown the parameter and cannot set it: the relay
writes the caller's own tenant over whatever the call says. A user the
operator has put in no tenant is refused before anything is dialled, with how
they get one.

``fill`` imports ``reader_store`` where it runs, as a source's functions
import their readers: the pack's declaration is read where the pack does not
run too.
"""

from __future__ import annotations

import asyncio

from src.server.pack_api.relay import ArgumentSource, Caller, RelayError, RelayRejection


async def _fill(caller: Caller) -> dict[str, str]:
    from src.packs.example.reader_store import store_path, tenant_of

    path = store_path()
    if path is None:
        raise RelayRejection(
            503, RelayError.CALLER_UNRESOLVED, "the reading service is not set up here"
        )
    tenant = await asyncio.to_thread(tenant_of, path, caller.user_id)
    if tenant is None:
        # How the user gets one, never another user's.
        raise RelayRejection(
            403, RelayError.CALLER_UNRESOLVED, "they ask the operator to put them in a tenant"
        )
    return {"tenant": tenant}


TENANT = ArgumentSource(params=frozenset({"tenant"}), fill=_fill)
