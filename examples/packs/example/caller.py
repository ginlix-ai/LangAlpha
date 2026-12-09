"""A caller value: the tenant the reading service is told a request is for,
under a header an operator's built-in names in its ``identity_headers``
(``{X-Reader-Tenant: example_tenant_name}``), beside the base's ``user_id``.

For a service that reads who is calling from a header rather than an
argument. The relay sends it over every other header, so neither the model
nor the config can name another tenant. A user the operator has put in no
tenant has no value (None), and the header is left out. A store that cannot
be read refuses the request, and so does a tenant name one header cannot
carry (outside ASCII, say), since the service would otherwise take them for
one in no tenant; a value that would rather leave the header out for a name
it cannot send returns None for it itself.

``value`` imports ``reader_store`` where it runs, as a value's functions
import their readers: the pack's declaration is read where the pack does not
run too.
"""

from __future__ import annotations

import asyncio

from src.server.pack_api.relay import Caller, CallerValue


async def _tenant(caller: Caller) -> str | None:
    from src.packs.example.reader_store import store_path, tenant_of

    path = store_path()
    if path is None:
        raise RuntimeError("EXAMPLE_READER_STORE is not set")
    return await asyncio.to_thread(tenant_of, path, caller.user_id)


TENANT_NAME = CallerValue(value=_tenant)
