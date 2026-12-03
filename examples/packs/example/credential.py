"""A credential kind: what the egress relay sends a reading service the
operator declares as a built-in MCP server with ``auth: example_reader``.

A kind usually reads the caller's own credential from the pack's rows on
every call, so a revoked one stops the next request. This sample sends one
token the deployment holds, from its environment, which keeps it free of a
table; ``configured`` turns the server off at startup when there is none.
"""

from __future__ import annotations

import os

from src.server.pack_api.relay import (
    Caller,
    Credential,
    CredentialKind,
    RelayError,
    RelayRejection,
)

TOKEN_ENV = "EXAMPLE_READER_TOKEN"


async def _credential_for(caller: Caller) -> Credential:
    token = os.environ.get(TOKEN_ENV, "")
    if not token:
        # Said without the token, which never reaches the computer.
        raise RelayRejection(
            503, RelayError.CREDENTIAL_UNAVAILABLE, "the reading service is not set up here"
        )
    return Credential(headers={"authorization": f"Bearer {token}"})


READER = CredentialKind(
    sets=frozenset({"authorization"}),
    credential_for=_credential_for,
    configured=lambda: bool(os.environ.get(TOKEN_ENV)),
)
