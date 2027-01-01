"""A real asyncssh server on loopback, for what the client negotiates with one."""

from __future__ import annotations

from contextlib import asynccontextmanager

import asyncssh

from harness.core.sandbox.providers._ssh_connect import SSHTarget


@asynccontextmanager
async def ssh_server(*, client_key_type: str = "ssh-ed25519", **options):
    """Yields the target that reaches it, its host key pinned, and the client
    key it lets in. ``options`` are ``asyncssh.listen``'s."""
    host_key = asyncssh.generate_private_key("ssh-ed25519")
    client_key = asyncssh.generate_private_key(client_key_type)
    server = await asyncssh.listen(
        "127.0.0.1",
        0,
        server_host_keys=[host_key],
        authorized_client_keys=asyncssh.import_authorized_keys(
            client_key.export_public_key().decode()
        ),
        config=None,
        **options,
    )
    try:
        target = SSHTarget(
            host="127.0.0.1",
            port=server.sockets[0].getsockname()[1],
            username="alex",
            host_key=host_key.export_public_key().decode(),
            key_owner="u1",
            allow_private=True,
        )
        yield target, client_key.export_private_key().decode()
    finally:
        server.close()
        await server.wait_closed()
