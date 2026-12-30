"""WebSocket clients share the SSH gateway's machine admission and login policy."""

import asyncio
import socket
from contextlib import asynccontextmanager
from urllib.parse import urlsplit

import asyncssh
import pytest
from websockets.asyncio.client import connect
from websockets.exceptions import InvalidStatus

from src.server.ssh_gateway import admission, websocket
from src.server.ssh_gateway.login import GATEWAY_DIALER
from src.server.ssh_gateway.server import Gateway
from tests.unit.server.ssh_gateway.gateway_fakes import KEX, TUNNEL, _until

pytestmark = [
    pytest.mark.needs_host("loopback"),
    pytest.mark.enable_socket,
    pytest.mark.asyncio,
]


def client(url, source="192.0.2.1"):
    return connect(url, additional_headers={"X-Real-IP": source}, proxy=None)


@asynccontextmanager
async def serving(worker):
    gateway = Gateway(worker.convert_to_public())
    host = asyncssh.generate_private_key("ecdsa-sha2-nistp384")
    options = gateway._ssh_options(host, KEX)
    async with asyncio.timeout(10), websocket.listener(0, gateway, options) as edge:
        base = f"ws://127.0.0.1:{edge.sockets[0].getsockname()[1]}"
        yield base + "/langalpha/ssh", gateway, host


async def test_websocket_limits_and_teardown(monkeypatch):
    monkeypatch.setattr(admission, "unchecked_slots", lambda: 4)
    async with serving(asyncssh.generate_private_key("ssh-ed25519")) as (
        url,
        gateway,
        _,
    ):
        for bad, origin, status in [
            (url + "?host=other", None, 403),
            (url, "https://example.org", 403),
            (url, None, 400),
        ]:
            with pytest.raises(InvalidStatus) as exc:
                await connect(bad, origin=origin, proxy=None)
            assert exc.value.response.status_code == status
        # A proxy that appends to an incoming header has not replaced it.
        for values in (["192.0.2.1", "192.0.2.2"], ["192.0.2.1, 192.0.2.2"]):
            with pytest.raises(InvalidStatus) as exc:
                await connect(
                    url,
                    additional_headers=[("X-Real-IP", value) for value in values],
                    proxy=None,
                )
            assert exc.value.response.status_code == 400
        assert not gateway._connections
        async with client(url) as ws:
            assert (await ws.recv()).startswith(b"SSH-2.0-")
            async with client(url) as full:
                await full.wait_closed()
                assert full.close_code == 1013
            await ws.send("invalid")
            await ws.wait_closed()
            assert ws.close_code == 1003
        await _until(lambda: not gateway._connections)


async def test_small_file_budget_limits_relays_and_unfinished_upgrades(monkeypatch):
    # Four descriptors allow one relay plus one client still sending HTTP.
    monkeypatch.setattr(admission, "unchecked_slots", lambda: 4)
    async with serving(asyncssh.generate_private_key("ssh-ed25519")) as (
        url,
        gateway,
        _,
    ):
        port = urlsplit(url).port
        async with client(url) as live:
            assert (await live.recv()).startswith(b"SSH-2.0-")
            reader, pending = await asyncio.open_connection("127.0.0.1", port)
            try:
                overflow, writer = await asyncio.open_connection("127.0.0.1", port)
                try:
                    assert await overflow.read(1) == b""
                finally:
                    writer.close()
                # The admitted client can still finish its HTTP request.
                pending.write(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
                assert (await reader.readline()).startswith(b"HTTP/1.1 403")
            finally:
                pending.close()
        await _until(lambda: not gateway._connections)
        async with client(url) as replacement:
            assert (await replacement.recv()).startswith(b"SSH-2.0-")


async def test_only_machines_log_in_and_share_admission_by_real_source(
    monkeypatch, tunnels
):
    monkeypatch.setattr(admission, "MAX_UNCHECKED_PER_SOURCE", 1)
    worker = asyncssh.generate_private_key("ssh-ed25519")
    key = asyncssh.generate_private_key("ecdsa-sha2-nistp384")
    tunnels.tunnel_rows = {
        TUNNEL: {"tunnel_id": TUNNEL, "public_key": key.export_public_key().decode()}
    }
    async with serving(worker) as (url, gateway, host), client(url) as idle:
        assert (await idle.recv()).startswith(b"SSH-2.0-")
        async with client(url) as same:
            await same.wait_closed()
        for username, identity in ((GATEWAY_DIALER, worker), (TUNNEL, key)):
            async with client(url, "192.0.2.2") as ws:
                left, right = socket.socketpair()
                reader, writer = await asyncio.open_connection(sock=left)
                pump = asyncio.create_task(websocket._copy(ws, reader, writer))
                try:
                    async with asyncssh.connect(
                        "gateway",
                        sock=right,
                        username=username,
                        client_keys=[identity],
                        known_hosts=([host.convert_to_public()], [], []),
                        agent_path=None,
                        config=None,
                        kex_algs=KEX,
                    ):
                        assert username == TUNNEL
                        await _until(lambda: TUNNEL in gateway._logins)
                except asyncssh.PermissionDenied:
                    assert username == GATEWAY_DIALER
                finally:
                    pump.cancel()
                    await asyncio.gather(pump, return_exceptions=True)


@pytest.mark.parametrize("enabled", [False, True])
async def test_listening_is_independent_of_advertising(monkeypatch, enabled):
    from src.server.ssh_gateway import server
    from src.server.services.ssh_tunnels import GatewayAddress

    monkeypatch.setenv("SSH_GATEWAY_WSS_LISTEN", "1" if enabled else "0")
    monkeypatch.setenv("SSH_GATEWAY_WSS", "0" if enabled else "1")
    monkeypatch.setattr(
        server, "gateway_listen", lambda: GatewayAddress("127.0.0.1", 0)
    )
    monkeypatch.setattr(server, "gateway_dial_listen", lambda: None)
    listen = websocket.listener
    monkeypatch.setattr(websocket, "listener", lambda _, *args: listen(0, *args))
    gateway = Gateway(asyncssh.generate_private_key("ssh-ed25519").convert_to_public())
    listeners = await gateway.listen(asyncssh.generate_private_key("ssh-ed25519"), KEX)
    try:
        assert len(listeners) == 1 + int(enabled)
    finally:
        for listener in listeners:
            listener.close()
            await listener.wait_closed()


async def test_one_frame_can_drain_over_multiple_stall_intervals(monkeypatch):
    monkeypatch.setattr(websocket, "_STALL", 0.01)
    flushed = asyncio.Event()

    class Draining(asyncio.WriteTransport):
        queued = websocket._FRAME

        def get_write_buffer_size(self):
            self.queued -= 8192
            if self.queued == 0:
                flushed.set()
            return self.queued

    async with asyncio.timeout(2):
        await websocket._flush(Draining(), flushed.wait())
    assert flushed.is_set()


async def test_stalled_write_is_cancelled_and_reaped(monkeypatch):
    monkeypatch.setattr(websocket, "_STALL", 0.01)
    ended = asyncio.Event()

    class Stuck(asyncio.WriteTransport):
        def get_write_buffer_size(self):
            return websocket._FRAME

    async def write():
        try:
            await asyncio.Event().wait()
        finally:
            ended.set()

    async with asyncio.timeout(2):
        with pytest.raises(TimeoutError, match="stalled"):
            await websocket._flush(Stuck(), write())
    assert ended.is_set()
