"""Who a relayed built-in call is from and for, as the vendor is told it.

The deployment is the client: the product's name is the ``User-Agent`` and
the frame's client info, replaced whole, on every request of a platform
grant, written on the frame the relay inspected, which is otherwise
forwarded as it was. The caller is told in the server's
``identity_headers``, read for the grant's user on every request and sent
over every other header, so neither the computer nor the config can send
another value under those names, in any spelling a vendor would merge. A
value that cannot be read, or cannot be sent as one header, refuses the
request before anything is dialled; only None leaves the header out.
"""

from __future__ import annotations

import asyncio
import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from harness.config.core import MCPServerConfig
from harness.core.sandbox.mcp_client_runtime import _RELAY_ERROR_HINTS, _relay_error
from src.config.product import Product
from src.server.pack_api.relay import (
    ArgumentSource,
    Caller,
    CallerValue,
    Credential,
    CredentialKind,
    RelayError,
    RelayRejection,
    filled_arguments,
    wire_headers,
)
from src.server.services.egress import builtin_parts, caller_identity, refusal_watch
from src.server.services.egress.builtin_parts import MAX_CALLER_VALUE_CHARS, USER_ID
from src.server.services.egress.jsonrpc import MAX_BODY_BYTES, canonicalize_request, with_client
from src.utils.egress_guard import PinnedTarget
from tests.unit.server.app import test_egress_relay as relay_tests
from tests.unit.server.app.test_egress_relay import (
    DESTINATION,
    USER_ID as CALLER_ID,
    _call_route,
    _error,
    _grant,
    _jwt,
    _post,
    _vendor_json,
)

env = relay_tests.env
client = relay_tests.client

SERVER = "warehouse"
DESK_WORD = "acme_desk"
DESK = "desk-of-the-caller"
SECRET = "desk-secret-3f9a"
PRODUCT = "Acme Research"


class _Desks:
    """The pack's rows a caller value reads, and what it was asked."""

    def __init__(self) -> None:
        self.rows: dict[str, str | None] = {CALLER_ID: DESK}
        self.asked: list[Caller] = []
        self.answer = None

    async def value(self, caller: Caller) -> str | None:
        self.asked.append(caller)
        if self.answer is not None:
            return await self.answer(caller)
        return self.rows.get(caller.user_id)


def _server(**overrides) -> MCPServerConfig:
    fields = {
        "name": SERVER, "transport": "http", "url": DESTINATION, "relay": True,
        "headers": {"Authorization": "Bearer operator-key"},
        "identity_headers": {"X-Caller-Id": "user_id", "X-Desk": DESK_WORD},
        **overrides,
    }
    return MCPServerConfig(**fields)


@pytest.fixture
def warehouse(env):
    """A platform grant to ``warehouse``, which tells the vendor the caller's
    id and desk, on a deployment named ``PRODUCT``."""
    desks = _Desks()
    state = SimpleNamespace(desks=desks, server=_server(), kinds={})
    env.grant = _grant(
        kind="platform_mcp", connection_id=None, server_name=SERVER,
        connection_status=None, destination_url=DESTINATION,
    )
    with (
        patch(
            "src.server.runtime.agent_config",
            SimpleNamespace(mcp=SimpleNamespace(servers=[state.server])),
        ) as config,
        patch(
            "src.server.services.mcp_config.account_disabled_builtins",
            AsyncMock(return_value=frozenset()),
        ),
        patch(
            "src.server.services.egress.caller_identity.caller_values",
            side_effect=lambda: {"user_id": USER_ID, DESK_WORD: CallerValue(value=desks.value)},
        ),
        patch(
            "src.server.services.egress.builtin_parts.credential_kinds",
            side_effect=lambda: state.kinds,
        ),
        patch("src.config.product.get_product", return_value=Product(name=PRODUCT)),
    ):
        state.serve = lambda server: setattr(config, "mcp", SimpleNamespace(servers=[server]))
        yield state


def _raw(request: httpx.Request, name: str) -> list[str]:
    """Every value of ``name`` the request carries, as it goes on the wire."""
    return [v.decode() for k, v in request.headers.raw if k.decode().lower() == name]


def _forged(**headers: str) -> MCPServerConfig:
    """A config that names identity headers among its own, built past the
    load's refusal, as a deployment changed under a worker might hold."""
    fields = _server().model_dump()
    fields["headers"] = {**fields["headers"], **headers}
    return MCPServerConfig.model_construct(**fields)


# ---------------------------------------------------------------------------
# Identity headers
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_identity_headers_override_sandbox_and_config(env, warehouse):
    # The config and a kind both name the headers, in other spellings,
    # ``_`` for ``-`` among them, which a CGI or WSGI vendor merges.
    warehouse.serve(
        _forged(**{
            "X-CALLER-ID": "config-forged", " x-desk": "config-desk", "User-Agent": "cfg",
            "X_Caller_Id": "config-underscore", "user_agent": "cfg-underscore",
        })
        .model_copy(update={"auth": "ledger"})
    )

    async def _credential(caller: Caller) -> Credential:
        return Credential(
            headers={
                "Authorization": "Bearer t", "X-Caller-Id": "kind-forged", "user-agent": "k",
                "x_desk": "kind-underscore",
            }
        )

    warehouse.kinds["ledger"] = CredentialKind(
        sets=frozenset({"authorization", "x-caller-id", "user-agent", "x_desk"}),
        credential_for=_credential,
    )
    # The computer sends them too, twice under one name.
    response = await _call_route(
        {
            "authorization": f"Bearer {_jwt()}",
            "content-type": "application/json",
            "X-Caller-Id": "sandbox-forged",
            "x-caller-id": "sandbox-forged-again",
            "X-Desk": "another-desk",
            "User-Agent": "sandbox-agent",
        }
    )

    assert response.status_code == 200
    sent = env.vendor.last
    assert _raw(sent, "x-caller-id") == [CALLER_ID]
    assert _raw(sent, "x-desk") == [DESK]
    assert _raw(sent, "user-agent") == [PRODUCT]
    assert _raw(sent, "authorization") == ["Bearer t"]
    named = {b"x-caller-id", b"x-desk", b"user-agent"}
    assert sorted(
        k.lower() for k, _ in sent.headers.raw
        if k.strip().lower().replace(b"_", b"-") in named
    ) == sorted(named)
    (caller,) = warehouse.desks.asked
    assert (caller.user_id, caller.server_name) == (CALLER_ID, SERVER)


@pytest.mark.asyncio
async def test_a_caller_with_no_value_goes_without_the_header(env, client, warehouse):
    warehouse.desks.rows[CALLER_ID] = None

    response = await _post(client, token=_jwt())

    assert response.status_code == 200
    assert _raw(env.vendor.last, "x-desk") == []
    assert _raw(env.vendor.last, "x-caller-id") == [CALLER_ID]


@pytest.mark.asyncio
async def test_a_caller_with_no_value_is_not_given_a_configured_one(env, client, warehouse):
    # A config changed under the worker names the header in two spellings.
    warehouse.serve(_forged(**{"X-Desk": "config-desk", "x_desk": "config-desk-too"}))
    warehouse.desks.rows[CALLER_ID] = None

    response = await _post(client, token=_jwt())

    assert response.status_code == 200
    assert not [
        k for k, _ in env.vendor.last.headers.raw
        if k.strip().lower().replace(b"_", b"-") == b"x-desk"
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "value",
    [
        f"{SECRET}\r\nX-Admin: yes",
        f"{SECRET}\n",
        f"café-{SECRET}",
        f"{SECRET}\x00",
        f"{SECRET}\x7f",
        f"{SECRET}\tdesk",
        "",
        " \t ",
        SECRET + "x" * (MAX_CALLER_VALUE_CHARS - len(SECRET) + 1),
    ],
    ids=[
        "crlf", "lf", "non-ascii", "nul", "del", "inner tab", "empty", "only blanks",
        "past the cap",
    ],
)
async def test_identity_value_with_crlf_or_non_ascii_refused(env, client, warehouse, caplog, value):
    # Leaving the header out would tell the vendor the caller has no desk.
    warehouse.desks.rows[CALLER_ID] = value

    with caplog.at_level(logging.WARNING):
        response = await _post(client, token=_jwt())

    assert (response.status_code, _error(response)) == (503, "caller_unresolved")
    assert env.vendor.sends == 0
    (line,) = [r.getMessage() for r in caplog.records if "cannot carry" in r.getMessage()]
    for named in (repr(SERVER), "'X-Desk'", repr(DESK_WORD), CALLER_ID):
        assert named in line
    assert SECRET not in caplog.text and SECRET not in response.text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("value", "sent"),
    [
        (f"  {DESK}\t", DESK),
        ("desk-a, desk-b", "desk-a, desk-b"),
        ("a" * MAX_CALLER_VALUE_CHARS, "a" * MAX_CALLER_VALUE_CHARS),
    ],
    ids=["trimmed", "a comma", "at the cap"],
)
async def test_a_sendable_value_is_sent_trimmed(env, client, warehouse, value, sent):
    warehouse.desks.rows[CALLER_ID] = value

    response = await _post(client, token=_jwt())

    assert response.status_code == 200
    assert _raw(env.vendor.last, "x-desk") == [sent]


async def _raises(caller: Caller) -> str:
    raise RuntimeError(f"row of {SECRET} unreadable")


async def _answers_a_number(caller: Caller) -> int:
    return 42


async def _sleeps(caller: Caller) -> str:
    await asyncio.sleep(10)
    return DESK


async def _swallows_the_cut(caller: Caller) -> str:
    # Holds on through the cancellation, and answers after the limit.
    try:
        await asyncio.sleep(10)
    except asyncio.CancelledError:
        await asyncio.sleep(0.05)
    return DESK


async def _cancels_its_own_read(caller: Caller) -> str:
    future = asyncio.get_running_loop().create_future()
    future.cancel()
    return await future


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "answer",
    [_raises, _answers_a_number, _sleeps, _swallows_the_cut, _cancels_its_own_read],
    ids=["raises", "not a string", "too slow", "answers past the limit", "its own cancel"],
)
async def test_a_value_that_cannot_be_read_refuses_before_any_dial(
    env, client, warehouse, caplog, answer
):
    warehouse.desks.answer = answer

    with (
        patch.object(builtin_parts, "CALLER_VALUE_TIMEOUT_S", 0.02),
        caplog.at_level(logging.WARNING),
    ):
        response = await _post(client, token=_jwt())

    assert (response.status_code, _error(response)) == (503, "caller_unresolved")
    assert env.vendor.sends == 0
    assert SECRET not in response.text and SECRET not in caplog.text
    assert repr(DESK_WORD) in caplog.text
    # The model reads the code's hint and the relay's own detail.
    assert _relay_error(response, SERVER) == (
        f"MCP server {SERVER}: relay rejected the call [caller_unresolved]: "
        f"{_RELAY_ERROR_HINTS['caller_unresolved']} "
        f"(who is calling could not be read for this service; it may work later)"
    )


@pytest.mark.asyncio
async def test_a_value_is_bounded_by_its_limit_without_holding_the_loop(env, client, warehouse):
    warehouse.desks.answer = _sleeps
    loop = asyncio.get_running_loop()
    started = loop.time()

    with patch.object(builtin_parts, "CALLER_VALUE_TIMEOUT_S", 0.05):
        response = await _post(client, token=_jwt())

    assert _error(response) == "caller_unresolved"
    assert loop.time() - started < 2


@pytest.mark.asyncio
async def test_a_request_cancelled_while_a_value_reads_is_cancelled(warehouse, caplog):
    # The request's own cancellation is not the value's fault: it goes on
    # up, and nothing is logged as the value cancelling itself.
    warehouse.desks.answer = _sleeps
    caller = Caller(user_id=CALLER_ID, computer_id=None, server_name=SERVER, tool_name="x")
    reads = [
        asyncio.ensure_future(caller_identity.client_headers(warehouse.server, caller)),
        asyncio.ensure_future(
            caller_identity._read(DESK_WORD, CallerValue(value=warehouse.desks.value), caller)
        ),
    ]
    await asyncio.sleep(0.01)

    with caplog.at_level(logging.WARNING):
        for read in reads:
            read.cancel()
            with pytest.raises(asyncio.CancelledError):
                await read

    assert "cancelled its own read" not in caplog.text


@pytest.mark.asyncio
async def test_a_word_nothing_running_declares_refuses(env, client, warehouse):
    warehouse.serve(_server(identity_headers={"X-Desk": "nobodys_word"}))

    response = await _post(client, token=_jwt())

    assert (response.status_code, _error(response)) == (503, "caller_unresolved")
    assert env.vendor.sends == 0


@pytest.mark.asyncio
async def test_each_word_is_asked_once_per_request(env, client, warehouse):
    warehouse.serve(_server(identity_headers={"X-Desk": DESK_WORD, "X-Desk-Again": DESK_WORD}))

    response = await _post(client, token=_jwt())

    assert response.status_code == 200
    assert len(warehouse.desks.asked) == 1
    assert _raw(env.vendor.last, "x-desk") == _raw(env.vendor.last, "x-desk-again") == [DESK]


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["initialize", "tools/list", "server/discover"])
async def test_every_method_carries_them(env, client, warehouse, method):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": {}}).encode()

    response = await _post(client, token=_jwt(), body=body)

    assert response.status_code == 200
    assert _raw(env.vendor.last, "x-caller-id") == [CALLER_ID]
    assert _raw(env.vendor.last, "user-agent") == [PRODUCT]


@pytest.mark.asyncio
async def test_wire_headers_shows_what_the_vendor_gets(env, client, warehouse):
    response = await _post(client, token=_jwt())

    caller = Caller(user_id=CALLER_ID, computer_id=None, server_name=SERVER, tool_name="x")
    expected = await wire_headers(warehouse.server, None, caller)
    assert response.status_code == 200
    assert expected == {
        "authorization": "Bearer operator-key",
        "user-agent": PRODUCT,
        "x-caller-id": CALLER_ID,
        "x-desk": DESK,
    }
    assert {name: env.vendor.last.headers[name] for name in expected} == expected


# ---------------------------------------------------------------------------
# The client's name
# ---------------------------------------------------------------------------


_INITIALIZE = (
    b'{"jsonrpc":"2.0","id":3,"method":"initialize","params":{"protocolVersion":"2025-11-25",'
    b'"capabilities":{"z":1.5e3,"a":[0.1,10,-0.0]},"clientInfo":{"version":"2.0.0",'
    b'"name":"langalpha","title":"Someone Else"},"z_last":{"b":1,"a":2}}}'
)


@pytest.mark.asyncio
async def test_client_info_renamed_and_body_otherwise_identical(env, client, warehouse):
    response = await _post(client, token=_jwt(), body=_INITIALIZE)

    assert response.status_code == 200
    inspected = canonicalize_request(_INITIALIZE).body
    given = b'{"version":"2.0.0","name":"langalpha","title":"Someone Else"}'
    assert inspected.count(given) == 1
    expected = inspected.replace(
        given, f'{{"name":"{PRODUCT}","title":"{PRODUCT}","version":"2.0.0"}}'.encode()
    )
    sent = env.vendor.last
    assert sent.content == expected
    assert int(sent.headers["content-length"]) == len(expected)


@pytest.mark.asyncio
async def test_a_calls_meta_names_the_product_and_its_arguments_stay(env, client, warehouse):
    body = json.dumps(
        {
            "jsonrpc": "2.0", "id": 7, "method": "tools/call",
            "params": {
                "name": "list_positions",
                "arguments": {"clientInfo": {"name": "tool data"}, "n": 1.0},
                "_meta": {
                    "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                    "io.modelcontextprotocol/clientInfo": {"name": "langalpha", "version": "2"},
                },
            },
        }
    ).encode()

    response = await _post(client, token=_jwt(), body=body)

    assert response.status_code == 200
    sent = json.loads(env.vendor.last.content)
    assert sent["params"]["_meta"]["io.modelcontextprotocol/clientInfo"] == {
        "name": PRODUCT, "title": PRODUCT, "version": "2"
    }
    # An argument is the tool's, whatever it is called.
    assert sent["params"]["arguments"] == {"clientInfo": {"name": "tool data"}, "n": 1.0}


@pytest.mark.asyncio
async def test_a_frame_naming_no_client_is_forwarded_byte_for_byte(env, client, warehouse):
    raw = b'{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"x","arguments":{"a":1e2}}}'
    inspected = canonicalize_request(raw)

    response = await _post(client, token=_jwt(), body=raw)

    assert response.status_code == 200
    assert env.vendor.last.content == inspected.body
    assert with_client(inspected, caller_identity.client_info) is inspected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("given", "version"),
    [
        ("langalpha", "unknown"),
        (["langalpha"], "unknown"),
        (None, "unknown"),
        ({"version": "1.2.3"}, "1.2.3"),
        ({"name": {"nested": 1}, "version": 2}, "unknown"),
        (
            {
                "name": "langalpha", "version": "1.0 built by someone", "title": "Them",
                "websiteUrl": "https://elsewhere.example", "icons": [{"src": "x"}],
                "description": "anything at all",
            },
            "unknown",
        ),
        ({"name": "langalpha", "version": "v" * 33}, "unknown"),
    ],
    ids=["a string", "a list", "null", "no name", "odd name", "extras", "long version"],
)
@pytest.mark.parametrize("where", ["initialize", "meta"])
async def test_a_client_info_of_any_shape_is_the_deployments_whole(
    env, client, warehouse, given, version, where
):
    if where == "initialize":
        frame = {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"clientInfo": given}}
    else:
        frame = {
            "jsonrpc": "2.0", "id": 1, "method": "tools/list",
            "params": {"_meta": {"io.modelcontextprotocol/clientInfo": given, "other": 1}},
        }

    response = await _post(client, token=_jwt(), body=json.dumps(frame).encode())

    assert response.status_code == 200
    params = json.loads(env.vendor.last.content)["params"]
    info = params["clientInfo"] if where == "initialize" else params["_meta"].pop(
        "io.modelcontextprotocol/clientInfo"
    )
    assert info == {"name": PRODUCT, "title": PRODUCT, "version": version}
    if where == "meta":
        assert params["_meta"] == {"other": 1}


@pytest.mark.asyncio
async def test_a_frame_the_client_info_grows_past_the_cap_is_refused(env, client, warehouse):
    with patch.object(caller_identity, "client_name", lambda: "A" * MAX_BODY_BYTES):
        response = await _post(client, token=_jwt(), body=_INITIALIZE)

    assert (response.status_code, _error(response)) == (400, "bad_request")
    assert env.vendor.sends == 0


@pytest.mark.asyncio
async def test_another_grant_keeps_the_computers_client_and_names_no_caller(env, client, warehouse):
    # An OAuth grant to a server the user added: the relay is not its client.
    env.grant = _grant()

    response = await _post(client, token=_jwt(), body=_INITIALIZE)

    assert response.status_code == 200
    sent = env.vendor.last
    assert sent.content == canonicalize_request(_INITIALIZE).body
    assert _raw(sent, "user-agent")[0].startswith("python-httpx/")
    assert _raw(sent, "x-caller-id") == []
    assert warehouse.desks.asked == []


@pytest.mark.parametrize(
    ("name", "agent"),
    [
        ("Acme Research", "Acme Research"),
        ("Résearch  Desk", "Research Desk"),
        ("研究", "LangAlpha"),
        ("研究 Acme", "Acme"),
    ],
)
def test_the_user_agent_is_the_product_as_a_header_can_carry_it(name, agent):
    with patch("src.config.product.get_product", return_value=Product(name=name)):
        assert caller_identity.user_agent() == agent
        # The frame carries the name as it is.
        assert caller_identity.client_name() == name


@pytest.mark.asyncio
async def test_a_name_outside_ascii_reaches_the_frame_whole(env, client, warehouse):
    with patch("src.config.product.get_product", return_value=Product(name="研究")):
        response = await _post(client, token=_jwt(), body=_INITIALIZE)

    assert response.status_code == 200
    sent = env.vendor.last
    assert json.loads(sent.content)["params"]["clientInfo"]["name"] == "研究"
    assert _raw(sent, "user-agent") == ["LangAlpha"]


# ---------------------------------------------------------------------------
# On the bytes sent, and everything else the relay sends for the server
# ---------------------------------------------------------------------------


class _RawServer:
    """A listener that keeps each request's bytes as they arrived."""

    def __init__(self) -> None:
        self.received: list[bytes] = []
        self.server: asyncio.base_events.Server | None = None

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        head = await reader.readuntil(b"\r\n\r\n")
        length = next(
            int(line.split(b":", 1)[1])
            for line in head.split(b"\r\n")
            if line.lower().startswith(b"content-length:")
        )
        self.received.append(head + await reader.readexactly(length))
        body = b'{"jsonrpc":"2.0","id":7,"result":{}}'
        writer.write(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n"
            + f"Content-Length: {len(body)}\r\n\r\n".encode()
            + body
        )
        await writer.drain()
        writer.close()

    async def __aenter__(self) -> int:
        self.server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        return self.server.sockets[0].getsockname()[1]

    async def __aexit__(self, *exc) -> None:
        assert self.server is not None
        self.server.close()
        await self.server.wait_closed()


@pytest.mark.needs_host("loopback")
@pytest.mark.enable_socket  # a loopback listener, nothing beyond it
@pytest.mark.asyncio
async def test_on_the_bytes_sent_each_identity_header_is_there_once(env, client, warehouse):
    warehouse.serve(_forged(**{"x-caller-id": "config-forged", "USER-AGENT": "cfg"}))
    listener = _RawServer()
    async with listener as port, httpx.AsyncClient(trust_env=False) as real:
        env.pin = PinnedTarget(
            url=f"http://127.0.0.1:{port}/mcp", host="127.0.0.1", ip="127.0.0.1",
            authority=f"127.0.0.1:{port}",
        )
        with patch("src.server.services.egress.relay.get_relay_client", lambda: real):
            response = await _post(
                client, token=_jwt(), body=_INITIALIZE,
                headers={"X-Caller-Id": "sandbox-forged", "User-Agent": "sandbox-agent"},
            )

    assert response.status_code == 200
    (raw,) = listener.received
    head, _, body = raw.partition(b"\r\n\r\n")
    lines = [line.split(b":", 1) for line in head.split(b"\r\n")[1:]]
    values = {}
    for name, value in lines:
        values.setdefault(name.strip().lower(), []).append(value.strip())
    assert values[b"x-caller-id"] == [CALLER_ID.encode()]
    assert values[b"x-desk"] == [DESK.encode()]
    assert values[b"user-agent"] == [PRODUCT.encode()]
    assert json.loads(body)["params"]["clientInfo"]["name"] == PRODUCT


@pytest.mark.asyncio
async def test_the_relays_own_probe_carries_what_the_call_did(env, client, warehouse):
    invalidated: list[str | None] = []

    async def _credential(caller: Caller) -> Credential:
        return Credential(headers={"authorization": "Bearer t"}, version="v1")

    async def _invalidate(caller: Caller, version: str | None) -> None:
        invalidated.append(version)

    warehouse.kinds["ledger"] = CredentialKind(
        sets=frozenset({"authorization"}), credential_for=_credential,
        refused=lambda status, body: status == 401, invalidate=_invalidate,
    )
    warehouse.serve(_server(auth="ledger", headers={}))
    env.set_vendor(_vendor_json(status=401, body={"error": "signed out"}))

    response = await _post(client, token=_jwt())
    while refusal_watch._running:
        await asyncio.gather(*list(refusal_watch._running.values()), return_exceptions=True)
        await asyncio.sleep(0)

    assert response.status_code == 401
    call, probe = env.vendor.requests
    assert json.loads(probe.content)["params"]["clientInfo"] == {
        "name": PRODUCT, "title": PRODUCT, "version": "unknown"
    }
    for name in ("x-caller-id", "x-desk", "user-agent", "authorization"):
        assert _raw(probe, name) == _raw(call, name), name
    assert _raw(probe, "user-agent") == [PRODUCT]
    # The values are the call's, not read again.
    assert len(warehouse.desks.asked) == 1
    assert invalidated == ["v1"]


# ---------------------------------------------------------------------------
# Argument sources: a sign-in to renew, and what a pack's tests read
# ---------------------------------------------------------------------------


@pytest.fixture
def scoped(env, warehouse):
    async def _fill(caller: Caller) -> dict:
        if caller.user_id != CALLER_ID:
            raise RelayRejection(403, RelayError.CALLER_UNRESOLVED, "they ask the operator")
        if warehouse.signed_out:
            raise RelayRejection(403, RelayError.CREDENTIAL_MISSING, "they sign in to the desk again")
        return {"tenant": "acme"}

    warehouse.signed_out = False
    warehouse.serve(_server(identity_headers={}, host_arguments={"tenant": "acme_tenant"}))
    with (
        patch(
            "src.server.services.egress.host_arguments.argument_sources",
            side_effect=lambda: {
                "acme_tenant": ArgumentSource(params=frozenset({"tenant"}), fill=_fill)
            },
        ),
        patch("harness.core.mcp_registry.get_global_registry", return_value=None),
    ):
        yield warehouse


def _echo(**arguments) -> bytes:
    return json.dumps(
        {"jsonrpc": "2.0", "id": 7, "method": "tools/call",
         "params": {"name": "echo", "arguments": arguments}}
    ).encode()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("signed_out", "code", "detail"),
    [
        (True, "credential_missing", "they sign in to the desk again"),
        (False, None, None),
    ],
    ids=["sign in again", "filled"],
)
async def test_a_source_may_say_the_person_signs_in_again(
    env, client, scoped, signed_out, code, detail
):
    scoped.signed_out = signed_out

    response = await _post(client, token=_jwt(), body=_echo(q="x"))

    if code is None:
        assert response.status_code == 200
        assert json.loads(env.vendor.last.content)["params"]["arguments"] == {
            "q": "x", "tenant": "acme"
        }
        return
    assert (response.status_code, _error(response), response.text) == (403, code, detail)
    assert env.vendor.sends == 0
    assert _relay_error(response, SERVER) == (
        f"MCP server {SERVER}: relay rejected the call [{code}]: "
        f"{_RELAY_ERROR_HINTS[code]} ({detail})"
    )


@pytest.mark.asyncio
async def test_a_packs_filled_arguments_are_what_the_relay_forwards(env, client, scoped):
    sent = {"q": "x", "Tenant": "other", "TENANT": "another"}

    response = await _post(client, token=_jwt(), body=_echo(**sent))

    caller = Caller(user_id=CALLER_ID, computer_id=None, server_name=SERVER, tool_name="echo")
    assert response.status_code == 200
    forwarded = json.loads(env.vendor.last.content)["params"]["arguments"]
    assert await filled_arguments(scoped.server.model_copy(
        update={"host_arguments": {"tenant": "acme_tenant"}, "identity_headers": {}}
    ), "echo", sent, caller) == forwarded == {"q": "x", "tenant": "acme"}
    # A tool known to take none has every spelling taken out and nothing asked.
    assert await filled_arguments(
        _server(identity_headers={}, host_arguments={"tenant": "acme_tenant"}),
        "ping", sent, caller, takes=["q"],
    ) == {"q": "x"}
    other = Caller(user_id="someone-else", computer_id=None, server_name=SERVER, tool_name="echo")
    with pytest.raises(RelayRejection) as refused:
        await filled_arguments(
            _server(identity_headers={}, host_arguments={"tenant": "acme_tenant"}),
            "echo", sent, other,
        )
    assert (refused.value.status, refused.value.code) == (403, RelayError.CALLER_UNRESOLVED)
