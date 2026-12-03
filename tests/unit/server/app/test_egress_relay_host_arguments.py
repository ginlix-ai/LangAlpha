"""Arguments the host fills on a relayed built-in, at the relay.

The model never chooses them: whatever a frame says under any spelling of a
filled parameter is taken out and the caller's value written in, on the frame
the relay forwards, before the family's approval, the meter or the vendor see
it. A source that cannot say refuses the call before anything is dialled, and
a tool list the computer asks for comes back without the parameters, as the
relay read it, or not at all.
"""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from harness.config.core import MCPServerConfig
from harness.core.mcp_schema import MCPToolInfo, hide_host_arguments
from harness.core.sandbox.mcp_client_runtime import _RELAY_ERROR_HINTS, _relay_error
from src.server.pack_api.relay import ArgumentSource, Caller, RelayError, RelayRejection
from src.server.services.egress.relay_jwt import CALLER_HOST
from tests.unit.server.app import test_egress_relay as relay_tests
from tests.unit.server.app.test_egress_relay import (
    DESTINATION,
    USER_ID,
    _error,
    _grant,
    _jwt,
    _post,
    _SlowStream,
    _Stream,
    _vendor_json,
    _vendor_sse,
)

env = relay_tests.env
client = relay_tests.client

SERVER = "warehouse"
WORD = "acme_tenant"
TENANT = "tenant-of-the-caller"
HOW = "they ask the operator to put them in a tenant"


class _Tenants:
    """The pack's table of who is in which tenant, as a source reads it."""

    def __init__(self) -> None:
        self.rows: dict[str, str] = {USER_ID: TENANT}
        self.asked: list[Caller] = []

    async def fill(self, caller: Caller) -> dict[str, str]:
        self.asked.append(caller)
        tenant = self.rows.get(caller.user_id)
        if tenant is None:
            raise RelayRejection(403, RelayError.CALLER_UNRESOLVED, HOW)
        return {"tenant": tenant}


def _server(**overrides) -> MCPServerConfig:
    fields = {
        "name": SERVER, "transport": "http", "url": DESTINATION, "relay": True,
        "headers": {"Authorization": "Bearer operator-key"},
        "host_arguments": {"tenant": WORD}, **overrides,
    }
    return MCPServerConfig(**fields)


def _connector(*tools: MCPToolInfo, server: MCPServerConfig | None = None):
    return SimpleNamespace(config=server or _server(), tools=list(tools))


def _tool(name: str, *filled: str) -> MCPToolInfo:
    return MCPToolInfo(
        name=name, description="", input_schema={}, server_name=SERVER,
        filled_params=frozenset(filled),
    )


def _discovered(name: str, schema: dict) -> MCPToolInfo:
    """A tool as this worker's discovery records it from ``schema``."""
    view = hide_host_arguments(schema, ["tenant"], tool=name)
    return MCPToolInfo(
        name=name, description="", input_schema=view.schema, server_name=SERVER,
        filled_params=view.filled,
    )


@pytest.fixture
def warehouse(env):
    """A platform grant to ``warehouse``, whose ``tenant`` the host fills,
    and a worker whose discovery listed ``echo`` as taking it and ``ping``
    as not."""
    tenants = _Tenants()
    server = _server()
    env.grant = _grant(
        kind="platform_mcp", connection_id=None, server_name=SERVER,
        connection_status=None, destination_url=DESTINATION,
    )
    state = SimpleNamespace(
        tenants=tenants,
        source=lambda: ArgumentSource(params=frozenset({"tenant"}), fill=tenants.fill),
        registry=SimpleNamespace(
            connectors={SERVER: _connector(_tool("echo", "tenant"), _tool("ping"))}
        ),
    )
    with (
        patch(
            "src.server.runtime.agent_config",
            SimpleNamespace(mcp=SimpleNamespace(servers=[server])),
        ),
        patch(
            "src.server.services.mcp_config.account_disabled_builtins",
            AsyncMock(return_value=frozenset()),
        ),
        patch(
            "src.server.services.egress.host_arguments.argument_sources",
            side_effect=lambda: {WORD: state.source()},
        ),
        patch(
            "harness.core.mcp_registry.get_global_registry",
            side_effect=lambda: state.registry,
        ),
    ):
        yield state


def _call(tool: str = "echo", arguments: object = None, *, raw: str | None = None) -> bytes:
    if raw is not None:
        return raw.encode()
    params = {"name": tool, "arguments": {"q": "x"} if arguments is None else arguments}
    return json.dumps({"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": params}).encode()


def _sent(env) -> dict:
    return json.loads(env.vendor.last.content)["params"]["arguments"]


@pytest.mark.asyncio
async def test_model_supplied_value_overwritten(env, client, warehouse):
    response = await _post(
        client, token=_jwt(), body=_call(arguments={"q": "x", "tenant": "another-tenant"})
    )

    assert response.status_code == 200
    assert _sent(env) == {"q": "x", "tenant": TENANT}
    # The frame forwarded is the one rewritten, and nothing else of it moved.
    forwarded = json.loads(env.vendor.last.content)
    assert forwarded == {
        "jsonrpc": "2.0", "id": 7, "method": "tools/call",
        "params": {"name": "echo", "arguments": {"q": "x", "tenant": TENANT}},
    }
    (caller,) = warehouse.tenants.asked
    assert (caller.user_id, caller.server_name, caller.tool_name) == (USER_ID, SERVER, "echo")


@pytest.mark.asyncio
async def test_a_call_without_the_parameter_gets_it(env, client, warehouse):
    await _post(client, token=_jwt(), body=_call(arguments={"q": "x"}))

    assert _sent(env) == {"q": "x", "tenant": TENANT}


@pytest.mark.asyncio
@pytest.mark.parametrize("spelling", ["Tenant", "TENANT", "ｔｅｎａｎｔ", " tenant", "tenant "])
async def test_another_spelling_the_computer_sends_is_taken_out(env, client, warehouse, spelling):
    await _post(
        client, token=_jwt(), body=_call(arguments={"q": "x", spelling: "another-tenant"})
    )

    assert _sent(env) == {"q": "x", "tenant": TENANT}


@pytest.mark.asyncio
async def test_unknown_tool_is_filled(env, client, warehouse):
    await _post(client, token=_jwt(), body=_call("added_since"))

    assert _sent(env) == {"q": "x", "tenant": TENANT}


@pytest.mark.asyncio
@pytest.mark.parametrize("registry", ["none", "not discovered", "another declaration"])
async def test_a_server_this_worker_has_not_listed_as_declared_is_filled(
    env, client, warehouse, registry
):
    if registry == "none":
        warehouse.registry = None
    elif registry == "not discovered":
        warehouse.registry = SimpleNamespace(connectors={})
    else:
        # Listed before the operator named the parameter: what it recorded
        # says nothing of it.
        warehouse.registry = SimpleNamespace(
            connectors={SERVER: _connector(_tool("ping"), server=_server(host_arguments={}))}
        )

    await _post(client, token=_jwt(), body=_call("ping"))

    assert _sent(env) == {"q": "x", "tenant": TENANT}


@pytest.mark.asyncio
async def test_tool_without_param_has_supplied_one_dropped(env, client, warehouse):
    await _post(client, token=_jwt(), body=_call("ping", {"q": "x", "TENANT": "another"}))

    assert _sent(env) == {"q": "x"}
    # Nothing to fill, so nothing asked.
    assert warehouse.tenants.asked == []


@pytest.mark.asyncio
async def test_a_plain_schema_without_the_parameter_takes_none(env, client, warehouse):
    # What FastMCP lists for a tool of no arguments.
    tool = _discovered("ping", {"type": "object", "properties": {}})
    warehouse.registry = SimpleNamespace(connectors={SERVER: _connector(tool)})

    await _post(client, token=_jwt(), body=_call("ping", {"tenant": "another"}))

    assert _sent(env) == {}
    assert warehouse.tenants.asked == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "schema",
    [
        {"type": "object"},
        {"properties": {"q": {"type": "string"}}},
        {"type": "object", "properties": {"q": {}}, "additionalProperties": True},
        {"type": "object", "properties": {"q": {}}, "additionalProperties": {"type": "string"}},
        {"type": "object", "properties": {"q": {}}, "patternProperties": {"^t": {}}},
        {"type": "object", "properties": {"q": {}}, "if": {"required": ["q"]}},
        {"$ref": "#/$defs/Args", "$defs": {"Args": {"type": "object", "properties": {
            "tenant": {"type": "string"}, "q": {"type": "string"}}}}},
        {"allOf": [{"type": "object", "properties": {"tenant": {"type": "string"}}}]},
        {"anyOf": [{"type": "object"}]},
        {"oneOf": [{"type": "object"}]},
    ],
    ids=[
        "bare-object", "no-type", "additional-true", "additional-schema", "pattern",
        "if", "root-ref", "allOf", "anyOf", "oneOf",
    ],
)
async def test_a_schema_that_could_admit_the_parameter_is_filled(
    env, client, warehouse, schema
):
    # A wrong "takes none" would send the call unscoped, so only a plain
    # object schema that lacks the parameter is one.
    warehouse.registry = SimpleNamespace(
        connectors={SERVER: _connector(_discovered("echo", schema))}
    )

    await _post(client, token=_jwt(), body=_call(arguments={"q": "x", "tenant": "chosen"}))

    assert _sent(env) == {"q": "x", "tenant": TENANT}


@pytest.mark.asyncio
async def test_a_tool_found_under_another_spelling_is_judged_by_it(env, client, warehouse):
    await _post(client, token=_jwt(), body=_call("ECHO"))

    assert _sent(env) == {"q": "x", "tenant": TENANT}


@pytest.mark.asyncio
async def test_a_host_claimed_call_is_filled_too(env, client, warehouse):
    # The host's own relay calls (a directly bound tool) carry this claim;
    # they go through the same preparation, so no path skips the fill.
    await _post(
        client, token=_jwt(caller=CALLER_HOST),
        body=_call(arguments={"q": "x", "tenant": "another"}),
    )

    assert _sent(env) == {"q": "x", "tenant": TENANT}


@pytest.mark.asyncio
async def test_fill_failure_refused_before_dial(env, client, warehouse):
    warehouse.tenants.rows.clear()

    response = await _post(client, token=_jwt())

    assert (response.status_code, _error(response)) == (403, "caller_unresolved")
    assert response.text == HOW
    assert env.vendor.sends == 0
    assert _relay_error(response, SERVER) == (
        f"MCP server {SERVER}: relay rejected the call [caller_unresolved]: "
        f"{_RELAY_ERROR_HINTS['caller_unresolved']} ({HOW})"
    )


async def _raises_value_error(caller: Caller) -> dict:
    raise ValueError(f"lookup of {TENANT} failed")


async def _refuses_with_another_code(caller: Caller) -> dict:
    raise RelayRejection(403, RelayError.NEEDS_REAUTH, "not a source's")


async def _misses_a_credential_as_unavailable(caller: Caller) -> dict:
    # A missing sign-in is the person's to renew: 403 only.
    raise RelayRejection(503, RelayError.CREDENTIAL_MISSING, "not a source's")


async def _refuses_with_another_status(caller: Caller) -> dict:
    raise RelayRejection(400, RelayError.CALLER_UNRESOLVED, "not a source's")


async def _fills_nothing(caller: Caller) -> dict:
    return {}


async def _fills_none(caller: Caller) -> dict:
    return {"tenant": None}


async def _fills_an_empty_string(caller: Caller) -> dict:
    return {"tenant": ""}


async def _fills_another_key(caller: Caller) -> dict:
    return {"tenant": TENANT, "region": "eu"}


async def _fills_no_mapping(caller: Caller) -> list:
    return [TENANT]


async def _fills_past_the_request_cap(caller: Caller) -> dict:
    return {"tenant": TENANT + "x" * (300 * 1024)}


async def _fills_what_json_cannot_carry(caller: Caller) -> dict:
    return {"tenant": float("nan")}


async def _answers_unavailable(caller: Caller) -> dict:
    raise RelayRejection(503, RelayError.CALLER_UNRESOLVED, "the directory did not answer")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fill",
    [
        _raises_value_error,
        _refuses_with_another_code,
        _misses_a_credential_as_unavailable,
        _refuses_with_another_status,
        _fills_nothing,
        _fills_what_json_cannot_carry,
        _fills_none,
        _fills_an_empty_string,
        _fills_another_key,
        _fills_no_mapping,
        _fills_past_the_request_cap,
    ],
)
async def test_a_source_that_fails_otherwise_is_answered_as_unresolved(
    env, client, warehouse, fill, caplog
):
    warehouse.source = lambda: ArgumentSource(params=frozenset({"tenant"}), fill=fill)

    response = await _post(client, token=_jwt())

    assert (response.status_code, _error(response)) == (503, "caller_unresolved")
    assert response.text == "what this user may access could not be read; it may work later"
    assert env.vendor.sends == 0
    # Named by type, word and parameter, never by what the source read.
    assert TENANT not in caplog.text
    assert WORD in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [{}, [], 0, False], ids=["map", "list", "zero", "false"])
async def test_an_empty_value_is_forwarded_as_the_source_gave_it(
    env, client, warehouse, value
):
    async def fill(caller: Caller) -> dict:
        return {"tenant": value}

    warehouse.source = lambda: ArgumentSource(params=frozenset({"tenant"}), fill=fill)

    response = await _post(client, token=_jwt(), body=_call())

    assert response.status_code == 200
    assert _sent(env) == {"q": "x", "tenant": value}


@pytest.mark.asyncio
async def test_a_holders_grant_to_a_server_it_goes_without_is_not_found(
    env, client, warehouse
):
    # A grant written before the operator named host_arguments, still on a
    # shared workspace's computer: the source would answer for the holder.
    holder = "shared-00000000-0000-0000-0000-000000000001"
    env.grant = {**env.grant, "user_id": holder}

    async def anyone(caller: Caller) -> dict:
        return {"tenant": "default"}

    warehouse.source = lambda: ArgumentSource(params=frozenset({"tenant"}), fill=anyone)

    response = await _post(client, token=_jwt(user_id=holder))

    assert (response.status_code, _error(response)) == (404, "not_found")
    assert env.vendor.sends == 0


@pytest.mark.asyncio
async def test_a_failed_lookup_is_503_with_its_detail(env, client, warehouse):
    warehouse.source = lambda: ArgumentSource(
        params=frozenset({"tenant"}), fill=_answers_unavailable
    )

    response = await _post(client, token=_jwt())

    assert (response.status_code, _error(response)) == (503, "caller_unresolved")
    assert response.text == "the directory did not answer"
    assert env.vendor.sends == 0


@pytest.mark.asyncio
async def test_duplicate_arguments_key_refused(env, client, warehouse):
    body = (
        '{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"echo",'
        '"arguments":{"tenant":"another","tenant":"another"}}}'
    )

    response = await _post(client, token=_jwt(), body=_call(raw=body))

    assert (response.status_code, _error(response)) == (400, "bad_request")
    assert env.vendor.sends == 0
    assert warehouse.tenants.asked == []


@pytest.mark.asyncio
async def test_arguments_that_are_not_an_object_are_refused(env, client, warehouse):
    response = await _post(client, token=_jwt(), body=_call(arguments=["tenant", "another"]))

    assert (response.status_code, _error(response)) == (400, "bad_request")
    assert env.vendor.sends == 0


_SCHEMA = {
    "type": "object",
    "properties": {"tenant": {"type": "string"}, "q": {"type": "string"}},
    "required": ["tenant", "q"],
}
_LISTING = {
    "jsonrpc": "2.0", "id": 7,
    "result": {"tools": [
        {"name": "echo", "description": "Echo", "inputSchema": _SCHEMA},
        {"name": "ping", "description": "Ping", "inputSchema": {"type": "object"}},
    ]},
}
_HIDDEN = {
    "jsonrpc": "2.0", "id": 7,
    "result": {"tools": [
        {
            "name": "echo", "description": "Echo",
            "inputSchema": {
                "type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"],
            },
        },
        {"name": "ping", "description": "Ping", "inputSchema": {"type": "object"}},
    ]},
}


def _list() -> bytes:
    return json.dumps({"jsonrpc": "2.0", "id": 7, "method": "tools/list"}).encode()


@pytest.mark.asyncio
async def test_listing_answer_hides_params_json(env, client, warehouse):
    env.set_vendor(_vendor_json(body=_LISTING))

    response = await _post(client, token=_jwt(), body=_list())

    assert response.status_code == 200
    assert response.json() == _HIDDEN
    assert "tenant" not in response.text


@pytest.mark.asyncio
async def test_listing_answer_hides_params_sse(env, client, warehouse):
    # The schema split across two data lines of one event (the newline that
    # joins them is JSON whitespace), and the event cut across chunks: read
    # as the computer's client joins it.
    payload = json.dumps(_LISTING)
    cut = payload.index('"tenant"')
    env.set_vendor(_vendor_sse(_Stream([
        b": priming\n\nevent: message\ndata: " + payload[:cut].encode(),
        b"\ndata: " + payload[cut:].encode() + b"\n\n",
    ])))

    response = await _post(client, token=_jwt(), body=_list())

    assert response.status_code == 200
    assert "tenant" not in response.text
    events = [e for e in response.text.split("\n\n") if "data:" in e]
    (event,) = events
    assert event.startswith("event: message\ndata: ")
    assert json.loads(event.split("data: ", 1)[1]) == _HIDDEN
    assert response.text.startswith(": priming\n\n")


class _Stalls(httpx.AsyncByteStream):
    """A vendor body whose chunks come at once, after which it stays open
    past the relay's clock without ending."""

    def __init__(self, *chunks: bytes) -> None:
        self.chunks = chunks

    async def __aiter__(self):
        for chunk in self.chunks:
            yield chunk
        await asyncio.sleep(5)
        yield b"data: too-late\n\n"


def _vendor_typed(content_type: str, *chunks: bytes):
    def _make() -> httpx.Response:
        return httpx.Response(
            200, headers={"content-type": content_type}, stream=_Stream(list(chunks))
        )

    return _make


def _vendor_typed_stalling(content_type: str, *chunks: bytes):
    def _make() -> httpx.Response:
        return httpx.Response(200, headers={"content-type": content_type}, stream=_Stalls(*chunks))

    return _make


def _event(payload: str, end: bytes = b"\n") -> bytes:
    return b"event: message" + end + b"data: " + payload.encode() + end + end


def _unreadable(response) -> bool:
    return (response.status_code, _error(response)) == (502, "reply_unreadable") and (
        "tenant" not in response.text.replace("host_arguments spells 'tenant'", "")
    )


@pytest.mark.asyncio
async def test_a_json_listing_cut_short_passes_nothing_on(env, client, warehouse):
    # Several chunks, so the part that came is held and dropped, not passed.
    payload = json.dumps(_LISTING).encode()
    env.set_vendor(_vendor_typed_stalling("application/json", payload[:40], payload[40:-10]))
    with patch("src.server.app.egress_relay.WALL_CLOCK_S", 0.25):
        response = await _post(client, token=_jwt(), body=_list())

    assert response.status_code == 200
    assert response.content == b""


@pytest.mark.asyncio
async def test_an_event_cut_short_passes_nothing_of_it_on(env, client, warehouse):
    notice = json.dumps({"jsonrpc": "2.0", "method": "notifications/message", "params": {}})
    payload = json.dumps(_LISTING)
    cut = payload.index('"tenant"') + 3
    env.set_vendor(_vendor_typed_stalling(
        "text/event-stream",
        _event(notice),
        b"event: message\ndata: " + payload[:cut].encode(),
        payload[cut:-5].encode(),
    ))
    with patch("src.server.app.egress_relay.WALL_CLOCK_S", 0.25):
        response = await _post(client, token=_jwt(), body=_list())

    assert response.status_code == 200
    # The notice ended, so it passed; the list did not, so none of it did.
    dumped = json.dumps(json.loads(notice), separators=(",", ":"))
    assert response.text == f"event: message\ndata: {dumped}\n\n"


@pytest.mark.asyncio
async def test_a_stream_kept_open_after_its_reply_passes_the_reply(env, client, warehouse):
    # The transport lets a vendor keep the stream open after answering.
    env.set_vendor(_vendor_sse(_SlowStream(_event(json.dumps(_LISTING)), stall_s=5.0)))
    with patch("src.server.app.egress_relay.WALL_CLOCK_S", 0.25):
        response = await _post(client, token=_jwt(), body=_list())

    assert response.status_code == 200
    data = response.text.split("data: ", 1)[1]
    assert json.loads(data) == _HIDDEN


@pytest.mark.asyncio
@pytest.mark.parametrize("end", [b"\r\n", b"\n"], ids=["crlf", "lf"])
async def test_an_sse_listing_is_read_whatever_its_line_ends(env, client, warehouse, end):
    env.set_vendor(_vendor_typed("text/event-stream", _event(json.dumps(_LISTING), end)))

    response = await _post(client, token=_jwt(), body=_list())

    assert response.status_code == 200
    assert "\r" not in response.text
    assert json.loads(response.text.split("data: ", 1)[1]) == _HIDDEN


@pytest.mark.asyncio
async def test_a_crlf_split_across_chunks_is_one_line_end(env, client, warehouse):
    event = _event(json.dumps(_LISTING), b"\r\n")
    cut = event.index(b"\r\n") + 1
    env.set_vendor(_vendor_typed("text/event-stream", event[:cut], event[cut:]))

    response = await _post(client, token=_jwt(), body=_list())

    assert json.loads(response.text.split("data: ", 1)[1]) == _HIDDEN


@pytest.mark.asyncio
async def test_a_json_listing_with_a_byte_order_mark_is_read(env, client, warehouse):
    # The computer's client reads it, so the relay does too.
    bom = b"\xef\xbb\xbf"
    env.set_vendor(_vendor_typed("application/json", bom + json.dumps(_LISTING).encode()))

    response = await _post(client, token=_jwt(), body=_list())

    assert response.json() == _HIDDEN


_LATIN = json.dumps(_LISTING).replace('"Echo"', '"caf\u00e9"').encode("latin-1")
_CR_JOINED = json.dumps(_LISTING).replace('"result": ', '"result":\r')


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "content_type,body",
    [
        ("application/json", _LATIN),
        ("application/json", json.dumps(_LISTING).encode("utf-16")),
        ("application/json", b"{" + json.dumps(_LISTING).encode()),
        ("text/event-stream", b"data: " + _LATIN + b"\n\n"),
        ("text/event-stream", b"data: " + _CR_JOINED.encode() + b"\n\n"),
        ("text/event-stream", b"data:" + json.dumps(_LISTING).encode() + b"\r\r"),
        ("text/event-stream", b"event: message\rdata: " + json.dumps(_LISTING).encode() + b"\n\n"),
        ("text/event-stream", b"data: {" + json.dumps(_LISTING).encode() + b"\n\n"),
        ("text/event-stream; charset=latin-1", _event(json.dumps(_LISTING))),
    ],
    ids=[
        "json-latin1", "json-utf16", "json-broken", "sse-latin1", "sse-cr-in-json",
        "sse-cr-only", "sse-cr-before-data", "sse-broken", "sse-charset",
    ],
)
async def test_a_listing_the_relay_cannot_read_is_an_error(
    env, client, warehouse, content_type, body
):
    # Never the bytes as they came: a reader more lenient than the relay
    # would find the parameter in them.
    env.set_vendor(_vendor_typed(content_type, body))

    response = await _post(client, token=_jwt(), body=_list())

    assert _unreadable(response), (response.status_code, response.text)
    assert "inputSchema" not in response.text


@pytest.mark.asyncio
async def test_a_listing_spelling_the_parameter_otherwise_is_an_error(env, client, warehouse):
    listing = json.dumps(_LISTING).replace('"tenant"', '"Tenant"')
    env.set_vendor(_vendor_json(body=json.loads(listing)))

    response = await _post(client, token=_jwt(), body=_list())

    assert (response.status_code, _error(response)) == (502, "reply_unreadable")
    assert "write 'Tenant' in host_arguments" in response.text
    assert _relay_error(response, SERVER).startswith(
        f"MCP server {SERVER}: relay rejected the call [reply_unreadable]: "
        f"{_RELAY_ERROR_HINTS['reply_unreadable']}"
    )


@pytest.mark.asyncio
async def test_an_event_past_the_hold_is_an_error(env, client, warehouse):
    env.set_vendor(_vendor_typed(
        "text/event-stream", b"event: message\n", b"data: " + json.dumps(_LISTING).encode()
    ))
    with patch("src.server.services.egress.host_arguments.LISTING_HOLD_BYTES", 64):
        response = await _post(client, token=_jwt(), body=_list())

    assert (response.status_code, _error(response)) == (502, "reply_unreadable")


@pytest.mark.asyncio
async def test_what_cannot_be_read_after_the_reply_ends_the_stream(env, client, warehouse):
    # The status went out with the reply, so the stream just stops.
    env.set_vendor(_vendor_typed(
        "text/event-stream",
        _event(json.dumps(_LISTING)),
        b"data: {not json\n\n",
        _event(json.dumps(_LISTING)),
    ))

    response = await _post(client, token=_jwt(), body=_list())

    assert response.status_code == 200
    (event,) = [e for e in response.text.split("\n\n") if e]
    assert json.loads(event.split("data: ", 1)[1]) == _HIDDEN


@pytest.mark.asyncio
async def test_a_line_no_reader_takes_a_field_from_is_dropped(env, client, warehouse):
    # A line a reader that splits on U+2028 would take a data field from.
    hidden = "event: x\u2028data: " + json.dumps(_LISTING)
    env.set_vendor(_vendor_typed(
        "text/event-stream",
        b"\xef\xbb\xbfdata: " + json.dumps(_LISTING).encode() + b"\n",
        hidden.encode() + b"\nunknown: field\n\n",
        _event(json.dumps(_LISTING)),
    ))

    response = await _post(client, token=_jwt(), body=_list())

    assert "tenant" not in response.text
    assert response.text.isascii()


@pytest.mark.asyncio
async def test_a_large_listing_is_read_off_the_loop(env, client, warehouse):
    tools = [
        {"name": f"echo{i}", "description": "x" * 400, "inputSchema": _SCHEMA} for i in range(800)
    ]
    listing = {"jsonrpc": "2.0", "id": 7, "result": {"tools": tools}}
    env.set_vendor(_vendor_json(body=listing))
    with patch(
        "src.server.services.egress.host_arguments.asyncio.to_thread", wraps=asyncio.to_thread
    ) as moved:
        response = await _post(client, token=_jwt(), body=_list())

    assert moved.called
    assert "tenant" not in response.text
    assert len(response.json()["result"]["tools"]) == 800


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["server/discover", "initialize"])
async def test_a_handshake_answer_passes_as_it_came(env, client, warehouse, method):
    # Neither carries a tool schema in the protocol the computer speaks.
    answer = {
        "jsonrpc": "2.0", "id": 7,
        "result": {"supportedVersions": ["2026-07-28"], "capabilities": {"tools": {}},
                   "instructions": "Pass a tenant."},
    }
    env.set_vendor(_vendor_json(body=answer))
    frame = {"jsonrpc": "2.0", "id": 7, "method": method, "params": {}}

    response = await _post(client, token=_jwt(), body=json.dumps(frame).encode())

    assert response.content == json.dumps(answer).encode()


@pytest.mark.asyncio
async def test_a_server_without_host_arguments_passes_its_listing_through(env, client, warehouse):
    plain = _server(host_arguments={})
    env.set_vendor(_vendor_json(body=_LISTING))
    with patch(
        "src.server.runtime.agent_config", SimpleNamespace(mcp=SimpleNamespace(servers=[plain]))
    ):
        listing = await _post(client, token=_jwt(), body=_list())
        await _post(client, token=_jwt(), body=_call(arguments={"tenant": "theirs"}))

    assert listing.content == json.dumps(_LISTING).encode()
    assert json.loads(env.vendor.last.content)["params"]["arguments"] == {"tenant": "theirs"}


class _Meter:
    """A vendor account's meter that prices every call by its arguments, and
    refuses each, so what it was shown is all that is checked."""

    def __init__(self) -> None:
        self.shown: list[tuple[str, dict]] = []

    def is_paid(self, tool: str) -> bool:
        return True

    def refusal(self, tool: str, arguments) -> RelayRejection:
        self.shown.append((tool, dict(arguments)))
        return RelayRejection(402, RelayError.CREDITS_EXHAUSTED, "priced")


@pytest.mark.asyncio
async def test_meter_sees_rewritten_arguments(env, client, warehouse):
    from src.server.services.egress.platform_accounts import PlatformAccount, account_kind

    meter = _Meter()
    kind = account_kind(PlatformAccount(
        key_for=AsyncMock(return_value="account-key"), provision=AsyncMock(),
        recheck_key=AsyncMock(), configured=lambda: True, meter=meter,
        vendor="acme", name="Acme", terms_url="https://acme.example.com/terms",
    ))
    server = _server(auth="acme_account", headers={}, relay=False)
    with (
        patch(
            "src.server.runtime.agent_config",
            SimpleNamespace(mcp=SimpleNamespace(servers=[server])),
        ),
        patch(
            "src.server.services.egress.builtin_parts.credential_kinds",
            return_value={"acme_account": kind},
        ),
    ):
        response = await _post(
            client, token=_jwt(), body=_call(arguments={"q": "x", "Tenant": "another"})
        )

    assert (response.status_code, _error(response)) == (402, "credits_exhausted")
    assert meter.shown == [("echo", {"q": "x", "tenant": TENANT})]
    assert env.vendor.sends == 0


@pytest.mark.asyncio
async def test_the_familys_approval_sees_the_filled_arguments(env, client, warehouse):
    # An approval judges the frame the vendor gets, so it is filled first.
    seen: list[dict] = []

    class _Family:
        async def authorize_frame(self, member, *, tool, arguments, user_id, headers):
            seen.append(dict(arguments))
            raise RelayRejection(403, RelayError.POLICY_WITHHELD, "judged")

    env.grant = {**env.grant, "tool_denylist": []}
    families = "src.server.services.egress.relay.connector_families"
    with (
        patch(f"{families}.member_for_url", return_value="acme"),
        patch(f"{families}.governing_family", return_value=_Family()),
        patch(
            "src.server.services.egress.relay.PolicyGate.family_rule",
            AsyncMock(return_value=None),
        ),
    ):
        response = await _post(
            client, token=_jwt(), body=_call(arguments={"q": "x", "Tenant": "another"})
        )

    assert (response.status_code, _error(response)) == (403, "policy_withheld")
    assert seen == [{"q": "x", "tenant": TENANT}]
    assert env.vendor.sends == 0


@pytest.mark.asyncio
async def test_a_refused_listing_keeps_its_status_and_passes_no_body(env, client, warehouse):
    env.set_vendor(_vendor_json(status=401, body=_LISTING))

    response = await _post(client, token=_jwt(), body=_list())

    assert response.status_code == 401
    assert response.content == b""


@pytest.mark.asyncio
async def test_a_json_listing_past_the_hold_is_an_error(env, client, warehouse):
    payload = json.dumps(_LISTING).encode()
    env.set_vendor(_vendor_typed("application/json", payload[:50], payload[50:]))
    with patch("src.server.services.egress.host_arguments.LISTING_HOLD_BYTES", 64):
        response = await _post(client, token=_jwt(), body=_list())

    assert (response.status_code, _error(response)) == (502, "reply_unreadable")
