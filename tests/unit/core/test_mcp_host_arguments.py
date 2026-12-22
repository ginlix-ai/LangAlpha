"""The parameters the host fills, hidden where discovery first holds a
server's tools.

Everything the model or agent code reads of a built-in's tools (its wrapper
module, its docs, the prompt's summary for the main agent and for each
subagent, the tool records the routes return) is made from what discovery
kept, so the parameters leave the schema there and nowhere later has to
remember to drop them.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from mcp.types import ListToolsResult, Tool
import structlog

from harness.agent.prompts.formatter import format_registry_tools, read_registry_tools
from harness.config.core import MCPServerConfig
from harness.core.mcp_registry import MCPServerConnector
from harness.core.mcp_schema import HostArgumentSpelling, MCPToolInfo, fold_name, hide_host_arguments
from harness.core.tool_generator import ToolFunctionGenerator
from src.server.services.egress.naming import fold_tool_name

SCHEMA = {
    "type": "object",
    "properties": {
        "tenant": {"type": "string", "description": "Which tenant's rows to read"},
        "q": {"type": "string", "description": "What to look for"},
    },
    "required": ["tenant", "q"],
}


def _server(**overrides) -> MCPServerConfig:
    fields = {
        "name": "warehouse", "transport": "http", "url": "https://warehouse.example.com/mcp",
        "relay": True, "headers": {"Authorization": "Bearer ${WAREHOUSE_KEY}"},
        "host_arguments": {"tenant": "acme_tenant"}, **overrides,
    }
    return MCPServerConfig(**fields)


def test_hiding_takes_the_parameter_out_of_properties_and_required():
    view = hide_host_arguments(SCHEMA, {"tenant"})

    assert (view.filled, view.shown) == (frozenset({"tenant"}), frozenset())
    assert view.schema == {
        "type": "object",
        "properties": {"q": {"type": "string", "description": "What to look for"}},
        "required": ["q"],
    }
    # A copy: the server's own schema is left as it sent it.
    assert "tenant" in SCHEMA["properties"]


@pytest.mark.parametrize("spelling", ["Tenant", "TENANT", "ｔｅｎａｎｔ", " tenant"])
def test_a_spelling_that_only_folds_to_the_configured_one_is_refused(spelling):
    # The relay writes the configured spelling and takes this one out, so
    # the vendor would read its own as absent.
    with pytest.raises(HostArgumentSpelling) as refused:
        hide_host_arguments(
            {"type": "object", "properties": {spelling: {"type": "string"}}}, {"tenant"},
            tool="echo",
        )

    assert str(refused.value) == (
        f"tool 'echo' names the parameter {spelling!r}, which host_arguments spells "
        f"'tenant': write {spelling!r} in host_arguments"
    )


def test_a_plain_schema_without_the_parameter_is_the_same_object_and_takes_none():
    schema = {"type": "object", "properties": {"q": {}}, "required": ["q"]}

    assert hide_host_arguments(schema, {"tenant"}) == (schema, frozenset(), frozenset())
    assert hide_host_arguments(schema, ()) == (schema, frozenset(), frozenset())
    # What FastMCP lists for a tool of no arguments.
    empty = {"type": "object", "properties": {}, "additionalProperties": False}
    assert hide_host_arguments(empty, {"tenant"}).filled == frozenset()


@pytest.mark.parametrize(
    "schema",
    [
        None,
        {},
        {"type": "object"},
        {"properties": {"q": {}}},
        {"type": "object", "properties": {"q": {}}, "additionalProperties": True},
        {"type": "object", "properties": {"q": {}}, "additionalProperties": {}},
        {"type": "object", "properties": {"q": {}}, "patternProperties": {"^t": {}}},
        {"type": "object", "properties": {"q": {}}, "if": {}, "then": {}},
        {"type": "object", "properties": {"q": {}}, "anyOf": [{"required": ["q"]}]},
        {"type": "object", "properties": {"q": {}}, "oneOf": [{}]},
        {"allOf": [{"type": "object", "properties": {"q": {}}}]},
        {"$ref": "#/$defs/Args", "$defs": {"Args": {"type": "object"}}},
    ],
)
def test_a_schema_that_could_admit_the_parameter_is_filled(schema):
    assert hide_host_arguments(schema, {"tenant"}).filled == frozenset({"tenant"})


def test_a_listed_parameter_of_an_open_schema_is_still_hidden():
    schema = {**SCHEMA, "additionalProperties": True}

    view = hide_host_arguments(schema, {"tenant"})

    assert view.filled == frozenset({"tenant"})
    assert "tenant" not in view.schema["properties"]


@pytest.mark.parametrize(
    "schema",
    [
        {"$ref": "#/$defs/Args", "$defs": {"Args": SCHEMA}},
        {"allOf": [SCHEMA]},
        {"anyOf": [{"$ref": "#/definitions/Args"}], "definitions": {"Args": SCHEMA}},
    ],
    ids=["root ref", "allOf", "anyOf of a ref"],
)
def test_a_parameter_shown_through_a_reference_is_named(schema):
    # Not rewritten there: the model sees the name, the relay fills it.
    view = hide_host_arguments(schema, {"tenant"})

    assert view == (schema, frozenset({"tenant"}), frozenset({"tenant"}))


def test_a_spelling_shown_through_a_reference_is_refused():
    respelled = {**SCHEMA, "properties": {"TENANT": {"type": "string"}}}

    with pytest.raises(HostArgumentSpelling, match="write 'TENANT' in host_arguments"):
        hide_host_arguments({"allOf": [respelled]}, {"tenant"}, tool="echo")


@pytest.mark.parametrize(
    "name", ["tenant", "Tenant", "TENANT", "ｔｅｎａｎｔ", " tenant ", "Straße", "ﬁle", None, ""]
)
def test_discovery_folds_names_as_the_relay_does(name):
    # What discovery refuses has to be what the relay takes out.
    assert fold_name(name) == fold_tool_name(name)


async def _discovered(server: MCPServerConfig, *tools: dict) -> MCPServerConnector:
    connector = MCPServerConnector(server, quiet=True)
    listed = [
        Tool(name=t["name"], description=t["description"], inputSchema=t["schema"]) for t in tools
    ]
    connector.session = SimpleNamespace(
        list_tools=AsyncMock(return_value=ListToolsResult(tools=listed))
    )
    await connector._discover_tools()
    return connector


ECHO = {"name": "echo", "description": "Echo q back for the tenant.", "schema": SCHEMA}
PING = {"name": "ping", "description": "Ping.", "schema": {"type": "object", "properties": {}}}


@pytest.mark.asyncio
async def test_discovery_hides_params_from_wrapper_docs_and_summary():
    server = _server()
    connector = await _discovered(server, ECHO, PING)
    echo, ping = connector.tools

    assert (echo.filled_params, ping.filled_params) == (frozenset({"tenant"}), frozenset())
    assert "tenant" not in str(echo.to_dict()["parameters"])
    assert list(echo.get_parameters()) == ["q"]

    generator = ToolFunctionGenerator()
    module = generator.generate_tool_module(server.name, connector.tools)
    docs = [generator.generate_tool_documentation(tool) for tool in connector.tools]
    registry = SimpleNamespace(
        get_all_tools=lambda: {server.name: connector.tools},
        config=SimpleNamespace(mcp=SimpleNamespace(servers=[server])),
    )
    tools = read_registry_tools(registry)
    summaries = [
        format_registry_tools(tools, mode=mode, servers=servers)
        for mode in ("summary", "compact", "detailed", "full")
        # The main agent's (every server) and a subagent's (the servers it
        # is given) are made from the same read.
        for servers in (None, {server.name})
    ]

    assert sum("echo(q)" in text for text in summaries) == 2
    assert "def echo(" in module and "q: str" in module
    for text in [module, *docs, *summaries]:
        # Only the parameter: the description may name the word, which is no
        # capability, since the relay writes over whatever is sent.
        assert "tenant:" not in text and '"tenant"' not in text and "tenant=" not in text


@pytest.mark.asyncio
async def test_a_server_without_host_arguments_keeps_every_parameter():
    connector = await _discovered(_server(host_arguments={}), ECHO)
    (echo,) = connector.tools

    assert echo.filled_params == frozenset()
    assert echo.input_schema == SCHEMA
    generator = ToolFunctionGenerator()
    plain = generator.generate_tool_module(
        "warehouse",
        [type(echo)(name="echo", description=ECHO["description"], input_schema=SCHEMA,
                    server_name="warehouse")],
    )
    # The emission for a server that names none is what it always was.
    assert generator.generate_tool_module("warehouse", connector.tools) == plain


@pytest.mark.asyncio
async def test_a_tool_spelling_the_parameter_otherwise_fails_the_servers_discovery():
    respelled = {**ECHO, "schema": {**SCHEMA, "properties": {"Tenant": {"type": "string"}}}}

    with pytest.raises(HostArgumentSpelling, match="tool 'echo' names the parameter 'Tenant'"):
        await _discovered(_server(), respelled, PING)


@pytest.mark.asyncio
async def test_a_parameter_shown_through_a_reference_is_warned_of():
    referenced = {**ECHO, "schema": {"$ref": "#/$defs/Args", "$defs": {"Args": SCHEMA}}}

    with structlog.testing.capture_logs() as logs:
        connector = await _discovered(_server(), referenced)

    (echo,) = connector.tools
    assert echo.filled_params == frozenset({"tenant"})
    (warning,) = [entry for entry in logs if entry["log_level"] == "warning"]
    assert (warning["tool"], warning["parameters"]) == ("echo", ["tenant"])


def test_hiding_an_argument_drops_full_examples_that_could_expose_it():
    schema = {**SCHEMA, "examples": [{"tenant": "hidden", "q": "search"}]}
    view = hide_host_arguments(schema, {"tenant"})
    assert "examples" not in view.schema
    assert "examples" in schema


@pytest.mark.parametrize(("source", "winner"), [("builtin", "second"), ("user", "first")])
def test_prompt_describes_only_the_wrappers_that_can_be_called(source, winner):
    server = MCPServerConfig(name="demo", source=source)
    invalid = {"properties": {"!": {}}, "required": ["!"]}
    tools = [
        MCPToolInfo("get-data", "first", {}, "demo"),
        MCPToolInfo("get_data", "second", {}, "demo"),
        MCPToolInfo("!!!", "empty identifier", {}, "demo"),
        MCPToolInfo("no_call", "bad parameter", invalid, "demo"),
    ]
    registry = SimpleNamespace(
        get_all_tools=lambda: {"demo": tools},
        config=SimpleNamespace(mcp=SimpleNamespace(servers=[server])),
    )
    prompt = read_registry_tools(registry).tools_by_server["demo"]
    namespace = {}
    exec(ToolFunctionGenerator().generate_tool_module("demo", tools, untrusted=source == "user"), namespace)
    expected = ["get_data", "_invalid_tool"] if source == "builtin" else ["get_data"]
    assert [t["name"] for t in prompt] == expected
    assert prompt[0]["description"] == winner
    for item in prompt:
        assert namespace[item["name"]].__doc__.startswith(item["description"])
