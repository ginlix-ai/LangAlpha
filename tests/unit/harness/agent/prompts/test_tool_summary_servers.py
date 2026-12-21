"""The MCP tool summary narrowed to a server set, with preferred servers first and none dropped."""

from __future__ import annotations

import re
from types import SimpleNamespace

from harness.agent.prompts import RegistryTools, format_registry_tools, read_registry_tools
from harness.config.core import MCPServerConfig
from harness.core.mcp_schema import MCPToolInfo

ORDER = ("srv_a", "srv_b", "srv_c", "srv_d")
REGISTRY = RegistryTools(
    tools_by_server={n: [{"name": "lookup", "description": "Look up."}] for n in ORDER},
    server_configs={},
)
_HEADER = re.compile(r"^(srv_\w+):", re.MULTILINE)


def _split(summary: str) -> tuple[str, list[str]]:
    """The text before the first server, and the servers in listed order."""
    first = _HEADER.search(summary)
    lead = summary[: first.start()] if first else summary
    return lead, _HEADER.findall(summary)


def test_servers_none_lists_every_server_in_registry_order():
    lead, listed = _split(format_registry_tools(REGISTRY))
    assert listed == list(ORDER)
    assert lead.strip() == ""


def test_only_the_given_servers_are_listed():
    _, listed = _split(format_registry_tools(REGISTRY, servers={"srv_d", "srv_b"}))
    assert listed == ["srv_b", "srv_d"]


def test_preferred_lead_under_a_line_naming_them_and_the_rest_follow():
    """Unreachable and repeated names are dropped from the lead, never added
    to the listing: a preference orders the guide, it grants nothing."""
    summary = format_registry_tools(
        REGISTRY,
        servers={"srv_a", "srv_c", "srv_d"},
        preferred=["srv_d", "srv_b", "srv_d", "srv_a"],
    )
    lead, listed = _split(summary)
    assert listed == ["srv_d", "srv_a", "srv_c"]
    assert re.findall(r"srv_\w+", lead) == ["srv_d", "srv_a"]


def test_a_preference_with_nothing_reachable_changes_nothing():
    allowed = {"srv_a", "srv_c"}
    assert format_registry_tools(
        REGISTRY, servers=allowed, preferred=["srv_b"]
    ) == format_registry_tools(REGISTRY, servers=allowed)


def test_one_compact_example_follows_visibility_preference_and_wrapper_names():
    def read(server, *, rows=False):
        schema = {
            "properties": {
                "class": {"type": "string", "examples": ["a"]},
                "sort-by": {"type": "string", "enum": ["id", "name"], "default": "id"},
            },
            "required": ["class"],
        }
        return MCPToolInfo(
            "read-items", "", schema, server, read_only_hint=True,
            output_schema={"properties": {"data": {"type": "array"}}} if rows else None,
        )

    servers = [
        MCPServerConfig(name=name, source=source, tool_exposure_mode=mode)
        for name, source, mode in [
            ("remote", "user", "compact"),
            ("other", "org", "compact"),
            ("brief", "builtin", "summary"),
            ("local", "builtin", "compact"),
            ("backup", "builtin", "compact"),
            ("inherited", "builtin", None),
            ("verbose", "builtin", "detailed"),
        ]
    ]
    tools = {s.name: [read(s.name)] for s in servers}
    tools["local"] = [
        MCPToolInfo("write", "", {}, "local"),
        MCPToolInfo("bad", "", {"required": ["missing"]}, "local", read_only_hint=True),
        read("local", rows=True),
    ]
    registry = SimpleNamespace(
        config=SimpleNamespace(mcp=SimpleNamespace(servers=servers)), get_all_tools=lambda: tools
    )
    snapshot = read_registry_tools(registry)
    text = format_registry_tools(snapshot)
    assert text.count("from tools.") == 1
    assert "from tools.local import read_items" in text
    assert "r = read_items(class_='a', sort_by='id')" in text
    line = next(line.strip() for line in text.splitlines() if line.strip().startswith("print("))
    for reply in ("Error loading data", {"error": "missing"}, {"data": None}, {"data": {"x": 1}}):
        printed = []
        exec(line, {"r": reply, "print": printed.append})
        assert printed == [reply]
    printed = []
    exec(line, {"r": {"data": [1, 2, 3, 4], "units": {}}, "print": printed.append})
    assert printed == [{"data": [2, 3, 4], "units": {}}]
    assert "Example:" not in format_registry_tools(snapshot, servers={"inherited"})
    inherited = format_registry_tools(snapshot, mode="compact", servers={"inherited", "brief", "verbose"})
    assert "from tools.inherited import read_items" in inherited
    assert "Example:" not in format_registry_tools(snapshot, mode="compact", servers={"brief", "verbose"})
    preferred = format_registry_tools(snapshot, preferred=["backup"])
    assert preferred.count("from tools.") == 1
    assert "from tools.backup import read_items" in preferred
    assert "['data']" not in preferred
    assert "from tools.backup" in format_registry_tools(snapshot, servers={"backup"})
    assert "Example:" not in format_registry_tools(snapshot, servers={"remote", "other", "brief"})


def test_compact_data_shapes_ignore_rows_and_unbounded_or_unsafe_keys():
    from harness.core.mcp_sanitize import compact_data_shape

    def shape(data):
        return compact_data_shape({"properties": {"data": data}})

    rows = {"type": "array", "items": {"type": "object"}}
    sections = {"type": "object", "properties": {"summary": rows, "history": rows}}
    assert shape(rows) == ""
    assert shape({"anyOf": [rows, sections]}) == "list | {summary, history}"
    for keys in [["line\nbreak"], ["a" * 41], [f"key{i}" for i in range(9)]]:
        assert shape({"type": "object", "properties": dict.fromkeys(keys, rows)}) == ""
    assert shape({"anyOf": [None, rows]}) == ""
