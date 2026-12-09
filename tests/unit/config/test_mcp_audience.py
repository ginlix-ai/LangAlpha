"""Declaring who a built-in is offered to (``audience``).

Only a server the relay dials with a credential of the deployment's may have
one, since the relay is where it holds. An audience names users, or roles
with the source that says who holds them; one that admits no one, or whose
source no running part declares, stops the load naming the key. Such a
server needs a person, so a shared workspace's holder goes without it.
"""

from __future__ import annotations

import json
import logging

import pytest
from pydantic import ValidationError

from harness.agent.host import Host
from harness.config import ConfigRefused, plugins
from harness.config.core import MCPServerConfig
from harness.config.utils import create_mcp_config
from src.packs import Pack, PackError, ServerPart
from src.server.services.egress import builtin_parts
from src.server.services.egress.builtin_parts import AudienceSource
from src.server.services.shared_workspaces.holder import withheld_from_holder

URL = "https://pictures.example.com/mcp"
WORD = "acme_roles"


async def _roles(user_id: str) -> frozenset[str]:
    return frozenset({"reader"})


SOURCE = AudienceSource(roles=_roles)


def _declaring(name: str = "acme", source: object = SOURCE, word: str = WORD) -> Pack:
    return Pack(name=name, server=ServerPart(audience_sources=lambda: {word: source}))


def _section(*servers: dict, **keys) -> dict:
    return {"tool_discovery_enabled": True, "servers": list(servers), **keys}


def _pictures(**overrides) -> dict:
    return {
        "name": "pictures", "transport": "http", "url": URL, "relay": True,
        "headers": {"Authorization": "Bearer ${PICTURES_KEY}"},
        "audience": {"roles": ["reader"], "role_source": WORD}, **overrides,
    }


def test_a_running_sources_word_loads(deploy):
    deploy("acme", on_disk=[_declaring()])

    (server,) = create_mcp_config(_section(_pictures())).servers

    assert server.audience.roles == ["reader"]
    assert builtin_parts.audience_sources()[server.audience.role_source] is SOURCE


def test_users_alone_need_no_source():
    (server,) = create_mcp_config(
        _section(_pictures(audience={"users": ["user-1", "user-2"]}))
    ).servers

    assert server.audience.users == ["user-1", "user-2"]
    assert server.audience.role_source is None


@pytest.mark.parametrize(
    ("audience", "refusal"),
    [
        ({}, r"audience: .*names no user and no role, so it would offer the server to no one"),
        ({"users": [], "roles": []}, "audience: .*names no user and no role"),
        ({"roles": ["reader"]}, "audience: .*roles needs role_source"),
        (
            {"users": ["user-1"], "role_source": WORD},
            "audience: .*role_source is asked only which roles",
        ),
        ({"roles": ["reader"], "role_source": "Acme"}, r"audience\.role_source: .*'Acme' is not a word"),
        ({"users": [" user-1"]}, r"audience\.users: .*' user-1' is not a user id"),
        ({"users": [""]}, r"audience\.users: .*'' is not a user id"),
        ({"users": [12345]}, r"audience\.users\.0: Input should be a valid string"),
        ({"roles": ["reader\n"], "role_source": WORD}, r"audience\.roles: .*is not a role"),
        ({"role": ["reader"], "role_source": WORD}, r"audience\.role: Extra inputs"),
    ],
    ids=[
        "empty", "empty lists", "roles without source", "source without roles",
        "source not a word", "edge space", "empty id", "number", "control character",
        "misspelt key",
    ],
)
def test_an_audience_that_cannot_mean_what_it_says_stops_the_load(audience, refusal):
    with pytest.raises(ConfigRefused, match=rf"mcp\.servers\[pictures\]\.{refusal}"):
        create_mcp_config(_section(_pictures(audience=audience)))


def test_an_audience_left_empty_in_yaml_stops_the_load():
    # ``audience:`` with nothing under it is null, which would offer it to all.
    with pytest.raises(
        ConfigRefused,
        match=r"mcp\.servers\[pictures\]\.audience is empty; list users or roles",
    ):
        create_mcp_config(_section(_pictures(audience=None)))


def test_an_audience_without_credential_refused_at_load(deploy):
    deploy("acme", on_disk=[_declaring()])

    with pytest.raises(
        ConfigRefused,
        match=r"mcp\.servers\[pictures\]: .*audience needs a credential the relay sends",
    ):
        create_mcp_config(_section(_pictures(headers={})))


@pytest.mark.parametrize(
    "fields",
    [
        {"relay": False},
        {"transport": "stdio", "url": None, "command": "pictures", "relay": False},
    ],
    ids=["not relayed", "stdio"],
)
def test_an_audience_needs_a_relayed_http_builtin(fields):
    with pytest.raises(ConfigRefused, match="audience needs a built-in http server"):
        create_mcp_config(_section(_pictures(**fields)))


@pytest.mark.parametrize(
    "fields",
    [
        {"source": "user", "relay": False, "oauth_connection_id": "conn-1"},
        {"source": "org", "relay": False, "org_connector_id": "org-1"},
    ],
)
def test_a_users_or_organizations_server_cannot_have_one(fields):
    with pytest.raises(ValidationError, match="audience needs a built-in"):
        MCPServerConfig(**_pictures(**fields))


def test_an_undeclared_source_stops_the_load_naming_the_key():
    with pytest.raises(
        ConfigRefused,
        match=(
            r"mcp\.servers\[pictures\]\.audience\.role_source: "
            r"no part declares the audience source 'acme_roles'"
        ),
    ):
        create_mcp_config(_section(_pictures()))


def test_a_source_of_a_pack_that_does_not_run_is_named_as_that_packs(deploy):
    deploy(on_disk=[_declaring()])

    with pytest.raises(
        ConfigRefused,
        match=r"'acme_roles' is declared by the pack 'acme', which this deployment does not run",
    ):
        create_mcp_config(_section(_pictures()))


def test_with_no_application_a_source_is_refused_at_load(hosting):
    hosting(Host())

    with pytest.raises(
        ConfigRefused,
        match=(
            r"mcp\.servers\[pictures\]\.audience\.role_source: 'acme_roles' names an "
            r"audience source, and no application is installed to define one"
        ),
    ):
        create_mcp_config(_section(_pictures()))


def test_an_override_of_a_bundled_servers_audience_is_judged_merged(deploy, bundled):
    deploy("acme", on_disk=[_declaring()])
    bundled({"relay": True, "audience": {"users": ["user-1"]}})

    (server,) = create_mcp_config(
        _section({"name": "pictures", "audience": {"roles": ["reader"], "role_source": WORD}})
    ).servers
    assert (server.audience.users, server.audience.roles) == ([], ["reader"])
    with pytest.raises(ConfigRefused, match=r"audience\.role_source: no part declares"):
        create_mcp_config(
            _section(
                {"name": "pictures", "audience": {"roles": ["reader"], "role_source": "nobodys"}}
            )
        )
    with pytest.raises(ConfigRefused, match=r"mcp\.servers\[pictures\]\.audience is empty"):
        create_mcp_config(_section({"name": "pictures", "audience": None}))


def _bundle(root, meta: dict) -> None:
    (root / "data").mkdir(parents=True)
    (root / "data" / "plugin.json").write_text(json.dumps({
        "name": "data", "extensions": {"ai.langalpha": {"servers": {"pictures": meta}}},
    }))
    (root / "data" / "mcp.json").write_text(json.dumps({"mcpServers": {"pictures": {
        "type": "streamable-http", "url": URL,
        "headers": {"Authorization": "Bearer ${PICTURES_KEY}"},
    }}}))


@pytest.fixture
def bundled(monkeypatch, tmp_path):
    root = tmp_path / "bundles"
    monkeypatch.setattr(plugins, "BUNDLES_DIR", root)
    monkeypatch.setattr(plugins, "bundle_folders", lambda: [root])
    return lambda meta: _bundle(root, meta)


def test_a_bundle_declares_one_in_its_meta(deploy, bundled):
    deploy("acme", on_disk=[_declaring()])
    bundled({"relay": True, "audience": {"roles": ["reader"], "role_source": WORD}})

    (server,) = create_mcp_config(_section()).servers

    assert server.audience.role_source == WORD


@pytest.mark.parametrize(
    ("running", "audience", "level"),
    [
        (False, {"roles": ["reader"], "role_source": WORD}, logging.INFO),
        (True, {"roles": ["reader"], "role_source": "nobodys_word"}, logging.ERROR),
        (True, {}, logging.WARNING),
        (True, None, logging.WARNING),
    ],
    ids=["absent pack", "undeclared", "empty", "null"],
)
def test_a_bundled_server_whose_audience_cannot_hold_is_left_out(
    deploy, bundled, caplog, running, audience, level
):
    deploy(*(["acme"] if running else []), on_disk=[_declaring()])
    bundled({"relay": True, "audience": audience})

    with caplog.at_level(logging.INFO):
        assert create_mcp_config(_section()).servers == []

    (record,) = [r for r in caplog.records if "'pictures'" in r.getMessage()]
    assert record.levelno == level


def test_a_bundled_server_needing_a_credential_for_its_audience_is_left_out_loudly(
    deploy, bundled, caplog, tmp_path
):
    deploy("acme", on_disk=[_declaring()])
    root = tmp_path / "bundles"
    (root / "data").mkdir(parents=True)
    (root / "data" / "plugin.json").write_text(json.dumps({
        "name": "data", "extensions": {"ai.langalpha": {"servers": {"pictures": {
            "relay": True, "audience": {"users": ["user-1"]},
        }}}},
    }))
    (root / "data" / "mcp.json").write_text(json.dumps({"mcpServers": {"pictures": {
        "type": "streamable-http", "url": URL,
    }}}))

    with caplog.at_level(logging.INFO):
        assert create_mcp_config(_section()).servers == []

    (record,) = [r for r in caplog.records if "'pictures'" in r.getMessage()]
    assert record.levelno == logging.ERROR


@pytest.mark.parametrize(
    "audience",
    [None, {}, {"users": ["user-1"]}, "anyone"],
    ids=["null", "empty", "users", "not a map"],
)
def test_an_uploaded_plugins_audience_is_said_and_ignored(audience):
    from src.server.services.plugins.extension import apply_server_metadata, parse_extension
    from src.server.services.plugins.mcp import McpEntryPlan

    diagnostics: list = []
    extension = parse_extension(
        {"servers": {"pictures": {"description": "Pictures", "audience": audience}}},
        diagnostics,
    )
    plan = McpEntryPlan(key="pictures", name="pictures", renamed=False, transport="http")
    apply_server_metadata(extension, [plan], diagnostics=diagnostics)

    # The block beside it stands, whatever was written there.
    assert extension.servers["pictures"].audience is None
    assert plan.config["description"] == "Pictures"
    assert [d.code for d in diagnostics] == ["server_meta_bundle_only"]
    assert "audience is read from a shipped bundle only" in diagnostics[0].message


def test_a_shared_workspaces_holder_goes_without_such_a_server():
    assert withheld_from_holder(MCPServerConfig(**_pictures())) is True
    assert withheld_from_holder(
        MCPServerConfig(**_pictures(audience={"users": ["user-1"]}))
    ) is True
    # The operator's headers alone, offered to everyone, stay.
    without = _pictures()
    del without["audience"]
    assert withheld_from_holder(MCPServerConfig(**without)) is False


async def _two(user_id, extra):
    return frozenset()


def _plain(user_id):
    return frozenset()


@pytest.mark.parametrize("running", [False, True], ids=["on disk", "running"])
@pytest.mark.parametrize(
    ("on_disk", "refusal"),
    [
        (
            [_declaring("acme"), _declaring("roles")],
            "the packs 'acme' and 'roles' both declare the audience source 'acme_roles'",
        ),
        ([_declaring(word="Acme")], "'Acme', which is not a word in lower case"),
        ([_declaring(source=object())], "as 'object', not an AudienceSource"),
        ([_declaring(source=AudienceSource(roles=_plain))], "``roles`` a plain function"),
        (
            [_declaring(source=AudienceSource(roles=_two))],
            r"``roles`` unable to take the arguments it is called with: \(user_id\)",
        ),
    ],
    ids=["clash", "not a word", "not a source", "plain function", "two arguments"],
)
def test_a_source_the_relay_could_not_use_is_refused_where_parts_are_put_together(
    deploy, running, on_disk, refusal
):
    names = [pack.name for pack in on_disk] if running else []
    with pytest.raises(PackError, match=refusal):
        deploy(*names, on_disk=on_disk)


def test_an_audience_sources_word_is_its_own_fields(deploy):
    deploy("acme", on_disk=[_declaring()])

    assert builtin_parts.word_refusal("audience", WORD) is None
    assert builtin_parts.word_refusal("auth", WORD) == (
        "no part declares the credential kind 'acme_roles'"
    )
    assert builtin_parts.word_refusal("host_arguments", WORD) == (
        "no part declares the argument source 'acme_roles'"
    )
