"""Declaring the arguments the host fills on a built-in (``host_arguments``).

Only a server the relay dials with a credential of the deployment's may name
them: one anyone could call directly would take whatever arguments it was
sent. Each parameter names an argument source a part declares, and a source
fills exactly the parameters the server names for it, so a parameter is never
left to the model and never filled where nobody declared it. Such a server
needs a person, so a shared workspace's holder goes without it.
"""

from __future__ import annotations

import functools
import json
import logging
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

from harness.agent.host import Host
from harness.config import ConfigRefused, plugins
from harness.config.core import MCPServerConfig
from harness.config.utils import create_mcp_config
from src.packs import Pack, PackError, ServerPart
from src.server.services.egress import builtin_parts
from src.server.services.egress.builtin_parts import ArgumentSource, Caller
from src.server.services.shared_workspaces.holder import withheld_from_holder

URL = "https://warehouse.example.com/mcp"
WORD = "acme_tenant"


async def _fill(caller: Caller) -> dict:
    return {"tenant": "t-1"}


SOURCE = ArgumentSource(params=frozenset({"tenant"}), fill=_fill)


def _declaring(name: str = "acme", source: object = SOURCE, word: str = WORD) -> Pack:
    return Pack(name=name, server=ServerPart(argument_sources=lambda: {word: source}))


def _section(*servers: dict, **keys) -> dict:
    return {"tool_discovery_enabled": True, "servers": list(servers), **keys}


def _warehouse(**overrides) -> dict:
    return {
        "name": "warehouse", "transport": "http", "url": URL, "relay": True,
        "headers": {"Authorization": "Bearer ${WAREHOUSE_KEY}"},
        "host_arguments": {"tenant": WORD}, **overrides,
    }


def test_a_running_sources_word_loads(deploy):
    deploy("acme", on_disk=[_declaring()])

    (server,) = create_mcp_config(_section(_warehouse())).servers

    assert server.host_arguments == {"tenant": WORD}
    assert builtin_parts.argument_sources()[WORD] is SOURCE


def test_host_arguments_without_credential_refused_at_load(deploy):
    # Relayed, but sent nothing the server could refuse a stranger by.
    deploy("acme", on_disk=[_declaring()])

    with pytest.raises(ConfigRefused, match=r"mcp\.servers\[warehouse\]: .*needs a credential"):
        create_mcp_config(_section(_warehouse(headers={})))


@pytest.mark.parametrize(
    "fields",
    [
        {"relay": False},
        {"transport": "stdio", "url": None, "command": "warehouse", "relay": False},
    ],
    ids=["not relayed", "stdio"],
)
def test_host_arguments_need_a_relayed_http_builtin(fields):
    with pytest.raises(ConfigRefused, match="host_arguments needs a built-in http server"):
        create_mcp_config(_section(_warehouse(**fields)))


@pytest.mark.parametrize(
    "fields",
    [
        {"source": "user", "relay": False, "oauth_connection_id": "conn-1"},
        {"source": "org", "relay": False, "org_connector_id": "org-1"},
    ],
)
def test_a_users_or_organizations_server_cannot_name_them(fields):
    with pytest.raises(ValidationError, match="host_arguments needs a built-in"):
        MCPServerConfig(**_warehouse(**fields))


@pytest.mark.parametrize(
    ("arguments", "refusal"),
    [
        ({"tenant id": WORD}, "'tenant id' is not a parameter name"),
        ({" tenant": WORD}, "' tenant' is not a parameter name"),
        ({"1tenant": WORD}, "'1tenant' is not a parameter name"),
        ({"-tenant": WORD}, "'-tenant' is not a parameter name"),
        ({"tenant": "Acme"}, r"host_arguments\.tenant: 'Acme' is not a word"),
        ({"tenant": WORD, "Tenant": WORD}, "'tenant' and 'Tenant' differ only in case"),
    ],
)
def test_names_and_words_are_held_to_their_spelling(arguments, refusal):
    with pytest.raises(ConfigRefused, match=refusal):
        create_mcp_config(_section(_warehouse(host_arguments=arguments)))


@pytest.mark.parametrize("param", ["tenant-id", "scope.team", "Tenant_ID"])
def test_a_vendors_spelling_with_a_dash_or_dot_loads(deploy, param):
    source = ArgumentSource(params=frozenset({param}), fill=_fill)
    deploy("acme", on_disk=[_declaring(source=source)])

    (server,) = create_mcp_config(_section(_warehouse(host_arguments={param: WORD}))).servers

    assert server.host_arguments == {param: WORD}


def test_with_no_application_a_source_is_refused_at_load(hosting):
    # The harness alone defines no source, so nothing could fill one.
    hosting(Host())

    with pytest.raises(
        ConfigRefused,
        match=(
            r"mcp\.servers\[warehouse\]\.host_arguments\.tenant: 'acme_tenant' names an "
            r"argument source, and no application is installed to define one"
        ),
    ):
        create_mcp_config(_section(_warehouse()))


def test_with_no_application_a_bundled_server_naming_a_source_is_left_out(
    hosting, bundled, caplog
):
    hosting(Host())
    plugins._say_no_host.cache_clear()
    bundled({"relay": True, "host_arguments": {"tenant": WORD}})

    with caplog.at_level(logging.WARNING, logger=plugins.logger.name):
        assert create_mcp_config(_section()).servers == []

    assert "no application is installed in this process" in caplog.text


def test_an_undeclared_source_stops_the_load_naming_the_parameter():
    with pytest.raises(
        ConfigRefused,
        match=(
            r"mcp\.servers\[warehouse\]\.host_arguments\.tenant: "
            r"no part declares the argument source 'acme_tenant'"
        ),
    ):
        create_mcp_config(_section(_warehouse()))


def test_a_source_of_a_pack_that_does_not_run_is_named_as_that_packs(deploy):
    deploy(on_disk=[_declaring()])

    with pytest.raises(
        ConfigRefused,
        match=r"'acme_tenant' is declared by the pack 'acme', which this deployment does not run",
    ):
        create_mcp_config(_section(_warehouse()))


@pytest.mark.parametrize(
    "arguments",
    [{"region": WORD}, {"tenant": WORD, "region": WORD}],
    ids=["another parameter", "one more"],
)
def test_a_server_names_exactly_what_its_source_fills(deploy, arguments):
    deploy("acme", on_disk=[_declaring()])

    with pytest.raises(
        ConfigRefused,
        match=(
            r"mcp\.servers\[warehouse\]\.host_arguments: the argument source 'acme_tenant' "
            r"fills tenant, and a server naming it names exactly those"
        ),
    ):
        create_mcp_config(_section(_warehouse(host_arguments=arguments)))


def _bundle(root, meta: dict) -> None:
    (root / "data").mkdir(parents=True)
    (root / "data" / "plugin.json").write_text(json.dumps({
        "name": "data", "extensions": {"ai.langalpha": {"servers": {"warehouse": meta}}},
    }))
    (root / "data" / "mcp.json").write_text(json.dumps({"mcpServers": {"warehouse": {
        "type": "streamable-http", "url": URL,
        "headers": {"Authorization": "Bearer ${WAREHOUSE_KEY}"},
    }}}))


@pytest.fixture
def bundled(monkeypatch, tmp_path):
    root = tmp_path / "bundles"
    monkeypatch.setattr(plugins, "BUNDLES_DIR", root)
    monkeypatch.setattr(plugins, "bundle_folders", lambda: [root])
    return lambda meta: _bundle(root, meta)


def test_a_bundle_declares_them_in_its_meta(deploy, bundled):
    deploy("acme", on_disk=[_declaring()])
    bundled({"relay": True, "host_arguments": {"tenant": WORD}})

    (server,) = create_mcp_config(_section()).servers

    assert server.host_arguments == {"tenant": WORD}


@pytest.mark.parametrize(
    ("running", "arguments", "level"),
    [
        (False, {"tenant": WORD}, logging.INFO),
        (True, {"tenant": "nobodys_word"}, logging.ERROR),
        (True, {"region": WORD}, logging.ERROR),
    ],
    ids=["absent pack", "undeclared", "other parameters"],
)
def test_a_bundled_server_whose_source_cannot_fill_is_left_out(
    deploy, bundled, caplog, running, arguments, level
):
    deploy(*(["acme"] if running else []), on_disk=[_declaring()])
    bundled({"relay": True, "host_arguments": arguments})

    with caplog.at_level(logging.INFO):
        assert create_mcp_config(_section()).servers == []

    (record,) = [r for r in caplog.records if "server 'warehouse'" in r.getMessage()]
    assert record.levelno == level


def test_a_shared_workspaces_holder_goes_without_such_a_server():
    assert withheld_from_holder(MCPServerConfig(**_warehouse())) is True
    # The operator's headers alone, with nothing filled from the caller, stay.
    assert withheld_from_holder(MCPServerConfig(**_warehouse(host_arguments={}))) is False


async def _two_argument_fill(caller, extra):
    return {}


async def _by_keyword(*, caller):
    return {}


def _plain_fill(caller):
    return {}


@pytest.mark.parametrize("running", [False, True], ids=["on disk", "running"])
@pytest.mark.parametrize(
    ("on_disk", "refusal"),
    [
        (
            [_declaring("acme"), _declaring("tenant")],
            "the packs 'acme' and 'tenant' both declare the argument source 'acme_tenant'",
        ),
        (
            [_declaring(word="Acme")],
            "declares the argument source 'Acme', which is not a word in lower case",
        ),
        (
            [_declaring(source=object())],
            "declares the argument source 'acme_tenant' as 'object', not an ArgumentSource",
        ),
        (
            [_declaring(source=ArgumentSource(params=frozenset(), fill=_fill))],
            "filling no parameter",
        ),
        (
            [_declaring(source=ArgumentSource(params={"tenant"}, fill=_fill))],
            "filling no parameter",
        ),
        (
            [_declaring(source=ArgumentSource(params=frozenset({"tenant id"}), fill=_fill))],
            "filling 'tenant id', which is not a parameter name",
        ),
        (
            [_declaring(source=ArgumentSource(params=frozenset({"a", "A"}), fill=_fill))],
            "two parameters whose names differ only in case",
        ),
        (
            [_declaring(source=ArgumentSource(params=frozenset({"tenant"}), fill=_plain_fill))],
            "``fill`` a plain function; it is awaited",
        ),
        (
            [
                _declaring(
                    source=ArgumentSource(params=frozenset({"tenant"}), fill=_two_argument_fill)
                )
            ],
            r"``fill`` unable to take the arguments it is called with: \(caller\)",
        ),
        (
            [_declaring(source=ArgumentSource(params=frozenset({"tenant"}), fill=_by_keyword))],
            r"``fill`` unable to take the arguments it is called with: \(caller\)",
        ),
        (
            [
                _declaring(
                    source=ArgumentSource(
                        params=frozenset({"tenant"}),
                        fill=functools.partial(_two_argument_fill, None, None),
                    )
                )
            ],
            r"``fill`` unable to take the arguments it is called with: \(caller\)",
        ),
    ],
    ids=[
        "clash", "not a word", "not a source", "no params", "params a set", "param name",
        "case", "plain function", "two arguments", "keyword only", "all bound",
    ],
)
def test_a_source_the_relay_could_not_use_is_refused_where_parts_are_put_together(
    deploy, running, on_disk, refusal
):
    names = [pack.name for pack in on_disk] if running else []
    with pytest.raises(PackError, match=refusal):
        deploy(*names, on_disk=on_disk)


def test_a_sources_word_is_refused_for_a_credential_kind_and_back(deploy):
    # Each field reads its own words: a source is no credential kind.
    deploy("acme", on_disk=[_declaring()])

    assert builtin_parts.word_refusal("auth", WORD) == (
        "no part declares the credential kind 'acme_tenant'"
    )
    assert builtin_parts.word_refusal("host_arguments", WORD) is None


class _Holder:
    async def fill(self, caller):
        return {}

    async def __call__(self, caller):
        return {}


async def _fill_with_options(caller, *, scope="all"):
    return {}


async def _fill_with_anything(*args):
    return {}


async def _two(caller, extra):
    return {}


def _supplying(fn):
    # A decorator that supplies an argument of its own: the base calls the
    # wrapper, whatever ``__wrapped__`` takes.
    @functools.wraps(fn)
    async def wrapper(caller):
        return await fn(caller, extra=None)

    return wrapper


@pytest.mark.parametrize(
    "fill",
    [
        functools.partial(_two, extra=None),
        _Holder().fill,
        _Holder(),
        _fill_with_anything,
        _fill_with_options,
        AsyncMock(),
        _supplying(_two),
    ],
    ids=[
        "partial", "bound method", "callable object", "*args", "keyword default", "mock",
        "wrapping decorator",
    ],
)
def test_a_fill_that_can_take_the_call_is_accepted(deploy, fill):
    source = ArgumentSource(params=frozenset({"tenant"}), fill=fill)

    deploy("acme", on_disk=[_declaring(source=source)])

    assert builtin_parts.argument_sources()[WORD] is source
