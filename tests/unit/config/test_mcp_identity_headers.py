"""Declaring the headers that tell a built-in's vendor who is calling
(``identity_headers``).

Only a server the relay dials with a credential of the deployment's may name
them, under ``X-`` names without ``_`` that no configured header and no
credential kind sets in any spelling a vendor would merge, since the relay
sends the caller's value over both. Each names a caller value a part
declares, ``user_id`` being the base's own. They name a person, so a shared
workspace's holder goes without such a server.
"""

from __future__ import annotations

import functools
import json
import logging
from unittest.mock import AsyncMock

import pytest

from harness.agent.host import Host
from harness.config import ConfigRefused, plugins
from harness.config.core import MCPServerConfig
from harness.config.utils import create_mcp_config
from src.packs import Pack, PackError, ServerPart
from src.server.services.egress import builtin_parts
from src.server.services.egress.builtin_parts import (
    USER_ID,
    Caller,
    CallerValue,
    Credential,
    CredentialKind,
)
from src.server.services.plugins.extension import _BUNDLE_ONLY
from src.server.services.shared_workspaces.holder import withheld_from_holder

URL = "https://warehouse.example.com/mcp"
WORD = "acme_desk"


async def _desk(caller: Caller) -> str | None:
    return "desk-1"


VALUE = CallerValue(value=_desk)


async def _credential(caller: Caller) -> Credential:
    return Credential(headers={"authorization": "Bearer t", "x-ledger": "l"})


def _declaring(name: str = "acme", value: object = VALUE, word: str = WORD, **more) -> Pack:
    return Pack(name=name, server=ServerPart(caller_values=lambda: {word: value}, **more))


def _section(*servers: dict, **keys) -> dict:
    return {"tool_discovery_enabled": True, "servers": list(servers), **keys}


def _warehouse(**overrides) -> dict:
    return {
        "name": "warehouse", "transport": "http", "url": URL, "relay": True,
        "headers": {"Authorization": "Bearer ${WAREHOUSE_KEY}"},
        "identity_headers": {"X-Caller-Id": "user_id", "X-Desk": WORD}, **overrides,
    }


def test_the_bases_user_id_and_a_running_packs_value_load(deploy):
    deploy("acme", on_disk=[_declaring()])

    (server,) = create_mcp_config(_section(_warehouse())).servers

    assert server.identity_headers == {"X-Caller-Id": "user_id", "X-Desk": WORD}
    assert builtin_parts.caller_values()["user_id"] is USER_ID
    assert builtin_parts.caller_values()[WORD] is VALUE


def test_user_id_loads_on_a_deployment_with_no_pack(deploy):
    deploy()

    (server,) = create_mcp_config(
        _section(_warehouse(identity_headers={"X-Caller-Id": "user_id"}))
    ).servers

    assert server.identity_headers == {"X-Caller-Id": "user_id"}


def test_identity_headers_without_credential_refused_at_load(deploy):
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
def test_identity_headers_need_a_relayed_http_builtin(fields):
    with pytest.raises(ConfigRefused, match="identity_headers needs a built-in http server"):
        create_mcp_config(_section(_warehouse(**fields)))


@pytest.mark.parametrize(
    ("headers", "refusal"),
    [
        ({"Caller-Id": "user_id"}, "'Caller-Id' is not a header name starting X-"),
        ({"X-": "user_id"}, "'X-' is not a header name starting X-"),
        ({"X-Caller Id": "user_id"}, "'X-Caller Id' is not a header name starting X-"),
        ({" X-Caller-Id": "user_id"}, "' X-Caller-Id' is not a header name starting X-"),
        ({"X-Caller_Id": "user_id"}, "'X-Caller_Id' holds '_', which many servers read as '-'"),
        ({"X_Caller_Id": "user_id"}, "'X_Caller_Id' holds '_'"),
        ({"X-User-Agent": "user_id", "X-Mcp-Session-Id": "user_id"}, None),
        ({"X-Caller-Id:": "user_id"}, "is not a header name starting X-"),
        ({"X-Caller-Id": "User_Id"}, r"identity_headers\.X-Caller-Id: 'User_Id' is not a word"),
        (
            {"X-Caller-Id": "user_id", "x-caller-id": "user_id"},
            "'X-Caller-Id' and 'x-caller-id' differ only in case",
        ),
    ],
)
def test_names_and_words_are_held_to_their_spelling(headers, refusal):
    if refusal is None:
        (server,) = create_mcp_config(_section(_warehouse(identity_headers=headers))).servers
        assert server.identity_headers == headers
        return
    with pytest.raises(ConfigRefused, match=refusal):
        create_mcp_config(_section(_warehouse(identity_headers=headers)))


@pytest.mark.parametrize(
    "configured",
    ["X-Caller-Id", "x-caller-id", "X-CALLER-ID", "X-Caller-Id ", "X_Caller_Id", " x_caller-ID"],
)
def test_a_configured_header_of_the_same_name_is_refused(configured):
    with pytest.raises(
        ConfigRefused, match=r"is configured and named in identity_headers"
    ):
        create_mcp_config(
            _section(
                _warehouse(
                    headers={"Authorization": "Bearer k", configured: "config-value"},
                    identity_headers={"X-Caller-Id": "user_id"},
                )
            )
        )


@pytest.mark.parametrize(
    "configured", ["User-Agent", "user-agent", "USER-AGENT", "User-Agent ", " user_agent"]
)
def test_a_relayed_builtin_configures_no_client_of_its_own(configured):
    with pytest.raises(ConfigRefused, match=r"is the relay's to set"):
        create_mcp_config(
            _section(
                _warehouse(
                    headers={"Authorization": "Bearer k", configured: "acme/1"},
                    identity_headers={},
                )
            )
        )


@pytest.mark.parametrize("owned", ["X-Ledger", "x_ledger", " X_LEDGER"])
def test_a_header_the_kind_sets_is_refused(deploy, owned):
    kind = CredentialKind(sets=frozenset({"authorization", owned}), credential_for=_credential)
    deploy(
        "acme",
        on_disk=[_declaring(credential_kinds=lambda: {"ledger_ticket": kind})],
    )

    with pytest.raises(
        ConfigRefused,
        match=(
            r"mcp\.servers\[warehouse\]\.identity_headers: 'x-ledger' is set by the "
            r"credential kind 'ledger_ticket'"
        ),
    ):
        create_mcp_config(
            _section(
                _warehouse(
                    auth="ledger_ticket", headers={},
                    identity_headers={"x-ledger": "user_id"},
                )
            )
        )


def test_with_no_application_a_value_is_refused_at_load(hosting):
    hosting(Host())

    with pytest.raises(
        ConfigRefused,
        match=(
            r"mcp\.servers\[warehouse\]\.identity_headers\.X-Caller-Id: 'user_id' names a "
            r"caller value, and no application is installed to define one"
        ),
    ):
        create_mcp_config(_section(_warehouse()))


def test_an_undeclared_value_stops_the_load_naming_the_header():
    with pytest.raises(
        ConfigRefused,
        match=(
            r"mcp\.servers\[warehouse\]\.identity_headers\.X-Desk: "
            r"no part declares the caller value 'acme_desk'"
        ),
    ):
        create_mcp_config(_section(_warehouse()))


def test_a_value_of_a_pack_that_does_not_run_is_named_as_that_packs(deploy):
    deploy(on_disk=[_declaring()])

    with pytest.raises(
        ConfigRefused,
        match=r"'acme_desk' is declared by the pack 'acme', which this deployment does not run",
    ):
        create_mcp_config(_section(_warehouse()))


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
    bundled({"relay": True, "identity_headers": {"X-Desk": WORD}})

    (server,) = create_mcp_config(_section()).servers

    assert server.identity_headers == {"X-Desk": WORD}


@pytest.mark.parametrize(
    ("running", "meta", "level"),
    [
        (False, {"relay": True, "identity_headers": {"X-Desk": WORD}}, logging.INFO),
        (True, {"relay": True, "identity_headers": {"X-Desk": "nobodys_word"}}, logging.ERROR),
        (True, {"relay": True, "identity_headers": {"Desk": WORD}}, logging.ERROR),
        (
            True,
            {"auth": "ledger_ticket", "identity_headers": {"X-Ledger": "user_id"}},
            logging.ERROR,
        ),
    ],
    ids=["absent pack", "undeclared", "not X-", "set by its kind"],
)
def test_a_bundled_server_whose_headers_cannot_be_sent_is_left_out(
    deploy, bundled, caplog, running, meta, level
):
    kind = CredentialKind(sets=frozenset({"x-ledger"}), credential_for=_credential)
    pack = _declaring(credential_kinds=lambda: {"ledger_ticket": kind})
    deploy(*(["acme"] if running else []), on_disk=[pack])
    bundled(meta)

    with caplog.at_level(logging.INFO):
        assert create_mcp_config(_section()).servers == []

    (record,) = [r for r in caplog.records if "server 'warehouse'" in r.getMessage()]
    assert record.levelno == level


def test_an_uploaded_plugin_cannot_set_them():
    assert "identity_headers" in _BUNDLE_ONLY


def test_a_shared_workspaces_holder_goes_without_any_identity_header():
    # The holder is never named to an outside service, by its id or other.
    assert withheld_from_holder(MCPServerConfig(**_warehouse(identity_headers={}))) is False
    assert withheld_from_holder(
        MCPServerConfig(**_warehouse(identity_headers={"X-Caller-Id": "user_id"}))
    ) is True
    assert withheld_from_holder(MCPServerConfig(**_warehouse())) is True
    assert withheld_from_holder(
        MCPServerConfig(**_warehouse(identity_headers={"X-Desk": WORD}))
    ) is True


async def _two_arguments(caller, extra):
    return None


def _plain(caller):
    return None


@pytest.mark.parametrize("running", [False, True], ids=["on disk", "running"])
@pytest.mark.parametrize(
    ("on_disk", "refusal"),
    [
        (
            [_declaring("acme"), _declaring("desk")],
            "the packs 'acme' and 'desk' both declare the caller value 'acme_desk'",
        ),
        (
            [_declaring(word="user_id")],
            r"both declare the caller value 'user_id'",
        ),
        ([_declaring(word="Desk")], "declares the caller value 'Desk', which is not a word"),
        ([_declaring(value=object())], "as 'object', not a CallerValue"),
        ([_declaring(value=CallerValue(value=_plain))], "``value`` a plain function"),
        (
            [_declaring(value=CallerValue(value=_two_arguments))],
            r"``value`` unable to take the arguments it is called with: \(caller\)",
        ),
    ],
    ids=["clash", "the bases word", "not a word", "not a value", "plain", "two arguments"],
)
def test_a_value_the_relay_could_not_use_is_refused_where_parts_are_put_together(
    deploy, running, on_disk, refusal
):
    names = [pack.name for pack in on_disk] if running else []
    with pytest.raises(PackError, match=refusal):
        deploy(*names, on_disk=on_disk)


@pytest.mark.parametrize(
    "value",
    [functools.partial(_two_arguments, extra=None), AsyncMock()],
    ids=["partial", "mock"],
)
def test_a_value_that_can_take_the_call_is_accepted(deploy, value):
    declared = CallerValue(value=value)
    deploy("acme", on_disk=[_declaring(value=declared)])

    assert builtin_parts.caller_values()[WORD] is declared


@pytest.mark.parametrize("sets", [{"user-agent"}, {"User-Agent "}, {"user_agent"}])
def test_a_kind_cannot_set_the_client(deploy, sets):
    kind = CredentialKind(sets=frozenset(sets), credential_for=_credential)
    with pytest.raises(PackError, match="setting the header 'user-agent'"):
        deploy("acme", on_disk=[_declaring(credential_kinds=lambda: {"ledger_ticket": kind})])
