"""A built-in offered only to some users, at the relay.

Whatever the computer holds (a grant written while the user was admitted, a
wrapper, a frame written by hand), the relay reads the live config and the
roles the source gives now on every request, and answers anyone the
audience does not admit as it answers a grant that is not there, before
anything about the frame is judged and before anything is dialled.
"""

from __future__ import annotations

import asyncio
import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from harness.config.core import MCPServerConfig
from src.server.pack_api.relay import AudienceSource
from tests.unit.server.app import test_egress_relay as relay_tests
from tests.unit.server.app.test_egress_relay import (
    DESTINATION,
    USER_ID,
    _error,
    _grant,
    _jwt,
    _post,
    _slot_spy,
)

env = relay_tests.env
client = relay_tests.client

SERVER = "pictures"
WORD = "acme_roles"


class _Roles:
    """The pack's table of who holds which role, as a source reads it."""

    def __init__(self) -> None:
        self.rows: dict[str, frozenset[str] | None] = {USER_ID: frozenset({"reader"})}
        self.asked: list[str] = []

    async def roles(self, user_id: str) -> frozenset[str] | None:
        self.asked.append(user_id)
        return self.rows.get(user_id, frozenset())


def _server(**audience) -> MCPServerConfig:
    return MCPServerConfig(
        name=SERVER, transport="http", url=DESTINATION, relay=True,
        headers={"Authorization": "Bearer operator-key"},
        tools=["search"],
        audience={"roles": ["reader"], "role_source": WORD, **audience},
    )


@pytest.fixture
def pictures(env):
    """A platform grant to ``pictures``, offered to holders of ``reader``."""
    roles = _Roles()
    state = SimpleNamespace(
        roles=roles,
        source=lambda: AudienceSource(roles=roles.roles),
        server=_server(),
    )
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
            "src.server.services.egress.builtin_parts.audience_sources",
            side_effect=lambda: {WORD: state.source()},
        ),
    ):
        state.config = config
        yield state


def _search(tool: str = "search") -> bytes:
    return json.dumps(
        {"jsonrpc": "2.0", "id": 7, "method": "tools/call",
         "params": {"name": tool, "arguments": {"q": "x"}}}
    ).encode()


def _not_found(response) -> bool:
    return (response.status_code, _error(response)) == (404, "not_found")


@pytest.mark.asyncio
async def test_a_holder_of_a_listed_role_is_relayed(env, client, pictures):
    response = await _post(client, token=_jwt(), body=_search())

    assert response.status_code == 200
    assert env.vendor.sends == 1
    assert pictures.roles.asked == [USER_ID]


@pytest.mark.asyncio
async def test_grant_written_while_allowed_refused_after_revocation(env, client, pictures):
    assert (await _post(client, token=_jwt(), body=_search())).status_code == 200

    # The role taken away; the grant row and the computer's wrapper are still
    # there, and no sync has run.
    pictures.roles.rows[USER_ID] = frozenset({"another-role"})
    response = await _post(client, token=_jwt(), body=_search())

    assert _not_found(response)
    assert env.vendor.sends == 1
    # Asked again, never kept from the request before.
    assert pictures.roles.asked == [USER_ID, USER_ID]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "frame",
    [
        # A tool the server does not offer, which would otherwise be refused
        # as such and so tell the caller what the server offers.
        _search("not_offered"),
        json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}).encode(),
        json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}).encode(),
        json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}).encode(),
    ],
)
async def test_every_frame_of_one_not_admitted_is_not_found(env, client, pictures, frame):
    pictures.roles.rows[USER_ID] = frozenset()

    response = await _post(client, token=_jwt(), body=frame)

    assert _not_found(response)
    assert env.vendor.sends == 0


@pytest.mark.asyncio
async def test_listed_user_admitted_without_role(env, client, pictures):
    pictures.roles.rows[USER_ID] = frozenset()
    pictures.config.mcp.servers = [_server(users=[USER_ID])]

    response = await _post(client, token=_jwt(), body=_search())

    assert response.status_code == 200
    # Settled by the list: the source is never asked.
    assert pictures.roles.asked == []


@pytest.mark.asyncio
async def test_an_audience_of_users_alone_refuses_everyone_else(env, client, pictures):
    pictures.config.mcp.servers = [
        MCPServerConfig(
            name=SERVER, transport="http", url=DESTINATION, relay=True,
            headers={"Authorization": "Bearer operator-key"},
            audience={"users": ["someone-else"]},
        )
    ]

    assert _not_found(await _post(client, token=_jwt(), body=_search()))
    assert pictures.roles.asked == []
    assert env.vendor.sends == 0


@pytest.mark.asyncio
async def test_an_audience_added_by_a_deploy_refuses_the_next_request(env, client, pictures):
    pictures.config.mcp.servers = [
        MCPServerConfig(
            name=SERVER, transport="http", url=DESTINATION, relay=True,
            headers={"Authorization": "Bearer operator-key"},
        )
    ]
    assert (await _post(client, token=_jwt(), body=_search())).status_code == 200

    pictures.config.mcp.servers = [_server(roles=["editor"])]

    assert _not_found(await _post(client, token=_jwt(), body=_search()))
    assert env.vendor.sends == 1


async def _says_none(user_id: str) -> None:
    return None


async def _raises(user_id: str) -> frozenset[str]:
    raise RuntimeError("the directory said reader-secret-text")


async def _answers_a_string(user_id: str) -> str:
    return "reader"


async def _answers_a_list(user_id: str) -> list[str]:
    return ["reader"]


async def _never_answers(user_id: str) -> frozenset[str]:
    await asyncio.Event().wait()
    return frozenset({"reader"})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "roles", [_says_none, _raises, _answers_a_string, _answers_a_list],
    ids=["none", "raises", "a string", "a list"],
)
async def test_unknown_roles_withhold(env, client, pictures, roles, caplog):
    pictures.source = lambda: AudienceSource(roles=roles)

    with caplog.at_level(logging.INFO):
        response = await _post(client, token=_jwt(), body=_search())

    assert _not_found(response)
    assert env.vendor.sends == 0
    # A source's error is named by its type; what it said is in no answer or log.
    assert "reader-secret-text" not in response.text
    assert "reader-secret-text" not in caplog.text


@pytest.mark.asyncio
async def test_a_source_that_does_not_answer_is_cut_off(env, client, pictures):
    pictures.source = lambda: AudienceSource(roles=_never_answers)
    record = {"entered": 0, "exited": 0}

    with (
        patch("src.server.services.egress.builtin_parts.ROLE_LOOKUP_TIMEOUT_S", 0.05),
        patch("src.server.app.egress_relay.acquire_slot", _slot_spy(record)),
    ):
        response = await asyncio.wait_for(
            _post(client, token=_jwt(), body=_search()), timeout=5
        )

    assert _not_found(response)
    assert env.vendor.sends == 0
    # The slot taken for the request is given back with the refusal.
    assert record == {"entered": 1, "exited": 1}


@pytest.mark.asyncio
async def test_an_unknown_answer_is_kept_briefly_and_only_it(env, client, pictures):
    from src.server.pack_api.relay import UNKNOWN_ROLES_MEMO_S
    from tests.unit.server.services.test_mcp_audience_lookup import Memo

    memo = Memo()
    pictures.roles.rows[USER_ID] = None
    with patch("src.server.services.mcp_audience._memo", return_value=memo):
        assert _not_found(await _post(client, token=_jwt(), body=_search()))
        # Inside the window: refused, and the source is not asked again.
        assert _not_found(await _post(client, token=_jwt(), body=_search()))
        assert pictures.roles.asked == [USER_ID]

        memo.now += UNKNOWN_ROLES_MEMO_S + 1
        pictures.roles.rows[USER_ID] = frozenset({"reader"})
        assert (await _post(client, token=_jwt(), body=_search())).status_code == 200
        # A known answer is asked for every time.
        assert (await _post(client, token=_jwt(), body=_search())).status_code == 200

    assert pictures.roles.asked == [USER_ID] * 3
    assert env.vendor.sends == 2


@pytest.mark.asyncio
async def test_a_source_holding_on_past_its_limit_is_refused(env, client, pictures):
    async def holds_on(user_id: str) -> frozenset[str]:
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            await asyncio.sleep(0.05)
        return frozenset({"reader"})

    pictures.source = lambda: AudienceSource(roles=holds_on)
    with patch("src.server.services.egress.builtin_parts.ROLE_LOOKUP_TIMEOUT_S", 0.05):
        response = await _post(client, token=_jwt(), body=_search())

    assert _not_found(response)
    assert env.vendor.sends == 0


@pytest.mark.asyncio
async def test_a_word_no_running_part_declares_withholds(env, client, pictures):
    with patch(
        "src.server.services.egress.builtin_parts.audience_sources",
        side_effect=lambda: {},
    ):
        response = await _post(client, token=_jwt(), body=_search())

    assert _not_found(response)
    assert env.vendor.sends == 0


@pytest.mark.asyncio
async def test_a_holders_grant_to_it_is_not_found_unasked(env, client, pictures):
    holder = "shared-00000000-0000-0000-0000-000000000001"
    env.grant = {**env.grant, "user_id": holder}
    pictures.roles.rows[holder] = frozenset({"reader"})

    response = await _post(client, token=_jwt(user_id=holder), body=_search())

    assert _not_found(response)
    assert env.vendor.sends == 0
    assert pictures.roles.asked == []


@pytest.mark.asyncio
async def test_a_holder_is_never_admitted_whatever_a_source_says(pictures):
    # Held by ``admitted`` itself, not only by the relay's earlier holder
    # refusal, so any caller of it refuses a holder too.
    from src.server.services.mcp_audience import admitted

    holder = "shared-00000000-0000-0000-0000-000000000001"
    pictures.roles.rows[holder] = frozenset({"reader"})

    assert await admitted(_server(users=[holder]), holder) is False
    assert await admitted(_server(), holder) is False
    assert pictures.roles.asked == []


@pytest.mark.asyncio
async def test_a_cheaper_refusal_comes_before_the_lookup(env, client, pictures):
    with patch(
        "src.server.services.mcp_config.account_disabled_builtins",
        AsyncMock(return_value=frozenset({SERVER})),
    ):
        response = await _post(client, token=_jwt(), body=_search())

    assert response.status_code == 401
    assert pictures.roles.asked == []


@pytest.mark.asyncio
async def test_a_server_without_an_audience_asks_no_source(env, client, pictures):
    pictures.config.mcp.servers = [
        MCPServerConfig(
            name=SERVER, transport="http", url=DESTINATION, relay=True,
            headers={"Authorization": "Bearer operator-key"},
        )
    ]
    asked = AsyncMock()
    with patch("src.server.services.mcp_audience.source_roles", asked):
        response = await _post(client, token=_jwt(), body=_search())

    assert response.status_code == 200
    asked.assert_not_awaited()
