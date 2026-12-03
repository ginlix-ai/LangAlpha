"""A pack's credential kind at the relay: the caller's own credential on
every call, a refusal the model can act on, and a credential the vendor
refused told to the kind apart from the call.

The call's own reply always reaches the sandbox as the vendor sent it; what a
refusal changes is the next call, which the kind then refuses before any
dial. Only a ``tools/call`` reply is judged, a vendor's 401 or 403 is asked
again with the relay's own frame before it counts, and a reply cut short, or
too long to judge, never invalidates.
"""

from __future__ import annotations

import asyncio
import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from harness.config import ConfigRefused
from harness.config.core import MCPServerConfig
from harness.config.plugins import BundledServers
from harness.config.utils import create_mcp_config
from harness.core.sandbox.mcp_client_runtime import _RELAY_ERROR_HINTS, _relay_error
from src.packs import Pack, PackError, ServerPart
from src.server.pack_api.relay import (
    REFUSAL_SCAN_BYTES,
    Caller,
    Credential,
    CredentialKind,
    RelayError,
    RelayRejection,
    wire_headers,
)
from src.server.services.egress import builtin_parts, refusal_watch
from tests.unit.server.app import test_egress_relay as relay_tests
from tests.unit.server.app.test_egress_relay import (
    DESTINATION,
    USER_ID,
    _call_route,
    _error,
    _grant,
    _jwt,
    _post,
    _rpc,
    _SlowStream,
    _Stream,
    _vendor_json,
    _vendor_sse,
)

env = relay_tests.env
client = relay_tests.client

SERVER = "ledger"
WORD = "ledger_ticket"
SIGNED_OUT = {"code": -32001, "message": "signed out", "data": {"reason": "ledger_signed_out"}}
FIRST, SECOND = "ledger-token-one-4b1d", "ledger-token-two-9e07"
RENEW = "they renew it by signing in to the ledger again"


class _Ledger:
    """The pack's table, as a kind reads it: one token per user, with a
    version that changes when it is stored again."""

    def __init__(self) -> None:
        self.rows: dict[str, tuple[str, str]] = {USER_ID: (FIRST, "v1")}
        self.invalidated: list[tuple[str, str | None]] = []
        self.judged: list[bytes] = []

    async def credential_for(self, caller: Caller) -> Credential:
        row = self.rows.get(caller.user_id)
        if row is None:
            raise RelayRejection(403, RelayError.CREDENTIAL_MISSING, RENEW)
        token, version = row
        # A header outside ``sets`` never reaches the vendor.
        return Credential(
            headers={"Authorization": f"Bearer {token}", "X-Extra": token}, version=version
        )

    def refused(self, body: bytes) -> bool:
        # A field the vendor sets, never words a tool's answer may carry.
        self.judged.append(body)
        text = body.decode()
        payloads = [text] if text.startswith("{") else [
            line[5:] for line in text.splitlines() if line.startswith("data:")
        ]
        return any(json.loads(payload).get("error") == SIGNED_OUT for payload in payloads)

    async def invalidate(self, caller: Caller, version: str | None) -> None:
        self.invalidated.append((caller.user_id, version))
        row = self.rows.get(caller.user_id)
        if row is not None and row[1] == version:
            del self.rows[caller.user_id]

    def kind(self, **overrides) -> CredentialKind:
        fields = {
            "sets": frozenset({"authorization"}),
            "credential_for": self.credential_for,
            "refused": self.refused,
            "invalidate": self.invalidate,
            **overrides,
        }
        return CredentialKind(**fields)


def _server(**overrides) -> MCPServerConfig:
    fields = {
        "name": SERVER, "transport": "http", "url": DESTINATION, "auth": WORD,
        "headers": {"X-Desk": "acme"}, **overrides,
    }
    return MCPServerConfig(**fields)


@pytest.fixture
def ledger(env):
    """A platform grant to ``ledger``, whose ``auth`` names the kind."""
    store = _Ledger()
    server = _server()
    env.grant = _grant(
        kind="platform_mcp", connection_id=None, server_name=SERVER,
        connection_status=None, destination_url=DESTINATION,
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
            "src.server.services.egress.builtin_parts.credential_kinds",
            side_effect=lambda: {WORD: store.kind()},
        ),
    ):
        yield store


async def _settled() -> None:
    """Every detached judgement and invalidation run to its end."""
    while refusal_watch._running:
        await asyncio.gather(*list(refusal_watch._running.values()), return_exceptions=True)
        # A gather of tasks already done returns without a turn of the loop,
        # where their done callbacks leave ``_running``.
        await asyncio.sleep(0)


def _signed_out() -> dict:
    return {"jsonrpc": "2.0", "id": 7, "error": SIGNED_OUT}


def _tool_error(text: str) -> dict:
    return {
        "jsonrpc": "2.0", "id": 7,
        "result": {"isError": True, "content": [{"type": "text", "text": text}]},
    }


@pytest.mark.asyncio
async def test_kind_headers_sent_never_returned(env, client, ledger):
    response = await _post(client, token=_jwt())

    assert response.status_code == 200
    sent = env.vendor.last.headers
    assert sent["authorization"] == f"Bearer {FIRST}"
    assert sent["x-desk"] == "acme"
    assert "x-extra" not in sent
    assert FIRST not in response.text
    assert all(FIRST not in value for value in response.headers.values())


@pytest.mark.asyncio
async def test_missing_credential_refused_before_dial_with_detail(env, client, ledger):
    ledger.rows.clear()

    response = await _post(client, token=_jwt())

    assert (response.status_code, _error(response)) == (403, "credential_missing")
    assert response.text == RENEW
    assert env.vendor.sends == 0
    # What the model reads: the hint, then how the user renews.
    assert _relay_error(response, SERVER) == (
        f"MCP server {SERVER}: relay rejected the call [credential_missing]: "
        f"{_RELAY_ERROR_HINTS['credential_missing']} ({RENEW})"
    )


@pytest.mark.asyncio
async def test_a_long_detail_is_clipped_as_the_model_reads_it(env, client, ledger):
    async def _refuse(caller):
        raise RelayRejection(
            403, RelayError.CREDENTIAL_MISSING, "sign in\x00\x1b[2J\n  again\x85 " + "x" * 400
        )

    with patch(
        "src.server.services.egress.builtin_parts.credential_kinds",
        side_effect=lambda: {WORD: ledger.kind(credential_for=_refuse)},
    ):
        response = await _post(client, token=_jwt())

    assert len(response.text) == builtin_parts.DETAIL_MAX
    assert response.text.startswith("sign in [2J again xxx") and response.text.endswith("...")


@pytest.mark.asyncio
async def test_refusal_in_complete_200_invalidates_with_version(env, client, ledger):
    refusal = _signed_out()
    env.set_vendor(_vendor_json(body=refusal))

    first = await _post(client, token=_jwt())
    await _settled()

    # The call's own answer is the vendor's, untouched.
    assert first.status_code == 200
    assert first.json() == refusal
    assert ledger.invalidated == [(USER_ID, "v1")]
    # The next call is the one refused, before any dial.
    second = await _post(client, token=_jwt())
    assert (second.status_code, _error(second)) == (403, "credential_missing")
    assert env.vendor.sends == 1


@pytest.mark.asyncio
async def test_a_refusal_split_across_chunks_is_judged_once_on_the_whole_reply(
    env, client, ledger
):
    frame = json.dumps(_signed_out()).encode()
    cut = frame.index(b"signed_out") + 3
    env.set_vendor(_vendor_sse(_Stream([b"data: " + frame[:cut], frame[cut:] + b"\n\n"])))

    response = await _post(client, token=_jwt())
    await _settled()

    assert response.status_code == 200
    assert ledger.judged == [b"data: " + frame + b"\n\n"]
    assert ledger.invalidated == [(USER_ID, "v1")]


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["oversized", "wall clock", "caller left"])
async def test_cut_or_oversized_reply_never_invalidates(env, ledger, how):
    marked = f"data: {json.dumps(_signed_out())}\n\n".encode()
    headers = {"authorization": f"Bearer {_jwt()}", "content-type": "application/json"}
    if how == "oversized":
        padding = b": " + b"x" * REFUSAL_SCAN_BYTES + b"\n\n"
        env.set_vendor(_vendor_sse(_Stream([marked, padding])))
        response = await _call_route(headers)
        body = b"".join([chunk async for chunk in response.body_iterator])
        assert body == marked + padding
    elif how == "wall clock":
        env.set_vendor(_vendor_sse(_SlowStream(marked, stall_s=5.0)))
        with patch("src.server.app.egress_relay.WALL_CLOCK_S", 0.25):
            response = await _call_route(headers)
            body = b"".join([chunk async for chunk in response.body_iterator])
        assert body == marked
    else:
        env.set_vendor(_vendor_sse(_Stream([marked, b"data: more\n\n"])))
        response = await _call_route(headers)
        iterator = response.body_iterator
        assert await iterator.__anext__() == marked
        await iterator.aclose()
    await _settled()

    assert ledger.judged == []
    assert ledger.invalidated == []
    assert USER_ID in ledger.rows


@pytest.mark.asyncio
async def test_restored_credential_not_invalidated(env, client, ledger):
    refusal = _signed_out()

    def _refusing_while_the_user_signs_in_again() -> httpx.Response:
        # The user signs in again while the refused call is in flight.
        ledger.rows[USER_ID] = (SECOND, "v2")
        return _vendor_json(body=refusal)()

    env.set_vendor(_refusing_while_the_user_signs_in_again, _vendor_json())

    await _post(client, token=_jwt())
    await _settled()
    after = await _post(client, token=_jwt())

    # Invalidated with the version the refused call carried, which is no
    # longer the stored one.
    assert ledger.invalidated == [(USER_ID, "v1")]
    assert after.status_code == 200
    assert env.vendor.last.headers["authorization"] == f"Bearer {SECOND}"


@pytest.mark.asyncio
async def test_only_a_tool_calls_reply_is_judged(env, client, ledger):
    env.set_vendor(_vendor_json(body=_signed_out()))

    response = await _post(client, token=_jwt(), body=_rpc("tools/list"))
    await _settled()

    assert response.status_code == 200
    assert ledger.judged == []
    assert ledger.invalidated == []


@pytest.mark.asyncio
async def test_words_in_a_tools_answer_never_invalidate(env, client, ledger):
    # What a call can draw out of a tool: the vendor's own field, as text.
    env.set_vendor(_vendor_json(body=_tool_error(json.dumps(_signed_out()))))

    await _post(client, token=_jwt())
    await _settled()

    assert len(ledger.judged) == 1
    assert ledger.invalidated == []


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [401, 403])
async def test_a_vendor_refusal_refused_again_invalidates_with_version(
    env, client, ledger, status
):
    env.set_vendor(_vendor_json(status=status, body={"error": "signed out"}))

    response = await _post(client, token=_jwt())
    await _settled()

    assert response.status_code == status
    assert ledger.invalidated == [(USER_ID, "v1")]
    # Told once: its body is not judged as well.
    assert ledger.judged == []
    call, probe = env.vendor.requests
    # Asked again with the relay's own frame, the same credential, the same
    # pinned address.
    assert json.loads(probe.content)["method"] == "initialize"
    assert probe.headers["authorization"] == f"Bearer {FIRST}"
    assert (probe.url, probe.headers["host"]) == (call.url, call.headers["host"])
    assert probe.extensions.get("sni_hostname") == call.extensions.get("sni_hostname")


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [401, 403])
async def test_a_refusal_the_credential_alone_does_not_draw_leaves_it(
    env, client, ledger, status
):
    # A frame shaped to draw a 403 (a gateway rule, a tool the account may
    # not use) that the credential on its own does not.
    env.set_vendor(_vendor_json(status=status), _vendor_json())

    response = await _post(client, token=_jwt())
    await _settled()

    assert response.status_code == status
    assert env.vendor.sends == 2
    assert ledger.invalidated == []
    assert USER_ID in ledger.rows


@pytest.mark.asyncio
async def test_a_burst_of_refusals_checks_one_credential_once(env, client, ledger):
    released = asyncio.Event()

    async def _slow(caller, version):
        await released.wait()
        await ledger.invalidate(caller, version)

    env.set_vendor(_vendor_json(status=403))
    with patch(
        "src.server.services.egress.builtin_parts.credential_kinds",
        side_effect=lambda: {WORD: ledger.kind(invalidate=_slow)},
    ):
        await _post(client, token=_jwt())
        while env.vendor.sends < 2:
            await asyncio.sleep(0)
        await asyncio.gather(*(_post(client, token=_jwt()) for _ in range(3)))
        released.set()
        await _settled()

    # Four calls, one probe, one invalidation.
    assert env.vendor.sends == 5
    assert ledger.invalidated == [(USER_ID, "v1")]


@pytest.mark.asyncio
async def test_a_check_past_its_time_is_dropped(env, client, ledger, caplog):
    async def _stuck(caller, version):
        await asyncio.Event().wait()

    env.set_vendor(_vendor_json(body=_signed_out()))
    with (
        patch(
            "src.server.services.egress.builtin_parts.credential_kinds",
            side_effect=lambda: {WORD: ledger.kind(invalidate=_stuck)},
        ),
        patch.object(refusal_watch, "CHECK_TIMEOUT_S", 0.05),
        caplog.at_level(logging.WARNING),
    ):
        await _post(client, token=_jwt())
        await _settled()

    assert "was dropped" in caplog.text
    assert refusal_watch._running == {}


@pytest.mark.asyncio
async def test_shutdown_cancels_what_has_not_finished(env, client, ledger):
    cancelled = asyncio.Event()

    async def _stuck(caller, version):
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    env.set_vendor(_vendor_json(body=_signed_out()))
    with patch(
        "src.server.services.egress.builtin_parts.credential_kinds",
        side_effect=lambda: {WORD: ledger.kind(invalidate=_stuck)},
    ):
        await _post(client, token=_jwt())
        while not any(key[0] == "invalidate" for key in refusal_watch._running):
            await asyncio.sleep(0)
        await refusal_watch.drain(timeout=0.05)

    assert cancelled.is_set()
    assert refusal_watch._running == {}


@pytest.mark.asyncio
async def test_invalidate_raising_is_logged_without_the_credential(
    env, client, ledger, caplog
):
    async def _broken(caller, version):
        raise RuntimeError(f"could not mark {FIRST}")

    env.set_vendor(_vendor_json(body=_signed_out()))
    with (
        patch(
            "src.server.services.egress.builtin_parts.credential_kinds",
            side_effect=lambda: {WORD: ledger.kind(invalidate=_broken)},
        ),
        caplog.at_level(logging.INFO),
    ):
        response = await _post(client, token=_jwt())
        await _settled()

    assert response.status_code == 200
    assert "invalidating the credential" in caplog.text and "failed" in caplog.text
    assert "RuntimeError" in caplog.text
    assert FIRST not in caplog.text


@pytest.mark.asyncio
async def test_invalidation_never_holds_up_the_reply(env, client, ledger):
    released = asyncio.Event()
    started = asyncio.Event()

    async def _slow(caller, version):
        started.set()
        await released.wait()

    env.set_vendor(_vendor_json(body=_signed_out()))
    with patch(
        "src.server.services.egress.builtin_parts.credential_kinds",
        side_effect=lambda: {WORD: ledger.kind(invalidate=_slow)},
    ):
        response = await asyncio.wait_for(_post(client, token=_jwt()), timeout=5)
        await asyncio.wait_for(started.wait(), timeout=5)

    assert response.status_code == 200
    released.set()
    await _settled()


@pytest.mark.asyncio
async def test_a_kind_that_fails_is_answered_unavailable_and_logged_by_type(
    env, client, ledger, caplog
):
    async def _broken(caller):
        raise RuntimeError(f"row held {FIRST}")

    with (
        patch(
            "src.server.services.egress.builtin_parts.credential_kinds",
            side_effect=lambda: {WORD: ledger.kind(credential_for=_broken)},
        ),
        caplog.at_level(logging.WARNING),
    ):
        response = await _post(client, token=_jwt())

    assert (response.status_code, _error(response)) == (503, "credential_unavailable")
    assert response.text == "the credential for this service could not be read"
    assert env.vendor.sends == 0
    assert "RuntimeError" in caplog.text
    assert FIRST not in caplog.text and "row held" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "code"),
    [
        (403, RelayError.TERMS_REQUIRED),
        (403, RelayError.ACCOUNT_SUSPENDED),
        (200, RelayError.CREDENTIAL_MISSING),
    ],
)
async def test_a_kind_may_answer_only_its_own_codes(env, client, ledger, caplog, status, code):
    async def _refuse(caller):
        raise RelayRejection(status, code, "words the model must not read")

    with (
        patch(
            "src.server.services.egress.builtin_parts.credential_kinds",
            side_effect=lambda: {WORD: ledger.kind(credential_for=_refuse)},
        ),
        caplog.at_level(logging.WARNING),
    ):
        response = await _post(client, token=_jwt())

    assert (response.status_code, _error(response)) == (503, "credential_unavailable")
    assert "words the model" not in response.text
    assert repr(WORD) in caplog.text and code.value in caplog.text


@pytest.mark.asyncio
async def test_wire_headers_is_what_the_relay_sends(env, client, ledger):
    response = await _post(client, token=_jwt())

    caller = Caller(user_id=USER_ID, computer_id=None, server_name=SERVER, tool_name="x")
    expected = await wire_headers(_server(), ledger.kind(), caller)
    sent = env.vendor.last.headers
    assert response.status_code == 200
    assert expected == {"x-desk": "acme", "authorization": f"Bearer {FIRST}"}
    assert {name: sent[name] for name in expected} == expected


@pytest.mark.asyncio
async def test_wire_headers_refuses_as_the_relay_would(ledger, monkeypatch):
    caller = Caller(user_id="someone-else", computer_id=None, server_name=SERVER, tool_name=None)
    with pytest.raises(RelayRejection) as missing:
        await wire_headers(_server(), ledger.kind(), caller)
    assert (missing.value.status, missing.value.code) == (403, RelayError.CREDENTIAL_MISSING)

    monkeypatch.delenv("LEDGER_DESK", raising=False)
    with pytest.raises(RelayRejection) as unset:
        await wire_headers(_server(headers={"X-Desk": "${LEDGER_DESK}"}), ledger.kind(), caller)
    assert (unset.value.status, unset.value.code) == (503, RelayError.SERVER_UNCONFIGURED)


@pytest.mark.asyncio
async def test_firecrawl_wire_unchanged(env, client):
    """Every header a ``firecrawl_account`` call carries, as it was."""
    from src.server.services.egress.platform_accounts import PlatformAccount, account_kind

    server = MCPServerConfig(
        name="firecrawl", transport="http", url=DESTINATION, auth="firecrawl_account",
        headers={"Authorization": "Bearer ${FIRECRAWL_API_KEY}"},
    )
    env.grant = _grant(
        kind="platform_mcp", connection_id=None, server_name="firecrawl",
        connection_status=None, destination_url=DESTINATION,
    )
    account = PlatformAccount(
        key_for=AsyncMock(return_value="fc-user-key"), provision=AsyncMock(),
        recheck_key=AsyncMock(), configured=lambda: True,
        meter=SimpleNamespace(vendor="unit", is_paid=lambda tool: False),
        vendor="firecrawl", name="Firecrawl", terms_url="https://example.com/terms",
    )
    with (
        patch("src.server.runtime.agent_config", SimpleNamespace(mcp=SimpleNamespace(servers=[server]))),
        patch(
            "src.server.services.mcp_config.account_disabled_builtins",
            AsyncMock(return_value=frozenset()),
        ),
        patch(
            "src.server.services.egress.builtin_parts.credential_kinds",
            return_value={"firecrawl_account": account_kind(account)},
        ),
    ):
        response = await _post(
            client, token=_jwt(), headers={"accept": "application/json, text/event-stream"}
        )

    assert response.status_code == 200
    sent = dict(env.vendor.last.headers)
    assert sent.pop("content-length").isdigit()
    assert sent.pop("user-agent").startswith("python-httpx/")
    assert sent == {
        "host": "mcp.vendor-under-test.example",
        "accept": "application/json, text/event-stream",
        "accept-encoding": "gzip, deflate, zstd",
        "connection": "keep-alive",
        "content-type": "application/json",
        "mcp-method": "tools/call",
        "mcp-name": "list_positions",
        "authorization": "Bearer fc-user-key",
    }


def _declaring(kind: CredentialKind) -> Pack:
    return Pack(name="acme", server=ServerPart(credential_kinds=lambda: {WORD: kind}))


def test_config_header_overlapping_kind_sets_refused_at_load(deploy):
    """A header the kind sets for its calls and lends for discovery would
    never be sent as configured."""
    lending = _Ledger().kind(discovery_headers=AsyncMock(return_value=Credential(headers={})))
    deploy("acme", on_disk=[_declaring(lending)])
    section = {
        "tool_discovery_enabled": True,
        "servers": [{
            "name": SERVER, "transport": "http", "url": DESTINATION, "auth": WORD,
            "headers": {"Authorization": "Bearer ${LEDGER_KEY}"},
        }],
    }

    with pytest.raises(
        ConfigRefused,
        match=(
            r"mcp\.servers\[ledger\]\.headers: 'Authorization' is set by the "
            r"credential kind 'ledger_ticket'"
        ),
    ):
        create_mcp_config(section)


def test_a_kind_that_lends_nothing_keeps_its_configured_header_for_discovery(deploy):
    # The vendor account's shape: the configured key lists the tools.
    deploy("acme", on_disk=[_declaring(_Ledger().kind())])
    section = {
        "tool_discovery_enabled": True,
        "servers": [{
            "name": SERVER, "transport": "http", "url": DESTINATION, "auth": WORD,
            "headers": {"Authorization": "Bearer ${LEDGER_KEY}"},
        }],
    }

    (server,) = [s for s in create_mcp_config(section).servers if s.name == SERVER]

    assert server.headers == {"Authorization": "Bearer ${LEDGER_KEY}"}


def test_a_kind_that_judges_replies_and_invalidates_nothing_is_refused(deploy):
    # Where a process puts its parts together, before any config names it.
    with pytest.raises(PackError, match="with ``refused`` and no ``invalidate``"):
        deploy("acme", on_disk=[_declaring(_Ledger().kind(invalidate=None))])


def test_a_kind_that_invalidates_a_shared_credential_is_refused(deploy):
    # One caller's refusal would sign every user out of a shared credential.
    with pytest.raises(PackError, match="not per person"):
        deploy("acme", on_disk=[_declaring(_Ledger().kind(per_person=False))])
    with pytest.raises(PackError, match="not per person"):
        deploy("acme", on_disk=[_declaring(_Ledger().kind(per_person=False, refused=None))])


def test_an_override_of_a_bundled_servers_headers_is_checked_too(deploy, monkeypatch):
    lending = _Ledger().kind(discovery_headers=AsyncMock(return_value=Credential(headers={})))
    deploy("acme", on_disk=[_declaring(lending)])
    shipped = MCPServerConfig(
        name=SERVER, transport="http", url=DESTINATION, auth=WORD, headers={"X-Desk": "acme"}
    )
    monkeypatch.setattr(
        "harness.config.plugins.read_bundled_servers",
        lambda: BundledServers(servers=[shipped], unserved=frozenset()),
    )
    section = {
        "tool_discovery_enabled": True,
        "servers": [{"name": SERVER, "headers": {"Authorization": "Bearer ${LEDGER_KEY}"}}],
    }

    with pytest.raises(ConfigRefused, match=r"mcp\.servers\[ledger\]\.headers: 'Authorization'"):
        create_mcp_config(section)
