"""What a page the agent wrote may read from the user's connectors, and as what."""

from __future__ import annotations

from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from unittest.mock import AsyncMock

from harness.config.core import DATA_TOKEN_AUTH, MCPServerConfig
from harness.core.mcp_registry import MCPServerConnector
from src.server.services import mcp_page_reads as reads
from src.server.services import page_builtins
from src.server.services.egress.monid_meter import MonidMeter
from src.server.services.egress.errors import RelayError
from src.server.services.egress.relay_jwt import LANE_PAGE, PageBudget
from src.server.services.egress.standing import Standing
from src.server.services.mcp_app_meta import connector_key
from src.server.services.mcp_config import Origin
from src.server.services.mcp_apps import AppRefused

WORKSPACE = {"workspace_id": "ws-1", "computer_id": "c-1"}
ADDRESS = "https://notes.example/mcp"
CONNECTOR = connector_key(ADDRESS)


class _Locks:
    """Redis as the calls see it: each lock is given once, and none while it is down."""

    def __init__(self):
        self.up, self.held = True, set()

    async def acquire_lock(self, key, token, ttl_ms):
        if not self.up:
            return None
        return not (key in self.held or self.held.add(key))


@pytest.fixture(autouse=True)
def locks(monkeypatch):
    held = _Locks()
    monkeypatch.setattr(reads, "get_cache_client", lambda: held)
    return held


class _Policy:
    """A connector's curation: what we marked as a read, and its order tools."""

    def __init__(self, marked=(), orders=(), curates=False):
        self._marked, self._orders, self._curates = marked, orders, curates

    def reads(self, tool):
        return tool in self._marked

    def governed_action(self, tool):
        return object() if tool in self._orders else None

    def curates(self):
        return self._curates


@pytest.fixture
def connector(monkeypatch):
    """A connector with these tools (each with the vendor's read hint) that answers ``answers`` in turn."""
    calls: list[tuple] = []

    def set_up(hints=None, policy=None, answers=(), standing=None, connection=None, row=None, origin=Origin.USER, **config):
        async def active(user_id, workspace_id):
            return {} if origin is None else {"notes": SimpleNamespace(origin=origin, config=_server(name="notes", **{"auth": None, **config}))}

        monkeypatch.setattr(page_builtins, "active_servers", active)
        queue = list(answers)

        async def stands(user_id, server, tool, *, workspace_id):
            return standing or Standing(None, (), {}, ADDRESS)

        async def snapshots(user_id):
            tools = None if hints is None else {"tools": [{"name": n, "read_only_hint": h} for n, h in hints.items()]}
            return SimpleNamespace(ok=lambda _: tools)

        async def held(user_id, server):
            return connection

        async def catalog(user_id, server):
            return row

        async def resync(workspace_id, user_id):
            calls.append(("resync",))

        @asynccontextmanager
        async def session(user_id, workspace, server, connector, *, lane, page=None, timeout_s=None, refusals):
            async def call(tool, arguments):
                calls.append((tool, arguments, lane))
                answer = queue.pop(0)
                if isinstance(answer, str):
                    refusals.append(answer)
                    raise RuntimeError("the relay said no")
                if isinstance(answer, Exception):
                    raise answer
                return SimpleNamespace(model_dump=lambda **_: answer)

            yield SimpleNamespace(call_tool_mcp=call)

        monkeypatch.setattr(reads, "connection_standing", stands)
        monkeypatch.setattr(reads, "user_snapshots", snapshots)
        monkeypatch.setattr(reads, "get_connection", held)
        monkeypatch.setattr(reads, "get_catalog_server", catalog)
        monkeypatch.setattr(reads, "user_row_to_server_config", lambda row: row)
        monkeypatch.setattr(reads.connector_families, "curated", lambda _: policy or _Policy())
        monkeypatch.setattr(reads, "sync_workspace_grants_now", resync)
        monkeypatch.setattr(reads, "host_session", session)
        return calls

    return set_up


async def _judge(tool):
    (verdict,) = await reads.judge_tools("u", "ws-1", [("notes", tool)])
    return verdict


async def _read(tool="find", by_name=False, connector=CONNECTOR):
    return await reads.read_tool(
        "u", WORKSPACE, server="notes", tool=tool, connector=connector,
        arguments={"q": 1}, allowed_by_name=by_name,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("policy", "hints", "access"),
    [
        (_Policy(), {"find": True}, "read"),
        (_Policy(), {"find": False}, "ask"),
        (_Policy(), None, "ask"),
        (_Policy(), {"other": True}, "refused"),
        (_Policy(marked=["find"], curates=True), {"find": False}, "read"),
        (_Policy(curates=True), {"find": True}, "read"),
        # A brokerage tool nobody classified may be a new way to place an order.
        (_Policy(curates=True), {"find": False}, "refused"),
        # An order tool is one whatever the vendor says of it.
        (_Policy(orders=["find"], curates=True), {"find": True}, "refused"),
    ],
)
async def test_what_a_page_may_call(connector, policy, hints, access):
    connector(hints, policy)
    assert (await _judge("find")).access == access


@pytest.mark.asyncio
async def test_a_lapsed_sign_in_is_told_from_a_connector_that_is_gone(connector):
    connector(standing="notes is not connected", connection=SimpleNamespace(status="needs_reauth"))
    assert (await _judge("find")).code == "reauth"
    connector(standing="notes is not connected")
    assert (await _judge("find")).code == "refused"
    # A brokerage added and never signed in to.
    connector(standing="not permitted", row={"url": ADDRESS}, policy=_Policy(curates=True))
    assert (await _judge("find")).code == "reauth"


@pytest.mark.asyncio
async def test_a_tool_that_may_do_more_runs_only_when_allowed_by_name(connector):
    calls = connector({"find": False}, answers=[{"content": [{"type": "text", "text": "[1]"}]}])
    with pytest.raises(reads.ReadFailed) as refused:
        await _read()
    assert (refused.value.code, calls) == ("refused", [])
    assert (await _read(by_name=True))["data"] == [1]
    assert calls == [("find", {"q": 1}, LANE_PAGE)]


@pytest.mark.asyncio
async def test_a_tool_may_be_named_as_the_agents_code_names_it(connector):
    """Its code calls ``resolve-id`` as ``resolve_id``; the vendor knows only its own name."""
    calls = connector({"resolve-id": True, "b-c": False, "b_c": True}, answers=[{"content": []}])
    # A call says the vendor's: what the other spelling means can change after the user allowed it.
    with pytest.raises(reads.ReadFailed, match="no tool named"):
        await _read("resolve_id")
    assert await _read((await _judge("resolve_id")).name)
    assert calls == [("resolve-id", {"q": 1}, LANE_PAGE)]
    assert [(v.name, v.access) for v in [await _judge("b_c"), await _judge("b-c")]] == [("b_c", "read"), ("b-c", "ask")]


@pytest.mark.asyncio
async def test_an_order_tool_is_one_in_any_spelling(connector):
    connector({"place-order": True}, _Policy(orders=["place-order"], curates=True))
    assert (await _judge("place_order")).access == "refused"


@pytest.mark.asyncio
async def test_an_answer_given_for_another_connector_reaches_nothing(connector):
    calls = connector({"find": True})
    with pytest.raises(reads.ReadFailed, match="another connector"):
        await _read(connector="someone-else")
    assert calls == []


@pytest.mark.asyncio
async def test_a_connector_with_no_grant_yet_gets_one_and_is_asked_again(connector):
    calls = connector({"find": True}, answers=[AppRefused("no grant"), {"structuredContent": {"result": 5}}])
    assert (await _read())["data"] == 5
    assert [c[0] for c in calls] == ["find", "resync", "find"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("answer", "code"),
    [
        (RelayError.NEEDS_REAUTH, "reauth"),
        (RelayError.LIMITED_RATE, "rate"),
        (RelayError.TOOL_BLOCKED, "refused"),
        (RuntimeError("gone"), "failed"),
        ({"isError": True, "content": [{"type": "text", "text": "bad account"}]}, "tool"),
        # An error inside an answer that claims to have worked, as our own servers say one.
        ({"content": [{"type": "text", "text": '{"error": "bad account"}'}]}, "tool"),
        ({"structuredContent": {"error": "invalid", "detail": "bad account"}}, "tool"),
    ],
)
async def test_a_failure_reaches_the_page_as_its_cause(connector, answer, code):
    connector({"find": True}, answers=[answer])
    with pytest.raises(reads.ReadFailed) as failed:
        await _read()
    assert failed.value.code == code
    if code == "tool":
        assert str(failed.value) == "bad account"


@pytest.mark.asyncio
async def test_a_number_a_browser_would_round_arrives_as_text(connector):
    connector({"find": True}, answers=[{"structuredContent": {"id": 2**60, "rows": [{"n": 7}], "ok": True}}])
    assert (await _read())["data"] == {"id": str(2**60), "rows": [{"n": 7}], "ok": True}


def _server(**over):
    fields = {"name": "prices", "transport": "http", "url": "https://data.example/mcp", "auth": DATA_TOKEN_AUTH}
    return MCPServerConfig(**{**fields, **over})


@pytest.fixture
def builtin(monkeypatch):
    """The deployment's server ``prices``, on or off, with these tools."""

    def set_up(config, tools=(("quote", True),), result=None):
        async def on(user_id, workspace_id):
            return {} if config is None else {"prices": SimpleNamespace(origin=Origin.BUILTIN, config=config)}

        async def call(config, user_id, tool, arguments, *, max_bytes):
            calls.append((user_id, tool, arguments))
            return SimpleNamespace(model_dump=lambda **_: result)

        async def snapshots(user_id):
            return None

        calls: list[tuple] = []
        listed = [SimpleNamespace(name=n, read_only_hint=h) for n, h in tools]
        monkeypatch.setattr(reads, "builtin_names", lambda: {"prices"})
        monkeypatch.setattr(reads, "user_snapshots", snapshots)
        monkeypatch.setattr(page_builtins, "active_servers", on)
        monkeypatch.setattr(page_builtins, "listed_tools", lambda name: listed or None)
        monkeypatch.setattr(page_builtins, "call_builtin", call)
        return calls

    return set_up


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("config", "tools", "access", "code"),
    [
        (_server(), [("quote", True)], "open", None),
        (_server(), [("quote", False)], "refused", "refused"),
        (_server(), [], "refused", "failed"),
        (None, [("quote", True)], "refused", "refused"),
        # A program on the computer has no address to call.
        (_server(transport="stdio", command="uv", url=None, auth=None), [("quote", True)], "refused", "unavailable"),
    ],
)
async def test_what_a_page_reads_of_the_deployments_own_servers(builtin, config, tools, access, code):
    builtin(config, tools)
    (verdict,) = await reads.judge_tools("u", "ws-1", [("prices", "quote")])
    assert (verdict.access, verdict.code) == (access, code)


@pytest.mark.asyncio
async def test_the_deployments_data_is_read_as_the_user_with_no_leave(builtin):
    calls = builtin(_server(), result={"structuredContent": {"price": 1}})
    answer = await reads.read_tool(
        "u", WORKSPACE, server="prices", tool="quote", connector=connector_key("https://data.example/mcp"),
        arguments={"symbol": "A"}, allowed_by_name=False,
    )
    assert (answer["data"], calls) == ({"price": 1}, [("u", "quote", {"symbol": "A"})])


@pytest.mark.asyncio
async def test_an_answer_too_large_for_a_page_is_refused_in_words(connector, monkeypatch):
    monkeypatch.setattr(reads, "MAX_ANSWER_BYTES", 10)
    connector({"find": True}, answers=[{"structuredContent": {"rows": "x" * 20}}])
    with pytest.raises(reads.ReadFailed, match="too much for a page") as failed:
        await _read()
    assert failed.value.code == "tool"


@pytest.mark.asyncio
async def test_a_relayed_server_is_never_called_around_the_relay():
    config = _server(auth=None, relay=True)
    assert not page_builtins.callable_here(config)
    with pytest.raises(ValueError, match="calls directly"):
        async with MCPServerConnector(config).call_as({}, max_bytes=1):
            pass


@pytest.mark.asyncio
@pytest.mark.parametrize(("tool", "access"), [("run_channel", "paid"), ("other", "refused")])
async def test_a_paid_tool_is_read_only_with_the_users_leave_to_spend(builtin, monkeypatch, tool, access):
    builtin(_server(auth="monid_account"), [(tool, False)])
    monkeypatch.setattr(reads.page_paid, "meter_of", lambda config: MonidMeter())
    (verdict,) = await reads.judge_tools("u", "ws-1", [("prices", tool)])
    assert verdict.access == access
    monkeypatch.setattr(reads.page_paid, "get_user_preferences", AsyncMock(return_value=None))
    with pytest.raises(reads.ReadFailed) as failed:
        await reads.read_tool(
            "u", WORKSPACE, server="prices", tool=tool, connector=verdict.connector or "",
            arguments={}, allowed_by_name=True, page="pg",
        )
    assert failed.value.code == ("scope" if access == "paid" else "refused")


@pytest.mark.asyncio
@pytest.mark.parametrize(("redis", "times"), [(True, 1), (False, 0)])
async def test_a_call_with_no_grant_has_them_made_again_once_a_minute(connector, locks, redis, times):
    locks.up = redis
    calls = connector({"find": True}, answers=[AppRefused("no grant")] * 3)
    for _ in range(2):
        with pytest.raises(reads.ReadFailed, match="no grant"):
            await _read()
    assert calls.count(("resync",)) == times


@pytest.mark.asyncio
@pytest.mark.parametrize("origin", [None, Origin.ORG])
async def test_a_server_off_in_the_workspace_is_not_read_on_anothers_grant(connector, origin):
    calls = connector({"find": True}, origin=origin)
    with pytest.raises(reads.ReadFailed, match="switched off"):
        await _read()
    assert not calls


@pytest.mark.asyncio
async def test_an_answer_one_page_bought_is_not_given_to_one_without_leave(builtin, monkeypatch):
    config = _server(auth="monid_account")
    builtin(config, [("run_channel", False)])
    monkeypatch.setattr(reads.page_paid, "meter_of", lambda config: MonidMeter())
    monkeypatch.setattr(reads.page_paid, "bounded", lambda meter, tool, arguments: dict(arguments))
    kept = AsyncMock(return_value={"data": "rows"})
    monkeypatch.setattr(reads.page_paid, "buy_once", kept)

    async def budget_for(user_id, page, grant):
        return PageBudget("page:a", 200) if page == "a" else None

    monkeypatch.setattr(reads.page_paid, "budget_for", budget_for)

    def read(page):
        return reads.read_tool(
            "u", WORKSPACE, server=config.name, tool="run_channel", connector=connector_key(config.url),
            arguments={}, allowed_by_name=True, page=page, every_s=None,
        )

    assert await read("a") == {"data": "rows"}
    with pytest.raises(reads.ReadFailed) as failed:
        await read("b")
    assert failed.value.code == "scope"
    assert kept.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("config", "access", "code"),
    [
        ({"transport": "stdio", "command": "npx", "url": None}, "refused", "unavailable"),
        ({"transport": "sse"}, "refused", "unavailable"),
        # A sign-in is the relay's to spend, whatever the row says.
        ({"transport": "sse", "oauth_connection_id": "c"}, "read", None),
    ],
)
async def test_a_server_the_relay_cannot_dial_is_not_offered_to_a_page(connector, config, access, code):
    connector({"find": True}, **config)
    verdict = await _judge("find")
    assert (verdict.access, verdict.code) == (access, code)


@pytest.mark.asyncio
async def test_each_try_at_a_paid_call_spends_within_the_leave_held_then(monkeypatch):
    sent: list[int] = []
    limits = iter([PageBudget("page:a", 500), PageBudget("page:a", 200)])

    @asynccontextmanager
    async def session(*args, page, **kwargs):
        sent.append(page.limit)
        raise AppRefused("no grant")
        yield

    async def leave():
        if (budget := next(limits, None)) is None:
            raise reads.ReadFailed("scope", "taken back", sent=False)
        return budget

    monkeypatch.setattr(reads, "host_session", session)
    monkeypatch.setattr(reads, "sync_workspace_grants_now", AsyncMock())
    for code in ("refused", "scope"):
        with pytest.raises(reads.ReadFailed) as failed:
            await reads._call("u", WORKSPACE, "monid", "run_channel", CONNECTOR, {}, leave)
        assert (failed.value.code, failed.value.sent) == (code, False)
    assert sent == [500, 200]


def test_an_answer_of_several_blocks_is_what_the_agents_code_gets():
    result = {"content": [{"type": "text", "text": "a"}, {"type": "text", "text": "b"}], "isError": False}
    assert reads._data(result) == result


@pytest.mark.asyncio
async def test_a_refused_handshake_does_not_pass_for_a_call_never_sent(monkeypatch):
    """A paid call that went out and was lost may have been charged."""

    @asynccontextmanager
    async def session(*args, refusals, **kwargs):
        refusals.append(RelayError.LIMITED_RATE)
        yield SimpleNamespace(call_tool_mcp=AsyncMock(side_effect=TimeoutError()))

    monkeypatch.setattr(reads, "host_session", session)
    with pytest.raises(reads.ReadFailed) as failed:
        await reads._call("u", WORKSPACE, "monid", "run_channel", CONNECTOR, {})
    assert (failed.value.code, failed.value.sent) == ("failed", True)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("said", "words"),
    [
        (RelayError.PAGE_LIMIT, "daily limit"),
        (RelayError.CREDITS_EXHAUSTED, "not enough credits"),
        (RelayError.CHARGES_PENDING, "still being charged"),
    ],
)
async def test_a_refused_purchase_says_what_ran_out(monkeypatch, said, words):
    @asynccontextmanager
    async def session(*args, refusals, **kwargs):
        async def call(*_):
            refusals.append(said)
            raise RuntimeError

        yield SimpleNamespace(call_tool_mcp=call)

    monkeypatch.setattr(reads, "host_session", session)
    with pytest.raises(reads.ReadFailed, match=words) as failed:
        await reads._call("u", WORKSPACE, "monid", "run_channel", CONNECTOR, {})
    assert (failed.value.code, failed.value.sent) == ("limit", False)
