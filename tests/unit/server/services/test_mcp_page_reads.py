"""What a page the agent wrote may read from the user's connectors, and as what."""

from __future__ import annotations

from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest

from src.server.services import mcp_page_reads as reads
from src.server.services.egress.errors import RelayError
from src.server.services.egress.relay_jwt import LANE_PAGE
from src.server.services.egress.standing import Standing
from src.server.services.mcp_app_meta import connector_key
from src.server.services.mcp_apps import AppRefused

WORKSPACE = {"workspace_id": "ws-1", "computer_id": "c-1"}
ADDRESS = "https://notes.example/mcp"
CONNECTOR = connector_key(ADDRESS)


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

    def set_up(hints=None, policy=None, answers=(), standing=None, connection=None, row=None):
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
        async def session(user_id, workspace, server, connector, *, lane, refusals):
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
    assert await _read("resolve_id")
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
        # An error inside an answer that claims to have worked.
        ({"content": [{"type": "text", "text": '{"error": "bad account"}'}]}, "tool"),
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
