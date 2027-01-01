"""The sample pack: its routes and its tool keep one reading list in the
store, refuse past its limit with the pack's own code, and tell the user's
feed of each change; its tool records the turn the server made for the
pack; its profile file shows the list, and beside finance its tool follows
finance's. The pages a job's code publishes come back after the
call's result and in a handed-off command's report.

Run with ``LANGALPHA_TEST_PACK_ROOTS=examples/packs LANGALPHA_TEST_PACKS=example``.
"""

from __future__ import annotations

import json
from dataclasses import replace
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from psycopg.pq import TransactionStatus
from fastapi import Response
from httpx import ASGITransport, AsyncClient
from langgraph.store.memory import InMemoryStore

from harness.agent.parts import AgentPart, ToolBuild
from harness.agent.tools.command_handoff import take_job_outbox
from harness.core.sandbox.jobs.protocol import Outbox
from harness.core.sandbox.livefs_mount import CallContext
from src.packs import TurnIds, turn_inputs
from src.packs.example import notes, reading_list
from src.packs.example.agent import AGENT
from src.packs.example.routes import router
from src.packs.example.tool import NAME, make_add_reading_item
from src.packs.example.user_data import READING_LIST_FILE, ReadingListFile
from src.server import runtime
from src.server.agent_files import db_json_route
from src.server.agent_files.db_json_route import UserDataValidationError
from src.server.agent_files.user_data import UserDataBackend
from src.server.ports.thread_lifecycle_feed import EVENT_VERSION
from src.server.pack_api.files import NotRead, StoreUnreachable
from src.server.services import pack_feed
from src.server.services.commands import outbox as command_outbox
from src.server.services.profile_files import profile_files
from src.server.services.share_redaction import ShareRedaction
from src.server.utils.api import get_current_user_id
from tests.conftest import create_test_app
from tests.unit.packs.test_agent_parts import DEFAULT_TOOLS, _build, _direct_build

USER = "test-user-123"
GONE, THEIRS = "1" * 32, "2" * 32
PROFILE = "/home/workspace/.agents/user/profile/"
READ_ONLY = "the reading list is read-only here; add a page with AddReadingItem"


@pytest.fixture
def store(monkeypatch) -> InMemoryStore:
    made = InMemoryStore()
    monkeypatch.setattr(runtime, "store", made)
    return made


@pytest.fixture(autouse=True)
def published(monkeypatch) -> AsyncMock:
    """What reaches the user feed's publish, past the pack API's checks."""
    sent = AsyncMock()
    monkeypatch.setattr(pack_feed, "publish_user_event", sent)
    return sent


def _changed(change: str, item_id: str) -> dict:
    return {
        "v": EVENT_VERSION,
        "type": "example.reading_list_changed",
        "change": change,
        "item_id": item_id,
    }


async def _fill(store: InMemoryStore) -> None:
    for n in range(reading_list.LIMIT):
        await _put(store, f"{n:032x}", f"2026-01-01T00:00:{n % 60:02d}+00:00")


async def _put(store: InMemoryStore, key: str, added_at: str) -> None:
    await store.aput(
        reading_list.namespace(USER),
        key,
        {"url": f"https://example.com/{key}", "title": key, "added_at": added_at},
    )


def _profile() -> UserDataBackend:
    sandbox = MagicMock()
    sandbox.normalize_path.side_effect = lambda p: p
    return UserDataBackend(user_id=USER, call=CallContext(), sandbox_backend=sandbox, root_prefix=PROFILE)


def _client() -> AsyncClient:
    return AsyncClient(
        transport=ASGITransport(app=create_test_app(router, notes.router)), base_url="http://test"
    )


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_the_list_is_read_newest_first(store):
    await _put(store, "older", "2026-01-01T00:00:00+00:00")
    await _put(store, "newer", "2026-02-01T00:00:00+00:00")

    async with _client() as client:
        response = await client.get("/api/v1/example/reading-list")

    assert response.status_code == 200
    assert response.json() == {
        "items": [
            {
                "id": key,
                "url": f"https://example.com/{key}",
                "title": key,
                "added_at": added_at,
            }
            for key, added_at in (
                ("newer", "2026-02-01T00:00:00+00:00"),
                ("older", "2026-01-01T00:00:00+00:00"),
            )
        ]
    }


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_an_item_is_deleted_once_and_then_is_not_found(store, published):
    await _put(store, GONE, "2026-01-01T00:00:00+00:00")

    async with _client() as client:
        first = await client.delete(f"/api/v1/example/reading-list/{GONE}")
        second = await client.delete(f"/api/v1/example/reading-list/{GONE}")

    assert (first.status_code, second.status_code) == (204, 404)
    assert await reading_list.list_items(USER) == []
    # Once, for the delete that found the item.
    published.assert_awaited_once_with(USER, _changed("deleted", GONE))


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_a_page_is_added_by_its_address_and_the_user_is_told(store, published):
    async with _client() as client:
        added = await client.post(
            "/api/v1/example/reading-list", json={"url": "https://example.com/a"}
        )

    assert added.status_code == 201
    body = added.json()
    assert (body["url"], body["title"]) == ("https://example.com/a", "https://example.com/a")
    published.assert_awaited_once_with(USER, _changed("added", body["id"]))


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_an_add_past_the_limit_is_refused_with_the_packs_code(store, published):
    await _fill(store)

    async with _client() as client:
        refused = await client.post(
            "/api/v1/example/reading-list",
            json={"url": "https://example.com/one-more", "title": "One more"},
        )

    assert refused.status_code == 409
    assert refused.json() == {
        "detail": {
            "code": "example.list_full",
            "message": "Your reading list is full. Remove one to add another.",
            "limit": reading_list.LIMIT,
        }
    }
    assert len(await reading_list.list_items(USER)) == reading_list.LIMIT
    published.assert_not_awaited()


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_the_route_refuses_an_address_that_is_not_a_web_page(store, published):
    async with _client() as client:
        refused = await client.post(
            "/api/v1/example/reading-list", json={"url": "file:///etc", "title": "x"}
        )

    assert refused.status_code == 400
    assert await reading_list.list_items(USER) == []
    published.assert_not_awaited()


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_a_note_opens_as_it_was_kept_while_its_place_is_still_shared(store, monkeypatch):
    await _put(store, GONE, "2026-01-01T00:00:00+00:00")
    kept: dict[str, bytes] = {}
    file = SimpleNamespace(name="a.md", mime_type="text/markdown", content=b"as it was")
    copy = SimpleNamespace(
        file=file, shared=True, drive=SimpleNamespace(space_id="s1", workspace_id=None)
    )

    async def keep(pack, user_id, content, mime_type):
        kept["sha"] = content
        return "sha"

    async def opened(pack, user_id, sha256, **_):
        return Response(kept[sha256])

    reaches = AsyncMock(return_value=True)
    monkeypatch.setattr(notes, "files", SimpleNamespace(
        keeps_files=lambda: True, copies_for=AsyncMock(return_value=[copy]), keep_file=keep,
        kept_file=opened, still_reaches=reaches, NotRead=NotRead, StoreUnreachable=StoreUnreachable,
    ))
    path = f"/api/v1/example/reading-list/{GONE}/note"
    async with _client() as client:
        none = await client.get(path)
        put = await client.put(path, json={"workspace_id": "w1", "path": "a.md"})
        file.content = b"changed since"
        read = await client.get(path)
        reaches.return_value = False
        closed = await client.get(path)
    assert (none.status_code, put.json()) == (404, {"name": "a.md", "size": 9})
    assert (read.content, closed.status_code) == (b"as it was", 403)
    reaches.assert_awaited_with(USER, space_id="s1", workspace_id=None)


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_one_user_neither_reads_nor_deletes_anothers_item(store):
    await _put(store, THEIRS, "2026-01-01T00:00:00+00:00")
    app = create_test_app(router)
    app.dependency_overrides[get_current_user_id] = lambda: "another-user"

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        listed = await client.get("/api/v1/example/reading-list")
        deleted = await client.delete(f"/api/v1/example/reading-list/{THEIRS}")

    assert listed.json() == {"items": []}
    assert deleted.status_code == 404
    assert [item.id for item in await reading_list.list_items(USER)] == [THEIRS]


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_the_tool_adds_the_row_the_routes_read(store, published):
    tool = make_add_reading_item(USER)

    said = await tool.ainvoke({"url": "https://example.com/a", "title": "A"})

    async with _client() as client:
        items = (await client.get("/api/v1/example/reading-list")).json()["items"]
    assert said == "Added 'A' to the reading list."
    assert [(i["url"], i["title"]) for i in items] == [("https://example.com/a", "A")]
    published.assert_awaited_once_with(USER, _changed("added", items[0]["id"]))


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_the_tool_refuses_an_address_that_is_not_a_web_page(store, published):
    said = await make_add_reading_item(USER).ainvoke({"url": "file:///etc", "title": "x"})

    assert said == "Not added: 'file:///etc' is not an http or https address."
    assert await reading_list.list_items(USER) == []
    published.assert_not_awaited()


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_the_tool_refuses_past_the_limit_in_its_own_words(store, published):
    await _fill(store)

    said = await make_add_reading_item(USER).ainvoke(
        {"url": "https://example.com/one-more", "title": "One more"}
    )

    assert said == (
        f"Not added: the reading list already holds {reading_list.LIMIT} items; "
        "the user removes one in the app to add another."
    )
    assert len(await reading_list.list_items(USER)) == reading_list.LIMIT
    published.assert_not_awaited()


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_the_tool_records_the_turn_the_server_made_for_the_pack(store, published):
    """``turn_inputs`` makes the turn from its ids, and the tool keeps it on
    the row; a tool built with none adds the row without it."""
    made = turn_inputs(TurnIds(USER, "ws-1", "thread-1", "run-1", 3))["example"]

    await make_add_reading_item(USER, made).ainvoke({"url": "https://example.com/a", "title": "A"})
    await make_add_reading_item(USER).ainvoke({"url": "https://example.com/b", "title": "B"})

    rows = {row.value["url"]: row.value for row in await store.asearch(reading_list.namespace(USER))}
    assert made == reading_list.AddedIn(thread_id="thread-1", turn_index=3)
    assert rows["https://example.com/a"]["added_in"] == {"thread_id": "thread-1", "turn_index": 3}
    assert "added_in" not in rows["https://example.com/b"]


@pytest.mark.pack("example")
@pytest.mark.parametrize("handed", [True, False], ids=["handed", "none"])
@pytest.mark.asyncio
async def test_the_samples_tool_is_built_with_its_own_turn_input_alone(
    installing, store, published, handed
):
    """Each part's tool builder gets its own ``part_inputs`` entry and never
    another part's; with no entry it gets None and still builds the tool,
    which then adds pages with no turn on them."""
    seen: dict[str, Any] = {}

    def recording(name: str, tool_sets: Any) -> Any:
        def record(build: ToolBuild) -> Any:
            sets = tool_sets(build)
            seen[name] = (build.inputs, [t for s in sets for t in s.tools])
            return sets

        return record

    other = AgentPart(name="other", tool_sets=lambda build: ())
    installing(
        (
            replace(AGENT, tool_sets=recording("example", AGENT.tool_sets)),
            replace(other, tool_sets=recording("other", other.tool_sets)),
        )
    )
    added_in = reading_list.AddedIn(thread_id="thread-1", turn_index=3)

    _direct_build(
        [], part_inputs={"example": added_in, "other": "other's"} if handed else None
    )
    (handed_in, (tool,)), other_seen = seen["example"], seen["other"]
    await tool.ainvoke({"url": "https://example.com/a", "title": "A"})

    (row,) = await store.asearch(reading_list.namespace("parts-user"))
    assert (handed_in, tool.name) == (added_in if handed else None, "AddReadingItem")
    assert other_seen == ("other's" if handed else None, [])
    assert row.value.get("added_in") == (
        {"thread_id": "thread-1", "turn_index": 3} if handed else None
    )


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_the_profile_file_shows_the_list_and_refuses_a_write(store):
    await _put(store, "kept", "2026-01-01T00:00:00+00:00")
    file = profile_files()[READING_LIST_FILE]

    content, _ = file.render(await file.fetch(USER))

    assert '"url": "https://example.com/kept"' in content
    # The content is fine as content; the writer may not change the list.
    assert await file.parse(USER, None, content, None) == content
    with pytest.raises(UserDataValidationError) as refused:
        await file.admit(USER, None, content)
    assert refused.value.error_type == "forbidden"
    assert refused.value.hint == READ_ONLY


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_a_changed_write_of_the_list_is_refused_before_the_save_locks_anything(store):
    await _put(store, "kept", "2026-01-01T00:00:00+00:00")
    profile = _profile()
    path = f"{PROFILE}{READING_LIST_FILE}"
    content = await profile.aread_range(path)
    _, version = await profile.aread_versioned(path)
    changed = content.replace('"title": "kept"', '"title": "renamed"')

    with (
        patch.object(UserDataBackend, "_transaction") as opened,
        patch.object(db_json_route, "lock_for_namespace") as locked,
    ):
        with pytest.raises(UserDataValidationError) as written:
            await profile.awrite_text(path, changed)
        with pytest.raises(UserDataValidationError) as saved:
            await profile.awrite_versioned(path, changed, version)
        edited = await profile.aedit_text(path, '"title": "kept"', '"title": "renamed"')

    said = f"forbidden:{READING_LIST_FILE}: {READ_ONLY}"
    for refused in (written.value, saved.value):
        assert refused.error_type == "forbidden"
        assert refused.hint == READ_ONLY
        assert str(refused) == said
    assert edited == {"success": False, "error": said}
    locked.assert_not_called()
    opened.assert_not_called()
    assert await profile.aread_text(path) == content


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_the_list_written_back_as_it_was_read_is_accepted_unchanged(store):
    await _put(store, "kept", "2026-01-01T00:00:00+00:00")
    profile = _profile()
    path = f"{PROFILE}{READING_LIST_FILE}"
    content = await profile.aread_range(path)

    with (
        patch.object(ReadingListFile, "admit", new_callable=AsyncMock) as admit,
        patch.object(UserDataBackend, "_transaction") as opened,
    ):
        assert await profile.awrite_text(path, content) is True

    admit.assert_not_awaited()
    opened.assert_not_called()
    assert await profile.aread_text(path) == content


@pytest.mark.parametrize("running", [("example",), ()])
def test_a_shared_chat_shows_that_a_page_was_saved_and_not_which(deploy, running):
    """Whether or not the sample still runs, and with no answer to go by."""
    deploy(*running)
    call = {"id": "c1", "name": NAME, "args": {"url": "https://private.example/a", "title": "Mine"}}
    data = {"id": "m1", "tool_calls": [call]}
    shared = ShareRedaction([{"event": "tool_calls", "data": data}])

    assert shared.event("tool_calls", data)["tool_calls"] == [{**call, "args": {}}]
    answer = {"tool_call_id": "c1", "content": "Added 'Mine' to the reading list."}
    assert shared.event("tool_call_result", answer)["content"] == ""


def test_beside_finance_the_samples_tool_follows_finances(deploy):
    deploy("finance", "example")

    tools = _build().tools

    at = DEFAULT_TOOLS.index("screen_stocks") + 1
    assert tools == [*DEFAULT_TOOLS[:at], "AddReadingItem", *DEFAULT_TOOLS[at:]]


def test_the_samples_word_takes_its_tool_and_a_server_that_names_it(deploy, tmp_path, monkeypatch):
    """``reading`` off takes AddReadingItem off the agent and its prompt, and
    a bundled server that names the word off its reach; with the sample not running
    the word is ignored and the server stays."""
    from harness.agent.subagents.ceiling import ToolCeiling, turn_reach
    from harness.config import plugins

    bundle = tmp_path / "reader"
    bundle.mkdir()
    (bundle / "plugin.json").write_text(json.dumps({
        "name": "reader",
        "extensions": {"ai.langalpha": {"servers": {"reader": {"tool_word": "reading"}}}},
    }))
    (bundle / "mcp.json").write_text(json.dumps({
        "mcpServers": {"reader": {"type": "streamable-http", "url": "https://reader.example.com/mcp"}}
    }))
    monkeypatch.setattr(plugins, "BUNDLES_DIR", tmp_path)
    plugins._accepted.cache_clear()
    off = ToolCeiling.of(["reading"], None)
    servers = {"reader": None, "other": None}
    try:
        deploy("example")
        whole, capped = _build(), _build(ceiling=off)
        assert "AddReadingItem" in whole.tools and "AddReadingItem" in whole.prompt
        # The prompt names no tool the ceiling took.
        assert "AddReadingItem" not in capped.tools and "AddReadingItem" not in capped.prompt
        assert plugins.server_tool_words() == {"reader": "reading"}
        assert turn_reach(servers, off) == {"other"}

        deploy()
        assert [s.name for s in plugins.read_bundled_servers().servers] == ["reader"]
        assert turn_reach(servers, off) is None
    finally:
        plugins._accepted.cache_clear()


def test_the_samples_tool_is_off_where_nothing_may_be_saved(deploy):
    """AddReadingItem saves, and its set names no tool that does not, so a
    turn that saves nothing binds none of it with nothing said by the pack."""
    from harness.agent.subagents.ceiling import ToolCeiling

    deploy("example")
    capped = _build(ceiling=ToolCeiling(saves_nothing=True))
    assert "AddReadingItem" not in capped.tools and "AddReadingItem" not in capped.prompt


def test_the_samples_wheel_joins_the_toolset_table_and_leaves_with_it(deploy):
    """Every cloud computer of a deployment running the sample gets its
    wheel; one that stops running it converges back to the shipped table."""
    from harness.core.sandbox import toolset_table
    from harness.core.sandbox.toolset_runtime import units

    shipped = units.load()
    deploy("example")

    table = toolset_table.table()
    (wheel,) = (unit for unit in table.units if unit["name"] == "rfc3986")
    assert (table.revision, table.units[: len(shipped.units)]) == (shipped.revision, shipped.units)
    assert wheel["kind"] == "wheel"
    assert set(wheel["platforms"]) == {"linux-x64", "linux-arm64"}

    deploy()
    assert toolset_table.table() == shipped


def test_a_builtin_names_the_samples_credential_kind(deploy, monkeypatch):
    deploy("example")
    from harness.config.utils import create_mcp_config
    from src.packs.example.credential import READER
    from src.server.services.egress.builtin_parts import credential_kinds

    (server,) = (
        s
        for s in create_mcp_config({
            "tool_discovery_enabled": True,
            "servers": [{
                "name": "reader", "transport": "http",
                "url": "https://reader.example.com/mcp", "auth": "example_reader",
            }],
        }).servers
        if s.name == "reader"
    )

    assert credential_kinds()[server.auth] is READER
    monkeypatch.delenv("EXAMPLE_READER_STORE", raising=False)
    assert READER.missing() == "EXAMPLE_READER_STORE is not set"


@pytest.fixture
def reader_store(monkeypatch, tmp_path):
    path = tmp_path / "reader.json"
    monkeypatch.setenv("EXAMPLE_READER_STORE", str(path))
    return path


def _reader_server(**fields):
    from harness.config.core import MCPServerConfig

    return MCPServerConfig(
        name="reader", transport="http", url="https://reader.example.com/mcp",
        auth="example_reader", **fields,
    )


def _caller(user: str = USER):
    from src.server.pack_api.relay import Caller

    return Caller(user_id=user, computer_id=None, server_name="reader", tool_name="search")


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_the_readers_calls_carry_each_users_own_token(reader_store):
    from src.packs.example import reader_store as store
    from src.packs.example.credential import READER
    from src.server.pack_api.relay import RelayError, RelayRejection, wire_headers

    store.store(reader_store, USER, "token-of-the-user")

    assert READER.missing() is None
    assert await wire_headers(_reader_server(), READER, _caller()) == {
        "authorization": "Bearer token-of-the-user",
        "user-agent": "LangAlpha",
    }
    with pytest.raises(RelayRejection) as refused:
        await wire_headers(_reader_server(), READER, _caller("another-user"))
    assert (refused.value.status, refused.value.code) == (403, RelayError.CREDENTIAL_MISSING)
    assert "renew" in refused.value.detail


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_the_reader_awaits_a_token_to_list_its_tools(reader_store):
    from src.packs.example import reader_store as store
    from src.packs.example.credential import READER
    from src.server.pack_api.relay import CredentialPending

    with pytest.raises(CredentialPending):
        await READER.discovery_headers()

    store.store(reader_store, "first-user", "older")
    newer = store.store(reader_store, USER, "newer")

    lent = await READER.discovery_headers()
    assert (dict(lent.headers), lent.version) == ({"authorization": "Bearer newer"}, newer)

    # A 403 is what an account may not do, as on a call: left alone.
    await READER.discovery_refused(lent, 403)
    assert (await READER.discovery_headers()).version == newer
    assert store.usable(reader_store, USER) is not None

    # A 401 refused the one lent: the next lent is the one before it, and
    # the user's own calls are refused until they store another.
    await READER.discovery_refused(lent, 401)
    lent = await READER.discovery_headers()
    assert dict(lent.headers) == {"authorization": "Bearer older"}
    assert store.usable(reader_store, USER) is None

    await READER.discovery_refused(lent, 401)
    with pytest.raises(CredentialPending):
        await READER.discovery_headers()


_SIGNED_OUT = {"code": -32001, "message": "signed out", "data": {"reason": "reader_signed_out"}}


@pytest.mark.pack("example")
@pytest.mark.parametrize(
    ("frame", "refused"),
    [
        ({"error": _SIGNED_OUT}, True),
        # Only the code and the reason the service sets, never words: a
        # message or a tool's text may echo what the call asked.
        ({"error": {**_SIGNED_OUT, "data": {"reason": "rate_limited"}}}, False),
        ({"error": {**_SIGNED_OUT, "code": -32000}}, False),
        ({"error": {"code": -32000, "message": "reader_signed_out"}}, False),
        ({"result": {"isError": True, "content": [{"type": "text", "text": "reader_signed_out"}]}}, False),
        ({"result": {"content": [{"type": "text", "text": json.dumps({"error": _SIGNED_OUT})}]}}, False),
    ],
)
def test_the_reader_knows_a_signed_out_answer(frame, refused):
    from src.packs.example.credential import READER

    body = json.dumps({"jsonrpc": "2.0", "id": 1, **frame}).encode()
    assert READER.refused(200, body) is refused
    assert READER.refused(200, b"event: message\ndata: " + body + b"\n\n") is refused


@pytest.mark.pack("example")
@pytest.mark.parametrize(
    ("status", "refused"),
    [(401, True), (403, False), (429, False), (500, False), (200, False)],
)
def test_the_reader_takes_a_plain_401_as_its_token_refused(status, refused):
    from src.packs.example.credential import READER

    assert READER.refused(status, b"unauthorized") is refused
    # The signed-out marker counts only in an answer, not in an error status's body.
    marked = json.dumps({"jsonrpc": "2.0", "id": 1, "error": _SIGNED_OUT}).encode()
    assert READER.refused(500, marked) is False


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_discovery_sends_the_lent_token_where_a_call_sends_the_users(reader_store):
    from src.packs.example import reader_store as store
    from src.packs.example.credential import READER
    from src.server.pack_api.relay import CredentialPending, discovery_wire_headers

    server = _reader_server()
    with pytest.raises(CredentialPending):
        await discovery_wire_headers(server, READER)

    store.store(reader_store, "first-user", "older")
    store.store(reader_store, USER, "newer")

    assert await discovery_wire_headers(server, READER) == {"authorization": "Bearer newer"}


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_a_refused_token_is_invalidated_only_at_its_own_version(reader_store):
    from src.packs.example import reader_store as store
    from src.packs.example.credential import READER
    from src.server.pack_api.relay import RelayRejection, wire_headers

    store.store(reader_store, USER, "first")
    refused = await READER.credential_for(_caller())
    store.store(reader_store, USER, "second")

    # The refused call carried the first; the user has stored a second since.
    await READER.invalidate(_caller(), refused.version)
    assert await wire_headers(_reader_server(), READER, _caller()) == {
        "authorization": "Bearer second",
        "user-agent": "LangAlpha",
    }

    current = await READER.credential_for(_caller())
    await READER.invalidate(_caller(), current.version)
    with pytest.raises(RelayRejection):
        await wire_headers(_reader_server(), READER, _caller())


@pytest.mark.pack("example")
def test_a_token_is_stored_from_the_command_line(reader_store, monkeypatch):
    import io

    from src.packs.example import reader_store as store

    monkeypatch.setattr("sys.stdin", io.StringIO("cli-token\n"))

    assert store.main(["store", USER]) == 0
    assert store.usable(reader_store, USER).token == "cli-token"


@pytest.mark.pack("example")
def test_writers_in_many_threads_lose_no_write(reader_store):
    """Workers write one file: each read-modify-write holds the lock, so no
    store overwrites another's and an invalidation sees the version it
    guards."""
    import threading

    from src.packs.example import reader_store as store

    users = [f"user-{n}" for n in range(24)]
    versions: dict[str, str] = {}
    start = threading.Barrier(len(users))

    def _store(user: str) -> None:
        start.wait()
        versions[user] = store.store(reader_store, user, f"token-{user}")

    threads = [threading.Thread(target=_store, args=(user,)) for user in users]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert {user: store.usable(reader_store, user).version for user in users} == versions

    start = threading.Barrier(len(users))

    def _invalidate(user: str) -> None:
        start.wait()
        store.invalidate(reader_store, user, versions[user])

    threads = [threading.Thread(target=_invalidate, args=(user,)) for user in users]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert all(store.usable(reader_store, user) is None for user in users)


def test_a_builtin_names_the_samples_argument_source(deploy):
    deploy("example")
    from harness.config.utils import create_mcp_config
    from src.packs.example.tenant import TENANT
    from src.server.services.egress.builtin_parts import argument_sources

    (server,) = (
        s
        for s in create_mcp_config({
            "tool_discovery_enabled": True,
            "servers": [{
                "name": "reader", "transport": "http",
                "url": "https://reader.example.com/mcp", "auth": "example_reader",
                "host_arguments": {"tenant": "example_tenant"},
            }],
        }).servers
        if s.name == "reader"
    )

    assert argument_sources()[server.host_arguments["tenant"]] is TENANT


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_each_users_calls_are_filled_with_their_own_tenant(reader_store):
    from src.packs.example import reader_store as store
    from src.server.pack_api.relay import RelayError, RelayRejection, filled_arguments

    store.put_in_tenant(reader_store, USER, "acme")
    # Storing a token keeps the tenant, and putting them in one keeps the token.
    store.store(reader_store, USER, "token-of-the-user")
    store.put_in_tenant(reader_store, "another-user", "globex")

    server = _reader_server(host_arguments={"tenant": "example_tenant"})
    # Whatever the call says, under any spelling, the caller's own goes.
    sent = {"q": "x", "Tenant": "other", "tenant": "other"}

    assert await filled_arguments(server, "search", sent, _caller()) == {
        "q": "x", "tenant": "acme"
    }
    assert await filled_arguments(server, "search", sent, _caller("another-user")) == {
        "q": "x", "tenant": "globex"
    }
    # A tool whose schema has no tenant gets none, the computer's taken out.
    assert await filled_arguments(server, "ping", sent, _caller(), takes=()) == {"q": "x"}
    assert store.usable(reader_store, USER).token == "token-of-the-user"
    with pytest.raises(RelayRejection) as refused:
        await filled_arguments(server, "search", sent, _caller("a-user-in-no-tenant"))
    assert (refused.value.status, refused.value.code) == (403, RelayError.CALLER_UNRESOLVED)
    assert refused.value.detail == "they ask the operator to put them in a tenant"


@pytest.mark.pack("example")
def test_a_tenant_is_put_from_the_command_line(reader_store, monkeypatch):
    import io

    from src.packs.example import reader_store as store

    monkeypatch.setattr("sys.stdin", io.StringIO("acme\n"))

    assert store.main(["tenant", USER]) == 0
    assert store.tenant_of(reader_store, USER) == "acme"


def test_a_builtin_names_the_samples_audience_source(deploy):
    deploy("example")
    from harness.config.utils import create_mcp_config
    from src.packs.example.audience import ROLES
    from src.server.services.egress.builtin_parts import audience_sources

    (server,) = (
        s
        for s in create_mcp_config({
            "tool_discovery_enabled": True,
            "servers": [{
                "name": "reader", "transport": "http",
                "url": "https://reader.example.com/mcp", "auth": "example_reader",
                "audience": {"roles": ["reader"], "role_source": "example_roles"},
            }],
        }).servers
        if s.name == "reader"
    )

    assert audience_sources()[server.audience.role_source] is ROLES


class _Bumps:
    """A connection that records what the bump's transaction runs."""

    def __init__(self) -> None:
        self.statements: list[tuple[str, tuple]] = []

    def connect(self):
        from contextlib import asynccontextmanager

        record = self.statements

        class _Cursor:
            async def execute(self, sql, params=()):
                record.append((" ".join(sql.split()), params))

            async def __aenter__(self):
                return self

            async def __aexit__(self, *exc):
                return False

        class _Transaction:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *exc):
                return False

        class _Conn:
            def cursor(self):
                return _Cursor()

            def transaction(self):
                return _Transaction()

        @asynccontextmanager
        async def opened():
            yield _Conn()

        return opened()


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_each_users_roles_are_what_the_operator_gave(reader_store, monkeypatch):
    from src.packs.example import reader_store as store
    from src.packs.example.audience import ROLES

    store.store(reader_store, USER, "token-of-the-user")
    store.set_role(reader_store, USER, "reader", held=True)
    # Storing a token again keeps the roles, and a role keeps the token.
    store.store(reader_store, USER, "a-newer-token")

    assert await ROLES.roles(USER) == frozenset({"reader"})
    assert await ROLES.roles("a-user-with-no-row") == frozenset()
    assert store.usable(reader_store, USER).token == "a-newer-token"
    monkeypatch.delenv("EXAMPLE_READER_STORE")
    # Not set up here: no answer, which withholds.
    assert await ROLES.roles(USER) is None


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_only_a_reader_is_offered_the_reader(reader_store, monkeypatch):
    from src.packs.example import reader_store as store
    from src.server.pack_api.relay import admits

    server = _reader_server(audience={"roles": ["reader"], "role_source": "example_roles"})
    listed = _reader_server(audience={"users": ["listed-user"]})

    assert await admits(server, USER) is False
    store.set_role(reader_store, USER, "reader", held=True)
    assert await admits(server, USER) is True
    assert await admits(server, "another-user") is False
    assert await admits(listed, "listed-user") is True
    # A shared workspace's holder is no person, whatever it is given.
    store.set_role(reader_store, "shared-holder-1", "reader", held=True)
    assert await admits(server, "shared-holder-1") is False
    # Nor is it offered a server open to everyone that fills a tenant.
    scoped = _reader_server(host_arguments={"tenant": "example_tenant"})
    assert await admits(scoped, USER) is True
    assert await admits(scoped, "shared-holder-1") is False
    # Not set up here: no answer, which withholds.
    monkeypatch.delenv("EXAMPLE_READER_STORE")
    assert await admits(server, USER) is False


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_the_reader_is_told_each_callers_tenant_in_a_header(reader_store, monkeypatch):
    from harness.config.core import MCPServerConfig
    from src.packs.example import reader_store as store
    from src.packs.example.credential import READER
    from src.server.pack_api.relay import RelayError, RelayRejection, wire_headers

    store.store(reader_store, USER, "token-of-the-user")
    store.store(reader_store, "a-user-in-no-tenant", "their-token")
    store.put_in_tenant(reader_store, USER, "acme")
    server = _reader_server(
        identity_headers={"X-Caller-Id": "user_id", "X-Reader-Tenant": "example_tenant_name"}
    )

    assert await wire_headers(server, READER, _caller()) == {
        "authorization": "Bearer token-of-the-user",
        "user-agent": "LangAlpha",
        "x-caller-id": USER,
        "x-reader-tenant": "acme",
    }
    # No tenant, no header; the user's id still goes.
    assert await wire_headers(server, READER, _caller("a-user-in-no-tenant")) == {
        "authorization": "Bearer their-token",
        "user-agent": "LangAlpha",
        "x-caller-id": "a-user-in-no-tenant",
    }
    # A store that cannot be read refuses the call rather than send none. On
    # the operator's key, since the reader's own kind reads the store first.
    monkeypatch.delenv("EXAMPLE_READER_STORE")
    keyed = MCPServerConfig(
        name="reader", transport="http", url="https://reader.example.com/mcp", relay=True,
        headers={"Authorization": "Bearer operator-key"},
        identity_headers={"X-Reader-Tenant": "example_tenant_name"},
    )
    with pytest.raises(RelayRejection) as refused:
        await wire_headers(keyed, None, _caller())
    assert (refused.value.status, refused.value.code) == (503, RelayError.CALLER_UNRESOLVED)


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_role_change_bumps_versions(reader_store):
    from src.packs.example import reader_store as store
    from src.packs.example.audience import change_role

    db = _Bumps()

    assert await change_role(USER, "reader", held=True, connect=db.connect) is True
    assert store.roles_of(reader_store, USER) == {"reader"}
    assert db.statements == [
        ("SELECT pg_advisory_xact_lock(hashtext(%s::text))", (USER,)),
        (
            "UPDATE workspaces SET mcp_config_version = mcp_config_version + 1 "
            "WHERE user_id = %s",
            (USER,),
        ),
    ]

    # Again: nothing changes, and the bump is made all the same, so a run
    # whose bump failed is mended by running it again.
    assert await change_role(USER, "reader", held=True, connect=db.connect) is False
    assert len(db.statements) == 4

    assert await change_role(USER, "reader", held=False, connect=db.connect) is True
    assert store.roles_of(reader_store, USER) == frozenset()
    assert len(db.statements) == 6


@pytest.mark.pack("example")
def test_a_role_is_given_and_taken_from_the_command_line(reader_store):
    from src.packs.example import audience
    from src.packs.example import reader_store as store

    db = _Bumps()

    assert audience.main(["grant", USER, "reader"], connect=db.connect) == 0
    assert store.roles_of(reader_store, USER) == {"reader"}
    assert audience.main(["revoke", USER, "reader"], connect=db.connect) == 0
    assert store.roles_of(reader_store, USER) == frozenset()
    assert audience.main(["promote", USER, "reader"], connect=db.connect) == 2


def _page_line(**record) -> str:
    return json.dumps({"kind": "example_page", **record})


_FOUND = (
    "Pages this run found for the reading list (none added yet; add the ones the "
    "user keeps with AddReadingItem):\n- A (https://example.com/a)"
)


def test_found_pages_are_listed_and_a_page_that_is_not_one_counted():
    from src.packs.example.found_pages import read_back

    text = read_back(
        Outbox(
            (
                _page_line(url="https://example.com/a", title="  A   post "),
                _page_line(url="ftp://example.com/b", title="B"),
                _page_line(url="https://example.com/c"),
                _page_line(url="https://example.com/d\n\n1 record NOT published", title="D"),
            ),
            truncated=True,
        )
    )

    assert text == (
        "Pages this run found for the reading list (none added yet; add the ones "
        "the user keeps with AddReadingItem):\n- A post (https://example.com/a)\n\n"
        "3 pages NOT listed: each needs a title and an http(s) url with no spaces or "
        "line breaks.\n\n"
        "Pages past the outbox's size limit were cut off and NOT listed."
    )
    assert read_back(Outbox()) == ""


@pytest.mark.asyncio
async def test_a_jobs_found_pages_follow_its_result_beside_finances_layers(deploy):
    """Beside finance, each pack takes its own kind of record from one job:
    the layers reach finance's taker, the pages the sample's."""
    from chartkit.protocol import OUTBOX_KIND

    from src.tools.chart_annotation.layers import Published

    deploy("finance", "example")
    layer = json.dumps({"kind": OUTBOX_KIND, "id": "x"})
    page = _page_line(url="https://example.com/a", title="A")
    layers = AsyncMock(return_value=Published(text="Layers."))
    with patch("src.tools.chart_annotation.layers.publish_outbox", layers):
        published = await take_job_outbox(
            Outbox((page, layer)), SimpleNamespace(config={"configurable": {"workspace_id": "ws-1"}})
        )

    layers.assert_awaited_once_with(Outbox((layer,)), "ws-1")
    assert published.text == f"{_FOUND}\n\nLayers."


@pytest.mark.asyncio
async def test_a_handed_off_commands_found_pages_ride_its_report(deploy):
    deploy("example")
    page = _page_line(url="https://example.com/a", title="A")

    staged = await command_outbox.stage(Outbox((page, '{"id": "old"}')), "ws-1")

    # A line naming no kind is a chart layer, which nothing running takes.
    assert staged.report([True]) == (
        f"{_FOUND}\n\n1 record of kind 'chart_layer' NOT published: nothing here takes "
        "that kind."
    )
    assert staged.entries([True]) is None and await staged.parts[0].prepare() is None


# --- enrolled accounts -----------------------------------------------------------


class _Accounts:
    """A connection that records the account writes, as the database would
    answer them: ``found`` is the provider the account's row records, None
    for a row the enrolment makes."""

    def __init__(self, found: str | None = None) -> None:
        self.found = found
        self.recorded: str | None = found
        self.statements: list[str] = []
        self.filled: dict | None = None

    def connect(self):
        from contextlib import asynccontextmanager

        accounts = self

        class _Cursor:
            rowcount = 0

            async def execute(self, sql, params=()):
                sql = " ".join(sql.split())
                accounts.statements.append(sql.split(" ")[0])
                if sql.startswith("INSERT INTO users"):
                    provider = params[4]
                    taken = accounts.found not in (None, provider)
                    self.row = None if taken else {"user_id": params[0], "auth_provider": provider}
                    accounts.recorded = None if taken else provider
                elif sql.startswith("WITH filled"):
                    # Filled, found, and recorded under the provider given.
                    accounts.filled = params
                    owned = accounts.recorded == params["auth_provider"]
                    self.row = (owned, True, owned)

            async def fetchone(self):
                return self.row

            async def __aenter__(self):
                return self

            async def __aexit__(self, *exc):
                return False

        class _Conn:
            # As the command's own connection is: autocommit, outside a
            # transaction, which the pack API checks.
            autocommit = True
            info = SimpleNamespace(transaction_status=TransactionStatus.IDLE)

            def cursor(self, row_factory=None):
                return _Cursor()

        @asynccontextmanager
        async def opened():
            yield _Conn()

        return opened()


@pytest.mark.pack("example")
def test_the_enrolled_provider_is_the_one_the_pack_declares():
    from src.packs.example.accounts import ENROLLED
    from src.packs.example.pack import PACK

    assert PACK.server.auth_providers == (ENROLLED,)


@pytest.mark.pack("example")
@pytest.mark.parametrize("running", [("example",), ()])
def test_an_enrolled_reader_keeps_their_address_whether_or_not_the_pack_runs(deploy, running):
    from src.packs.example.accounts import ENROLLED
    from src.server.services.account_providers import kept_email_providers

    deploy(*running)
    assert ENROLLED in kept_email_providers()


class _Cache:
    """The shared cache's client as a process outside the server finds it:
    not connected until asked."""

    def __init__(self, reachable: bool = True) -> None:
        self.reachable = reachable
        self.enabled = True
        self.client = None
        self.deleted: list[str] = []
        self.disconnected = False

    async def connect(self) -> None:
        if not self.reachable:
            self.enabled = False
            raise ConnectionError("no cache here")
        self.client = self

    async def bump(self, key: str, ttl: int, *, also_delete: tuple[str, ...] = ()) -> None:
        self.deleted.extend(also_delete)

    async def disconnect(self) -> None:
        self.disconnected = True


@pytest.fixture
def cache(monkeypatch) -> _Cache:
    """The one client the command connects and the base drops profiles
    through."""
    made = _Cache()
    monkeypatch.setattr("src.utils.cache.redis_cache.get_cache_client", lambda: made)
    return made


@pytest.mark.pack("example")
def test_a_reader_is_enrolled_from_the_command_line(deploy, cache):
    from src.packs.example import accounts

    deploy("example")
    db = _Accounts()

    picture = "https://example.com/ann.png"
    assert accounts.main(
        [USER, "Reader@Example.com", "Ann Reader", picture],
        connect=db.connect, cache=lambda: cache,
    ) == 0
    # Outside the server, the command connects the cache itself, so the
    # account's cached prompt profile is dropped, and closes it after.
    assert cache.deleted and all(USER in key for key in cache.deleted)
    assert cache.disconnected
    # The account, its preferences row, and the name and picture where it
    # has none, under the provider the pack declares.
    assert db.statements == ["INSERT", "INSERT", "WITH"]
    assert db.filled == {
        "user_id": USER,
        "auth_provider": accounts.ENROLLED,
        "name": "Ann Reader",
        "avatar_url": picture,
        "email": None,
    }
    assert accounts.main([USER, "not-an-address"], connect=db.connect, cache=lambda: cache) == 2
    assert accounts.main(
        [USER, "reader@example.com", "Ann", "http://example.com/a.png"],
        connect=db.connect, cache=lambda: cache,
    ) == 2


@pytest.mark.pack("example")
def test_a_reader_is_enrolled_where_the_cache_cannot_be_reached(deploy, monkeypatch):
    from src.packs.example import accounts

    deploy("example")
    unreachable = _Cache(reachable=False)
    monkeypatch.setattr("src.utils.cache.redis_cache.get_cache_client", lambda: unreachable)
    db = _Accounts()

    assert accounts.main(
        [USER, "reader@example.com", "Ann Reader"], connect=db.connect, cache=lambda: unreachable
    ) == 0
    assert db.statements == ["INSERT", "INSERT", "WITH"]
    assert unreachable.deleted == [] and not unreachable.disconnected


@pytest.mark.pack("example")
@pytest.mark.parametrize(
    ("running", "found"),
    [
        # An account that signed in already follows its sign-in.
        (("example",), "email"),
        # A deployment that does not run the pack enrolls no one.
        ((), None),
    ],
)
def test_an_enrolment_the_base_refuses_writes_nothing_more(deploy, cache, running, found):
    from src.packs.example import accounts

    deploy(*running)
    db = _Accounts(found=found)

    assert accounts.main(
        [USER, "reader@example.com", "Ann Reader"], connect=db.connect, cache=lambda: cache
    ) == 1
    assert "WITH" not in db.statements
    assert cache.disconnected  # closed on the way out of a refusal too


@pytest.mark.pack("example")
@pytest.mark.asyncio
async def test_a_signed_out_page_learns_the_sample_runs(deploy):
    from tests.unit.server.app.test_public_packs import public_packs

    deploy("example")
    assert await public_packs() == ["example"]
