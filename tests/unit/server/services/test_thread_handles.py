"""Thread handles: the words, the draw, the title-state rule, issuing at
creation and the resolver."""

from __future__ import annotations


from unittest.mock import AsyncMock, patch

import pytest

from src.server.services import thread_handles as th

_ID = "0f8fad5b-d9cb-469f-a165-70867728950e"
_WS = "7c9e6679-7425-40de-944b-e07fc1f90ae7"


@pytest.mark.parametrize(
    "raw, words",
    [
        ("nvda-margins", "nvda-margins"),
        ("NVDA Gross Margins", "nvda-gross-margins"),
        ("q3-2026-earnings", "q3-earnings"),
        ("one two three four", "one-two-three"),
        ("semiconductor-supply-chain", "semiconductor-supply"),
        ("a" * 30, "a" * 24),
        ("café", "cafe"),
        ("早盘简报", ""),
        ("2026", ""),
        ("thread", ""),
        (None, ""),
    ],
)
def test_clean_words(raw, words):
    assert th.clean_words(raw) == words


@pytest.mark.parametrize(
    "title, words",
    [
        ("What drives NVDA gross margins this year?", "drives-nvda-gross"),
        ("HBM pricing note for hbm.md", "hbm-pricing-note"),
        ("宁德时代毛利率", ""),
        ("", ""),
    ],
)
def test_slug_title(title, words):
    assert th.slug_title(title) == words


def test_number_grows_when_crowded():
    assert [len(th._number(n)) for n in (0, 5, 6, 9, 10)] == [4, 4, 5, 5, 6]


@pytest.mark.parametrize(
    "text, ok",
    [
        ("nvda-margins-4821", True),
        ("NVDA-Margins-4821", True),
        ("thread-48210", True),
        ("nvda-margins", False),
        ("nvda-482", False),
        (_ID, False),
        ("", False),
    ],
)
def test_is_handle(text, ok):
    assert th.is_handle(text) is ok


def test_unknown_names_the_fix():
    assert th.unknown("x-1234") == (
        'No thread has the handle "x-1234"; `la threads list` shows each thread\'s handle.'
    )


@pytest.fixture
def handled():
    with patch.object(th, "handles_on", return_value=True):
        yield


@pytest.mark.parametrize(
    "row, words",
    [
        ({"title": None}, None),
        ({"title": "  "}, None),
        # Still its first message: the title call has not named it.
        ({"title": "what about TSLA deliveries", "first_query": "what about TSLA deliveries"}, None),
        # A fork still showing the title it was made with.
        ({"title": "NVDA margins", "fork_title": "NVDA margins"}, None),
        ({"title": "TSLA deliveries", "first_query": "how did tesla do"}, "tsla-deliveries"),
        # Titled by its caller, no message yet.
        ({"title": "Morning brief"}, "morning-brief"),
        ({"title": "早盘简报", "first_query": "今天早盘"}, None),
    ],
)
def test_words_for_slugs_only_a_title_of_the_threads_own(row, words):
    assert th.words_for(row) == words


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "row, words",
    [
        ({"title": "TSLA deliveries", "first_query": "q"}, "tsla-deliveries"),
        ({"title": None}, None),
    ],
)
async def test_handle_now_draws_words_or_a_placeholder(handled, row, words):
    write = AsyncMock(return_value="drawn-1111")
    with patch.object(th.db, "current_handles", AsyncMock(return_value={})), patch.object(
        th.db, "unhandled", AsyncMock(return_value=[{"thread_id": _ID, **row}])
    ), patch.object(th.db, "write", write):
        assert await th.handle_now(_ID) == "drawn-1111"
    thread_id, wanted, draw = write.await_args.args
    assert (thread_id, wanted) == (_ID, words)
    assert draw("tsla-deliveries", 0).startswith("tsla-deliveries-")
    assert draw(None, 0).startswith("thread-")
    assert write.await_args.kwargs == {}


@pytest.mark.asyncio
async def test_handles_never_raises():
    with patch.object(th.db, "current_handles", AsyncMock(side_effect=RuntimeError("down"))):
        assert await th.handles([_ID]) == {}


@pytest.mark.asyncio
async def test_handle_now_off_reads_and_never_draws():
    with patch.object(th, "handles_on", return_value=False), patch.object(
        th.db, "current_handles", AsyncMock(return_value={})
    ) as current, patch.object(th.db, "unhandled", AsyncMock()) as unhandled:
        assert await th.handle_now(_ID, wait=5.0) is None
    current.assert_awaited_once()
    unhandled.assert_not_called()


@pytest.mark.asyncio
async def test_handle_now_waits_for_the_title_call_then_draws(handled):
    reads = AsyncMock(side_effect=[{}, {}, {_ID: "nvda-margins-4821"}])
    with patch.object(th.db, "current_handles", reads), patch.object(th, "_AWAIT_POLL_S", 0):
        assert await th.handle_now(_ID, wait=5.0) == "nvda-margins-4821"
    rows = [{"thread_id": _ID, "title": "q", "first_query": "q"}]
    with patch.object(th.db, "current_handles", AsyncMock(return_value={})), patch.object(
        th.db, "unhandled", AsyncMock(return_value=rows)
    ), patch.object(th.db, "write", AsyncMock(return_value="thread-4821")) as write:
        assert await th.handle_now(_ID) == "thread-4821"
    assert write.await_args.args[:2] == (_ID, None)


def _found(own=True, **kw):
    return {"thread_id": _ID, "workspace_id": _WS, "title": "T", "handle": "nvda-4821", "own": own, **kw}


@pytest.mark.asyncio
async def test_resolve_takes_the_callers_own_handle_first():
    reach = patch(
        "src.server.services.shared_workspaces.feed.reach_of",
        AsyncMock(return_value=type("R", (), {"workspace_ids": frozenset({_WS})})()),
    )
    with reach, patch.object(th.db, "visible", AsyncMock(return_value=[_found(), _found(False)])) as visible:
        found = await th.resolve("me", " NVDA-4821 ")
    assert found == th.HandledThread(_ID, _WS, "nvda-4821", "T")
    assert visible.await_args.kwargs == {
        "shared_workspace_ids": [_WS], "handle": "nvda-4821", "thread_id": None
    }


@pytest.mark.asyncio
async def test_resolve_refuses_an_ambiguous_or_unseen_handle():
    reach = patch("src.server.services.shared_workspaces.feed.reach_of", AsyncMock(return_value=None))
    with reach, patch.object(th.db, "visible", AsyncMock(return_value=[_found(False), _found(False)])):
        assert await th.resolve("me", "nvda-4821") is None
    with reach, patch.object(th.db, "visible", AsyncMock(return_value=[])):
        assert await th.resolve("me", "nvda-4821") is None
    with patch.object(th.db, "visible", AsyncMock()) as visible:
        assert await th.resolve("me", "not a handle") is None
    visible.assert_not_called()


@pytest.mark.asyncio
async def test_resolve_for_a_computer_looks_in_the_callers_own_workspaces_alone():
    with patch(
        "src.server.services.shared_workspaces.feed.reach_of", AsyncMock()
    ) as reach, patch.object(th.db, "visible", AsyncMock(return_value=[])) as visible:
        assert await th.resolve("me", _ID.upper(), shared=False) is None
    reach.assert_not_called()
    assert visible.await_args.kwargs == {"shared_workspace_ids": [], "handle": None, "thread_id": _ID}


@pytest.mark.asyncio
async def test_resolve_reads_stored_handles_whatever_the_switch():
    with patch.object(th, "handles_on", return_value=False), patch(
        "src.server.services.shared_workspaces.feed.reach_of", AsyncMock(return_value=None)
    ), patch.object(th.db, "visible", AsyncMock(return_value=[_found()])):
        assert (await th.resolve("me", "nvda-4821")).thread_id == _ID


@pytest.mark.parametrize(
    "q, start",
    [
        ("AMD-Rev", "amd-rev"),
        (" nvda-margins-4821 ", "nvda-margins-4821"),
        ("nv", None),
        ("nvda margins", None),
        ("-nvda", None),
        ("宁德", None),
    ],
)
def test_search_matches_handles_on_a_query_that_can_start_one(q, start):
    from src.server.services.search.query import _handle_start

    # Stored handles are searched whatever the switch says.
    with patch.object(th, "handles_on", return_value=False):
        assert _handle_start(q) == start


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "title, fork_title, words",
    [
        ("Morning brief 2026-12-13", None, "morning-brief"),
        ("Ada", None, "ada"),
        (None, None, None),
        # A fork takes a placeholder its first message's title call replaces.
        ("NVDA margins", "NVDA margins", None),
    ],
)
async def test_a_new_thread_no_title_call_names_gets_its_handle_where_it_is_made(
    handled, title, fork_title, words
):
    conn = object()
    write = AsyncMock(return_value="x-1234")
    with patch.object(th.db, "write", write):
        assert await th.issue_new(_ID, title, fork_title=fork_title, conn=conn) == "x-1234"
    assert write.await_args.args[:2] == (_ID, words)
    assert write.await_args.kwargs == {"conn": conn}


@pytest.mark.asyncio
async def test_issuing_at_creation_writes_nothing_when_off_and_never_raises():
    with patch.object(th, "handles_on", return_value=False), patch.object(th.db, "write", AsyncMock()) as write:
        assert await th.issue_new(_ID, "Ada") is None
    write.assert_not_called()
    with patch.object(th, "handles_on", return_value=True), patch.object(
        th.db, "write", AsyncMock(side_effect=RuntimeError("down"))
    ):
        assert await th.issue_new(_ID, "Ada") is None


class _Svc:
    def __init__(self, title: str, handle: str):
        self.title, self.handle = title, handle

    async def complete(self, *, response_schema, **_):
        return response_schema(title=self.title, handle=self.handle)


async def _titled(cas_row, *, title="NVDA margins", handle="nvda-margins"):
    from src.server.services import thread_title as tt

    publish = AsyncMock()
    with patch.object(tt, "handles_on", return_value=True), patch.object(
        tt, "update_thread_title_cas", AsyncMock(return_value=cas_row)
    ), patch.object(tt, "_handle_thread", AsyncMock(return_value="nvda-margins-4821")), patch.object(
        tt, "shared_org_of", AsyncMock(return_value=None)
    ), patch(
        "src.server.services.thread_feed.publish_thread_title", publish
    ), patch(
        "src.server.database.conversation.get_thread_by_id",
        AsyncMock(
            return_value={"workspace_id": _WS, "title": "Renamed", "updated_at": "t2", "created_at": "t0"}
        ),
    ):
        await tt.generate_thread_title(
            thread_id=_ID, user_id="u", first_query="q", expected_title="q",
            llm_service=_Svc(title, handle),
        )
    return [c.kwargs for c in publish.await_args_list]


@pytest.mark.asyncio
async def test_the_title_event_carries_the_handle():
    (event,) = await _titled({"workspace_id": _WS, "updated_at": "t1"})
    assert (event["title"], event["handle"]) == ("NVDA margins", "nvda-margins-4821")


@pytest.mark.asyncio
async def test_a_rename_that_won_still_announces_the_handle_with_the_title_as_it_stands():
    (event,) = await _titled(None)
    assert (event["title"], event["updated_at"], event["handle"]) == (
        "Renamed", "t2", "nvda-margins-4821"
    )


@pytest.mark.asyncio
async def test_the_title_calls_handle_is_bound_to_the_thread_it_was_started_for():
    from src.server.services import thread_title as tt

    write = AsyncMock(return_value="nvda-margins-4821")
    with patch.object(tt, "handles_on", return_value=True), patch.object(
        tt, "update_thread_title_cas", AsyncMock(return_value={"workspace_id": _WS, "updated_at": "t1"})
    ), patch.object(tt, "shared_org_of", AsyncMock(return_value=None)), patch(
        "src.server.services.thread_feed.publish_thread_title", AsyncMock()
    ), patch(
        "src.server.database.conversation.get_thread_by_id",
        AsyncMock(return_value={"workspace_id": _WS, "created_at": "t0"}),
    ), patch("src.server.services.thread_handles.write_words", write):
        await tt.generate_thread_title(
            thread_id=_ID, user_id="u", first_query="q", expected_title="q",
            llm_service=_Svc("NVDA margins", "nvda-margins"),
        )
    write.assert_awaited_once_with(_ID, "nvda-margins", born="t0")


@pytest.mark.asyncio
async def test_a_title_call_for_a_thread_already_gone_writes_no_handle():
    from src.server.services import thread_title as tt

    write = AsyncMock()
    with patch.object(tt, "handles_on", return_value=True), patch.object(
        tt, "update_thread_title_cas", AsyncMock(return_value=None)
    ), patch(
        "src.server.database.conversation.get_thread_by_id", AsyncMock(return_value=None)
    ), patch("src.server.services.thread_handles.write_words", write):
        await tt.generate_thread_title(
            thread_id=_ID, user_id="u", first_query="q", expected_title="q",
            llm_service=_Svc("NVDA margins", "nvda-margins"),
        )
    write.assert_not_called()


@pytest.mark.asyncio
async def test_reaching_reads_a_listings_handles_once_and_keeps_those_that_name_their_thread():
    """The rule is ``resolve``'s, for many at once: the caller's own holder
    wins, a lone other holder is the answer, and two others are neither."""
    own, lone, twice, other = (f"0000000{n}-0000-4000-8000-000000000000" for n in range(4))
    held = {
        "mine-1111": [{"thread_id": own, "own": True}, {"thread_id": other, "own": False}],
        "lone-2222": [{"thread_id": lone, "own": False}],
        "twice-3333": [{"thread_id": other, "own": False}, {"thread_id": twice, "own": False}],
    }
    reach = patch(
        "src.server.services.shared_workspaces.feed.reach_of",
        AsyncMock(return_value=type("R", (), {"workspace_ids": frozenset({_WS})})()),
    )
    with reach, patch.object(th.db, "holders", AsyncMock(return_value=held)) as holders:
        got = await th.reaching(
            "me",
            {
                own: "Mine-1111",
                # The owner's own thread holds this chat's handle too.
                other: "mine-1111",
                lone: "lone-2222",
                twice: "twice-3333",
                # A chat with no handle is listed under its id already.
                _ID: _ID,
            },
        )
    assert got == {own, lone}
    holders.assert_awaited_once_with(
        "me", shared_workspace_ids=[_WS], handles=["lone-2222", "mine-1111", "twice-3333"]
    )
    with patch.object(th.db, "holders", AsyncMock()) as holders:
        assert await th.reaching("me", {_ID: _ID}) == set()
    holders.assert_not_called()

