"""Regression coverage for the hand-off continuation ownership check.

The continuation branch (``thread_id`` provided) used to verify ownership by
reading ``thread.get("user_id")`` off ``get_thread_by_id``. But that helper
never selects ``user_id`` (and ``conversation_threads`` has no such column —
ownership lives on ``workspaces.user_id`` via the FK), so the value was always
``None`` and every continuation errored with "thread not found" before any
dispatch could happen.

The fix reads the owner through ``get_thread_auth_meta`` (which JOINs
``workspaces``). These tests pin that a legitimate owner reaches dispatch and
a non-owner is rejected.
"""

from __future__ import annotations

import contextlib
import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.server.contracts import handoff_keys as keys
from src.tools.secretary.chief_of_staff import delegate_to_analyst
from tests.unit.server.handlers.chat.redis_fakes import FakeCache as _FakeCache

USER_ID = "user-1"
ANALYST_THREAD_ID = "11111111-1111-1111-1111-111111111111"
WORKSPACE_ID = "22222222-2222-2222-2222-222222222222"


def _tool_call(args: dict, call_id: str = "call_test") -> dict:
    """Build a ToolCall-shaped dict so ``ainvoke`` injects ``tool_call_id``."""
    # ``state`` is what the graph injects; nothing here was approved in advance.
    return {"name": "delegate_to_analyst", "args": {**args, "state": {}}, "id": call_id, "type": "tool_call"}


def _config(user_id: str | None = USER_ID) -> dict:
    # Deliberately omit ``thread_id`` so the report_back Redis branch is a
    # no-op (the dispatching thread id is None) and we don't have to mock the cache.
    return {"configurable": {"user_id": user_id}}


def _payload(result) -> dict:
    """Decode the JSON body of the ToolMessage carried by the Command."""
    message = result.update["messages"][0]
    return json.loads(message.content)


class _FakeResp:
    def __init__(self, status: int = 200, body: dict | None = None) -> None:
        self.status = status
        self._body = body if body is not None else {"status": "dispatched"}

    async def __aenter__(self) -> "_FakeResp":
        return self

    async def __aexit__(self, *_exc) -> bool:
        return False

    async def json(self) -> dict:
        return self._body


class _FakeSession:
    def __init__(self, resp: _FakeResp) -> None:
        self._resp = resp

    async def __aenter__(self) -> "_FakeSession":
        return self

    async def __aexit__(self, *_exc) -> bool:
        return False

    def post(self, *_args, **_kwargs) -> _FakeResp:
        return self._resp


@pytest.mark.asyncio
async def test_continuation_owner_match_reaches_dispatch():
    """A thread the user owns proceeds past the ownership check to dispatch."""
    owner = AsyncMock(return_value={
        "user_id": USER_ID,
        "workspace_id": WORKSPACE_ID,
        "llm_model": "deepseek-flash",
        "reasoning_effort": "high",
    })

    with patch(
        "src.server.database.conversation.threads_read.get_thread_auth_meta", owner
    ), patch(
        "src.tools.secretary.dispatch.hitl_confirm", return_value=(True, {})
    ) as confirm, patch(
        "aiohttp.ClientSession", return_value=_FakeSession(_FakeResp())
    ):
        result = await delegate_to_analyst.ainvoke(
            _tool_call({"question": "follow up please", "target": ANALYST_THREAD_ID}),
            config=_config(),
        )

    payload = _payload(result)
    assert payload.get("success") is True, payload
    assert payload.get("status") == "dispatched", payload
    # Continuation preserves the existing thread and resolves its workspace.
    assert payload.get("thread_id") == ANALYST_THREAD_ID
    assert payload.get("workspace_id") == WORKSPACE_ID
    owner.assert_awaited_once_with(ANALYST_THREAD_ID)
    card = confirm.call_args.args[1]
    assert card["thread_settings"] == {"model": "deepseek-flash", "effort": "high"}
    assert card["model"] is None and card["effort"] is None


class _RecordingSession(_FakeSession):
    def __init__(self, resp: _FakeResp) -> None:
        super().__init__(resp)
        self.bodies: list[dict] = []

    def post(self, *_args, **kwargs) -> _FakeResp:
        self.bodies.append(kwargs.get("json"))
        return self._resp


@pytest.mark.asyncio
async def test_the_dispatched_thread_names_the_agent_that_sent_it():
    """History labels a handed-off thread by the agent that dispatched it."""
    session = _RecordingSession(_FakeResp())
    with patch(
        "src.server.database.conversation.threads_read.get_thread_auth_meta",
        AsyncMock(return_value={"user_id": USER_ID, "workspace_id": WORKSPACE_ID}),
    ), patch(
        "src.tools.secretary.dispatch.hitl_confirm", return_value=(True, {})
    ), patch("aiohttp.ClientSession", return_value=session):
        result = await delegate_to_analyst.ainvoke(
            _tool_call({"question": "follow up", "target": ANALYST_THREAD_ID}),
            config={"configurable": {"user_id": USER_ID, "thread_id": "dispatcher-1"}},
        )

    assert _payload(result).get("success") is True
    assert session.bodies[0]["origin"] == {
        "type": "agent",
        "id": "dispatcher-1",
        "agent": "chief_of_staff",
    }


async def _bodies_and_result(
    args: dict,
    resp: _FakeResp | None = None,
    thread_model: str | None = None,
):
    session = _RecordingSession(resp or _FakeResp())
    with patch(
        "src.server.database.conversation.threads_read.get_thread_auth_meta",
        AsyncMock(return_value={"user_id": USER_ID, "workspace_id": WORKSPACE_ID, "llm_model": thread_model}),
    ), patch(
        "src.tools.secretary.dispatch.hitl_confirm", return_value=(True, {})
    ), patch("aiohttp.ClientSession", return_value=session):
        result = await delegate_to_analyst.ainvoke(
            _tool_call({"question": "follow up", "target": ANALYST_THREAD_ID, **args}),
            config=_config(),
        )
    return session.bodies, _payload(result)


@pytest.mark.asyncio
async def test_a_named_model_goes_out_on_the_request_and_comes_back_in_the_result():
    bodies, payload = await _bodies_and_result({"model": "gpt-6.1-terra"})

    assert bodies[0]["llm_model"] == "gpt-6.1-terra"
    assert payload["success"] is True
    assert payload["model"] == "gpt-6.1-terra"


@pytest.mark.asyncio
async def test_no_model_named_leaves_the_thread_its_own():
    """An absent ``llm_model`` keeps the thread's model; a null would too,
    but naming nothing is the contract the endpoint reads."""
    bodies, payload = await _bodies_and_result({})

    assert "llm_model" not in bodies[0]
    assert "model" not in payload


@pytest.mark.asyncio
async def test_naming_the_model_the_thread_holds_still_sends_it():
    """Whether a running turn is on the named model is the server's call at
    the POST: the thread's model can change while the card waits, and an
    unnamed hand-off would then run the new one."""
    bodies, _ = await _bodies_and_result({"model": "gpt-6.1-terra"}, thread_model="gpt-6.1-terra")

    assert bodies[0]["llm_model"] == "gpt-6.1-terra"


@pytest.mark.asyncio
async def test_a_thread_waiting_for_its_computer_is_not_called_busy():
    detail = {"code": "computer_away", "message": "Its computer is offline."}
    _, refused = await _bodies_and_result({}, _FakeResp(status=409, body={"detail": detail}))
    assert "Its computer is offline." in refused["error"]


@pytest.mark.asyncio
async def test_a_busy_thread_refuses_a_named_model_with_its_own_reason():
    from src.tools.secretary.dispatch import _THREAD_BUSY, _THREAD_BUSY_MODEL

    _, named = await _bodies_and_result({"model": "gpt-6.1-terra"}, _FakeResp(status=409))
    _, unnamed = await _bodies_and_result({}, _FakeResp(status=409))

    assert named["error"] == _THREAD_BUSY_MODEL
    assert unnamed["error"] == _THREAD_BUSY


async def _continue_into(body: dict):
    """The ToolMessage a continuation gets when the endpoint answers ``body``."""
    with patch(
        "src.server.database.conversation.threads_read.get_thread_auth_meta",
        AsyncMock(return_value={"user_id": USER_ID, "workspace_id": WORKSPACE_ID}),
    ), patch(
        "src.tools.secretary.dispatch.hitl_confirm", return_value=(True, {})
    ), patch("aiohttp.ClientSession", return_value=_FakeSession(_FakeResp(body=body))):
        result = await delegate_to_analyst.ainvoke(
            _tool_call({"question": "follow up", "target": ANALYST_THREAD_ID}),
            config=_config(),
        )
    return result.update["messages"][0]


@pytest.mark.asyncio
async def test_a_steered_hand_off_carries_its_steer_only_in_the_artifact():
    """The view follows the steer to the run that takes it in; the model's
    result is the same with the steer as without it."""
    steered = {"status": "steered", "run_id": "run-live", "thread_id": ANALYST_THREAD_ID}

    with_steer = await _continue_into({**steered, "steer_id": "job-1"})
    without = await _continue_into(steered)

    assert with_steer.artifact == {"steer_id": "job-1"}
    assert with_steer.content == without.content
    assert "job-1" not in with_steer.content
    assert without.artifact is None
    assert json.loads(with_steer.content)["status"] == "steered"


@pytest.mark.asyncio
async def test_continuation_owner_mismatch_returns_thread_not_found():
    """A thread owned by someone else is rejected before dispatch."""
    owner = AsyncMock(return_value={"user_id": "someone-else", "workspace_id": WORKSPACE_ID})
    # If ownership were (wrongly) accepted, this would blow up — proving the
    # guard returned before any dispatch attempt.
    dispatch = MagicMock(side_effect=AssertionError("dispatch must not run"))

    with patch(
        "src.server.database.conversation.threads_read.get_thread_auth_meta", owner
    ), patch(
        "src.tools.secretary.dispatch.hitl_confirm", return_value=(True, {})
    ), patch(
        "aiohttp.ClientSession", dispatch
    ):
        result = await delegate_to_analyst.ainvoke(
            _tool_call({"question": "follow up please", "target": ANALYST_THREAD_ID}),
            config=_config(),
        )

    payload = _payload(result)
    assert payload.get("success") is False, payload
    assert "thread not found" in payload.get("error", ""), payload
    dispatch.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("meta", "error"),
    [
        # Gone, or deleted since its handle resolved: no row to read.
        (None, "thread not found or not owned by user"),
        (
            {
                "user_id": USER_ID, "workspace_id": WORKSPACE_ID,
                "bot_id": "b-1", "bot_role": "conversation",
            },
            "That thread is a bot's own conversation",
        ),
    ],
)
async def test_continuation_refuses_a_missing_thread_and_a_bots_own(meta, error):
    dispatch = MagicMock(side_effect=AssertionError("dispatch must not run"))
    with patch(
        "src.server.database.conversation.threads_read.get_thread_auth_meta",
        AsyncMock(return_value=meta),
    ), patch("aiohttp.ClientSession", dispatch):
        result = await delegate_to_analyst.ainvoke(
            _tool_call({"question": "follow up please", "target": ANALYST_THREAD_ID}),
            config=_config(),
        )

    assert _payload(result)["error"].startswith(error)


@pytest.mark.asyncio
async def test_continuation_normalizes_noncanonical_thread_id():
    """A non-canonical id (urn:uuid:) is normalized once, so the owner check
    and every bind after it take the canonical form."""
    raw = f"urn:uuid:{ANALYST_THREAD_ID}"
    owner = AsyncMock(return_value={"user_id": USER_ID, "workspace_id": WORKSPACE_ID})

    with patch(
        "src.server.database.conversation.threads_read.get_thread_auth_meta", owner
    ), patch(
        "src.tools.secretary.dispatch.hitl_confirm", return_value=(True, {})
    ), patch(
        "aiohttp.ClientSession", return_value=_FakeSession(_FakeResp())
    ):
        result = await delegate_to_analyst.ainvoke(
            _tool_call({"question": "follow up please", "target": raw}),
            config=_config(),
        )

    payload = _payload(result)
    assert payload.get("success") is True, payload
    # The one lookup receives the canonical form, not the urn:uuid: input.
    owner.assert_awaited_once_with(ANALYST_THREAD_ID)


def _f1_origin() -> dict:
    return {
        "origin": "home",
        "home_thread_id": "cos-F1",
        "home_workspace_id": "ws-F1",
        keys.ANALYST_THREAD_FIELD: ANALYST_THREAD_ID,
        keys.EARLIER_ANALYST_THREAD_FIELD: ANALYST_THREAD_ID,
        keys.ANALYST_WORKSPACE_FIELD: WORKSPACE_ID,
        keys.EARLIER_ANALYST_WORKSPACE_FIELD: WORKSPACE_ID,
        "report_back": True,
        "user_id": USER_ID,
    }


@contextlib.contextmanager
def _dispatch_env(store: dict, *, resp: _FakeResp | None = None):
    """Patch the continuation dispatch's collaborators; yields the fake cache."""
    cache = _FakeCache()
    cache.kv.update(store)
    with patch(
        "src.server.database.conversation.threads_read.get_thread_auth_meta",
        AsyncMock(return_value={
            "user_id": USER_ID,
            "conversation_thread_id": ANALYST_THREAD_ID,
            "workspace_id": WORKSPACE_ID,
        }),
    ), patch(
        "src.tools.secretary.dispatch.hitl_confirm", return_value=(True, {})
    ), patch(
        "src.utils.cache.redis_cache.get_cache_client",
        return_value=cache,
    ), patch(
        "aiohttp.ClientSession", return_value=_FakeSession(resp or _FakeResp())
    ):
        yield cache


async def _dispatch_from(dispatcher: str) -> dict:
    result = await delegate_to_analyst.ainvoke(
        _tool_call({"question": "follow up", "target": ANALYST_THREAD_ID}),
        config={"configurable": {
            "user_id": USER_ID,
            "thread_id": dispatcher,
            "workspace_id": f"ws-{dispatcher}",
        }},
    )
    return _payload(result)


@pytest.mark.asyncio
async def test_cross_dispatcher_reuse_does_not_strand_other_dispatchers_origin():
    """A second thread's failed dispatch must not clobber/delete F1's origin."""
    store = {keys.origin_key(ANALYST_THREAD_ID): _f1_origin()}

    with _dispatch_env(store, resp=_FakeResp(status=500)) as cache:
        payload = await _dispatch_from("cos-F2")

    assert payload.get("success") is False, payload  # dispatch failed -> rollback
    # F1's origin survives untouched: not overwritten to F2, not deleted.
    assert cache.kv.get(keys.origin_key(ANALYST_THREAD_ID)) == _f1_origin()


@pytest.mark.asyncio
async def test_cross_dispatcher_reuse_proceeds_unwired_touching_nothing():
    """A cross-thread reuse can't be wired: the atomic reserve detects the
    other thread's origin BEFORE adding anything, so there is no reservation
    to leak, the dispatch still runs, and F1's origin is untouched."""
    store = {keys.origin_key(ANALYST_THREAD_ID): _f1_origin()}

    with _dispatch_env(store) as cache:
        payload = await _dispatch_from("cos-F2")

    assert payload.get("success") is True, payload  # dispatch still succeeds
    # Unwired (another thread owns the origin): must not promise a report-back.
    assert payload.get("report_back") is False, payload
    assert cache.kv.get(keys.origin_key(ANALYST_THREAD_ID)) == _f1_origin()
    assert ANALYST_THREAD_ID not in cache.client.sets.get("handoff_watch:cos-F2", set())
    assert ANALYST_THREAD_ID not in cache.client.sets.get(
        f"handoff_user_pending:{USER_ID}", set()
    )


@pytest.mark.asyncio
async def test_same_dispatcher_reuse_keeps_origin_ownership():
    """A same-thread continuation refreshes its origin with a NEW generation."""
    same = _f1_origin()
    same["home_thread_id"] = "cos-F2"  # owned by the dispatching thread
    store = {keys.origin_key(ANALYST_THREAD_ID): dict(same)}

    with _dispatch_env(store) as cache:
        payload = await _dispatch_from("cos-F2")

    assert payload.get("success") is True, payload
    refreshed = cache.kv.get(keys.origin_key(ANALYST_THREAD_ID))
    assert refreshed["home_thread_id"] == "cos-F2"
    assert refreshed.get("dispatch_gen")  # committed refresh keeps the new gen
    # Same thread owns the wired origin + watch member, so report-back is real.
    assert payload.get("report_back") is True, payload
    assert store[keys.origin_key(ANALYST_THREAD_ID)]["home_thread_id"] == "cos-F2"


@pytest.mark.asyncio
async def test_unwired_reserve_reports_back_false_but_still_dispatches():
    """A fail-open reserve (Redis off by config) still dispatches but must not
    promise a report-back the completion gate would silently drop."""
    with _dispatch_env({}) as cache:
        cache.enabled = False
        cache.client = None
        payload = await _dispatch_from("cos-F1")

    assert payload.get("success") is True, payload
    assert payload.get("status") == "dispatched", payload
    assert payload.get("report_back") is False, payload


@pytest.mark.asyncio
async def test_continuation_non_uuid_thread_id_short_circuits():
    """A non-UUID id (e.g. an agent file/dir name) is rejected before any DB
    lookup."""
    owner = AsyncMock(return_value={"user_id": USER_ID})

    with patch(
        "src.server.database.conversation.threads_read.get_thread_auth_meta", owner
    ), patch(
        "src.tools.secretary.dispatch.hitl_confirm", return_value=(True, {})
    ):
        result = await delegate_to_analyst.ainvoke(
            _tool_call({"question": "follow up please", "target": "results"}),
            config=_config(),
        )

    payload = _payload(result)
    assert payload.get("success") is False, payload
    assert payload.get("error", "").startswith('No thread has the handle "results"'), payload
    owner.assert_not_awaited()


# ---------------------------------------------------------------------------
# A configured INTERNAL_SERVICE_TOKEN is the normal production state and, with
# auth enabled, a precondition for dispatch (the preflight guard aborts without
# it). These tests exercise the dispatch path itself, not the guard, so give
# the whole module a token regardless of the ambient environment. The guard
# test module asserts the unset behaviour separately.
# ---------------------------------------------------------------------------
@pytest.fixture(autouse=True)
def _internal_service_token(monkeypatch):
    monkeypatch.setenv("INTERNAL_SERVICE_TOKEN", "test-internal-service-token")


@pytest.mark.asyncio
async def test_a_started_hand_off_names_what_its_turn_runs_on_only_in_the_artifact():
    """The model and level the analyst's turn resolved to, as a subagent
    run's card names them; the model's result is the same without it. A
    reply that started no turn of its own names none."""
    runs_on = {"id": "gpt-6.1-terra", "provider": "openai", "effort": "high"}
    started = {
        "status": "dispatched", "run_id": "run-new", "thread_id": ANALYST_THREAD_ID,
        "llm_model": "gpt-6.1-terra", "reasoning_effort": "high",
    }

    named = await _continue_into({**started, "runs_on": runs_on})
    unnamed = await _continue_into(started)
    adopted = await _continue_into({"status": "dispatched", "run_id": "run-new", "runs_on": runs_on})

    assert named.artifact == {"runs_on": runs_on}
    assert named.content == unnamed.content
    assert unnamed.artifact is None and adopted.artifact is None


@pytest.mark.asyncio
async def test_a_handle_continues_its_thread_and_the_result_carries_it():
    from src.server.services.thread_handles import HandledThread

    found = HandledThread(ANALYST_THREAD_ID, WORKSPACE_ID, "nvda-margins-4821", "T")
    with patch(
        "src.server.services.thread_handles.resolve", AsyncMock(return_value=found)
    ) as resolve, patch(
        "src.server.services.thread_handles.handle_now",
        AsyncMock(return_value="nvda-margins-4821"),
    ) as handle_now:
        bodies, payload = await _bodies_and_result({"target": "NVDA-Margins-4821"})

    resolve.assert_awaited_once_with(USER_ID, "NVDA-Margins-4821")
    assert payload["thread_id"] == ANALYST_THREAD_ID
    assert payload["handle"] == "nvda-margins-4821"
    assert "handle_note" not in payload
    # A continuation's thread has its handle: nothing to wait for.
    handle_now.assert_awaited_once_with(ANALYST_THREAD_ID, wait=0.0)
    assert len(bodies) == 1


@pytest.mark.asyncio
async def test_a_placeholder_handle_says_it_will_change():
    """The words replace a placeholder later, and a report-back then shows
    the thread by them: the result says so, and that the id is what stays."""
    from src.tools.secretary.dispatch import PLACEHOLDER_NOTE

    with patch(
        "src.server.services.thread_handles.handle_now", AsyncMock(return_value="thread-4821")
    ):
        _, payload = await _bodies_and_result({"target": ANALYST_THREAD_ID})

    assert payload["handle"] == "thread-4821"
    assert payload["handle_note"] == PLACEHOLDER_NOTE
    assert "thread_id stays the same" in PLACEHOLDER_NOTE


@pytest.mark.asyncio
async def test_a_handle_that_names_nothing_is_refused_with_the_fix():
    with patch("src.server.services.thread_handles.resolve", AsyncMock(return_value=None)):
        result = await delegate_to_analyst.ainvoke(
            _tool_call({"question": "follow up", "target": "ghost-thread-9999"}),
            config=_config(),
        )

    assert _payload(result)["error"] == (
        'No thread has the handle "ghost-thread-9999"; `la threads list` shows each thread\'s handle.'
    )


@pytest.mark.asyncio
async def test_a_handle_to_a_thread_not_the_users_reads_as_one_that_names_nothing():
    """A handle resolves across the shared workspaces the user reaches; one
    on another member's thread gives away nothing an unknown one does not."""
    from src.server.services.thread_handles import HandledThread

    found = HandledThread(ANALYST_THREAD_ID, WORKSPACE_ID, "ghost-thread-9999", "T")
    with patch(
        "src.server.services.thread_handles.resolve", AsyncMock(return_value=found)
    ), patch(
        "src.server.database.conversation.threads_read.get_thread_auth_meta",
        AsyncMock(return_value={"user_id": "someone-else", "workspace_id": WORKSPACE_ID}),
    ):
        result = await delegate_to_analyst.ainvoke(
            _tool_call({"question": "follow up", "target": "ghost-thread-9999"}),
            config=_config(),
        )

    assert _payload(result)["error"] == (
        'No thread has the handle "ghost-thread-9999"; `la threads list` shows each thread\'s handle.'
    )
