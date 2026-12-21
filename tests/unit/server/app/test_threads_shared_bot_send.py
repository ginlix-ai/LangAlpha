"""A send into a workspace bot's conversation (``_handle_send_message``).

What the app relies on: whoever ``thread_access`` lets in (a private chat's
person) sends there as into a shared thread, the
turn running in the bot's holder's workspace as theirs (sent, recorded and
billed as them), on the model and tuning the bot's editors set rather than
any the send names; a caller whose account cannot run that model gets their
own default for the turn; a person's own bot and a plain thread keep what the
send names; the stream is watched, so it ends once its sender loses the
thread; anyone else is answered as no thread at all.
"""

import asyncio
from contextlib import contextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException
from httpx import ASGITransport, AsyncClient

from src.server.services.agent_profiles import NO_BOT
from tests.unit.server.app.test_threads_authz import _app_for, _empty_async_gen, _make_config
from tests.unit.server.thread_rows import thread_row

THREADS_MOD = "src.server.app.threads.messaging"
CALLER = "usr-caller-001"
HOLDER = "shared-5f19e0c2-1b5c-4c7d-9a0b-9e3f2a1d8cc6"
BOT = "b0b00000-0000-4000-8000-0000000000b0"
THREAD = "55555555-5555-4555-8555-555555555555"
WS = "77777777-7777-4777-8777-777777777777"
META = thread_row(
    user_id=HOLDER, workspace_id=WS, llm_model="editors-model",
    bot_id=BOT, bot_role="conversation", bot_member_id=CALLER,
)
# Where it answers a group chat: only the chat's own calls run there.
GROUP = {**META, "bot_member_id": None, "bot_chat_id": "99999999-9999-4999-8999-999999999999"}
# A person's own bot lives in their own workspace, not a holder's.
OWN_BOT = {**META, "user_id": CALLER, "bot_member_id": None}
PLAIN = thread_row(user_id=CALLER, workspace_id=WS, llm_model="editors-model")
NOT_ON_PLAN = HTTPException(status_code=400, detail={"type": "model_not_on_plan"})


@contextmanager
def _conversation(reached, meta=META, *, resolve=None):
    from src.server import runtime

    wm = MagicMock()
    wm.has_ready_session.return_value = True
    workflow = MagicMock(return_value=_empty_async_gen())
    resolve = resolve or AsyncMock(return_value=_make_config())
    with (
        patch(f"{THREADS_MOD}.get_thread_auth_meta", AsyncMock(return_value=meta)),
        patch(f"{THREADS_MOD}.thread_access", reached),
        patch(f"{THREADS_MOD}.refuse_others_turns", AsyncMock()),
        patch(
            "src.server.handlers.checkpoint_handler.first_turn_replaced",
            AsyncMock(return_value=False),
        ),
        patch(
            "src.server.database.workspace.get_workspace",
            AsyncMock(return_value={
                "workspace_id": WS, "user_id": meta["user_id"], "status": "running",
            }),
        ),
        # The workspace guard is the member rule's own tests'.
        patch("src.server.services.turn_runtime.workspace_access", AsyncMock()),
        patch(
            "src.server.services.shared_workspaces.turn.db.shared_of_holder",
            AsyncMock(return_value=None),
        ),
        patch("src.server.services.agent_profiles.TurnBot.read", AsyncMock(return_value=NO_BOT)),
        patch.object(runtime, "agent_config", MagicMock()),
        patch("src.server.services.llm.config.resolve_llm_config", resolve),
        patch(
            "src.server.services.llm.thread_model.turn_model",
            AsyncMock(side_effect=lambda *a, named, held, **k: named or held),
        ) as model,
        patch("src.server.dependencies.usage_limits.enforce_credit_limit", AsyncMock()) as gate,
        patch(
            "src.server.services.workspace_manager.WorkspaceManager.get_instance",
            return_value=wm,
        ),
        patch("src.server.handlers.chat.astream_agent_workflow", workflow),
        patch(f"{THREADS_MOD}.observe_chat_stream", side_effect=lambda gen, **_: gen),
        patch("src.server.dependencies.usage_limits.release_burst_slot", AsyncMock()),
        patch(f"{THREADS_MOD}._assert_stream_transport_ready", AsyncMock()),
    ):
        yield workflow, gate, model, resolve


async def _send(**options):
    body = {
        "workspace_id": WS,
        "messages": [{"role": "user", "content": "What moved semis today?"}],
        **options,
    }
    async with AsyncClient(transport=ASGITransport(app=_app_for(CALLER)), base_url="http://test") as c:
        return await c.post(f"/api/v1/threads/{THREAD}/messages", json=body)


def _reached():
    from src.server.services.shared_workspaces.access import Access

    return AsyncMock(return_value=Access(HOLDER, shared=MagicMock()))


@pytest.mark.asyncio
async def test_someone_let_in_sends_as_themselves_on_the_bots_model():
    reached = _reached()
    with _conversation(reached) as (workflow, gate, model, _resolve):
        resp = await _send(llm_model="their-own", reasoning_effort="high", fast_mode=True)
    assert resp.status_code == 200
    reached.assert_awaited_once_with(THREAD, CALLER, meta=META)
    kwargs = workflow.call_args.kwargs
    identity, request = kwargs["identity"], kwargs["request"]
    assert (identity.sender, identity.owner, identity.recorded_as) == (CALLER, HOLDER, CALLER)
    assert identity.bot_conversation and not identity.bot_calls
    # Runs in the holder's workspace, its conversation's.
    assert kwargs["route"].owner_id == HOLDER and kwargs["route"].workspace_id == WS
    # What the send named of the model and tuning is dropped: the editors'.
    assert (request.llm_model, request.reasoning_effort, request.fast_mode) == (None, None, None)
    assert (model.await_args.kwargs["named"], model.await_args.kwargs["held"]) == (None, "editors-model")
    assert gate.await_args.args[0] == CALLER


@pytest.mark.asyncio
@pytest.mark.parametrize("meta", [OWN_BOT, PLAIN], ids=["own-bot", "plain-thread"])
async def test_a_persons_own_bot_and_a_plain_thread_keep_what_the_send_names(meta):
    reached = _reached()
    with _conversation(reached, meta) as (workflow, _gate, model, _resolve):
        resp = await _send(llm_model="their-own", reasoning_effort="high", fast_mode=True)
    assert resp.status_code == 200
    # Their own thread: no shared-access lookup, and no bot conversation.
    reached.assert_not_awaited()
    kwargs = workflow.call_args.kwargs
    assert not kwargs["identity"].bot_conversation
    request = kwargs["request"]
    assert (request.llm_model, request.reasoning_effort, request.fast_mode) == ("their-own", "high", True)
    assert model.await_args.kwargs["named"] == "their-own"


@pytest.mark.asyncio
async def test_a_caller_who_cannot_run_the_bots_model_gets_their_default():
    # The first resolve is the bot's model, which the caller's account refuses.
    resolve = AsyncMock(side_effect=[NOT_ON_PLAN, _make_config()])
    with _conversation(_reached(), resolve=resolve) as (workflow, _gate, _model, _r):
        resp = await _send()
    assert resp.status_code == 200
    assert [c.args[2] for c in resolve.await_args_list] == ["editors-model", None]
    workflow.assert_called_once()


@pytest.mark.asyncio
async def test_a_person_on_their_own_thread_gets_the_refusal_not_a_fallback():
    # Nobody there is left to fix it for them otherwise; the refusal says what.
    resolve = AsyncMock(side_effect=[NOT_ON_PLAN, _make_config()])
    with _conversation(_reached(), PLAIN, resolve=resolve) as (workflow, _gate, _model, _r):
        resp = await _send()
    assert resp.status_code == 400
    assert resp.json()["detail"]["type"] == "model_not_on_plan"
    workflow.assert_not_called()


@pytest.mark.asyncio
async def test_anyone_else_is_answered_as_no_thread():
    reached = AsyncMock(side_effect=HTTPException(status_code=404, detail="Thread not found"))
    with _conversation(reached) as (workflow, _gate, _model, _resolve):
        resp = await _send()
    assert (resp.status_code, resp.json()) == (404, {"detail": "Thread not found"})
    workflow.assert_not_called()


@pytest.mark.asyncio
async def test_no_one_types_in_its_conversation_for_a_group_chat():
    with _conversation(_reached(), GROUP) as (workflow, gate, _model, _resolve):
        resp = await _send()
    assert (resp.status_code, resp.json()["detail"]["type"]) == (409, "bot_chat_conversation")
    workflow.assert_not_called()
    gate.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_stream_is_watched_for_its_sender_losing_the_thread():
    from src.server.services.shared_workspaces.access import Access

    found = Access(HOLDER, shared=MagicMock())
    watch_of = MagicMock(return_value=None)
    with (
        _conversation(AsyncMock(return_value=found)),
        patch(f"{THREADS_MOD}.ThreadWatch.of", watch_of),
    ):
        resp = await _send()
    assert resp.status_code == 200
    watch_of.assert_called_once_with(THREAD, CALLER, found)


async def _frames(*frames):
    for f in frames:
        yield f


@pytest.mark.asyncio
async def test_a_watched_stream_ends_at_the_first_frame_its_sender_may_not_read():
    from src.server.app.threads.messaging import _watched

    watch = MagicMock(ok=AsyncMock(side_effect=[True, False]))
    setup_over = asyncio.Event()
    setup_over.set()

    got = [f async for f in _watched(_frames("a", "b", "c"), watch, setup_over)]

    assert got == ["a"] and watch.ok.await_count == 2


@pytest.mark.asyncio
async def test_a_watched_stream_asks_nothing_before_its_setup_is_over():
    from src.server.app.threads.messaging import _watched

    watch = MagicMock(ok=AsyncMock(return_value=False))

    got = [f async for f in _watched(_frames("a", "b"), watch, asyncio.Event())]

    assert got == ["a", "b"]
    watch.ok.assert_not_awaited()
