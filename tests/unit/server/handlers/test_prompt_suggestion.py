"""The ``prompt_suggestion`` outbox job: what it offers, and when it stays
silent without spending or keeping anything."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from langchain_core.messages import AIMessage, HumanMessage

from harness.agent.middleware.compaction import CacheCold, NoCompaction, Replied
from harness.agent.transcript.sender import MEMBER_SENDER_KEY, MemberSender
from src.server.handlers import prompt_suggestion as handler
from src.server.services.prompt_suggestion import store


class _Cache:
    def __init__(self) -> None:
        self.kept: dict = {}
        self.ttl: dict = {}

    async def get(self, key):
        return self.kept.get(key)

    get_strict = get

    async def set(self, key, value, ttl=None):
        self.kept[key] = value
        self.ttl[key] = ttl


@pytest.fixture
def world(monkeypatch):
    """A thread whose latest run is run-1, both ways of predicting faked."""
    from src.server.database.conversation import threads_read
    from src.server.database.runs import lifecycle

    cache = _Cache()
    it = SimpleNamespace(
        cache=cache,
        latest=AsyncMock(return_value="run-1"),
        thread_row=AsyncMock(return_value={"user_id": "u-1", "workspace_id": "w", "is_side_chat": None}),
        events=AsyncMock(),
        digest=AsyncMock(return_value="Plot them."),
        thread=AsyncMock(return_value=Replied("Chart them.", 1000, 990)),
        on=AsyncMock(return_value=True),
    )
    monkeypatch.setattr(handler, "user_feature_enabled", it.on)
    monkeypatch.setattr(store, "get_cache_client", lambda: cache)
    monkeypatch.setattr(store, "publish_user_event", it.events)
    monkeypatch.setattr(lifecycle, "get_latest_run_id", it.latest)
    monkeypatch.setattr(threads_read, "get_thread_auth_meta", it.thread_row)
    monkeypatch.setattr(handler, "_from_digest", it.digest)
    monkeypatch.setattr(handler, "_from_thread", it.thread)
    return it


def _by(user_id: str, name: str, text: str) -> HumanMessage:
    return HumanMessage(text, additional_kwargs={MEMBER_SENDER_KEY: MemberSender(user_id, name).to_record()})


async def _run(context: str, *, attempts: int = 1, **more) -> None:
    payload = {"thread_id": "t-1", "run_id": "run-1", "user_id": "u-1", "context": context, **more}
    await handler.execute({"attempts": attempts, "payload": payload})


@pytest.mark.asyncio
async def test_offers_to_the_one_person_and_keeps_it_for_their_next_visit(world):
    await _run("digest")

    [call] = world.events.await_args_list
    user_id, event = call.args
    assert user_id == "u-1"
    assert (event["type"], event["thread_id"], event["run_id"], event["text"]) == (
        "prompt_suggestion", "t-1", "run-1", "Plot them.",
    )
    assert await store.read("t-1", "u-1") == {"run_id": "run-1", "text": "Plot them."}
    assert await store.read("t-1", "someone-else") is None
    assert world.cache.ttl == {store.suggestion_key("t-1", "u-1"): 7 * 24 * 3600}


@pytest.mark.asyncio
async def test_the_digests_call_is_recorded_on_the_thread_with_who_paid_for_the_reply(monkeypatch):
    from src.server import runtime
    from src.server.database import user
    from src.server.services.history import reader

    monkeypatch.setattr(user, "get_user", AsyncMock(return_value={"locale": "zh-CN"}))
    llm = SimpleNamespace(complete=AsyncMock(return_value="Plot them."))
    state = SimpleNamespace(values={"messages": [
        _by("u-2", "Wei (4d)", "Write a memo"), AIMessage("Written."), _by("u-1", "Ana (1a)", "hi"), AIMessage("Done."),
    ]})
    monkeypatch.setattr(runtime, "llm_service", llm, raising=False)
    monkeypatch.setattr(
        runtime, "agent_config",
        SimpleNamespace(prompt_suggestions=SimpleNamespace(digest_exchanges=4, digest_tokens=4000)), raising=False,
    )
    monkeypatch.setattr(
        reader.CheckpointHistoryReader, "get_instance",
        lambda: SimpleNamespace(aget_run_state=AsyncMock(return_value=state)),
    )

    assert await handler._predict("t-1", "run-1", "u-1", "digest", "credits") == "Plot them."
    assert llm.complete.await_args.kwargs["between_turns"] == ("t-1", "prompt_suggestion", "credits")
    assert "zh-CN" in llm.complete.await_args.kwargs["system_prompt"]
    assert "Several members" in llm.complete.await_args.kwargs["system_prompt"]
    assert "Another member: Write a memo" in llm.complete.await_args.kwargs["user_prompt"]


@pytest.mark.asyncio
async def test_a_newer_run_outdates_what_was_kept(world):
    await _run("digest")
    world.latest.return_value = "run-2"
    assert await store.read("t-1", "u-1") is None


@pytest.mark.asyncio
@pytest.mark.parametrize("context", ["digest", "thread"])
async def test_turned_off_while_the_turn_ran_nothing_is_asked(world, context):
    world.on.return_value = False
    await _run(context)
    world.digest.assert_not_awaited()
    world.thread.assert_not_awaited()
    assert world.cache.kept == {}


@pytest.mark.asyncio
async def test_a_message_sent_before_or_during_the_call_wins(world):
    world.latest.return_value = "run-2"
    await _run("thread")
    world.thread.assert_not_awaited()

    world.latest.side_effect = ["run-1", "run-2"]
    await _run("thread")
    world.thread.assert_awaited_once()
    world.events.assert_not_awaited()
    assert world.cache.kept == {}


@pytest.mark.asyncio
async def test_a_side_chat_gets_none(world):
    world.thread_row.return_value["is_side_chat"] = True
    await _run("digest")
    world.digest.assert_not_awaited()


@pytest.mark.asyncio
async def test_someone_who_no_longer_reaches_the_thread_gets_none(world):
    world.thread_row.return_value["user_id"] = "u-2"
    await _run("digest")
    world.digest.assert_not_awaited()


@pytest.mark.asyncio
async def test_someone_removed_during_the_call_is_told_nothing(world):
    async def answer(*_):
        world.thread_row.return_value["user_id"] = "u-2"
        return "Plot them."

    world.digest.side_effect = answer
    await _run("digest")
    world.events.assert_not_awaited()
    assert world.cache.kept == {}


@pytest.mark.asyncio
async def test_with_redis_out_nothing_is_asked(world):
    world.cache.get_strict = AsyncMock(side_effect=ConnectionError)
    await _run("digest")
    await _run("thread")
    world.digest.assert_not_awaited()
    world.thread.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_job_handed_out_again_pays_for_no_second_call(world):
    """Its first worker died, or lost its ack, after the model may have
    answered. One another build gave back unworked is still owed."""
    await _run("digest", attempts=2)
    world.digest.assert_not_awaited()
    await _run("digest", attempts=2, waited=1)
    world.digest.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["expired", "not_cached", "request_changed", "no_answer"])
@pytest.mark.parametrize("context", ["thread", "auto_thread"])
async def test_a_cold_cache_offers_nothing_rather_than_the_digest(world, context, reason):
    world.thread.side_effect = CacheCold(reason)
    await _run(context)
    world.digest.assert_not_awaited()
    world.events.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_route_that_reports_no_cache_takes_the_digest_only_when_nobody_chose(world):
    world.thread.side_effect = CacheCold("unreported")
    await _run("thread")
    world.events.assert_not_awaited()
    await _run("auto_thread")
    world.events.assert_awaited_once()


@pytest.mark.asyncio
async def test_one_miss_stops_reading_the_whole_thread_for_a_day(world):
    world.thread.return_value = Replied("Chart them.", 1000, 0)
    await _run("thread")
    await _run("thread")
    world.thread.assert_awaited_once()
    assert world.cache.ttl[store.paused_key("t-1")] == 24 * 3600


@pytest.mark.asyncio
async def test_a_thread_too_slow_to_answer_is_left_alone_for_a_day(world):
    """Its calls are paid for, answered or not."""
    world.thread.side_effect = TimeoutError
    await _run("auto_thread")
    await _run("auto_thread")
    world.thread.assert_awaited_once()

    world.digest.side_effect = TimeoutError
    await _run("digest")
    await _run("digest")
    assert world.digest.await_count == 2


@pytest.mark.asyncio
async def test_a_newer_run_ends_a_whole_thread_call_still_going(world, monkeypatch):
    """The run may be waiting for the computer's CLI slot the call holds."""
    monkeypatch.setattr(handler, "_POLL_S", 0.001)
    ended = []

    async def slow(*_):
        world.latest.return_value = "run-2"
        try:
            await asyncio.sleep(30)
        finally:
            ended.append(True)

    world.thread.side_effect = slow
    await asyncio.wait_for(_run("thread"), 5)
    assert ended == [True]
    assert world.cache.kept == {}


@pytest.mark.asyncio
async def test_a_failure_is_dropped_not_retried(world):
    world.digest.side_effect = RuntimeError("upstream down")
    await _run("digest")
    world.events.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_agent_with_compaction_off_offers_nothing(world):
    world.thread.side_effect = NoCompaction("off")
    await _run("auto_thread")
    world.digest.assert_not_awaited()
    world.events.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_user_is_named_where_compaction_left_only_anothers_messages(monkeypatch):
    from src.server.services.shared_workspaces import turn

    monkeypatch.setattr(turn, "get_user_profile_for_prompt", AsyncMock(return_value={"name": "Ana"}))
    assert (await handler._named_among_others([_by("u-2", "Wei (4d)", "q")], "u-1")).startswith("Ana (")
    assert await handler._named_among_others([_by("u-1", "Ana (1a)", "q")], "u-1") is None


@pytest.mark.asyncio
@pytest.mark.parametrize(("payer", "charged"), [("credits", True), ("own_key", False), (None, False)])
async def test_the_whole_threads_call_is_charged_as_the_digests_is(monkeypatch, payer, charged):
    """By who paid for the reply it follows, on the thread's own row."""
    from src.server.services import thread_agent
    from src.server.services.llm import thread_model
    from src.server.services.persistence import between_turns
    from src.utils.tracking import TokenTrackingManager

    write = AsyncMock()
    monkeypatch.setattr(between_turns, "write_calls", write)
    monkeypatch.setattr(TokenTrackingManager, "initialize_tracking", lambda **_: SimpleNamespace(get_per_call_records=lambda: [{}]))
    agent = SimpleNamespace(
        thread_id="t-1", workspace_id="w", recorded_as="u-1", reply=AsyncMock(return_value=Replied("Go on.", 10, 9)),
        messages=[_by("u-2", "Wei (4d)", "q"), _by("u-1", "Ana (1a)", "q2")],
    )
    monkeypatch.setattr(thread_agent, "thread_route", AsyncMock(return_value=({}, None)))
    monkeypatch.setattr(thread_model, "resolve_turn_config", AsyncMock())
    monkeypatch.setattr(handler, "_resolver", AsyncMock())
    monkeypatch.setattr(handler, "_thread_agent", AsyncMock(return_value=agent))
    monkeypatch.setattr(handler, "_app_language", AsyncMock(return_value=None))

    assert (await handler._from_thread("t-1", "u-1", payer)).text == "Go on."
    assert "The user is Ana (1a)," in agent.reply.await_args.args[0]
    # The thread's saved model is the next turn's to clear, never this read's.
    assert thread_model.resolve_turn_config.await_args.kwargs["clear_dead"] is False
    row = write.await_args.kwargs
    assert (row["verb"], row["recorded_as"], row["status"], row["charged"]) == (
        "prompt_suggestion", "u-1", "completed", charged,
    )


@pytest.mark.enable_socket
@pytest.mark.needs_host("loopback")
@pytest.mark.asyncio
async def test_a_claude_code_thread_answers_from_its_own_session_and_is_recorded(monkeypatch):
    """On the bundled CLI, against a loopback API."""
    pytest.importorskip("claude_agent_sdk")
    from langchain_core.messages import HumanMessage

    from harness.agent.claude_code.launcher import LocalLauncher
    from harness.agent.claude_code.runtime import ClaudeTurn
    from src.server.handlers import thread_maintenance
    from src.server.services.persistence import between_turns
    from tests.unit.harness.agent.claude_code.fake_api import FakeMessagesAPI
    from tests.unit.harness.agent.claude_code.harness import new_graph, run_turn, spec

    monkeypatch.setenv("BYOK_ENCRYPTION_KEY", "claude-code-test-key")
    recorded = AsyncMock()
    monkeypatch.setattr(between_turns, "write_calls", recorded)
    async with FakeMessagesAPI() as api:
        def launcher():
            return LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"})

        of = spec("claude-sonnet-5-6")
        values = await run_turn(of, launcher(), new_graph(), "t-1", [HumanMessage("Compare them")])
        agent = thread_maintenance.ThreadAgent(
            thread_id="t-1", state=SimpleNamespace(values=values), messages=values["messages"], workspace_id="w",
            graph=SimpleNamespace(turn=lambda config: ClaudeTurn(
                of, launcher(), identity="u-1", thread_key=config["configurable"]["thread_id"])),
            backend=None, project=None, parts_scope=None, claude_code=True, recorded_as="u-1",
        )
        async with thread_maintenance._recorded(agent, "prompt_suggestion"):
            replied = await agent.reply("What next?")

    assert (replied.text, replied.cached_tokens) == ("ECHO What next?", 3000)
    [call] = recorded.await_args_list
    [record] = call.kwargs["records"]
    assert (call.kwargs["status"], record["billing_type"]) == ("completed", "oauth")
    assert record["usage"]["cached_tokens"] == 3000
