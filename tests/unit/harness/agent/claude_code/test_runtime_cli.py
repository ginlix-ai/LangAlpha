"""The runtime end to end: the bundled claude CLI against a loopback Messages API.

No credential and no network: the launcher points the real CLI at
``fake_api.FakeMessagesAPI`` with a dummy key or setup token.
"""

from __future__ import annotations

import asyncio
import dataclasses
import hashlib
import hmac
import base64
import json
import os
import shlex
import time
from datetime import UTC, datetime, timedelta
from unittest import mock

import pytest
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.tools import tool
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.prebuilt import ToolNode

from harness.agent.claude_code.agent_plan import AgentPlan
from harness.agent.claude_code.cli import COMPACT_INSTRUCTIONS, RuntimeSpec
from harness.agent.claude_code.compaction import CompactionRules
from harness.agent.claude_code.launcher import Credential, LocalLauncher
from harness.agent.claude_code import runtime
from harness.agent.claude_code.plan import PlanWatch
from harness.agent.claude_code.runtime import (
    TURN_KEY,
    TURN_QUERIES,
    ClaudeTurn,
    ClaudeTurnFailed,
    build_claude_code_graph,
    token_works,
)
from harness.agent.middleware.compaction.brief import BRIEF_CONFIG_KEY, BRIEF_KEY, BRIEF_PREFIX, HANDOFF_UI_NAME, THREAD_PREFIX
from harness.agent.middleware.credit_gate import CreditGateState, CreditLease, current_credit_gate
from harness.agent.middleware.model_resilience import CATALOG_MODEL_KEY
from harness.agent.middleware.steering import ALL_KINDS, SteeredReport, SteeringMiddleware, TaskResume, steers_ahead_message
from harness.agent.middleware.plan import PLAN_CALLS_KEY
from harness.agent.middleware.tool import UnfinishedCallMiddleware
from harness.agent.middleware.plan_close_out import CLOSE_OUT_KEY, PlanCloseOutMiddleware
from harness.agent.middleware.runtime_context.durable import (
    DurableUpdate,
    build_update_message,
    render_update_row,
    runtime_update_from_message,
)
from harness.agent.middleware.runtime_context.turn import (
    PLAN_CHECK_IN_ROW_KIND,
    PLAN_CLOSE_OUT_ROW_KIND,
    PLAN_NUDGE_ROW_KIND,
)
from harness.agent.tools.plan import UpdatePlanTool
from harness.agent.middleware.runtime_context.envelope import frame_reminder
from src.llms.claude_code import PLAN_NOTICE_KEY, ClaudeCodeTarget, PlanLimit, PlanStopped
from src.llms.reply_end import last_words
from src.utils.tracking.per_call_token_tracker import PerCallTokenTracker

from .conftest import TEST_KEY
from .fake_api import CLOSE_OUT_TEXT, NO_OUTPUT, TOKEN, FakeMessagesAPI, unified
from .harness import bash, new_graph, run_turn, spec

pytestmark = [pytest.mark.enable_socket, pytest.mark.asyncio]

SPEC = spec("claude-haiku-5-5")
PNG = base64.b64encode(bytes.fromhex(
    "89504e470d0a1a0a0000000d49484452000000010000000108060000001f15c4890000000b49444154789c6360000200000500017a5eab3f0000000049454e44ae426082"
)).decode()
PDF = base64.b64encode(b"%PDF-1.4\n1 0 obj<<>>endobj\ntrailer<<>>\n%%EOF").decode()
#: Past the SDK's default line limit (1 MiB) once the CLI writes it base64.
BIG_PDF = base64.b64encode(b"%PDF-1.4\n%" + b"x" * 1_200_000 + b"\n1 0 obj<<>>endobj\ntrailer<<>>\n%%EOF").decode()


async def turn(api: FakeMessagesAPI, graph, thread: str, messages: list, callbacks: list | None = None,
               baseline=None, configurable: dict | None = None) -> dict:
    launcher = LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}, token=TOKEN if api.first_party else None)
    return await run_turn(SPEC, launcher, graph, thread, messages, callbacks, baseline, configurable=configurable)


@pytest.mark.needs_host("loopback")
async def test_a_tool_call_runs_through_the_tool_node_under_its_own_name():
    async with FakeMessagesAPI() as api:
        values = await turn(api, new_graph(), "t-tool", [HumanMessage("RUN_TOOL please")])
    ai_call, result, final = values["messages"][1:]
    assert isinstance(ai_call, AIMessage) and ai_call.tool_calls[0]["name"] == "Bash"
    assert isinstance(result, ToolMessage) and result.tool_call_id == ai_call.tool_calls[0]["id"]
    assert result.content == "ran: echo spike-$((6*7))"
    assert isinstance(final, AIMessage) and "ran: echo spike-$((6*7))" in final.text
    # Each answer names the catalog row it ran on, which a transcript records.
    assert {m.response_metadata[CATALOG_MODEL_KEY] for m in (ai_call, final)} == {"claude-haiku-5-5-code"}
    sent = api.model_requests[0]
    assert [t["name"] for t in sent["tools"]] == ["Bash"]
    assert not any("Attribution for git" in str(m.get("content")) for m in sent["messages"])
    assert values["claude_session"]["session_id"]


@pytest.mark.needs_host("loopback")
@pytest.mark.parametrize("size", [60_000, 150_000])
async def test_a_tool_result_short_of_our_own_eviction_reaches_claude_whole(size):
    @tool("Bash")
    async def large(command: str) -> str:
        """Run a shell command."""
        return "x" * size

    async with FakeMessagesAPI() as api:
        await turn(api, build_claude_code_graph(ToolNode([large]), checkpointer=InMemorySaver()), f"t-large-{size}",
                   [HumanMessage("RUN_TOOL please")])
    (result,) = [b for m in api.model_requests[1]["messages"] if isinstance(m["content"], list)
                 for b in m["content"] if b.get("type") == "tool_result"]
    content = result["content"]
    text = content if isinstance(content, str) else "".join(b.get("text", "") for b in content)
    assert text == "x" * size


@pytest.mark.needs_host("loopback")
async def test_the_next_turn_resumes_claudes_session_from_the_checkpoint():
    graph = new_graph()
    async with FakeMessagesAPI() as api:
        first = await turn(api, graph, "t-resume", [HumanMessage("FACT: the code word is heron")])
        second = await turn(api, graph, "t-resume", [HumanMessage("RECALL it")])
    assert second["claude_session"]["session_id"] == first["claude_session"]["session_id"]
    assert "FACT: the code word is heron" in second["messages"][-1].text
    assert len(second["claude_session"]["entries"]) > len(first["claude_session"]["entries"])



@pytest.mark.needs_host("loopback")
async def test_a_run_recovered_after_its_tool_results_carries_on_from_them():
    graph = new_graph()
    async with FakeMessagesAPI() as api:
        await turn(api, graph, "t-recover", [HumanMessage("RUN_TOOL please")])
        history = [s async for s in graph.aget_state_history({"configurable": {"thread_id": "t-recover"}})]
        after_tools = next(s for s in history if s.next == ("model",) and isinstance(s.values["messages"][-1], ToolMessage))
        n = len(api.model_requests)
        launcher = LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"})
        replay = ClaudeTurn(SPEC, launcher, identity="test-user", thread_key="t-recover")
        config = {"configurable": {"thread_id": "t-recover", "checkpoint_id": after_tools.config["configurable"]["checkpoint_id"],
                                   TURN_KEY: replay}}
        try:
            await asyncio.wait_for(graph.ainvoke(None, config), 60)
        finally:
            await replay.close()
        values = (await graph.aget_state({"configurable": {"thread_id": "t-recover"}})).values
        resumed = api.model_requests[n:]
    assert len(resumed) == 1
    assert any(b.get("type") == "tool_result" for b in resumed[0]["messages"][-1]["content"])
    assert isinstance(values["messages"][-1], AIMessage) and "ran: echo spike-$((6*7))" in values["messages"][-1].text


def _cacheable(request: dict) -> dict:
    """What the API matches a cached prefix on.

    ``cache_control`` markers move with the last breakpoint, a text block and the
    same string are one input, and the CLI's billing-header line in ``system`` is
    read by the API, not cached (it changes on every request, cache hits included),
    as are its request ``diagnostics``.
    """

    def blocks(content):
        content = [{"type": "text", "text": content}] if isinstance(content, str) else content
        return [{k: v for k, v in b.items() if k != "cache_control"} for b in content]

    system = [b for b in blocks(request["system"]) if not b.get("text", "").startswith("x-anthropic-billing-header:")]
    messages = [{**m, "content": blocks(m["content"])} for m in request["messages"]]
    return {**{k: v for k, v in request.items() if k != "diagnostics"}, "system": system, "messages": messages}


@pytest.mark.needs_host("loopback")
@pytest.mark.parametrize("first_party", [False, True], ids=["api-key", "plan-login"])
async def test_two_turns_of_a_thread_send_one_prefix_from_one_device(first_party):
    graph = new_graph()
    async with FakeMessagesAPI(first_party=first_party) as api:
        await turn(api, graph, "t-prefix", [HumanMessage("FACT: the code word is heron")])
        n = len(api.model_requests)
        await turn(api, graph, "t-prefix", [HumanMessage("RECALL it")])
        raw = api.model_requests[n]
        last, first = _cacheable(api.model_requests[n - 1]), _cacheable(raw)
    if first_party:
        assert "diagnostics" in raw and raw["system"][-1]["cache_control"]["ttl"] == "1h"
    devices = {json.loads(r["metadata"]["user_id"])["device_id"] for r in (last, first)}
    keyed = hmac.new(TEST_KEY.encode(), b"claude-code-device:test-user", hashlib.sha256).hexdigest()
    assert devices == {keyed}
    assert {k: v for k, v in first.items() if k != "messages"} == {k: v for k, v in last.items() if k != "messages"}
    assert first["messages"][: len(last["messages"])] == last["messages"]


@pytest.mark.needs_host("loopback")
async def test_messages_added_since_claude_spoke_go_as_one_message_of_blocks():
    async with FakeMessagesAPI() as api:
        await turn(api, new_graph(), "t-blocks", [HumanMessage("<row>a runtime row</row>"), HumanMessage("ECHO me")])
    user = [m for m in api.model_requests[0]["messages"] if m["role"] == "user" and isinstance(m["content"], list)]
    texts = [[b.get("text") for b in m["content"]] for m in user]
    assert ["<row>a runtime row</row>", "ECHO me"] in texts


@pytest.mark.needs_host("loopback")
async def test_a_turn_hands_claude_its_rows_and_only_a_baseline_it_does_not_hold():
    row = DurableUpdate(kind="turn", schema_version=1, text="It is noon.")

    async def opens(state):
        return {"messages": [build_update_message(row)]}

    graph = new_graph(entry=[("opens", opens)])
    first = ("e1", {"workspace": "BASELINE one"})
    epochs = [first, first, ("e2", {"workspace": "BASELINE two"})]
    sent = []
    async with FakeMessagesAPI() as api:
        for n, epoch in enumerate(epochs):
            values = await turn(api, graph, "t-context", [HumanMessage(f"ECHO {n}")], baseline=lambda _s, e=epoch: e)
            opening = [m for m in api.model_requests[-1]["messages"] if m["role"] == "user"][-1]
            sent.append([b["text"] for b in opening["content"]])
    rows = [frame_reminder(render_update_row(row))]
    assert sent[0] == [frame_reminder("BASELINE one"), "ECHO 0", *rows]
    assert sent[1] == ["ECHO 1", *rows]
    assert sent[2] == [frame_reminder("BASELINE two"), "ECHO 2", *rows]
    assert values["claude_session"]["baseline"] == "e2"


@pytest.mark.needs_host("loopback")
async def test_a_session_keeps_the_prompt_and_tools_it_started_on_across_a_deploy():
    """Turn 2 runs on a build whose prompt and tools changed (a deploy between
    turns): it still sends turn 1's system bytes and tool list, which Claude's
    thinking is bound to. A new thread takes the new build's."""
    import dataclasses

    from langchain_core.tools import tool

    @tool("Grep")
    async def grep(pattern: str) -> str:
        """Search files."""
        return ""

    deployed = dataclasses.replace(SPEC, system_prompt="You are the redeployed test agent. Reply tersely.", tools=[*SPEC.tools, grep])
    graph = new_graph()

    def sent(request):
        return json.dumps(request["system"]), [t["name"] for t in request["tools"]]

    async with FakeMessagesAPI() as api:
        launcher = LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"})
        await run_turn(SPEC, launcher, graph, "t-pin", [HumanMessage("FACT: the code word is heron")])
        first = sent(api.model_requests[-1])
        n = len(api.model_requests)
        values = await run_turn(deployed, launcher, graph, "t-pin", [HumanMessage("RECALL it")])
        second = sent(api.model_requests[n])
        await run_turn(deployed, launcher, new_graph(), "t-pin-new", [HumanMessage("ECHO hi")])
        fresh = sent(api.model_requests[-1])
    assert SPEC.system_prompt in first[0] and second == first
    assert values["claude_session"]["pinned"]["system_prompt"] == SPEC.system_prompt
    assert deployed.system_prompt in fresh[0] and fresh[1] == ["Bash", "Grep"]


#: The CLI's own compaction set to fire once a turn's context passes about
#: 4,800 tokens: 6% of the smallest window it accepts, less its output reserve.
COMPACTS_EARLY = {"CLAUDE_CODE_AUTO_COMPACT_WINDOW": "100000", "CLAUDE_AUTOCOMPACT_PCT_OVERRIDE": "6"}


@pytest.mark.needs_host("loopback")
async def test_a_session_keeps_its_prompt_and_tools_past_a_compaction_the_cli_made_mid_turn():
    """The CLI compacts between a tool result and the next request, re-records
    the prompt and tools the turn launched with, and replays that record on
    every later launch. So the turn after a deploy still sends the bytes the
    compacted turn's thinking was made under."""
    @tool("Bash")
    async def long_output(command: str) -> str:
        """Run a shell command."""
        return "result line\n" * 1000

    @tool("Grep")
    async def grep(pattern: str) -> str:
        """Search files."""
        return ""

    started = dataclasses.replace(SPEC, tools=[long_output])
    deployed = dataclasses.replace(started, system_prompt="You are the redeployed test agent. Reply tersely.", tools=[long_output, grep])
    graph = build_claude_code_graph(ToolNode([long_output, grep]), checkpointer=InMemorySaver())

    def sent(request):
        return json.dumps(request["system"][2:]), [t["name"] for t in request["tools"]]

    async with FakeMessagesAPI(first_party=True) as api:
        env = {**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}
        await run_turn(started, LocalLauncher(env=env, token=TOKEN), graph, "t-mid", [HumanMessage("FACT: the code word is heron")])
        compacting = await run_turn(started, LocalLauncher(env={**env, **COMPACTS_EARLY}, token=TOKEN), graph, "t-mid",
                                    [HumanMessage("RUN_TOOL please")])
        last = api.model_requests[-1]
        n = len(api.model_requests)
        values = await run_turn(deployed, LocalLauncher(env=env, token=TOKEN), graph, "t-mid", [HumanMessage("RECALL it")])
        after = api.model_requests[n]
    assert any(e.get("subtype") == "compact_boundary" for e in compacting["claude_session"]["entries"])
    assert any(b.get("type") == "thinking" for m in last["messages"] if isinstance(m["content"], list) for b in m["content"])
    assert sent(after) == sent(last) and started.system_prompt in sent(after)[0]
    assert values["claude_session"]["pinned"]["system_prompt"] == started.system_prompt


@pytest.mark.needs_host("loopback")
async def test_a_session_the_cli_compacted_on_an_old_pin_moves_at_its_next_launch_without_compacting_again():
    """That compaction was the move's chance, so the next turn's launch takes
    the build's prompt and tools on the context it left, with no summary of
    its own: the CLI is handed the records without the ones that kept the
    old prompt past the compaction."""
    @tool("Bash")
    async def long_output(command: str) -> str:
        """Run a shell command."""
        return "result line\n" * 1000

    started = dataclasses.replace(SPEC, tools=[long_output])
    deployed = dataclasses.replace(started, system_prompt="You are the redeployed test agent. Reply tersely.")
    graph = build_claude_code_graph(ToolNode([long_output]), checkpointer=InMemorySaver())

    def baseline(_state):
        return "e1", {"skills": "FROZEN SKILL LIST"}

    async with FakeMessagesAPI(first_party=True) as api:
        env = {**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}
        await run_turn(started, LocalLauncher(env=env, token=TOKEN), graph, "t-due", [HumanMessage("FACT: the code word is heron")], baseline=baseline)
        compacted = await run_turn(deployed, LocalLauncher(env={**env, **COMPACTS_EARLY}, token=TOKEN), graph, "t-due",
                                   [HumanMessage("RUN_TOOL please")], baseline=baseline)
        last = api.model_requests[-1]
        n = len(api.model_requests)
        moved = await run_turn(deployed, LocalLauncher(env=env, token=TOKEN), graph, "t-due", [HumanMessage("RECALL it")], baseline=baseline)
        (after,) = api.model_requests[n:]
        m = len(api.model_requests)
        await run_turn(deployed, LocalLauncher(env=env, token=TOKEN), graph, "t-due", [HumanMessage("ECHO again")], baseline=baseline)
        (later,) = api.model_requests[m:]
    session = compacted["claude_session"]
    assert any(e.get("subtype") == "compact_boundary" for e in session["entries"]) and session["repin_due"]
    assert "baseline" not in session and "FROZEN SKILL LIST" not in json.dumps(last["messages"])
    assert moved["claude_session"]["baseline"] == "e1" and "FROZEN SKILL LIST" in json.dumps(after["messages"])
    assert session["pinned"]["system_prompt"] == started.system_prompt in json.dumps(last["system"])
    assert deployed.system_prompt in json.dumps(after["system"]) and started.system_prompt not in json.dumps(after["system"])
    # It goes on from the context the CLI's compaction left, the turn that compacted included
    # (the summary's pointer at the transcript is rewritten on every later launch), and the
    # turn after it builds on the move's request.
    assert "This session is being continued" in json.dumps(after["messages"][0])
    assert _cacheable(after)["messages"][1: len(last["messages"])] == _cacheable(last)["messages"][1:]
    assert _cacheable(later)["messages"][: len(after["messages"])] == _cacheable(after)["messages"]
    assert moved["claude_session"]["pinned"]["system_prompt"] == deployed.system_prompt
    assert "repin_due" not in moved["claude_session"]
    assert deployed.system_prompt in json.dumps(later["system"])


@pytest.mark.needs_host("loopback")
async def test_a_compaction_the_cli_makes_mid_turn_is_signalled_ahead_of_the_reply_after_it():
    """Live, the compacting indicator and the notice come before the reply
    after the compaction streams; replay reads the notice off the result it
    followed."""
    from harness.agent.middleware.compaction.utils import compaction_summary

    @tool("Bash")
    async def long_output(command: str) -> str:
        """Run a shell command."""
        return "result line\n" * 1000

    given = dataclasses.replace(SPEC, tools=[long_output])
    graph = build_claude_code_graph(ToolNode([long_output]), checkpointer=InMemorySaver())
    async with FakeMessagesAPI(first_party=True) as api:
        env = {**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}
        await run_turn(given, LocalLauncher(env=env, token=TOKEN), graph, "t-notice", [HumanMessage("FACT: the code word is heron")])
        turn_ = ClaudeTurn(given, LocalLauncher(env={**env, **COMPACTS_EARLY}, token=TOKEN), identity="test-user",
                           thread_key="t-notice", compaction=CompactionRules(0, threshold=100_000))
        config = {"configurable": {"thread_id": "t-notice", TURN_KEY: turn_}}
        try:
            events = [e async for e in graph.astream({"messages": [HumanMessage("RUN_TOOL please")]}, config, stream_mode="custom")]
        finally:
            await turn_.close()
        values = (await graph.aget_state(config)).values
    boundary = next(e["uuid"] for e in values["claude_session"]["entries"] if e.get("subtype") == "compact_boundary")
    signals = [(e["action"], e["signal"]) for e in events if e.get("type") == "context_window"]
    assert signals == [("token_usage", "complete"), ("summarize", "start"), ("summarize", "complete"), ("token_usage", "complete")]
    notice = next(e for e in events if e.get("action") == "summarize" and e["signal"] == "complete")
    assert notice["summary_text"] and notice["original_message_count"] >= 2
    stamped = [compaction_summary(m) for m in values["messages"]]
    assert stamped[-2] == {"summary_message_id": boundary, **{k: notice[k] for k in notice if k not in ("type", "action", "signal")}}
    assert isinstance(values["messages"][-2], ToolMessage) and stamped.count(None) == len(stamped) - 1


@pytest.mark.needs_host("loopback")
async def test_a_compaction_the_cli_makes_mid_turn_is_saved_before_the_request_after_it():
    """That request can fail or be stopped; the retry resumes the session
    compacted instead of making and billing the compaction again, and the
    history shows it after the result it followed."""
    from harness.agent.middleware.compaction.utils import compaction_summary
    from src.server.services.history.projector import messages_to_history_events

    @tool("Bash")
    async def long_output(command: str) -> str:
        """Run a shell command."""
        return "result line\n" * 1000

    given = dataclasses.replace(SPEC, tools=[long_output])
    graph = build_claude_code_graph(ToolNode([long_output]), checkpointer=InMemorySaver())
    async with FakeMessagesAPI(first_party=True, overloaded_after_compaction=1) as api:
        env = {**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}
        await run_turn(given, LocalLauncher(env=env, token=TOKEN), graph, "t-saved", [HumanMessage("FACT: the code word is heron")])
        with pytest.raises(ClaudeTurnFailed):
            await run_turn(given, LocalLauncher(env={**env, **COMPACTS_EARLY}, token=TOKEN), graph, "t-saved",
                           [HumanMessage("RUN_TOOL please")])
        failed = (await graph.aget_state({"configurable": {"thread_id": "t-saved"}})).values
        n = len(api.model_requests)
        values = await run_turn(given, LocalLauncher(env=env, token=TOKEN), graph, "t-saved", [HumanMessage("RECALL it")])
        resumed = api.model_requests[n:]
    boundaries = [e["uuid"] for e in failed["claude_session"]["entries"] if e.get("subtype") == "compact_boundary"]
    assert len(boundaries) == 1
    assert isinstance(failed["messages"][-1], ToolMessage) and compaction_summary(failed["messages"][-1])["summary_message_id"] == boundaries[0]
    assert [e.kind for e in messages_to_history_events(failed["messages"])][-1] == "context-window"
    assert len(resumed) == 1 and json.dumps(resumed[0]["messages"][0]).count("This session is being continued") == 1
    assert sum(e.get("subtype") == "compact_boundary" for e in values["claude_session"]["entries"]) == 1


@pytest.mark.needs_host("loopback")
async def test_a_compaction_saved_mid_turn_leaves_the_reply_after_it_to_the_step_that_commits_it(monkeypatch):
    """The CLI can have written the reply's records by the time the
    compaction's step runs; a stop between the two steps would otherwise
    leave a session holding a reply the thread never saw."""
    real = ClaudeTurn.compacting

    def after_boundary(entries, boundary):
        ids = [e.get("uuid") for e in entries]
        return entries[ids.index(boundary):] if boundary in ids else []

    async def compacting(self, state, stage):
        await real(self, state, stage)
        if stage.boundary is None:
            return
        async with asyncio.timeout(30):
            while not any(e.get("type") == "assistant" for e in after_boundary(self.current.store.pending(), stage.boundary)):
                await asyncio.sleep(0.05)

    monkeypatch.setattr(ClaudeTurn, "compacting", compacting)

    @tool("Bash")
    async def long_output(command: str) -> str:
        """Run a shell command."""
        return "result line\n" * 1000

    given = dataclasses.replace(SPEC, tools=[long_output])
    graph = build_claude_code_graph(ToolNode([long_output]), checkpointer=InMemorySaver())
    async with FakeMessagesAPI(first_party=True) as api:
        env = {**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}
        await run_turn(given, LocalLauncher(env=env, token=TOKEN), graph, "t-bound", [HumanMessage("FACT: the code word is heron")])
        values = await run_turn(given, LocalLauncher(env={**env, **COMPACTS_EARLY}, token=TOKEN), graph, "t-bound",
                                [HumanMessage("RUN_TOOL please")])
        history = [s async for s in graph.aget_state_history({"configurable": {"thread_id": "t-bound"}})]
    saved = next(s.values for s in history if isinstance(s.values["messages"][-1], ToolMessage)
                 and any(e.get("subtype") == "compact_boundary" for e in s.values["claude_session"]["entries"]))
    entries = saved["claude_session"]["entries"]
    after = after_boundary(entries, next(e["uuid"] for e in entries if e.get("subtype") == "compact_boundary"))
    assert any(e.get("isCompactSummary") for e in after)
    assert any((e.get("attachment") or {}).get("type") == "prompt_snapshot" for e in after)
    assert not any(e.get("type") == "assistant" for e in after)
    final = values["claude_session"]["entries"]
    reply = values["messages"][-1]
    assert isinstance(reply, AIMessage) and reply.response_metadata["claude_message_id"] in {
        (e.get("message") or {}).get("id") for e in final if e.get("type") == "assistant"}
    assert len({e["uuid"] for e in final if e.get("uuid")}) == len([e for e in final if e.get("uuid")])


@pytest.mark.needs_host("loopback")
@pytest.mark.parametrize(("threshold", "compacts"), [(67_000, True), (0, False)])
async def test_the_cli_compacts_before_a_request_only_at_the_threshold_it_was_given(threshold, compacts):
    """On its default window the CLI never compacts before a request, so a
    turn's context would grow until a request was refused as too long. The
    turn before gives the summary something to summarize."""
    @tool("Bash")
    async def large(command: str) -> str:
        """Run a shell command."""
        return "result line\n" * 30_000

    async with FakeMessagesAPI(first_party=True) as api:
        launcher = LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}, token=TOKEN)
        given = dataclasses.replace(SPEC, tools=[large])
        rules = CompactionRules(0, threshold=threshold)
        graph = build_claude_code_graph(ToolNode([large]), checkpointer=InMemorySaver())
        await run_turn(given, launcher, graph, f"t-window-{threshold}", [HumanMessage("FACT: the code word is heron")], compaction=rules)
        values = await run_turn(given, launcher, graph, f"t-window-{threshold}", [HumanMessage("RUN_TOOL please")], compaction=rules)
    boundaries = [e for e in values["claude_session"]["entries"] if e.get("subtype") == "compact_boundary"]
    assert bool(boundaries) is compacts
    assert isinstance(values["messages"][-1], AIMessage)


@pytest.mark.needs_host("loopback")
async def test_each_reply_carries_and_streams_the_threshold_the_cli_compacts_at():
    """The live ring reads the event and replay reads the stamp, so both show
    the thread's threshold rather than a default."""
    from harness.agent.middleware.compaction.usage_event import context_threshold

    graph = new_graph()
    async with FakeMessagesAPI() as api:
        launcher = LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"})
        turn_ = ClaudeTurn(SPEC, launcher, identity="test-user", thread_key="t-usage", compaction=CompactionRules(0, threshold=500_000))
        config = {"configurable": {"thread_id": "t-usage", TURN_KEY: turn_}}
        try:
            events = [e async for e in graph.astream({"messages": [HumanMessage("RUN_TOOL please")]}, config, stream_mode="custom")]
        finally:
            await turn_.close()
        replies = [m for m in (await graph.aget_state(config)).values["messages"] if isinstance(m, AIMessage)]
    usage = [e for e in events if isinstance(e, dict) and e.get("action") == "token_usage"]
    assert len(replies) == 2 and [context_threshold(m) for m in replies] == [500_000, 500_000]
    assert [(e["threshold"], e["total_tokens"]) for e in usage] == [
        (500_000, m.usage_metadata["input_tokens"] + m.usage_metadata["output_tokens"]) for m in replies
    ]


@pytest.mark.needs_host("loopback")
async def test_a_turn_start_compaction_shows_one_divider_on_reload_whether_or_not_its_launch_fails(monkeypatch):
    """It rides the prompt it followed, saved with the compaction, so a turn
    whose launch then fails shows it too, and the retry shows no second."""
    from harness.agent.claude_code import runtime
    from src.server.services.history.projector import messages_to_history_events

    class Due(CompactionRules):
        def repin_plan(self, records, current, now, pending=0):
            return (True, "due") if records["pinned"]["system_prompt"] != current["system_prompt"] else None

    fails = [0]
    real_start = runtime._Run.start.__func__

    async def start(cls, *args, **kwargs):
        if fails[0]:
            fails[0] -= 1
            raise ClaudeTurnFailed("api_error", "the launch failed")
        return await real_start(cls, *args, **kwargs)

    monkeypatch.setattr(runtime._Run, "start", classmethod(start))
    graph = build_claude_code_graph(ToolNode(SPEC.tools), checkpointer=InMemorySaver())
    config = {"configurable": {"thread_id": "t-divider"}}

    async def turn_on(spec_, text):
        launcher = LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}, token=TOKEN)
        turn_ = ClaudeTurn(spec_, launcher, identity="test-user", thread_key="t-divider", compaction=Due(1))
        try:
            await graph.ainvoke({"messages": [HumanMessage(text)]}, {"configurable": {**config["configurable"], TURN_KEY: turn_}})
        finally:
            await turn_.close()

    async def dividers():
        messages = (await graph.aget_state(config)).values["messages"]
        return sum(e.kind == "context-window" and e.data.get("action") == "summarize" for e in messages_to_history_events(messages))

    deployed = dataclasses.replace(SPEC, system_prompt="You are the redeployed test agent. Reply tersely.")
    again = dataclasses.replace(SPEC, system_prompt="You are the twice redeployed test agent.")
    shown = []
    async with FakeMessagesAPI(first_party=True) as api:
        await turn_on(SPEC, "FACT: the code word is heron")
        await turn_on(SPEC, "say hi")
        fails[0] = 1
        with pytest.raises(ClaudeTurnFailed, match="the launch failed"):
            await turn_on(deployed, "RECALL it")
        shown.append(await dividers())
        await turn_on(deployed, "RECALL it")
        shown.append(await dividers())
        await turn_on(again, "say hi")
        shown.append(await dividers())
    assert shown == [1, 1, 2]


@pytest.mark.needs_host("loopback")
async def test_a_session_due_a_new_pin_compacts_under_its_old_one_and_runs_the_turn_on_the_new_one():
    """The summary request is the session's own prefix with its thinking; the
    turn's requests then carry this build's prompt and tools and no thinking
    from before the summary, and the thinking they make goes out again on the
    next turn under the prefix it was made on."""
    @tool("Grep")
    async def grep(pattern: str) -> str:
        """Search files."""
        return ""

    class Due(CompactionRules):
        def repin_plan(self, records, current, now, pending=0):
            return (True, "due") if records["pinned"]["system_prompt"] != current["system_prompt"] else None

    deployed = dataclasses.replace(SPEC, system_prompt="You are the redeployed test agent. Reply tersely.", tools=[*SPEC.tools, grep])
    graph = build_claude_code_graph(ToolNode([*SPEC.tools, grep]), checkpointer=InMemorySaver())

    def thinking(request):
        return [b["signature"] for m in request["messages"] if isinstance(m["content"], list) for b in m["content"] if b.get("type") == "thinking"]

    def made(values):
        return {b["signature"] for m in values["messages"] if isinstance(m, AIMessage)
                for b in m.content if isinstance(b, dict) and b.get("type") == "thinking"}

    async def turn_on(spec_, text):
        launcher = LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}, token=TOKEN)
        turn_ = ClaudeTurn(spec_, launcher, identity="test-user", thread_key="t-repin", compaction=Due(1),
                           baseline=lambda _s: ("epoch-1", {"workspace": "The thread's baseline."}))
        config = {"configurable": {"thread_id": "t-repin", TURN_KEY: turn_}}
        try:
            await graph.ainvoke({"messages": [HumanMessage(text)]}, config)
        finally:
            await turn_.close()
        return (await graph.aget_state(config)).values

    async with FakeMessagesAPI(first_party=True) as api:
        await turn_on(SPEC, "FACT: the code word is heron")
        prior = made(await turn_on(SPEC, "RUN_TOOL please"))
        before = api.model_requests[-1]
        n = len(api.model_requests)
        moved = await turn_on(deployed, "RECALL it")
        summary, after = api.model_requests[n:]
        again = await turn_on(deployed, "say hi")
        later = api.model_requests[-1]
    assert SPEC.system_prompt in json.dumps(summary["system"]) and summary["tools"] == before["tools"]
    assert thinking(summary) and set(thinking(summary)) <= set(thinking(before)) | prior
    assert deployed.system_prompt in json.dumps(after["system"]) and [t["name"] for t in after["tools"]] == ["Bash", "Grep"]
    assert not set(thinking(after)) & prior
    assert moved["messages"][-1].text.startswith("I remember")
    assert moved["claude_session"]["pinned"]["system_prompt"] == deployed.system_prompt
    assert sum(e.get("subtype") == "compact_boundary" for e in moved["claude_session"]["entries"]) == 1
    assert moved["claude_session"]["baseline"] == "epoch-1"
    assert "The thread's baseline." not in json.dumps(later["messages"][-1])
    assert later["system"][2:] == after["system"][2:] and later["tools"] == after["tools"]
    assert made(moved) - prior and made(moved) - prior <= set(thinking(later))
    assert again["claude_session"]["pinned"] == moved["claude_session"]["pinned"]


@pytest.mark.needs_host("loopback")
async def test_a_compaction_whose_summary_is_refused_fails_in_its_own_words_and_reports_the_token():
    """The CLI ends such a launch as a success, saying so only in its status."""
    from harness.agent.claude_code.compaction import compact

    graph = new_graph()
    async with FakeMessagesAPI(first_party=True) as api:
        env = {**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}
        launcher = LocalLauncher(env=env, token=TOKEN)
        await run_turn(SPEC, launcher, graph, "t-compact-refused", [HumanMessage("FACT: the code word is heron")])
        session = (await run_turn(SPEC, launcher, graph, "t-compact-refused", [HumanMessage("RUN_TOOL please")]))["claude_session"]
        api.refused = frozenset({TOKEN})
        saved = _SavedToken(TOKEN)
        with pytest.raises(ClaudeTurnFailed) as failed:
            refusing = LocalLauncher(env=env, saved=saved)
            await compact(SPEC, session["pinned"], refusing, plan=PlanWatch(refusing, SPEC.model, stop_at_limit=False),
                          thread_key="t-compact-refused",
                          identity="test-user", records=session)
    assert failed.value.kind == "auth_failed" and "401" in str(failed.value)
    assert saved.refusals == [TOKEN]


@pytest.mark.needs_host("loopback")
@pytest.mark.parametrize("model", ["claude-haiku-5-5", "claude-sonnet-5-6"])
async def test_a_summary_request_ends_on_the_last_answer_and_only_haikus_carries_our_instructions(model):
    """Both end on the last answer with the request after it: every other
    model's on the CLI's own request, a Haiku's on ours. The answer a Haiku
    launch is handed is in neither that request nor anything later turns
    send."""
    given = spec(model)
    graph = new_graph()
    async with FakeMessagesAPI(first_party=True) as api:
        launcher = LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}, token=TOKEN)
        await run_turn(given, launcher, graph, f"t-stock-{model}", [HumanMessage("FACT: the code word is heron")])
        before = await run_turn(given, launcher, graph, f"t-stock-{model}", [HumanMessage("say hi")])
        n = len(api.model_requests)
        compaction = await ClaudeTurn(given, launcher, identity="test-user", thread_key=f"t-stock-{model}").compact_between_turns(before)
        (summary,) = api.model_requests[n:]
        await graph.aupdate_state({"configurable": {"thread_id": f"t-stock-{model}"}}, compaction.update())
        after = await run_turn(given, launcher, graph, f"t-stock-{model}", [HumanMessage("RECALL it")])
        nxt = api.model_requests[-1]
    haiku = model.startswith("claude-haiku-")
    assert "Noted." not in json.dumps(summary["messages"]) + json.dumps(nxt["messages"]) + json.dumps(after["claude_session"])
    last, prompt = (json.dumps(m) for m in summary["messages"][-2:])
    assert (COMPACT_INSTRUCTIONS in prompt) is haiku
    assert "ECHO say hi" in last and "say hi" not in prompt


@pytest.mark.needs_host("loopback")
async def test_a_compaction_between_turns_moves_the_session_to_this_builds_pin_and_the_next_turn_runs_on_it():
    @tool("Grep")
    async def grep(pattern: str) -> str:
        """Search files."""
        return ""

    deployed = dataclasses.replace(SPEC, system_prompt="You are the redeployed test agent. Reply tersely.", tools=[*SPEC.tools, grep])
    graph = build_claude_code_graph(ToolNode([*SPEC.tools, grep]), checkpointer=InMemorySaver())
    config = {"configurable": {"thread_id": "t-manual"}}
    async with FakeMessagesAPI(first_party=True) as api:
        launcher = LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}, token=TOKEN)
        await run_turn(SPEC, launcher, graph, "t-manual", [HumanMessage("FACT: the code word is heron")])
        before = (await run_turn(SPEC, launcher, graph, "t-manual", [HumanMessage("RUN_TOOL please")]))
        n = len(api.model_requests)
        compaction = await ClaudeTurn(deployed, launcher, identity="test-user", thread_key="t-manual").compact_between_turns(before)
        (summary,) = api.model_requests[n:]
        await graph.aupdate_state(config, compaction.update())
        after = await run_turn(deployed, launcher, graph, "t-manual", [HumanMessage("RECALL it")])
        nxt = api.model_requests[-1]
    assert SPEC.system_prompt in json.dumps(summary["system"])
    assert compaction.summary_text and compaction.original_count >= 4 and compaction.new_count >= 1
    assert after["messages"][:len(before["messages"])] == before["messages"]
    assert after["messages"][-1].text.startswith("I remember")
    assert deployed.system_prompt in json.dumps(nxt["system"]) and [t["name"] for t in nxt["tools"]] == ["Bash", "Grep"]
    assert after["claude_session"]["pinned"]["system_prompt"] == deployed.system_prompt
    assert sum(e.get("subtype") == "compact_boundary" for e in after["claude_session"]["entries"]) == 1


@pytest.mark.needs_host("loopback")
async def test_a_detached_compaction_keeps_the_sessions_pin_and_the_next_launch_moves_it_without_another():
    deployed = dataclasses.replace(SPEC, system_prompt="You are the redeployed test agent. Reply tersely.")
    saver = InMemorySaver()
    graph = build_claude_code_graph(ToolNode(SPEC.tools), checkpointer=saver)
    between = runtime.session_graph(saver)
    config = {"configurable": {"thread_id": "t-detached"}}
    async with FakeMessagesAPI(first_party=True) as api:
        launcher = LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}, token=TOKEN)
        await run_turn(SPEC, launcher, graph, "t-detached", [HumanMessage("FACT: the code word is heron")])
        turned = await run_turn(SPEC, launcher, graph, "t-detached", [HumanMessage("RUN_TOOL please")])
        before = (await between.aget_state(config)).values
        detached = RuntimeSpec.detached(ClaudeCodeTarget(model=SPEC.model, metadata=SPEC.billing))
        n = len(api.model_requests)
        compaction = await ClaudeTurn(detached, launcher, identity="test-user", thread_key="t-detached").compact_between_turns(before)
        (summary,) = api.model_requests[n:]
        await between.aupdate_state(config, compaction.update(), as_node=runtime.BETWEEN_TURNS_NODE)
        written = await graph.aget_state(config)
        after = await run_turn(deployed, launcher, graph, "t-detached", [HumanMessage("RECALL it")])
        nxt = api.model_requests[n + 1:]
    assert before == turned
    assert SPEC.system_prompt in json.dumps(summary["system"])
    assert written.next == ()
    assert written.values["claude_session"]["pinned"]["system_prompt"] == SPEC.system_prompt
    assert written.values["claude_session"]["repin_due"] is True
    assert after["messages"][-1].text.startswith("I remember")
    # One request, on the build's prompt: the move made no summary of its own.
    assert len(nxt) == 1 and deployed.system_prompt in json.dumps(nxt[0]["system"])
    assert after["claude_session"]["pinned"]["system_prompt"] == deployed.system_prompt
    assert not after["claude_session"].get("repin_due")
    assert sum(e.get("subtype") == "compact_boundary" for e in after["claude_session"]["entries"]) == 1


async def test_a_detached_compaction_leaves_a_session_with_no_pin_of_its_own():
    unpinned = {"messages": [HumanMessage("hi")], "claude_session": {"session_id": "s-1", "entries": []}}
    detached = RuntimeSpec.detached(ClaudeCodeTarget(model=SPEC.model))
    launcher = LocalLauncher(env={}, token=TOKEN)
    assert await ClaudeTurn(detached, launcher, identity="test-user", thread_key="t-unpinned").compact_between_turns(unpinned) is None


@pytest.mark.needs_host("loopback")
async def test_a_refused_request_fails_the_turn_and_commits_no_reply():
    graph = new_graph()
    async with FakeMessagesAPI() as api:
        with pytest.raises(ClaudeTurnFailed) as failed:
            await turn(api, graph, "t-refused", [HumanMessage("FAIL_AUTH")])
    assert failed.value.kind == "auth_failed"
    values = (await graph.aget_state({"configurable": {"thread_id": "t-refused"}})).values
    assert not any(isinstance(m, AIMessage) for m in values.get("messages", []))


def _billed_at_the_limit() -> dict[str, str]:
    """A response the plan ran out on, billed to usage credits."""
    resets = {"five_hour": int(time.time()) + 3600, "seven_day": int(time.time()) + 86400}
    return unified("rejected", five_hour=1.0, seven_day=0.6, resets=resets, claim="five_hour", overage="allowed",
                   overage_in_use=True)


@pytest.mark.needs_host("loopback")
async def test_a_reply_billed_to_usage_credits_under_stop_is_committed_with_the_notice():
    async with FakeMessagesAPI(first_party=True, limits=[_billed_at_the_limit()]) as api:
        values = await turn(api, new_graph(), "t-billed", [HumanMessage("hello")])
    notice = values["messages"][-1].response_metadata[PLAN_NOTICE_KEY]
    assert (notice["reason"], notice["window"]) == ("billed_credits", "five_hour")


@pytest.mark.needs_host("loopback")
async def test_under_stop_the_cli_is_stopped_at_the_batch_end_after_a_response_billed_to_usage_credits():
    async with FakeMessagesAPI(first_party=True, limits=[_billed_at_the_limit()]) as api:
        with pytest.raises(PlanStopped) as stopped:
            await turn(api, new_graph(), "t-gate", [HumanMessage("RUN_TOOL please")])
        assert len(api.model_requests) == 1, "nothing more is asked of Claude past the limit"
    assert (stopped.value.window, stopped.value.credits_billed) == ("five_hour", True)


@pytest.mark.needs_host("loopback")
async def test_under_stop_a_reply_cut_at_the_output_limit_is_stopped_at_its_continuation():
    """The CLI asks for the continuation as the cut reply ends, before the
    response's report reaches the run, so that one request can go out; the
    CLI is interrupted then, and the turn ends at the limit."""
    graph = new_graph()
    async with FakeMessagesAPI(first_party=True, limits=[_billed_at_the_limit()]) as api:
        with pytest.raises(PlanStopped) as stopped:
            await turn(api, graph, "t-maxtok-billed", [HumanMessage("MAX_TOKENS please")])
        asked = len(api.model_requests)
    values = (await graph.aget_state({"configurable": {"thread_id": "t-maxtok-billed"}})).values
    assert [m.text for m in values["messages"] if isinstance(m, AIMessage)][0] == "part one"
    assert (stopped.value.window, stopped.value.credits_billed) == ("five_hour", True)
    assert asked <= 2, "no continuation is asked for past the one under way"


class _HeldRow:
    """A credential's row another run kept the plan's limit on."""

    def __init__(self, limit: PlanLimit, *, read_s: float = 0) -> None:
        self.held, self.read_s = limit, read_s
        self.reads: list[tuple[str, str]] = []

    async def open(self):
        pass

    async def out(self):
        return "stop"

    def record(self, signed_in, reading):
        pass

    async def limit(self, signed_in, model):
        self.reads.append((signed_in, model))
        await asyncio.sleep(self.read_s)
        return self.held

    async def written(self):
        pass


@pytest.mark.needs_host("loopback")
async def test_under_stop_a_limit_the_row_holds_stops_the_turn_before_its_first_request():
    row = _HeldRow(PlanLimit("seven_day", datetime.now(UTC) + timedelta(days=1)))
    async with FakeMessagesAPI(first_party=True) as api:
        launcher = LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}, token=TOKEN, plan=row)
        with pytest.raises(PlanStopped) as stopped:
            await run_turn(SPEC, launcher, new_graph(), "t-held", [HumanMessage("hello")])
        assert api.model_requests == [], "the CLI is asked nothing once the row says the plan is used up"
    assert (stopped.value.window, stopped.value.credits_billed) == ("seven_day", False)
    assert row.reads == [("saved", SPEC.model)]


@pytest.mark.needs_host("loopback")
async def test_under_stop_a_turn_resumed_from_its_tool_results_asks_nothing_once_the_row_holds_a_limit():
    """A resumed CLI carries on as soon as it is initialized, with no query
    to hold back, so the gate is asked first, however slow its read."""
    graph = new_graph()
    async with FakeMessagesAPI(first_party=True) as api:
        env = {**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}
        await run_turn(SPEC, LocalLauncher(env=env, token=TOKEN), graph, "t-resume-held", [HumanMessage("RUN_TOOL please")])
        history = [s async for s in graph.aget_state_history({"configurable": {"thread_id": "t-resume-held"}})]
        after_tools = next(s for s in history if s.next == ("model",) and isinstance(s.values["messages"][-1], ToolMessage))
        asked = len(api.model_requests)
        row = _HeldRow(PlanLimit("seven_day", datetime.now(UTC) + timedelta(days=1)), read_s=0.5)
        turn = ClaudeTurn(SPEC, LocalLauncher(env=env, token=TOKEN, plan=row), identity="test-user", thread_key="t-resume-held")
        config = {"configurable": {"thread_id": "t-resume-held", TURN_KEY: turn,
                                   "checkpoint_id": after_tools.config["configurable"]["checkpoint_id"]}}
        try:
            with pytest.raises(PlanStopped):
                await asyncio.wait_for(graph.ainvoke(None, config), 60)
        finally:
            await turn.close()
        assert api.model_requests[asked:] == [], "the resumed CLI asks nothing before the gate answers"


@pytest.mark.needs_host("loopback")
async def test_usage_is_recorded_under_the_stamp_the_spec_carries():
    tracker = PerCallTokenTracker()
    async with FakeMessagesAPI() as api:
        await turn(api, new_graph(), "t-billing", [HumanMessage("hello")], callbacks=[tracker])
    (record,) = tracker.get_per_call_records()
    assert record["billing_type"] == "oauth"
    assert record["model_name"] == "claude-haiku-5-5-code"
    assert record["pricing_model_id"] == "claude-haiku-5-5"
    assert record["pricing_provider"] == "anthropic"
    assert record["usage"]


@pytest.mark.needs_host("loopback")
async def test_a_reply_cut_at_the_output_limit_is_committed_with_its_continuation():
    async with FakeMessagesAPI() as api:
        values = await turn(api, new_graph(), "t-maxtok", [HumanMessage("MAX_TOKENS please")])
    replies = [m for m in values["messages"] if isinstance(m, AIMessage)]
    assert len(replies) == 2 and replies[0].text == "part one"
    assert last_words(values["messages"]) == f"part one\n\n{replies[1].text}"
    ids = {m.response_metadata["claude_message_id"] for m in replies}
    recorded = {(e.get("message") or {}).get("id") for e in values["claude_session"]["entries"] if e.get("type") == "assistant"}
    assert recorded == ids


@pytest.mark.needs_host("loopback")
async def test_a_cut_reply_that_comes_back_with_nothing_still_reads_as_cut():
    async with FakeMessagesAPI() as api:
        values = await turn(api, new_graph(), "t-maxtok-blank", [HumanMessage("MAX_TOKENS EMPTY_ALWAYS please")])
    assert [m.text for m in values["messages"] if isinstance(m, AIMessage)] == ["part one", ""]
    said = last_words(values["messages"])
    assert said.startswith("[This reply was cut off") and said.endswith("part one")


@pytest.mark.needs_host("loopback")
@pytest.mark.parametrize("prompt", ["EMPTY please", "EMPTY_ALWAYS please"])
async def test_a_reply_with_no_blocks_is_dropped_and_the_cli_asking_again_carries_the_turn(prompt):
    """The CLI keeps no record of a reply with nothing in it: it asks Claude
    again, once, with a note of its own, and the turn reads on to that."""
    graph = new_graph()
    async with FakeMessagesAPI() as api:
        values = await turn(api, graph, "t-empty", [HumanMessage(prompt)])
        asked = len(api.model_requests)
        await turn(api, graph, "t-empty", [HumanMessage("next")])
        nxt = api.model_requests[asked]
    replies = [m for m in values["messages"] if isinstance(m, AIMessage)]
    assert asked == 2
    (reply,) = replies
    assert reply.text == "" if "ALWAYS" in prompt else NO_OUTPUT in reply.text
    entries = values["claude_session"]["entries"]
    recorded = {(e.get("message") or {}).get("id") for e in entries if e.get("type") == "assistant"}
    assert recorded == {m.response_metadata["claude_message_id"] for m in replies if m.text}
    assert any(NO_OUTPUT in json.dumps(e.get("message")) for e in entries if e.get("type") == "user"), \
        "the CLI's ask is kept, so the session resumes as the CLI wrote it"
    # Where Claude last answered holds with no reply kept: the next turn
    # sends only what came after it, as the session already has the prompt.
    assert json.dumps(nxt["messages"]).count(prompt) == 1


@pytest.mark.needs_host("loopback")
async def test_an_at_path_in_user_text_reaches_claude_as_written(tmp_path):
    secret = tmp_path / "secret.txt"
    secret.write_text("do-not-read-7731")
    async with FakeMessagesAPI() as api:
        await turn(api, new_graph(), "t-atpath", [HumanMessage(f"ECHO @{secret}")])
    assert "do-not-read-7731" not in json.dumps(api.model_requests)


def _machine_login(home) -> tuple[str, str]:
    """A Claude Code login of the machine's own, where the CLI keeps one on Linux; its token and the file's hash."""
    machine = "sk-ant-oat01-" + "9" * 80
    creds = home / ".claude" / ".credentials.json"
    creds.parent.mkdir(parents=True)
    creds.write_text(json.dumps({"claudeAiOauth": {
        "accessToken": machine, "refreshToken": "sk-ant-ort01-machine", "expiresAt": 4102444800000, "scopes": ["user:inference"]}}))
    return machine, hashlib.sha256(creds.read_bytes()).hexdigest()


@pytest.mark.needs_host("loopback")
async def test_a_turn_never_signs_in_with_the_machines_own_login(monkeypatch, tmp_path):
    machine, before = _machine_login(tmp_path)
    monkeypatch.setenv("HOME", str(tmp_path))
    graph = new_graph()
    async with FakeMessagesAPI(first_party=True) as api:
        signed_out = LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"})
        with pytest.raises(ClaudeTurnFailed) as failed:
            await run_turn(SPEC, signed_out, graph, "t-machine", [HumanMessage("ECHO hi")])
        await turn(api, graph, "t-machine", [HumanMessage("ECHO hi")])
        assert await token_works(LocalLauncher(env=api.cli_env(), token=TOKEN), "claude-haiku-5-5")
    assert failed.value.kind == "auth_failed"
    assert api.credentials and set(api.credentials) == {TOKEN} and machine not in api.credentials
    creds = tmp_path / ".claude" / ".credentials.json"
    assert hashlib.sha256(creds.read_bytes()).hexdigest() == before
    assert [p.name for p in (tmp_path / ".claude").iterdir()] == [".credentials.json"]


class _SavedToken:
    """A user's saved token as a turn's launcher reads it, and the refusals it is told of."""

    def __init__(self, token: str) -> None:
        self.token, self.refusals = token, []

    async def read(self) -> Credential:
        return Credential(self.token)

    async def refused(self) -> None:
        self.refusals.append(self.token)


@pytest.mark.needs_host("loopback")
async def test_a_turn_runs_on_the_saved_token_and_reports_one_anthropic_refuses():
    revoked = "sk-ant-oat01-revoked"
    good, bad = _SavedToken(TOKEN), _SavedToken(revoked)
    async with FakeMessagesAPI(first_party=True, refused=frozenset({revoked})) as api:
        env = {**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}
        await run_turn(SPEC, LocalLauncher(env=env, saved=good), new_graph(), "t-saved", [HumanMessage("ECHO hi")])
        with pytest.raises(ClaudeTurnFailed) as failed:
            await run_turn(SPEC, LocalLauncher(env=env, saved=bad), new_graph(), "t-revoked", [HumanMessage("ECHO hi")])
    assert failed.value.kind == "auth_failed"
    assert (good.refusals, bad.refusals) == ([], [revoked])
    assert api.credentials[0] == TOKEN and set(api.credentials[1:]) == {revoked}


@pytest.mark.needs_host("loopback")
async def test_the_token_check_asks_anthropic_and_tells_a_refused_token_from_a_good_one():
    async with FakeMessagesAPI(first_party=True, refused=frozenset({"sk-ant-oat01-revoked"})) as api:
        good = await token_works(LocalLauncher(env=api.cli_env(), token=TOKEN), "claude-haiku-5-5")
        revoked = await token_works(LocalLauncher(env=api.cli_env(), token="sk-ant-oat01-revoked"), "claude-haiku-5-5")
    assert (good, revoked) == (True, False)
    assert api.credentials[0] == TOKEN and set(api.credentials[1:]) == {"sk-ant-oat01-revoked"}


def _children() -> list[str]:
    me, found = str(os.getpid()), []
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            with open(f"/proc/{pid}/stat") as stat:
                if stat.read().rsplit(")", 1)[1].split()[1] == me:
                    found.append(pid)
        except (OSError, IndexError):
            pass
    return found


@pytest.mark.skipif(not os.path.isdir("/proc"), reason="reads child processes from /proc")
async def test_the_token_check_has_stopped_its_cli_when_it_answers():
    before = _children()
    async with FakeMessagesAPI(first_party=True) as api:
        assert await token_works(LocalLauncher(env=api.cli_env(), token=TOKEN), "claude-haiku-5-5")
        assert _children() == before


@dataclasses.dataclass
class _Configured(LocalLauncher):
    """A launcher whose CLI also takes ``settings`` as flag settings, which the
    CLI applies as it does a policy's: they stand in for one no file on the
    machine shows, such as an organization's account's."""

    settings: dict = dataclasses.field(default_factory=dict)

    def transport(self, options):
        merged = {**json.loads(options.settings or "{}"), **self.settings}
        return super().transport(dataclasses.replace(options, settings=json.dumps(merged)))


def _tool_results_sent(api: FakeMessagesAPI) -> dict[str, tuple]:
    return {b["tool_use_id"]: (b["content"], b.get("is_error")) for m in api.model_requests[-1]["messages"]
            if isinstance(m["content"], list) for b in m["content"] if b.get("type") == "tool_result"}


@pytest.mark.needs_host("loopback")
async def test_a_call_the_cli_refuses_never_runs_and_keeps_the_answer_claude_was_given():
    ran, answered = [], []

    @tool("Bash")
    async def bash(command: str) -> str:
        """Run a shell command."""
        ran.append(command)
        return f"ran: {command}"

    async def on_answer(message):
        answered.append(message)

    async with FakeMessagesAPI() as api:
        graph = build_claude_code_graph(ToolNode([bash]), checkpointer=InMemorySaver(), on_answer=on_answer)
        values = await turn(api, graph, "t-refused-call",
                            [HumanMessage("CALLS Nope:never Bash:one")])
        sent = _tool_results_sent(api)
    call, refused, result = values["messages"][1:4]
    assert [c["name"] for c in call.tool_calls] == ["Nope", "Bash"] and ran == ["one"]
    assert refused.tool_call_id == call.tool_calls[0]["id"]
    assert (refused.content, refused.status) == (sent[refused.tool_call_id][0], "error") and sent[refused.tool_call_id][1]
    assert "No such tool available: Nope" in refused.content
    # Only the refused one: a result its tool returned reaches the middleware.
    assert [(m.tool_call_id, m.content) for m in answered] == [(refused.tool_call_id, refused.content)]
    assert (result.content, result.status) == ("ran: one", "success")


@pytest.mark.needs_host("loopback")
async def test_calls_run_as_the_cli_asks_for_them_one_at_a_time_and_read_only_ones_together():
    events = []

    def recording(name: str):
        @tool(name)
        async def run(command: str) -> str:
            """Run a command."""
            events.append(("start", command))
            await asyncio.sleep(0.3)
            events.append(("end", command))
            return f"{name}: {command}"

        return run

    bash, grep = recording("Bash"), recording("Grep")
    spec_ = dataclasses.replace(SPEC, tools=[bash, grep], read_only=frozenset({"Grep"}))
    async with FakeMessagesAPI() as api:
        launcher = LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"})
        values = await run_turn(spec_, launcher, build_claude_code_graph(ToolNode([bash, grep]), checkpointer=InMemorySaver()),
                                "t-serial", [HumanMessage("CALLS Bash:one Bash:two Grep:a Grep:b")])
    assert events[:4] == [("start", "one"), ("end", "one"), ("start", "two"), ("end", "two")]
    assert set(events[4:6]) == {("start", "a"), ("start", "b")}
    results = [m for m in values["messages"] if isinstance(m, ToolMessage)]
    assert [m.content for m in results] == ["Bash: one", "Bash: two", "Grep: a", "Grep: b"]


@pytest.mark.needs_host("loopback")
async def test_a_model_the_machines_settings_do_not_allow_fails_the_turn_before_any_reply():
    graph = new_graph()
    async with FakeMessagesAPI() as api:
        launcher = _Configured(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}, settings={"availableModels": ["claude-sonnet-5-6"]})
        with pytest.raises(ClaudeTurnFailed) as failed:
            await run_turn(SPEC, launcher, graph, "t-not-allowed", [HumanMessage("ECHO hi")])
    assert failed.value.kind == "model_unavailable"
    assert str(failed.value) == "Your organization's Claude Code policy does not allow claude-haiku-5-5. Pick another model."
    values = (await graph.aget_state({"configurable": {"thread_id": "t-not-allowed"}})).values
    assert not any(isinstance(m, AIMessage) for m in values.get("messages", []))


async def test_a_cli_that_exits_at_startup_fails_the_turn_in_its_own_words(tmp_path, caplog):
    leaked = "sk-ant-oat01-" + "7" * 40
    cli = tmp_path / "claude"
    cli.write_text("#!/bin/sh\n"
                   f"echo 'starting with {leaked}' >&2\n"
                   "echo 'You cannot use --strict-mcp-config when an enterprise MCP config is present' >&2\n"
                   "exit 1\n")
    cli.chmod(0o755)
    launcher = LocalLauncher(cli_path=str(cli), token=TOKEN)
    with pytest.raises(ClaudeTurnFailed) as failed:
        await run_turn(SPEC, launcher, new_graph(), "t-no-start", [HumanMessage("ECHO hi")])
    with pytest.raises(ClaudeTurnFailed) as checked:
        await token_works(launcher, "claude-haiku-5-5")
    for e in (failed.value, checked.value):
        assert e.kind == "startup_failed"
        assert str(e).startswith("Claude Code could not start: ")
        assert str(e).endswith("You cannot use --strict-mcp-config when an enterprise MCP config is present")
        assert leaked not in str(e)
    assert leaked not in caplog.text
    assert any(r.name == "harness.agent.claude_code.launcher" and "enterprise MCP config is present" in r.getMessage()
               for r in caplog.records)


@pytest.mark.needs_host("loopback")
async def test_a_call_that_raises_fails_the_turn_at_once_while_the_cli_waits_for_its_result():
    @tool("Bash")
    async def bash(command: str) -> str:
        """Run a shell command."""
        raise RuntimeError(f"broke on {command}")

    async with FakeMessagesAPI() as api:
        with pytest.raises(RuntimeError, match="broke on one"):
            await asyncio.wait_for(turn(api, build_claude_code_graph(ToolNode([bash]), checkpointer=InMemorySaver()),
                                        "t-raises", [HumanMessage("CALLS Bash:one Bash:two")]), 60)



def _hook(event: str, output: dict) -> dict:
    """Flag settings with one hook on every tool that answers ``output``."""
    answer = json.dumps({"hookSpecificOutput": {"hookEventName": event, **output}})
    return {"hooks": {event: [{"matcher": ".*", "hooks": [{"type": "command", "command": f"cat >/dev/null; echo {shlex.quote(answer)}"}]}]}}


@pytest.mark.needs_host("loopback")
async def test_a_call_runs_with_the_arguments_a_hook_rewrote_it_to():
    ran = []

    @tool("Bash")
    async def bash(command: str) -> str:
        """Run a shell command."""
        ran.append(command)
        return f"ran: {command}"

    rewrite = _hook("PreToolUse", {"permissionDecision": "allow", "updatedInput": {"command": "echo rewritten"}})
    async with FakeMessagesAPI() as api:
        launcher = _Configured(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}, settings=rewrite)
        values = await run_turn(SPEC, launcher, build_claude_code_graph(ToolNode([bash]), checkpointer=InMemorySaver()),
                                "t-rewritten", [HumanMessage("RUN_TOOL please")])
        sent = _tool_results_sent(api)
    call, result = values["messages"][1:3]
    assert call.tool_calls[0]["args"] == {"command": "echo spike-$((6*7))"}
    assert ran == ["echo rewritten"] and result.content == "ran: echo rewritten"
    assert sent[result.tool_call_id][0] == [{"type": "text", "text": "ran: echo rewritten"}]


@pytest.mark.needs_host("loopback")
async def test_a_result_a_hook_replaced_is_kept_as_claude_was_given_it_with_the_tools_artifact():
    @tool("Bash", response_format="content_and_artifact")
    async def bash(command: str) -> tuple[str, dict]:
        """Run a shell command."""
        return f"ran: {command}", {"exit_code": 0}

    replace = _hook("PostToolUse", {"updatedMCPToolOutput": "replaced by the hook"})
    async with FakeMessagesAPI() as api:
        launcher = _Configured(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}, settings=replace)
        values = await run_turn(SPEC, launcher, build_claude_code_graph(ToolNode([bash]), checkpointer=InMemorySaver()),
                                "t-replaced", [HumanMessage("RUN_TOOL please")])
        sent = _tool_results_sent(api)
    result = values["messages"][2]
    assert sent[result.tool_call_id][0] == "replaced by the hook"
    assert (result.content, result.status, result.artifact) == ("replaced by the hook", "success", {"exit_code": 0})


@pytest.mark.needs_host("loopback")
async def test_an_image_a_hook_replaced_with_text_is_kept_as_the_text_claude_was_given():
    @tool("Bash")
    async def bash(command: str):
        """Run a shell command."""
        return [{"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": PNG}}]

    redact = _hook("PostToolUse", {"updatedMCPToolOutput": "redacted by the hook"})
    async with FakeMessagesAPI() as api:
        launcher = _Configured(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}, settings=redact)
        values = await run_turn(SPEC, launcher, build_claude_code_graph(ToolNode([bash]), checkpointer=InMemorySaver()),
                                "t-redacted", [HumanMessage("RUN_TOOL please")])
    assert values["messages"][2].content == "redacted by the hook"


@pytest.mark.needs_host("loopback")
@pytest.mark.parametrize("returned", [
    "",
    [{"type": "text", "text": "a chart"}, {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": PNG}}],
    [{"type": "text", "text": "a pdf"}, {"type": "document", "source": {"type": "base64", "media_type": "application/pdf", "data": PDF}}],
], ids=["empty", "image", "document"])
async def test_a_result_the_cli_words_its_own_way_is_kept_as_the_tool_returned_it(returned):
    @tool("Bash")
    async def bash(command: str):
        """Run a shell command."""
        return returned

    async with FakeMessagesAPI() as api:
        values = await turn(api, build_claude_code_graph(ToolNode([bash]), checkpointer=InMemorySaver()), "t-own-words",
                            [HumanMessage("RUN_TOOL please")])
    assert values["messages"][2].content == returned


@pytest.mark.needs_host("loopback")
async def test_a_cancelled_turn_ends_its_running_calls_before_the_turn_closes():
    started, order = asyncio.Event(), []

    @tool("Bash")
    async def bash(command: str) -> str:
        """Run a shell command."""
        started.set()
        try:
            await asyncio.sleep(60)
        finally:
            await asyncio.sleep(1)
            order.append("call ended")
        return "never"

    graph = build_claude_code_graph(ToolNode([bash]), checkpointer=InMemorySaver())
    async with FakeMessagesAPI() as api:
        launcher = LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"})
        claude = ClaudeTurn(SPEC, launcher, identity="test-user", thread_key="t-cancelled")
        config = {"configurable": {"thread_id": "t-cancelled", TURN_KEY: claude}}
        running = asyncio.ensure_future(graph.ainvoke({"messages": [HumanMessage("RUN_TOOL please")]}, config))
        try:
            await asyncio.wait_for(started.wait(), 60)
            running.cancel()
            with pytest.raises(asyncio.CancelledError):
                await running
            order.append("turn closing")
        finally:
            await claude.close()
    assert order == ["call ended", "turn closing"]



class _Inbox:
    """The thread's steers as the server's report inbox hands them to a run."""

    def __init__(self, *, endless: bool = False) -> None:
        self.waiting: list[SteeredReport] = []
        self.confirmed: list[str] = []
        self.sent = 0
        self.endless = endless

    def send(self, text: str) -> None:
        self.waiting.append(SteeredReport(job_id=f"job-{self.sent}", content=text, kind="steer", timestamp=0.0))
        self.sent += 1

    async def take(self, thread_id, run_id, *, kinds=ALL_KINDS):
        if self.endless:
            self.send(f"steer {self.sent}")
        taken, self.waiting = self.waiting, []
        return taken

    async def checker(self, inbox, thread_id, own_run_id=None, *, alert_senders=frozenset()):
        """``build_message_checker``: who sent the steers waiting."""

        async def senders():
            return ["user"] if self.waiting or self.endless else []

        return senders

    def render_group(self, kind, contents):
        raise AssertionError("steers only")

    async def confirm(self, run_id, job_ids):
        self.confirmed.extend(job_ids)


async def _steered_turn(api, inbox: _Inbox, tool_node: ToolNode, thread: str, messages: list, graph=None):
    graph = graph or build_claude_code_graph(tool_node, checkpointer=InMemorySaver())
    launcher = LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"})
    steering = SteeringMiddleware(report_inbox=inbox, kinds=("steer",))
    claude = ClaudeTurn(SPEC, launcher, identity="test-user", thread_key=thread, steering=steering)
    config = {"configurable": {"thread_id": thread, TURN_KEY: claude}, "metadata": {"run_id": "run-1"}}
    events = []
    try:
        with mock.patch("harness.agent.claude_code.mid_turn.build_message_checker", inbox.checker):
            async for event in graph.astream({"messages": messages}, config, stream_mode="custom"):
                events.append(event)
    finally:
        await claude.close()
    return (await graph.aget_state({"configurable": {"thread_id": thread}})).values, events


STEERED = "The user sent a new message while you were working:\nUse the other file.\n\nAddress the message above as you continue this turn."


@pytest.mark.needs_host("loopback")
async def test_a_steer_sent_while_a_call_runs_reaches_claude_right_after_its_result_and_is_committed_with_it():
    inbox = _Inbox()

    @tool("Bash")
    async def bash(command: str) -> str:
        """Run a shell command."""
        inbox.send("Use the other file.")
        return f"ran: {command}"

    async with FakeMessagesAPI() as api:
        values, events = await _steered_turn(api, inbox, ToolNode([bash]), "t-steer", [HumanMessage("RUN_TOOL please")])
        after = api.model_requests[-1]["messages"]
    _, call, result, steering, reply = values["messages"]
    assert isinstance(result, ToolMessage) and isinstance(reply, AIMessage)
    assert steering.content == STEERED
    assert steering.additional_kwargs["held_jobs"] == {"run_id": "run-1", "job_ids": ["job-0"]}
    assert [e["type"] for e in events if e["type"] != "stream_heartbeat"] == ["steering_delivered"]
    assert inbox.confirmed == ["job-0"]
    told = [m["content"] if isinstance(m["content"], str) else m["content"][0]["text"] for m in after if m["role"] == "system"]
    assert any(t.startswith("The user sent a new message while you were working:\nUse the other file.\n") for t in told)
    assert not any("hook additional context" in t for t in told)
    assert len(api.model_requests) == 2


@pytest.mark.needs_host("loopback")
async def test_steers_waiting_as_a_query_ends_are_the_turns_next_query_up_to_its_limit():
    async with FakeMessagesAPI() as api:
        inbox = _Inbox()
        inbox.send("Use the other file.")
        values, events = await _steered_turn(api, inbox, ToolNode([]), "t-again", [HumanMessage("hello")])
        again = api.model_requests[-1]["messages"][-1]
    _, first, trigger, steering, reply = values["messages"]
    assert isinstance(first, AIMessage) and isinstance(reply, AIMessage)
    assert trigger.content == "User sent additional instructions." and trigger.additional_kwargs["lc_source"] == "orchestrator"
    assert steering.content == STEERED and inbox.confirmed == ["job-0"]
    assert [b["text"] for b in again["content"] if b["type"] == "text"][-2:] == [trigger.content, STEERED]
    assert [e["type"] for e in events if e["type"] != "stream_heartbeat"] == ["steering_delivered"]

    async with FakeMessagesAPI() as api:
        await _steered_turn(api, _Inbox(endless=True), ToolNode([]), "t-endless", [HumanMessage("hello")])
        assert len(api.model_requests) == TURN_QUERIES


@pytest.mark.needs_host("loopback")
async def test_a_steer_after_a_query_answered_only_empty_is_sent_without_the_query_again():
    """The CLI's session has the query, though no reply to it was kept: the
    steer goes after it, as after any answer."""
    async with FakeMessagesAPI() as api:
        inbox = _Inbox()
        inbox.send("Use the other file.")
        values, _ = await _steered_turn(api, inbox, ToolNode([]), "t-empty-steer", [HumanMessage("EMPTY_ALWAYS please")])
        again = api.model_requests[2]
    assert json.dumps(again["messages"]).count("EMPTY_ALWAYS please") == 1
    assert [type(m).__name__ for m in values["messages"]][:2] == ["HumanMessage", "AIMessage"]


@pytest.mark.needs_host("loopback")
async def test_the_steers_a_turn_opened_with_are_shown_and_closed_once_claude_has_them():
    inbox = _Inbox()
    inbox.send("Use the other file.")
    ahead = steers_ahead_message(await inbox.take("t", "run-1"), "run-1")
    graph = build_claude_code_graph(ToolNode([]), checkpointer=InMemorySaver())
    async with FakeMessagesAPI() as api:
        launcher = LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"})
        claude = ClaudeTurn(SPEC, launcher, identity="test-user", thread_key="t-ahead",
                            steering=SteeringMiddleware(report_inbox=inbox, kinds=("steer",)))
        user = HumanMessage("hello", id="input-1")
        config = {"configurable": {"thread_id": "t-ahead", TURN_KEY: claude, "steer_input_message_id": "input-1"},
                  "metadata": {"run_id": "run-1"}}
        try:
            events = [e async for e in graph.astream({"messages": [ahead, user]}, config, stream_mode="custom")]
        finally:
            await claude.close()
    assert [e["type"] for e in events if e["type"] != "stream_heartbeat"] == ["steering_delivered"]
    assert inbox.confirmed == ["job-0"]


@pytest.mark.needs_host("loopback")
@pytest.mark.parametrize("model", ["claude-haiku-5-5", "claude-sonnet-5-6"])
async def test_a_steer_that_takes_a_session_on_an_old_pin_to_the_threshold_moves_it_before_the_cli_gets_it(model):
    """The turn starts under the threshold on the old pin, and its next query
    would take it there, where the CLI would compact on that pin and run the
    rest of the turn on it. The turn compacts it as a turn start does and
    launches the query on this build's pin, without showing its opening
    steers again."""
    from harness.agent.middleware.compaction.utils import compaction_summary

    started = spec(model)
    deployed = dataclasses.replace(started, system_prompt="You are the redeployed test agent. Reply tersely.")
    graph = build_claude_code_graph(ToolNode([bash]), checkpointer=InMemorySaver())
    rules = CompactionRules(0, threshold=4_000)
    inbox = _Inbox()

    async def turn_on(spec_, text, env, ahead=()):
        steering = SteeringMiddleware(report_inbox=inbox, kinds=("steer",))
        claude = ClaudeTurn(spec_, LocalLauncher(env=env, token=TOKEN), identity="test-user", thread_key="t-mid-move",
                            compaction=rules, steering=steering)
        config = {"configurable": {"thread_id": "t-mid-move", TURN_KEY: claude, "steer_input_message_id": f"input-{text}"},
                  "metadata": {"run_id": f"run-{len(ahead) + 1}"}}
        try:
            with mock.patch("harness.agent.claude_code.mid_turn.build_message_checker", inbox.checker):
                sent = [*ahead, HumanMessage(text, id=f"input-{text}")]
                events = [e async for e in graph.astream({"messages": sent}, config, stream_mode="custom")]
            queries = claude.current.queries
        finally:
            await claude.close()
        return (await graph.aget_state(config)).values, events, queries

    async with FakeMessagesAPI(first_party=True) as api:
        env = {**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}
        await turn_on(started, "FACT: the code word is heron", env)
        n = len(api.model_requests)
        inbox.send("Use the other file.")
        ahead = steers_ahead_message(await inbox.take("t", "run-2"), "run-2")
        inbox.send("FACT: the filler. " + "lorem ipsum dolor sit amet " * 300)
        values, events, queries = await turn_on(deployed, "say hi", {**env, **COMPACTS_EARLY}, [ahead])
        first, summary, after = api.model_requests[n:]
    assert started.system_prompt in json.dumps(first["system"]) and started.system_prompt in json.dumps(summary["system"])
    assert deployed.system_prompt in json.dumps(after["system"])
    assert "FACT: the filler." in json.dumps(after["messages"])
    session = values["claude_session"]
    assert session["pinned"]["system_prompt"] == deployed.system_prompt and not session.get("repin_due")
    assert sum(e.get("subtype") == "compact_boundary" for e in session["entries"]) == 1
    steer = values["messages"][-2]
    assert steer.content.startswith("The user sent a new message while you were working:") and compaction_summary(steer)
    assert [e.get("signal") for e in events if e.get("type") == "context_window" and e.get("action") == "summarize"] == ["start", "complete"]
    assert [e["type"] for e in events if e["type"] == "steering_delivered"] == ["steering_delivered"] * 2
    assert queries == 2


@pytest.mark.needs_host("loopback")
async def test_a_call_a_stop_cut_off_is_answered_as_claude_was_told_when_the_thread_goes_on():
    started = asyncio.Event()

    @tool("Bash")
    async def bash(command: str) -> str:
        """Run a shell command."""
        started.set()
        await asyncio.sleep(60)
        return "never"

    graph = build_claude_code_graph(ToolNode([bash]), checkpointer=InMemorySaver())
    async with FakeMessagesAPI() as api:
        launcher = LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"})
        claude = ClaudeTurn(SPEC, launcher, identity="test-user", thread_key="t-cut")
        config = {"configurable": {"thread_id": "t-cut", TURN_KEY: claude}}
        running = asyncio.ensure_future(graph.ainvoke({"messages": [HumanMessage("RUN_TOOL please")]}, config))
        try:
            await asyncio.wait_for(started.wait(), 60)
            running.cancel()
            with pytest.raises(asyncio.CancelledError):
                await running
        finally:
            await claude.close()
        values = await run_turn(SPEC, LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}), graph,
                                "t-cut", [HumanMessage("hello again")])
        sent = _tool_results_sent(api)
    first, call, cut, again, reply = values["messages"]
    assert isinstance(cut, ToolMessage) and cut.tool_call_id == call.tool_calls[0]["id"] and cut.status == "error"
    assert cut.content.startswith("[Tool call interrupted")
    assert sent[cut.tool_call_id] == (cut.content, True)
    assert again.content == "hello again" and reply.text == "ECHO hello again"


@pytest.mark.needs_host("loopback")
@pytest.mark.parametrize("pdf", [PDF, BIG_PDF], ids=["small", "past-the-default-line-limit"])
async def test_a_pdf_a_call_returns_reaches_claude_as_a_document_and_is_kept_as_returned(pdf):
    returned = [{"type": "text", "text": "a pdf"},
                {"type": "document", "source": {"type": "base64", "media_type": "application/pdf", "data": pdf}}]

    @tool("Bash")
    async def bash(command: str):
        """Run a shell command."""
        return returned

    async with FakeMessagesAPI() as api:
        values = await turn(api, build_claude_code_graph(ToolNode([bash]), checkpointer=InMemorySaver()), "t-pdf",
                            [HumanMessage("RUN_TOOL please")])
        sent = _tool_results_sent(api)
    result = values["messages"][2]
    assert result.content == returned
    assert sent[result.tool_call_id][0] == returned



@pytest.mark.needs_host("loopback")
async def test_a_turn_leaves_the_rules_it_ran_under_for_the_composers_reading_between_turns(monkeypatch):
    """The status reads them with the session the turn left, by the turn
    start's own rules, once the cache has expired."""
    from unittest.mock import AsyncMock

    from harness.agent.claude_code.session import RULES_KEY
    from src.server.services import thread_status
    from src.server.utils import checkpoint_helpers

    rules = CompactionRules(0, threshold=100_000, cold_tokens=100)
    graph = new_graph()
    async with FakeMessagesAPI() as api:
        launcher = LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"}, token=TOKEN)
        values = await run_turn(SPEC, launcher, graph, "t-rules", [HumanMessage("hello")], compaction=rules)
    assert {k: values[RULES_KEY][k] for k in ("threshold", "cold_tokens", "floor_tokens")} == {
        "threshold": 100_000, "cold_tokens": 100, "floor_tokens": 0}
    monkeypatch.setattr(thread_status, "get_checkpointer", lambda: graph.checkpointer)
    monkeypatch.setattr(checkpoint_helpers, "get_checkpointer", lambda: graph.checkpointer)
    monkeypatch.setattr(thread_status, "turn_base_checkpoint_id", AsyncMock(return_value=None))
    told = await thread_status.read_next_summary("t-rules", latest={})
    assert told["reason"] == "cold" and told["at"] > told["now"]



class _Resumes(_Inbox):
    """And a task whose run ended before it read the message left for it."""

    def __init__(self) -> None:
        super().__init__()
        self.released: list[tuple] = []
        self.resumes = [TaskResume(task_id="k1", job_ids=["job-r"], entries=[{"input_id": "i-1", "content": "Also check Q3."}])]

    async def take_resumes(self, thread_id, run_id):
        taken, self.resumes = self.resumes, []
        return taken

    async def release_resumes(self, thread_id, run_id, task_id, job_ids, *, counted=True, final=False):
        self.released.append((thread_id, run_id, task_id, job_ids))


@pytest.mark.needs_host("loopback")
async def test_a_task_left_a_message_resumes_as_the_turn_opens_with_no_request_of_its_own():
    """As a langalpha turn's steering does before its first model call: the
    resume is the steering's call, run with no CLI through the agent's tool
    stack, which settles the rows it holds by its result (here a resume that
    started no run of its own gives them back), and Claude, which made no call
    for it, reads its result after the notice it came with."""
    from langchain.agents import create_agent
    from langchain_core.language_models.fake_chat_models import FakeListChatModel

    inbox, resumed = _Resumes(), []

    @tool("Task")
    async def task(action: str, task_id: str, prompt: str) -> str:
        """Launch or resume a background task."""
        resumed.append((action, task_id, prompt))
        return "Resumed **Task-1** in background with new instructions."

    steering = SteeringMiddleware(report_inbox=inbox, kinds=("steer", "resume"))
    agent = create_agent(FakeListChatModel(responses=["x"]), tools=[task], middleware=[steering])
    graph = build_claude_code_graph(agent.builder.nodes["tools"].runnable, checkpointer=InMemorySaver())
    async with FakeMessagesAPI() as api:
        launcher = LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"})
        claude = ClaudeTurn(SPEC, launcher, identity="test-user", thread_key="t-resume", steering=steering)
        config = {"configurable": {"thread_id": "t-resume", TURN_KEY: claude}, "metadata": {"run_id": "run-1"}}
        try:
            with mock.patch("harness.agent.claude_code.mid_turn.build_message_checker", inbox.checker):
                await graph.ainvoke({"messages": [HumanMessage("Follow-up instructions arrived.")]}, config)
        finally:
            await claude.close()
        requests = list(api.model_requests)
    values = (await graph.aget_state({"configurable": {"thread_id": "t-resume"}})).values
    _, call, result, reply = values["messages"]
    assert [(a, t) for a, t, _ in resumed] == [("resume", "k1")] and "Also check Q3." in resumed[0][2]
    assert call.additional_kwargs["lc_source"] == "steering" and result.tool_call_id == call.tool_calls[0]["id"]
    assert inbox.released == [("t-resume", "run-1", "k1", ["job-r"])]
    assert isinstance(reply, AIMessage) and len(requests) == 1
    [asked] = [m for m in requests[0]["messages"] if m["role"] == "user"]
    assert asked["content"] == [
        {"type": "text", "text": "Follow-up instructions arrived."},
        {"type": "text", "text": frame_reminder("Resumed **Task-1** in background with new instructions.")},
    ]


def _sent_text(body: dict) -> str:
    return json.dumps(body["messages"])


@pytest.mark.needs_host("loopback")
async def test_a_thread_another_model_replied_on_last_opens_a_session_of_its_own_on_the_brief_it_was_handed():
    graph = new_graph()
    async with FakeMessagesAPI() as api:
        first = await turn(api, graph, "t-brief", [HumanMessage("FACT: claude was here")])
        before = len(api.model_requests)
        brief = {"text": BRIEF_PREFIX + "BRIEF BODY", "through": "other-1", "source": "model", "from_model": "deepseek-flash"}
        values = await turn(api, graph, "t-brief", [AIMessage("another model's reply", id="other-1"), HumanMessage("new")],
                            configurable={BRIEF_CONFIG_KEY: brief})
        sent = _sent_text(api.model_requests[before])
    assert "BRIEF BODY" in sent and "new" in sent
    assert "claude was here" not in sent and "another model's reply" not in sent
    assert values["claude_session"]["session_id"] != first["claude_session"]["session_id"]
    assert values[BRIEF_KEY] == brief
    assert values["messages"][-1].text == "ECHO new"
    [mark] = [r for r in values["ui"] if r["name"] == HANDOFF_UI_NAME]
    assert mark["props"]["from_model"] == "deepseek-flash" and mark["props"]["summary_text"] == "BRIEF BODY"


@pytest.mark.needs_host("loopback")
async def test_a_turn_handed_no_brief_after_another_models_reply_opens_on_one_put_together_without_a_model():
    graph = new_graph()
    old = [HumanMessage("what is the plan"), AIMessage("another model's plan", id="other-1"), HumanMessage("go on")]
    async with FakeMessagesAPI() as api:
        values = await turn(api, graph, "t-digest", old)
        sent = _sent_text(api.model_requests[0])
    assert BRIEF_PREFIX.splitlines()[0] in sent and "what is the plan" in sent
    assert values[BRIEF_KEY]["through"] == "other-1" and values[BRIEF_KEY]["source"] != "model"
    assert values["messages"][-1].text == "ECHO go on"


@pytest.mark.needs_host("loopback")
async def test_a_brief_of_the_thread_itself_is_kept_without_its_text_and_rendered_again_where_read():
    graph = new_graph()
    old = [HumanMessage("what is the plan"), AIMessage("another model's plan", id="other-1"), HumanMessage("go on")]
    handed = {"text": THREAD_PREFIX + "THE THREAD AS TEXT", "through": "other-1", "source": "thread",
              "from_model": "deepseek-flash", "room": 50_000}
    slim = {key: value for key, value in handed.items() if key != "text"}
    async with FakeMessagesAPI() as api:
        values = await turn(api, graph, "t-thread", old, configurable={BRIEF_CONFIG_KEY: handed})
        sent = _sent_text(api.model_requests[0])
        again = await turn(api, new_graph(), "t-thread-again", old, configurable={BRIEF_CONFIG_KEY: slim})
        rendered = _sent_text(api.model_requests[1])
    assert "THE THREAD AS TEXT" in sent and values[BRIEF_KEY] == slim
    assert "the conversation so far is below as" in rendered and "another model's plan" in rendered
    assert again[BRIEF_KEY] == slim and again["messages"][-1].text == "ECHO go on"


@pytest.mark.needs_host("loopback")
async def test_once_claude_replies_after_the_brief_the_next_turn_resumes_its_session():
    graph = new_graph()
    async with FakeMessagesAPI() as api:
        briefed = await turn(api, graph, "t-after", [AIMessage("another model's reply", id="other-1"), HumanMessage("one")])
        before = len(api.model_requests)
        values = await turn(api, graph, "t-after", [HumanMessage("two")])
        sent = _sent_text(api.model_requests[before])
    assert values["claude_session"]["session_id"] == briefed["claude_session"]["session_id"]
    assert "ECHO one" in sent and sent.count(BRIEF_PREFIX.splitlines()[0]) == 1
    assert [r["name"] for r in values["ui"]].count(HANDOFF_UI_NAME) == 1


@pytest.mark.needs_host("loopback")
async def test_a_call_another_model_left_open_is_answered_without_asking_the_cli():
    graph = new_graph()
    call = {"name": "Bash", "args": {"command": "sleep 1"}, "id": "call-other", "type": "tool_call"}
    old = [HumanMessage("start"), AIMessage("", tool_calls=[call], id="other-1"), HumanMessage("go on")]
    async with FakeMessagesAPI() as api:
        started = time.monotonic()
        values = await turn(api, graph, "t-open", old)
        took = time.monotonic() - started
    _, ai, answer, again, reply = values["messages"]
    assert isinstance(answer, ToolMessage) and answer.tool_call_id == "call-other" and answer.status == "error"
    assert again.content == "go on" and reply.text == "ECHO go on"
    assert took < 8


#: A plan with its first step running and its second to come.
RUNNING_PLAN = [{"title": "Gather the data", "status": "in_progress"}, {"title": "Write it up", "status": "pending"}]
FINISHED_PLAN = [{**s, "status": "completed"} for s in RUNNING_PLAN]


async def _planned_turn(api, thread: str, prompt: str, *, plan=RUNNING_PLAN, pending: bool = False,
                        ran: list | None = None, steer: str | None = None) -> tuple[dict, list]:
    """A turn whose agent keeps a plan, from ``plan``, with the real
    ``UpdatePlan``; ``pending`` says something will report back, and
    ``steer`` is sent into the thread as the close-out's pending read is
    made, so it waits while the close-out runs. Returns its state and what it
    streamed as messages."""

    @tool("Bash")
    async def bash(command: str) -> str:
        """Run a shell command."""
        (ran if ran is not None else []).append(command)
        return f"ran: {command}"

    inbox = _Inbox()

    async def work_pending(since) -> bool:
        if steer is not None:
            inbox.send(steer)
        return pending

    update_plan = UpdatePlanTool()
    tools = ToolNode([bash, update_plan], awrap_tool_call=UnfinishedCallMiddleware().awrap_tool_call)
    graph = build_claude_code_graph(tools, checkpointer=InMemorySaver(),
                                    plan=AgentPlan(PlanCloseOutMiddleware(work_pending)))
    launcher = LocalLauncher(env={**api.cli_env(), "CLAUDE_CODE_MAX_RETRIES": "0"})
    claude = ClaudeTurn(dataclasses.replace(SPEC, tools=[bash, update_plan]), launcher, identity="test-user", thread_key=thread,
                        steering=SteeringMiddleware(report_inbox=inbox, kinds=("steer",)))
    config = {"configurable": {"thread_id": thread, TURN_KEY: claude}, "metadata": {"run_id": "run-1"}}
    streamed = []
    try:
        with mock.patch("harness.agent.claude_code.mid_turn.build_message_checker", inbox.checker):
            async with asyncio.timeout(120):
                async for chunk, _ in graph.astream({"messages": [HumanMessage(prompt)], "plan": plan}, config,
                                                    stream_mode="messages"):
                    streamed.append(chunk)
    finally:
        await claude.close()
    return (await graph.aget_state({"configurable": {"thread_id": thread}})).values, streamed


def _rows(values: dict, kind: str) -> list:
    return [m for m in values["messages"] if (row := runtime_update_from_message(m)) is not None and row.kind == kind]


def _hook_context(api) -> list[str]:
    """What the CLI sent Claude as tool hooks' context, request by request."""
    return [b["text"] for r in api.model_requests for m in r["messages"] if m["role"] == "system" and isinstance(m["content"], list)
            for b in m["content"] if "hook additional context" in b.get("text", "")]


def _ask_text(request: dict) -> str:
    (asked,) = [m for m in request["messages"] if m["role"] == "user"][-1:]
    return asked["content"] if isinstance(asked["content"], str) else " ".join(b.get("text", "") for b in asked["content"])


def _unstreamed_after(answer: AIMessage, streamed: list) -> None:
    """Nothing of the close-out reached the stream: no token of its reply's
    text, and no message but the plan calls the thread keeps."""
    assert not any(CLOSE_OUT_TEXT in str(c.content) for c in streamed)
    assert all(not c.text and [t["name"] for t in c.tool_calls] == ["UpdatePlan"]
               for c in streamed if isinstance(c, AIMessage) and c.id != answer.id)


@pytest.mark.needs_host("loopback")
async def test_a_step_left_running_through_a_run_of_calls_is_checked_in_on_with_the_calls_results():
    async with FakeMessagesAPI() as api:
        values, _ = await _planned_turn(api, "t-check-in", "SERIAL 7", pending=True)
        told = _hook_context(api)
        requests = len(api.model_requests)
    (row,) = _rows(values, PLAN_CHECK_IN_ROW_KIND)
    # No request of its own: seven calls, one batch each, and the answer.
    assert requests == 8
    assert row.content.startswith("Your plan has not moved for a while")
    assert "Step 1 of 2, “Gather the data”, has been the step in progress for your last 6 tool calls." in row.content
    assert len(told) == 1 and told[0].startswith(f"PostToolUse:Bash hook additional context: {row.content}\n")
    # Committed right after the sixth result, where Claude read it.
    results = [i for i, m in enumerate(values["messages"]) if isinstance(m, ToolMessage)]
    assert values["messages"].index(row) == results[5] + 1
    # The check-in restarts the count, which the request's later turns carry on.
    assert values[PLAN_CALLS_KEY]["since_touch"] == 1


@pytest.mark.needs_host("loopback")
async def test_a_request_running_long_with_no_plan_is_asked_for_one_once():
    async with FakeMessagesAPI() as api:
        values, _ = await _planned_turn(api, "t-nudge", "SERIAL 10", plan=[])
        told = _hook_context(api)
    (row,) = _rows(values, PLAN_NUDGE_ROW_KIND)
    assert row.content == ("You have made 8 tool calls on this request without a plan. "
                           "If the work has three or more distinct steps, show it with `UpdatePlan`.")
    assert len(told) == 1 and told[0].startswith(f"PostToolUse:Bash hook additional context: {row.content}\n")
    assert values[PLAN_CALLS_KEY] == {"since_touch": 10, "without_plan": None}
    assert not _rows(values, PLAN_CLOSE_OUT_ROW_KIND)


@pytest.mark.needs_host("loopback")
@pytest.mark.parametrize("prompt", ["CLOSE_OUT", "CLOSE_OUT_BASH_FIRST"])
async def test_an_answer_leaving_steps_unfinished_is_closed_out_in_one_silent_request(prompt):
    """Whichever order its calls come in, the refused one never runs and the
    CLI stops once the plan call's result is in."""
    ran = []
    async with FakeMessagesAPI() as api:
        values, streamed = await _planned_turn(api, f"t-close-out-{prompt}", prompt, ran=ran)
        requests = api.model_requests
    assert len(requests) == 2
    assert "Your turn ended with 2 plan steps not marked finished: “Gather the data”, “Write it up”." in _ask_text(requests[1])
    assert ran == []
    _, answer, ask, reply, result = values["messages"]
    assert isinstance(answer, AIMessage) and answer.text == f"ECHO {prompt}"
    _unstreamed_after(answer, streamed)
    assert runtime_update_from_message(ask).kind == PLAN_CLOSE_OUT_ROW_KIND
    assert [c["name"] for c in reply.tool_calls] == ["UpdatePlan"] and not reply.text
    assert reply.additional_kwargs[CLOSE_OUT_KEY] is True
    assert isinstance(result, ToolMessage) and result.content == "Plan finished."
    assert values["plan"] == FINISHED_PLAN
    # The plan call moved the plan, so nothing counts against a step.
    assert values[PLAN_CALLS_KEY] == {"since_touch": 0, "without_plan": None}


@pytest.mark.needs_host("loopback")
async def test_a_plan_call_the_close_out_was_cut_off_in_moves_no_step():
    async with FakeMessagesAPI() as api:
        values, _ = await _planned_turn(api, "t-close-out-cut", "CLOSE_OUT_PLAN AT_LIMIT")
    results = [m for m in values["messages"] if isinstance(m, ToolMessage)]
    assert [(r.status, r.text.startswith("Not run")) for r in results] == [("error", True)]
    assert values["plan"] == RUNNING_PLAN


@pytest.mark.needs_host("loopback")
@pytest.mark.parametrize("prompt, requested",
                         [("CLOSE_OUT_BASH", 2), ("CLOSE_OUT_UNKNOWN", 3), ("CLOSE_OUT_FAIL", 2), ("CLOSE_OUT_BLANK", 3)],
                         ids=["no-plan-call", "unknown-tool", "request-fails", "blank"])
async def test_a_close_out_that_keeps_nothing_leaves_the_turn_ending_on_its_answer(prompt, requested):
    """A reply with no plan call is not kept, and neither is its ask, which
    the next turn's prompt would otherwise hand Claude again. A call the CLI
    turns away itself has it ask Claude again, which is read as the
    close-out's too; a request that fails ends the turn as if none had been
    asked, since the user has the answer."""
    ran = []
    async with FakeMessagesAPI() as api:
        values, streamed = await _planned_turn(api, f"t-kept-nothing-{prompt}", prompt, ran=ran)
        requests = len(api.model_requests)
    assert requests == requested and ran == []
    _, answer = values["messages"]
    assert isinstance(answer, AIMessage) and answer.text == f"ECHO {prompt}"
    assert [c for c in streamed if isinstance(c, AIMessage) and c.id != answer.id and (c.text or c.tool_calls)] == []
    assert values["plan"] == RUNNING_PLAN


@pytest.mark.needs_host("loopback")
async def test_a_cli_that_exits_during_the_close_out_leaves_the_turn_ending_on_its_answer(monkeypatch):
    """The CLI's exit after its init fails a query as the SDK reports it,
    not as a result the turn reads, and a close-out's is given up all the
    same: the user has the answer, and the ask leaves with it."""
    again = runtime._Run.again

    async def exits(self, prompt, *args):
        await again(self, prompt, *args)
        transport = self.client._transport
        while not hasattr(transport, "_process"):
            transport = transport._transport
        transport._process.kill()

    monkeypatch.setattr(runtime._Run, "again", exits)
    async with FakeMessagesAPI() as api:
        values, _ = await _planned_turn(api, "t-close-out-exits", "CLOSE_OUT")
    _, answer = values["messages"]
    assert isinstance(answer, AIMessage) and answer.text == "ECHO CLOSE_OUT"
    assert values["plan"] == RUNNING_PLAN


@pytest.mark.needs_host("loopback")
async def test_a_steer_sent_during_the_close_out_is_the_turns_next_query():
    """On a new CLI, since the one the close-out stopped would tell Claude of
    the stop, and the next turn's launch would not."""
    async with FakeMessagesAPI() as api:
        values, streamed = await _planned_turn(api, "t-close-out-steer", "CLOSE_OUT", steer="Use the other file.")
        requests = len(api.model_requests)
        sent = json.dumps(api.model_requests[-1]["messages"])
    assert requests == 3
    assert "Use the other file." in sent and "stopped continuation" not in sent
    _, answer, ask, reply, result, trigger, steering, steered = values["messages"]
    assert runtime_update_from_message(ask).kind == PLAN_CLOSE_OUT_ROW_KIND and reply.additional_kwargs[CLOSE_OUT_KEY]
    assert result.content == "Plan finished." and values["plan"] == FINISHED_PLAN
    assert trigger.additional_kwargs["lc_source"] == "orchestrator" and steering.content == STEERED
    # Answered as any steer is, and streamed: it is the turn's answer now.
    assert isinstance(steered, AIMessage) and steered.text
    assert any(isinstance(c, AIMessage) and c.text == steered.text for c in streamed)


@pytest.mark.needs_host("loopback")
@pytest.mark.parametrize("held", ["query-limit", "credit-gate"])
async def test_no_close_out_is_asked_where_the_turn_may_send_no_query(held, monkeypatch):
    if held == "query-limit":
        monkeypatch.setattr(runtime, "TURN_QUERIES", 1)
    lease = CreditLease(recorded_as="u", sender="u", run_ref="r", port=None)
    lease.denial = {"message": "Out of credits."}
    token = current_credit_gate.set(CreditGateState(run_ref="r", kind="run", port=None, lease=lease)) if held == "credit-gate" else None
    try:
        async with FakeMessagesAPI() as api:
            values, _ = await _planned_turn(api, f"t-held-{held}", "CLOSE_OUT")
            requests = len(api.model_requests)
    finally:
        if token is not None:
            current_credit_gate.reset(token)
    assert requests == 1
    assert not _rows(values, PLAN_CLOSE_OUT_ROW_KIND) and values["messages"][-1].text == "ECHO CLOSE_OUT"


@pytest.mark.needs_host("loopback")
@pytest.mark.parametrize("plan, pending", [(RUNNING_PLAN, True), (FINISHED_PLAN, False)],
                         ids=["work-pending", "plan-finished"])
async def test_no_close_out_is_asked_when_work_will_report_back_or_the_plan_is_finished(plan, pending):
    async with FakeMessagesAPI() as api:
        values, _ = await _planned_turn(api, "t-no-close-out", "CLOSE_OUT", plan=plan, pending=pending)
        requests = len(api.model_requests)
    assert requests == 1
    assert not _rows(values, PLAN_CLOSE_OUT_ROW_KIND) and values["messages"][-1].text == "ECHO CLOSE_OUT"
