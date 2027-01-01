"""What the runtime's end-to-end tests share: one stub tool, the graph and a turn around it."""

from __future__ import annotations

from langchain_core.tools import tool
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.prebuilt import ToolNode

from harness.agent.claude_code.launcher import Launcher
from harness.agent.claude_code.cli import RuntimeSpec
from harness.agent.claude_code.compaction import NO_RULES, CompactionRules
from harness.agent.claude_code.runtime import TURN_KEY, ClaudeTurn, build_claude_code_graph

#: Where the CLI points its summary: the launch's own config dir, gone by the next launch.
DEAD_TRANSCRIPT = "/tmp/claude-cfg-k2/projects/-tmp-langalpha-claude-t-note/s.jsonl"
CLI_SUMMARY = (
    "This session is being continued from a previous conversation that ran out of context.\n\nSummary:\nthe work\n\n"
    "If you need specific details from before compaction (like exact code snippets, error messages, or content you "
    f"generated), read the full transcript at: {DEAD_TRANSCRIPT}\n\nNote: the earliest part of the conversation was too large to "
    "include and is NOT covered by this summary (the full transcript mentioned above still has it). Say so.\n"
    "Continue the conversation from where it left off."
)


@tool("Bash")
async def bash(command: str) -> str:
    """Run a shell command."""
    return f"ran: {command}"


def spec(model: str) -> RuntimeSpec:
    billing = {"billing_type": "oauth", "manifest_model": f"{model}-code", "pricing_model_id": model, "pricing_provider": "anthropic"}
    return RuntimeSpec(system_prompt="You are a test agent. Keep replies short.", model=model, tools=[bash], billing=billing)


def new_graph(entry=()):
    return build_claude_code_graph(ToolNode([bash]), entry=entry, checkpointer=InMemorySaver())


async def run_turn(spec: RuntimeSpec, launcher: Launcher, graph, thread: str, messages: list,
                   callbacks: list | None = None, baseline=None, compaction: CompactionRules = NO_RULES,
                   configurable: dict | None = None) -> dict:
    turn = ClaudeTurn(spec, launcher, identity="test-user", thread_key=thread, baseline=baseline, compaction=compaction)
    config = {"configurable": {"thread_id": thread, TURN_KEY: turn, **(configurable or {})}, "callbacks": callbacks or []}
    try:
        await graph.ainvoke({"messages": messages}, config)
    finally:
        await turn.close()
    return (await graph.aget_state({"configurable": {"thread_id": thread}})).values
