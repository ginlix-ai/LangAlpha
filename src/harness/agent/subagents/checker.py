"""One run of the ``checker`` subagent, with no turn around it.

A check (a wakeup's, before it starts a turn) has a question worth a few steps
of a small model. The checker is compiled as any subagent is, so the user's
settings for it apply, and runs alone: it has no thread, no checkpoint and no
parent to report to, and ends in an answer rather than a message.

Its code runs on a computer the caller opens (``Opener``), in a folder of its
own there. A caller that needs the computer hands it over open; otherwise it
is opened at the first call that runs there, so a check the web settles never
starts it.
"""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any, Literal

from langchain.agents import create_agent
from langchain.agents.middleware import AgentMiddleware, before_model, wrap_model_call, wrap_tool_call
from langchain_anthropic import ChatAnthropic
from langchain_anthropic.middleware import AnthropicPromptCachingMiddleware
from langchain_core.messages import AIMessage, HumanMessage
from pydantic import BaseModel, Field, ValidationError

from harness.agent.backends.sandbox import WORKSPACE_ENV, SandboxBackend
from harness.agent.middleware.skills.registry import turn_skill_registry
from harness.agent.middleware.tool import (
    CodeValidationMiddleware,
    LeakDetectionMiddleware,
    ProtectedPathMiddleware,
    ToolErrorHandlingMiddleware,
)
from harness.agent.parts import ToolBuild, ceiling, installed, web_tools
from harness.agent.prompts import read_registry_tools
from harness.agent.subagents.ceiling import (
    registry_servers,
    server_classes,
    servers_allowed,
    shell_reach,
    turn_reach,
)
from harness.agent.subagents.compiler import SubagentCompiler
from harness.agent.subagents.definition import SubagentDefinition
from harness.agent.tools import create_execute_bash_tool, create_execute_code_tool
from harness.core.paths import LANGALPHA_CONFIG_SPELLINGS
from harness.core.project_context import ProjectContext, project_bound
from harness.core.sandbox.livefs_mount import CallContext
from src.llms.content_utils import format_llm_content

NAME = "checker"

# These say where a command runs, which is not where a turn's does, and leave
# out what only a turn has: a user watching, and the file tools.
_TOOL_DOCS = {
    "ExecuteCode": (
        "Run Python code in your own folder.\n\nReturns:\n"
        "    SUCCESS or ERROR, then what it printed, stdout and stderr together."
    ),
    "Bash": (
        "Run a bash command in your own folder and wait for it to end.\n\nReturns:\n"
        "    Combined stdout and stderr, or an ERROR message."
    ),
}


class _Command(BaseModel):
    """What the checker's Bash takes of a subagent's: nothing is ever set
    aside for it to wait on again or stop."""

    command: str


class Fact(BaseModel):
    fact: str
    source: str = ""
    as_of: str = ""


class Answer(BaseModel):
    """What a check came to."""

    answer: Literal["yes", "no", "unsure", "failed"]
    note: str
    facts: list[Fact] = Field(default_factory=list)
    files: list[str] = Field(default_factory=list)


@dataclass(frozen=True)
class Place:
    """Where a checker's code runs: a workspace folder (``project``) on a
    computer, and in it ``folder``, workspace-relative, its own to start in.
    ``registry`` is the workspace's data servers, and ``leaks`` redacts the
    secrets there from what runs on it prints."""

    sandbox: Any
    session: Any
    registry: Any
    project: ProjectContext
    folder: str
    leaks: LeakDetectionMiddleware


def redactor(
    registry: Any, vault: dict[str, str], refresh: Callable[[], Awaitable[Mapping[str, str] | None]]
) -> LeakDetectionMiddleware:
    """A turn's leak detection for a ``Place``: over the keys of its data
    servers and the workspace owner's ``vault``, read again by ``refresh``."""
    servers = [config for config in (registry_servers(registry) or {}).values() if config is not None]
    return LeakDetectionMiddleware(mcp_servers=servers, vault_secrets=vault, vault_refresh=refresh)


#: Answers alike however often it is called, calls running together included.
Opener = Callable[[], Awaitable[Place]]


@dataclass(frozen=True)
class Check:
    """What a checker is asked, and how far it may go.

    ``steps`` is how many replies it has, the last for its answer.
    ``servers`` are the data servers it was sent with, whose functions it is
    shown. Its code may call those and the built-in ones: a connector of the
    user's may write, and a page it reads could ask for that, so it reaches
    one only where the check names it.
    ``given`` is what the caller already has for it, each with its heading:
    it is quoted in the first message as evidence. ``thread_id`` is whose
    folder keeps its commands' logs, and what a paid call they make is charged
    to; None for a check no thread set.
    """

    brief: str
    now: str
    steps: int
    servers: frozenset[str] = frozenset()
    given: tuple[tuple[str, str], ...] = ()
    workspace_id: str | None = None
    thread_id: str | None = None
    user_id: str | None = None
    own_data: bool = True


#: What one tool result may take of the context, which every later step sends
#: again. A turn moves a longer one to a file; a check has no file tools.
_RESULT_CHARS = 20_000


@wrap_tool_call
async def _short_results(request: Any, handler: Any) -> Any:
    result = await handler(request)
    said = getattr(result, "content", None)
    if isinstance(said, str) and len(said) > _RESULT_CHARS:
        cut = len(said) - _RESULT_CHARS
        result.content = (
            f"{said[:_RESULT_CHARS]}\n[{cut} more characters were cut. Ask for a narrower part, "
            "or fetch it in code and print only the lines you need.]"
        )
    return result


class _Later:
    """A computer's part that is not there until the computer is open."""

    there: Any = None

    def __getattr__(self, name: str) -> Any:
        return getattr(self.there, name, None)


class _Computer(AgentMiddleware):
    """Opens the place before the first call that runs there, and runs each in
    it, with its secrets redacted from the result."""

    def __init__(self, open_place: Opener, backend: _Later, session: _Later) -> None:
        super().__init__()
        self._open, self._backend, self._session = open_place, backend, session

    async def awrap_tool_call(self, request: Any, handler: Any) -> Any:
        if request.tool_call["name"] not in _TOOL_DOCS:
            return await handler(request)
        place = await self._open()
        if self._backend.there is None:
            self._backend.there = SandboxBackend(place.sandbox, starts_in=place.folder)
            self._session.there = place.session
        with project_bound(place.project):
            return await place.leaks.awrap_tool_call(request, handler)


_ASK_AGAIN = "That is not an answer. Reply with the answer's JSON alone, from what you have."


def _taken(messages: Sequence[Any]) -> int:
    return sum(isinstance(m, AIMessage) for m in messages)


def _budget(steps: int) -> list[AgentMiddleware]:
    """Tell the checker how many steps are left, and hold it to them.

    The count is a message that stays where it was put, and the last call
    keeps its tools and may call none: a line that moved, or a changed tool
    list, would lose the provider's cache of everything before it.
    """

    asked_again = False

    @before_model
    def count(state: Any, runtime: Any) -> dict[str, Any] | None:
        left = steps - _taken(state["messages"])
        if left == steps:
            return None
        said = "This is your last step: answer now, from what you have." if left <= 1 else f"{left} steps left."
        return {"messages": [HumanMessage(said)]}

    @wrap_model_call
    async def hold_to_an_answer(request: Any, handler: Any) -> Any:
        nonlocal asked_again
        last = _taken(request.messages) >= steps - 1
        if request.tools and last:
            none = {"type": "none"} if isinstance(request.model, ChatAnthropic) else "none"
            request = request.override(tool_choice=none)
        response = await handler(request)
        said = response.result[-1]
        if last:
            # One that calls a tool all the same has given no answer.
            said.tool_calls = []
        if said.tool_calls or _answer_in(said) is not None or asked_again:
            return response
        # Some models write the call they may not make, or prose, instead. Once
        # a run, and no step of its own: it only asks for what the step owed.
        asked_again = True
        wrote = [AIMessage(text)] if (text := _text(said)) else []
        again = [*request.messages, *wrote, HumanMessage(_ASK_AGAIN)]
        response = await handler(request.override(messages=again))
        if last:
            response.result[-1].tool_calls = []
        return response

    return [count, hold_to_an_answer]


def _reach(definition: SubagentDefinition, check: Check, config: Any, registry: Any) -> frozenset[str]:
    """The data servers the checker's code may call (``Check.servers``),
    within what its definition leaves on and, for a bot's check, the bot's
    own ceiling (``turn_reach``)."""
    servers = {s.name: s for s in config.mcp.servers if s.enabled and s.source == "builtin"}
    wanted = frozenset(servers)
    offered = read_registry_tools(registry) if check.servers else None
    if offered is not None:
        servers |= offered.servers()
        wanted |= check.servers
    # The deployment's own are held to the switch of their class too: a
    # brokerage in its config is one all the same.
    classes = server_classes()
    reach = wanted & servers_allowed(
        servers, classes, classes_on={c for c in classes if getattr(definition, c) != "off"},
        connectors=definition.connectors, keep_builtin=False,
    )
    most = turn_reach(servers, ceiling())
    return reach if most is None else reach & most


def _tools(
    definition: SubagentDefinition, check: Check, config: Any, reach: frozenset[str], backend: _Later, session: _Later
) -> dict[str, list[Any]]:
    """The tools ``definition`` names, by set.

    Of the parts' tools only those that change nothing and need no turn: the
    rest save a file to the workspace or set something of the user's."""
    short = check.thread_id[:8] if check.thread_id else ""
    call = CallContext(workspace_id=check.workspace_id, thread_id=check.thread_id)

    build = ToolBuild(
        feature_enabled=config.feature_enabled, filesystem_backend=backend, role="analyst",
        own_data=check.own_data, thread_id=check.thread_id, user_id=check.user_id,
        computers=None, tasks=None, wakeups=False, sandbox=backend,
        workspace_id=check.workspace_id or "", on_signed_url=None,
    )
    parts = {
        tool_set.name: [t for t in tool_set.tools if t.name in tool_set.saves_nothing]
        for part in installed()
        if part.tool_sets is not None
        for tool_set in part.tool_sets(build)
        if tool_set.name in definition.tools and not tool_set.main_only
    }
    web = web_tools() if "web_search" in definition.tools else None
    searches = [] if web is None else [
        web.search(
            provider=definition.search_provider or config.search_api,
            depth=definition.search_depth or config.search_depth,
        ),
        web.fetch(),
    ]
    code = create_execute_code_tool(backend, None, short, session=session, call_context=call, allowed_servers=reach)
    bash = create_execute_bash_tool(
        backend, short, session=session, call_context=call,
        allowed_servers=shell_reach(reach, code="execute_code" in definition.tools),
    )
    bash.args_schema = _Command
    for tool in (code, bash):
        tool.description = _TOOL_DOCS[tool.name]
    return {"web_search": searches, **parts, "execute_code": [code], "bash": [bash]}


def _opening(check: Check, definition: SubagentDefinition, functions: str | None, reach: frozenset[str]) -> str:
    """The message a run starts on."""
    runs = bool({"execute_code", "bash"} & set(definition.tools)) and check.steps > 1
    sections = [
        f"It is {check.now}. You have {check.steps} {'step' if check.steps == 1 else 'steps'}"
        + (", the last one for your answer." if check.steps > 1 else ": answer now."),
        f"Brief: {check.brief}",
    ]
    if runs:
        sections.append(
            "Your code and commands start in a folder of your own, where any file you write goes. Files the brief "
            f"names are in the workspace folder, whose path is in the environment variable {WORKSPACE_ENV}."
        )
    if functions:
        sections.append(f"Data functions your code can import:\n{functions}")
    elif reach and "execute_code" in definition.tools and check.steps > 1:
        sections.append(f"Data servers your code can import: {', '.join(sorted(reach))}.")
    sections += [f"{heading}:\n<evidence>\n{text}\n</evidence>" for heading, text in check.given]
    return "\n\n".join(sections)


def _text(message: Any) -> str:
    return format_llm_content(message.content)["text"].strip()


def _answer_in(message: Any) -> Answer | None:
    """The JSON a reply ends on, or None."""
    said = _text(message)
    try:
        return Answer.model_validate(json.loads(said[said.index("{") : said.rindex("}") + 1]))
    except (ValueError, ValidationError):
        return None


def _read_answer(message: Any) -> Answer:
    """What a run ended on. Prose it wrote instead is kept as the note of an
    answer nobody gave, so it is read rather than lost."""
    return _answer_in(message) or Answer(answer="unsure", note=_text(message) or "it gave no answer")


async def run_checker(
    definition: SubagentDefinition,
    check: Check,
    *,
    client: Any,
    config: Any,
    open_place: Opener,
    place: Place | None = None,
) -> tuple[Answer, int]:
    """Run ``definition`` on ``check``: what it came to, and the steps it took.

    ``place`` is the computer already open, which a check that names
    ``servers`` needs: what they offer is read off it. Without one,
    ``open_place`` is called when the checker first runs code."""
    backend, session = _Later(), _Later()

    async def opened() -> Place:
        return place if place is not None else await open_place()

    registry = place.registry if place is not None else None
    reach = _reach(definition, check, config, registry)
    tool_sets = _tools(definition, check, config, reach, backend, session)
    skills = turn_skill_registry(config, ceiling(), reach=reach, connected=None)[0] if definition.preload_skills else None
    compiler = SubagentCompiler(
        mcp_registry=registry, tool_sets=tool_sets, config=config, reach=check.servers & reach,
        skill_registry=skills, skill_dirs=config.skills.local_skill_dirs(),
    )
    # What a pack leaves out of this deployment is no set here.
    definition = replace(definition, tools=[t for t in definition.tools if t in tool_sets])
    spec = compiler.compile(definition, client=client)
    functions = compiler.tool_summary(definition) if check.servers else None
    graph = create_agent(
        client,
        system_prompt=spec["system_prompt"],
        tools=spec["tools"] if check.steps > 1 else [],
        middleware=[
            *_budget(check.steps),
            _short_results,
            ProtectedPathMiddleware(
                denied_directories=config.filesystem.denied_directories, denied_patterns=(LANGALPHA_CONFIG_SPELLINGS,)
            ),
            CodeValidationMiddleware(),
            ToolErrorHandlingMiddleware(),
            _Computer(opened, backend, session),
            AnthropicPromptCachingMiddleware(unsupported_model_behavior="ignore"),
        ],
    )
    out = await graph.ainvoke(
        {"messages": [HumanMessage(_opening(check, definition, functions, reach))]},
        # A count, a call and its tools are a step of the graph each.
        {"recursion_limit": 4 * check.steps + 4, "metadata": {"subagent_type": NAME},
         # Whose reads the data tools say these are.
         "configurable": {"user_id": check.user_id}},
    )
    return _read_answer(out["messages"][-1]), _taken(out["messages"])
