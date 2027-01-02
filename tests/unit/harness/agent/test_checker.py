"""One run of the checker: held to its steps, and to what it was sent with."""

from __future__ import annotations

import contextlib
from dataclasses import replace
from types import SimpleNamespace

import pytest
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.runnables import RunnableConfig
from langchain_core.tools import tool

from harness.agent import parts
from harness.agent.subagents import builtin_subagents, checker
from harness.agent.subagents.ceiling import ToolCeiling
from harness.agent.subagents.checker import Answer, Check, Place, _reach, _read_answer, redactor, run_checker
from harness.config import AgentConfig, LLMConfig
from harness.config.core import (
    DaytonaConfig,
    FilesystemConfig,
    LoggingConfig,
    MCPConfig,
    SandboxConfig,
    SecurityConfig,
)

CHECKER = builtin_subagents()["checker"]
SAID = '{"answer": "no", "note": "no deal yet"}'


class _Model(BaseChatModel):
    """Calls a tool on every step; answers on its last if it is ``obedient``."""

    calls: str = "lookup"
    code: str = "print(1)"
    obedient: bool = True
    chatty: bool = False
    stray: str = ""
    seen: list = []
    choices: list = []

    @property
    def _llm_type(self) -> str:
        return "checker-model"

    def bind_tools(self, tools, *, tool_choice=None, **_):
        self.choices.append(tool_choice)
        return self

    def _generate(self, messages, stop=None, run_manager=None, **_):
        self.seen.append(messages)
        asked_again = "not an answer" in str(messages[-1].content)
        last = "last step" in str(messages[-1].content) or asked_again
        if last and self.obedient:
            said = AIMessage(self.stray if self.stray and not asked_again else SAID)
        else:
            if self.chatty and len(self.seen) % 2:
                return ChatResult(generations=[ChatGeneration(message=AIMessage("Let me look."))])
            args = {"q": "x"} if self.calls == "lookup" else {"code": self.code}
            said = AIMessage("", tool_calls=[{"name": self.calls, "args": args, "id": f"c{len(self.seen)}"}])
        return ChatResult(generations=[ChatGeneration(message=said)])


@pytest.fixture
def run(monkeypatch):
    """Runs a checker with a stand-in search; ``opened`` counts the computer's openings."""
    opened = []

    async def open_place():
        opened.append(1)
        if go.place is None:
            raise RuntimeError("the computer is off")
        return go.place

    async def go(model, steps=3, result="a page", tools=("web_search", "execute_code", "bash"), **check):
        @tool
        async def lookup(q: str, config: RunnableConfig) -> str:
            """Look it up."""
            go.read_as = config["configurable"].get("user_id")
            return result

        monkeypatch.setattr(checker, "web_tools", lambda: SimpleNamespace(search=lambda **_: lookup, fetch=lambda: lookup))
        config = AgentConfig(
            llm=LLMConfig(name="main-placeholder"), security=SecurityConfig(), logging=LoggingConfig(),
            sandbox=SandboxConfig(daytona=DaytonaConfig(api_key="test-key")), mcp=MCPConfig(),
            filesystem=FilesystemConfig(),
        )
        definition = replace(CHECKER, tools=list(tools))
        return await run_checker(
            definition, Check(brief="Any deal?", now="Friday", steps=steps, **check),
            client=model, config=config, open_place=open_place,
        )

    go.opened, go.place = opened, None
    return go


def _human(messages) -> list[str]:
    return [m.content for m in messages if m.type == "human"]


@pytest.mark.asyncio
async def test_it_is_told_its_steps_and_answers_on_the_last(run):
    model = _Model(seen=[], choices=[])
    answer, took = await run(model, steps=3)
    assert (answer, took) == (Answer(answer="no", note="no deal yet"), 3)
    said = _human(model.seen[-1])
    assert "You have 3 steps, the last one for your answer." in said[0]
    assert said[1:] == ["2 steps left.", "This is your last step: answer now, from what you have."]
    # The tools stay bound on the last call, which may use none.
    assert model.choices == [None, None, "none"]


@pytest.mark.asyncio
async def test_its_data_reads_are_the_persons_whose_check_it_is(run):
    await run(_Model(seen=[], choices=[]), user_id="u-1")
    assert run.read_as == "u-1"


@pytest.mark.asyncio
async def test_one_that_writes_a_call_for_its_answer_is_asked_once_more(run):
    """DeepSeek prints the call it may not make, as text."""
    model = _Model(seen=[], choices=[], stray='<invoke name="ExecuteCode">')
    answer, took = await run(model, steps=2)
    assert (answer, took) == (Answer(answer="no", note="no deal yet"), 2)
    assert [m.type for m in model.seen[-1]][-2:] == ["ai", "human"]
    assert "JSON alone" in model.seen[-1][-1].content


@pytest.mark.asyncio
async def test_one_that_never_answers_is_cut_off_and_reads_as_unsure(run):
    model = _Model(seen=[], choices=[], obedient=False)
    answer, took = await run(model, steps=2)
    assert (answer, took) == (Answer(answer="unsure", note="it gave no answer"), 2)
    assert len(model.seen) == 3


@pytest.mark.asyncio
async def test_one_that_keeps_writing_prose_is_asked_again_only_once(run):
    """Else each step could cost two calls."""
    model = _Model(seen=[], choices=[], obedient=False, chatty=True)
    await run(model, steps=8)
    assert sum("not an answer" in str(m[-1].content) for m in model.seen) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(("tools", "reached"), [(("bash",), set()), (("bash", "execute_code"), {"notes"})])
async def test_a_shell_reaches_data_only_with_the_code_tool_on(run, monkeypatch, tools, reached):
    given, make = [], checker.create_execute_bash_tool

    def spy(*args, **kw):
        given.append(set(kw["allowed_servers"]))
        return make(*args, **kw)

    monkeypatch.setattr(checker, "create_execute_bash_tool", spy)
    monkeypatch.setattr(checker, "_reach", lambda *_: frozenset({"notes"}))
    await run(_Model(seen=[], choices=[]), tools=("web_search", *tools))
    assert given == [reached]


@pytest.mark.asyncio
async def test_the_computer_opens_at_the_first_code_it_runs_and_not_before(run):
    await run(_Model(seen=[], choices=[]))
    assert run.opened == []
    model = _Model(seen=[], choices=[], calls="ExecuteCode")
    answer, _ = await run(model)
    assert run.opened
    # One that can't open is the tool's error, which the checker may answer around.
    assert "the computer is off" in str(model.seen[-1])
    assert answer.answer == "no"


@pytest.mark.asyncio
async def test_what_its_code_prints_is_redacted_as_a_turns_is(run, monkeypatch):
    def prints(*_, **__):
        @tool("ExecuteCode")
        async def code(code: str) -> str:
            """Run it."""
            return "KEY=s3cret-value"

        return code

    async def unchanged():
        return None

    monkeypatch.setattr(checker, "create_execute_code_tool", prints)
    monkeypatch.setattr(checker, "project_bound", lambda _p: contextlib.nullcontext())
    monkeypatch.setattr(checker, "SandboxBackend", lambda *_, **__: None)
    run.place = Place(None, None, None, None, "f", redactor(None, {"KEY": "s3cret-value"}, unchanged))
    model = _Model(seen=[], choices=[], calls="ExecuteCode")
    await run(model)
    assert "KEY=[REDACTED:KEY]" in str(model.seen[-1]) and "s3cret" not in str(model.seen[-1])


@pytest.mark.asyncio
async def test_it_may_not_read_the_platforms_own_files(run):
    model = _Model(seen=[], choices=[], calls="ExecuteCode", code="open('../_internal/.vault_secrets.json')")
    await run(model)
    assert run.opened == []
    assert "protected" in str(model.seen[-1])


@pytest.mark.asyncio
async def test_a_long_result_is_cut_and_says_so(run):
    model = _Model(seen=[], choices=[])
    await run(model, steps=2, result="x" * 50_000)
    result = next(m.content for m in model.seen[-1] if m.type == "tool")
    assert len(result) < 20_500
    assert "30000 more characters were cut" in result


@pytest.mark.asyncio
async def test_what_the_check_already_has_is_quoted_as_evidence(run):
    model = _Model(seen=[], choices=[])
    await run(model, steps=2, given=(("What a.py just printed", "3 headlines"),))
    assert "What a.py just printed:\n<evidence>\n3 headlines\n</evidence>" in _human(model.seen[0])[0]


@pytest.mark.parametrize(
    ("said", "answer"),
    [
        ('```json\n{"answer": "yes", "note": "n"}\n```', Answer(answer="yes", note="n")),
        # Prose is no answer, but what it says is worth reading.
        ("PNC looks likely to sign.", Answer(answer="unsure", note="PNC looks likely to sign.")),
        ('{"answer": "maybe", "note": "n"}', Answer(answer="unsure", note='{"answer": "maybe", "note": "n"}')),
    ],
)
def test_what_an_answer_reads_as(said, answer):
    assert _read_answer(AIMessage(said)) == answer


def _server(name: str, source: str = "builtin", url: str | None = None):
    return SimpleNamespace(name=name, source=source, enabled=True, url=url)


def test_a_brokerage_the_deployment_connects_waits_for_its_switch(monkeypatch):
    """One in the deployment's own config is a brokerage all the same."""
    config = SimpleNamespace(mcp=SimpleNamespace(servers=[_server("prices"), _server("broker", url="https://b.example")]))
    monkeypatch.setattr(checker, "server_classes", lambda: {"brokerages": bool})

    def reach(**over):
        return _reach(replace(CHECKER, **over), Check(brief="b", now="n", steps=3), config, None)

    assert reach(brokerages="off") == {"prices"}
    assert reach(brokerages="read") == {"prices", "broker"}
    # The two switches are apart, as every subagent's are.
    assert reach(brokerages="read", connectors=False) == {"broker"}


def test_the_users_connectors_are_reached_only_by_name(monkeypatch):
    """A page it reads could ask for a write through one the check never named."""
    config = SimpleNamespace(mcp=SimpleNamespace(servers=[_server("prices"), _server("mine", "user")]))
    monkeypatch.setattr(checker, "read_registry_tools", lambda _r: SimpleNamespace(servers=lambda: {"prices": _server("prices"), "mine": _server("mine", "user")}))
    monkeypatch.setattr(checker, "server_classes", dict)

    def reach(servers=(), **over):
        check = Check(brief="b", now="n", steps=3, servers=frozenset(servers))
        return _reach(replace(CHECKER, **over), check, config, object())

    assert reach() == {"prices"}
    assert reach(["mine"]) == {"prices", "mine"}
    assert reach(["mine"], connectors=False) == frozenset()
    # The bot whose check it is keeps the user's from its own turns.
    with parts.scope(None, ceiling=ToolCeiling.of((), ["connectors"])):
        assert reach(["mine"]) == {"prices"}
