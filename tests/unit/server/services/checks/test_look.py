"""What a check makes of what it finds: a question's likelihood, a script's
output, a checker's answer, and a look that cannot be taken."""

from __future__ import annotations

import asyncio
import contextlib
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from harness.agent import parts
from harness.agent.subagents.ceiling import ToolCeiling
from harness.agent.subagents.checker import Answer, Fact, redactor
from harness.core.sandbox.execution import BoundedRun
from src.server.services.checks import look as look_mod
from src.server.services.checks.computer import Where
from src.server.services.checks.look import Verdict, look
from src.tools.web.types import Decision, WebError, WebErrorType, WebToolError

WHERE = Where(workspace_id="ws-1", folder="checks/w_1", owner_id="u-1", look="w:1", thread_id="t-1")
NO = Answer(answer="no", note="nothing yet")


async def _look(spec: dict, log=()) -> Verdict:
    return await look(spec, log, WHERE, "u-1")


@pytest.fixture(autouse=True)
def computer(monkeypatch):
    """A computer that runs a script with what ``computer.result`` says."""

    class Computer:
        result: dict = {}
        ran: list[str] = []
        kept: list[bool] = []
        cut_off = False

        def __init__(self, *_):
            pass

        async def open(self):
            async def run_bounded(command, *, allowed_servers, **_):
                Computer.ran.append(command)
                Computer.reached = allowed_servers
                return BoundedRun(**{"exit_code": 0, "output": "", **Computer.result})

            async def refresh():
                return {"KEY": "s3cret-value"}

            sandbox, leaks = SimpleNamespace(run_bounded=run_bounded), redactor(None, {}, refresh)
            return SimpleNamespace(sandbox=sandbox, project=None, registry=None, leaks=leaks)

        async def close(self, *, keep):
            Computer.kept.append(keep)

    Computer.ran, Computer.kept = [], []
    monkeypatch.setattr(look_mod, "CheckComputer", Computer)
    monkeypatch.setattr(look_mod, "project_bound", lambda _p: contextlib.nullcontext())
    return Computer


@pytest.fixture
def decided(monkeypatch):
    def answer(result):
        async def run_decide(question, *, context):
            if isinstance(result, Exception):
                raise result
            return Decision(likelihood=result, sources=(("Reuters", "https://r.example/a"),))

        monkeypatch.setattr("src.tools.web.decide.run_decide", run_decide)

    return answer


@pytest.fixture
def checker(monkeypatch):
    """Answers for the checker with ``checker.says``, and records its asks."""

    async def ask_checker(brief, **given):
        ask_checker.asked.append((brief, given))
        if isinstance(ask_checker.says, BaseException):
            raise ask_checker.says
        return ask_checker.says, ask_checker.took

    ask_checker.asked, ask_checker.says, ask_checker.took = [], NO, 2
    monkeypatch.setattr(look_mod, "ask_checker", ask_checker)
    return ask_checker


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("likelihood", "state"), [(0.95, "wake"), (0.8, "wake"), (0.5, "unsure"), (0.2, "quiet"), (0.03, "quiet")]
)
async def test_a_question_wakes_unless_the_web_says_a_clear_no(decided, likelihood, state):
    decided(likelihood)
    verdict = await _look({"ask": "Has X happened?"})
    assert verdict.state == state
    assert "https://r.example/a" in verdict.note


@pytest.mark.asyncio
async def test_a_question_no_provider_decides_goes_to_the_checker_over_the_web_alone(decided, checker):
    decided(WebToolError(WebError(type=WebErrorType.PROVIDER_ERROR, message="no key")))
    assert await _look({"ask": "Has X happened?"}) == Verdict("quiet", "nothing yet")
    [(brief, given)] = checker.asked
    assert "Has X happened?" in brief
    assert (given["web_only"], given["steps"]) == (True, 3)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("result", "expected"),
    [
        ({"output": "spread 95\nWAKE: above 80\n"}, Verdict("wake", "spread 95\nabove 80")),
        ({"output": "spread 40\nQUIET: under 80"}, Verdict("quiet", "spread 40\nunder 80")),
        # Only a line that starts with it is the mark.
        ({"output": "no WAKE: yet\nQUIET: under 80"}, Verdict("quiet", "no WAKE: yet\nunder 80")),
        ({"output": "QUIET: AAPL\nWAKE: TSLA"}, Verdict("wake", "AAPL\nTSLA")),
        ({"output": "FAILED: no spread.json"}, Verdict("failed", "no spread.json")),
    ],
)
@pytest.mark.parametrize("beside", [{}, {"agent": "Is any material?"}])
async def test_a_script_that_says_whether_to_wake_settles_it(computer, checker, result, expected, beside):
    """A checker beside it could read a missing source as a plain no."""
    computer.result = result
    assert await _look({"script": "my watch/check.py", **beside}) == expected
    assert computer.ran == ["python3 -- 'my watch/check.py'"]
    assert computer.kept == [expected.state != "quiet"]
    assert checker.asked == []


@pytest.mark.asyncio
async def test_a_script_that_prints_a_secret_has_it_redacted(computer):
    """The note is kept, shown and read by a model; one saved since the look began too."""
    computer.result = {"output": "WAKE: KEY=s3cret-value"}
    assert await _look({"script": "a.py"}) == Verdict("wake", "KEY=[REDACTED:KEY]")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("off", "reached"), [((), None), (("code",), frozenset()), (("shell",), None), (("code", "shell"), "refused")]
)
async def test_a_bots_script_reaches_what_its_own_shell_does(computer, off, reached):
    computer.result, computer.reached = {"output": "QUIET: x"}, "refused"
    with parts.scope(None, ceiling=ToolCeiling.of(off, ())):
        verdict = await _look({"script": "a.py"})
    assert computer.reached == reached
    assert ("code and shell are both off" in verdict.note) == (reached == "refused")


@pytest.mark.asyncio
async def test_a_bot_with_web_off_asks_it_nothing(decided):
    decided(0.9)
    with parts.scope(None, ceiling=ToolCeiling.of(["web"], ())):
        verdict = await _look({"ask": "Has X happened?"})
    assert verdict.state == "failed" and "web is off in this bot's settings" in verdict.note


@pytest.mark.asyncio
@pytest.mark.parametrize(("says", "state"), [("QUIET: nothing new", "unsure"), ("WAKE: TSLA", "wake")])
async def test_a_script_run_again_after_one_cut_off_is_no_plain_no(computer, says, state):
    """The run cut off may have noted what it found as seen."""
    computer.cut_off, computer.result = True, {"output": says}
    verdict = await _look({"script": "watch/check.py"})
    assert verdict.state == state
    assert ("was cut off" in verdict.note) == (state == "unsure")


@pytest.mark.asyncio
@pytest.mark.parametrize(("spec", "state"), [({"script": "watch/new.py"}, "unsure"), ({}, "quiet")])
async def test_a_checker_reading_a_script_run_again_gives_no_plain_no(computer, checker, spec, state):
    """The script's second run saw nothing new, so the checker's no is not
    plain either. With no script nothing was noted, so its no stands."""
    computer.cut_off, computer.result = True, {"output": "0 new headlines"}
    verdict = await _look({**spec, "agent": "Wake me for one that hurts earnings."})
    assert verdict.state == state and ("was cut off" in verdict.note) == (state == "unsure")
    assert computer.kept == [state == "unsure"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "says", [Answer(answer="failed", note="the web did not answer"), HTTPException(400, "checker is off"), RuntimeError()]
)
async def test_what_a_script_handed_over_is_told_when_the_checker_fails(computer, checker, says):
    """The script may have noted it as seen, and one failure among good looks
    is only logged."""
    checker.says, computer.result = says, {"output": "ACME halts its plant"}
    verdict = await _look({"script": "watch/new.py", "agent": "Wake me for one that hurts earnings."})
    assert verdict.state == "unsure" and "ACME halts its plant" in verdict.note
    assert (await _look({"agent": "Wake me for one that hurts earnings."})).state == "failed"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("size", "said", "state"),
    [(8000, "no", "quiet"), (8001, "no", "unsure"), (8000, "yes", "wake"), (8001, "yes", "wake"), (8001, "unsure", "unsure")],
)
async def test_an_answer_to_part_of_what_a_script_printed_says_so(computer, checker, size, said, state):
    """The items cut may be noted as seen, and nobody read them."""
    computer.result, checker.says = {"output": "x" * size}, Answer(answer=said, note="n")
    verdict = await _look({"script": "watch/new.py", "agent": "Wake me for one that hurts earnings."})
    assert verdict.state == state and ("8,001 characters" in verdict.note) == (size > 8000)
    [(_, given)] = checker.asked
    assert given["given"][0][1].startswith("[Cut: the first 1 ") == (size > 8000)


@pytest.mark.asyncio
async def test_it_is_told_too_when_the_look_runs_out_of_time(computer, monkeypatch):
    async def hangs(*_, **__):
        await asyncio.sleep(30)

    monkeypatch.setattr(look_mod, "ask_checker", hangs)
    monkeypatch.setattr(look_mod, "LOOK_TIMEOUT_S", 0.05)
    computer.result = {"output": "ACME halts its plant"}
    verdict = await _look({"script": "watch/new.py", "agent": "Wake me for one that hurts earnings."})
    assert verdict.state == "unsure" and "still looking" in verdict.note and "ACME halts its plant" in verdict.note


@pytest.mark.asyncio
async def test_a_look_called_off_leaves_its_mark(computer, checker):
    checker.says = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        await _look({"agent": "brief"})
    assert computer.kept == [True]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("result", "why"),
    [
        ({"output": "  \n"}, "printed nothing"),
        # It caught its own error, so what it printed says nothing was read.
        ({"output": "check failed: FileNotFoundError(2)"}, "no WAKE:, QUIET: or FAILED: line: check failed"),
        ({"output": "WAKE: half done", "exit_code": 1}, "exited 1"),
        ({"exit_code": None, "cut": True}, "still running after 5 minutes"),
        ({"exit_code": None, "output": "the computer is off"}, "the computer is off"),
    ],
)
async def test_a_script_that_says_nothing_or_breaks_has_failed(computer, result, why):
    computer.result = result
    verdict = await _look({"script": "watch/check.py"})
    assert verdict.state == "failed"
    assert why in verdict.note


@pytest.mark.asyncio
async def test_a_checker_weighs_what_its_script_printed_and_what_was_found_before(computer, checker):
    computer.result = {"output": "3 headlines"}
    log = [
        {"at": "T1", "state": "quiet", "note": "nothing"},
        {"at": "T2", "state": "wake", "note": "Capital One buys\nCars.com"},
    ]
    spec = {"script": "a.py", "agent": "Any deal?", "steps": 12, "data": ["prices"], "model": "m"}
    assert (await _look(spec, log)).state == "quiet"
    [(brief, given)] = checker.asked
    assert (brief, given["steps"], given["data"], given["model"]) == ("Any deal?", 12, ["prices"], "m")
    assert given["given"] == [
        ("What a.py just printed", "3 headlines"),
        ("What earlier checks found, newest last", "- T1, said no: nothing\n- T2, said yes: Capital One buys Cars.com"),
    ]


@pytest.mark.asyncio
async def test_a_yes_carries_its_facts_with_their_sources_and_files(checker):
    checker.says = Answer(
        answer="yes", note="PNC signed.", files=["deal.md"],
        facts=[Fact(fact="Signed for $4.1B", source="8-K", as_of="2026-12-30"), Fact(fact="Fell 3.6%")],
    )
    assert await _look({"agent": "Any deal?"}) == Verdict(
        "wake", "PNC signed.\n- Signed for $4.1B (8-K, 2026-12-30)\n- Fell 3.6%\nFiles, kept until the next check: checks/w_1/deal.md"
    )


@pytest.mark.asyncio
async def test_an_unsure_checker_says_when_it_ran_out_of_steps(checker):
    checker.says, checker.took = Answer(answer="unsure", note="Two reports disagree."), 8
    assert (await _look({"agent": "Any deal?"})).note == "Two reports disagree. (It used all its steps.)"
    assert (await _look({"agent": "Any deal?", "steps": 12})).note == "Two reports disagree."


@pytest.mark.asyncio
async def test_only_the_looks_own_limit_reads_as_still_looking(checker, monkeypatch):
    async def hangs(*_, **__):
        await asyncio.sleep(30)

    checker.says = TimeoutError("connect")
    verdict = await _look({"agent": "brief"})
    assert (verdict.state, "still looking" in verdict.note) == ("failed", False)
    monkeypatch.setattr(look_mod, "LOOK_TIMEOUT_S", 0.01)
    monkeypatch.setattr(look_mod, "ask_checker", hangs)
    assert "still looking" in (await _look({"agent": "brief"})).note


@pytest.mark.asyncio
async def test_a_refused_model_is_a_failed_look_in_the_refusals_words(checker):
    checker.says = HTTPException(400, {"message": "Pick another model."})
    assert await _look({"agent": "brief"}) == Verdict("failed", "Pick another model.")
