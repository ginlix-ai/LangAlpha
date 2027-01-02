"""What a check looks at, and what it makes of it.

The spec names one of:

- ``ask``: a yes or no question about the public world, judged by a decision
  provider, or by the checker over the web where no provider answers;
- ``script``: a file in the workspace, run as the agent's own Bash runs one.
  It prints what it saw and a line starting ``WAKE:``, ``QUIET:`` or
  ``FAILED:``. One with none of them failed too: a script that caught its own
  error printed something, and must not pass for one that looked;
- ``agent``: a brief for the user's ``checker`` subagent (``checker.py``).
  With a ``script`` beside it the script runs first, and only what it prints
  without one of those lines is for the checker to weigh.

What a check found is data off the web or out of a script, so it reaches a
model quoted and never as the user's words.
"""

from __future__ import annotations

import asyncio
import logging
import re
import shlex
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any, Literal

from fastapi import HTTPException

from harness.agent.subagents.checker import Answer
from harness.core.project_context import project_bound
from src.server.services.checks import STEPS_DEFAULT
from src.server.services.checks.checker import ask_checker, now_text, bot_refusal, refusal_text, script_reach
from src.server.services.checks.computer import CheckComputer, Where, files_in

logger = logging.getLogger(__name__)

_LOG = "[Checks]"

# Safety stops, not budgets: a look that hangs would otherwise never end. Its
# steps are what keep a checker's spend in hand.
SCRIPT_TIMEOUT_S = 300
LOOK_TIMEOUT_S = 1800

# A decision this sure of yes wakes, this sure of no does not, and anything
# between is unsure.
_YES, _NO = 0.8, 0.2
# A question no provider answered: a search, a page where it takes one, the answer.
_ASK_STEPS = 3
_OUTPUT_CHARS = 8000
_FACTS_MAX = 5
_EARLIER_SHOWN = 5
_CUT_OFF = (
    "An earlier try at this look was cut off. If the script keeps what it has seen, "
    "that try may have recorded something new without telling you."
)
_UNJUDGED = "The checker failed, so nobody has judged what {path} printed, and it may not print it again: {printed}"
_UNJUDGED_CHARS = 3000
_PART_READ = (
    f"{{path}} printed {{n:,}} characters and the checker read the last {_OUTPUT_CHARS:,}, so nobody has judged "
    "the rest, and it may not print it again. Have the script print less at a look."
)
_SAYS = re.compile(r"^(WAKE|QUIET|FAILED):[ \t]*", re.MULTILINE)

State = Literal["quiet", "wake", "unsure", "failed", "not_run"]
_STATES: dict[str, State] = {"yes": "wake", "no": "quiet", "unsure": "unsure", "failed": "failed"}


@dataclass(frozen=True)
class Verdict:
    """What a look found. ``failed`` could not look, ``not_run`` was not let
    to. ``note`` never repeats an ``ask``'s question, which its readers show."""

    state: State
    note: str


async def look(spec: Mapping[str, Any], log: Sequence[Mapping[str, Any]], where: Where, user_id: str) -> Verdict:
    """What the check ``spec`` finds now. ``log`` is what the looks before it
    found. Never raises but for a cancel: a look that could not be taken is
    ``failed``, with why."""
    computer = CheckComputer(where, user_id)
    handed: dict[str, str] = {}
    verdict = None
    limit = asyncio.timeout(LOOK_TIMEOUT_S)
    try:
        async with limit:
            why = bot_refusal(spec)
            verdict = Verdict("failed", why) if why else await _look(spec, log, where, user_id, computer, handed)
    except TimeoutError:
        if limit.expired():
            verdict = Verdict("failed", f"it was still looking after {LOOK_TIMEOUT_S // 60} minutes, so it was stopped")
        else:
            verdict = _broke()
    except Exception as e:
        verdict = Verdict("failed", refusal_text(e)) if isinstance(e, HTTPException) else _broke()
    finally:
        # Only a quiet look has nothing to lose by being tried again unmarked.
        keep = verdict is None or verdict.state != "quiet"
        await asyncio.shield(computer.close(keep=keep))
    if verdict.state == "failed" and handed:
        # However the checker failed: logged as one failure among good looks,
        # what the script handed it would reach nobody, and may be noted as seen.
        [(path, printed)] = handed.items()
        return Verdict("unsure", f"{verdict.note}\n{_UNJUDGED.format(path=path, printed=_end_of(printed, _UNJUDGED_CHARS))}")
    return verdict


def _end_of(printed: str, most: int) -> str:
    """The last ``most`` characters of ``printed``, saying what was cut."""
    cut = len(printed) - most
    return f"[Cut: the first {cut:,} characters.]\n{printed[cut:]}" if cut > 0 else printed


def _broke() -> Verdict:
    import sys

    error = sys.exc_info()[0]
    logger.warning(f"{_LOG} a look stopped on an error", exc_info=True)
    return Verdict("failed", f"it stopped on an error ({error.__name__ if error else 'unknown'})")


async def _look(
    spec: Mapping[str, Any], log: Sequence[Mapping[str, Any]], where: Where, user_id: str, computer: CheckComputer,
    handed: dict[str, str],
) -> Verdict:
    """``look`` without its limits. What a script leaves the checker to judge
    goes in ``handed``, by the script's path."""
    given: list[tuple[str, str]] = []
    if path := spec.get("script"):
        ran = await _script(path, where, computer)
        if isinstance(ran, Verdict):
            return _after_script(ran, computer)
        if not spec.get("agent"):
            return Verdict("failed", f"{path} printed no WAKE:, QUIET: or FAILED: line: {ran[-500:]}")
        handed[path] = ran
        given.append((f"What {path} just printed", _end_of(ran, _OUTPUT_CHARS)))
    if brief := spec.get("agent"):
        if earlier := _earlier(log):
            given.append(("What earlier checks found, newest last", earlier))
        steps = spec.get("steps") or STEPS_DEFAULT
        answer, took = await ask_checker(
            brief, steps=steps, where=where, user_id=user_id, computer=computer, given=given,
            data=spec.get("data") or (), model=spec.get("model"),
        )
        found = _verdict(answer, where, ran_out=took >= steps)
        if not path:
            return found
        if len(ran) > _OUTPUT_CHARS and found.state != "failed":
            # Whatever it said of the part it read, it is no word on the rest.
            state = "unsure" if found.state == "quiet" else found.state
            return Verdict(state, f"{found.note}\n{_PART_READ.format(path=path, n=len(ran))}")
        return _after_script(found, computer)
    return await _ask(spec["ask"], where, user_id, computer)


def _after_script(found: Verdict, computer: CheckComputer) -> Verdict:
    """What a look with a script found. A no is not plain when an earlier try
    was cut off: its script may have noted something as seen and told nobody,
    so this one, and a checker reading it, saw nothing new."""
    if found.state == "quiet" and computer.cut_off:
        return Verdict("unsure", f"{found.note}\n{_CUT_OFF}")
    return found


def _earlier(log: Sequence[Mapping[str, Any]]) -> str:
    from src.tools.wakeups.describe import quoted_line

    said = {"wake": "said yes", "quiet": "said no", "unsure": "was unsure", "failed": "failed", "not_run": "did not run"}
    return "\n".join(f"- {e['at']}, {said[e['state']]}: {quoted_line(e['note'], 600)}" for e in log[-_EARLIER_SHOWN:])


def _verdict(answer: Answer, where: Where, *, ran_out: bool) -> Verdict:
    state = _STATES[answer.answer]
    note = answer.note.strip() or "it gave no reason"
    if state in ("quiet", "failed"):
        return Verdict(state, note)
    if state == "unsure" and ran_out:
        note += " (It used all its steps.)"
    lines = [note]
    for fact in answer.facts[:_FACTS_MAX]:
        source = ", ".join(x for x in (fact.source, fact.as_of) if x)
        lines.append(f"- {fact.fact}" + (f" ({source})" if source else ""))
    if answer.files:
        lines.append(f"Files, kept until the next check: {files_in(where, answer.files)}")
    return Verdict(state, "\n".join(lines))


async def _ask(question: str, where: Where, user_id: str, computer: CheckComputer) -> Verdict:
    from src.tools.web.decide import run_decide
    from src.tools.web.types import WebToolError

    try:
        decision = await run_decide(question, context=f"It is {now_text()}. Judge only what has happened by now.")
    except WebToolError as e:
        logger.info(f"{_LOG} no decision ({e.error.message}); asking the checker")
        answer, took = await ask_checker(
            f"Is the answer to this question yes, as of now? {question}",
            steps=_ASK_STEPS, where=where, user_id=user_id, computer=computer, web_only=True,
        )
        return _verdict(answer, where, ran_out=took >= _ASK_STEPS)
    p = decision.likelihood
    state: State = "wake" if p >= _YES else "quiet" if p <= _NO else "unsure"
    says = {"wake": "yes", "quiet": "no", "unsure": "not settled"}[state]
    read = "; ".join(f"{title} {url}" if title != url else url for title, url in decision.sources[:2])
    return Verdict(state, f"{says}, from {read}")


async def _script(path: str, where: Where, computer: CheckComputer) -> Verdict | str:
    """What the script says, or what it printed where it leaves that open."""
    place = await computer.open()
    with project_bound(place.project):
        ran = await place.sandbox.run_bounded(
            f"python3 -- {shlex.quote(path)}", limit_s=SCRIPT_TIMEOUT_S,
            workspace_id=where.workspace_id, thread_id=where.thread_id, allowed_servers=script_reach(place.registry),
        )
    await place.leaks.refresh()
    ran = replace(ran, output=place.leaks.redact(ran.output) or "")
    if ran.cut:
        return Verdict("failed", f"{path} was still running after {SCRIPT_TIMEOUT_S // 60} minutes, so it was stopped")
    printed = ran.output.strip()
    if ran.exit_code is None:
        return Verdict("failed", f"{path} could not run: {printed}")
    if ran.exit_code != 0:
        return Verdict("failed", f"{path} exited {ran.exit_code}: {printed[-500:] or 'it printed nothing'}")
    if not printed:
        return Verdict("failed", f"{path} printed nothing, so nothing says what it saw")
    said = {m[1] for m in _SAYS.finditer(printed)}
    if not said:
        return printed
    state: State = "wake" if "WAKE" in said else "failed" if "FAILED" in said else "quiet"
    return Verdict(state, _SAYS.sub("", printed).strip())
