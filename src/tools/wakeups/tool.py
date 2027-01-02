"""`schedule_wakeup`: the agent sets, cancels and lists its own follow-ups on
a thread, and ends a turn a wakeup started without a reply.

A ``BaseTool`` subclass rather than a decorated function because the call is
validated here, not by pydantic before it: a generic validation error would
replace the per-entry refusals the model is meant to read, and one bad entry
would sink the good ones sent beside it. The schema the model sees is still
the strict one.
"""

from __future__ import annotations

import inspect
import logging
from dataclasses import asdict
from functools import cache
from datetime import datetime, timezone
from typing import Annotated, Any, Dict, List, Literal, Mapping, Optional, Sequence, Tuple

from langchain_core.messages import ToolMessage
from langchain_core.runnables import RunnableConfig
from langchain_core.tools import BaseTool, InjectedToolCallId
from langgraph.prebuilt import InjectedState
from pydantic import BaseModel

from harness.agent.middleware.wakeups import TOOL_NAME
from harness.agent.wire import ENDS_TURN
from src.server.contracts.group_chat import TEAMMATE_CALL_CONFIG_KEY
from src.server.database.wakeups import arm as arm_db
from src.server.database.wakeups import cancel as cancel_db
from src.server.database.wakeups import read as read_db
from src.server.database.wakeups.cancel import CancelOutcome
from src.server.services.features import user_feature_enabled_or
from src.server.services.wakeups.changes import wakeups_changed
from src.server.services.wakeups.listing import wakeup_out
from src.tools.wakeups.call import parse_call
from src.server.contracts.wakeup_clock import header
from src.tools.wakeups.describe import pending_line, set_line, short_desc
from src.tools.wakeups.kinds import (
    BASE_KINDS,
    SetCall,
    SetEntry,
    handler,
    hinted,
    pack_kinds,
    runs,
)
from src.tools.wakeups.models import WakeupArtifact, args_model
from src.tools.wakeups.quiet import changed_this_turn, quiet_refusal
from src.tools.wakeups.schedule import (
    MAX_PENDING,
    Refused,
    check_entry,
    kinds,
    refusal_lines,
)
from src.tools.wakeups.wording import (
    BUILD_TOOL_RESULTS,
    TEMPLATES,
    TOOL_RESULTS,
    schedule_wakeup_doc,
)

logger = logging.getLogger(__name__)

_ENDED = ("cancelled", "cancelled_in_flight")
_QUIET_REFUSALS = {
    "user_turn": TOOL_RESULTS["quiet_refused"],
    "acted": BUILD_TOOL_RESULTS["quiet_refused_acted"],
    "other_calls": BUILD_TOOL_RESULTS["quiet_refused_calls"],
    "check_failed": BUILD_TOOL_RESULTS["quiet_refused_check"],
}


@cache
def _tool_input(offered: Tuple[str, ...]) -> type[BaseModel]:
    """The model's arguments plus what the tool node injects, which
    ``tool_call_schema`` leaves out of what the model sees."""

    class _ToolInput(args_model(offered)):  # type: ignore[misc]
        state: Annotated[Optional[dict], InjectedState] = None
        tool_call_id: Annotated[Optional[str], InjectedToolCallId] = None

    return _ToolInput


def _artifact(*, changed: bool = False) -> WakeupArtifact:
    return WakeupArtifact(quiet=False, changed=changed, set=[], cancelled=[])


def _listed(rows: Sequence[Mapping[str, Any]], now: datetime) -> List[Dict[str, Any]]:
    """Rows the call changed, in the listing's shape, for the transcript to
    name. One the listing cannot read is left out rather than failing a call
    whose changes are already committed and told in its text."""
    shown: List[Dict[str, Any]] = []
    for row in rows:
        try:
            shown.append(wakeup_out(dict(row), now).model_dump(mode="json"))
        except Exception:
            logger.warning("[Wakeups] could not list a changed wakeup", exc_info=True)
    return shown


async def _flag_on(user_id: Optional[str]) -> bool:
    """The setting as it is now: a turn built while it was on keeps the tool
    after the user turns it off. Fails open, since the build read it on."""
    if not user_id:
        return True
    return await user_feature_enabled_or(str(user_id), "wakeups", on_error=True)


class ScheduleWakeupTool(BaseTool):
    """Built by ``build_schedule_wakeup_tool``: its description and schema
    name only the kinds this deployment fires, so neither has a default."""

    name: str = TOOL_NAME
    description: str
    args_schema: type[BaseModel]
    response_format: Literal["content", "content_and_artifact"] = "content_and_artifact"
    # Watching an order placed elsewhere reads the user's own brokerage, which
    # a turn that may not use the sender's own data never reaches.
    watch_elsewhere: bool = True

    def _parse_input(self, tool_input: Any, tool_call_id: Optional[str]) -> Dict[str, Any]:
        args = dict(tool_input) if isinstance(tool_input, dict) else {}
        args["tool_call_id"] = tool_call_id
        return args

    def _run(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError("schedule_wakeup is async only")

    async def _arun(self, *, run_config: RunnableConfig, **kwargs: Any) -> Tuple[Any, WakeupArtifact]:
        call_id = kwargs.pop("tool_call_id", None)
        state = kwargs.pop("state", None) or {}
        configurable = (run_config or {}).get("configurable") or {}
        text, artifact, error = await _execute(
            kwargs, state, configurable, watch_elsewhere=self.watch_elsewhere
        )
        if call_id is None:
            return text, artifact
        message = ToolMessage(
            content=text,
            artifact=artifact,
            tool_call_id=call_id,
            name=self.name,
            status="error" if error else "success",
        )
        return message, artifact


def build_schedule_wakeup_tool(*, watch_elsewhere: bool = True) -> BaseTool:
    """The tool for the kinds this deployment fires, read here so a caller
    below the packs builds it without knowing them."""
    offered = kinds()
    return ScheduleWakeupTool(
        watch_elsewhere=watch_elsewhere,
        description=inspect.cleandoc(schedule_wakeup_doc(offered)),
        args_schema=_tool_input(offered),
    )


# ---------------------------------------------------------------------------
# One call
# ---------------------------------------------------------------------------


async def _execute(
    args: Dict[str, Any],
    state: Mapping[str, Any],
    configurable: Mapping[str, Any],
    *,
    watch_elsewhere: bool = True,
) -> Tuple[str, WakeupArtifact, bool]:
    """``(text, artifact, is_error)`` in the harness's order: argument
    problems, cancel, set, refusals, the listing, quiet, or the listing alone."""
    thread_id = configurable.get("thread_id")
    user_id = configurable.get("user_id")
    user_tz = str(configurable.get("timezone") or "UTC")
    messages: Sequence[Any] = list(state.get("messages") or [])
    now = datetime.now(timezone.utc)

    call = parse_call(args)
    if call.problems:
        text = BUILD_TOOL_RESULTS["top_header"] + "\n" + "\n".join(call.problems)
        return text, _artifact(changed=changed_this_turn(messages, args)), False
    if not thread_id:
        # A build outside a thread never binds the tool; this guards a caller
        # that invokes it directly.
        return TOOL_RESULTS["none"], _artifact(), False
    if (call.triggers or call.cancel is not None) and configurable.get(TEAMMATE_CALL_CONFIG_KEY):
        # A wakeup would come back as the user's own turn, on a teammate's words.
        return BUILD_TOOL_RESULTS["teammate_call"], _artifact(changed=changed_this_turn(messages, args)), True

    # Both changes first and the monitors told at once, so a read-back that
    # fails after them cannot hide what they did.
    outcomes: List[CancelOutcome] = []
    if call.cancel is not None:
        outcomes = await cancel_db.cancel_wakeups(
            thread_id, None if call.cancel == "all" else list(call.cancel), by="agent"
        )
    armed: List[Tuple[Dict[str, Any], SetEntry]] = []
    refused: List[str] = []
    if call.triggers:
        armed, refused = await _set(
            call.triggers, thread_id, user_id, user_tz, now, watch_elsewhere=watch_elsewhere
        )
    if hinted(
        [o.row.get("kind") for o in outcomes if o.outcome in _ENDED and o.row is not None]
        + [row.get("kind") for row, _entry in armed]
    ):
        await wakeups_changed(thread_id)

    sections: List[str] = []
    if call.cancel is not None:
        sections.extend(_cancel_lines(outcomes))
    if armed:
        block = await _pending_block(thread_id, user_id, user_tz, now, armed)
        ids = ", ".join(row["short_id"] for row, _ in armed)
        sections.append(f"Set {ids}. {block}")
    if refused:
        sections.append(TOOL_RESULTS["refused_header"] + "\n" + "\n".join(refused))
    if not armed and (call.cancel is not None or refused):
        block = await _pending_block(thread_id, user_id, user_tz, now)
        if block is not None:
            sections.append(block)

    artifact = _artifact(changed=changed_this_turn(messages, args))
    artifact["set"] = _listed([row for row, _ in armed], now)
    artifact["cancelled"] = _listed(
        [o.row for o in outcomes if o.outcome in _ENDED and o.row is not None], now
    )
    error = False
    if call.quiet is not None:
        refusal = quiet_refusal(messages, configurable)
        if refusal is None and await _check_failing(thread_id, configurable.get("run_id")):
            refusal = "check_failed"
        if refusal is None:
            sections.append(TOOL_RESULTS["quiet_ok"])
            artifact["quiet"] = True
            artifact[ENDS_TURN] = True
        else:
            sections.append(_QUIET_REFUSALS[refusal])
            error = True
    if call.cancel is None and not call.triggers and call.quiet is None:
        block = await _pending_block(thread_id, user_id, user_tz, now)
        if block is None:
            # Nothing was asked but the listing, so its failure is the call's.
            raise RuntimeError("the pending wakeups could not be read")
        sections.append(block)
    return "\n".join(sections) or TOOL_RESULTS["none"], artifact, error


async def _check_failing(thread_id: str, run_id: Any) -> bool:
    try:
        return await read_db.failing_check_told(thread_id, run_id)
    except Exception:
        # The call's changes are committed, so its answer must not be an error.
        logger.warning("[Wakeups] could not read whether a check still fails", exc_info=True)
        return False


# ---------------------------------------------------------------------------
# Cancel
# ---------------------------------------------------------------------------


def _cancel_lines(outcomes: List[CancelOutcome]) -> List[str]:
    by_id = {o.row["wakeup_id"]: o.row for o in outcomes if o.row is not None}
    done: List[str] = []
    lines: List[str] = []
    # In the order they were set, as the listing reads; ids with no row last.
    known = sorted(
        (o for o in outcomes if o.wakeup_id in by_id),
        key=lambda o: str(by_id[o.wakeup_id].get("created_at") or ""),
    )
    for o in [*known, *(o for o in outcomes if o.wakeup_id not in by_id)]:
        row = by_id.get(o.wakeup_id)
        if o.outcome == "cancelled" and row is not None:
            done.append(f"{o.short_id} ({short_desc(row)})")
        elif o.outcome == "cancelled_in_flight" and row is not None:
            lines.append(
                BUILD_TOOL_RESULTS["cancelled_in_flight"].format(
                    desc=f"{o.short_id} ({short_desc(row)})",
                    n=int(row.get("last_fired_seq") or 0),
                )
            )
        elif o.outcome == "too_late":
            lines.append(TEMPLATES["cancel_late"].format(id=o.short_id))
        else:
            lines.append(TEMPLATES["cancel_unknown"].format(id=o.short_id))
    if done:
        lines.insert(0, TEMPLATES["cancelled"].format(items=", ".join(done)))
    return lines


# ---------------------------------------------------------------------------
# Set
# ---------------------------------------------------------------------------


def _entry_for(raw: Any, now: datetime, user_tz: str) -> SetEntry:
    """An entry checked as far as it can be with no I/O: a timer's spec, a
    pack kind's ask, or its refusal."""
    entry = SetEntry()
    try:
        entry.kind, entry.label, ask = check_entry(raw, now, user_tz)
    except Refused as e:
        entry.label = e.label
        entry.problems = e.lines
        return entry
    if entry.kind in BASE_KINDS:
        entry.spec = ask
    else:
        entry.ask = ask
    return entry


async def _set(
    triggers: List[Any],
    thread_id: str,
    user_id: Any,
    user_tz: str,
    now: datetime,
    *,
    watch_elsewhere: bool = True,
) -> Tuple[List[Tuple[Dict[str, Any], SetEntry]], List[str]]:
    """Arm every valid entry; ``([(row, entry)], refusal lines)`` in entry order."""
    many = len(triggers) > 1
    if not await _flag_on(user_id):
        return [], [BUILD_TOOL_RESULTS["setting_off"]]

    entries = [_entry_for(raw, now, user_tz) for raw in triggers]
    call = SetCall(
        thread_id=thread_id,
        user_id=user_id,
        user_tz=user_tz,
        now=now,
        own_data=watch_elsewhere,
        entries=tuple(entries),
    )
    # In pack_kinds order, so a kind sees the specs of the kinds before it.
    for kind in pack_kinds():
        mine = [e for e in entries if e.kind == kind and not e.problems]
        kind_handler = handler(kind)
        if mine and runs(kind) and kind_handler is not None and kind_handler.resolve is not None:
            await kind_handler.resolve(mine, call)
    for e in entries:
        if e.spec is None and not e.problems:
            e.problems = [BUILD_TOOL_RESULTS["kind_unsettable"].format(kind=e.kind)]

    await _refuse_checks(entries, user_id, shared=not watch_elsewhere)
    ready = [e for e in entries if e.spec is not None and not e.problems]
    armed: List[Tuple[Dict[str, Any], SetEntry]] = []
    if ready:
        try:
            if not user_id:
                raise RuntimeError("no user to set wakeups for")
            rows = await arm_db.arm_wakeups(
                thread_id, str(user_id), [e.spec for e in ready], cap=MAX_PENDING
            )
        except Exception:
            logger.warning("[Wakeups] arming failed thread_id=%s", thread_id, exc_info=True)
            for e in ready:
                # Unlabelled: a refusal names its entry by the label itself.
                row = e.row_of({**asdict(e.spec), "label": None})
                e.problems = [BUILD_TOOL_RESULTS["save_failed"].format(desc=short_desc(row))]
        else:
            for row, e in zip(rows, ready):
                if row is None:
                    e.problems = [TOOL_RESULTS["refused_cap"]]
                else:
                    armed.append((e.row_of(row), e))
    if armed and not await _flag_on(user_id) and await _end_overtaken(thread_id, armed):
        return [], [BUILD_TOOL_RESULTS["setting_off"]]

    refused: List[str] = []
    for e in entries:
        refused.extend(refusal_lines(e.label, e.problems, many=many))
    return armed, refused


async def _refuse_checks(entries: Sequence[SetEntry], user_id: Any, *, shared: bool) -> None:
    """Refuse an entry whose check could not run as asked, now rather than at
    its first look."""
    from src.server.services.checks.checker import refusal

    for e in entries:
        check = (e.spec.check or {}) if e.spec is not None and not e.problems else {}
        if check and user_id and (why := await refusal(check, str(user_id), shared=shared)):
            e.problems = [BUILD_TOOL_RESULTS["check_refused"].format(why=why.rstrip("."))]


async def _end_overtaken(
    thread_id: str, armed: Sequence[Tuple[Dict[str, Any], SetEntry]]
) -> bool:
    """End what was just set when the setting turned off during the call: the
    off sweep may have read before these rows committed. False when that
    fails, and the rows stand as set; delivery ends them while it stays off."""
    try:
        await cancel_db.cancel_wakeups(
            thread_id, [str(row["wakeup_id"]) for row, _ in armed], by="setting_off"
        )
    except Exception:
        logger.warning(
            "[Wakeups] ending a set the setting overtook failed thread_id=%s",
            thread_id,
            exc_info=True,
        )
        return False
    if hinted([row.get("kind") for row, _ in armed]):
        await wakeups_changed(thread_id)
    return True


# ---------------------------------------------------------------------------
# Listing
# ---------------------------------------------------------------------------


async def _readings(rows: List[Dict[str, Any]], user_id: Any, now: datetime) -> Dict[str, Any]:
    """What each running kind shows beside its rows' lines, read only for
    the rows whose line shows one, so a listing that shows none reads
    nothing."""
    by_kind: Dict[str, List[Dict[str, Any]]] = {}
    for row in rows:
        by_kind.setdefault(str(row.get("kind")), []).append(row)
    readings: Dict[str, Any] = {}
    for kind in pack_kinds():
        kind_handler = handler(kind)
        batch = by_kind.get(kind)
        if batch and runs(kind) and kind_handler is not None and kind_handler.readings is not None:
            readings.update(
                await kind_handler.readings(batch, user_id, now, within=None, lines_only=True)
            )
    return readings


async def _pending_block(
    thread_id: str,
    user_id: Any,
    user_tz: str,
    now: datetime,
    armed: Sequence[Tuple[Dict[str, Any], SetEntry]] = (),
) -> Optional[str]:
    """The pending listing: entries just set as they were understood, the
    ones from before with their progress.

    A failed read falls back to what was just set, and with nothing set
    returns None, so a call that changed something still says what.
    """
    new = {row["wakeup_id"]: (row, entry) for row, entry in armed}
    try:
        rows = await read_db.list_pending(thread_id)
    except Exception:
        logger.warning("[Wakeups] pending read failed thread_id=%s", thread_id, exc_info=True)
        if not armed:
            return None
        rows = [row for row, _ in armed]
    if not rows and not armed:
        return TOOL_RESULTS["none"]
    readings = await _readings([r for r in rows if r["wakeup_id"] not in new], user_id, now)
    lines: List[str] = []
    for row in rows:
        wid = row["wakeup_id"]
        if wid in new:
            shown, entry = new[wid]
            lines.append(set_line(shown, now, user_tz, reading=entry.reading))
        else:
            lines.append(pending_line(row, now, user_tz, reading=readings.get(wid)))
    return header(user_tz, now) + "\n" + "\n".join(lines)


__all__ = ["ScheduleWakeupTool", "build_schedule_wakeup_tool"]
