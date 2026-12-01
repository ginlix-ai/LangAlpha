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

from src.server.database.wakeups import arm as arm_db
from src.server.database.wakeups import cancel as cancel_db
from src.server.database.wakeups import read as read_db
from src.server.database.wakeups.arm import WakeupSpec
from src.server.database.wakeups.cancel import CancelOutcome
from src.server.services.features import user_feature_enabled_or
from src.server.services.wakeups.changes import wakeups_changed
from src.server.services.wakeups import price_reading
from src.server.services.wakeups.listing import wakeup_out
from src.tools.wakeups import orders as order_wakeups
from src.tools.wakeups import price as price_wakeups
from src.tools.wakeups.call import parse_call
from src.tools.wakeups.clock import header
from src.tools.wakeups.describe import pending_line, set_line, short_desc
from src.tools.wakeups.models import WakeupArtifact, args_model
from src.tools.wakeups.price import PricePlan
from src.tools.wakeups.quiet import TOOL_NAME, changed_this_turn, quiet_refusal
from src.tools.wakeups.schedule import (
    MAX_PENDING,
    PCT_KINDS,
    OrderAsk,
    PriceAsk,
    Refused,
    WatchAsk,
    check_trigger,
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


class _Entry:
    """One trigger entry on its way to a row: its spec, or why it has none."""

    __slots__ = ("label", "spec", "problems", "price", "watch", "attempt", "last", "level")

    def __init__(self) -> None:
        self.label: Optional[str] = None
        self.spec: Optional[WakeupSpec] = None
        self.problems: List[str] = []
        self.price: Optional[PricePlan] = None
        # An order placed elsewhere, read once the entries before it are known.
        self.watch: Optional[WatchAsk] = None
        # The order an order entry watches, which its lines describe.
        self.attempt: Optional[Dict[str, Any]] = None
        self.last: Optional[float] = None
        self.level: Optional[float] = None

    def row_of(self, row: Mapping[str, Any]) -> Dict[str, Any]:
        """``row`` (or a spec read as one) as the renderers read it."""
        return {**row, "attempt": self.attempt} if self.attempt is not None else dict(row)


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

    # Both changes first and the monitors told at once, so a read-back that
    # fails after them cannot hide what they did.
    outcomes: List[CancelOutcome] = []
    if call.cancel is not None:
        outcomes = await cancel_db.cancel_wakeups(
            thread_id, None if call.cancel == "all" else list(call.cancel), by="agent"
        )
    armed: List[Tuple[Dict[str, Any], _Entry]] = []
    refused: List[str] = []
    if call.triggers:
        armed, refused = await _set(
            call.triggers, thread_id, user_id, user_tz, now, watch_elsewhere=watch_elsewhere
        )
    if any(
        o.outcome in _ENDED and o.row is not None and o.row.get("kind") == "price"
        for o in outcomes
    ) or any(row.get("kind") == "price" for row, _entry in armed):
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
        if refusal is None:
            sections.append(TOOL_RESULTS["quiet_ok"])
            artifact["quiet"] = True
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


class _WatchRoom:
    """The slots this call's watches may still take, counted once, before the
    first brokerage read: a watch the cap would refuse is a read for nothing."""

    def __init__(self, thread_id: str) -> None:
        self._thread_id = thread_id
        self._left: Optional[int] = None
        self._followed: set[str] = set()

    async def _count(self) -> None:
        if self._left is None:
            pending = await read_db.list_pending(self._thread_id)
            self._left = MAX_PENDING - len(pending)
            self._followed = {str(w["attempt_id"]) for w in pending if w.get("attempt_id")}

    async def follows(self, attempt_id: str) -> bool:
        await self._count()
        return attempt_id in self._followed

    async def take(self) -> bool:
        await self._count()
        if self._left <= 0:
            return False
        self._left -= 1
        return True

    def give(self) -> None:
        if self._left is not None:
            self._left += 1

    async def spend(self, spec: WakeupSpec) -> None:
        """An entry ahead of the watches that the arm will give a slot, unless
        it follows an order a wakeup already follows, which it reuses."""
        await self._count()
        if spec.kind == "order" and spec.attempt_id:
            if spec.attempt_id in self._followed:
                return
            self._followed.add(spec.attempt_id)
        self._left -= 1

    def hold(self, attempt_id: str) -> None:
        self._followed.add(attempt_id)


async def _read_watches(
    entries: List[_Entry], thread_id: str, user_id: Any, now: datetime
) -> None:
    """Read each watched order in entry order, the order the arm fills slots
    in, so a watch the entries before it leave no room for reads nothing."""
    if not any(e.watch is not None for e in entries):
        return
    room = _WatchRoom(thread_id)
    for e in entries:
        if e.watch is not None:
            try:
                e.attempt, e.spec = await order_wakeups.watch_spec(
                    thread_id, user_id, e.watch, now, room=room
                )
            except Refused as r:
                e.label = e.label or r.label
                e.problems = r.lines
        elif e.spec is not None and not e.problems:
            await room.spend(e.spec)


async def _entry_for(
    raw: Any,
    thread_id: str,
    user_id: Any,
    user_tz: str,
    now: datetime,
    *,
    watch_elsewhere: bool = True,
) -> _Entry:
    """An entry checked as far as it can be before prices are fetched: a
    timer's spec, a price's plan, an order's spec, or its refusal."""
    entry = _Entry()
    try:
        ask = check_trigger(raw, now, user_tz)
        entry.label = ask.label
        if isinstance(ask, PriceAsk):
            entry.price = price_wakeups.plan_price(ask)
        elif isinstance(ask, OrderAsk):
            entry.attempt, entry.spec = await order_wakeups.order_spec(thread_id, ask, now)
        elif isinstance(ask, WatchAsk):
            if not watch_elsewhere:
                raise Refused(
                    BUILD_TOOL_RESULTS["watch_no_grant"].format(
                        id=ask.order_id, brokerage=ask.brokerage
                    )
                )
            entry.watch = ask
        else:
            entry.spec = ask
    except Refused as e:
        entry.label = entry.label or e.label
        entry.problems = e.lines
    return entry


async def _set(
    triggers: List[Any],
    thread_id: str,
    user_id: Any,
    user_tz: str,
    now: datetime,
    *,
    watch_elsewhere: bool = True,
) -> Tuple[List[Tuple[Dict[str, Any], _Entry]], List[str]]:
    """Arm every valid entry; ``([(row, entry)], refusal lines)`` in entry order."""
    many = len(triggers) > 1
    if not await _flag_on(user_id):
        return [], [BUILD_TOOL_RESULTS["setting_off"]]

    entries = [
        await _entry_for(raw, thread_id, user_id, user_tz, now, watch_elsewhere=watch_elsewhere)
        for raw in triggers
    ]
    priced = [e for e in entries if e.price is not None]
    if priced:
        snaps = await price_reading.snapshots(
            [(e.price.listing.key, e.price.listing.market) for e in priced], user_id
        )
        for e in priced:
            listing = (e.price.listing.key, e.price.listing.market)
            try:
                e.spec, e.last, e.level = price_wakeups.price_spec(
                    e.price, e.label, snaps.get(listing) or {}, now
                )
            except Refused as r:
                e.problems = r.lines
    await _read_watches(entries, thread_id, user_id, now)

    ready = [e for e in entries if e.spec is not None and not e.problems]
    armed: List[Tuple[Dict[str, Any], _Entry]] = []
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


async def _end_overtaken(
    thread_id: str, armed: Sequence[Tuple[Dict[str, Any], _Entry]]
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
    if any(row.get("kind") == "price" for row, _ in armed):
        await wakeups_changed(thread_id)
    return True


# ---------------------------------------------------------------------------
# Listing
# ---------------------------------------------------------------------------


async def _pending_block(
    thread_id: str,
    user_id: Any,
    user_tz: str,
    now: datetime,
    armed: Sequence[Tuple[Dict[str, Any], _Entry]] = (),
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
    # A level row needs no price, so a listing of levels fetches nothing.
    prices = await price_reading.price_readings(
        [r for r in rows if r["wakeup_id"] not in new and r.get("price_kind") in PCT_KINDS],
        user_id,
        now,
    )
    lines: List[str] = []
    for row in rows:
        wid = row["wakeup_id"]
        if wid in new:
            shown, entry = new[wid]
            reading = price_reading.PriceReading(entry.last, entry.level)
            lines.append(set_line(shown, now, user_tz, reading=reading))
        else:
            reading = prices.get(wid, price_reading.PriceReading())
            lines.append(pending_line(row, now, user_tz, reading=reading))
    return header(user_tz, now) + "\n" + "\n".join(lines)


__all__ = ["ScheduleWakeupTool", "TOOL_NAME", "build_schedule_wakeup_tool"]
