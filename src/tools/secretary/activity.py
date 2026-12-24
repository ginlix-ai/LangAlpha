"""What the user has been doing, as the Chief of Staff's ``<activity>`` block states it.

Read once per turn as the agent is built. The baseline freezes it with the rest
of the thread's context, so a change underneath it (a hand-off finishing, an
automation running) reaches the model as one activity row rather than as a
re-rendered block. That is also why it carries no price: a quote would file a
row on almost every turn while the market is open.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Collection, Mapping, Sequence
from datetime import date, datetime, time, timezone as dt_timezone
from typing import Any

from harness.agent.middleware.runtime_context.epoch import MACHINE_PHRASES
from src.server.database.automation_executions import list_settled_since
from src.server.database.conversation.threads_read import get_recent_threads_for_user
from src.server.database.workspace import get_workspaces_for_user
from src.server.services import thread_handles, user_data_parts
from src.server.contracts.thread_lifecycle import project_lifecycle
from src.tools.secretary.utils import ComputerPlacement, PlacedComputer
from src.server.contracts.wakeup_clock import Zone, user_zone_of, zone_name

logger = logging.getLogger(__name__)

RECENT_WORKSPACES = 5
RECENT_THREADS = 5
AUTOMATION_RUNS = 10

_EXCERPT_CHARS = 160
_TITLE_CHARS = 80
# A path is copied into a call, so it is never cut short.
_PATH_CHARS = 4096
# Nor is a computer's name, which a call passes back as `computer`: the
# column holds 255.
_NAME_CHARS = 255

_OWN_MACHINE = (
    "On a machine of the user's own, everything outside its root and "
    "`~/.langalpha` (the Python and tools commands run with) is the user's: "
    "their files, apps, settings and sign-ins. Open or change anything there, "
    "or act with their sign-ins, only when the user asks you to."
)
_STOPPED = (
    "A call on a stopped computer starts it first, which delays that call, "
    "and the computer then stays on until it is idle again. Tell the user when "
    "a call of yours starts one."
)
_MAC_TOOLS = (
    "A Mac's command line tools are not GNU's: `sed -i` needs `''`, and "
    "`date -d`, `grep -P`, `stat -c`, `find -printf` and `timeout` don't "
    "exist. Its bash may be version 3.2, without `declare -A` or `mapfile`."
)

# The read sits on the turn's critical path, beside the agent build.
_READ_TIMEOUT_S = 2.0

# Keyed on every public status, which project_lifecycle always answers in, so
# a thread line indexes it directly. Idle is a thread with no run yet.
_THREAD_STATUS = {
    "idle": "not started",
    "queued": "queued",
    "running": "running",
    "recovering": "running",
    "stopping": "stopping",
    "interrupted": "waiting for an answer",
    "completed": "finished",
    "failed": "failed",
    "cancelled": "stopped",
}
_RUN_STATUS = {"completed": "finished", "failed": "failed", "timeout": "timed out"}
# The two failures the user has to act on, not the automation.
_RUN_FAILURE = {
    "usage_limit": "a usage limit stopped it",
    "claude_plan": "the Claude plan's limit stopped it",
    "plan_limit": "a subscription's usage limit stopped it",
    "provider_auth": "the provider rejected the user's own key",
}


async def read_activity(
    user_id: str,
    *,
    home_id: str,
    thread_id: str | None,
    timezone: str,
    computers: Sequence[Mapping[str, Any]],
) -> str | None:
    """The ``<activity>`` text, or None when a read did not answer or render.

    None rather than a partial block: the baseline reads None as a source that
    has not answered and asks again next turn, where a partial block would
    freeze as the truth and file a row once the missing part came back.
    ``computers`` is the roster the build read once for this block and for
    its tools, so the block never names a computer the tools cannot take.
    """
    zone = user_zone_of(timezone)
    today = _now().astimezone(zone).date()
    try:
        (workspaces, total), threads, runs, *sections = await asyncio.wait_for(
            asyncio.gather(
                get_workspaces_for_user(
                    user_id, limit=RECENT_WORKSPACES, sort_by="recent"
                ),
                get_recent_threads_for_user(
                    user_id, exclude_thread_id=thread_id, limit=RECENT_THREADS
                ),
                list_settled_since(
                    user_id,
                    datetime.combine(today, time(), zone),
                    limit=AUTOMATION_RUNS,
                ),
                *user_data_parts.activity_sections(user_id),
            ),
            timeout=_READ_TIMEOUT_S,
        )
        handles = await _handles(threads, runs)
        return render_activity(
            workspaces=workspaces,
            workspace_total=total,
            threads=threads,
            runs=runs,
            handles=handles,
            sections=sections,
            home_id=home_id,
            placement=ComputerPlacement.from_rows(computers),
            zone=zone,
            today=today,
        )
    except Exception:  # noqa: BLE001 - context is never worth failing a turn for
        logger.warning("[activity] read or render failed", exc_info=True)
        return None


async def _handles(threads: list[dict[str, Any]], runs: list[dict[str, Any]]) -> dict[str, str]:
    """The handles of the threads the block lists: a recent thread's from
    its row, an automation run's thread's read here."""
    found = {str(t["conversation_thread_id"]): t["handle"] for t in threads if t.get("handle")}
    run_ids = [r["conversation_thread_id"] for r in runs if r.get("conversation_thread_id")]
    return found | (await thread_handles.handles(run_ids) if run_ids else {})


def _thread_ref(thread_id: Any, handles: Mapping[str, str]) -> str:
    """A thread as the block shows it: by its handle, else its id."""
    handle = handles.get(str(thread_id))
    return f"thread `{handle}`" if handle else f"thread_id `{thread_id}`"


def render_activity(
    *,
    workspaces: list[dict[str, Any]],
    workspace_total: int,
    threads: list[dict[str, Any]],
    runs: list[dict[str, Any]],
    home_id: str,
    zone: Zone,
    today: date,
    placement: ComputerPlacement = ComputerPlacement(),
    sections: Sequence[str] = (),
    handles: Mapping[str, str] | None = None,
) -> str:
    """The block's text: byte-identical for equal rows, and empty for none.

    Dates rather than times, except for today's runs, so the text moves when
    something happened rather than when the clock did. A workspace names its
    folder and its computer as ``placement`` has them, so with none it names
    neither. ``sections`` are the running packs' own, in pack order, each
    left out when empty. ``handles`` are the threads' handles, which show
    them where they have one.
    """
    handles = handles or {}
    parts: list[str] = []
    if placement.computers:
        parts.append(_computers_section(placement.computers.values()))
    if workspaces:
        parts.append(
            "\n".join(
                [
                    "Recently active workspaces "
                    f"({len(workspaces)} of {workspace_total}):",
                    *(
                        _workspace_line(ws, placement, zone)
                        for ws in workspaces
                    ),
                ]
            )
        )
    if threads:
        parts.append(
            "\n".join(
                [
                    "Recent threads, this one aside:",
                    *(_thread_line(thread, home_id, zone, handles) for thread in threads),
                ]
            )
        )
    if runs:
        parts.append(
            "\n".join(
                [
                    f"Automation runs today, {today.isoformat()} ({zone_name(zone)}):",
                    *(_run_line(run, zone, handles) for run in runs),
                ]
            )
        )
    parts.extend(section for section in sections if section)
    return "\n\n".join(parts)


def _computers_section(computers: Collection[PlacedComputer]) -> str:
    """The user's computers, for the ``computer`` the machine tools take, with
    what working on one of the user's own machines asks of the agent: what an
    analyst there is told about it (``ANALYST_MACHINE``, ``MAC_TOOLS``). Home's
    own computer is left out of those lines: ``<workspace>`` already says them
    of it (``HOME_MACHINE``, ``MAC_TOOLS``)."""
    lines = [
        "The user's computers. To work on another one, pass its name as "
        "`computer` to Bash, ExecuteCode, Read, Write, Edit, Glob or Grep. "
        "Paths there are that machine's own: write them whole. Without "
        "`computer`, the tools run in Home:",
        *(_computer_line(c) for c in computers),
    ]
    if any(c.state == "stopped" for c in computers):
        lines.append(_STOPPED)
    others = [c for c in computers if not c.is_home]
    if any(c.machine for c in others):
        lines.append(_OWN_MACHINE)
    if any(c.machine.endswith("_mac") for c in others):
        lines.append(_MAC_TOOLS)
    return "\n".join(lines)


def _computer_line(computer: PlacedComputer) -> str:
    facts = []
    if computer.is_home:
        facts.append("where you run, in Home")
    if phrase := MACHINE_PHRASES.get(computer.machine):
        facts.append(phrase)
    if computer.root:
        facts.append(f"root `{_path_text(computer.root)}`")
    if computer.state == "stopped":
        facts.append("stopped")
    elif computer.state == "failed":
        facts.append("failed: the user repairs or rebuilds it in Computers")
    return f'- "{one_line(computer.name, _NAME_CHARS)}" ({", ".join(facts)})'


def _workspace_line(
    ws: dict[str, Any], placement: ComputerPlacement, zone: Zone
) -> str:
    name = one_line(ws.get("name"), _TITLE_CHARS) or "Untitled"
    described = one_line(ws.get("description"), _EXCERPT_CHARS)
    facts = []
    active = ws.get("last_activity_at") or ws.get("updated_at")
    if active:
        facts.append(f"last active {_date(active, zone)}")
    if computer := placement.computer(ws):
        facts.append(f'computer "{one_line(computer, _NAME_CHARS)}"')
    if machine := placement.machine(ws):
        facts.append(machine)
    if path := placement.path(ws):
        facts.append(f"folder `{_path_text(path)}`")
    elif folder := ws.get("dir_name"):
        facts.append(f"folder `{_path_text(folder)}`")
    facts.append(f"workspace_id `{ws['workspace_id']}`")
    return f"- {name}{f': {described}' if described else ''} ({', '.join(facts)})"


def _thread_line(
    thread: dict[str, Any], home_id: str, zone: Zone, handles: Mapping[str, str]
) -> str:
    where = (
        "Home"
        if str(thread["workspace_id"]) == home_id
        else one_line(thread.get("workspace_name"), _TITLE_CHARS)
    )
    title = one_line(thread.get("title"), _TITLE_CHARS) or "Untitled"
    status = _THREAD_STATUS[project_lifecycle(thread)["run_status"]]
    return (
        f'- "{title}" in {where}: {status}, '
        f"{_date(thread['updated_at'], zone)} "
        f"({_thread_ref(thread['conversation_thread_id'], handles)})"
    )


def _run_line(run: dict[str, Any], zone: Zone, handles: Mapping[str, str]) -> str:
    name = one_line(run.get("automation_name"), _TITLE_CHARS) or "Untitled"
    status = str(run["status"])
    said = (
        one_line(run.get("excerpt"), _EXCERPT_CHARS)
        if status == "completed"
        else _RUN_FAILURE.get(str(run.get("failure_reason")))
        or one_line(run.get("error_message"), _EXCERPT_CHARS)
    )
    line = (
        f"- {run['completed_at'].astimezone(zone):%H:%M} {name}, "
        f"{_RUN_STATUS.get(status, status)}{f': {said}' if said else ''}"
    )
    thread = run.get("conversation_thread_id")
    return f"{line} ({_thread_ref(thread, handles)})" if thread else line


def _date(value: datetime, zone: Zone) -> str:
    return value.astimezone(zone).date().isoformat()


def _path_text(value: Any) -> str:
    """A path the agent passes back whole, so it reads as the machine spells
    it: its spaces stay, since two in a row name another folder, and so do its
    angle brackets, which no tool decodes. Only ``</``, which could close the
    block early, is escaped; a folder's name holds no slash, so only a root
    that holds it, or ends in ``<`` before a folder, ever needs it, and such a
    path is the one the agent cannot pass back as written. A line break, which
    a line here cannot hold, reads as a space."""
    text = " ".join(str(value or "").splitlines())[:_PATH_CHARS]
    return text.replace("</", "&lt;/")


def one_line(value: Any, cap: int) -> str:
    """Free text the user or an agent wrote, made safe to sit inside the block.

    Only the angle brackets are escaped: they are what could close the element
    early, and an escaped ampersand would hand the model "S&amp;P" to repeat.
    """
    text = " ".join(str(value or "").split())
    if len(text) > cap:
        text = text[: cap - 1].rstrip() + "…"
    return text.replace("<", "&lt;").replace(">", "&gt;")


def _now() -> datetime:
    return datetime.now(dt_timezone.utc)
