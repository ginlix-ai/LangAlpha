"""Keeps the live view, and the engine, on the tab the browser shows.

When a page opens a tab (a link that opens one, a sign-in window) or one
closes, the engine makes another tab its active one but moves its stream there
only at its next command. With no command coming, a person watching would see
the old tab, and their input would land on it. So while the bridge runs, this
watches the browser's tabs over DevTools and, when one opens or closes, runs a
command that reads the tab list, which moves the stream. It waits out a
command that is running, since the engine may not have seen the tab by the time
that command ends, and never runs on a browser that is not up, which the
command would start.

The engine's active tab is not always the one Chrome shows. It takes every tab
it finds, a background one a person's ctrl-click opened too, and when a tab or
window closes it falls to the next in its own list, while Chrome shows the tab
it picks. A headed browser paints only the tabs it shows, so the stream would
stay on a picture that no longer changes, and every command, a person's
navigation as much as the agent's, would act on a tab no one sees. What Chrome
shows is what the person sees, so the read moves the engine there (``align``).
"""

from __future__ import annotations

import json
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlsplit

from . import care, launch
from .devtools import DevTools, DevToolsError, page_id
from .host import Host

_CONNECT_S = 3.0
# How long to wait before looking again for a browser, or for a command to end.
_LOOK_AGAIN_S = 1.0
# A window opening and loading its page changes the tabs in a burst, which
# moves the stream once.
_SETTLE_S = 0.3
# A page that keeps opening or closing tabs never goes still, so the read waits
# no longer than this after the first change.
_SETTLE_MAX_S = 2.0
_STEP_S = 10.0
# A read that fails is tried this many times in all: each try holds the
# agent's next command for up to _STEP_S, so an engine that keeps failing is
# left to the agent's next command, which moves the stream too.
_READ_TRIES = 3
# The engine's tabs, each with its DevTools target and whether it is active.
_TAB_LIST = ("--json", "tab", "list")
# How long a tab has to say whether Chrome shows it. One whose renderer is gone,
# or whose script a dialog holds, never says, and is read as not shown.
_LOOK_S = 1.0
_LOOKS_AT_ONCE = 8
# Whether Chrome shows the page, and whether the window it shows it in has focus:
# with more than one window, each shows a tab.
_SHOWN = "[document.visibilityState === 'visible', document.hasFocus()]"


def start() -> None:
    """Follow the browser's tabs for as long as this process runs."""
    changed = threading.Event()
    threading.Thread(target=_watch, args=(changed,), daemon=True).start()
    threading.Thread(target=_follow, args=(changed,), daemon=True).start()


def changes_tabs(event: dict[str, object], pages: set[str]) -> bool:
    """Whether Chrome's *event* opens or closes a tab, keeping *pages*, the
    ids of the tabs open, up to date."""
    params = event.get("params")
    if not isinstance(params, dict):
        return False
    if event.get("method") == "Target.targetCreated":
        opened = page_id(params.get("targetInfo"))
        if opened is not None:
            pages.add(opened)
            return True
    elif event.get("method") == "Target.targetDestroyed":
        closed = params.get("targetId")
        if isinstance(closed, str) and closed in pages:
            pages.discard(closed)
            return True
    return False


def devtools_address(seen: care.Look) -> str | None:
    """Where the open browser's DevTools listens, or None while none is up."""
    return seen.browser.devtools(seen) if seen.live() else None


def _watch(changed: threading.Event) -> None:
    while True:
        try:
            address = devtools_address(care.look())
            if address is None:
                time.sleep(_LOOK_AGAIN_S)
                continue
            with DevTools(address, _CONNECT_S) as devtools:
                devtools.call("Target.setDiscoverTargets", {"discover": True})
                found = devtools.call("Target.getTargets").get("targetInfos")
                ids = (page_id(info) for info in (found if isinstance(found, list) else []))
                pages = {page for page in ids if page is not None}
                # A tab may have opened before this watched.
                changed.set()
                while True:
                    if changes_tabs(devtools.event(), pages):
                        changed.set()
        except (OSError, DevToolsError, ValueError):
            time.sleep(_LOOK_AGAIN_S)


def _follow(changed: threading.Event) -> None:
    while True:
        changed.wait()
        changed.clear()
        # Read once the tabs have been still for _SETTLE_S: a change inside the
        # window starts it again, up to _SETTLE_MAX_S, and one during the read
        # is kept for the next.
        settle_by = time.monotonic() + _SETTLE_MAX_S
        while time.monotonic() < settle_by and changed.wait(_SETTLE_S):
            changed.clear()
        failed = 0
        while (read := _read_tabs()) is not True:
            failed += read is None
            if failed == _READ_TRIES:
                break
            time.sleep(_LOOK_AGAIN_S)


def _read_tabs() -> bool | None:
    """Run a command that reads the tab list, which moves the stream to the
    active tab; False while a command runs, whose end may come before the
    engine sees the tab, so this goes again after it, and while the gate
    cannot be entered; None when the read itself fails."""
    try:
        with care.admitted() as seen:
            if seen.busy():
                return False
            if not seen.live():
                return True
            record = seen.pin_engine(launch.current())
            if record is None or record.closing:
                return True
            try:
                return align(record, seen.host, devtools_address(seen), _STEP_S)
            except (OSError, subprocess.SubprocessError):
                return None
    except OSError:
        return False


def align(record: launch.Launch, h: Host, address: str | None, timeout: float) -> bool | None:
    """Read the engine's tabs, which moves its stream to its active one, and make
    the tab Chrome shows its active one if it is not; None when the engine
    failed. Each engine command has *timeout*, and raises as ``Launch.run`` does.
    """
    printed = record.run(h, *_TAB_LIST, timeout=timeout)
    if printed is None:
        return None
    if not shows_tabs_apart(record) or address is None:
        return True
    tabs = engine_tabs(printed)
    if not tabs:
        return True
    active = next((target for target, (_, is_active) in tabs.items() if is_active), None)
    shown = shown_tab(address, list(tabs), active)
    if shown is None or shown == active:
        return True
    return record.run(h, "tab", tabs[shown][0], timeout=timeout) is not None or None


def shows_tabs_apart(record: launch.Launch) -> bool:
    """Whether *record*'s browser paints only the tabs Chrome shows: one drawn on
    a screen (``display``, ``window``), but not the desktop app's (``attach``),
    which shows the tab it picks."""
    return bool(record.display or record.window) and not record.attach


def engine_tabs(printed: str) -> dict[str, tuple[str, bool]] | None:
    """The engine's pages in its ``--json tab list`` *printed*, each target's tab
    id and whether it is the active one; None when it reads as no such list."""
    try:
        listed = json.loads(printed)["data"]["tabs"]
        return {
            tab["targetId"]: (tab["tabId"], tab.get("active") is True)
            for tab in listed
            if tab.get("type", "page") == "page" and isinstance(tab["targetId"], str) and isinstance(tab["tabId"], str)
        }
    except (TypeError, ValueError, KeyError, AttributeError):
        return None


def shown_tab(address: str, targets: list[str], active: str | None) -> str | None:
    """Which of *targets* Chrome shows: the shown tab of the window with focus,
    or the one tab shown when no window has it; the *active* one wherever it is
    one of those, and None when no one tab is. A page can say it is shown, so a
    second claim leaves the engine where it is."""
    with ThreadPoolExecutor(max_workers=min(len(targets), _LOOKS_AT_ONCE) or 1) as pool:
        looks = dict(zip(targets, pool.map(lambda target: look(address, target), targets)))
    focused = [target for target, seen in looks.items() if seen == (True, True)]
    candidates = focused or [target for target, seen in looks.items() if seen is not None and seen[0]]
    if active in candidates:
        return active
    return candidates[0] if len(candidates) == 1 else None


def look(address: str, target: str) -> tuple[bool, bool] | None:
    """Whether Chrome shows *target*'s page and has focus on its window, asked
    of the page over the browser's DevTools at *address*; None when it does not
    answer in time."""
    if not target.isalnum():
        return None
    page = urlsplit(address)._replace(path=f"/devtools/page/{target}").geturl()
    try:
        with DevTools(page, _LOOK_S) as devtools:
            answer = devtools.call("Runtime.evaluate", {"expression": _SHOWN, "returnByValue": True})
    except (OSError, DevToolsError, ValueError):
        return None
    result = answer.get("result")
    value = result.get("value") if isinstance(result, dict) else None
    if not (isinstance(value, list) and len(value) == 2 and all(isinstance(part, bool) for part in value)):
        return None
    return value[0], value[1]
