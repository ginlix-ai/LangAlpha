"""Keeps the live view on the tab the browser shows.

When a page opens a tab (a link that opens one, a sign-in window) or one
closes, the engine makes another tab its active one but moves its stream there
only at its next command. With no command coming, a person watching would see
the old tab, and their input would land on it. So while the bridge runs, this
watches the browser's tabs over DevTools and, when one opens or closes, runs a
command that only reads the tab list, which moves the stream. It waits out a
command that is running, since the engine may not have seen the tab by the time
that command ends, and never runs on a browser that is not up, which the
command would start.
"""

from __future__ import annotations

import subprocess
import threading
import time
from pathlib import Path

from . import care, launch
from .devtools import DevTools, DevToolsError

# Chrome writes the port and path of its DevTools here, in its profile, once it listens.
_ACTIVE_PORT = "DevToolsActivePort"
_CONNECT_S = 3.0
# How long to wait before looking again for a browser, or for a command to end.
_LOOK_AGAIN_S = 1.0
# A window opening and loading its page changes the tabs in a burst, which
# moves the stream once.
_SETTLE_S = 0.3
_STEP_S = 10.0
# A read that fails is tried this many times in all: each try holds the
# agent's next command for up to _STEP_S, so an engine that keeps failing is
# left to the agent's next command, which moves the stream too.
_READ_TRIES = 3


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
        opened = _page_id(params.get("targetInfo"))
        if opened is not None:
            pages.add(opened)
            return True
    elif event.get("method") == "Target.targetDestroyed":
        closed = params.get("targetId")
        if isinstance(closed, str) and closed in pages:
            pages.discard(closed)
            return True
    return False


def _page_id(info: object) -> str | None:
    """The id of the tab Chrome's target *info* describes, or None for a
    target that is no tab (a worker, a frame, a page Chrome renders ahead of
    a link no one has followed yet)."""
    if not isinstance(info, dict) or info.get("type") != "page" or info.get("subtype") == "prerender":
        return None
    target = info.get("targetId")
    return target if isinstance(target, str) else None


def devtools_address(seen: care.Look) -> str | None:
    """Where the open browser's DevTools listens, or None while none is up."""
    if not seen.live():
        return None
    for browser in seen.browsers():
        profile = care.profile_of(browser)
        if profile is None:
            continue
        try:
            port, path = (Path(profile) / _ACTIVE_PORT).read_text().split()[:2]
        except (OSError, ValueError):
            continue
        if port.isdigit() and path.startswith("/devtools/browser/"):
            return f"ws://127.0.0.1:{port}{path}"
    return None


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
                ids = (_page_id(info) for info in (found if isinstance(found, list) else []))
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
        # window starts it again, and one during the read is kept for the next.
        while changed.wait(_SETTLE_S):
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
                read = record.run(seen.host, "tab", "list", timeout=_STEP_S)
            except (OSError, subprocess.SubprocessError):
                return None
            return None if read is None else True
    except OSError:
        return False
