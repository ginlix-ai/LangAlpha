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
# The most tabs left open. Each holds a renderer's memory and runs its page,
# while the panel shows one at a time, so tabs a person or the agent never
# closes would pile up out of sight until the computer slows.
MAX_TABS = 8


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


# When each open tab was last seen shown, or opened, read at each change.
_last_seen: dict[str, float] = {}
# How many tabs ``_keep_few`` has closed while this bridge ran, which the live
# view tells its viewers (``video``), so a tab never leaves unsaid.
closed_for_room = 0


def _keep_few(address: str | None) -> None:
    """Close the tabs past ``MAX_TABS`` that were shown least lately. Runs as
    tabs open or close, between the agent's commands, so none loses its tab
    mid-command. A tab the person moved to meanwhile is read stale, so the tab
    shown and the one that opened it are kept whatever their time."""
    global closed_for_room
    open_pages = pages(address) if address is not None else None
    if not open_pages:
        return
    now = time.monotonic()
    for gone in set(_last_seen) - set(open_pages):
        del _last_seen[gone]
    for target in open_pages:
        _last_seen.setdefault(target, now)
    here = shown(address, open_pages)
    if here is not None:
        _last_seen[here] = now
    extra = to_close(open_pages, here, _last_seen, MAX_TABS)
    # Counted first: each close reaches the live view as the tab going.
    closed_for_room += len(extra)
    for target in extra:
        close(address, target)


def to_close(
    open_pages: dict[str, dict[str, object]], here: str | None, last_seen: dict[str, float], most: int
) -> list[str]:
    """Which of *open_pages* to close to leave *most*: those shown least lately
    by *last_seen*, never *here*, the tab shown, nor its opener, which Back
    returns to. None while the tab shown is unknown, as any could be it."""
    if here is None or len(open_pages) <= most:
        return []
    kept = {here, open_pages.get(here, {}).get("openerId")}
    others = sorted((target for target in open_pages if target not in kept), key=lambda t: last_seen.get(t, 0.0))
    return others[: len(open_pages) - most]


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
            address = devtools_address(seen)
            try:
                aligned = align(record, seen.host, address, _STEP_S)
            except (OSError, subprocess.SubprocessError):
                return None
            if aligned:
                _keep_few(address)
            return aligned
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


# -- the person's tabs ---------------------------------------------------------
#
# The panel shows one tab at a time, so a person reaches the others, and closes
# them, from its tab list, and Back takes them out of a tab a link opened. Each
# acts on Chrome over DevTools, and the caller then moves the engine to the tab
# Chrome shows (``align``), as it does for any tab that opens or closes.

# How long Chrome has to answer one of these.
_TAB_S = 3.0


def pages(address: str) -> dict[str, dict[str, object]] | None:
    """The browser's page tabs by target, each its DevTools target info; None
    when Chrome does not answer."""
    try:
        with DevTools(address, _TAB_S) as browser:
            infos = browser.call("Target.getTargets").get("targetInfos")
    except (OSError, DevToolsError, ValueError):
        return None
    if not isinstance(infos, list):
        return None
    return {target: info for info in infos if (target := page_id(info)) is not None}


def show(address: str, target: str) -> bool:
    """Have Chrome show *target*, bringing its window to the front."""
    return _browser_call(address, "Target.activateTarget", target)


def close(address: str, target: str) -> bool:
    return _browser_call(address, "Target.closeTarget", target)


def _browser_call(address: str, method: str, target: str) -> bool:
    try:
        with DevTools(address, _TAB_S) as browser:
            browser.call(method, {"targetId": target})
    except (OSError, DevToolsError, ValueError):
        return False
    return True


def shown(address: str, open_pages: dict[str, dict[str, object]]) -> str | None:
    """The tab Chrome shows, among *open_pages*."""
    return shown_tab(address, list(open_pages), None)


def opener_to_return_to(address: str, target: str, open_pages: dict[str, dict[str, object]]) -> str | None:
    """The tab Back on *target* shows instead of going back in it, or None: the
    tab that opened it, still open, while every page *target* showed before
    this one is on that opener's site. A search result opened in a tab arrives
    through its engine's redirect page, which a step back only sends on to the
    same page again, so Back seemed to do nothing; it closes the tab and shows
    the results it came from, as Chrome on a phone does."""
    opener = open_pages.get(target, {}).get("openerId")
    if not isinstance(opener, str) or opener not in open_pages or not target.isalnum():
        return None
    page = urlsplit(address)._replace(path=f"/devtools/page/{target}").geturl()
    try:
        with DevTools(page, _TAB_S) as devtools:
            history = devtools.call("Page.getNavigationHistory")
        index, entries = history["currentIndex"], history["entries"]
        before = [str(entry["url"]) for entry in entries[: int(index)]]
    except (OSError, DevToolsError, ValueError, KeyError, TypeError):
        return None
    return opener if came_from(before, str(open_pages[opener].get("url") or "")) else None


def came_from(before: list[str], opener_url: str) -> bool:
    """Whether the pages a tab showed *before* the one it shows are all the
    opening's own: on the site of the page that opened it, or blank."""
    site = _site(opener_url)
    return bool(site) and all(url == "about:blank" or _site(url) == site for url in before)


def _site(url: str) -> str:
    host = urlsplit(url).hostname or ""
    return host.removeprefix("www.")
