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
The desktop app's tabs all paint, but the app draws only the one it shows, so
there the engine follows the app's front tab, which its gate names.
"""

from __future__ import annotations

import json
import subprocess
import threading
import time
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from urllib.parse import urlsplit

from . import care, desktop_host, hold, launch
from .devtools import DevTools, DevToolsError, in_page, page_id, page_session
from .host import Host
from .protocol import PageAction, locked, state_file, valid_tab, write_state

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
    threading.Thread(target=_switches, args=(changed,), daemon=True).start()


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


def note_switch() -> None:
    """Have the tabs read once the agent's command that switches them ends.
    Chrome tells no one of a tab coming to the front, so the tab the agent
    went back to would count as shown only at the next to open or close, and
    making room could close the one it is working in."""
    try:
        write_state(_SWITCHED_FILE, "")
    except OSError:
        pass


def _switches(changed: threading.Event) -> None:
    while True:
        time.sleep(_LOOK_AGAIN_S)
        try:
            state_file(_SWITCHED_FILE).unlink()
        except OSError:
            continue
        # Read once the command is done, as a read waits out a busy computer.
        changed.set()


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


# -- room for new tabs ---------------------------------------------------------
#
# When each tab was last shown is kept in a file, since a person's switch from
# the panel runs in a command of its own (``machine``), and Chrome says nothing
# of a tab coming to the front. The agent's own ``tab`` commands mark one of
# their own (``note_switch``), which has the tabs read once they end.

_SHOWN_FILE = "tabs-shown"
_SWITCHED_FILE = "tabs-switched"
_SHOWN_LOCK = "tabs-shown.lock"
# How many tabs this bridge closed to make room, which the live view tells its
# viewers (``video``), so a tab never leaves unsaid.
_closed_for_room = 0


def closed_for_room() -> int:
    return _closed_for_room


def note_shown(target: str) -> None:
    """Note that the person was shown *target* just now."""
    _note_shown(target, None)


def _note_shown(target: str | None, open_pages: Iterable[str] | None) -> dict[str, float]:
    """Note *target* shown now, and with *open_pages* forget the tabs gone and
    count those new as shown when first seen; when each tab was last shown."""
    # Kept apart from what the person or the bridge did: a state directory
    # that cannot be written leaves the order to close in only as it was.
    times: dict[str, float] = {}
    try:
        with locked(_SHOWN_LOCK):
            try:
                stored = json.loads(state_file(_SHOWN_FILE).read_text())
            except (OSError, ValueError):
                stored = {}
            now = time.time()
            times = {t: float(at) for t, at in stored.items() if isinstance(at, (int, float))} if isinstance(stored, dict) else {}
            if open_pages is not None:
                times = {t: times.get(t, now) for t in open_pages}
            if target is not None:
                times[target] = now
            write_state(_SHOWN_FILE, json.dumps(times))
    except OSError:
        pass
    return times


def make_room(address: str, here: str | None) -> int:
    """Close the tabs past ``MAX_TABS`` shown least lately, *here* being the
    tab shown; how many closed. Runs as tabs open or close, between the agent's
    commands, so none loses its tab mid-command."""
    global _closed_for_room
    open_pages = pages(address)
    if not open_pages:
        return 0
    last_shown = _note_shown(here, open_pages)
    closed = sum(close(address, target) for target in to_close(open_pages, here, last_shown, MAX_TABS))
    _closed_for_room += closed
    return closed


def to_close(
    open_pages: dict[str, dict[str, object]], here: str | None, last_shown: dict[str, float], most: int
) -> list[str]:
    """Which of *open_pages* to close to leave *most*: those shown least lately
    by *last_shown*, never *here*, the tab shown, nor its opener, which Back
    returns to. None while the tab shown is unknown, as any could be it."""
    if here is None or len(open_pages) <= most:
        return []
    kept = {here, open_pages.get(here, {}).get("openerId")}
    others = sorted((target for target in open_pages if target not in kept), key=lambda t: last_shown.get(t, 0.0))
    return others[: len(open_pages) - most]


def _read_tabs() -> bool | None:
    """Run a command that reads the tab list, which moves the stream to the
    active tab; False while a command runs, whose end may come before the
    engine sees the tab, so this goes again after it, and while the gate
    cannot be entered; None when the read itself fails."""
    try:
        # Under the navigation lock too, as ``fit`` is: a person's switch or
        # close landing between the read and making room would leave the
        # engine on a tab Chrome no longer shows, or close a tab they just
        # showed. One still running is waited out after, as a command is.
        with care.admitted() as seen, hold.navigating(wait=False) as free:
            if seen.busy() or not free:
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
            if aligned is None:
                return None
            closed = make_room(address, aligned.shown) if address is not None else 0
            # The desktop app's own view watches no stream, which says it.
            if closed and record.attach:
                desktop_host.note_closed_for_room(record.attach, closed)
            return True
    except OSError:
        return False


@dataclass(frozen=True)
class Aligned:
    #: The tab the person sees, when that can be told.
    shown: str | None


def align(
    record: launch.Launch, h: Host, address: str | None, timeout: float, wanted: str | None = None
) -> Aligned | None:
    """Read the engine's tabs, which moves its stream to its active one, and,
    where Chrome paints only the tabs it shows, make the one it shows the
    engine's active one; None when the engine failed. A tab the person just
    asked to see, *wanted*, is the one shown wherever it is still open: on a
    browser that paints every tab, the engine's active one is what they see,
    so only the engine can show it. Each engine command has *timeout*, and
    raises as ``Launch.run`` does."""
    printed = record.run(h, *_TAB_LIST, timeout=timeout)
    if printed is None:
        return None
    tabs = engine_tabs(printed) or {}
    active = next((target for target, (_, is_active) in tabs.items() if is_active), None)
    if wanted in tabs:
        shown: str | None = wanted
    elif address is None or not tabs:
        return Aligned(active)
    else:
        shown = shown_by(record, address, list(tabs), active)
        if not shows_tabs_apart(record):
            return Aligned(shown)
    if shown is not None and shown != active:
        if record.run(h, "tab", tabs[shown][0], timeout=timeout) is None:
            return None
    return Aligned(shown)


def shows_tabs_apart(record: launch.Launch) -> bool:
    """Whether the person sees *record*'s browser's own front tab rather than
    the engine's: one drawn on a screen (``display``, ``window``), which
    paints only the tabs Chrome shows, or the desktop app's (``attach``),
    which draws only the tab it shows."""
    return bool(record.display or record.window or record.attach)


def shown_by(record: launch.Launch, address: str, targets: list[str], active: str | None) -> str | None:
    """Which of *targets* the person sees (``shown_tab``); in the desktop app,
    the tab it shows, which its gate names."""
    if record.attach:
        front = desktop_host.front_tab(address)
        return front if front in targets else None
    return shown_tab(address, targets, active)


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
    if not valid_tab(target):
        return None
    try:
        answer = in_page(address, target, "Runtime.evaluate", _LOOK_S, {"expression": _SHOWN, "returnByValue": True})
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


def show_tab(address: str, target: str) -> bool:
    """Show *target*, one of the browser's tabs, for the person."""
    open_pages = pages(address)
    return open_pages is not None and target in open_pages and show(address, target)


def close_tab(address: str, target: str) -> bool:
    """Close *target*, one of the browser's tabs, for the person; never the
    last, whose close would end the browser, which is the menu's Close."""
    open_pages = pages(address)
    return open_pages is not None and target in open_pages and len(open_pages) > 1 and close(address, target)


def new_tab(address: str) -> str | None:
    """Open a blank tab for the person, which Chrome and the desktop app's gate
    both put in front; its target, or None when the browser does not answer."""
    try:
        with DevTools(address, _TAB_S) as browser:
            target = browser.call("Target.createTarget", {"url": "about:blank"}).get("targetId")
    except (OSError, DevToolsError, ValueError):
        return None
    return target if isinstance(target, str) else None


# What Chrome answers a navigation to an address it downloads rather than shows
# (or one answered with no content): the page stays, and the download goes on.
_DOWNLOADED = "net::ERR_ABORTED"


def go(address: str, target: str, action: PageAction, url: str, timeout: float) -> bool:
    """Take *target*, the tab the person sees, to *url*, back, forward or to
    itself again, answering once Chrome commits to the page rather than once
    it has loaded, which the engine's own command waits for: the page draws as
    it loads, and a slow one would show the toolbar loading all along. False
    where Chrome says it could not go; no page that way is a press that does
    nothing, as a browser's Back is, and an address Chrome downloads, which it
    reports as an abort, went where it leads. Raises as ``DevTools`` does, a
    timeout included."""
    with page_session(address, target, timeout) as call:
        if action == "open":
            return call("Page.navigate", {"url": url}).get("errorText") in (None, "", _DOWNLOADED)
        if action == "reload":
            call("Page.reload")
            return True
        history = call("Page.getNavigationHistory")
        try:
            index = int(history["currentIndex"]) + (1 if action == "forward" else -1)
            entries = history["entries"]
            entry = entries[index]["id"] if 0 <= index < len(entries) else None
        except (KeyError, TypeError, ValueError, IndexError) as e:
            raise DevToolsError("no history on the page") from e
        if entry is None:
            return True
        call("Page.navigateToHistoryEntry", {"entryId": entry})
        return True


@dataclass(frozen=True)
class WayBack:
    #: The tab shown, which Back closes, and the one that opened it, shown instead.
    here: str
    opener: str


def way_back(record: launch.Launch, address: str, shown: str | None) -> WayBack | None:
    """Where Back on the tab shown in *record*'s browser goes instead of back
    in it, or None (``opener_to_return_to``). *shown* is that tab where
    ``align`` told it; otherwise it is read from the browser, since the engine
    may not list a tab a page has just opened."""
    open_pages = pages(address)
    if not open_pages:
        return None
    here = shown if shown in open_pages else shown_by(record, address, list(open_pages), None)
    opener = opener_to_return_to(address, here, open_pages) if here else None
    return WayBack(here, opener) if here and opener else None


def _browser_call(address: str, method: str, target: str) -> bool:
    try:
        with DevTools(address, _TAB_S) as browser:
            browser.call(method, {"targetId": target})
    except (OSError, DevToolsError, ValueError):
        return False
    return True


def opener_to_return_to(address: str, target: str, open_pages: dict[str, dict[str, object]]) -> str | None:
    """The tab Back on *target* shows instead of going back in it, or None: the
    tab that opened it, still open, while every page *target* showed before
    this one is on that opener's site and this one is not, or is its first.
    A search result opened in a tab arrives
    through its engine's redirect page, which a step back only sends on to the
    same page again, so Back seemed to do nothing; it closes the tab and shows
    the results it came from, as Chrome on a phone does."""
    opener = open_pages.get(target, {}).get("openerId")
    if not isinstance(opener, str) or opener not in open_pages or not valid_tab(target):
        return None
    try:
        history = in_page(address, target, "Page.getNavigationHistory", _TAB_S)
        index, entries = int(history["currentIndex"]), history["entries"]
        before = [str(entry["url"]) for entry in entries[:index]]
        here = str(entries[index]["url"])
    except (OSError, DevToolsError, ValueError, KeyError, TypeError, IndexError):
        return None
    return opener if came_from(before, here, str(open_pages[opener].get("url") or "")) else None


def came_from(before: list[str], here: str, opener_url: str) -> bool:
    """Whether a tab showing *here* reached it only through the opening's own
    pages *before* it: on the site of the page that opened it, or blank, with
    *here* its first page or the first off that site. A tab that went on
    within that site goes back there as usual."""
    site = _site(opener_url)
    opening = all(url == "about:blank" or _site(url) == site for url in before)
    return bool(site) and opening and (not before or _site(here) != site)


def _site(url: str) -> str:
    host = urlsplit(url).hostname or ""
    return host.removeprefix("www.")
