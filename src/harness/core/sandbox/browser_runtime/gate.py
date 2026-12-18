"""What runs ahead of every browser command: it starts the proxy the browser's
requests go through and the bridge if they are not up, tends the browser's
processes, settles the launch the browser runs with, and refuses a command while
the person holds the page or memory is short."""

from __future__ import annotations

import dataclasses
import json
import os
import subprocess
import sys
import time
from collections.abc import Callable
from urllib.parse import urlsplit

from . import care, daemon, desktop_host, engine, hold, launch, proxy, quality, relay, screen, signin, window
from .care import Look
from .host import Host
from .launch import Launch
from .protocol import (
    DESKTOP_APP_MESSAGE,
    FOR_PERSON_ENV,
    MEMORY_MESSAGE,
    RETINA_BY_DEFAULT,
    STREAM_QUALITIES,
    PERSON_CLOSED_MESSAGE,
    REOPEN_MESSAGE,
    SIGNINS_RESTARTED_MESSAGE,
    TABS_CLOSED_MESSAGE,
    TABS_CLOSING_MESSAGE,
    USER_AGENT_MESSAGE,
    fit_max,
    page_address,
    state_file,
    write_state,
)

#: How long the page goes unused, by the agent's commands and the person alike,
#: before the next command moves a browser started on an outdated launch
#: (``_outdated``) onto the one a browser starting now gets. A pause stands in
#: for the end of a turn, which the machine does not see: long enough that a
#: turn waiting on a subagent or a long command keeps its browser, well short
#: of its idle close.
MOVE_AFTER_S = 300.0
#: What the engine is given to close its browser, or to open the page again.
_ENGINE_STEP_S = 20.0
#: When a person last closed the browser from the Browser tab.
_PERSON_CLOSED = "person-closed"
#: How many closes people have asked for, counted under the admission.
_PERSON_CLOSES = "person-closes"


class Refused(Exception):
    """The gate's own refusal, the one failure here that stops a command."""


def check(
    use: str, user_agent: str = "", *, opens_page: bool = False, sizes_page: bool = False
) -> tuple[Launch, Callable[[], None]]:
    """The launch a command must run with, and what lets the next command in.
    *opens_page* is a command that goes to an address before anything else,
    which a browser moved to a new engine opens instead of the page it showed.
    *sizes_page* sets the page's size itself, which no viewer's panel then
    changes until the browser closes (``fit``).

    One command is admitted at a time, so two arriving together cannot each
    wait on the other to end a browser whose Chrome died, and both run on its
    stale stream. The admission holds until the command becomes the engine's
    (``care.Admission``), or until one the wrapper runs beside the engine lets
    it go once the engine's command has started.
    """
    admission = care.admit()
    try:
        # A person's start waits here for the admission, where a close finds no
        # browser yet and says it closed, so the start is what has to give way.
        asked = os.environ.get(FOR_PERSON_ENV)
        if asked and asked != str(person_closes()):
            raise Refused("browser: closed by the person since this start was asked for")
        # Read before this command is noted, which starts the pause again.
        quiet_s = care.quiet_for()
        care.note_use()
        seen = admission.look()
        record = _pin_running_engine(seen, launch.current())
        seen, moved = _move_browser(seen, record, use, quiet_s)
        # The browser the move closed starts on the new launch with this
        # command, on its user agent unless the command asks for another.
        settled = _settle(seen, use, user_agent or moved.user_agent, sizes_page)
        # Before the command's own output, so the agent reads it first.
        if not os.environ.get(FOR_PERSON_ENV) and _person_closed():
            print(PERSON_CLOSED_MESSAGE, file=sys.stderr)
        if moved.closed:
            # Before the command's own output, so the agent reads it first.
            print(TABS_CLOSED_MESSAGE.format(", ".join(moved.closed)), file=sys.stderr)
        if moved.address and not opens_page:
            _open_again(settled, seen.host, moved.address)
        return settled, admission.release
    except BaseException:
        admission.release()
        raise


def note_person_closed() -> None:
    """A person closed the browser from the Browser tab, which the agent's next
    command is told: what it had open is gone. Never waking the agent for it."""
    write_state(_PERSON_CLOSED, str(time.time()))


def person_closes() -> int:
    """How many closes people have asked for; a person's start carries the
    count it saw (``FOR_PERSON_ENV``), and one asked for since cancels it."""
    try:
        return int(state_file(_PERSON_CLOSES).read_text())
    except (OSError, ValueError):
        return 0


def note_close_asked() -> None:
    """Count a close a person asked for, under the admission, whether or not a
    browser was up: one still starting for them is not yet."""
    write_state(_PERSON_CLOSES, str(person_closes() + 1))


def _person_closed() -> bool:
    """Whether a person closed the browser since the agent's last command,
    within the time the browser would have closed by itself anyway, unused:
    after that the agent had lost what it had open either way. Told once."""
    path = state_file(_PERSON_CLOSED)
    try:
        at = float(path.read_text())
    except (OSError, ValueError):
        return False
    path.unlink(missing_ok=True)
    return time.time() - at < launch.IDLE_CLOSE_S


def _ensure_bridge(seen: Look, streaming: bool) -> bool:
    """Whether the bridge can own a new screen. A legacy bridge keeps its
    browser, its clients and any pressed buttons until that browser ends.
    Only the gate may retire it, under admission, never a delayed child."""
    if sys.platform.startswith("linux") and seen.legacy_bridges():
        if streaming or not seen.engine_gone() or seen.browsers():
            return False
        try:
            # No browser or command left on these displays. Reap them
            # before retiring their owner, even if the new bridge fails.
            screen.end()
            seen.retire_legacy_bridge()
            relay.start_after_legacy()
        except OSError:
            return False
    else:
        try:
            relay.ensure()
        except OSError:
            return False
    return True


def _settle(seen: Look, use: str, user_agent: str, sizes_page: bool = False) -> Launch:
    """``look`` only reads the page, ``act`` changes it, ``grow`` opens another tab
    or runs script that can, ``close`` ends the browser, ``closes`` acts on it and
    then ends it, and ``reopen`` ends it and opens another. An open browser keeps
    the launch it started with; for one this command starts, a user agent asked
    for now or earlier holds until a ``close``, and the quality, whether
    sign-ins are kept and whether it shows a window are the ones chosen now.
    """
    stream = seen.host.stream_port
    # Whether the stream listens, before tending and after: the daemon behind
    # it may be up with no Chrome, which only tending finds and ends.
    streaming = daemon.listening(stream)
    # A start that cannot spawn costs the browser its network or the view its
    # stream, never the checks below: the hold and memory still decide.
    try:
        proxy.ensure()
    except OSError:
        pass
    can_start_screen = _ensure_bridge(seen, streaming)
    seen = seen.tend(streaming)
    # Tending ends a daemon whose Chrome died, and its stream with it, so this
    # command may be the one that opens a browser. Probed again either way: one
    # a command already running is starting may have begun listening meanwhile.
    up = daemon.listening(stream)
    pending = launch.current()
    if not up and pending is not None and not pending.closing and not seen.engine_gone():
        # The engine's command the reading showed may have ended since without
        # opening a browser, which this command would otherwise join below,
        # skipping the memory check and reusing its launch. Read after the
        # probe, so one that opened a browser meanwhile still shows, and is joined.
        seen = seen.reread()
    if not up and seen.engine_gone():
        # No browser and no engine that may be starting one: the last browser
        # closed, on its idle timeout or with the computer, and nothing set for
        # it carries over to the next. The bridge says nothing of that, since it
        # outlives the browser by its grace and dies under a live one.
        care.forget_browser()
    record = launch.current()
    # A browser the engine is still starting for a command admitted before this
    # one is not up yet, but this command joins it rather than starting another:
    # the launch on record is the one it starts with, which the engine would
    # restart it to change. One being closed is not joined.
    joins = not up and record is not None and not record.closing and not seen.engine_gone()
    # A reopen's browser starts after its own close, on a launch of its own.
    starts = (not up and not joins) or use == "reopen"
    if (
        not starts
        and use != "close"
        and record is not None
        and record.attach
        and (
            not desktop_host.deliver(record.attach)
            or record.kept != signin.kept()
            or (up and not seen.busy() and desktop_host.tab_count(record.attach) == 0)
        )
    ):
        # The app has not taken the choices saved since, so its tabs may keep
        # sign-ins the person turned off or erased; or it took a switch of
        # sign-ins since this launch started, which closed its tabs and left
        # the launch naming a profile it has left (``machine.choose``), even
        # under a command still running on the open browser; or an erase
        # closed them, unless a command running is opening the first tab of
        # one starting. The browser ends, as an
        # erase ends one on Chrome's kept profile (``machine.choose``), and this
        # command opens another, which attaches only to an app that takes them
        # (``desktop_host.attachable``). A plain close uses no tab. Not while
        # the person holds the page, as a tool update never closes one under
        # them (``_move_browser``): their hold would go with it and this command
        # run past it on the next browser. Under the hold's locks in a close's
        # order (``machine.close``): a take landing meanwhile would lose its
        # lease, and a person's navigation runs the engine outside the gate,
        # and would start a daemon on this launch past the one ended here.
        with hold.moving(), hold.navigating():
            if not hold.held():
                seen = seen.shut(record, timeout=_ENGINE_STEP_S)
                up, joins, starts = False, False, True
                record = launch.current()
                if not os.environ.get(FOR_PERSON_ENV):
                    # Before the command's own output, so the agent reads it first.
                    print(SIGNINS_RESTARTED_MESSAGE, file=sys.stderr)
    # A browser that closed as its last command meant took its user agent along.
    held_agent = record.user_agent if record and not (starts and record.closing) else ""
    if not starts and user_agent and user_agent != held_agent:
        raise Refused(USER_AGENT_MESSAGE)
    refused = hold.refusal(use)
    if refused:
        raise Refused(refused)
    # Any command but ``close`` opens a browser that is not up, reading or not.
    if (use == "grow" or (use != "close" and starts)) and care.memory_full():
        raise Refused(MEMORY_MESSAGE)
    # A close runs on the launch it found too, so one that never finishes leaves
    # the open browser what it runs with, and the next command no restart.
    opens = record is None or starts
    # Before the old tabs close: a browser that cannot open is refused here,
    # and a refused command leaves the browser as it was.
    app_gate = _app_gate(seen.host, use) if opens else ""
    if starts and record is not None and record.attach:
        # The app's tabs of the browser this one replaces, which a close still
        # running, or the engine's own reopen, would leave for it to attach to.
        # A browser started while the app still holds them would attach to them
        # too; a close opens none, and has nothing to wait for.
        if not desktop_host.close_tabs(record.attach) and use != "close":
            raise Refused(TABS_CLOSING_MESSAGE)
    found = _chosen(
        seen.host, app_gate, draws=use != "close", reuse_only=not can_start_screen
    ) if opens else record
    settled = dataclasses.replace(
        found,
        user_agent=user_agent if use == "reopen" else user_agent or held_agent,
        closing=use in ("close", "closes"),
        agent_sized=sizes_page or found.agent_sized,
    )
    if settled.on_kept_profile and not up and not joins:
        seen.ready_profile()
    if settled != record:
        launch.write(settled)
    return settled


def _pin_running_engine(seen: Look, record: Launch | None) -> Launch | None:
    """*record* pinned to its daemon's engine (``Look.pin_engine``), recorded so
    every later command and the viewer's own find it pinned."""
    pinned = seen.pin_engine(record)
    if pinned is not None and pinned != record:
        launch.write(pinned)
    return pinned


#: What a browser shows with no page in it, which a move loses nothing of.
_BLANK_PAGES = frozenset({"", "about:blank"})
#: Every tab of the open browser, each with its address and whether it shows.
_TABS = ("--json", "tab", "list")


@dataclasses.dataclass(frozen=True)
class _Moved:
    """What a browser closed to move it carries to the one opened next:
    the page it showed, opened again, and the other tabs it had, which the
    agent is told were closed."""

    user_agent: str = ""
    address: str = ""
    closed: tuple[str, ...] = ()


def _move_browser(seen: Look, record: Launch | None, use: str, quiet_s: float) -> tuple[Look, _Moved]:
    """Close a browser started on an outdated launch (``_outdated``), once its
    page has gone a while unused, so this command opens it on the launch a
    browser starting now gets, with its user agent and page. Not while the
    person holds the page or another command runs, nor for a command that
    closes or reopens it anyway, nor while memory is short: the browser this
    command opens would be refused, and the one closed for it lost with its
    page. Nor while the person has taken the page somewhere the agent has not
    read since: closing it forgets that, and the agent's next action would run
    on a page it has not seen. The browser then stays as it is, on an engine
    an update keeps.
    """
    if (
        record is None
        or record.closing
        or use in ("close", "closes", "reopen")
        or quiet_s < MOVE_AFTER_S
        or hold.held()
        or hold.unseen()
        or seen.busy()
        or not seen.browser_up()
        or care.memory_full()
    ):
        return seen, _Moved()
    # Starting a display can take seconds. Include that wait in the
    # interval we check for activity before closing the old browser.
    noted = care.used_at()
    if not _outdated(record, seen.host, reuse_only=bool(seen.legacy_bridges())):
        return seen, _Moved()
    tabs = _tabs(record, seen.host)
    address = _reopenable(tabs[0] if tabs else None)
    with hold.moving():
        if (
            address is None
            or hold.held()
            or hold.unseen()
            or care.used_at() != noted
            or care.memory_full()
        ):
            # A page it cannot name, or names at an address it could not open
            # again, it would lose, so the browser stays where it is for now;
            # as it does for a person who took or used the page while it was
            # read, and when memory has since filled, which would refuse the
            # browser opened for it.
            return seen, _Moved()
        seen = seen.shut(record, timeout=_ENGINE_STEP_S)
    closed = tuple(url for url in tabs[1] if url not in _BLANK_PAGES)
    return seen, _Moved(record.user_agent, address, closed)


def _outdated(record: Launch, h: Host, *, reuse_only: bool = False) -> bool:
    """Whether *record*'s browser runs on an engine a tool update has since
    replaced, or draws other than one starting now would: headless where Xvfb
    has since come to a person's own machine (``window.missing_xvfb``), or on
    a screen where it has gone."""
    # A retry deadline only permits another attempt. Keep a headless
    # session (and its tabs) until a display actually starts.
    now = _chosen(h, record.attach, draws=not record.screen, reuse_only=reuse_only)
    return (bool(record.engine) and record.engine != now.engine) or record.screen != now.screen


def _tabs(record: Launch, h: Host) -> tuple[str, list[str]] | None:
    """The address the open browser shows and those of its other tabs, or
    None when they cannot be read."""
    try:
        printed = record.run(h, *_TABS, timeout=_ENGINE_STEP_S)
        pages = [tab for tab in json.loads(printed)["data"]["tabs"] if tab.get("type", "page") == "page"]
        shown = next(tab["url"] for tab in pages if tab.get("active"))
        others = [tab["url"] for tab in pages if not tab.get("active")]
    except (OSError, subprocess.SubprocessError, TypeError, ValueError, KeyError, AttributeError, StopIteration):
        return None
    if not isinstance(shown, str) or not all(isinstance(url, str) for url in others):
        return None
    return shown, others


def _reopenable(shown: str | None) -> str | None:
    """The address a moved browser opens again for the page it *shown*, empty
    for a blank one, or None for one it could not: no address read, or one
    that is no web page (``data:``, ``blob:``, ``file:``), which
    ``page_address`` would otherwise read as a host name typed bare."""
    if shown is None:
        return None
    if shown in _BLANK_PAGES:
        return ""
    try:
        scheme = urlsplit(shown).scheme.lower()
    except ValueError:
        return None
    return page_address(shown) if scheme in ("http", "https") else None


def _open_again(settled: Launch, h: Host, address: str) -> None:
    """Open the page the moved browser showed, before the command that finds
    it there. One that does not open refuses the command, which would
    otherwise run on a page the agent never saw, and names the address so the
    agent can open it again; the browser is on the new engine by then, so the
    command repeated runs."""
    try:
        opened = settled.run(h, "open", address, timeout=_ENGINE_STEP_S)
    except (OSError, subprocess.SubprocessError):
        opened = None
    if opened is None:
        raise Refused(REOPEN_MESSAGE.format(address))


def _app_gate(h: Host, use: str) -> str:
    """The desktop app's gate a browser this command opens attaches to, the
    app woken if it must be, or empty for a Chrome. A command that only closes
    opens nothing to wake the app for. Where the app does not answer and there
    is no Chrome to fall back on, nothing opens."""
    app = h.desktop_app
    if app is None or use == "close":
        return ""
    gate = desktop_host.attachable(app)
    if gate is None and not os.access(h.chrome, os.X_OK):
        raise Refused(DESKTOP_APP_MESSAGE)
    return gate or ""


def _chosen(h: Host, gate: str = "", *, draws: bool = True, reuse_only: bool = False) -> Launch:
    """The launch the computer's choices give a browser starting now, on the
    engine's newest version, which it keeps until it closes: in the desktop
    app at *gate*, else Chrome. A command that *draws* nothing, a close with
    no browser to close, starts no screen for it."""
    chosen = quality.chosen()
    page_width, page_height = _page_max(h, STREAM_QUALITIES[chosen].scale)
    if gate:
        return Launch(
            "",
            chosen,
            kept=signin.kept(),
            engine=engine.pinned(h),
            page_width=page_width,
            page_height=page_height,
            attach=gate,
        )
    on_screen = window.on_own_screen() and (draws or not screen.unavailable())
    display = ""
    if on_screen and draws:
        page = page_width, page_height
        scale = STREAM_QUALITIES[chosen].scale
        if reuse_only:
            existing = screen.current()
            if existing and existing.fits(*screen.size_for(page, scale)):
                display = existing.display
        else:
            display = _own_screen(page, scale)
        on_screen = bool(display)
    return Launch(
        "",
        chosen,
        kept=signin.kept(),
        window=window.chosen(),
        screen=on_screen,
        engine=engine.pinned(h),
        page_width=page_width,
        page_height=page_height,
        display=display,
    )


def _own_screen(page: tuple[int, int], scale: int) -> str:
    """The runtime's screen for a browser starting now whose page may grow to
    *page* at *scale*, or empty to leave the screen to the engine, which only
    the JPEG stream can show."""
    try:
        if not relay.screen_ready():
            return ""
        return screen.ensure(*screen.size_for(page, scale)) or ""
    except OSError:
        return ""


def _page_max(h: Host, scale: int) -> tuple[int, int]:
    """The largest page a viewer's panel fits the browser to (``fit``). A cloud
    computer drawing retina on fewer than ``RETINA_BY_DEFAULT`` CPUs keeps the
    agent's own size: retina already takes all of such a computer's CPU while
    someone watches, which the agent's commands share."""
    if not h.own and scale > 1 and quality.cpus() < RETINA_BY_DEFAULT:
        return launch.VIEWPORT
    return fit_max(h.own)
