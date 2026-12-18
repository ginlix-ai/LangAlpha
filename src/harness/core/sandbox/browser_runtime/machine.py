"""What the server asks of the machine's browser: ``status`` and ``start`` print
a ``Status``, ``control`` takes, renews or hands back a viewer's hold,
``navigate`` takes the page somewhere for the viewer holding it, ``fit`` sizes
the page to a viewer's view, ``close`` closes the browser for a viewer, ``choices``
keeps the computer's choices for the browsers it starts (the live view's
quality, whether one shows as a window on a Mac's screen, whether sign-ins are
kept), ``install`` sets the browser up on a person's own machine, ``everyday``
lists its everyday browsers and brings one's sign-ins into the kept profile,
``serve`` runs the bridge and ``proxy`` the filter the browser's requests go
through. Each that answers does so with one line of JSON."""

from __future__ import annotations

import json
import math
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

from . import care, choices, daemon, desktop_host, everyday, fit, gate, hold, host, install, launch, proxy, relay, signin, tabs, video, window, xinput
from .devtools import DevToolsError
from .protocol import (
    FOR_PERSON_ENV,
    HOLD_ACTIONS,
    NAVIGATE_ARGUMENT,
    TOKEN_FILE,
    Choices,
    CloseRefusal,
    NavigateAction,
    NavigateRefusal,
    PageAction,
    Status,
    installing,
    page_address,
    release_commands,
    state_file,
    toolset_seen,
    valid_tab,
    write_state,
)

# A read: it starts the browser on its blank page and takes it nowhere, so one
# that lands after the agent's own first command leaves the agent's page alone.
_ENGINE_START_ARGS = ("tab", "list")
# The engine's own wait for a page to load, with room to answer: one for all of
# a navigation's commands, since a close waits for them (``hold.navigating``)
# inside the server's wait.
_NAVIGATE_WAIT_S = 30
# Of that, the most the engine has to move onto the tab the person sees.
_ALIGN_WAIT_S = 5
# And for the read that sends the stream's viewers a page's new address.
_VIEWERS_TOLD_S = 5
# How long a tab the person opened is looked for in the engine's list, and how
# often: each look runs the engine and may ask every tab which is shown.
_NEW_TAB_LISTED_S = 2.0
_NEW_TAB_POLL_S = 0.15
# What the engine is given to close its browser before what is left is ended.
_CLOSE_WAIT_S = 20.0
# How long a close waits for the agent's command still running to end, so it
# lands between the agent's commands, and how often it looks; past that it
# closes the browser under the command. Inside the server's wait with the above.
_CLOSE_COMMAND_WAIT_S = 10.0
_CLOSE_COMMAND_POLL_S = 0.25
# Letting go of what a person had down, all of it inside the server's wait for
# the hand-back.
_RELEASES_WAIT_S = 8.0
# The one button the video presses on the screen itself (``screen_video``).
_SCREEN_RELEASE = ["mouse", "up", "left"]
# What the bridge takes to come up after ``ensure`` starts it.
_BRIDGE_UP_S = 2.0
# A person's use of a page the desktop app shows natively never reaches the
# engine, whose idle clock a read resets instead: at most this often, well
# inside its idle close, and given this long to answer.
_KEEP_ENGINE_EVERY_S = 60.0
_KEEP_ENGINE_S = 5.0
_ENGINE_KEPT = "engine-kept"
_POLL_S = 0.05


def status(wait_s: float = 0.0) -> Status:
    """Whether the browser is up, and the token that opens its stream.

    A stream with no bridge in front of it is a browser opened some way that
    did not run ``ensure``, so asking starts the bridge rather than reporting a
    browser no one can watch.
    """
    deadline = time.monotonic() + wait_s
    running = _browser_up(deadline) and relay.ensure(
        max(deadline - time.monotonic(), _BRIDGE_UP_S)
    )
    token = None
    if running:
        try:
            token = state_file(TOKEN_FILE).read_text().strip() or None
        except OSError:
            token = None
    launched = launch.current() if token else None
    h = host.current()
    ready = h.ready()
    return Status(
        ready,
        token is not None,
        token,
        kept=bool(launched and launched.kept),
        host=launched.host if launched else "engine",
        video=token is not None and relay.serves_video(token) and video.available(launched),
        no_xvfb=window.missing_xvfb(h.own),
        port=h.bridge_port,
        installing=not ready and installing(),
        # Only where the server would ask next: a cloud computer with no
        # browser may be getting one from a toolset update. A person's own
        # machine sets its browser up itself and has no toolset to report.
        toolset=toolset_seen() if not (ready or h.own) else None,
    )


def start(wait_s: float) -> Status:
    """Bring the browser up if it is not, and say where it stands.

    Only then, and one the agent's own command is still starting is waited for
    rather than started twice. With memory short the wrapper would refuse the
    open, so it is not tried and the answer says why.
    """
    # Before anything is read: a close the person asks for from here on finds
    # no browser yet, and is what keeps this one from opening (``gate.check``).
    closes = gate.person_closes()
    seen = care.look()
    if seen.host.ready() and not seen.browser_up() and not seen.busy():
        if care.memory_full():
            return Status(installed=True, low_memory=True)
        # No browser is up, so a hold is a closed one's: a take that raced its
        # close would otherwise refuse this open until the lease ran out.
        hold.forget()
        hold.mark_seen()
        # A start that loses to the agent's own is harmless: both reach one daemon.
        daemon.detach("agent-browser", *_ENGINE_START_ARGS, env={FOR_PERSON_ENV: str(closes)})
    return status(wait_s)


def _browser_up(deadline: float) -> bool:
    """Whether the browser is live (``Look.live``), waiting until *deadline*."""
    while not care.look().live():
        if time.monotonic() >= deadline:
            return False
        time.sleep(_POLL_S)
    return True


class _Refused(Exception):
    def __init__(self, reason: NavigateRefusal) -> None:
        self.reason = reason


@contextmanager
def _holding(holder: str) -> Iterator[tuple[care.Look, launch.Launch]]:
    """The open browser and its launch, for *holder*, who holds its page, while
    no other navigation runs; raises ``_Refused`` when there is none for them.

    Only for a holder, since the agent's commands are refused for as long as one
    holds the page, and only on an open browser, run with the launch it already
    has, so nothing done under it starts one outside the wrapper's terms or
    restarts it. However it ends, the page may have changed after the person
    handed it back, which the take that began their hold has not told the agent.
    """
    if not hold.holds(holder):
        raise _Refused("not_held")
    if not care.look().live():
        raise _Refused("not_running")
    with hold.navigating():
        # Another viewer's navigation may have held the lock past this
        # viewer's hand-back, or past its lease.
        if not hold.holds(holder):
            raise _Refused("not_held")
        # Nor past the browser's own end, after which this would open another.
        seen = care.look()
        if not seen.live():
            raise _Refused("not_running")
        # Read under the lock, so a save that ended the browser meanwhile
        # (``choose``) leaves this no launch of the closed one's to run. On
        # its daemon's engine when it pins none, or the host's new one
        # would restart it under the person.
        launched = seen.pin_engine(launch.current())
        if launched is None:
            # A browser no command of the wrapper's opened, whose launch is
            # unknown, so any command could restart it.
            raise _Refused("failed")
        try:
            yield seen, launched
        finally:
            hold.moved()
            care.note_use()


def _align(launched: launch.Launch, seen: care.Look, wanted: str | None = None) -> tabs.Aligned | None:
    """Move the engine onto the tab Chrome shows, which the person sees, or
    onto *wanted*, the tab they asked to see (``tabs.align``); where it is
    now, or None when the engine failed, which leaves it where it was."""
    try:
        aligned = tabs.align(launched, seen.host, tabs.devtools_address(seen), _ALIGN_WAIT_S, wanted)
    except (OSError, subprocess.SubprocessError):
        return None
    if aligned is not None and aligned.shown is not None:
        tabs.note_shown(aligned.shown)
    return aligned


def _as_holder(holder: str, act: Callable[[care.Look, launch.Launch, str | None], bool]) -> dict[str, object]:
    """Run *act* on the open browser for *holder*, who holds its page
    (``_holding``), with its launch and where its DevTools listens, None until
    Chrome says; done as *act* says."""
    try:
        with _holding(holder) as (seen, launched):
            done = act(seen, launched, tabs.devtools_address(seen))
    except _Refused as refused:
        return _refused(refused.reason)
    except OSError:
        return _refused("failed")
    return {"done": True} if done else _refused("failed")


def navigate(holder: str, action: PageAction, address: str = "") -> dict[str, object]:
    """Take the page to *address*, back, forward or to itself again, for the
    person holding it. The proxy checks the address as it checks any of the
    browser's requests."""
    url = page_address(address) if action == "open" else ""
    if url is None:
        return _refused("bad_address")

    def act(seen: care.Look, launched: launch.Launch, devtools: str | None) -> bool:
        deadline = time.monotonic() + _NAVIGATE_WAIT_S
        # Onto the tab the person sees, should the engine be on one Chrome
        # does not show, which would take the navigation out of sight; and
        # for Back, the engine's tab, which is the one shown where Chrome
        # says every tab is. Which one that is, is where the navigation goes.
        aligned = _align(launched, seen) if devtools is not None else None
        here = aligned.shown if aligned else None
        if devtools is not None and action == "back" and (way := tabs.way_back(launched, devtools, here)) is not None:
            # The opener shown first, so Chrome picks no other tab to show;
            # a close that fails shows the tab Back found again, for the
            # person to press it again there.
            shown = tabs.show(devtools, way.opener)
            done = shown and tabs.close(devtools, way.here)
            if shown and not done:
                tabs.show(devtools, way.here)
            _align(launched, seen, way.opener if done else way.here)
            return done
        if devtools is not None and here is not None:
            went = _go(launched, seen, devtools, here, action, url, deadline)
            if went is not None:
                return went
        return _by_engine(launched, seen, action, url, deadline)

    return _as_holder(holder, act)


def _go(
    launched: launch.Launch, seen: care.Look, devtools: str, here: str, action: PageAction, url: str, deadline: float
) -> bool | None:
    """Take *here*, the tab the person sees, where they asked over DevTools
    (``tabs.go``): whether it went, or None where DevTools could not be asked,
    which leaves it to the engine."""
    try:
        went = tabs.go(devtools, here, action, url, max(deadline - time.monotonic(), 1))
    except TimeoutError:
        # A page slow to answer is still the page the browser is on.
        return True
    except (OSError, DevToolsError):
        return None
    if went:
        # The engine sends its viewers the page's address only with the tab
        # list that follows one of its commands, so the panel's address follows
        # this one. Its answer says nothing of the navigation.
        try:
            launched.run(seen.host, "get", "url", timeout=min(max(deadline - time.monotonic(), 1), _VIEWERS_TOLD_S))
        except (OSError, subprocess.SubprocessError):
            pass
    return went


def _by_engine(launched: launch.Launch, seen: care.Look, action: PageAction, url: str, deadline: float) -> bool:
    """Have the engine take its own tab there, where DevTools could not: Chrome
    has not said where it listens yet, which tab the person sees could not be
    told (an app too old to name it, or no one window in front), or the call
    failed."""
    named = (url,) if action == "open" else ()
    try:
        moved = launched.run(seen.host, action, *named, timeout=max(deadline - time.monotonic(), 1)) is not None
        if action == "open":
            return moved
        # The engine goes back, forward or reloads by running script in the
        # page, which fails when the page leaves under it, so its exit says
        # nothing. Reading the address is what does, and the tab list the
        # engine sends after a command carries the page's new address only
        # once the next one has run, so the panel's address follows it too.
        left = deadline - time.monotonic()
        # None left is a page slow to finish loading, as below.
        return left <= 0 or launched.run(seen.host, "get", "url", timeout=left) is not None
    except subprocess.TimeoutExpired:
        # A page slow to finish loading is still the page the browser is on.
        return True


def act_on_tab(holder: str, action: NavigateAction, tab: str) -> dict[str, object]:
    """Show or close the browser's *tab* for the person holding the page, then
    move the engine onto the tab Chrome shows, as for any tab that opens or closes."""
    showing = action == "show_tab"

    def act(seen: care.Look, launched: launch.Launch, devtools: str | None) -> bool:
        done = devtools is not None and (tabs.show_tab if showing else tabs.close_tab)(devtools, tab)
        aligned = _align(launched, seen, tab if showing else None)
        # A switch the engine missed shows the person nothing on a browser
        # whose engine's tab is what they see.
        return done and (not showing or (aligned is not None and aligned.shown == tab))

    return _as_holder(holder, act)


def open_tab(holder: str) -> dict[str, object]:
    """Open a blank tab in front for the person holding the page, then move the
    engine onto it, as for a tab they show; done names the tab, for the start
    page to take the keyboard there. None opens while memory is short, as for
    the agent's own."""
    opened: str | None = None

    def act(seen: care.Look, launched: launch.Launch, devtools: str | None) -> bool:
        nonlocal opened
        opened = tabs.new_tab(devtools) if devtools is not None and not care.memory_full() else None
        if devtools is None or opened is None:
            return False
        # Its window to the front too, where Chrome has more than one.
        tabs.show(devtools, opened)
        # Chrome tells the engine of the tab as it would of any other
        # client's, which can come a moment after. The tab is open and in front
        # either way, so an engine that follows late (the next command aligns
        # it) is no failure the person should see beside their new tab.
        deadline = time.monotonic() + _NEW_TAB_LISTED_S
        aligned = _align(launched, seen, opened)
        while aligned is not None and aligned.shown != opened and time.monotonic() < deadline:
            time.sleep(_NEW_TAB_POLL_S)
            aligned = _align(launched, seen, opened)
        return True

    answer = _as_holder(holder, act)
    return {**answer, "tab": opened} if answer["done"] else answer


def close(viewer: str) -> dict[str, object]:
    """Close the browser for *viewer*, as the agent's ``close`` would, unless
    someone else holds its page; a browser already closed is closed.

    Under the gate's admission, so no command of the agent's starts meanwhile,
    after the one already running ends, a while at most, and under the hold's
    locks in the gate's order, so no take or navigation lands on the browser as
    it goes. The engine's close first, so Chrome writes a kept profile's
    sign-ins back, then whatever is left, as a tool update closes one
    (``gate._move_browser``); what lasted as long as the browser goes with it,
    the viewer's own hold among it.
    """
    with care.admitted() as seen, hold.moving(), hold.navigating():
        if hold.held_by_other(viewer):
            return _close_refused("held")
        gate.note_close_asked()
        deadline = time.monotonic() + _CLOSE_COMMAND_WAIT_S
        while seen.busy() and time.monotonic() < deadline:
            time.sleep(_CLOSE_COMMAND_POLL_S)
            seen = seen.reread()
        was_up = seen.browser_up()
        seen = seen.shut(seen.pin_engine(launch.current()), timeout=_CLOSE_WAIT_S)
        # Any Chrome left, run by its daemon or outliving it (``Look.shut``).
        if seen.browsers():
            return _close_refused("failed")
        # The agent hears of a browser the person closed, not of one already gone.
        if was_up:
            gate.note_person_closed()
    return {"done": True}


def _close_refused(reason: CloseRefusal) -> dict[str, object]:
    return {"done": False, "reason": reason}


def control(holder: str, action: str, releases: list[list[str]] | None = None) -> bool:
    """Take, renew or hand back *holder*'s hold; whether it holds the page now.

    A hold is on a page, so none is taken or kept on a browser that has closed:
    it would only keep the agent from opening the next one. A hand-back first
    lets go of *releases*, the engine commands for what the person still had
    down, while the hold still keeps the agent's commands off the page. One that
    could not is kept, so the agent waits while the viewer asks again rather
    than acting on a page with the key still down.
    """
    if action == "take":
        # Waits out a tool update closing the browser, then finds it closed.
        with hold.moving():
            return _control(holder, action, releases)
    return _control(holder, action, releases)


def _control(holder: str, action: str, releases: list[list[str]] | None) -> bool:
    seen = care.look()
    if action != "release" and not seen.browser_up():
        action = "release"
    # The person's use of the page, held or handed back, keeps a tool update
    # from moving the browser under them or just after.
    care.note_use()
    if action == "release" and releases and not _let_go(holder, releases):
        return hold.holds(holder)
    holds = hold.control(holder, action)
    if holds:
        _keep_engine_up(seen)
    return holds


def _keep_engine_up(seen: care.Look) -> None:
    """Keep the engine from closing as unused a browser whose page a person
    holds where it does not see their input: in the desktop app's own view, or
    on the video (``video``), as it sees a stream viewer's. Their hold's
    renewals stand in for that input, as a read the engine counts."""
    launched = launch.current()
    if launched is None or not launched.used_past_engine or _kept_lately():
        return
    try:
        write_state(_ENGINE_KEPT, "")
    except OSError:
        return
    kept = False
    # As a hand-back's releases run (``_let_go``): only on a browser still up,
    # which a read would otherwise start again for the engine, and on its
    # launch read under the lock, which a browser started since has replaced.
    with hold.navigating():
        now = seen.reread()
        launched = now.pin_engine(launch.current())
        if launched is not None and launched.used_past_engine and now.live():
            try:
                kept = launched.run(now.host, "get", "url", timeout=_KEEP_ENGINE_S) is not None
            except (subprocess.SubprocessError, OSError):
                pass
        if not kept:
            # Marked before the read, so renewals meanwhile wait for it; one
            # that failed or found no browser leaves the next renewal to try.
            state_file(_ENGINE_KEPT).unlink(missing_ok=True)


def _kept_lately() -> bool:
    try:
        age = time.time() - state_file(_ENGINE_KEPT).stat().st_mtime
    except OSError:
        return False
    # A mark ahead of the clock, set back since, is no keepalive lately: it
    # would hold the next off for as long as the clock went back.
    return 0 <= age < _KEEP_ENGINE_EVERY_S


def _let_go(holder: str, releases: list[list[str]]) -> bool:
    """Whether nothing of *releases* is left down: each let go of, or no page
    of this holder's to let go of it on."""
    deadline = time.monotonic() + _RELEASES_WAIT_S
    # Taken as a navigation is: an agent command waits for it, so it never runs
    # on a page that still has the person's key down, and so does a save that
    # would end the browser (``choose``).
    with hold.navigating():
        # Only into this holder's page: one whose hold lapsed is the agent's
        # again, and a browser that ended would start another for the engine.
        seen = care.look()
        launched = seen.pin_engine(launch.current())
        if launched is None or not (hold.holds(holder) and seen.live()):
            return True
        if launched.display and _SCREEN_RELEASE in releases:
            _release_on_screen(launched.display)
        for args in releases:
            left = deadline - time.monotonic()
            try:
                if left <= 0 or launched.run(seen.host, *args, timeout=left) is None:
                    return False
            except (subprocess.TimeoutExpired, OSError):
                return False
    return True


def _release_on_screen(display: str, buttons: tuple[str, ...] = ("left",)) -> None:
    """Let go of buttons on the browser's screen. A press through the
    video lands on the screen itself, which the engine's release, sent to the
    page, never reaches, and the bridge lets go of it only once no one holds
    the page. The X server drops a release of a button that is not down."""
    try:
        pointer = xinput.Pointer(display)
    except xinput.XInputError:
        return
    try:
        for button in buttons:
            pointer.button(button, False)
        pointer.sync()
    except xinput.XInputError:
        pass
    finally:
        pointer.close()


def choose(chosen: Choices) -> bool:
    """Keep *chosen* for the browsers the computer starts from now, unless the
    machine holds a later save; whether it holds this save or a later one.

    Under the admission lock, so no command starts a browser on some of one
    save's choices, or on the kept profile while it is erased. A save whose
    sign-ins revision is newer than the one held erases that profile, ending a
    browser open on it at once, whoever is using it: the person asked for their
    sign-ins gone, and a browser left open would write them back as it closed.
    An erase that fails keeps nothing of the save, so the server hands it again,
    as it does while a browser the desktop app hosts is open on choices the app
    has not taken.
    """
    with care.admitted() as seen:
        held = choices.held()
        ours = held is not None and held.computer == chosen.computer
        if ours and chosen.revision < held.revision:
            # It reached the machine after a later save, which stands.
            return True
        if not ours or chosen.signins_revision > held.signins_revision:
            # A person's navigation, or the hand-back's releases, runs the engine
            # outside the gate, and would start a browser on the profile being
            # erased if this ended the open one under it. Taken after admission,
            # in the gate's own order (``hold.refusal``), and the processes read
            # again, since the wait can be long.
            with hold.navigating():
                seen.reread().end_on_profile()
                try:
                    signin.erase()
                except OSError:
                    return False
        choices.keep(chosen)
        # The desktop app keeps a browser it hosts on a profile of its own,
        # erased through its gate. One not running, or that fails to take it,
        # is handed the save when a browser next starts or runs there; one
        # open there meanwhile keeps the sign-ins this save turned off. Under the
        # navigation lock from the delivery on, as the erase above: a person's
        # navigation would otherwise open a tab on the launch of the browser the
        # app is closing, which would then not end here.
        with hold.navigating():
            launched = launch.current()
            # To the gate the open browser attached to, which the record may no
            # longer name: another run of the app can write its own meanwhile,
            # and would take the save while these tabs keep what it turned off.
            attached = launched.attach if launched is not None else ""
            delivered = desktop_host.deliver(attached) if attached else desktop_host.redeliver()
            if attached:
                if not delivered:
                    return False
                # A switch or an erase the app took closed its tabs, and an app
                # left with no tab holds no browser: it ends here with its launch,
                # as one on Chrome's kept profile ends above, so the next command
                # records this save's choice rather than run on the profile the
                # app has left.
                seen.reread().end_browserless()
    return True


def _refused(reason: NavigateRefusal) -> dict[str, object]:
    return {"done": False, "reason": reason}


def _wait_s(args: list[str]) -> float | None:
    if len(args) > 1:
        return None
    try:
        wait_s = float(args[0]) if args else 0.0
    except ValueError:
        return None
    # A wait that never ends, or never compares, would poll for good.
    return wait_s if math.isfinite(wait_s) else None


def _status_command(args: list[str]) -> object | None:
    wait_s = _wait_s(args)
    return None if wait_s is None else status(wait_s).to_wire()


def _start_command(args: list[str]) -> object | None:
    wait_s = _wait_s(args)
    return None if wait_s is None else start(wait_s).to_wire()


def _control_command(args: list[str]) -> object | None:
    if len(args) not in (2, 3) or not hold.valid_holder(args[0]) or args[1] not in HOLD_ACTIONS:
        return None
    releases = None
    if len(args) == 3:
        # Releases ride only a hand-back.
        releases = _releases(args[2]) if args[1] == "release" else None
        if releases is None:
            return None
    return {"held": control(args[0], args[1], releases)}


def _navigate_command(args: list[str]) -> object | None:
    if len(args) not in (2, 3) or not hold.valid_holder(args[0]) or args[1] not in NAVIGATE_ARGUMENT:
        return None
    holder, action, named = args[0], args[1], args[2:]
    takes = NAVIGATE_ARGUMENT[action]
    if len(named) != (0 if takes is None else 1) or (takes == "tab" and not valid_tab(named[0])):
        return None
    return _NAVIGATIONS[action](holder, action, *named)


#: What runs each of a person's navigations, given its holder, its action and
#: what the action names (``NAVIGATE_ARGUMENT``).
_NAVIGATIONS: dict[NavigateAction, Callable[..., dict[str, object]]] = {
    "open": navigate,
    "back": navigate,
    "forward": navigate,
    "reload": navigate,
    "show_tab": act_on_tab,
    "close_tab": act_on_tab,
    "new_tab": lambda holder, _action: open_tab(holder),
}


def _close_command(args: list[str]) -> object | None:
    if len(args) != 1 or not hold.valid_holder(args[0]):
        return None
    return close(args[0])


def _fit_command(args: list[str]) -> object | None:
    if len(args) != 3 or not hold.valid_holder(args[0]):
        return None
    try:
        width, height = int(args[1]), int(args[2])
    except ValueError:
        return None
    taken = fit.fit(args[0], width, height)
    if taken == fit.KEPT:
        return {"kept": True}
    return {"size": list(taken) if taken else None}


def _choices_command(args: list[str]) -> object | None:
    if len(args) != 1:
        return None
    # Read whole before any is kept, so a malformed one changes nothing.
    chosen = Choices.from_wire(args[0])
    if chosen is None:
        return {"done": False}
    return {"done": choose(chosen)}


def _install_command(args: list[str]) -> object | None:
    if args == ["status"]:
        # The previous host can already name the download path while
        # the installer is still unpacking a replacement there.
        return {"state": "installing" if installing() else install.installation_status()}
    if args[:1] == ["requirements"] and args[1:] in ([], ["chrome"], ["chrome", "--wait"]):
        return install.requirements(chrome="chrome" in args)
    if args == []:
        return install.install()
    if args == ["chrome", "--wait"]:
        return install.install(chrome=True)
    if args == ["chrome"]:
        install.get_chrome()
        return {"done": True}
    if args == ["video"]:
        return install.get_video()
    return None


def _everyday_command(args: list[str]) -> object | None:
    if args == ["list"]:
        return {"sources": [s.to_wire() for s in everyday.sources()]}
    if len(args) == 3 and args[0] == "bring":
        return everyday.bring_signins(args[1], args[2], start)
    return None


#: Each command that answers: its handler checks its arguments and returns the
#: answer, or None for the usage.
_COMMANDS: dict[str, Callable[[list[str]], object | None]] = {
    "status": _status_command,
    "start": _start_command,
    "control": _control_command,
    "navigate": _navigate_command,
    "fit": _fit_command,
    "close": _close_command,
    "choices": _choices_command,
    "install": _install_command,
    "everyday": _everyday_command,
}


def main(argv: list[str]) -> int:
    command, args = (argv[0], argv[1:]) if argv else ("", [])
    # The bridge and the proxy run as processes of their own, until they end.
    if command == "serve":
        if "--replace-legacy" in args and care.look().retire_legacy_bridge():
            # A lease may have lapsed just before the old bridge's check.
            # Its in-memory list of pressed buttons died with it.
            record = launch.current()
            if record and record.display:
                _release_on_screen(record.display, tuple(xinput.BUTTONS))
            return relay.serve(replacing=True)
        return relay.serve()
    if command == "proxy":
        return proxy.serve()
    handler = _COMMANDS.get(command)
    answer = handler(args) if handler else None
    if answer is None:
        return _usage()
    print(json.dumps(answer))
    return 0


def _releases(text: str) -> list[list[str]] | None:
    try:
        return release_commands(json.loads(text))
    except ValueError:
        return None


def _usage() -> int:
    print(
        f"usage: python3 -I {Path(__file__).resolve().parent.name} agent-browser [argument ...]"
        " | status [wait seconds] | start [wait seconds] | control <holder> take|renew|release [releases]"
        " | navigate <holder> open <address>|back|forward|reload|show_tab <tab>|close_tab <tab>|new_tab | fit <viewer> <width> <height> | close <viewer>"
        ' | choices \'{"quality": light|standard|sharp|retina|null, "window": bool,'
        ' "signins": bool, "signins_revision": <revision>, "revision": <revision>}\''
        " | install [chrome [--wait] | video] | everyday list | everyday bring <browser> <profile>"
        " | serve | proxy",
        file=sys.stderr,
    )
    return 2
