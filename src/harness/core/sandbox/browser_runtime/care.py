"""How the browser gives way to the computer's other work: it goes first when
memory runs out, opens no more of itself when memory is short, and leaves
nothing running once its daemon is gone."""

from __future__ import annotations

import dataclasses
import os
import subprocess
import shutil
import signal
import time
from collections.abc import Iterable, Iterator
from contextlib import ExitStack, contextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from typing import IO

from . import daemon, desktop_host, engine, hold, host, launch, signin, system
from .protocol import ENGINE_PROFILE_PREFIX, ENGINE_SCREEN_AUTH_PREFIX, VIRTUAL_SCREEN, lock, locked, state_file, write_state
from .system import Process

#: Share of the computer's memory in use past which no more browser is opened: a tab
#: of a heavy page holds several hundred MB, and the rest is for the computer's work.
MEMORY_FULL_SHARE = 0.6

#: What a killed process takes to leave the process table, its sockets closed
#: with it, a daemon's stream included.
_GONE_S = 1.0
#: Held by the gate while it admits a command (``admit``), which may be the one
#: to start the next browser.
ADMISSION_LOCK = "admitting.lock"
#: When the page was last used, by an agent command or the person holding it,
#: read by its file's time.
_LAST_USE = "last-use"
#: Chrome writes the port and path of its DevTools here, in its profile, once it listens.
_ACTIVE_PORT = "DevToolsActivePort"


def note_use() -> None:
    """Mark the page as used now: an agent command admitted, or the person
    taking, keeping, handing back or moving the page."""
    try:
        write_state(_LAST_USE, "")
    except OSError:
        pass


def used_at() -> float | None:
    """When the page was last used, or None if no use is noted."""
    try:
        return state_file(_LAST_USE).stat().st_mtime
    except OSError:
        return None


def quiet_for() -> float:
    """Seconds since the page was last used. None noted yet, as for a browser
    opened before this was kept, counts as just now."""
    noted = used_at()
    return 0.0 if noted is None else time.time() - noted


def tend(up: bool) -> None:
    """The bridge's tick. It admits no command, so it tends only while none is
    being admitted, held to the end, so the hold and launch it forgets with a
    browser it ends are never those a command is recording meanwhile. A tick
    that finds a command being admitted leaves it to that command's gate, and
    one that cannot take the lock to tell leaves it to the next tick."""
    with ExitStack() as stack:
        try:
            clear = stack.enter_context(locked(ADMISSION_LOCK, wait=False))
        except OSError:
            return
        if clear:
            look().tend(up)


class Admission:
    """The gate's lock, held, so no other command is admitted until it is let
    go. A command that becomes the engine's lets it go as it does: the file is
    not inherited, so the exec closes it, and the engine's command then counts
    as busy (``Look.busy``)."""

    def __init__(self, held: IO[str]) -> None:
        self._held = held

    def look(self) -> Look:
        """The machine's processes as they are now, read by the lock's holder."""
        return _reading(host.current(), admitting=True)

    def release(self) -> None:
        self._held.close()


def admit() -> Admission:
    """Wait for the gate's lock, and hold it."""
    held = lock(ADMISSION_LOCK)
    assert held is not None  # waited for, so taken
    return Admission(held)


@contextmanager
def admitted() -> Iterator[Look]:
    """Hold the gate's lock for the block, so no command is admitted until it
    ends, with the machine's processes as they are once it is held."""
    admission = admit()
    try:
        yield admission.look()
    finally:
        admission.release()


def look() -> Look:
    """The machine's processes as they are now, with the arguments of those
    that may be the engine's, its Chrome's or the wrapper's."""
    return _reading(host.current())


def forget_browser() -> None:
    """Drop what lasts as long as a browser, once it is gone: the person's hold
    on its page and what it was launched with, a size the agent set the page
    among it. Kept, the next browser would start held, at a size no one asked
    of it, or on the closed one's user agent.

    A browser the desktop app hosts leaves its tabs in the app however it
    ends, since the engine's own close, or its exit, only lets go of them;
    they go here, as Chrome's go with it, or they would keep running in the
    app and the next browser would attach to them.
    """
    launched = launch.current()
    hold.forget()
    if launched is not None and launched.attach and not desktop_host.close_tabs(launched.attach):
        # Kept as closing, with its gate, so the bridge's next tick, or the
        # next browser's start, closes what is left; closing, the next browser
        # takes nothing else of it.
        launch.write(dataclasses.replace(launched, closing=True))
        return
    launch.forget()


def _chrome_args(process: Process, chrome: str) -> Process:
    # Some Linux Chromium builds rewrite /proc/.../cmdline as one title.
    # Recover the flags only for the exact recorded executable. Preserve
    # spaces in the profile path, and never adopt a renderer as its parent.
    if (
        chrome and process.exe == chrome and process.argv
        and process.argv[0].startswith(chrome + " --")
        and not any(process.argv[1:])
    ):
        flags = process.argv[0][len(chrome) + 3:].split(" --")
        if not any(flag.startswith("type=") for flag in flags):
            return dataclasses.replace(process, argv=[chrome, *("--" + flag for flag in flags)])
    return process


def _reading(h: host.Host, *, admitting: bool = False) -> Look:
    record = launch.current()
    engines = engine.files(h, record)
    mine = engines | {h.chrome}
    processes = system.processes(lambda exe: exe in mine or os.path.basename(exe).lower().startswith("python"))
    processes = [_chrome_args(p, h.chrome) for p in processes]
    browser = _AppTabs(record.attach) if record is not None and record.attach else _CHROME
    return Look(h, tuple(processes), engines, admitting=admitting, browser=browser)


def memory_full() -> bool:
    """Whether what cannot be reclaimed fills the computer's share of memory.

    Measured against the computer's limit, so it holds on every resource tier. A
    machine with no limit of its own, such as a microVM, is measured against all its
    memory. One that says neither never counts as full. A person's own machine
    is full when it says it is short of memory: their own apps hold much of it.
    """
    if host.current().own:
        return system.memory_pressed()
    measured = system.memory_held()
    if measured is None:
        return False
    limit, used = measured
    return used >= limit * MEMORY_FULL_SHARE


@dataclass(frozen=True)
class _Chrome:
    """A Chrome the engine started, on a profile of the runtime's: up while
    the daemon that runs it does, and ended with it."""

    def up(self, seen: Look) -> bool:
        return any(seen._run_by_engine(p) for p in seen.browsers())

    def daemons_without_browser(self, seen: Look) -> list[Process]:
        running = {p.ppid for p in seen.browsers()}
        return [p for p in seen.daemons() if p.pid not in running]

    def devtools(self, seen: Look) -> str | None:
        """Where its DevTools listens, which Chrome writes in its profile once
        it does."""
        for browser in seen.browsers():
            profile = profile_of(browser)
            if profile is None:
                continue
            try:
                port, path = (Path(profile) / _ACTIVE_PORT).read_text().split()[:2]
            except (OSError, ValueError):
                continue
            if port.isdigit() and path.startswith("/devtools/browser/"):
                return f"ws://127.0.0.1:{port}{path}"
        return None


@dataclass(frozen=True)
class _AppTabs:
    """Tabs the desktop app hosts, at the gate of the app run the browser
    started in (``Launch.attach``). No Chrome of the runtime's runs them: they
    are up while the engine's daemon runs, its stream listens and that run
    still serves the gate with a tab in it. A run since holds none of them,
    and one with no tab left is a browser closed, as Chrome closes with its
    last; one that cannot say whether it is that run, or how many it holds,
    is left as it is."""

    gate: str

    def up(self, seen: Look) -> bool:
        return bool(seen.daemons()) and daemon.listening(seen.host.stream_port) and self._holds_tabs()

    def daemons_without_browser(self, seen: Look) -> list[Process]:
        return [] if self._holds_tabs() else seen.daemons()

    def devtools(self, seen: Look) -> str | None:
        return self.gate

    def _holds_tabs(self) -> bool:
        serving = desktop_host.serves(self.gate)
        return serving is None or (serving and desktop_host.tab_count(self.gate) != 0)


_CHROME = _Chrome()


@dataclass(frozen=True)
class Look:
    """One reading of the machine's processes, which a command's checks share:
    on a machine running a thousand, each reading costs it tens of milliseconds.

    Under the gate's lock (``Admission.look``), a browser starts meanwhile only
    through an engine command already running, which the reading shows as busy,
    so the checks that hold off for one stay right however long ago it was
    taken. What ends processes returns the reading without them, so the next
    check sees the machine as it left it.

    ``browser`` is what the launch on record when the reading was taken runs
    the pages in, a Chrome or the desktop app's tabs, which says when it is up.
    """

    host: host.Host
    processes: tuple[Process, ...]
    #: The files the engine's processes run from (``engine.files``).
    engines: frozenset[str]
    admitting: bool = False
    browser: _Chrome | _AppTabs = _CHROME

    def tend(self, up: bool) -> Look:
        """While the browser is up it is first for the OOM killer, and a daemon
        whose Chrome died is ended, with its stream; once it is not up, a Chrome
        its dead daemon left behind is reaped. Reaping is only under the gate's
        lock, so what it forgets is never what a command is recording."""
        if not up:
            seen = self._reap_left_behind()
            if isinstance(seen.browser, _AppTabs) and seen.engine_gone():
                # Its engine exited, unused or with the computer, and left
                # the app's tabs running: the browser is closed all the same.
                forget_browser()
            return seen
        seen = self.end_browserless()
        seen._browser_dies_first()
        return seen

    def close(self, ending: Iterable[Process]) -> Look:
        """End each of *ending* and every process under it, so a daemon takes
        the Chrome it runs, wait until they are gone, and return the reading
        without them.

        All of a browser's tree, not only its top: the network service, which
        keeps the profile's cookies, otherwise closes in its own time once the
        browser is gone and writes them back to a profile just erased. What
        this ends is a browser or the daemon behind one, so what lasts as long
        as the browser goes with it (``forget_browser``).
        """
        tree = self._tree(ending)
        if not tree:
            return self
        ended = False
        for p in tree:
            try:
                os.kill(p.pid, signal.SIGKILL)
                ended = True
            except OSError:
                continue
        deadline = time.monotonic() + _GONE_S
        while time.monotonic() < deadline and _any_left(tree):
            time.sleep(0.05)
        # Only once it is gone: a browser still up keeps its launch and hold.
        if ended and not _any_left(tree):
            forget_browser()
        gone = {p.pid for p in tree}
        return dataclasses.replace(self, processes=tuple(p for p in self.processes if p.pid not in gone))

    def reread(self) -> Look:
        return _reading(self.host, admitting=self.admitting)

    def end_browserless(self) -> Look:
        """End the engine's daemon whose Chrome is gone, as when the OOM killer
        took it: the daemon would keep its stream listening on the last frame,
        and the closed browser's hold and launch would carry over to the next
        one. Not while a browser command runs (``busy``), which may be
        launching its Chrome.
        """
        if self.busy():
            return self
        return self.close(self.browser.daemons_without_browser(self))

    def end_on_profile(self) -> Look:
        """End every Chrome of the engine's on the kept profile, and the daemon
        that ran it. For a profile about to be erased, which a Chrome closing in
        its own time would write back.

        A command already admitted may be starting one there that no reading
        shows yet, so when it may (``_kept_may_start``) the engine goes first,
        its commands and its daemons with what they run, and the processes are
        read again for a Chrome it left. A command starting a browser on a
        profile of its own is left to it.
        """
        seen = self
        if seen.busy() and _kept_may_start():
            seen = seen.close(seen.commands() + seen.daemons()).reread()
        return seen.close(seen.browsers(kept_only=True)).end_browserless()

    def shut(self, record: launch.Launch | None, *, timeout: float) -> Look:
        """Close the browser and end whatever is left of it: the engine's own
        close first, so Chrome writes a kept profile's sign-ins back, then its
        daemons, commands and Chrome. What lasted as long as the browser goes
        only once it has, so a close that failed leaves the browser it could not
        end its launch and hold. Gone is no Chrome of this runtime's left, not
        none up (``browser_up``): one that outlives the kill past its daemon is
        run by no engine, and is still the browser."""
        if record is not None and self.browser_up():
            with suppress(OSError, subprocess.SubprocessError):
                record.run(self.host, "close", timeout=timeout)
        # The app's tabs, which the engine only lets go of, go with the rest
        # (``forget_browser``), its engine still up or long gone.
        seen = self.reread().end_all().reread()
        if not seen.browsers():
            forget_browser()
        return seen

    def end_all(self) -> Look:
        """End the engine's daemons, its commands and every Chrome of this
        runtime's, before the engine, browser or ports they were started with
        change: nothing would know them by the new ones. A command is ended
        too, since one running may be starting a daemon on the old record, and
        the daemon it talks to is ended anyway."""
        return self.close(self.daemons() + self.commands() + self.browsers())

    def browsers(self, *, kept_only: bool = False) -> list[Process]:
        """Each Chrome this runtime's engine started: by the engine's name for
        it, on the kept profile (``signin``) or a throwaway one through this
        runtime's proxy. Both count, so a Chrome the agent's own code runs, even
        from the same path, is left alone, as is another engine's on the same
        machine, whose throwaway profiles are named the same. With *kept_only*,
        only those on the kept one."""
        uid = os.getuid()
        kept = signin.profile()
        ours = f"--proxy-server={self.host.proxy_url}"
        return [
            p
            for p in self.processes
            if p.argv[:1] == [self.host.chrome]
            and p.uid == uid
            and (on := profile_of(p)) is not None
            and (on == kept or (_throwaway(on) and ours in p.argv and not kept_only))
        ]

    def pin_engine(self, record: launch.Launch | None) -> launch.Launch | None:
        """*record*, pinned to the file its browser's daemon runs when it pins no
        engine and a tool update has replaced the host's engine under it, so a
        command on it keeps that file rather than restart it, and it moves to
        the new engine after a pause as a pinned browser does. Such a record is
        one written before engines were pinned, or on a computer whose engine
        was a plain file until the update replaced it with a link. Only read:
        the gate records the pin, under its lock."""
        if record is None or record.engine:
            return record
        shown = {p.ppid for p in self.browsers()}
        for running in self.daemons():
            if running.pid in shown and (held := engine.held_by(self.host, running.pid)):
                return dataclasses.replace(record, engine=held)
        return record

    def daemons(self) -> list[Process]:
        """The engine's daemons: its binary run with no arguments."""
        uid = os.getuid()
        return [
            p for p in self.processes if p.uid == uid and not any(p.argv[1:]) and self._runs_engine(p)
        ]

    def commands(self) -> list[Process]:
        """The engine's commands: its binary run with arguments."""
        uid = os.getuid()
        return [p for p in self.processes if p.uid == uid and any(p.argv[1:]) and self._runs_engine(p)]

    def services(self) -> list[Process]:
        """This runtime's proxy and bridge, which outlive the stream by a grace."""
        package = str(Path(__file__).resolve().parent)
        uid = os.getuid()
        return [
            p
            for p in self.processes
            if p.uid == uid
            and p.argv[1:2] == ["-I"]
            and p.argv[3:4] in (["proxy"], ["serve"])
            and os.path.realpath(p.argv[2]) == package
        ]

    def legacy_bridges(self) -> list[Process]:
        return [p for p in self.services() if p.argv[3:] in (["serve"], ["serve", ""])]

    def retire_legacy_bridge(self) -> bool:
        """Before a new screen can start, replace a bridge that reads only
        the first cookie and cannot reap per-server Xvfb processes. Leave
        the engine, viewer hold and launch in place across the reconnect."""
        old = self.legacy_bridges()
        if not old:
            return False
        for p in old:
            with suppress(ProcessLookupError):
                os.kill(p.pid, signal.SIGTERM)
        deadline = time.monotonic() + _GONE_S
        while _any_left(old):
            if time.monotonic() >= deadline:
                raise OSError("old browser bridge is still running")
            time.sleep(0.05)
        return True

    def busy(self) -> bool:
        """Whether a browser command other than the caller's runs, ours or the
        engine's own: either may be starting a browser that is not yet listening.
        Under the gate's lock (*admitting*) one of ours is not: it waits for the
        lock or has become the engine's.

        The engine's daemon is the same binary with no arguments, and it outlives
        a Chrome the OOM killer took by up to its idle timeout, so counting it
        would keep a person's start from opening anything for that long.
        """
        wrapper = str(Path(__file__).resolve().parent)
        uid, me = os.getuid(), os.getpid()
        for p in self.processes:
            if p.uid != uid or p.pid == me:
                continue
            # The wrapper on PATH names this package by its own folder.
            if not self.admitting and p.argv[1:2] == ["-I"] and p.argv[3:4] == ["agent-browser"] and (
                os.path.realpath(p.argv[2]) == wrapper
            ):
                return True
            if any(p.argv[1:]) and self._runs_engine(p):
                return True
        return False

    def engine_gone(self) -> bool:
        """Whether nothing of the engine runs: no daemon, so no browser, and no
        command that may be starting one."""
        return not self.daemons() and not self.busy()

    def browser_up(self) -> bool:
        """Whether a Chrome the engine's daemon runs is up. One its dead daemon left
        behind is not: no command reaches it, and the next command reaps it.
        One the desktop app hosts is up while the engine is attached to it."""
        return self.browser.up(self)

    def live(self) -> bool:
        """Whether Chrome is up behind the engine's stream.

        The stream is the engine's daemon, which outlives a Chrome the OOM
        killer took, so a listening port alone would show a person a frozen
        page, and a command sent to it would launch another Chrome outside the
        wrapper's terms.
        """
        return self.browser_up() and daemon.listening(self.host.stream_port)

    def ready_profile(self) -> None:
        """Ready the kept profile for a browser to start on, with none running on
        it and no command that may be starting one.

        The lock a Chrome killed on it left goes: Chrome takes over its own stale
        lock only when the lock names this host, and a computer restored or moved
        comes back under another name. And the last browser's tabs go (``signin``).
        """
        if self.busy() or self.browsers(kept_only=True):
            return
        profile = signin.profile()
        for name in ("SingletonLock", "SingletonSocket", "SingletonCookie"):
            try:
                os.unlink(os.path.join(profile, name))
            except OSError:
                continue
        signin.forget_last_tabs(profile)

    def _run_by_engine(self, browser: Process) -> bool:
        return any(p.pid == browser.ppid and self._runs_engine(p) for p in self.processes)

    def _runs_engine(self, p: Process) -> bool:
        return p.exe in self.engines

    def _reap_left_behind(self) -> Look:
        """A daemon killed outright leaves its Chrome running, holding memory,
        and neither the next command nor ``close`` can reach it. Its hold and
        launch go only once it is gone, so the next look at the processes cannot
        find it again and forget what a command records for the browser after it.
        """
        reaped = [p for p in self.browsers() if not self._run_by_engine(p)]
        seen = self.close(reaped)
        for p in reaped:
            # The kept profile stays, sign-ins and all, for the next browser.
            profile = profile_of(p)
            if profile and _throwaway(profile):
                shutil.rmtree(profile, ignore_errors=True)
        seen._end_screens_left_behind()
        return seen

    def _end_screens_left_behind(self) -> None:
        """End each virtual screen (``window.on_own_screen``) whose daemon is
        gone, which the daemon ends only when it exits on its own. Any engine's,
        since one with no daemon serves no browser; one whose daemon still runs
        is left to it, another engine's on the same machine included. Nothing
        else of the browser goes with it: what lasted as long as the browser
        went with its Chrome."""
        uid = os.getuid()
        running = {p.pid: p for p in self.processes}
        for p in self.processes:
            auth = _screen_auth(p)
            parent = running.get(p.ppid)
            if p.uid != uid or auth is None or (parent is not None and _is_engine(parent)):
                continue
            with suppress(OSError):
                os.kill(p.pid, signal.SIGKILL)
            with suppress(OSError):
                os.unlink(auth)

    def _tree(self, tops: Iterable[Process]) -> list[Process]:
        """Each of *tops* and every process under it, each once. Chrome's own
        processes rewrite their arguments into one string, so only the browser
        shows its profile, and they are found as its descendants instead."""
        children: dict[int, list[Process]] = {}
        for p in self.processes:
            children.setdefault(p.ppid, []).append(p)
        tree: list[Process] = []
        found: set[int] = set()
        pending = list(tops)
        while pending:
            p = pending.pop()
            if p.pid in found:
                continue
            found.add(p.pid)
            tree.append(p)
            pending.extend(children.get(p.pid, ()))
        return tree

    def _browser_dies_first(self) -> None:
        """Put the whole browser ahead of the computer's other work for the OOM killer.

        Chrome lowers its renderers from what they inherit, and a large job outranks
        them once the top of the tree is gone but before their memory is back, so the
        job is killed anyway. The next command brings a browser back; analysis cannot be.
        Only Linux has the OOM killer's score, which it keeps in ``/proc``.
        """
        if not system.has_oom_killer():
            return
        for p in self._tree(self.browsers()):
            system.set_oom_score(p.pid, 1000)


def _kept_may_start() -> bool:
    """Whether a command running now may be starting a browser on the kept
    profile: the launch on record, which the gate wrote for the last command it
    admitted, runs there, or none is on record and the computer keeps sign-ins."""
    launched = launch.current()
    return launched.on_kept_profile if launched else signin.kept()


def profile_of(browser: Process) -> str | None:
    for arg in browser.argv:
        if arg.startswith("--user-data-dir="):
            return arg.split("=", 1)[1].rstrip("/")
    return None


def _screen_auth(p: Process) -> str | None:
    """The authority file of a virtual screen an engine started, or None for
    any other process. The engine names the file, which only it writes."""
    if not p.argv or os.path.basename(p.argv[0]) != VIRTUAL_SCREEN:
        return None
    for flag, value in zip(p.argv, p.argv[1:]):
        if flag == "-auth" and os.path.basename(value).startswith(ENGINE_SCREEN_AUTH_PREFIX):
            return value
    return None


def _is_engine(p: Process) -> bool:
    """Whether *p* runs an engine, this runtime's or another's: each release's
    file is named for it, whatever folder holds it."""
    name = os.path.basename(p.exe or (p.argv[0] if p.argv else ""))
    return name.startswith("agent-browser")


def _throwaway(profile: str) -> bool:
    """Whether *profile* is one the engine made for a single browser."""
    return os.path.basename(profile).startswith(ENGINE_PROFILE_PREFIX)


def _any_left(ending: list[Process]) -> bool:
    # Only which are left, so on a Mac no arguments are read.
    left = {p.pid for p in system.processes(lambda exe: False)}
    return any(p.pid in left for p in ending)
