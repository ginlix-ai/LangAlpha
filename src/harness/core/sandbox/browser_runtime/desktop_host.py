"""The desktop app's browser, on a person's own Mac that runs the app.

There the app hosts the agent's browser as tabs it draws in its own window, and
serves them to the engine over a DevTools gate on loopback, so the person sees
the agent's pages natively rather than as a stream. Once the gate listens, the
app writes where it is, and the token that opens it, to a record in the
helper's folder, and removes the record when it quits. A closed app is started
hidden. An app without the feature never writes the record, and the browser is
then Chrome, as everywhere else.

Only on a Mac of the person's own whose helper names its folder and the app it
runs from (``Host.desktop_app``); anywhere else none of this is ever used.
"""

from __future__ import annotations

import hashlib
import os
import re
import stat
import subprocess
import time
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Optional

from . import choices, daemon, host
from .devtools import DevTools, DevToolsError, page_id
from .host import DESKTOP_RECORD, DESKTOP_WAKE_FAILED, HELPER_DIR_ENV
from .protocol import NO_REVISION, Choices, read_record, state_file, write_record, write_state

_RECORD_VERSION = "1"
#: Far more than a record holds: anything larger is no record of the app's.
_RECORD_MAX = 4096
#: 32 random bytes, base64url with no padding.
_TOKEN = re.compile(r"[A-Za-z0-9_-]{43}")
_NUMBER = re.compile(r"[0-9]{1,10}")
_GATE_PATH = "/devtools/browser/"
#: How long a wake waits for the app's record.
WAKE_WAIT_S = 10.0
#: What the app last took of the computer's choices.
_DELIVERED = "desktop-choices"
_OPEN = "/usr/bin/open"
_CALL_S = 5.0
#: The first gate that shows the tab the engine brings to the front, so the
#: engine can be moved to the tab the app shows, as to the one a headed Chrome shows.
_FOLLOWS_ENGINE = 2
#: The first gate that serves the tab it shows as video (``desktop_video``).
_SERVES_VIDEO = 3
_POLL_S = 0.1


def found() -> Optional[str]:
    """The gate's address, while the app that recorded it runs and the gate
    answers its token; else None. A record a crashed app left names a pid and
    a port others can take again, which only the token tells apart; a gate
    that takes the connection and does not answer in time is a busy app's."""
    record = _record()
    if record is None:
        return None
    pid, port, url = record
    if not (_alive(pid) and daemon.listening(port)):
        return None
    return url if _answers(url) is not False else None


def serves(url: str) -> Optional[bool]:
    """Whether the app run whose gate is *url* still serves it, or None for a
    gate that took the connection and did not answer in time: that run, busy
    perhaps, and then still holding its tabs. One that quit, or quit and
    started again under a new token, holds none of the tabs a browser attached
    to it had.

    With no record, or one naming another gate, the gate itself is asked: a
    pairing made since the app started removes the folder's files, and the app
    writes its record again only later, while its tabs run on; and two runs of
    the app, an installed one and a dev run, may each write theirs then, so the
    record can name the other. The token in *url* is that run's alone, so a
    gate that answers it is that run."""
    # Read once: a record a pairing removes after this read is still the app's.
    record = _record()
    if record is not None:
        pid, port, recorded = record
        if recorded == url and not (_alive(pid) and daemon.listening(port)):
            return False
    # Even a record naming *url* is asked: a crashed app leaves its record, and
    # its pid and port can both be taken again by others.
    return _answers(url)


def _answers(url: str) -> Optional[bool]:
    """Whether the gate *url* answers its token, or None for one that took the
    connection and did not answer in time."""
    try:
        with DevTools(url, _CALL_S) as gate:
            gate.call("Browser.getVersion")
    except TimeoutError:
        return None
    except (OSError, DevToolsError, ValueError):
        return False
    return True


def wake(app: str) -> Optional[str]:
    """Start *app* hidden, or have it start its gate if it runs, and wait for
    its record; the gate's address, or None."""
    if host.desktop_wake_failed_lately():
        return None
    deadline = time.monotonic() + WAKE_WAIT_S
    _open(app)
    while True:
        url = found()
        if url is not None:
            state_file(DESKTOP_WAKE_FAILED).unlink(missing_ok=True)
            return url
        if time.monotonic() >= deadline:
            break
        time.sleep(_POLL_S)
    write_state(DESKTOP_WAKE_FAILED, str(time.time()))
    return None


def attachable(app: str) -> Optional[str]:
    """The gate of *app* a browser starting now attaches to, waking the app if
    it must, with the computer's choices delivered; None for Chrome instead.
    One whose choices could not be delivered is not attached to: its tabs could
    start on sign-ins the person chose not to keep, or erased."""
    url = found() or wake(app)
    return url if url is not None and deliver(url) else None


@dataclass(frozen=True)
class _Delivered:
    """What the app took last: ``app`` names its run, since an app that starts
    again knows none of the choices; ``signins_revision`` is the sign-ins save
    whose erase reached its profile, which outlives the app's runs."""

    app: str = ""
    computer: str = ""
    revision: str = NO_REVISION
    signins_revision: str = ""


def deliver(url: str, chosen: Optional[Choices] = None) -> bool:
    """Hand the app the computer's choices (*chosen*, else those held), if it
    has not taken them yet; whether it holds them now.

    A save of the sign-ins choice newer than the last whose erase reached the
    app erases the app's profile first, as the machine erases the kept profile
    (``machine.choose``); so does the first delivery, which finds a profile
    from before any save it knows of. Before any save, no sign-ins are kept.
    """
    given = chosen or choices.held() or Choices(signins=False)
    last = read_record(_DELIVERED, _Delivered) or _Delivered()
    app = _digest(url)
    erase = (last.computer, last.signins_revision) != (given.computer, given.signins_revision)
    if not erase and (last.app, last.revision) == (app, given.revision):
        return True
    try:
        with DevTools(url, _CALL_S) as gate:
            if erase:
                gate.call("LangAlpha.eraseSignins")
                # Recorded apart from the choices, taken by no run yet, so a
                # retry after they fail never erases what was signed in since.
                write_record(_DELIVERED, _Delivered("", given.computer, NO_REVISION, given.signins_revision))
            gate.call("LangAlpha.setChoices", {"signins": given.signins, "revision": _revision(given.revision)})
        # A record that cannot be kept fails the delivery too: raised, it would
        # take the command past the gate's checks (``wrapper._gate``).
        write_record(_DELIVERED, _Delivered(app, given.computer, given.revision, given.signins_revision))
    except (OSError, DevToolsError, ValueError):
        return False
    return True


def redeliver() -> bool:
    """Hand the running app choices saved since it last took them, if it runs;
    whether it holds them, or there is no app here to hold any."""
    if host.current().desktop_app is None:
        return True
    url = found()
    return url is not None and deliver(url)


def tab_count(url: str) -> Optional[int]:
    """How many tabs the app holds behind the gate *url*, or None when the gate
    does not answer."""
    try:
        with DevTools(url, _CALL_S) as gate:
            infos = gate.call("Target.getTargets").get("targetInfos")
    except (OSError, DevToolsError, ValueError):
        return None
    return sum(1 for _ in filter(None, map(page_id, infos if isinstance(infos, list) else [])))


def close_tabs(url: str) -> bool:
    """Close each of the app's tabs behind the gate *url*, which the engine's
    own close leaves open: it only lets go of a browser it did not start.
    True once none is left; a gate gone, or one of another run of the app,
    holds none of this browser's; one that may be this run, busy, is tried
    again later."""
    serving = serves(url)
    if serving is None:
        return False
    if not serving:
        return True
    try:
        with DevTools(url, _CALL_S) as gate:
            for target in _pages(gate):
                # A tab the person or its page closed meanwhile is refused,
                # and the rest still go.
                with suppress(DevToolsError):
                    gate.call("Target.closeTarget", {"targetId": target})
            return not _pages(gate)
    except (OSError, DevToolsError, ValueError):
        return False


def _status(url: str) -> Optional[dict[str, object]]:
    """The app's own status from its gate *url* (its ``status`` method), or
    None from a gate that does not answer."""
    try:
        with DevTools(url, _CALL_S) as gate:
            return gate.call("LangAlpha.status")
    except (OSError, DevToolsError, ValueError):
        return None


def front_tab(url: str) -> Optional[str]:
    """The tab the app behind the gate *url* shows, which is the one the person
    sees there, or None when it shows none, does not answer, or is too old to
    follow the engine. Every tab paints, parked out of sight or not, so no page
    can tell it is shown."""
    status = _status(url) or {}
    version, listed = status.get("version"), status.get("tabs")
    # An older app shows the tab it picks whatever the engine does, and moving
    # the engine there would undo the agent's own switches.
    if not isinstance(version, int) or version < _FOLLOWS_ENGINE or not isinstance(listed, list):
        return None
    shown = [tab.get("targetId") for tab in listed if isinstance(tab, dict) and tab.get("active") is True]
    return shown[0] if len(shown) == 1 and isinstance(shown[0], str) else None


# The last gate asked whether it serves video, and its answer, kept in a file:
# a status is a process of its own, and a gate's token is one run's, whose
# version never changes, so the answer holds for its address.
_VIDEO_GATE_FILE = "desktop-video"


def serves_video(url: str) -> bool:
    """Whether the app behind the gate *url* serves the tab it shows as H.264
    video (``desktop_video``), which it encodes itself: no PyAV or screen of
    the runtime's is needed for it. Asked once per gate, since every status
    read and every viewer asks; a Mac with no hardware encoder for it answers
    on the video's own socket."""
    gate = hashlib.sha256(url.encode()).hexdigest()
    with suppress(OSError):
        known, _, answer = state_file(_VIDEO_GATE_FILE).read_text().partition(" ")
        if known == gate and answer in ("0", "1"):
            return answer == "1"
    status = _status(url)
    if status is None:
        return False
    version = status.get("version")
    serving = isinstance(version, int) and version >= _SERVES_VIDEO
    with suppress(OSError):
        write_state(_VIDEO_GATE_FILE, f"{gate} {int(serving)}")
    return serving


def note_closed_for_room(url: str, count: int) -> None:
    """Tell the app behind the gate *url* that *count* of its tabs were closed
    to make room, which its own view of the tabs tells the person: it watches
    no stream, which tells everyone else."""
    with suppress(OSError, DevToolsError, ValueError), DevTools(url, _CALL_S) as gate:
        gate.call("LangAlpha.noteClosedForRoom", {"count": count})


def _pages(gate: DevTools) -> list[str]:
    infos = gate.call("Target.getTargets").get("targetInfos")
    return [page for page in map(page_id, infos if isinstance(infos, list) else []) if page]


def _record() -> Optional[tuple[int, int, str]]:
    """The app's record: its pid, the gate's port and address; None for none,
    one of another version, or one the person's own app could not have
    written. Checked on the file as opened, so a link or a file swapped in
    between a check and the read is never what is read."""
    folder = os.environ.get(HELPER_DIR_ENV)
    if not folder:
        return None
    try:
        fd = os.open(Path(folder) / DESKTOP_RECORD, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        return None
    try:
        opened = os.fstat(fd)
        if (
            not stat.S_ISREG(opened.st_mode)
            or opened.st_uid != os.getuid()
            or opened.st_mode & 0o077
            or opened.st_size > _RECORD_MAX
        ):
            return None
        text = os.read(fd, _RECORD_MAX + 1).decode()
    except (OSError, UnicodeDecodeError):
        return None
    finally:
        os.close(fd)
    fields: Dict[str, str] = {}
    for line in text.splitlines():
        name, equals, value = line.partition("=")
        if equals:
            fields[name.strip()] = value.strip()
    pid, port, token = fields.get("pid", ""), fields.get("port", ""), fields.get("token", "")
    if fields.get("version") != _RECORD_VERSION or not (_NUMBER.fullmatch(pid) and _NUMBER.fullmatch(port)):
        return None
    # A pid past ``pid_t`` would have ``os.kill`` raise rather than say no.
    if not _TOKEN.fullmatch(token) or not 0 < int(pid) < 2**31 or not 0 < int(port) < 65536:
        return None
    return int(pid), int(port), f"ws://127.0.0.1:{int(port)}{_GATE_PATH}{token}"


def _alive(pid: int) -> bool:
    """Whether *pid* runs, as the person: another user's is no app of theirs."""
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def _open(app: str) -> None:
    """Ask macOS to start *app* in the background with the gate's flag.

    ``-n`` because ``open`` hands an app already running no arguments without
    it: the new instance hands them to the running one, as a second instance,
    and quits. ``-g`` keeps the app from taking focus.
    """
    try:
        subprocess.run(
            [_OPEN, "-n", "-g", "-a", app, "--args", "--browser-host"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=WAKE_WAIT_S,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        pass


def _digest(url: str) -> str:
    return hashlib.sha256(url.encode()).hexdigest()


def _revision(revision: str) -> int:
    """A save's revision as the app compares them: milliseconds, which a
    JavaScript number holds exactly, where nanoseconds would not."""
    try:
        return int(revision, 16) // 1_000_000
    except ValueError:
        return 0
