"""Set the browser up on a person's own machine, which no image prepared.

The engine is downloaded for the machine's platform and checked against the
release's digest. Chrome is the person's own Chrome-family browser where they
have one, started on a profile of the runtime's, so nothing of their everyday
browsing is touched. Where they have none, Chrome for Testing is downloaded
only when they ask (``install chrome``), being several hundred MB. The
runtime's ports are picked once, so its daemons and the browser always agree on
them, from a range no system hands out on its own. On Linux the video's encoder
(``video``) follows in the background: the toolset's own PyAV wheel, put into
this Python's environment as the toolset puts it into an image's
(``video_wheel``).
"""

from __future__ import annotations

import glob
import hashlib
import os
import platform
import random
import re
import shlex
import socket
import subprocess
import sys
import sysconfig
import tempfile
import urllib.request
from pathlib import Path

from . import care, daemon, hold, host
from .browsers import BROWSERS
from .host import Host
from .protocol import (
    INSTALL_LOCK,
    VIDEO_UNIT,
    EngineRelease,
    InstallRefusal,
    engine_release,
    locked,
    state_file,
    toolset_runtime,
    write_state,
)

_ENGINE_DIR = "engine"
_DOWNLOAD_TIMEOUT_S = 120
_CHROME_DOWNLOAD_TIMEOUT_S = 900
#: Below every system's own range for outgoing connections (Linux from 32768,
#: a Mac from 49152), so none is handed out to a connection meanwhile.
_PORT_RANGE = (20000, 29999)
_PORT_TRIES = 200
#: What the Mac launcher is called, in the machine's state.
_LAUNCHER = "chrome"
_LOG = "install.log"
_VIDEO_LOG = "video-install.log"
#: Where the video's wheel unpacks, in the environment whose Python takes it,
#: so every computer on one login shares it and it goes with that environment.
_WHEEL_ROOT = "langalpha-toolset"

# Where the engine's own ``install`` puts Chrome for Testing: the archive's
# top folder dropped, under ``chrome-<version>``, or kept, as older engines did.
_TESTING_BROWSERS = (
    "chrome-*/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing",
    "chrome-*/chrome",
    "*/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing",
    "*/chrome-mac-x64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing",
    "*/chrome-linux64/chrome",
)


def install(*, chrome: bool = False) -> dict[str, object]:
    """Set up the engine, find a browser and pick ports, then record them.
    With *chrome*, download Chrome for Testing first where none is found.

    Answers whether the browser is ready, and the browser it uses or None.
    Nothing is recorded until the engine is in place, so a failed download
    leaves the machine as it was. One install at a time: another waits.
    """
    with locked(INSTALL_LOCK):
        return _install(chrome)


def get_chrome() -> None:
    """Start downloading Chrome for Testing, on its own, since it takes
    minutes; ``installing`` says when it is done.

    Always started, since an install under way may be the setup an acquire
    began, which downloads nothing: this one waits for it, and finds Chrome
    already there after another that downloaded it.
    """
    daemon.detach("install", "chrome", "--wait", log=_LOG)


def _install(chrome: bool) -> dict[str, object]:
    name = platform_name()
    release = engine_release(name) if name else None
    if release is None:
        return _answer(None, "unsupported")
    try:
        engine = _engine(release)
    except (OSError, ValueError):
        return _answer(None, "engine")
    found = find_chrome()
    if found is None and chrome:
        _download_chrome(engine)
        found = find_chrome()
    with care.admitted() as seen:
        before = host.current()
        try:
            ports = _ports(seen, before)
        except OSError:
            return _answer(found, "ports")
        after = Host(
            own=True,
            engine=engine,
            chrome=found or "",
            executable=_executable(found) if found else "",
            stream_port=ports[0],
            bridge_port=ports[1],
            proxy_port=ports[2],
        )
        if after != before and before.own:
            # What runs was started on the old record, which nothing would know
            # it by once it changes. A person's navigation runs the engine
            # outside admission, so it is waited for, in the gate's own order,
            # and what runs read again after the wait.
            with hold.navigating():
                seen.reread().end_all()
                host.record(after)
        else:
            host.record(after)
        _drop_older_engines(engine)
    if not _video_current():
        daemon.detach("install", "video", log=_VIDEO_LOG)
    # A Mac whose app hosts the browser needs a Chrome only for Google's sign-in,
    # which the app opens itself.
    return _answer(found, None if found or after.app_hosts() else "no_chrome")


def video_wheel() -> tuple[str, object] | None:
    """Where the video's wheel converges, and the toolset table of it alone,
    exposed in this Python's site-packages; None where it would not run here.

    The wheel is a cloud computer's, so only Linux on a C library as new as
    its build's, and a Python at least its ABI's. It goes only into an
    environment of its own, as a machine's install makes, never a system
    Python's.
    """
    if not sys.platform.startswith("linux") or sys.prefix == sys.base_prefix:
        return None
    units = toolset_runtime("units")
    table = units.load()
    unit = next((u for u in table.units if u["name"] == VIDEO_UNIT), None)
    release = unit["platforms"].get(platform_name() or "") if unit else None
    if release is None or not _wheel_runs(os.path.basename(release["url"])):
        return None
    site = sysconfig.get_paths()["purelib"]
    exposed = dict(unit, expose=[os.path.join(site, os.path.basename(path)) for path in unit["expose"]])
    return os.path.join(sys.prefix, _WHEEL_ROOT), units.Table(table.revision, (exposed,))


def get_video() -> dict[str, object]:
    """Converge the video's wheel (``video_wheel``); what the toolset answers,
    or nothing to do. Its own lock, so a person's install never waits on it."""
    found = video_wheel()
    if found is None:
        return {"done": False}
    root, table = found
    answer = toolset_runtime("converge").converge(root, table)
    return {"done": not answer.failed, "units": {**answer.units, **answer.failures}}


def _video_current() -> bool:
    """Whether the video's wheel is in place, or has no place here: read
    before starting a converge that would only find so."""
    try:
        found = video_wheel()
        if found is None:
            return True
        root, table = found
        (unit,) = table.units
        held = toolset_runtime("converge").read_state(root)["units"].get(unit["name"])
        pinned = toolset_runtime("units").pin(unit)
    except (ImportError, OSError, ValueError, LookupError):
        # A table this runtime cannot read: nothing a converge could do either.
        return True
    return held == pinned and all(os.path.isfile(path) for path in unit["expose"])


def _wheel_runs(name: str) -> bool:
    """Whether wheel *name* loads here, by its tags: a ``manylinux_X_Y`` build
    on glibc X.Y or later, and a ``cp3N-abi3`` one on Python 3.N or later."""
    glibc = re.search(r"manylinux_(\d+)_(\d+)", name)
    if glibc:
        libc, version = platform.libc_ver()
        try:
            have = tuple(int(part) for part in version.split(".")[:2])
        except ValueError:
            return False
        if libc != "glibc" or have < (int(glibc[1]), int(glibc[2])):
            return False
    abi = re.search(r"-cp3(\d+)-abi3-", name)
    return not abi or sys.version_info[:2] >= (3, int(abi[1]))


def _answer(chrome: str | None, refused: InstallRefusal | None) -> dict[str, object]:
    return {"done": refused is None, "reason": refused, "chrome": chrome}


def platform_name() -> str | None:
    """This machine's platform, as the engine's release names it."""
    system = {"darwin": "darwin", "linux": "linux"}.get(sys.platform)
    machine = {"x86_64": "x64", "amd64": "x64", "arm64": "arm64", "aarch64": "arm64"}.get(
        platform.machine().lower()
    )
    return f"{system}-{machine}" if system and machine else None


def _engine(release: EngineRelease) -> str:
    """The engine of *release*, downloaded when it is not already here."""
    folder = state_file(_ENGINE_DIR)
    # Named by the digest as well, so a release pinned anew under one version
    # is downloaded rather than taken for the one already here.
    target = folder / f"agent-browser-{release.version}-{release.sha256[:12]}"
    if os.access(target, os.X_OK):
        return os.path.realpath(target)
    folder.mkdir(parents=True, exist_ok=True)
    url = release.url
    fd, partial = tempfile.mkstemp(dir=folder, prefix=".download-")
    try:
        digest = hashlib.sha256()
        with os.fdopen(fd, "wb") as out, urllib.request.urlopen(url, timeout=_DOWNLOAD_TIMEOUT_S) as response:
            while chunk := response.read(1 << 20):
                digest.update(chunk)
                out.write(chunk)
        if digest.hexdigest() != release.sha256:
            raise ValueError(f"the engine downloaded from {url} is not the release's")
        os.chmod(partial, 0o755)
        os.replace(partial, target)
    finally:
        Path(partial).unlink(missing_ok=True)
    return os.path.realpath(target)


def _drop_older_engines(engine: str) -> None:
    """Remove every engine but *engine*. Only once what an older one runs has
    ended: the host record names the new one, so nothing would know an older
    one's processes as the engine's to end."""
    for older in state_file(_ENGINE_DIR).glob("agent-browser-*"):
        if os.path.realpath(older) != engine:
            older.unlink(missing_ok=True)


def find_chrome() -> str | None:
    """The Chrome-family browser this machine has, its own before Chrome for
    Testing, by the path its process runs from."""
    if sys.platform == "darwin":
        homes = ("/Applications", os.path.expanduser("~/Applications"))
        apps = [b.mac_app for b in BROWSERS if b.mac_app]
        candidates = [os.path.join(home, app) for app in apps for home in homes]
    else:
        candidates = [binary for b in BROWSERS for binary in b.linux_binaries]
    browsers = os.path.expanduser("~/.agent-browser/browsers")
    for pattern in _TESTING_BROWSERS:
        candidates.extend(sorted(glob.glob(os.path.join(glob.escape(browsers), pattern)), reverse=True))
    for candidate in candidates:
        if os.access(candidate, os.X_OK) and not os.path.realpath(candidate).startswith("/snap/"):
            # A snap's browser cannot open a profile in a hidden folder.
            return os.path.realpath(candidate)
    return None


def _executable(chrome: str) -> str:
    """What the engine is told to start for *chrome*.

    The engine starts any profile of its own with Chrome's mock keychain, under
    which a Mac's Chrome keeps sign-ins with a key every copy of Chrome shares.
    A launcher drops that, so they are kept as the person's own browser keeps
    theirs. Elsewhere the browser runs as it is.
    """
    if sys.platform != "darwin":
        return chrome
    write_state(
        _LAUNCHER,
        "#!/bin/sh\n"
        "# Starts the browser for the engine without its mock keychain (install.py).\n"
        "for arg; do\n"
        "  shift\n"
        '  [ "$arg" = --use-mock-keychain ] || set -- "$@" "$arg"\n'
        "done\n"
        f'exec {shlex.quote(chrome)} "$@"\n',
        mode=0o700,
    )
    return str(state_file(_LAUNCHER))


def _download_chrome(engine: str) -> None:
    """Chrome for Testing, by the engine's own ``install``, which puts it where
    ``find_chrome`` looks."""
    try:
        subprocess.run(
            [engine, "install"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            cwd="/",
            timeout=_CHROME_DOWNLOAD_TIMEOUT_S,
        )
    except (OSError, subprocess.SubprocessError):
        pass


def _ports(seen: care.Look, before: Host) -> tuple[int, int, int]:
    """The recorded ports, or three free ones once another program took one.

    A person's machine runs servers of its own, and one may take a port while
    the browser is closed; whatever listens there would pass for the stream,
    the bridge or the proxy, and get the browser's traffic. While a browser
    runs or starts the ports are its own, and are kept.
    """
    if not before.own:
        return _free_ports()
    recorded = (before.stream_port, before.bridge_port, before.proxy_port)
    if seen.daemons() or seen.browsers() or seen.busy():
        return recorded
    # Idle without a stream, and they would hold the ports being checked.
    seen.close(seen.services())
    # What a start takes for its own is what answers on loopback; a port its
    # last listener left in TIME_WAIT binds for the runtime's servers as before.
    return recorded if not any(daemon.listening(port) for port in recorded) else _free_ports()


def _free_ports() -> tuple[int, int, int]:
    """Three ports nothing on this machine listens on now."""
    chosen: list[int] = []
    for _ in range(_PORT_TRIES):
        port = random.randint(*_PORT_RANGE)
        if port not in chosen and _free(port):
            chosen.append(port)
            if len(chosen) == 3:
                return chosen[0], chosen[1], chosen[2]
    raise OSError("no free ports for the browser")


def _free(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        try:
            probe.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True
