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
import json
import os
import random
import shlex
import socket
import subprocess
import sys
import sysconfig
import tempfile
import time
import urllib.request
from pathlib import Path
from typing import TYPE_CHECKING

from . import care, daemon, hold, host
from .browsers import BROWSERS
from .host import Host
from .protocol import (
    INSTALL_LOCK,
    INSTALL_PENDING,
    VIDEO_UNIT,
    EngineRelease,
    InstallRefusal,
    engine_release,
    locked,
    state_file,
    toolset_runtime,
    write_state,
)

if TYPE_CHECKING:
    from ..toolset_runtime.units import Table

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
#: so every computer on that runtime shares it and it goes with that environment.
_WHEEL_ROOT = "langalpha-toolset"
#: When the video's last converge started, and into which environment, and how
#: long that holds the next off: counted from the start, so a converge under
#: way, or one that died without a word (out of memory, the machine asleep),
#: holds it off as one that failed does. One into another environment holds
#: nothing off: a computer that moved to another runtime has no wheel in it yet.
_VIDEO_TRIED = "video-tried"
_VIDEO_RETRY_S = 3600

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
        if chrome:
            state_file(INSTALL_PENDING).unlink(missing_ok=True)
        return _install(chrome)


def get_chrome() -> None:
    """Start downloading Chrome for Testing, on its own, since it takes
    minutes; ``installing`` says when it is done.

    Always started, since an install under way may be the setup an acquire
    began, which downloads nothing: this one waits for it, and finds Chrome
    already there after another that downloaded it.
    """
    write_state(INSTALL_PENDING, "")
    try:
        daemon.detach("install", "chrome", "--wait", log=_LOG)
    except BaseException:
        state_file(INSTALL_PENDING).unlink(missing_ok=True)
        raise


def _install(chrome: bool) -> dict[str, object]:
    name = toolset_runtime("converge").platform_name()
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
    if found:
        start_video()
    # A Mac whose app hosts the browser needs a Chrome only for Google's sign-in,
    # which the app opens itself.
    return _answer(found, None if found or after.app_hosts() else "no_chrome")


def video_wheel() -> tuple[str, Table] | None:
    """Where the video's wheel converges, and the toolset table of it alone,
    exposed in this Python's site-packages; None where it would not run here.

    The wheel is a cloud computer's, so only Linux, on a C library and Python
    its tags allow (the toolset's ``wheel_runs``). It goes only into an environment of its
    own, as a machine's install makes, never a system Python's.
    """
    if not sys.platform.startswith("linux") or sys.prefix == sys.base_prefix:
        return None
    units, converge = toolset_runtime("units"), toolset_runtime("converge")
    table = units.load()
    unit = next((u for u in table.units if u["name"] == VIDEO_UNIT), None)
    release = unit["platforms"].get(converge.platform_name() or "") if unit else None
    if release is None or not converge.wheel_runs(release):
        return None
    site = sysconfig.get_paths()["purelib"]
    exposed = dict(unit, expose=[os.path.join(site, os.path.basename(path)) for path in unit["expose"]])
    alone = units.validate({"schema": units.SCHEMA, "revision": table.revision, "units": [exposed]})
    return os.path.join(sys.prefix, _WHEEL_ROOT), alone


def get_video() -> dict[str, object]:
    """Converge the video's wheel (``video_wheel``) and answer what the
    converge does; no units where it has no place here. Its own lock, so a
    person's install never waits on it."""
    found = video_wheel()
    if found is None:
        return {"units": {}}
    return json.loads(toolset_runtime("converge").converge(*found).to_json())


def start_video() -> None:
    """Start the video's converge in the background where it is due, noting
    when, so neither a second setup nor the next browser starts another. A
    toolset table it cannot read, or a log or note it cannot write, leaves
    the browser to its frames."""
    try:
        due = _video_due()
    except (OSError, ValueError):
        return
    if not due:
        return
    try:
        write_state(_VIDEO_TRIED, f"{time.time()} {sys.prefix}")
        daemon.detach("install", "video", log=_VIDEO_LOG)
    except OSError:
        # The frames need none of it: a setup or a bridge carries on without.
        pass


def requirements(*, chrome: bool = False) -> dict[str, str]:
    """Offer only usable, missing artifacts by their exact release digest."""
    converge = toolset_runtime("converge")
    platform = converge.platform_name()
    if not platform:
        return {}
    needs = {}
    release = engine_release(platform)
    if release and not _installed_engine(_target(release), release):
        needs["agent-browser"] = release.sha256
    if (chrome or find_chrome()) and _video_due():
        wheel = video_wheel()
        if wheel:
            needs[VIDEO_UNIT] = wheel[1].units[0]["platforms"][platform]["sha256"]
    return needs


def _video_due() -> bool:
    """Whether an install starts the video's converge: its wheel has a place
    here and is not in it, and none started within ``_VIDEO_RETRY_S``, which
    on a lasting cause (a firewall that blocks the release host) would
    download it again on every acquire."""
    found = video_wheel()
    if found is None or toolset_runtime("converge").current(found[0], found[1].units[0]):
        return False
    try:
        tried_at, _, prefix = state_file(_VIDEO_TRIED).read_text().partition(" ")
        if prefix != sys.prefix:
            return True
        return time.time() - float(tried_at) >= _VIDEO_RETRY_S
    except (OSError, ValueError):
        return True


def _answer(chrome: str | None, refused: InstallRefusal | None) -> dict[str, object]:
    return {"done": refused is None, "reason": refused, "chrome": chrome}


def _target(release: EngineRelease) -> Path:
    return state_file(_ENGINE_DIR) / f"agent-browser-{release.version}-{release.sha256[:12]}"


def _installed_engine(target: Path, release: EngineRelease) -> bool:
    return os.access(target, os.X_OK) and toolset_runtime("converge").verified_file(
        str(target), {"sha256": release.sha256}
    )


def _engine(release: EngineRelease) -> str:
    """The engine of *release*, downloaded when it is not already here."""
    target = _target(release)
    if _installed_engine(target, release):
        return os.path.realpath(target)
    folder = target.parent
    folder.mkdir(parents=True, exist_ok=True)
    url = release.url
    fd, partial = tempfile.mkstemp(dir=folder, prefix=".download-")
    try:
        digest = hashlib.sha256()
        cached = toolset_runtime("converge").cached_release({"sha256": release.sha256}, ".bin")
        with os.fdopen(fd, "wb") as out, (
            open(cached, "rb") if cached else urllib.request.urlopen(url, timeout=_DOWNLOAD_TIMEOUT_S)
        ) as response:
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
        # Full may already have a Playwright browser. Only use full builds.
        for cache in (os.environ.get("PLAYWRIGHT_BROWSERS_PATH", ""), os.path.expanduser("~/.cache/ms-playwright")):
            if not os.path.isabs(cache):
                continue
            for folder in ("chrome-linux64", "chrome-linux", "chrome-linux-arm64"):
                pattern = os.path.join(glob.escape(cache), "chromium-*", folder, "chrome")
                # SSH can put a forwarding script where Playwright expects
                # Chromium. It is executable even when there is no browser.
                candidates.extend(
                    path for path in sorted(glob.glob(pattern), reverse=True)
                    if not (Path(path).parents[1] / ".langalpha-launcher").exists()
                )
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


def installation_status() -> str:
    """A browser can be executable on a bare Linux host but lack shared libraries."""
    current = host.current()
    if not current.ready():
        return "missing"
    if sys.platform == "linux":
        try:
            subprocess.run(
                [current.chrome, "--version"], check=True, timeout=5,
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
        except (OSError, subprocess.SubprocessError):
            return "unusable"
    return "ready"


def _download_chrome(engine: str) -> None:
    """Only on explicit request. The pinned engine refuses Linux ARM64,
    where Playwright ships a native browser. Keep its CLI out of the venv."""
    command = [engine, "install"]
    if toolset_runtime("converge").platform_name() == "linux-arm64":
        command = [
            "uvx", "--python", sys.executable, "playwright@1.64.0",
            "install", "--no-shell", "chromium",
        ]
    try:
        subprocess.run(
            command,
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
