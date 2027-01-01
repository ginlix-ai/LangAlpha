"""Starting, replacing and stopping the daemon that serves the mount, and the
root-only files it keeps."""

from __future__ import annotations

import contextlib
import ctypes
import fcntl
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from .links import swap_link
from .protocol import GENERATIONS, MOUNT, MountError

START_TIMEOUT_S = 10

_PACKAGE_DIR = os.path.dirname(os.path.abspath(__file__))


def package_files() -> list[tuple[str, bytes]]:
    """The package's own files, which are what a machine is shipped."""
    files = []
    for name in sorted(os.listdir(_PACKAGE_DIR)):
        if name.endswith(".py"):
            with open(os.path.join(_PACKAGE_DIR, name), "rb") as f:
                files.append((name, f.read()))
    return files


def version_of(files: Iterable[tuple[str, bytes]]) -> str:
    """The version a package of *files* is kept under on a machine."""
    digest = hashlib.sha256()
    for name, data in files:
        digest.update(name.encode() + b"\0" + data)
    return digest.hexdigest()[:16]


def code_version() -> str:
    """What a running daemon is compared against, so a shipped change restarts it."""
    return version_of(package_files())


def code_manifest() -> dict[str, str]:
    """Each file's digest, which ``boot`` checks the shipped copy against."""
    return {name: hashlib.sha256(data).hexdigest() for name, data in package_files()}


@dataclass(frozen=True)
class Paths:
    #: The link every served path goes through.
    mount: str = MOUNT
    #: Each start mounts a fresh directory here and repoints ``mount`` at it,
    #: so a restart never touches the links. A generation is a small tmpfs
    #: with the daemon's mount inside it: Sysbox refuses to unmount a FUSE
    #: mount made inside the sandbox (it answers ENOENT) but not the tmpfs,
    #: and a lazy unmount of the tmpfs takes the FUSE mount with it.
    generations: str = GENERATIONS
    #: The token, the state naming the links root may remove, the lock and
    #: the log: root's alone. In a directory the sandbox's own user can
    #: write, a planted symlink or a forged state file would turn the
    #: daemon's root operations into theirs.
    private: str = "/var/lib/livefs"

    @property
    def config(self) -> str:
        return os.path.join(self.private, "config.json")

    @property
    def state(self) -> str:
        return os.path.join(self.private, "state.json")

    @property
    def log(self) -> str:
        return os.path.join(self.private, "log")

    @property
    def code(self) -> str:
        return os.path.join(self.private, "code")


# --- the mount table ----------------------------------------------------


def _unescape(field: str) -> str:
    """/proc/self/mounts writes space, tab, newline and backslash as octal."""
    for code, char in (("\\040", " "), ("\\011", "\t"), ("\\012", "\n"), ("\\134", "\\")):
        field = field.replace(code, char)
    return field


def _mounts() -> list[str]:
    with open("/proc/self/mounts") as f:
        return [
            _unescape(fields[1]) for fields in (line.split() for line in f) if len(fields) >= 2
        ]


def mounted(path: str) -> bool:
    return os.path.realpath(path) in _mounts()


def healthy(path: str) -> bool:
    """Mounted and answering: a dead daemon leaves a mount that errors ENOTCONN."""
    if not mounted(path):
        return False
    try:
        os.stat(path)
    except OSError:
        return False
    return True


def answering(path: str) -> bool:
    """Healthy, and its daemon still answers: the kernel answers a stat of a
    dead mount's root from its attribute cache, but opening the folder always
    asks the daemon."""
    if not healthy(path):
        return False
    try:
        os.close(os.open(path, os.O_RDONLY | os.O_DIRECTORY))
    except OSError:
        return False
    return True


# --- libfuse ------------------------------------------------------------

# Version 3 only, found by this name and installed as the fuse3 package: the
# save rules rely on its open carrying O_TRUNC.
LIBFUSE = "fuse3"
#: Tried first: ``find_library`` runs ``ldconfig -p`` to answer.
_SONAMES = ("libfuse3.so.3", "libfuse3.so.4", "libfuse3.so")

_INSTALL_RETRY_S = 600
_APT_LOCK_WAIT = "-o DPkg::Lock::Timeout=120"


def libfuse() -> str | None:
    """What loads libfuse 3 here, if anything does."""
    for name in _SONAMES:
        try:
            ctypes.CDLL(name)
        except OSError:
            continue
        return name
    from ctypes.util import find_library

    return find_library(LIBFUSE)


def has_libfuse() -> bool:
    return libfuse() is not None


def use_libfuse3() -> None:
    """Point mfusepy, which loads libfuse on import, at libfuse 3. It
    prefers 2 when both are installed, and 2 truncates in a separate call
    after open, which would make a redirect's empty save look written (see
    ``LiveFS.flush``)."""
    found = libfuse()
    if found in _SONAMES:
        os.environ["FUSE_LIBRARY_PATH"] = found
    else:
        os.environ["FUSE_LIBRARY_NAME"] = LIBFUSE


def unsupported() -> str | None:
    """Why this sandbox cannot mount, answered before a start that would
    only time out."""
    if os.geteuid() != 0:
        return "not running as root"
    if not os.path.exists("/dev/fuse"):
        return "no /dev/fuse"
    return None


def install_libfuse(paths: Paths) -> None:
    """Install libfuse in the background on a sandbox built before its image
    carried it. At most once per retry window, so a sandbox without package
    access is not asked again every turn."""
    marker = os.path.join(paths.private, "install")
    try:
        if time.time() - os.stat(marker).st_mtime < _INSTALL_RETRY_S:
            return
    except OSError:
        pass
    with open(marker, "w") as f:
        f.write(str(os.getpid()))
    log = open(paths.log, "ab")
    # The package lists stay: the sandbox is the user's machine, and its lists
    # may be ones they refreshed. The lock wait lets a package install of
    # theirs finish rather than fail this one for the whole retry window.
    subprocess.Popen(
        [
            "sh",
            "-c",
            f"apt-get {_APT_LOCK_WAIT} update -qq && DEBIAN_FRONTEND=noninteractive"
            f" apt-get {_APT_LOCK_WAIT} install -y -qq --no-install-recommends {LIBFUSE}",
        ],
        stdin=subprocess.DEVNULL,
        stdout=log,
        stderr=log,
        cwd="/",
        start_new_session=True,
        close_fds=True,
    )


# --- root's own files ---------------------------------------------------


@contextlib.contextmanager
def locked(paths: Paths):
    fd = os.open(os.path.join(paths.private, "lock"), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


def read_state(paths: Paths) -> dict:
    try:
        with open(paths.state) as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


def _write_private(path: str, data: bytes) -> None:
    # A name of its own: two writers sharing one would replace each other's.
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), prefix=os.path.basename(path))
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise


def write_state(paths: Paths, state: dict) -> None:
    _write_private(paths.state, json.dumps(state).encode())


def install_config(data: str, paths: Paths) -> str | None:
    """Keep the token the host sent where only root can read it."""
    try:
        config = json.loads(data)
        if not (isinstance(config, dict) and config.get("base_url") and config.get("token")):
            raise ValueError
    except ValueError:
        return "sent config is not a mount config"
    _write_private(paths.config, data.encode())
    return None


def rebase(base_url: str | None, paths: Paths) -> bool:
    """Point the installed config at ``base_url``, keeping its token: the
    server can move while the token it issued still has time left."""
    if not base_url:
        return False
    with open(paths.config) as f:
        config = json.load(f)
    if config.get("base_url") == base_url:
        return False
    _write_private(paths.config, json.dumps({**config, "base_url": base_url}).encode())
    return True


# --- the daemon ---------------------------------------------------------


def _envelop(generation: str) -> str:
    """Make ``generation`` a tmpfs and return where its daemon mounts, inside it."""
    os.makedirs(generation)
    options = "size=4k,mode=0755,nosuid,nodev,noexec"
    made = subprocess.run(
        ["mount", "-t", "tmpfs", "-o", options, "livefs", generation],
        capture_output=True,
        text=True,
    )
    if made.returncode:
        with contextlib.suppress(OSError):
            os.rmdir(generation)
        raise OSError(f"could not mount {generation}: {made.stderr.strip()}")
    served = os.path.join(generation, "fs")
    os.mkdir(served)
    return served


def _detach(generation: str) -> None:
    subprocess.run(["umount", "-l", generation], check=False, capture_output=True)
    with contextlib.suppress(OSError):
        os.rmdir(generation)


def sweep(keep: str, paths: Paths) -> None:
    """Unmount every generation but ``keep``. A replaced daemon exits once
    the requests open against it finish, and a dead one's mount stops
    answering ENOTCONN to walks of the whole tree, like ``df``."""
    try:
        names = os.listdir(paths.generations)
    except OSError:
        return
    live = set(_mounts())
    for name in names:
        path = os.path.join(paths.generations, name)
        if path == keep:
            continue
        if path in live:
            _detach(path)
        else:
            with contextlib.suppress(OSError):
                os.rmdir(path)


def _drop_copies(keep: str, paths: Paths) -> None:
    """Remove the copies of other code (``boot`` makes them); a replaced
    daemon loaded its modules when it started."""
    with contextlib.suppress(OSError):
        for name in os.listdir(paths.code):
            if name.partition(".")[0] != keep:
                shutil.rmtree(os.path.join(paths.code, name), ignore_errors=True)


def point(generation: str, paths: Paths) -> None:
    """Swap the mount link over in one step, so a path through it never dangles."""
    if os.path.isdir(paths.mount) and not os.path.islink(paths.mount):
        os.rmdir(paths.mount)  # an empty directory in the way; anything more is reported
    swap_link(generation, paths.mount)


def current(
    state: dict,
    paths: Paths,
    alive: Callable[[str], bool] = healthy,
    match: Mapping[str, Any] | None = None,
    code: str | None = None,
) -> bool:
    """Whether the daemon serving is the one ``start`` would leave: alive,
    on current code, and started on everything ``match`` names."""
    if not alive(paths.mount) or state.get("code") != (code or code_version()):
        return False
    return all(state.get(key) == value for key, value in (match or {}).items())


def start(
    args,
    state: dict,
    paths: Paths,
    gate: Callable[[], str | None] | None = None,
    serve: str = "serve",
    alive: Callable[[str], bool] = healthy,
    match: Mapping[str, Any] | None = None,
) -> tuple[bool, str | None]:
    """Serve, replacing a daemon that died, runs older code, or was started
    on other values of what ``match`` names. Updates ``state`` on success,
    ``match`` included.

    A new daemon loads while ``gate`` runs and mounts only if it answers
    None; otherwise it exits unmounted, and nothing was started.

    ``serve`` is the package command the daemon runs as (the Drive mount
    is a second daemon from the same package), and ``alive`` the check that
    an existing mount still serves.

    Returns whether a daemon was started, and why it failed if it did.
    """
    code = code_version()
    if current(state, paths, alive, match, code):
        return False, None
    started, problem = _launch(args, paths, gate, serve, code)
    if started and not problem:
        state["code"] = code
        state.update(match or {})
    return started, problem


def _launch(
    args, paths: Paths, gate: Callable[[], str | None] | None, serve: str, code: str
) -> tuple[bool, str | None]:
    """Start a daemon on a fresh generation and point the mount at it."""
    # The copy ``boot`` checked and runs this command from, never the
    # shipped package.
    home = os.path.dirname(_PACKAGE_DIR)
    generation = os.path.join(paths.generations, f"{time.time_ns():x}")
    try:
        served = _envelop(generation)
    except OSError as exc:
        return False, str(exc)
    log = open(paths.log, "ab")
    # -S: no .pth file of the image's Python, a toolset wheel's among them,
    # reaches root's daemon, which imports only the standard library.
    command = [sys.executable, "-S", "-m", __package__, serve, "--root", args.root, "--mount", served]
    if serve == "drive-serve" and getattr(args, "spaces", None):
        command.extend(["--spaces", args.spaces])
    if serve == "drive-serve" and getattr(args, "shared_disk", False):
        command.append("--shared-disk")
    child = subprocess.Popen(
        [*command, "--gated"] if gate else command,
        stdin=subprocess.PIPE if gate else subprocess.DEVNULL,
        stdout=log,
        stderr=log,
        cwd="/",
        env={**os.environ, "PYTHONPATH": home},
        start_new_session=True,
        close_fds=True,
    )
    if gate is not None:
        refused = gate()
        with contextlib.suppress(OSError):
            if not refused:
                child.stdin.write(b"go\n")
            child.stdin.close()
        if refused:
            _detach(generation)
            return False, None
    deadline = time.monotonic() + START_TIMEOUT_S
    while not healthy(served):
        if child.poll() is not None or time.monotonic() > deadline:
            if child.poll() is None:
                child.kill()
            _detach(generation)
            return True, f"the mount did not come up; see {paths.log}"
        time.sleep(0.05)
    try:
        point(served, paths)
    except OSError as exc:
        child.kill()
        _detach(generation)
        return True, f"could not point {paths.mount} at the new mount: {exc}"
    sweep(generation, paths)
    _drop_copies(code, paths)
    return True, None


# --- a start, as both daemons run one -------------------------------------


def prepare(args, paths: Paths, token: Paths) -> tuple[dict | None, bool]:
    """Everything a start does before its own lock: the answer when the mount
    cannot serve yet, and whether the token's server address moved. A new
    token goes in first, so it reaches the sandbox whatever else holds the
    mount back. ``token`` is where the token lives (the Drive's daemon
    uses the file mount's)."""
    reason = unsupported()
    if reason:
        return {"ok": False, "error": MountError.UNSUPPORTED, "reason": reason}, False
    os.makedirs(token.private, mode=0o700, exist_ok=True)
    os.makedirs(paths.private, mode=0o700, exist_ok=True)
    # The token and the address it goes to are written as one pair, under
    # one hold of the lock: another start between the two would leave its
    # token pointed at this start's address.
    with locked(token):
        if args.config:
            problem = install_config(args.config, token)
            if problem:
                return {"ok": False, "error": MountError.BAD_CONFIG, "reason": problem}, False
        if not os.path.exists(token.config):
            return {"ok": False, "error": MountError.NO_CONFIG}, False
        rebased = rebase(args.base_url, token)
    if not has_libfuse():
        install_libfuse(paths)
        return {"ok": False, "error": MountError.INSTALLING, "reason": "installing libfuse"}, False
    return None, rebased


def probing(probe: Callable[[], str | None]) -> Callable[[], str | None]:
    """Run ``probe`` (why the server cannot be reached, if it cannot) beside
    the rest of a start; the call returned waits for its answer. Its request
    is mostly waiting on the network, which a new daemon's start fills."""
    answer: list[str | None] = []

    def run() -> None:
        try:
            answer.append(probe())
        except Exception as exc:  # the config went unreadable mid-probe
            answer.append(f"the probe failed: {exc}")

    thread = threading.Thread(target=run, daemon=True)
    thread.start()

    def result() -> str | None:
        thread.join()
        return answer[0]

    return result


def start_probed(
    args, state: dict, paths: Paths, probe: Callable[[], str | None] | None, **how
) -> tuple[bool, dict | None]:
    """Under the daemon's lock: ``start`` gated on ``probe``. Whether a daemon
    was started, and the answer when the mount does not serve."""
    try:
        started, problem = start(args, state, paths, gate=probe, **how)
    except OSError as exc:
        started, problem = True, str(exc)
    unreachable = probe() if probe else None
    if unreachable:
        return started, {"ok": False, "error": MountError.UNREACHABLE, "reason": unreachable}
    if problem:
        return started, {"ok": False, "error": MountError.START_FAILED, "reason": problem}
    return started, None
