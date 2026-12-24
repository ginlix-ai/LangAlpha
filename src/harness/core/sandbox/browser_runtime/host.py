"""Which engine, Chrome and ports this machine's browser uses.

A cloud computer's image installs the engine and Chrome at fixed paths, and the
ports the runtime listens on are its alone (``protocol``). A person's own
machine has neither: ``install`` puts the engine under the machine's state,
picks a Chrome-family browser already there, and picks ports, and records them
here. Without that record the machine is a cloud computer.
"""

from __future__ import annotations

import os
import sys
import time
from dataclasses import dataclass

from .protocol import (
    BRIDGE_PORT,
    CHROME_BIN,
    CHROME_POLICY_FILE,
    ENGINE_BIN,
    PROXY_PORT,
    SERVICE_PORTS,
    STREAM_PORT,
    read_record,
    state_file,
    write_record,
)

_FILE = "host"
#: Named to every command by the helper of a Mac that runs the desktop app:
#: the helper's folder, where the app records its gate (``desktop_host``), and
#: the app itself.
HELPER_DIR_ENV = "LANGALPHA_HELPER_DIR"
DESKTOP_APP_ENV = "LANGALPHA_DESKTOP_APP"
#: The app's record of its gate, in the helper's folder.
DESKTOP_RECORD = "browser-host"
#: When a wake of the app last found no record, and how long until the next
#: is tried: an app without the feature never writes one, and each command
#: would wait for it.
DESKTOP_WAKE_FAILED = "desktop-wake-failed"
DESKTOP_WAKE_RETRY_S = 10 * 60


@dataclass(frozen=True)
class Host:
    """``chrome`` is what a browser the engine starts runs as, its first
    argument, and ``executable`` what the engine is told to start, which runs
    it: the same file, except on a Mac, where a launcher keeps the keychain."""

    own: bool = False
    engine: str = ENGINE_BIN
    chrome: str = CHROME_BIN
    executable: str = CHROME_BIN
    stream_port: int = STREAM_PORT
    bridge_port: int = BRIDGE_PORT
    proxy_port: int = PROXY_PORT

    def ready(self) -> bool:
        """Whether the engine is here and a browser for it: a tool update can
        install the engine where the Chrome it links is missing, and a Mac whose
        desktop app hosts the browser needs no Chrome. On a cloud computer, also
        the managed policy, which a tool update that failed on it alone would
        leave missing: no browser starts without it."""
        return (
            os.access(self.engine, os.X_OK)
            and (os.access(self.chrome, os.X_OK) or self.app_hosts())
            and (self.own or os.path.isfile(CHROME_POLICY_FILE))
        )

    @property
    def desktop_app(self) -> str | None:
        """The desktop app that hosts the browser, on a Mac of the person's own
        whose helper names the app and its folder; None anywhere else."""
        app = os.environ.get(DESKTOP_APP_ENV)
        if self.own and _on_mac() and os.environ.get(HELPER_DIR_ENV) and app and os.path.isdir(app):
            return app
        return None

    def app_hosts(self) -> bool:
        """Whether the desktop app can host a browser now: no wake lately failed
        to bring one up, or the app has recorded a gate since that answers.
        Naming the app alone does not say so, since an app without the feature
        never records one, and a record alone does not either: one that crashed
        leaves its record behind."""
        if self.desktop_app is None:
            return False
        if not desktop_wake_failed_lately():
            return True
        from . import desktop_host

        return desktop_host.found() is not None

    @property
    def bridge_address(self) -> str:
        """Where the bridge listens. A cloud computer's preview reaches it from
        outside the machine. A person's own machine is reached by an SSH login
        or its tunnel, both of which arrive on loopback, so nothing else on
        their network can."""
        return "127.0.0.1" if self.own else "0.0.0.0"

    @property
    def proxy_url(self) -> str:
        """The proxy every browser of this runtime's goes through, which its
        arguments name, telling it from another runtime's on the same machine."""
        return f"http://127.0.0.1:{self.proxy_port}"

    @property
    def service_ports(self) -> frozenset[int]:
        """The ports on this machine the browser must not reach."""
        ours = {self.stream_port, self.bridge_port, self.proxy_port}
        return frozenset(ours if self.own else ours.union(SERVICE_PORTS))


def current() -> Host:
    """The recorded host, or the cloud image's."""
    # Every field or none: a record short of one would mix a person's machine
    # with the image's engine, Chrome or ports.
    return read_record(_FILE, Host, exact=True) or Host()


def record(host: Host) -> None:
    write_record(_FILE, host)


def desktop_wake_failed_lately() -> bool:
    try:
        at = float(state_file(DESKTOP_WAKE_FAILED).read_text())
    except (OSError, ValueError):
        return False
    return 0 <= time.time() - at < DESKTOP_WAKE_RETRY_S


def _on_mac() -> bool:
    return sys.platform == "darwin"
