"""Where a browser starting now draws: as a window on the machine's screen, on
a screen of its own no one sees, or headless.

Only a person's own Mac has a screen it can draw on, and only from a login in
the person's desktop, as the helper's is: a cloud computer has no screen, and a
login over the Mac's own SSH runs outside the desktop. Like the live view's
quality, the choice is the computer's, and an open browser keeps the way it
started (``launch``).

Elsewhere Chrome runs headed on a private virtual screen the engine starts
(Xvfb) wherever one can run. Headless Chrome names itself in its user agent,
and sites such as Google refuse to sign a person in to a browser that does; a
headed one is the same Chrome a person would run. Xvfb comes with the image's
browser dependencies; a machine without it, or a Mac, runs headless. Only the
person can install it on a Linux machine of their own, which takes root, so the
Browser tab shows them the command (``missing_xvfb``), and the browser takes
the screen at its next start.
"""

from __future__ import annotations

import shutil
import subprocess
import sys

from . import choices, host
from .protocol import VIRTUAL_SCREEN, XvfbInstaller

#: What ``launchctl managername`` says inside the person's desktop.
_DESKTOP = "Aqua"
#: Each package manager by its command, in the order asked: Fedora keeps
#: ``yum`` beside ``dnf``.
_INSTALLERS: tuple[tuple[str, XvfbInstaller], ...] = (
    ("apt-get", "apt"),
    ("dnf", "dnf"),
    ("yum", "yum"),
    ("zypper", "zypper"),
    ("pacman", "pacman"),
    ("apk", "apk"),
)


def chosen() -> bool:
    """Whether a browser starting now shows a window: chosen, and possible here."""
    held = choices.held()
    return bool(held and held.window) and can_show()


def on_own_screen() -> bool:
    """Whether a browser starting now runs headed on a virtual screen of its
    own: on Linux, where the engine can start one, unless it shows a window,
    which is headed already."""
    return sys.platform.startswith("linux") and shutil.which(VIRTUAL_SCREEN) is not None and not chosen()


def missing_xvfb(own: bool) -> XvfbInstaller | None:
    """What would install Xvfb on a Linux machine of the person's own (*own*)
    without it, by the package manager it has; None where it is there, or is
    not the person's to add: an image has it, and a Mac draws on none."""
    if not (own and sys.platform.startswith("linux")) or shutil.which(VIRTUAL_SCREEN):
        return None
    return next((name for command, name in _INSTALLERS if shutil.which(command)), "other")


def can_show() -> bool:
    return sys.platform == "darwin" and host.current().own and _in_desktop()


def _in_desktop() -> bool:
    try:
        named = subprocess.run(
            ["launchctl", "managername"], capture_output=True, text=True, timeout=5
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return False
    return named == _DESKTOP
