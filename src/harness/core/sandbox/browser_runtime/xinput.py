"""A person's pointer on the runtime's screen, through the X server.

Input sent over DevTools reaches the page and nothing else, so what Chrome draws
over the page itself, a sign-in prompt or a ``<select>``'s list, takes no click
from it. The video shows those, read off the screen, so its viewer's pointer
goes where a mouse would, as XTest's fake input. The images carry no libXtst,
and XTest is one request, so this speaks the protocol itself (``xclient``).
"""

from __future__ import annotations

import logging
import struct

from . import screen
from .xclient import XClient
from .xclient import XError as XInputError

_log = logging.getLogger(__name__)
_FAKE_INPUT = 2
_KEY_PRESS, _KEY_RELEASE, _BUTTON_PRESS, _BUTTON_RELEASE, _MOTION = 2, 3, 4, 5, 6
BUTTONS = {"left": 1, "middle": 2, "right": 3, "back": 8, "forward": 9}
# DevTools' modifier bits, and the keys of the screen's default keymap that hold them.
_MODIFIER_KEYS = ((1, 64), (2, 37), (4, 133), (8, 50))  # Alt, Control, Meta, Shift


class Mouse:
    """The screen's pointer for everyone watching it: connected at its first
    use, and given up for good once that fails, after which its callers send
    the mouse another way."""

    def __init__(self, display: str) -> None:
        self._display = display
        self._pointer: Pointer | None = None
        self._failed = False
        # Buttons pressed and not yet released: the X server holds them down
        # until told, whoever pressed them has gone.
        self._down: set[str] = set()

    def act(self, x: int, y: int, button: str | None = None, pressed: bool = False, modifiers: int = 0) -> bool:
        """Move to (*x*, *y*) on the screen, then press or release *button*
        when one is named; False where the pointer cannot be had."""
        if self._failed:
            return False
        try:
            if self._pointer is None:
                self._pointer = Pointer(self._display)
            self._pointer.move(x, y)
            if button is not None:
                self._pointer.button(button, pressed, modifiers)
                if pressed:
                    self._down.add(button)
                else:
                    self._down.discard(button)
        except XInputError as e:
            _log.warning("the screen's pointer is gone: %s", e)
            self.close()
            self._failed = True
            return False
        return True

    @property
    def pressing(self) -> bool:
        """Whether a button is down on the screen."""
        return bool(self._down)

    def let_go(self) -> None:
        """Release every button still down, as a viewer that pressed one and
        went before releasing it would otherwise leave the page dragging."""
        down, self._down = self._down, set()
        if self._pointer is None:
            return
        try:
            for button in down:
                self._pointer.button(button, False)
        except XInputError as e:
            _log.warning("the screen's pointer is gone: %s", e)

    def close(self) -> None:
        self.let_go()
        if self._pointer is not None:
            self._pointer.close()
            self._pointer = None


class Pointer(XClient):
    """One connection to *display*, holding the screen's cookie."""

    def __init__(self, display: str) -> None:
        super().__init__(display, b"XTEST")

    def move(self, x: int, y: int) -> None:
        self._fake(_MOTION, 0, x, y)

    def button(self, name: str, pressed: bool, modifiers: int = 0) -> None:
        """Press or release button *name*, with DevTools' *modifiers* held
        across it, as the keyboard's own path never tells the X server of them."""
        detail = BUTTONS.get(name)
        if detail is None:
            return
        keys = [key for bit, key in _MODIFIER_KEYS if modifiers & bit]
        for key in keys:
            self._fake(_KEY_PRESS, key)
        self._fake(_BUTTON_PRESS if pressed else _BUTTON_RELEASE, detail)
        for key in reversed(keys):
            self._fake(_KEY_RELEASE, key)

    def sync(self) -> None:
        """Wait for the server to process a final release before disconnect.
        Closing immediately can leave XTEST requests unread on the socket."""
        try:
            self._request(struct.pack("<BBH", 43, 0, 1))  # GetInputFocus
            if self._read(32)[0] != 1:
                raise XInputError("the screen refused the pointer request")
        except OSError as e:
            raise XInputError(str(e)) from e

    def _fake(self, kind: int, detail: int, x: int = 0, y: int = 0) -> None:
        request = struct.pack(
            "<BBHBBHIIIIhhIHBB",
            self._opcode, _FAKE_INPUT, 9, kind, detail, 0, 0, self._root if kind == _MOTION else 0,
            0, 0, x, y, 0, 0, 0, 0,
        )
        try:
            # Input events have no replies. An error the server
            # sends back is drained so its buffer cannot fill. Check readiness
            # first: a socket with a timeout waits that long in recv for data.
            while screen.readable(self._sock.fileno(), 0):
                if not self._sock.recv(4096):
                    raise XInputError("the X server closed the connection")
        except OSError as e:
            raise XInputError(str(e)) from e
        try:
            # Blocking, up to the socket's timeout: a server busy for a moment
            # takes the request late rather than lose the pointer for good.
            self._sock.sendall(request)
        except OSError as e:
            raise XInputError(str(e)) from e
