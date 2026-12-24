"""The video hub's source for a browser drawn on the runtime's screen
(``video.Source``): the shown tab's area of the screen, read and encoded
(``encoder``), and the screen's pointer, which a person's mouse moves and
clicks with (``xinput``), so it reaches what Chrome draws over the page too.

The tab shown is Chrome's own visible one, in the window last brought forward,
as each tab's page reports it to the hub."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import TYPE_CHECKING

from . import hold, quality, screen, xinput
from .cdp import Cdp, CdpError
from .encoder import Encoder, Region
from .launch import Launch
from .protocol import RETINA_BY_DEFAULT

if TYPE_CHECKING:
    from .video import Tab

# Mouse events the screen's pointer makes itself.
_POINTER_EVENTS = frozenset({"mouseMoved", "mousePressed", "mouseReleased"})
# The most a window's toolbar takes above its page, in CSS pixels: a tab strip
# and an address bar, with an infobar under them.
_TOOLBAR_MAX = 200
_CALL_S = 5.0
# How often a button held down is checked against the page's lease.
_LEASE_POLL_S = 1.0


class ScreenSource:
    """The shown tab's area of the screen at the launch's display, encoded
    while anyone watches, and the pointer they share."""

    #: Each tab's page reports whether it shows, and its size, which places it.
    reports_pages = True

    def __init__(
        self,
        launched: Launch,
        on_format: Callable[[dict], None],
        on_unit: Callable[[bool, bytes], None],
        on_failed: Callable[[], None],
    ) -> None:
        self.launched = launched
        self._on_format = on_format
        self._on_unit = on_unit
        self._on_failed = on_failed
        self.region: Region | None = None
        self.encoder: Encoder | None = None
        self.mouse = xinput.Mouse(launched.display)
        # The viewer whose press holds the screen's button down, and how many
        # presses the screen has taken.
        self.presser: object | None = None
        self.presses = 0
        self._lease: asyncio.Task | None = None

    def start(self) -> None:
        self._lease = asyncio.get_running_loop().create_task(self._follow_lease())

    def stop(self) -> None:
        if self.encoder is not None:
            self.encoder.stop()
            self.encoder = None
        if self._lease is not None:
            self._lease.cancel()
            self._lease = None
        self.mouse.close()

    def want_key(self) -> None:
        if self.encoder is not None:
            self.encoder.want_key()

    # -- the tab shown ----------------------------------------------------------

    def front(self, tabs: dict[str, Tab]) -> Tab | None:
        visible = [tab for tab in tabs.values() if tab.visible and tab.page]
        if visible:
            return max(visible, key=lambda tab: tab.order)
        # Chrome hides the tab it showed the moment it shows another, which a
        # link opening a tab does before the new one can report: that one is
        # shown, or the view would hold the last picture, named for no page,
        # until a far site answers.
        opening = [tab for tab in tabs.values() if tab.opening]
        return max(opening, key=lambda tab: tab.order, default=None)

    async def locate(self, cdp: Cdp | None, tab: Tab) -> Region | None:
        """Where *tab*'s page is on the screen, or None while that cannot be
        told: its window not filled by the page, or past the screen's edge."""
        # A tab still opening draws in the window the shown tab did, at its size.
        page = tab.page or (self.region.page if tab.opening and self.region else None)
        if cdp is None or page is None:
            return None
        try:
            window = await cdp.call(
                "Browser.getWindowForTarget", {"targetId": tab.target}, timeout=_CALL_S
            )
            bounds = window["bounds"]
            left, top = int(bounds["left"]), int(bounds["top"])
            window_width, window_height = int(bounds["width"]), int(bounds["height"])
        except (CdpError, KeyError, TypeError, ValueError):
            return None
        page_width, page_height = page
        # The page fills the window below Chrome's toolbar, edge to edge: a
        # window it does not fill is one resizing, or a page the agent sized
        # apart from it, and video read from where it would be shows neither.
        if (
            window_width != page_width
            or not 0 <= window_height - page_height <= _TOOLBAR_MAX
        ):
            return None
        on = screen.current()
        if on is None or on.display != self.launched.display:
            # A larger screen started for another launch: this browser's own
            # stays up, and its size is not this one's.
            return None
        scale = self.launched.stream.scale
        x, y = left * scale, (top + window_height - page_height) * scale
        # Whole pixels pairs, as 4:2:0 video is drawn.
        width, height = (page_width * scale) & ~1, (page_height * scale) & ~1
        if (
            x < 0
            or y < 0
            or width < 2
            or height < 2
            or x + width > on.width
            or y + height > on.height
        ):
            return None
        return Region(x, y, width, height, page)

    def encode(self, region: Region) -> None:
        """Encode *region*, from a new encoder where it moved."""
        if region == self.region:
            return
        self.region = region
        if self.encoder is not None:
            self.encoder.stop()
        self.encoder = Encoder(
            self.launched.display,
            region,
            self._fps(),
            self.launched.stream.video_kbps,
            self._on_format,
            self._on_unit,
            self._on_failed,
        )
        self.encoder.start()

    def _fps(self) -> int:
        # Each frame that changed is drawn and encoded by the CPU the agent works on.
        return 60 if quality.cpus() >= RETINA_BY_DEFAULT else 30

    # -- the pointer ------------------------------------------------------------

    def point(self, viewer: object, method: str, params: dict) -> bool:
        """Whether the screen's pointer took *viewer*'s mouse move or click,
        on the page's area of the screen. The rest goes over DevTools: the
        wheel, whose small steps X would round to whole notches, and anything
        while the pointer cannot be had."""
        event = params.get("type")
        if (
            method != "Input.dispatchMouseEvent"
            or event not in _POINTER_EVENTS
            or self.region is None
        ):
            return False
        if event != "mouseMoved" and params["button"] != "left":
            # Chrome's own menu and the paste of a middle click are not the
            # page's: those buttons reach the page alone, over DevTools.
            return False
        x, y = self.region.to_screen(params["x"], params["y"])
        if event == "mouseMoved":
            return self.mouse.act(x, y)
        if not self.mouse.act(
            x, y, "left", event == "mousePressed", params["modifiers"]
        ):
            return False
        # Another's move while the button is down leaves it the presser's.
        self.presser = viewer if self.mouse.pressing else None
        if event == "mousePressed":
            self.presses += 1
        return True

    def left(self, viewer: object) -> None:
        if viewer is self.presser:
            # A button it held down stays down on the screen, dragging
            # whatever the pointer crosses next.
            self.presser = None
            self.mouse.let_go()

    async def _follow_lease(self) -> None:
        while True:
            await asyncio.sleep(_LEASE_POLL_S)
            await self._let_go_unheld()

    async def _let_go_unheld(self) -> None:
        """A hand-back lets go of the screen's button itself (``machine``),
        but a lease that lapses, its viewer gone, lets go of nothing."""
        presses = self.presses
        if (
            self.mouse.pressing
            and not await asyncio.to_thread(hold.held)
            and self.presses == presses
        ):
            # Only the press the check saw: one made during it is a
            # holder's, who took the page meanwhile.
            self.mouse.let_go()
