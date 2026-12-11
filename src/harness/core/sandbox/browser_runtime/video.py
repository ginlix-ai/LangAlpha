"""The page as H.264 video, read off the screen it is drawn on.

The engine's stream is Chrome's screencast, a JPEG a frame paced to the
viewer's round trip, which at a cloud computer's distance spends their link on
what barely changed. Here the bridge reads the visible tab's area off the
runtime's screen (``screen``), encodes only the frames that changed, and sends
each as it comes, at a fifth to a tenth of the bytes. A person's pointer moves
and clicks on the screen itself (``xinput``), so it reaches what Chrome draws
over the page too, which the video shows. The rest of their input goes to the
tab over Chrome's DevTools, as the engine's stream passes it, and the tab's
address comes from there too: any client on the engine's stream sets Chrome
encoding a JPEG a frame, which no one would watch.

The tab shown is Chrome's own visible one, in the window last brought forward:
the engine's active tab once it has moved to one a page opened (``tabs``).
The wire is ``protocol.VIDEO_SUFFIX``'s.

Where the desktop app hosts the browser there is no screen to read: the app
encodes the tab it shows itself, and says which (``desktop_video``), so the
hub (``_AppHub``) takes its units in place of the encoder's, and every input
goes to that tab over DevTools.
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import logging
import math
import struct
import time
from dataclasses import dataclass, field

from . import care, desktop_host, hold, launch, quality, screen, tabs, xinput
from .cdp import Cdp, CdpError
from .desktop_video import DesktopFeed, Encoding
from .devtools import page_id
from .encoder import Encoder, Region, codec
from .host import Host
from .launch import Launch
from .protocol import RETINA_BY_DEFAULT, VIDEO_BEAT_S, VIDEO_HEADER, VIDEO_KEY
from .websocket import BINARY, CLOSE, TEXT, Closed, accept_key, frame, read_message

_log = logging.getLogger(__name__)
# Mouse events the screen's pointer makes itself (``xinput``).
_POINTER_EVENTS = frozenset({"mouseMoved", "mousePressed", "mouseReleased"})

# The world the tab's own scripts cannot see, where the view listens for the
# tab showing, hiding and changing size, and the binding it reports by.
_WORLD = "langalpha-view"
_BINDING = "__langalphaView"
_LISTEN = f"""(() => {{
  const say = () => globalThis.{_BINDING}(JSON.stringify([document.visibilityState, innerWidth, innerHeight]));
  document.addEventListener('visibilitychange', say);
  addEventListener('resize', say);
  say();
}})()"""
# A viewer says little: input, and a call for a keyframe.
_VIEWER_LIMIT = 64 * 1024
# Bytes a viewer's link may hold back before its frames are skipped until it
# drains, and it is sent a keyframe to start again from.
_BACKLOG = 2 * 1024 * 1024
# A window can move or resize without its page hearing of it.
_WINDOW_POLL_S = 1.0
# How long a tab a page opened may stay on no page before it is not taken as shown.
_OPENING_MAX_S = 15.0
# How long the shown tab may go unplaced on the screen (its window moving or
# resizing, a call that failed) before its viewers are sent to the frames: a
# page that never fills its window, as a device the agent emulates, never is.
_UNPLACED_S = 3.0
_KEY_AGAIN_S = 0.25
# The most a window's toolbar takes above its page, in CSS pixels: a tab strip
# and an address bar, with an infobar under them.
_TOOLBAR_MAX = 200
_CALL_S = 5.0


_hub: _Hub | None = None
# Held while a viewer finds or starts the hub, so two arriving together share one.
_joining = asyncio.Lock()


def available(launched: Launch | None) -> bool:
    """Whether *launched*'s browser can be watched as video: one drawn on the
    runtime's screen, which the encoder is here to read, or one the desktop
    app hosts, whose gate sends it (``desktop_video``)."""
    if launched is None:
        return False
    if launched.attach:
        return desktop_host.serves_video(launched.attach)
    return bool(launched.display) and encoder_installed()


def encodes_here(h: Host) -> bool:
    """Whether a bridge starting now can serve video at all: with PyAV, or on
    a Mac whose desktop app may host the browser and encode it, whichever
    browser it comes to serve. Each browser's own is ``available``."""
    return encoder_installed() or h.desktop_app is not None


def encoder_installed() -> bool:
    """Whether this Python finds PyAV, as a process started now would: one
    started before a machine of the person's own got it does not
    (``install.video_wheel``)."""
    try:
        return importlib.util.find_spec("av") is not None
    except (ImportError, ValueError):
        return False


async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, key: bytes) -> None:
    """Answer a viewer's upgrade, with its ``Sec-WebSocket-Key``, and send it
    the video until either end closes."""
    writer.write(
        b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
        b"Sec-WebSocket-Accept: " + accept_key(key) + b"\r\n\r\n"
    )
    launched = await asyncio.to_thread(launch.current)
    if not await asyncio.to_thread(available, launched):
        await _refuse(writer)
        return
    viewer = _Viewer(writer)
    hub = await _Hub.joined(viewer, launched)
    if hub is None:
        await _refuse(writer)
        return
    try:
        while True:
            opcode, data = await read_message(reader, writer, limit=_VIEWER_LIMIT, mask=False)
            if opcode == TEXT:
                hub.heard(viewer, data)
    except (Closed, OSError):
        pass
    finally:
        hub.left(viewer)
        viewer.close()


async def _refuse(writer: asyncio.StreamWriter) -> None:
    """Tell the viewer this browser cannot be watched as video, and close."""
    writer.write(frame(TEXT, b'{"type":"unavailable"}', mask=False))
    writer.write(frame(CLOSE, struct.pack("!H", 1000), mask=False))
    try:
        await writer.drain()
    except OSError:
        pass
    finally:
        # Also when the hub stops mid-drain: the frames queued still go out.
        writer.close()


class _Viewer:
    def __init__(self, writer: asyncio.StreamWriter) -> None:
        self.writer = writer
        # Deltas mean nothing before a keyframe, and after frames were skipped.
        self.needs_key = True
        # Waiting for its link to drain, after frames were skipped for it.
        self.catching_up = False

    def text(self, message: dict) -> None:
        self.writer.write(frame(TEXT, json.dumps(message).encode(), mask=False))

    def backlogged(self) -> bool:
        transport = self.writer.transport
        return transport is None or transport.is_closing() or transport.get_write_buffer_size() > _BACKLOG

    def refuse(self) -> None:
        """Send it to the engine's stream, at once: a task for this could be
        cancelled with the hub's before it ran."""
        try:
            self.text({"type": "unavailable"})
        except (OSError, RuntimeError):
            pass
        self.close()

    def close(self) -> None:
        try:
            self.writer.write(frame(CLOSE, struct.pack("!H", 1000), mask=False))
        except (OSError, RuntimeError):
            pass
        self.writer.close()


@dataclass
class _Tab:
    target: str
    url: str = ""
    title: str = ""
    session: str | None = None
    visible: bool = False
    # The page's size in CSS pixels, once the view's script has reported it.
    page: tuple[int, int] | None = None
    # Raised whenever the tab shows or opens, so the one shown last is the
    # highest among those visible.
    order: int = 0
    # Raised at every report of its page, which a window that resizes and
    # comes back to the same size makes too.
    reports: int = 0
    # Opened since the hub looked, its page not reported yet: a new tab
    # reports only once its first document commits, which a far site holds
    # back by seconds. A tab that cannot be followed stops opening.
    opening: bool = False
    # Its main frame is loading a document, as Chrome's own spinner says.
    loading: bool = False


@dataclass
class _Hub:
    """One per bridge: the DevTools connection, the tabs it follows, and the
    encoder, which runs while anyone watches and is shared by all of them."""

    launched: Launch
    cdp: Cdp | None = None
    viewers: set[_Viewer] = field(default_factory=set)
    tabs: dict[str, _Tab] = field(default_factory=dict)
    sessions: dict[str, str] = field(default_factory=dict)
    shown: str | None = None
    region: Region | None = None
    encoder: Encoder | DesktopFeed | None = None
    # The current encoding's ``video`` message, once its first keyframe names its codec.
    announced: dict | None = None
    # The last ``tabs`` message every viewer was told; one joining is told it anew.
    said: dict | None = None
    order: int = 0
    # Set once the tabs open when the hub started were announced: any after
    # are new, and open with nothing committed.
    looked: bool = False
    tasks: set[asyncio.Task] = field(default_factory=set)
    placing: asyncio.Lock = field(default_factory=asyncio.Lock)
    last_key_ask: float = 0.0
    # A keyframe asked for inside ``_KEY_AGAIN_S`` of the last, due once it passes.
    key_due: asyncio.TimerHandle | None = None
    # Since when no tab has had a place on the screen: none shown, or the
    # shown one not placed.
    unplaced_since: float | None = None
    mouse: xinput.Mouse = field(init=False)
    # The viewer whose press holds the screen's button down, and how many
    # presses the screen has taken.
    presser: _Viewer | None = None
    presses: int = 0

    def __post_init__(self) -> None:
        self.mouse = xinput.Mouse(self.launched.display)

    @classmethod
    async def joined(cls, viewer: _Viewer, launched: Launch) -> _Hub | None:
        """The hub *viewer* now watches, started for the first, or None when
        the browser cannot be followed."""
        global _hub
        async with _joining:
            hub = _hub
            live = hub is not None and hub.cdp is not None and not hub.cdp.closed.is_set()
            if live and not hub._reads(launched):
                # A launch read before the browser the hub follows was started
                # is not a reason to stop it for those watching that one.
                now = await asyncio.to_thread(launch.current)
                if now is None or _browser_of(now) != _browser_of(launched):
                    return None
            if not live or not hub._reads(launched):
                if hub is not None:
                    await hub.stop()
                hub = (_AppHub if launched.attach else cls)(launched)
                if not await hub._start():
                    await hub.stop()
                    return None
                _hub = hub
            hub.viewers.add(viewer)
            hub._greet(viewer)
            return hub

    def _reads(self, launched: Launch) -> bool:
        """Whether this hub reads *launched*'s browser as it would itself:
        the same screen or app, drawn at the same scale and bitrate."""
        return _browser_of(self.launched) == _browser_of(launched)

    async def _start(self) -> bool:
        address = await asyncio.to_thread(lambda: tabs.devtools_address(care.look()))
        # The record read after the browser was: one started since the viewer
        # read its launch may draw on a screen other than this hub reads.
        now = await asyncio.to_thread(launch.current)
        if address is None or now is None or not self._reads(now):
            return False
        try:
            self.cdp = await Cdp.connect(address, self._event)
            # Each tab already open is announced as if it opened, and attached so.
            await self.cdp.call("Target.setDiscoverTargets", {"discover": True})
            self.looked = True
        except (CdpError, OSError, asyncio.TimeoutError):
            return False
        self._spawn(self._follow_window())
        self._spawn(self._end_with_browser())
        self._spawn(self._beat())
        return True

    def retire(self) -> None:
        """Take this hub out of use at once: a viewer arriving while it stops
        starts a hub of its own rather than join one closing under it."""
        global _hub
        if _hub is self:
            _hub = None
        if self.encoder is not None:
            self.encoder.stop()
            self.encoder = None

    async def stop(self) -> None:
        self.retire()
        if self.key_due is not None:
            self.key_due.cancel()
            self.key_due = None
        running = asyncio.current_task()
        for task in self.tasks:
            if task is not running:
                task.cancel()
        for viewer in list(self.viewers):
            viewer.close()
        self.viewers.clear()
        self.mouse.close()
        if self.cdp is not None:
            await self.cdp.close()

    def left(self, viewer: _Viewer) -> None:
        self.viewers.discard(viewer)
        if viewer is self.presser:
            # A button it held down stays down on the screen, dragging
            # whatever the pointer crosses next.
            self.presser = None
            self.mouse.let_go()
        if not self.viewers:
            # Nothing is read off the screen while no one watches.
            self.retire()
            self._spawn(self.stop())

    def heard(self, viewer: _Viewer, data: bytes) -> None:
        """A viewer's message: input for the tab shown, or a call for a keyframe."""
        if viewer not in self.viewers:
            # Read after it was sent to the frames: a press would land through
            # a place this hub no longer keeps.
            return
        try:
            message = json.loads(data)
        except ValueError:
            return
        if not isinstance(message, dict):
            return
        kind = message.get("type")
        if kind == "keyframe":
            self._ask_key()
            return
        dispatched = _input(kind, message)
        if dispatched is None:
            return
        if self._pointed(*dispatched):
            event = dispatched[1]["type"]
            if event != "mouseMoved":
                # Another's move while the button is down leaves it the presser's.
                self.presser = viewer if self.mouse.pressing else None
            if event == "mousePressed":
                self.presses += 1
            return
        tab = self.tabs.get(self.shown or "")
        if self.cdp is not None and tab is not None and tab.session is not None:
            self.cdp.send(*dispatched, session=tab.session)

    def _pointed(self, method: str, params: dict) -> bool:
        """Whether the screen's pointer took a viewer's mouse move or click,
        on the page's area of the screen. The rest goes over DevTools: the
        wheel, whose small steps X would round to whole notches, and anything
        while the pointer cannot be had."""
        event = params.get("type")
        if method != "Input.dispatchMouseEvent" or event not in _POINTER_EVENTS or self.region is None:
            return False
        if event != "mouseMoved" and params["button"] != "left":
            # Chrome's own menu and the paste of a middle click are not the
            # page's: those buttons reach the page alone, over DevTools.
            return False
        x, y = self.region.to_screen(params["x"], params["y"])
        if event == "mouseMoved":
            return self.mouse.act(x, y)
        return self.mouse.act(x, y, "left", event == "mousePressed", params["modifiers"])

    # -- tabs -----------------------------------------------------------------

    def _event(self, method: str, params: dict, session: str | None) -> None:
        if method == "Target.targetCreated":
            tab = self._opened(params.get("targetInfo"))
            if tab is not None:
                self._spawn(self._attach(tab))
                if tab.opening:
                    self._spawn(self._give_up_opening(tab))
        elif method == "Target.targetDestroyed":
            if self.tabs.pop(str(params.get("targetId")), None) is not None:
                self._reshow()
        elif method == "Target.targetInfoChanged":
            self._changed(params.get("targetInfo"))
        elif method == "Target.detachedFromTarget":
            target = self.sessions.pop(str(params.get("sessionId")), None)
            if target in self.tabs:
                self.tabs[target].session = None
        elif method == "Runtime.bindingCalled" and params.get("name") == _BINDING and session in self.sessions:
            self._reported(self.sessions[session], params.get("payload"))
        elif method in ("Page.frameStartedLoading", "Page.frameStoppedLoading") and session in self.sessions:
            tab = self.tabs.get(self.sessions[session])
            # A page tab's main frame has the target's id; its frames load apart.
            if tab is not None and params.get("frameId") == tab.target:
                tab.loading = method == "Page.frameStartedLoading"
                self._say_tabs()
        elif method == "Page.frameNavigated" and session in self.sessions:
            navigated = params.get("frame")
            if isinstance(navigated, dict) and not navigated.get("parentId") and isinstance(navigated.get("id"), str):
                # A new document, whose world is a new one too.
                self._spawn(self._arm(session, navigated["id"]))

    def _opened(self, info: object) -> _Tab | None:
        target = page_id(info)
        if target is None or target in self.tabs:
            return None
        self.order += 1
        tab = _Tab(target, str(info.get("url") or ""), str(info.get("title") or ""), order=self.order, opening=self.looked)  # type: ignore[union-attr]
        self.tabs[target] = tab
        return tab

    def _changed(self, info: object) -> None:
        tab = self.tabs.get(page_id(info) or "")
        if tab is None:
            return
        url, title = str(info.get("url") or ""), str(info.get("title") or "")  # type: ignore[union-attr]
        if (url, title) == (tab.url, tab.title):
            return
        moved = url != tab.url
        tab.url, tab.title = url, title
        if moved and tab.target == self.shown and not tab.opening:
            self._tell({"type": "url", "url": url})
        # Every tab's title is in the list, a tab out of sight's too.
        self._say_tabs()

    async def _attach(self, tab: _Tab) -> None:
        """Hear *tab* show, hide and change size, from a world its page cannot reach."""
        if self.cdp is None:
            return
        try:
            attached = await self.cdp.call("Target.attachToTarget", {"targetId": tab.target, "flatten": True}, timeout=_CALL_S)
            session = str(attached["sessionId"])
            tab.session = session
            self.sessions[session] = tab.target
            # For each new document's main frame, where the world is armed again.
            await self.cdp.call("Page.enable", None, session, _CALL_S)
            tree = await self.cdp.call("Page.getFrameTree", None, session, _CALL_S)
            await self._arm(session, str(tree["frameTree"]["frame"]["id"]))
        except (CdpError, KeyError, TypeError, OSError) as e:
            # A tab that closed meanwhile, or one that cannot run script (a
            # crashed page), is not one shown.
            _log.debug("video: tab %s not followed: %s", tab.target, e)
            if tab.session is None:
                self._stop_opening(tab)
            # Attached, a tab whose page has not committed holds Page.enable
            # until it does, past the call's wait on a slow site: its commit
            # arms it (``Page.frameNavigated``), and it is opening till then.

    async def _arm(self, session: str, frame: str) -> None:
        """Listen in the world of *frame*, a tab's main frame. The world comes
        before its binding: a binding named for a world not made yet reaches
        it only with the Runtime domain on, which a page can detect."""
        if self.cdp is None:
            return
        try:
            world = await self.cdp.call("Page.createIsolatedWorld", {"frameId": frame, "worldName": _WORLD}, session, _CALL_S)
            await self.cdp.call("Runtime.addBinding", {"name": _BINDING, "executionContextName": _WORLD}, session, _CALL_S)
            await self.cdp.call("Runtime.evaluate", {"expression": _LISTEN, "contextId": world["executionContextId"]}, session, _CALL_S)
        except (CdpError, KeyError, TypeError, OSError) as e:
            _log.debug("video: frame %s not armed: %s", frame, e)

    def _reported(self, target: str, payload: object) -> None:
        tab = self.tabs.get(target)
        try:
            state, width, height = json.loads(str(payload))
            page = (int(width), int(height))
        except (ValueError, TypeError):
            return
        if tab is None:
            return
        visible = state == "visible"
        if visible and not tab.visible:
            self.order += 1
            tab.order = self.order
        tab.visible, tab.page = visible, page
        tab.reports += 1
        tab.opening = False
        self._reshow()

    async def _give_up_opening(self, tab: _Tab) -> None:
        """A tab whose page never commits (a link to a download, or to a
        page that sends nothing) is opening no longer once it has had as long
        as a far site takes, so it is neither shown nor spinning for good."""
        await asyncio.sleep(_OPENING_MAX_S)
        self._stop_opening(tab)

    def _stop_opening(self, tab: _Tab) -> None:
        if tab.opening:
            tab.opening = False
            self._reshow()

    def _front(self) -> _Tab | None:
        visible = [tab for tab in self.tabs.values() if tab.visible and tab.page]
        if visible:
            return max(visible, key=lambda tab: tab.order)
        # Chrome hides the tab it showed the moment it shows another, which a
        # link opening a tab does before the new one can report: that one is
        # shown, or the view would hold the last picture, named for no page,
        # until a far site answers.
        opening = [tab for tab in self.tabs.values() if tab.opening]
        return max(opening, key=lambda tab: tab.order, default=None)

    def _reshow(self) -> None:
        front = self._front()
        self.shown = front.target if front else None
        self._say_tabs()
        self._spawn(self._place())

    def _say_tabs(self) -> None:
        """Tell the viewers the tabs, when anything they are told of changed."""
        message = self._tabs_message()
        if message != self.said:
            self.said = message
            self._tell(message)

    def _tabs_message(self) -> dict:
        return {
            "type": "tabs",
            "tabs": [
                {
                    "targetId": tab.target,
                    # A tab still opening is on no page yet: what Chrome names
                    # for it meanwhile is its opener's or a redirect's.
                    "url": "" if tab.opening else tab.url,
                    "title": "" if tab.opening else tab.title,
                    "active": tab.target == self.shown,
                    "loading": tab.loading or tab.opening,
                }
                # Where each opened, so a tab stays under the person's pointer
                # as they switch: the tabs are kept in the order they opened.
                for tab in self.tabs.values()
            ],
            # A count that rises when tabs closed to leave room for new ones.
            "closedForRoom": tabs.closed_for_room(),
        }

    # -- the screen -----------------------------------------------------------

    async def _follow_window(self) -> None:
        while True:
            await asyncio.sleep(_WINDOW_POLL_S)
            # A hand-back lets go of the screen's button itself (``machine``),
            # but a lease that lapses, its viewer gone, lets go of nothing.
            presses = self.presses
            if self.mouse.pressing and not await asyncio.to_thread(hold.held) and self.presses == presses:
                # Only the press the check saw: one made during it is a
                # holder's, who took the page meanwhile.
                self.mouse.let_go()
            # Tabs closed for room are counted once closed, which may be
            # after the hub heard them go.
            self._say_tabs()
            await self._place()

    async def _beat(self) -> None:
        while True:
            await asyncio.sleep(VIDEO_BEAT_S)
            self._tell({"type": "beat"})

    async def _end_with_browser(self) -> None:
        assert self.cdp is not None
        await self.cdp.closed.wait()
        # The browser closed or restarted: viewers ask the server again, as
        # they would of the engine's stream.
        await self.stop()

    async def _place(self) -> None:
        """Encode the shown tab's area of the screen, from where its window is now."""
        async with self.placing:
            await self._place_now()

    async def _place_now(self) -> None:
        front = self.tabs.get(self.shown or "")
        reports = front.reports if front else None
        region = await self._region(front) if front else None
        if self.tabs.get(self.shown or "") is not front or (front is not None and front.reports != reports):
            # Another tab was shown, or this one's page reported, while its
            # window was asked for: the place that queued reads it anew, and
            # this region, its toolbar read off a window of another layout,
            # would put the pointer's clicks off the page shown.
            return
        if not self.viewers:
            return
        if region is None:
            # No tab shown, as when the only one hides or a new one's page
            # never reports, or the shown one not placed for now: what is
            # encoded stays as it was, unless it stays so long enough to say
            # nothing will be whole on the screen, which video would cut off
            # or leave on a picture gone stale. A hub's first place counts
            # too, or its viewers would wait on no picture.
            now = time.monotonic()
            if self.unplaced_since is None:
                self.unplaced_since = now
            elif now - self.unplaced_since >= _UNPLACED_S:
                self._refuse_all()
            return
        self.unplaced_since = None
        if region == self.region:
            return
        self.region = region
        if self.encoder is not None:
            self.encoder.stop()
            self.encoder = None
        self.announced = None
        loop = asyncio.get_running_loop()
        # The callbacks name their encoder, so a unit one stopped still sends
        # is dropped, even once a later encoder reads the same region.
        encoder = Encoder(
            self.launched.display,
            region,
            self._fps(),
            self.launched.stream.video_kbps,
            lambda key, at, data: loop.call_soon_threadsafe(self._encoded, encoder, key, at, data),
            lambda: loop.call_soon_threadsafe(self._encoder_failed, encoder),
        )
        self.encoder = encoder
        for viewer in self.viewers:
            viewer.needs_key = True
        encoder.start()

    async def _region(self, tab: _Tab) -> Region | None:
        """Where *tab*'s page is on the screen, or None while that cannot be
        told: its window not filled by the page, or past the screen's edge."""
        # A tab still opening draws in the window the shown tab did, at its size.
        page = tab.page or (self.region.page if tab.opening and self.region else None)
        if self.cdp is None or page is None:
            return None
        try:
            window = await self.cdp.call("Browser.getWindowForTarget", {"targetId": tab.target}, timeout=_CALL_S)
            bounds = window["bounds"]
            left, top = int(bounds["left"]), int(bounds["top"])
            window_width, window_height = int(bounds["width"]), int(bounds["height"])
        except (CdpError, KeyError, TypeError, ValueError):
            return None
        page_width, page_height = page
        # The page fills the window below Chrome's toolbar, edge to edge: a
        # window it does not fill is one resizing, or a page the agent sized
        # apart from it, and video read from where it would be shows neither.
        if window_width != page_width or not 0 <= window_height - page_height <= _TOOLBAR_MAX:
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
        if x < 0 or y < 0 or width < 2 or height < 2 or x + width > on.width or y + height > on.height:
            return None
        return Region(x, y, width, height, page)

    def _fps(self) -> int:
        # Each frame that changed is drawn and encoded by the CPU the agent works on.
        return 60 if quality.cpus() >= RETINA_BY_DEFAULT else 30

    # -- frames ---------------------------------------------------------------

    def _size(self) -> tuple[int, int, tuple[int, int]] | None:
        """The current encoding's size in pixels, and the page's in CSS pixels."""
        region = self.region
        return (region.width, region.height, region.page) if region is not None else None

    def _encoded(self, encoder: Encoder | DesktopFeed, key: bool, at_us: int, data: bytes) -> None:
        size = self._size()
        if encoder is not self.encoder or size is None:
            return
        if key and self.announced is None:
            width, height, page = size
            self.announced = {
                "type": "video",
                "codec": codec(data),
                "width": width,
                "height": height,
                "pageWidth": page[0],
                "pageHeight": page[1],
            }
            self._tell(self.announced)
        unit = frame(BINARY, VIDEO_HEADER.pack(VIDEO_KEY if key else 0, at_us) + data, mask=False)
        for viewer in self.viewers:
            if viewer.backlogged():
                viewer.needs_key = True
                if not viewer.catching_up:
                    viewer.catching_up = True
                    self._spawn(self._catch_up(viewer))
                continue
            if viewer.needs_key and not key:
                # Drained since it fell behind: it starts again from a keyframe.
                self._ask_key()
                continue
            viewer.needs_key = False
            viewer.writer.write(unit)

    def _encoder_failed(self, encoder: Encoder | DesktopFeed) -> None:
        if encoder is self.encoder:
            _log.warning("video: the encoder stopped")
            self._refuse_all()

    def _refuse_all(self) -> None:
        """Send every viewer to the engine's stream, and stop."""
        viewers, self.viewers = list(self.viewers), set()
        self.retire()
        for viewer in viewers:
            viewer.refuse()
        self._spawn(self.stop())

    async def _catch_up(self, viewer: _Viewer) -> None:
        """Start *viewer* again from a keyframe once its link drains: a page
        that stops changing meanwhile sends no frame that would."""
        try:
            await viewer.writer.drain()
        except (OSError, RuntimeError):
            return
        finally:
            viewer.catching_up = False
        if viewer in self.viewers and viewer.needs_key:
            self._ask_key()

    def _ask_key(self) -> None:
        """A keyframe from the encoder, at most one each ``_KEY_AGAIN_S``: one
        asked for sooner comes when that has passed, not never, since a page
        at rest sends no frame that would ask again."""
        if self.encoder is None or self.key_due is not None:
            return
        wait = self.last_key_ask + _KEY_AGAIN_S - time.monotonic()
        if wait > 0:
            self.key_due = asyncio.get_running_loop().call_later(wait, self._send_key_ask)
        else:
            self._send_key_ask()

    def _send_key_ask(self) -> None:
        self.key_due = None
        if self.encoder is not None:
            self.last_key_ask = time.monotonic()
            self.encoder.want_key()

    # -- viewers --------------------------------------------------------------

    def _greet(self, viewer: _Viewer) -> None:
        viewer.text(self._tabs_message())
        if self.announced is not None:
            viewer.text(self.announced)
        self._ask_key()
        self._spawn(self._place())

    def _tell(self, message: dict) -> None:
        for viewer in self.viewers:
            viewer.text(message)

    def _spawn(self, work) -> None:
        task = asyncio.get_running_loop().create_task(work)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)


def _browser_of(launched: Launch) -> tuple:
    """What a hub reads a browser by: its screen or the app's gate, and how
    sharply it is drawn."""
    return (launched.display, launched.attach, launched.stream)


@dataclass
class _AppHub(_Hub):
    """The hub of a browser the desktop app hosts: the app captures and
    encodes the tab it shows (``desktop_video``) while anyone watches, and the
    hub follows the tabs, viewers and input as for a browser of its own. The
    tab shown is the one the app says it captures: every tab of the app's
    paints and reports itself visible, parked or not."""

    # The tab the app captures, as it last said, and its encoding.
    front: str | None = None
    encoding: Encoding | None = None

    def _front(self) -> _Tab | None:
        return self.tabs.get(self.front or "")

    def _event(self, method: str, params: dict, session: str | None) -> None:
        super()._event(method, params, session)
        if method == "Target.targetCreated" and self.front is not None and self.shown != self.front:
            # The app named the tab before DevTools told of it.
            self._reshow()

    async def _place_now(self) -> None:
        """Start the app's capture for the first viewer. With no tab captured
        for long enough, nothing is shown, and the viewers go to the frames."""
        if not self.viewers:
            return
        if self.encoder is None:
            self.announced = self.encoding = None
            feed = DesktopFeed(
                self.launched.attach,
                self.launched.stream.video_kbps,
                lambda key, at, data: self._encoded(feed, key, at, data),
                lambda: self._encoder_failed(feed),
                lambda target: self._fronted(feed, target),
                lambda encoding: self._encoding(feed, encoding),
            )
            self.encoder = feed
            for viewer in self.viewers:
                viewer.needs_key = True
            feed.start()
        if self.shown is None:
            now = time.monotonic()
            if self.unplaced_since is None:
                self.unplaced_since = now
            elif now - self.unplaced_since >= _UNPLACED_S:
                self._refuse_all()
            return
        self.unplaced_since = None

    def _fronted(self, feed: DesktopFeed, target: str | None) -> None:
        if feed is self.encoder and target != self.front:
            self.front = target
            self._reshow()

    def _encoding(self, feed: DesktopFeed, encoding: Encoding) -> None:
        if feed is not self.encoder:
            return
        self.encoding = encoding
        # Its codec is named with its first keyframe.
        self.announced = None
        for viewer in self.viewers:
            viewer.needs_key = True
        if encoding.target != self.front:
            self._fronted(feed, encoding.target)

    def _size(self) -> tuple[int, int, tuple[int, int]] | None:
        encoding = self.encoding
        return (encoding.width, encoding.height, encoding.page) if encoding is not None else None


def _input(kind: object, message: dict) -> tuple[str, dict] | None:
    """The DevTools call for a viewer's input message, as the engine's stream
    makes it, or None for anything else. A string left out stays out: Chrome
    refuses a whole key event with a null in it."""
    def number(name: str, default: float = 0) -> float:
        value = message.get(name)
        # JSON as Python reads it takes NaN and Infinity, which no event holds.
        number = isinstance(value, (int, float)) and not isinstance(value, bool)
        return value if number and math.isfinite(value) else default

    if kind == "input_mouse":
        return "Input.dispatchMouseEvent", {
            "type": message.get("eventType") if isinstance(message.get("eventType"), str) else "mouseMoved",
            "x": number("x"),
            "y": number("y"),
            "button": message.get("button") if isinstance(message.get("button"), str) else "none",
            "clickCount": int(number("clickCount")),
            "deltaX": number("deltaX"),
            "deltaY": number("deltaY"),
            "modifiers": int(number("modifiers")),
        }
    if kind == "input_keyboard":
        params: dict[str, object] = {
            "type": message.get("eventType") if isinstance(message.get("eventType"), str) else "keyDown",
            "windowsVirtualKeyCode": int(number("windowsVirtualKeyCode")),
            "modifiers": int(number("modifiers")),
        }
        for name in ("key", "code", "text"):
            if isinstance(message.get(name), str):
                params[name] = message[name]
        return "Input.dispatchKeyEvent", params
    if kind == "input_touch":
        points = message.get("touchPoints")
        return "Input.dispatchTouchEvent", {
            "type": message.get("eventType") if isinstance(message.get("eventType"), str) else "touchStart",
            "touchPoints": points if isinstance(points, list) else [],
            "modifiers": int(number("modifiers")),
        }
    return None
