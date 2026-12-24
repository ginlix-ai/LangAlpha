"""The page as H.264 video, encoded where the browser draws it.

The engine's stream is Chrome's screencast, a JPEG a frame paced to the
viewer's round trip, which at a cloud computer's distance spends their link on
what barely changed. Here the bridge sends the visible tab as video instead,
encoding only the frames that changed and sending each as it comes, at a fifth
to a tenth of the bytes. One hub per bridge follows the browser's tabs over
DevTools, sends the video to every viewer, and takes their input, which goes
to the tab shown as the engine's stream passes it: any client on the engine's
stream sets Chrome encoding a JPEG a frame, which no one would watch.

The video, and which tab is shown, come from the hub's source (``Source``):
for a browser on the runtime's screen, that screen's area under the tab
Chrome shows, read off it and encoded here (``screen_video``), whose pointer
also takes a person's clicks; for one the desktop app hosts, the app's own
video of the tab it shows (``desktop_video``). The wire is
``protocol.VIDEO_SUFFIX``'s.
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
from typing import Protocol

from . import care, desktop_host, launch, tabs
from .cdp import Cdp, CdpError
from .desktop_video import DesktopFeed
from .devtools import page_id
from .host import Host
from .launch import Launch
from .protocol import VIDEO_BEAT_S
from .screen_video import ScreenSource
from .websocket import BINARY, CLOSE, TEXT, Closed, accept_key, frame, read_message

_log = logging.getLogger(__name__)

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
# A window can move or resize without its page hearing of it, and tabs closed
# for room are counted once closed, after the hub heard them go.
_POLL_S = 1.0
# How long a tab a page opened may stay on no page before it is not taken as shown.
_OPENING_MAX_S = 15.0
# How long the shown tab may go unplaced (its window moving or resizing, a call
# that failed, none shown) before its viewers are sent to the frames: a page
# that never fills its window, as a device the agent emulates, never is.
_UNPLACED_S = 3.0
_KEY_AGAIN_S = 0.25
_CALL_S = 5.0
# How long a viewer waits for a browser that is up to open its DevTools, well
# inside the viewer's own wait for its first message, and how often it looks.
_DEVTOOLS_WAIT_S = 5.0
_DEVTOOLS_POLL_S = 0.1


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
class Tab:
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
    # Opened since the hub looked, its page not committed yet: a new tab
    # reports only once its first document commits, which a far site holds
    # back by seconds. A tab that cannot be followed stops opening.
    opening: bool = False
    # Its main frame is loading a document, as Chrome's own spinner says.
    loading: bool = False


class Source(Protocol):
    """Where a hub's video comes from, and which tab it shows. It reports on
    the hub's loop, and never once stopped, through the callbacks it was made
    with: each encoding's ``video`` message before its first unit, each unit
    as the wire carries it (``protocol.VIDEO_HEADER`` and the unit) with
    whether it is a keyframe, and once, a failure that ends the video."""

    #: Whether each tab's page reports whether it shows, and its size, from a
    #: world of the hub's (``_Hub._arm``).
    reports_pages: bool

    def start(self) -> None: ...

    def stop(self) -> None: ...

    def want_key(self) -> None: ...

    def front(self, tabs: dict[str, Tab]) -> Tab | None:
        """The tab shown among *tabs*."""

    async def locate(self, cdp: Cdp | None, tab: Tab) -> object | None:
        """Where *tab*, shown, can be encoded from, or None while it cannot."""

    def encode(self, place: object) -> None:
        """Encode the tab shown, from *place*."""

    def point(self, viewer: object, method: str, params: dict) -> bool:
        """Whether the source took *viewer*'s input itself."""

    def left(self, viewer: object) -> None: ...


@dataclass
class _Hub:
    """One per bridge: the DevTools connection, the tabs it follows, and the
    source of the video, which runs while anyone watches and is shared by all
    of them."""

    launched: Launch
    cdp: Cdp | None = None
    source: Source = field(init=False)
    viewers: set[_Viewer] = field(default_factory=set)
    tabs: dict[str, Tab] = field(default_factory=dict)
    sessions: dict[str, str] = field(default_factory=dict)
    shown: str | None = None
    # The current encoding's ``video`` message, which the source sends before its first unit.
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
    # Since when no tab has had a place to be encoded from: none shown, or the
    # shown one not placed.
    unplaced_since: float | None = None

    def __post_init__(self) -> None:
        if self.launched.attach:
            self.source = DesktopFeed(
                self.launched.attach, self.launched.stream.video_kbps, self._format, self._unit, self._failed, self._reshow
            )
        else:
            self.source = ScreenSource(self.launched, self._format, self._unit, self._failed)

    @classmethod
    async def joined(cls, viewer: _Viewer, launched: Launch) -> _Hub | None:
        """The hub *viewer* now watches, started for the first, or None when
        the browser cannot be followed."""
        global _hub
        # From the viewer's arrival, so one queued behind a start that waited
        # in vain does not wait as long again.
        deadline = time.monotonic() + _DEVTOOLS_WAIT_S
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
                hub = cls(launched)
                if not await hub._start(deadline):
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

    async def _start(self, deadline: float) -> bool:
        self.cdp = await self._devtools(deadline)
        if self.cdp is None:
            return False
        try:
            # Each tab already open is announced as if it opened, and attached so.
            await self.cdp.call("Target.setDiscoverTargets", {"discover": True})
            self.looked = True
        except (CdpError, OSError, asyncio.TimeoutError):
            return False
        self.source.start()
        self._spawn(self._follow())
        self._spawn(self._end_with_browser())
        self._spawn(self._beat())
        return True

    async def _devtools(self, deadline: float) -> Cdp | None:
        """The browser's DevTools, connected, or None when this hub cannot
        follow it by *deadline*.

        A browser counts as up once Chrome runs and the engine's stream
        listens, a moment before Chrome writes where its DevTools listen: the
        view answers with video then, and a viewer dialing at once would be
        refused, and keep the frames for its whole watch. So DevTools not yet
        written, or a port file the Chrome before this one left that nothing
        answers on, is waited out while the browser stays up.
        """
        while True:
            seen = await asyncio.to_thread(care.look)
            address = await asyncio.to_thread(tabs.devtools_address, seen)
            if address is not None:
                # The record read after the browser was: one started since the
                # viewer read its launch may draw on a screen other than this
                # hub reads.
                now = await asyncio.to_thread(launch.current)
                if now is None or not self._reads(now):
                    return None
                left = deadline - time.monotonic()
                try:
                    return await asyncio.wait_for(Cdp.connect(address, self._event), max(left, _DEVTOOLS_POLL_S))
                except (CdpError, asyncio.TimeoutError):
                    return None
                except OSError:
                    pass
            if time.monotonic() >= deadline or not await asyncio.to_thread(seen.live):
                return None
            await asyncio.sleep(_DEVTOOLS_POLL_S)

    def retire(self) -> None:
        """Take this hub out of use at once: a viewer arriving while it stops
        starts a hub of its own rather than join one closing under it."""
        global _hub
        if _hub is self:
            _hub = None
        self.source.stop()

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
        if self.cdp is not None:
            await self.cdp.close()

    def left(self, viewer: _Viewer) -> None:
        self.viewers.discard(viewer)
        self.source.left(viewer)
        if not self.viewers:
            # Nothing is encoded while no one watches.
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
        if dispatched is None or self.source.point(viewer, *dispatched):
            return
        tab = self.tabs.get(self.shown or "")
        if self.cdp is not None and tab is not None and tab.session is not None:
            self.cdp.send(*dispatched, session=tab.session)

    # -- tabs -----------------------------------------------------------------

    def _event(self, method: str, params: dict, session: str | None) -> None:
        if method == "Target.targetCreated":
            tab = self._opened(params.get("targetInfo"))
            if tab is not None:
                self._spawn(self._attach(tab))
                if tab.opening:
                    self._spawn(self._give_up_opening(tab))
                if self._front() is tab:
                    # Shown before DevTools told of it, as the app may name it.
                    self._reshow()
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
                if self.source.reports_pages:
                    self._spawn(self._arm(session, navigated["id"]))
                elif (tab := self.tabs.get(self.sessions[session])) is not None:
                    self._stop_opening(tab)

    def _opened(self, info: object) -> Tab | None:
        target = page_id(info)
        if target is None or target in self.tabs:
            return None
        self.order += 1
        tab = Tab(target, str(info.get("url") or ""), str(info.get("title") or ""), order=self.order, opening=self.looked)  # type: ignore[union-attr]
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

    async def _attach(self, tab: Tab) -> None:
        """Follow *tab*'s documents and loads, and where the source places
        tabs by their pages, hear it show, hide and change size, from a world
        its page cannot reach."""
        if self.cdp is None:
            return
        try:
            attached = await self.cdp.call("Target.attachToTarget", {"targetId": tab.target, "flatten": True}, timeout=_CALL_S)
            session = str(attached["sessionId"])
            tab.session = session
            self.sessions[session] = tab.target
            # For each new document's main frame, where the world is armed again.
            await self.cdp.call("Page.enable", None, session, _CALL_S)
            if not self.source.reports_pages:
                # Page.enable answers once the tab's page has committed.
                self._stop_opening(tab)
                return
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

    async def _give_up_opening(self, tab: Tab) -> None:
        """A tab whose page never commits (a link to a download, or to a
        page that sends nothing) is opening no longer once it has had as long
        as a far site takes, so it is neither shown nor spinning for good."""
        await asyncio.sleep(_OPENING_MAX_S)
        self._stop_opening(tab)

    def _stop_opening(self, tab: Tab) -> None:
        if tab.opening:
            tab.opening = False
            self._reshow()

    def _front(self) -> Tab | None:
        return self.source.front(self.tabs)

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

    # -- placing the tab shown --------------------------------------------------

    async def _follow(self) -> None:
        while True:
            await asyncio.sleep(_POLL_S)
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
        """Encode the shown tab from where it is now."""
        async with self.placing:
            await self._place_now()

    async def _place_now(self) -> None:
        tab = self.tabs.get(self.shown or "")
        reports = tab.reports if tab else None
        place = await self.source.locate(self.cdp, tab) if tab else None
        if self.tabs.get(self.shown or "") is not tab or (tab is not None and tab.reports != reports):
            # Another tab was shown, or this one's page reported, while it
            # was located: the place that queued locates it anew, and this
            # one, read off a window of another layout, would put the
            # pointer's clicks off the page shown.
            return
        if not self.viewers:
            return
        if place is None:
            # No tab shown, as when the only one hides or a new one's page
            # never reports, or the shown one not placed for now: what is
            # encoded stays as it was, unless it stays so long enough to say
            # nothing will be whole in the video, which would cut it off or
            # leave it on a picture gone stale. A hub's first place counts
            # too, or its viewers would wait on no picture.
            now = time.monotonic()
            if self.unplaced_since is None:
                self.unplaced_since = now
            elif now - self.unplaced_since >= _UNPLACED_S:
                self._refuse_all()
            return
        self.unplaced_since = None
        self.source.encode(place)

    # -- frames ---------------------------------------------------------------

    def _format(self, message: dict) -> None:
        """A new encoding: each viewer starts again from its first keyframe,
        which comes next."""
        self.announced = message
        self._tell(message)
        for viewer in self.viewers:
            viewer.needs_key = True

    def _unit(self, key: bool, payload: bytes) -> None:
        if self.announced is None:
            return
        unit = frame(BINARY, payload, mask=False)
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

    def _failed(self) -> None:
        _log.warning("video: the source stopped")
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
        """A keyframe from the source, at most one each ``_KEY_AGAIN_S``: one
        asked for sooner comes when that has passed, not never, since a page
        at rest sends no frame that would ask again."""
        if self.key_due is not None:
            return
        wait = self.last_key_ask + _KEY_AGAIN_S - time.monotonic()
        if wait > 0:
            self.key_due = asyncio.get_running_loop().call_later(wait, self._send_key_ask)
        else:
            self._send_key_ask()

    def _send_key_ask(self) -> None:
        self.key_due = None
        self.last_key_ask = time.monotonic()
        self.source.want_key()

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
