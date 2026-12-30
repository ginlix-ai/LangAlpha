"""Where one version of a large file is read by range: the route the server
names for it (``source``), a signed link on the store read directly, or the
mount endpoint's own ``content`` route.

``fetch`` is the one place a ranged read is tried again. A scan of a large
file makes thousands of requests over many minutes, so a passing fault (a cut
connection, a store that is busy, a server restarting) must not fail it: each
request below is a single one that answers, refuses or is ``Lost``, and the
loop here holds the byte reached, the waits and the one deadline.

Versions are named by sha256, never by path, so a read never gets another
version's bytes: once the server no longer holds a version its reads fail
with ESTALE (``Gone``).
"""

from __future__ import annotations

import errno
import random
import sys
import threading
import time
from collections import Counter
from collections.abc import Callable
from concurrent.futures import Future

from .drive_client import DriveClient, Refused
from .drive_ranges import Connections, Lost, Span, get_range
from .drive_tree import Space
from .remote import fail

#: A fetch takes contiguous missing blocks up to this many bytes in one
#: request from the store: the block is what the cache holds and evicts,
#: the request what pays a round trip.
REQUEST_MAX = 8 << 20
#: The same through the server's own route. Each request is one stream from
#: the store through the server, a few MB/s, so throughput comes from how
#: many run at once: 4 MiB read fastest, at about a third of the server's
#: rate per computer.
API_REQUEST_MAX = 4 << 20
#: A link is asked for again this long before it runs out, or a third of its
#: life when that is shorter. Until it does run out it is still read, so the
#: server may be away for as long (a deploy, a restart) with no read failing.
LINK_MARGIN_S = 300.0
#: How long a server that did not answer is left alone: while a link still
#: holds, and with none, when every fetch of the file waits on it.
RENEW_AGAIN_S = 10.0
ASK_AGAIN_S = 1.0
#: How long one range is tried for: no request begins after it, save one the
#: client sends again itself (``drive_client.AGAIN_WITHIN_S``). With the last
#: one running out its timeout that is still within what a read waits for its
#: blocks (``drive_fetch.WAIT_S``), so a fetch that gets nothing does not
#: outlive the read it was for. One whose bytes still come is left to end: they
#: are kept, and the program's next read finds them.
FETCH_FOR_S = 60.0
BACKOFF_MAX_S = 5.0
#: Links in a row the store refuses before the read fails.
LINKS_TRIED = 3
#: Seconds without a byte from the store before another connection is tried.
LINK_TIMEOUT_S = 20.0
#: How long the server's answer that a version is read through its own route
#: is kept before it is asked again (the store may hold it by then).
API_KEEP_S = 900.0
#: Versions whose route is remembered.
KNOWN_MAX = 4096
#: Connections to the store kept alive: one per fetcher.
LINK_CONNECTIONS = 32

#: Answers that pass by themselves: too many requests, or a store, server or
#: proxy that is failing for now.
_PASSING = frozenset({408, 429, 500, 502, 503, 504})


class Gone(OSError):
    """The server no longer holds this version: its reads fail, they never
    turn into another version's bytes."""

    def __init__(self) -> None:
        super().__init__(errno.ESTALE, "this version of the file is no longer held")


class _Known:
    """What the server last said of one version: its answer, which serves
    until ``ends_at``, and when it is next asked. With no answer that serves,
    it is being left alone until then."""

    __slots__ = ("answer", "ends_at", "ask_at", "met")

    def __init__(self) -> None:
        self.answer: dict | None = None
        self.ends_at = 0.0
        self.ask_at = 0.0
        #: What the last ask that failed met.
        self.met = "no answer"


def backoff(failed: int) -> float:
    """Seconds to wait after ``failed`` failures in a row: none after the
    first (a kept-alive connection the far side had closed), then a quarter
    second doubling to ``BACKOFF_MAX_S``, spread so the fetches one fault
    stopped do not all come back at once."""
    if failed < 2:
        return 0.0
    return min(0.25 * 2 ** (failed - 2), BACKOFF_MAX_S) * random.uniform(0.7, 1.3)


class Source:
    def __init__(self, client: DriveClient, counts: Counter[str]) -> None:
        self.client = client
        self.counts = counts
        self._links = Connections(LINK_TIMEOUT_S, LINK_CONNECTIONS)
        self._mu = threading.Lock()
        #: By (space ref, sha256), as are the requests under way.
        self._known: dict[tuple[str, str], _Known] = {}
        self._asking: dict[tuple[str, str], Future[dict]] = {}

    def where(self, space: Space, sha: str) -> dict:
        """The server's ``source`` answer for ``sha``. However many readers
        ask at once, one request answers them all, or fails them all. A link
        near its end is asked for again by one of them while the rest go on
        with it, and serves that one too when the server does not answer.
        ``Lost`` when it does not and no link holds, ``Gone`` when the space
        no longer holds the version."""
        key = (space.ref, sha)
        now = time.monotonic()
        with self._mu:
            known = self._known.get(key) or _Known()
            holds, due = known.ends_at > now, known.ask_at <= now
            asking = self._asking.get(key)
            if holds and (not due or asking is not None):
                return known.answer  # type: ignore[return-value]
            if not holds and not due:
                raise Lost(known.met)
            if asking is None:
                mine = self._asking[key] = Future()
        if asking is not None:
            return asking.result()
        try:
            answer = self._ask(key, known)
        except BaseException as exc:
            mine.set_exception(exc)
            raise
        else:
            mine.set_result(answer)
            return answer
        finally:
            with self._mu:
                del self._asking[key]

    def _ask(self, key: tuple[str, str], known: _Known) -> dict:
        now = time.monotonic()
        try:
            answer = self.client.source(*key)
        except OSError as exc:
            if exc.errno == errno.ENOENT:
                with self._mu:
                    self._known.pop(key, None)
                raise Gone() from None
            if isinstance(exc, Refused) and exc.status not in _PASSING:
                raise
            self.counts["source_failed"] += 1
            known.met = f"the server answered {exc.status}" if isinstance(exc, Refused) else "no answer"
            with self._mu:
                now = time.monotonic()
                holds = known.ends_at > now
                known.ask_at = now + (RENEW_AGAIN_S if holds else ASK_AGAIN_S)
                self._keep(key, known)
                if holds:
                    return known.answer  # type: ignore[return-value]
            raise Lost(known.met) from None
        self.counts["source"] += 1
        if answer.get("via") == "link" and answer.get("url"):
            life = max(float(answer.get("expires_in") or 0), 1.0)
            margin = min(LINK_MARGIN_S, life / 3)
        else:
            answer = {**answer, "via": "api"}
            life, margin = API_KEEP_S, 0.0
        with self._mu:
            known.answer, known.ends_at, known.ask_at = answer, now + life, now + life - margin
            self._keep(key, known)
        return answer

    def _keep(self, key: tuple[str, str], known: _Known) -> None:
        """With the lock. One being asked about stays: a link refused
        meanwhile is marked on it (``_turned_down``)."""
        self._known[key] = known
        if len(self._known) > KNOWN_MAX:
            self._known.pop(next((k for k in self._known if k not in self._asking), key))

    def _turned_down(self, space: Space, sha: str, answer: dict) -> None:
        """The store refused ``answer``'s link: it serves no one again, and
        the server is asked at once, unless another reader has already."""
        with self._mu:
            known = self._known.get((space.ref, sha))
            if known is not None and known.answer is answer:
                known.ends_at = known.ask_at = 0.0

    def request_max(self, space: Space, sha: str) -> int:
        """The most one request should take, by the route last named: a hint
        read from memory, so a read of blocks held here never waits on the
        server."""
        known = self._known.get((space.ref, sha))
        link = known is not None and known.answer is not None and known.answer["via"] == "link"
        return REQUEST_MAX if link else API_REQUEST_MAX

    def fetch(self, space: Space, sha: str, start: int, end: int, sink: Callable[[int, memoryview], None],
              buf: memoryview, *, wanted: Callable[[], None] = lambda: None) -> None:
        """Bytes ``start`` to ``end`` handed to ``sink(offset, chunk)``, each
        once and in order however many requests it takes. ``wanted`` runs
        before each request and may raise to give up. A link the store
        refuses (run out, 403 by the contract and 400 from some stores, or 404
        once it no longer has the bytes) is asked for again: the server then
        names it anew, or answers that the version is gone."""
        want = Span(start, end)
        deadline = time.monotonic() + FETCH_FOR_S
        failed = links = 0
        met = "no answer"

        def give_up() -> OSError:
            print(f"drive: bytes {want.at} to {end} of {sha[:12]} not read: {met}", file=sys.stderr, flush=True)
            return fail(errno.EIO)

        def go_on() -> None:
            wanted()
            if time.monotonic() >= deadline:
                raise give_up()

        while True:
            go_on()
            before, asked = want.at, None
            try:
                answer = self.where(space, sha)
                go_on()
                link = answer["via"] == "link"
                if link:
                    refused = get_range(self._links, answer["url"], {}, want, sink, buf)
                else:
                    refused = self.client.content_into(space.ref, sha, want, sink, buf)
            except Lost as lost:
                met = lost.met
                self.counts["lost"] += 1
            else:
                route = "link" if link else "api"
                if refused is None:
                    self.counts[f"{route}_bytes"] += end - start
                    return
                met = f"{'the store' if link else 'the server'} answered {refused.status}"
                self.counts[f"{route}_{refused.status}"] += 1
                if refused.status >= 300 and refused.status not in _PASSING:
                    if not link:
                        exc = Refused(refused.status, refused.body)
                        raise Gone() if exc.errno == errno.ENOENT else exc
                    links += 1
                    if links >= LINKS_TRIED:
                        raise give_up()
                    self._turned_down(space, sha, answer)
                    continue
                asked = refused.retry_after
            failed = 1 if want.at > before else failed + 1
            wait = max(backoff(failed), min(asked or 0.0, BACKOFF_MAX_S))
            time.sleep(min(wait, max(deadline - time.monotonic(), 0.0)))
