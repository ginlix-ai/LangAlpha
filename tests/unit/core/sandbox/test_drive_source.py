"""A read of a large file outlives a store that is busy, a link that ran out
and a server that is restarting; it ends when the version is gone, or when
none of that passes."""

from __future__ import annotations

import contextlib
import errno
import http.server
import os
import threading
import time
from collections import Counter
from concurrent.futures import Future
from types import SimpleNamespace

import pytest

from harness.core.sandbox.livefs_runtime import drive_fetch, drive_source, remote
from harness.core.sandbox.livefs_runtime.drive_client import AGAIN_WITHIN_S, RANGE_TIMEOUT_S, DriveClient, Refused
from harness.core.sandbox.livefs_runtime.drive_ranges import Answer, Lost, Span
from harness.core.sandbox.livefs_runtime.drive_source import Gone, Source
from harness.core.sandbox.livefs_runtime.drive_tree import Space
from harness.core.sandbox.livefs_runtime.remote import REQUEST_TIMEOUT_S

pytestmark = [pytest.mark.enable_socket, pytest.mark.needs_host("loopback")]

DATA = os.urandom(64 * 1024)
SHA = "a" * 64
SPACE = Space("personal", "personal")


class _Store(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    #: What the next requests are answered with: a status, or ("cut", bytes).
    script: list = []
    asked: list[tuple[str, str]] = []

    def do_GET(self):  # noqa: N802 - the stdlib's name
        self.asked.append((self.path.partition("?")[0], self.headers["Range"]))
        step = self.script.pop(0) if self.script else 206
        if isinstance(step, int) and step != 206:
            page = b"<html>" if step == 200 else b""
            self.send_response(step)
            self.send_header("Content-Length", str(len(page)))
            self.end_headers()
            self.wfile.write(page)
            return
        first, last = (int(x) for x in self.headers["Range"].removeprefix("bytes=").split("-"))
        body = DATA[first : last + 1]
        self.send_response(206)
        self.send_header("Content-Range", f"bytes {first}-{last}/{len(DATA)}")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if step != 206:
            self.wfile.write(body[: step[1]])
            self.close_connection = True
            return
        self.wfile.write(body)

    def log_message(self, *args):
        pass


@pytest.fixture
def store(monkeypatch):
    monkeypatch.setattr(drive_source, "backoff", lambda failed: 0.0)
    monkeypatch.setattr(drive_source, "ASK_AGAIN_S", 0.0)
    _Store.script, _Store.asked = [], []
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Store)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()
    server.server_close()


class _Server:
    """Names link 1, 2, ... for the version, or fails as ``script`` says."""

    def __init__(self, store: str = "http://store", life: int = 900) -> None:
        self.store, self.life = store, life
        self.script: list[Exception] = []
        self.calls = 0
        self.links = 0

    def source(self, ref, sha):
        self.calls += 1
        if self.script:
            raise self.script.pop(0)
        self.links += 1
        return {"via": "link", "url": f"{self.store}/{self.links}?x=1", "expires_in": self.life}


def _away(times: int) -> list[Exception]:
    return [OSError(errno.EIO, "no answer") if i % 2 else Refused(502, b"<html>") for i in range(times)]


def _fetch(source: Source, start: int = 1000, end: int = 60000) -> bytes:
    got = bytearray(len(DATA))
    seen = Counter()

    def sink(at, chunk):
        got[at : at + len(chunk)] = chunk
        seen.update(range(at, at + len(chunk)))

    source.fetch(SPACE, SHA, start, end, sink, memoryview(bytearray(4096)))
    assert set(seen.values()) == {1} and len(seen) == end - start, "a byte written twice, or not at all"
    return bytes(got[start:end])


def test_a_busy_store_is_waited_out_on_the_same_link(store):
    _Store.script = [503, 503, ("cut", 5000), 500, 429, 503]
    server = _Server(store)
    source = Source(server, Counter())
    assert _fetch(source) == DATA[1000:60000]
    assert server.calls == 1
    assert source.counts["link_503"] == 3 and source.counts["link_bytes"] == 59000


def test_a_store_that_stays_busy_ends_the_read_and_says_why(store, monkeypatch, capsys):
    monkeypatch.setattr(drive_source, "FETCH_FOR_S", 0.3)
    monkeypatch.setattr(drive_source, "backoff", lambda failed: 0.05)
    _Store.script = [503] * 1000
    began = time.monotonic()
    with pytest.raises(OSError) as failed:
        _fetch(Source(_Server(store), Counter()))
    assert failed.value.errno == errno.EIO and time.monotonic() - began < 5
    assert "bytes 1000 to 60000 of aaaaaaaaaaaa not read: the store answered 503" in capsys.readouterr().err


def test_a_proxys_page_never_becomes_the_start_of_a_file(store):
    """Answered 200 where the store is behind a proxy that is restarting: the
    range is asked for again from its start."""
    _Store.script = [200, 200]
    source = Source(_Server(store), Counter())
    assert _fetch(source, 0, 9000) == DATA[:9000]
    assert [r for _, r in _Store.asked] == ["bytes=0-8999"] * 3 and source.counts["link_200"] == 2


def test_a_store_out_of_reach_for_a_while_is_waited_for(store, monkeypatch):
    _Store.script = [("cut", 5000), *[("cut", 0)] * 15]
    source = Source(_Server(store), Counter())
    assert _fetch(source) == DATA[1000:60000]
    assert source.counts["lost"] == 16


def test_a_disk_that_fails_ends_the_fetch_at_once(store):
    def sink(at, chunk):
        raise OSError(errno.EROFS, "read-only")

    with pytest.raises(OSError) as failed:
        Source(_Server(store), Counter()).fetch(SPACE, SHA, 0, 9000, sink, memoryview(bytearray(4096)))
    assert failed.value.errno == errno.EROFS and len(_Store.asked) == 1


def test_a_link_refused_part_way_is_named_anew_and_the_range_goes_on(store):
    _Store.script = [("cut", 5000), 403]
    server = _Server(store)
    assert _fetch(Source(server, Counter())) == DATA[1000:60000]
    paths = [p for p, _ in _Store.asked]
    assert paths == ["/1", "/1", "/2"] and _Store.asked[-1][1] == "bytes=6000-59999"


def test_a_store_that_refuses_every_link_ends_the_read(store):
    _Store.script = [403] * 10
    with pytest.raises(OSError):
        _fetch(Source(_Server(store), Counter()))
    assert len(_Store.asked) == drive_source.LINKS_TRIED


def test_a_server_away_is_waited_for_when_there_is_no_link(store):
    server = _Server(store)
    server.script = _away(6)
    assert _fetch(Source(server, Counter())) == DATA[1000:60000]
    assert server.calls == 7


def test_a_server_away_is_asked_once_for_every_reader(monkeypatch):
    """However many fetches of a file wait on it, a server that does not
    answer gets one request, then is left alone for a moment."""
    clock = [1000.0]
    monkeypatch.setattr(drive_source, "time", SimpleNamespace(monotonic=lambda: clock[0], sleep=time.sleep))
    server = _Server()
    server.script = _away(10_000)
    source = Source(server, Counter())

    def read():
        with pytest.raises(Lost):
            source.where(SPACE, SHA)

    readers = [threading.Thread(target=read) for _ in range(8)]
    for r in readers:
        r.start()
    for r in readers:
        r.join(10)
    assert server.calls == 1
    clock[0] += drive_source.ASK_AGAIN_S
    read()
    assert server.calls == 2


def test_no_wait_runs_past_the_deadline(store, monkeypatch):
    monkeypatch.setattr(drive_source, "FETCH_FOR_S", 0.2)
    monkeypatch.setattr(drive_source, "backoff", lambda failed: 30.0)
    _Store.script = [503] * 10
    began = time.monotonic()
    with pytest.raises(OSError):
        _fetch(Source(_Server(store), Counter()))
    assert time.monotonic() - began < 5


def test_a_server_away_for_good_ends_the_read_and_says_why(monkeypatch, capsys):
    monkeypatch.setattr(drive_source, "FETCH_FOR_S", 0.3)
    monkeypatch.setattr(drive_source, "backoff", lambda failed: 0.05)
    server = _Server()
    server.script = [Refused(429, b"")] * 10_000
    began = time.monotonic()
    with pytest.raises(OSError):
        _fetch(Source(server, Counter()))
    assert time.monotonic() - began < 2
    assert "not read: the server answered 429" in capsys.readouterr().err


def test_a_fetch_that_gets_nothing_ends_before_its_read_does():
    """The last request begins inside the deadline and may run out its
    timeout: the server's, or the one of the far side it named."""
    slowest = max(REQUEST_TIMEOUT_S, drive_source.LINK_TIMEOUT_S, RANGE_TIMEOUT_S)
    assert drive_source.FETCH_FOR_S + AGAIN_WITHIN_S + slowest < drive_fetch.WAIT_S


@pytest.mark.parametrize("met", [401, 429, "lost"])
@pytest.mark.parametrize("route", ["source", "content"])
def test_the_client_sends_nothing_again_late(store, tmp_path, monkeypatch, route, met):
    """A slow failure is the fetch's to go on from, which has a deadline; one
    that came at once is still asked again here."""
    config = tmp_path / "config.json"
    config.write_text(f'{{"base_url": "{store}", "token": "t"}}')
    clock, sent = {"t": 1000.0}, []
    client = DriveClient(str(config))
    monkeypatch.setattr(remote.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(remote.time, "sleep", lambda s: None)

    def exchange(took, answered):
        sent.append(clock["t"])
        clock["t"] += took
        if met == "lost":
            raise answered
        return met

    def ask(took):
        clock["t"], sent[:] = 1000.0, []
        if route == "content":
            monkeypatch.setattr("harness.core.sandbox.livefs_runtime.drive_client.get_range",
                                lambda *a: Answer(exchange(took, Lost())))
            with contextlib.suppress(Lost):
                client.content_into("personal", SHA, Span(0, 9), lambda at, b: None, memoryview(bytearray(9)))
        else:
            monkeypatch.setattr(client.quick, "_exchange", lambda *a: (
                SimpleNamespace(status=exchange(took, remote._Failed(timeout=False)), getheader=lambda name: "0"), b""))
            with pytest.raises(OSError):
                client.source("personal", SHA)
        return len(sent)

    assert ask(AGAIN_WITHIN_S - 2) == (1 if route == "content" and met != 401 else 2)
    assert ask(AGAIN_WITHIN_S) == 1


@pytest.mark.parametrize("slow", ["server", "store"])
def test_no_request_begins_after_the_deadline(store, monkeypatch, slow):
    """A server that took the time to name a link, or a store that took it to
    refuse one: neither leaves another request to make."""
    clock = {"t": 1000.0}
    monkeypatch.setattr(drive_source.time, "monotonic", lambda: clock["t"])
    server = _Server(store)
    plain, turned_down = server.source, Source._turned_down

    def late(*args, then):
        clock["t"] += drive_source.FETCH_FOR_S
        return then(*args)

    if slow == "server":
        monkeypatch.setattr(server, "source", lambda *a: late(*a, then=plain))
    else:
        _Store.script = [403] * 10
        monkeypatch.setattr(Source, "_turned_down", lambda *a: late(*a, then=turned_down))
    with pytest.raises(OSError):
        _fetch(Source(server, Counter()))
    assert server.calls == 1 and len(_Store.asked) == (0 if slow == "server" else 1)


@pytest.mark.parametrize("refusal,seen", [
    (Refused(404, b'{"code": "not_found"}'), Gone),
    (Refused(403, b'{"code": "forbidden"}'), Refused),
])
def test_readers_who_asked_together_share_a_refusal(monkeypatch, refusal, seen):
    release, joined = threading.Event(), threading.Semaphore(0)

    class Shared(Future):
        def result(self, timeout=None):
            joined.release()
            return super().result(timeout)

    monkeypatch.setattr(drive_source, "Future", Shared)
    server = _Server()

    def source(ref, sha):
        server.calls += 1
        release.wait()
        raise refusal

    server.source = source
    shared, met = Source(server, Counter()), []

    def read():
        with pytest.raises(OSError) as failed:
            shared.where(SPACE, SHA)
        met.append(type(failed.value))

    readers = [threading.Thread(target=read) for _ in range(12)]
    for r in readers:
        r.start()
    try:
        assert all(joined.acquire(timeout=30) for _ in range(11)), "a reader that did not wait for the first"
    finally:
        release.set()
    for r in readers:
        r.join(10)
    assert server.calls == 1 and met == [seen] * 12


def test_what_is_remembered_of_versions_is_bounded(monkeypatch):
    monkeypatch.setattr(drive_source, "KNOWN_MAX", 3)
    server = _Server()
    source = Source(server, Counter())
    server.script = _away(20)
    for n in range(20):
        with pytest.raises(Lost):
            source.where(SPACE, f"{n:064d}")
    assert len(source._known) == 3


def test_a_link_refused_while_it_is_renewed_is_not_brought_back(monkeypatch):
    """Even when other versions crowd out what is remembered meanwhile: the
    renewal that then fails does not hand the refused link on."""
    monkeypatch.setattr(drive_source, "KNOWN_MAX", 1)
    server = _Server()
    source = Source(server, Counter())
    first = source.where(SPACE, SHA)
    _aged(source, -1, 200)
    plain = server.source

    def meanwhile(ref, sha):
        server.source = plain
        source.where(SPACE, "b" * 64)
        source._turned_down(SPACE, SHA, first)
        raise OSError(errno.EIO, "no answer")

    server.source = meanwhile
    with pytest.raises(Lost):
        source.where(SPACE, SHA)


def test_a_fetch_nobody_wants_any_more_ends_while_the_store_is_down(store):
    """A read ahead given up on is noticed between tries: a store that only
    refuses never brings the bytes it used to be noticed on."""
    _Store.script = [503] * 1000

    class Dropped(Exception):
        pass

    def wanted():
        if len(_Store.asked) == 3:
            raise Dropped

    with pytest.raises(Dropped):
        Source(_Server(store), Counter()).fetch(SPACE, SHA, 0, 9000, lambda at, b: None,
                                                memoryview(bytearray(4096)), wanted=wanted)


def test_the_waits_grow_and_start_at_none():
    waits = [drive_source.backoff(n) for n in range(1, 9)]
    assert waits[0] == 0.0 and 0.1 < waits[1] < 0.4
    assert max(waits) <= drive_source.BACKOFF_MAX_S * 1.3


def test_a_version_gone_or_a_refusal_for_good_is_not_waited_on():
    server = _Server()
    server.script = [Refused(404, b'{"code": "not_found"}')]
    with pytest.raises(Gone):
        Source(server, Counter()).where(SPACE, SHA)
    server.script = [Refused(403, b'{"code": "forbidden"}')]
    with pytest.raises(OSError):
        Source(server, Counter()).where(SPACE, SHA)
    assert server.calls == 2


def _aged(source: Source, renew_in: float, ends_in: float) -> None:
    now = time.monotonic()
    known = source._known[(SPACE.ref, SHA)]
    known.ask_at, known.ends_at = now + renew_in, now + ends_in


def test_a_link_near_its_end_serves_while_the_server_is_away():
    server = _Server()
    source = Source(server, Counter())
    first = source.where(SPACE, SHA)
    _aged(source, -1, 200)
    server.script = _away(1)
    assert source.where(SPACE, SHA) is first
    assert source.where(SPACE, SHA) is first
    assert server.calls == 2, "asked again on every read"
    _aged(source, -1, 200)
    assert source.where(SPACE, SHA)["url"] == "http://store/2?x=1"


def test_a_link_run_out_or_refused_is_never_the_answer():
    server = _Server()
    source = Source(server, Counter())
    first = source.where(SPACE, SHA)
    _aged(source, -1, -1)
    second = source.where(SPACE, SHA)
    assert second is not first
    source._turned_down(SPACE, SHA, second)
    third = source.where(SPACE, SHA)
    assert third is not second
    source._turned_down(SPACE, SHA, second)
    assert source.where(SPACE, SHA) is third, "a link already replaced asked for again"
    source._turned_down(SPACE, SHA, third)
    server.script = _away(1)
    with pytest.raises(Lost):
        source.where(SPACE, SHA)


def test_readers_go_on_with_a_link_while_one_renews_it():
    asked, release = threading.Event(), threading.Event()
    server = _Server()
    source = Source(server, Counter())
    first = source.where(SPACE, SHA)
    _aged(source, -1, 200)
    plain = server.source

    def slow(ref, sha):
        asked.set()
        release.wait(5)
        return plain(ref, sha)

    server.source = slow
    renewer = threading.Thread(target=source.where, args=(SPACE, SHA))
    renewer.start()
    assert asked.wait(5)
    began = time.monotonic()
    assert source.where(SPACE, SHA) is first and time.monotonic() - began < 1
    release.set()
    renewer.join(5)
    assert source.where(SPACE, SHA) is not first


def test_a_link_is_renewed_well_before_it_ends():
    source = Source(_Server(life=900), Counter())
    began = time.monotonic()
    source.where(SPACE, SHA)
    known = source._known[(SPACE.ref, SHA)]
    assert 595 <= known.ask_at - began <= 605 and 895 <= known.ends_at - began <= 905
    short = Source(_Server(life=30), Counter())
    short.where(SPACE, SHA)
    known = short._known[(SPACE.ref, SHA)]
    assert 9 <= known.ends_at - known.ask_at <= 11


def test_the_servers_own_route_goes_on_past_a_throttle_part_way(store, tmp_path, monkeypatch):
    """A 429 on the connection that took over from one cut off: what was
    handed over stays, only the rest is asked for, and every request takes
    its turn in the daemon's pace."""
    config = tmp_path / "config.json"
    config.write_text(f'{{"base_url": "{store}", "token": "t"}}')
    client = DriveClient(str(config))
    monkeypatch.setattr(client, "source", lambda ref, sha: {"via": "api"})
    paced = []
    monkeypatch.setattr(client.quick, "_pace", lambda: paced.append(1))
    _Store.script = [("cut", 5000), 429, ("cut", 7000), 503]
    assert _fetch(Source(client, Counter())) == DATA[1000:60000]
    assert [r for _, r in _Store.asked] == [
        "bytes=1000-59999", "bytes=6000-59999", "bytes=6000-59999", "bytes=13000-59999", "bytes=13000-59999"]
    assert len(paced) == len(_Store.asked)


def test_the_route_is_a_hint_that_never_waits_on_the_server():
    server = _Server()
    source = Source(server, Counter())
    assert source.request_max(SPACE, SHA) == drive_source.API_REQUEST_MAX and server.calls == 0
    source.where(SPACE, SHA)
    _aged(source, -1, -1)
    assert source.request_max(SPACE, SHA) == drive_source.REQUEST_MAX and server.calls == 1
