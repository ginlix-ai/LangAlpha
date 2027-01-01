"""Overlapped calls on one stdio server, against a real process."""

import sys
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from harness.core.sandbox import mcp_client_runtime as m

# Answers out of order: each call sleeps for the seconds it names on its own
# thread, so a reply handed to the wrong call shows.
_SERVER = """
import json, os, sys, threading, time
lock = threading.Lock()
cancelled = []
def say(m):
    with lock:
        print(json.dumps({"jsonrpc": "2.0", **m}), flush=True)
def call(m):
    a = m["params"]["arguments"]
    if a.get("die"):
        os._exit(3)
    if a.get("hang"):
        return
    if a.get("cancelled"):
        return say({"id": m["id"], "result": cancelled})
    time.sleep(a.get("s", 0))
    say({"id": m["id"], "result": {"n": a["n"], "pid": os.getpid()}})
for line in sys.stdin:
    m = json.loads(line)
    if m["method"] == "server/discover":
        say({"id": m["id"], "error": {"code": -32601, "message": "no"}})
    elif m["method"] == "initialize":
        say({"id": m["id"], "result": {"protocolVersion": "2025-11-25", "capabilities": {}}})
    elif m["method"] == "notifications/cancelled":
        cancelled.append(m["params"]["requestId"])
    elif m["method"] == "tools/call":
        threading.Thread(target=call, args=(m,)).start()
"""


@pytest.fixture
def server(monkeypatch):
    def use(limit, *, untrusted=False):
        cfg = m._normalize(
            "s",
            {
                "command": sys.executable,
                "args": ["-c", _SERVER],
                "untrusted": untrusted,
                "concurrent_calls": limit,
            },
        )
        monkeypatch.setattr(m, "_SERVER_CONFIGS", {"s": cfg})
        return lambda timeout=20.0, **a: m._stdio_reply("s", "t", a, timeout=timeout)

    yield use
    m.drop_server("s")


def test_each_overlapped_call_gets_its_own_reply(server):
    call = server(8)
    call(n=-1)
    started = time.monotonic()
    with ThreadPoolExecutor(8) as pool:
        replies = list(pool.map(lambda n: call(n=n, s=0.8 - n / 10), range(8)))
    assert [r["result"]["n"] for r in replies] == list(range(8))
    assert len({r["result"]["pid"] for r in replies}) == 1
    # One at a time these take 3.6 s.
    assert time.monotonic() - started < 2.5


def test_an_untrusted_server_is_still_asked_one_at_a_time(server):
    server(8, untrusted=True)
    assert m.call_limit("s") == 1


def test_a_dead_server_fails_the_calls_on_it_and_the_next_starts_another(server):
    call = server(8)
    first = call(n=0)["result"]["pid"]
    with ThreadPoolExecutor(2) as pool:
        waiting = pool.submit(call, n=1, s=15)
        time.sleep(0.3)
        killer = pool.submit(call, n=2, die=True)
        for future in (waiting, killer):
            with pytest.raises(RuntimeError, match="closed connection"):
                future.result(timeout=10)
    assert call(n=3)["result"]["pid"] != first


def test_a_timeout_ends_the_server_only_when_it_answered_nobody(server):
    call = server(8)
    pid = call(n=0)["result"]["pid"]
    with ThreadPoolExecutor(1) as pool:
        hung = pool.submit(call, timeout=1.0, n=1, hang=True)
        time.sleep(0.3)
        call(n=2)
        with pytest.raises(RuntimeError, match="timed out"):
            hung.result(timeout=10)
    assert call(n=3)["result"]["pid"] == pid
    # Nor is it left working on the call given up on.
    assert len(call(cancelled=True)["result"]) == 1

    with pytest.raises(RuntimeError, match="timed out"):
        call(timeout=0.5, n=4, hang=True)
    assert call(n=5)["result"]["pid"] != pid


def test_a_call_short_of_time_leaves_the_server_to_the_others(server):
    call = server(8)
    pid = call(n=0)["result"]["pid"]
    with ThreadPoolExecutor(1) as pool:
        slow = pool.submit(call, n=1, s=1.5)
        time.sleep(0.2)
        with pytest.raises(RuntimeError, match="timed out"):
            call(timeout=0.4, n=2, hang=True)
        assert slow.result(timeout=10)["result"] == {"n": 1, "pid": pid}


def test_a_stuck_server_is_replaced_though_calls_keep_coming(server, monkeypatch):
    monkeypatch.setattr(m, "_CALL_TIMEOUT", 1.0)
    call = server(8)
    pid = call(n=0)["result"]["pid"]
    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(call, timeout=1.1, n=1, hang=True)
        time.sleep(0.5)
        second = pool.submit(call, timeout=5.0, n=2, hang=True)
        for future in (first, second):
            with pytest.raises(RuntimeError, match="timed out"):
                future.result(timeout=3)
    assert call(n=3)["result"]["pid"] != pid


def test_a_call_that_cannot_be_written_gives_its_turn_back(server):
    call = server(2)
    for _ in range(3):
        with pytest.raises(TypeError):
            call(n=object())
    assert call(timeout=5.0, n=1)["result"]["n"] == 1


def test_a_call_waiting_for_room_leaves_the_server_to_be_told_of_a_timeout(server):
    call = server(2)
    call(n=0)
    with ThreadPoolExecutor(4) as pool:
        hung = pool.submit(call, timeout=1.5, n=1, hang=True)
        time.sleep(0.2)
        slow = pool.submit(call, n=2, s=1.0)
        time.sleep(0.2)
        after = pool.submit(call, n=3, s=2.0)
        time.sleep(0.2)
        waiting = pool.submit(call, n=4)
        with pytest.raises(RuntimeError, match="timed out"):
            hung.result(timeout=10)
        for future in (slow, after, waiting):
            future.result(timeout=10)
    assert len(call(cancelled=True)["result"]) == 1


def test_ending_a_dead_server_leaves_its_replacement_alone(server, monkeypatch):
    call = server(8)
    call(n=0)
    dead = m._server_processes["s"]
    old = m._PROTO["s"]
    with ThreadPoolExecutor(1) as pool:

        class Slow(dict):
            """Lets the next call start the replacement halfway through the clean-up."""

            next_call = None

            def pop(self, *args):
                gone = super().pop(*args)
                if self.next_call is None:
                    self.next_call = pool.submit(call, n=1)
                    until = time.monotonic() + 1.5
                    while m._PROTO.get("s") is old and time.monotonic() < until:
                        time.sleep(0.01)
                return gone

        processes = Slow(m._server_processes)
        monkeypatch.setattr(m, "_server_processes", processes)
        m._kill_server("s", dead)
        first = processes.next_call.result(10)["result"]
    assert call(n=2)["result"]["pid"] == first["pid"]
    m.drop_server("s")
