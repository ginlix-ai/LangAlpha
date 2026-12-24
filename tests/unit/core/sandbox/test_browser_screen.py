"""Virtual screen sizing, authenticated startup, reuse and retirement."""

from __future__ import annotations

import fcntl
import io
import os
import socket
import stat
import sys
import time
from unittest.mock import Mock

import pytest

from harness.core.sandbox.browser_runtime import protocol, screen, xclient


@pytest.fixture
def state(tmp_path, monkeypatch):
    monkeypatch.setattr(protocol, "_STATE_ROOT", tmp_path)
    directory = tmp_path / protocol.STATE_DIR
    directory.mkdir()
    return directory


@pytest.mark.parametrize(
    ("page", "scale", "size"),
    [
        ((1280, 800), 1, (1280, 1008)),
        ((1600, 1000), 1, (1600, 1200)),
        ((1600, 1000), 2, (3200, 2400)),
        ((1281, 801), 1, (1296, 1008)),
    ],
)
def test_a_screen_holds_the_page_and_chrome_s_toolbar_in_blocks_of_16(
    page, scale, size
):
    width, height = screen.size_for(page, scale)
    assert (width, height) == size
    assert width >= page[0] * scale and height >= (page[1] + screen._CHROME_PX) * scale


def _running(monkeypatch, found: screen.Screen | None) -> list:
    """Stand *found* in as the running screen; what is ended and started lands
    in the list returned."""
    done: list = []
    monkeypatch.setattr(
        screen, "read_record", lambda name, cls: found if cls is screen.Screen else None
    )
    monkeypatch.setattr(screen, "_alive", lambda pid: pid != 66)
    monkeypatch.setattr(screen, "end", Mock(side_effect=AssertionError("ended")))
    monkeypatch.setattr(
        screen,
        "_start",
        lambda w, h, retired: done.append(("start", w, h, retired)) or ":9",
    )
    return done


@pytest.mark.parametrize("asked", [(1600, 1200), (2000, 1500)])
def test_a_running_screen_at_least_as_big_is_kept(monkeypatch, asked):
    done = _running(monkeypatch, screen.Screen(":3", 10, 2000, 1500))
    assert screen.ensure(*asked) == ":3"
    assert done == []


@pytest.mark.parametrize("asked", [(2048, 1200), (1600, 1600)])
def test_a_smaller_screen_is_retired_for_a_larger_one_not_ended(monkeypatch, asked):
    """A browser still closing may draw on it, and a viewer's reader be on it."""
    done = _running(monkeypatch, screen.Screen(":3", 10, 2000, 1500, retired="7"))
    assert screen.ensure(*asked) == ":9"
    assert done == [("start", *asked, "7 10")]


def test_a_screen_whose_server_is_gone_is_replaced_and_not_retired(monkeypatch):
    done = _running(monkeypatch, screen.Screen(":3", 66, 2000, 1500, retired="7"))
    assert screen.ensure(1280, 1008) == ":9"
    assert done == [("start", 1280, 1008, "7")]


def test_a_screen_is_started_where_none_runs(monkeypatch):
    done = _running(monkeypatch, None)
    assert screen.ensure(1280, 1008) == ":9"
    assert done == [("start", 1280, 1008, "")]


def _spawning(monkeypatch, written: bytes, *, read_only=False) -> dict:
    """An X server that writes *written* to its display fd and stays up."""
    # Keep the fake independent of the host's X11 mount, including on WSL.
    host = Mock(wraps=os)
    host.path.isdir.return_value = True
    host.access.return_value = not read_only
    monkeypatch.setattr(screen, "os", host)
    if read_only:
        monkeypatch.setattr(screen, "sys", Mock(platform="linux"))
    spawned: dict = {"servers": []}

    def popen(argv, **kwargs):
        assert kwargs["stdout"] == screen.subprocess.PIPE
        assert argv[argv.index("-displayfd") + 1] == "1"
        read, write = os.pipe()
        with os.fdopen(write, "wb") as pipe:
            pipe.write(written)
        server = Mock(pid=4321, stdout=os.fdopen(read, "rb"))
        spawned.update(argv=argv, server=server, **kwargs)
        spawned["servers"].append(spawned["server"])
        return spawned["server"]

    monkeypatch.setattr(screen, "which", lambda name: f"/usr/bin/{name}")
    monkeypatch.setattr(screen.subprocess, "Popen", popen)
    return spawned


def test_display_pipe_above_the_select_limit():
    read, write = os.pipe()
    with os.fdopen(read, "rb"), os.fdopen(write, "wb", buffering=0) as pipe:
        try:
            high = fcntl.fcntl(read, fcntl.F_DUPFD, 1024)
        except OSError:
            pytest.skip("descriptor limit below 1025")
        with os.fdopen(high, "rb"):
            pipe.write(b"27\n")
            assert screen._read_display(high, time.monotonic() + 1) == 27


def test_a_screen_starts_where_its_server_names_its_display_and_takes_only_its_cookie(
    state, monkeypatch
):
    spawned = _spawning(monkeypatch, b"42\n")
    assert screen._start(1600, 1200, "") == ":42"
    argv = spawned["argv"]
    assert argv[0] == protocol.VIRTUAL_SCREEN
    assert argv[argv.index("-screen") + 2] == "1600x1200x24"
    server_file = argv[argv.index("-auth") + 1]
    assert server_file != screen.auth_file()
    assert stat.S_IMODE(os.stat(server_file).st_mode) == 0o600
    assert argv[argv.index("-nolisten") + 1] == "tcp"
    assert "-noreset" in argv
    assert protocol.read_record(screen._RECORD, screen.Screen) == screen.Screen(
        ":42", 4321, 1600, 1200
    )
    cookie = state / screen._AUTH
    assert stat.S_IMODE(cookie.stat().st_mode) == 0o600
    # Native clients select the key by display number.
    record = cookie.read_bytes()
    assert record[:2] == b"\xff\xff" and b"MIT-MAGIC-COOKIE-1" in record


@pytest.mark.skipif(
    not sys.platform.startswith("linux"), reason="Linux abstract socket"
)
def test_only_the_listening_process_owns_the_display():
    # Use a number outside the X server's range.
    number = 100000 + os.getpid()
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
        listener.bind(f"\0/tmp/.X11-unix/X{number}")
        listener.listen()
        assert screen._owns_socket(number, os.getpid(), time.monotonic() + 1)
        assert not screen._owns_socket(number, os.getpid() + 1, time.monotonic() + 1)
    assert not screen._owns_socket(number, os.getpid(), time.monotonic() + 1)


def test_read_only_x11_directory_retries_a_collision_and_checks_the_peer(
    state, monkeypatch
):
    monkeypatch.setattr(screen.secrets, "randbelow", Mock(side_effect=[1, 2, 3]))
    spawned = _spawning(monkeypatch, b"1003\n", read_only=True)
    peer = Mock(return_value=True)
    monkeypatch.setattr(screen, "_owns_socket", peer)
    assert screen._start(972, 688, "") == ":1003"
    assert [server.terminate.called for server in spawned["servers"]] == [
        True,
        True,
        False,
    ]
    assert spawned["argv"][1:4] == [":1003", "-nolisten", "unix"]
    assert peer.call_count == 1
    assert peer.call_args.args[:2] == (1003, 4321)


def test_read_only_x11_directory_never_accepts_another_servers_socket(
    state, monkeypatch
):
    monkeypatch.setattr(screen.secrets, "randbelow", lambda n: 5)
    spawned = _spawning(monkeypatch, b"1005\n", read_only=True)
    peer = Mock(return_value=False)
    monkeypatch.setattr(screen, "_owns_socket", peer)
    assert screen.ensure(972, 688) is None
    spawned["server"].terminate.assert_called_once()
    spawned["server"].wait.assert_called_once()
    assert screen.current() is None and screen.unavailable()
    assert peer.call_count == 3
    assert len({call.args[2] for call in peer.call_args_list}) == 1


def test_a_replaced_screen_keeps_its_own_key_but_cannot_access_the_new_screen(
    state, monkeypatch
):
    _spawning(monkeypatch, b"42\n")
    assert screen._start(1280, 1008, "") == ":42"
    first = screen._cookies()[b"42"]
    _spawning(monkeypatch, b"")
    assert screen._start(1600, 1200, "4321") is None
    assert screen._cookies() == {b"42": first}
    assert len(list(state.glob("xauth.server.*"))) == 1

    _spawning(monkeypatch, b"43\n")
    assert screen._start(1600, 1200, "4321") == ":43"
    second = screen._cookies()[b"43"]
    assert first != second
    assert screen._cookies() == {b"42": first, b"43": second}
    assert {p.read_bytes() for p in state.glob("xauth.server.*")} == {
        screen._entry(b"", first),
        screen._entry(b"", second),
    }

    monkeypatch.setattr(screen, "_alive", lambda pid: False)
    screen.end()
    assert not list(state.glob("xauth*"))


def test_reusing_a_display_number_replaces_the_previous_key(state, monkeypatch):
    _spawning(monkeypatch, b"42\n")
    assert screen._start(640, 480, "") == ":42"
    previous = screen._cookies()
    assert screen._start(640, 480, "") == ":42"
    assert set(screen._cookies()) == {b"42"}
    assert screen._cookies() != previous


def test_retired_legacy_displays_keep_their_own_authority(state, monkeypatch):
    # Only the newest legacy server has a display number in the old record.
    protocol.write_record(screen._RECORD, screen.Screen(":4", 42, 640, 480, "41"))
    legacy = state / screen._LEGACY_AUTH
    key = os.urandom(16)
    screen._write_auth(legacy, screen._entry(b"", key))
    _spawning(monkeypatch, b"5\n")
    monkeypatch.setattr(screen, "_alive", lambda pid: True)
    assert screen.ensure(800, 600) == ":5"
    assert screen.current().retired == "41 42"
    assert set(screen._cookies()) == {b"5"}
    assert legacy.read_bytes() == screen._entry(b"", key)

    monkeypatch.setattr(screen, "sys", Mock(platform="linux"))
    monkeypatch.setattr(screen, "_peer_pid", lambda sock: sock)
    monkeypatch.setattr(screen, "_display_pid", lambda n, deadline: n + 38)
    monkeypatch.setattr(
        screen, "_server_auth", lambda pid: screen._LEGACY_AUTH if pid in (41, 42) else None
    )
    for display, pid in ((":3", 41), (":4.0", 42)):
        assert screen.auth_file(display) == str(legacy)
        assert screen.cookie(display, pid) == key
    assert screen.auth_file(":5") == screen.auth_file(":6") == str(state / screen._AUTH)
    with pytest.raises(OSError, match="no longer belongs"):
        screen.cookie(":6", 44)


@pytest.mark.skipif(
    not sys.platform.startswith("linux"), reason="Linux peer credentials"
)
def test_a_replacement_socket_gets_no_handshake(state, monkeypatch):
    protocol.write_record(
        screen._RECORD, screen.Screen(":42", os.getpid() + 1, 640, 480)
    )
    screen._publish(42, os.urandom(16), "")
    monkeypatch.setattr(screen, "_server_auth", lambda pid: screen._LEGACY_AUTH)
    client, server = socket.socketpair()
    with client, server:
        monkeypatch.setattr(xclient, "_dial", lambda display: client)
        with pytest.raises(xclient.XError, match="no longer belongs"):
            xclient.XClient(":42", b"DAMAGE")
        assert server.recv(1) == b""


def test_the_auth_file_is_never_left_empty_or_half_written(state, monkeypatch):
    """An X server that reads an empty authority file takes any local client."""
    _spawning(monkeypatch, b"42\n")
    real = os.fdopen

    class _Full:
        def __init__(self, f) -> None:
            self.f = f

        def __enter__(self):
            return self

        def __exit__(self, *exc) -> None:
            self.f.close()

        def write(self, data: bytes) -> int:
            self.f.write(data[:3])
            raise OSError("no space left on device")

    monkeypatch.setattr(screen.os, "fdopen", lambda fd, mode: _Full(real(fd, mode)))
    assert screen._start(1600, 1200, "") is None
    assert list(state.iterdir()) == []


@pytest.mark.parametrize("written", [b"", b"not a number\n", b"-2\n", b"3", b"1" * 16])
def test_a_server_that_names_no_display_is_ended_and_no_screen_kept(
    state, monkeypatch, written
):
    spawned = _spawning(monkeypatch, written)
    monkeypatch.setattr(screen, "_START_S", 0.05)
    assert screen._start(1600, 1200, "") is None
    spawned["server"].terminate.assert_called_once()
    spawned["server"].wait.assert_called_once()
    assert protocol.read_record(screen._RECORD, screen.Screen) is None


def test_failed_start_reaps_an_unresponsive_server(state, monkeypatch):
    read, write = os.pipe()
    server = Mock(stdout=os.fdopen(read, "rb"))
    server.wait.side_effect = [screen.subprocess.TimeoutExpired("Xvfb", 0), 0]
    monkeypatch.setattr(screen.subprocess, "Popen", Mock(return_value=server))
    with os.fdopen(write, "wb"):
        assert screen._launch(800, 600, "", None, time.monotonic()) is None
    assert server.stdout.closed
    server.terminate.assert_called_once()
    server.kill.assert_called_once()
    assert server.wait.call_count == 2


def test_a_server_whose_record_cannot_be_kept_is_ended(state, monkeypatch):
    """One no record names is one ``end`` could never stop."""
    spawned = _spawning(monkeypatch, b"1000\n", read_only=True)
    monkeypatch.setattr(screen.secrets, "randbelow", lambda n: 0)
    monkeypatch.setattr(screen, "_owns_socket", Mock(return_value=True))
    real = screen.write_record

    def write_record(name, record):
        if name == screen._RECORD:
            raise OSError("no space left on device")
        real(name, record)

    monkeypatch.setattr(screen, "write_record", write_record)
    assert screen._start(1600, 1200, "") is None
    assert len(spawned["servers"]) == 1
    spawned["server"].terminate.assert_called_once()
    spawned["server"].wait.assert_called_once()


def test_no_screen_starts_where_there_is_no_x_server(state, monkeypatch):
    monkeypatch.setattr(screen, "which", lambda name: None)
    monkeypatch.setattr(
        screen.subprocess, "Popen", Mock(side_effect=AssertionError("spawned"))
    )
    assert screen._start(1600, 1200, "") is None


def test_ending_the_screen_stops_its_server_and_takes_its_cookie(state, monkeypatch):
    protocol.write_record(
        screen._RECORD, screen.Screen(":42", 4321, 1600, 1200, retired="55 66")
    )
    protocol.write_state(screen._AUTH, "cookie")
    # The screens it replaced go with it, but for one already gone.
    monkeypatch.setattr(screen, "_alive", lambda pid: pid != 66)
    killed = []
    monkeypatch.setattr(screen.os, "kill", lambda pid, sig: killed.append((pid, sig)))
    screen.end()
    assert killed == [(4321, screen.signal.SIGTERM), (55, screen.signal.SIGTERM)]
    assert not (state / screen._RECORD).exists() and not (state / screen._AUTH).exists()


def test_a_screen_whose_server_is_gone_is_not_current_and_not_killed(
    state, monkeypatch
):
    """Its pid may be another process's by now."""
    protocol.write_record(screen._RECORD, screen.Screen(":42", 4321, 1600, 1200))
    monkeypatch.setattr(screen, "_alive", lambda pid: False)
    monkeypatch.setattr(screen.os, "kill", Mock(side_effect=AssertionError("killed")))
    assert screen.current() is None
    screen.end()
    assert not (state / screen._RECORD).exists()


@pytest.mark.parametrize(
    ("argv", "alive"),
    [
        (lambda auth: [b"/usr/bin/Xvfb", b"-displayfd", b"5", b"-auth", auth], True),
        (lambda auth: [b"Xvfb", b"-auth", auth], True),
        # A pid reused: another program, or another runtime's screen.
        (lambda auth: [b"/usr/bin/python3", b"-auth", auth], False),
        (lambda auth: [b"/usr/bin/Xvfb", b"-auth", b"/elsewhere/xauth"], False),
    ],
)
def test_only_the_runtime_s_own_server_is_its_screen(state, monkeypatch, argv, alive):
    cmdline = b"\0".join(argv(os.fsencode(state / screen._LEGACY_AUTH))) + b"\0"

    def opened(path, mode="r"):
        assert path == "/proc/4321/cmdline"
        return io.BytesIO(cmdline)

    monkeypatch.setattr(screen, "open", opened, raising=False)
    assert screen._alive(4321) is alive
