"""The script that makes one computer's disk like another's, run for real
between two folders. It needs the GNU tar every computer has."""

from __future__ import annotations

import http.client
import json
import os
import runpy
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

SCRIPT = (
    Path(__file__).parents[4]
    / "src/harness/core/sandbox/providers/_disk_copy_script.py"
)

pytestmark = [
    pytest.mark.skipif(sys.platform != "linux", reason="needs GNU tar and /proc"),
    pytest.mark.enable_socket,  # the old side listens on loopback, nothing beyond it
]


@pytest.fixture
def copy(tmp_path):
    """Run the copy from ``old`` to ``new`` and return its answer."""
    old, new = tmp_path / "old", tmp_path / "new"
    old.mkdir()
    new.mkdir()
    env = {**os.environ, "DISK_COPY_TOKEN": "token"}
    port_file = tmp_path / "port"
    server = subprocess.Popen(
        [sys.executable, str(SCRIPT), "serve", str(port_file)],
        env={**env, "DISK_COPY_ROOT": str(old)},
    )

    def url() -> str:
        deadline = time.monotonic() + 10
        while not port_file.exists():
            assert time.monotonic() < deadline
            time.sleep(0.02)
        return f"http://127.0.0.1:{port_file.read_text()}"

    def run(token: str = "token") -> dict:
        done = subprocess.run(
            [sys.executable, str(SCRIPT), "pull"],
            env={
                **env,
                "DISK_COPY_ROOT": str(new),
                "DISK_COPY_TOKEN": token,
                "DISK_COPY_URL": url(),
            },
            capture_output=True, text=True, timeout=60, check=True,
        )
        return json.loads(done.stdout)

    run.url = url
    yield old, new, run
    server.kill()
    server.wait()


def test_the_new_disk_ends_up_like_the_old_one(copy):
    old, new, run = copy
    for root in (old, new):
        (root / "removed").mkdir()
        (root / "removed/file").write_text("deleted by its owner")
        (root / "became-a-folder").write_text("a file at first")
    (old / "removed/file").unlink()
    (old / "removed").rmdir()
    (old / "became-a-folder").unlink()
    (old / "became-a-folder").mkdir()
    (old / "became-a-folder/a b\nc").write_text("an odd name")
    (old / "program").write_bytes(os.urandom(5_000_000))
    (old / "program").chmod(0o4755)
    (old / "link").symlink_to("program")

    answer = run()

    assert (answer["copied"], answer["removed"]) == (4, 3)
    assert not (new / "removed").exists()
    assert (new / "became-a-folder/a b\nc").read_text() == "an odd name"
    assert (new / "program").read_bytes() == (old / "program").read_bytes()
    assert (new / "program").stat().st_mode & 0o7777 == 0o4755
    assert os.readlink(new / "link") == "program"


def test_a_file_changed_under_its_old_date_is_copied(copy):
    """As an installer that sets dates back leaves it: same size, mode and
    date as the image's, other content."""
    old, new, run = copy
    for root, text in ((old, "patched"), (new, "shipped")):
        (root / "tool").write_text(text)
        os.utime(root / "tool", ns=(1, 1))
    run()
    assert (new / "tool").read_text() == "patched"


def test_a_disk_that_never_settles_is_not_called_copied(copy, monkeypatch):
    old, new, run = copy
    (old / "log").write_text("0")
    script = runpy.run_path(str(SCRIPT))
    fetch, turns = script["pull"].__globals__["fetch_into"], iter("123456789")

    def written_to_after_each_fetch(*args):
        moved = fetch(*args)
        (old / "log").write_text(next(turns))
        return moved

    monkeypatch.setitem(script["pull"].__globals__, "fetch_into", written_to_after_each_fetch)
    with pytest.raises(RuntimeError, match="'/log'"):
        script["pull"](str(new), run.url(), "token")


def test_what_does_not_fit_is_refused_before_anything_changes(copy, monkeypatch):
    old, new, run = copy
    (old / "big").write_bytes(os.urandom(2_000_000))
    (new / "kept").write_text("still here")
    run_path = runpy.run_path(str(SCRIPT))
    pull, spare = run_path["pull"], run_path["SPARE_BYTES"]
    monkeypatch.setattr(
        os, "statvfs", lambda _: SimpleNamespace(f_bavail=spare + 1_000_000, f_frsize=1)
    )
    with pytest.raises(run_path["TooSmall"]) as refused:
        pull(str(new), run.url(), "token")
    assert refused.value.args[0]["free_bytes"] == 1_000_000
    assert refused.value.args[0]["need_bytes"] >= 2_000_000
    assert (new / "kept").exists()


def test_a_file_with_two_names_takes_its_room_once(copy, monkeypatch):
    """As package caches keep theirs."""
    old, new, run = copy
    (old / "cache").write_bytes(os.urandom(2_000_000))
    os.link(old / "cache", old / "installed")
    script = runpy.run_path(str(SCRIPT))
    room = script["SPARE_BYTES"] + 3_000_000
    monkeypatch.setattr(os, "statvfs", lambda _: SimpleNamespace(f_bavail=room, f_frsize=1))
    script["pull"](str(new), run.url(), "token")
    assert (new / "cache").samefile(new / "installed")


def test_the_only_name_fetched_of_a_file_still_counts():
    """Its other name may be left out, or be the same on both disks."""
    room = runpy.run_path(str(SCRIPT))["room"]
    entry = [0] * 8 + ["1:2", 1000, 5]
    assert room(["/b"], {"/a": entry, "/b": entry}) == 1000
    assert room(["/a", "/b"], {"/a": entry, "/b": entry}) == 1000


def test_only_the_token_opens_the_old_disk(copy):
    old, _new, run = copy
    (old / "file").write_text("private")
    assert "404" in run(token="guess")["error"]


def test_a_body_sent_without_the_token_is_not_waited_for(copy):
    """The port is open to whoever reaches it, and the body goes to memory."""
    _old, _new, run = copy
    link = http.client.HTTPConnection(run.url().removeprefix("http://"), timeout=5)
    link.putrequest("POST", "/guess/pack/0")
    link.putheader("Content-Length", str(10**12))
    link.endheaders()
    assert link.getresponse().status == 404
    link.close()
