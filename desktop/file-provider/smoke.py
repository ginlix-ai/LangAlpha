"""Opt-in macOS smoke test. Use only the dedicated development bundle."""

import hashlib
import json
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

FILES = {"test.txt": b"initial\n"}
NESTED = "team/\u0301notes.txt"
NOTES = {"user/memory/notes.md": b"memory"}
TRANSCRIPT = b'{"text":"fixture"}\n'
WORKSPACE = "8ed22091-0edb-43b7-8324-a4630051644f"
TEAM = "75708cc6-73a0-484e-b817-ef6647d845f9"
KB = "e573f5a4-819e-4f59-9e01-96291307a2b1"
revoked = threading.Event()
unavailable = threading.Event()
failed_listing = threading.Event()
requests = []
conflict = threading.Event()
refused = threading.Event()
create_attempts = []
create_retried = threading.Event()
replaced = threading.Event()
moved = threading.Event()
located = threading.Event()
recovered = threading.Event()
renewed = threading.Event()
used_new_token = threading.Event()


def tag(data):
    return hashlib.sha256(data).hexdigest()


def entry(name):
    data = FILES[name]
    return dict(
        id="id-" + name, kind="file", path=name, size=len(data), sha256=tag(data)
    )


class Fixture(BaseHTTPRequestHandler):
    def answer(self, body, code=200):
        self.send_response(code)
        if isinstance(body, bytes):
            self.send_header("ETag", f'W/"{tag(body)}"')
        else:
            body = json.dumps(body).encode()
            self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def handle_request(self):
        expected = "renewed" if renewed.is_set() else "fixture"
        if self.headers.get("Authorization") != f"Bearer {expected}":
            return self.answer({}, 401)
        if expected == "renewed":
            used_new_token.set()
        url = urlsplit(self.path)
        endpoint = url.path.removeprefix("/api/v1/livefs/finder/")
        query = parse_qs(url.query)
        path = query.get("path", [""])[0]
        requests.append((self.command, endpoint, path))
        if endpoint == "list" and path == "user/memory" and unavailable.is_set():
            failed_listing.set()
            return self.answer({}, 503)
        if endpoint == "list":
            directories = {
                "": ["user", "workspaces"],
                "user": ["memory"],
                f"workspaces/{WORKSPACE}/transcripts": ["1234abcd"],
                f"workspaces/{WORKSPACE}": ["transcripts"],
            }
            rows = [dict(type="dir", name=n) for n in directories.get(path, [])]
            if path == "user/memory":
                value = NOTES["user/memory/notes.md"]
                rows = [
                    dict(
                        type="file",
                        name="notes.md",
                        writable=True,
                        size=len(value),
                        version=tag(value),
                    )
                ]
            if replaced.is_set():
                if path == "user/memory":
                    rows = [dict(type="dir", name="notes.md")]
                elif path == "user/memory/notes.md":
                    rows = [dict(type="file", name="child.txt", size=5, version=tag(b"child"))]
            if path == f"workspaces/{WORKSPACE}/transcripts/1234abcd":
                rows = [
                    dict(
                        type="file",
                        name="thread.jsonl",
                        writable=False,
                        size=len(TRANSCRIPT),
                        version=tag(TRANSCRIPT),
                    )
                ]
            return self.answer(dict(entries=rows, writable=path == "user/memory"))
        if replaced.is_set() and endpoint == "read":
            if path == "user/memory/notes.md/child.txt":
                return self.answer(b"child")
            if path == "user/memory/notes.md":
                return self.answer({}, 404)
        if path in NOTES:
            if endpoint == "read":
                return self.answer(NOTES[path])
            if endpoint == "write" and self.command == "PUT":
                if self.headers.get("If-Match") != f'"{tag(NOTES[path])}"':
                    return self.answer({}, 412)
                data = self.rfile.read(int(self.headers["Content-Length"]))
                NOTES[path] = data
                if data == b"edited memory":
                    # Model the retry after the server stored a lost response.
                    return self.answer({}, 412)
                return self.answer(dict(version=tag(data), size=len(data), as_sent=True))
        if endpoint == "workspaces":
            rows = [dict(id=WORKSPACE, name="Demo")]
            if not revoked.is_set():
                rows.append(dict(id=TEAM, name="Lab (shared)"))
            return self.answer(dict(entries=rows))
        if (
            endpoint == "read"
            and path == f"workspaces/{WORKSPACE}/transcripts/1234abcd/thread.jsonl"
        ):
            return self.answer(TRANSCRIPT)
        if endpoint == "drive/spaces":
            spaces = [dict(ref="personal", name="personal", read_only=False)]
            if not revoked.is_set():
                spaces.extend(
                    [
                        dict(ref=TEAM, name="team-lab", read_only=False),
                        dict(ref=KB, name="kb-team-lab", read_only=True),
                    ]
                )
            return self.answer(
                dict(spaces=[dict(s, max_bytes=1048576) for s in spaces])
            )
        space = query.get("space", [""])[0]
        if space in (TEAM, KB):
            if revoked.is_set():
                return self.answer({}, 404)
            if endpoint == "drive/children":
                return self.answer(
                    dict(
                        entries=[entry("test.txt")],
                        writable=space == TEAM,
                        max_bytes=1048576,
                    )
                )
            if endpoint == "drive/content" and query.get("sha256") == [
                tag(FILES["test.txt"])
            ]:
                return self.answer(FILES["test.txt"])
            return self.answer({}, 403)
        if space != "personal":
            return self.answer({}, 403)
        if endpoint == "drive/locations" and query.get("ids") == ["id-new+file.txt"]:
            located.set()
            return self.answer(dict(paths={"id-new+file.txt": "archive/new+file.txt"}))
        if endpoint == "drive/children":
            if path == "team" and query.get("parent_id") == ["folder"]:
                entries = [
                    dict(id="notes", path=NESTED, kind="file", size=1, sha256=tag(b"x"))
                ]
            elif path == "archive" and query.get("parent_id") == ["archive"] and moved.is_set():
                if located.is_set():
                    recovered.set()
                entries = [dict(entry("new+file.txt"), path="archive/new+file.txt")]
            elif not path:
                entries = [entry(n) for n in FILES if not moved.is_set() or n != "new+file.txt"]
                if moved.is_set():
                    entries.append(dict(id="archive", path="archive", kind="folder", size=0))
                entries.append(dict(id="folder", path="team", kind="folder", size=0))
            else:
                return self.answer({}, 412)
            return self.answer(dict(entries=entries, writable=True, max_bytes=1048576))
        if endpoint == "drive/content":
            if query.get("sha256") == [tag(b"x")]:
                return self.answer(b"x")
            for data in FILES.values():
                if query.get("sha256") == [tag(data)]:
                    return self.answer(data)
        if endpoint == "drive/write" and self.command == "PUT":
            if self.headers.get("If-None-Match") == "*":
                if "entry_id" in query or "If-Match" in self.headers:
                    return self.answer({}, 400)
                data = self.rfile.read(int(self.headers["Content-Length"]))
                if path in FILES:
                    create_attempts.append(("exists", path, data))
                    create_retried.set()
                    return self.answer({}, 409)
                FILES[path] = data
                create_attempts.append(("created", path, data))
                # Lose the reply after commit. A retry must not overwrite it.
                self.close_connection = True
                return
            if path not in FILES or query.get("entry_id") != [entry(path)["id"]]:
                return self.answer({}, 428)
            if conflict.is_set() and path == "test.txt":
                FILES[path] = b"concurrent"
            if self.headers.get("If-Match") != f'"{tag(FILES[path])}"':
                refused.set()
                return self.answer({}, 412)
            FILES[path] = self.rfile.read(int(self.headers["Content-Length"]))
            if FILES[path] == b"normal save":
                return self.answer(dict(entry=entry(path)))
            return self.answer({}, 412)
        return self.answer({}, 404)

    do_GET = do_PUT = handle_request


def wait_for_upload(files, path, expected):
    deadline = time.monotonic() + 15
    while files.get(path) != expected:
        if time.monotonic() >= deadline:
            raise AssertionError(f"Finder did not upload {path}")
        time.sleep(0.1)


def main(app):
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    assert (
        subprocess.check_output(
            [
                "plutil",
                "-extract",
                "CFBundleIdentifier",
                "raw",
                app / "Contents/Info.plist",
            ]
        ).strip()
        == b"ai.langalpha.driveprobe"
    )
    host = app / "Contents/MacOS/FilesHost"

    def run(command, lease=None):
        data = json.dumps(lease).encode() if lease else b""
        return (
            subprocess.check_output([host, command], input=data, timeout=30)
            .decode()
            .strip()
        )

    subprocess.run(["open", "-gj", app, "--args", "status"], check=True, timeout=20)
    assert run("status") == "off", "A previous test domain is still active"
    with ThreadingHTTPServer(("127.0.0.1", 0), Fixture) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        lease = dict(
            account="synthetic",
            computer="fixture",
            fingerprint="synthetic",
            origin=f"http://127.0.0.1:{server.server_port}",
            token="fixture",
            expires=int(time.time()) + 600,
        )
        try:
            status = run("connect", lease)
            assert status == "on", status
            root = Path(run("root"))
            print("Connected", root, flush=True)
            assert root.is_absolute() and root.is_dir()
            transcript = root / "workspaces/Demo/transcripts/1234abcd/thread.jsonl"
            assert transcript.read_bytes() == TRANSCRIPT
            try:
                transcript.write_bytes(b"forbidden")
            except OSError:
                pass
            else:
                raise AssertionError("transcript accepted edits")
            notes = root / "user/memory/notes.md"
            assert notes.read_bytes() == b"memory"
            notes.write_bytes(b"edited memory")
            wait_for_upload(NOTES, "user/memory/notes.md", b"edited memory")
            run("settle")
            assert NOTES["user/memory/notes.md"] == b"edited memory"
            notes.write_bytes(b"normal save")
            wait_for_upload(NOTES, "user/memory/notes.md", b"normal save")
            run("settle")
            drive = root / "Drive/personal"
            file = drive / "test.txt"
            assert file.read_bytes() == b"initial\n"
            assert (drive / NESTED).read_bytes() == b"x"
            # Revoke after enumeration but before the first working-set refresh.
            team = root / "Drive/team-lab"
            kb = root / "Drive/kb-team-lab"
            shared = root / "workspaces/Lab (shared)"
            assert shared.is_dir() and (team / "test.txt").read_bytes() == b"initial\n"
            assert (kb / "test.txt").read_bytes() == b"initial\n"
            try:
                (kb / "test.txt").write_bytes(b"forbidden")
            except OSError:
                pass
            else:
                raise AssertionError("knowledge base accepted edits")
            unavailable.set()
            revoked.set()
            run("refresh")
            for _ in range(30):
                if not any(folder.exists() for folder in (team, kb, shared)):
                    break
                time.sleep(0.5)
            else:
                raise AssertionError("revoked folders still visible")
            assert failed_listing.wait(5), (
                "unrelated folder failure was never exercised"
            )
            assert notes.read_bytes() == b"normal save", "503 evicted cached memory"
            unavailable.clear()
            assert transcript.read_bytes() == TRANSCRIPT
            file.write_bytes(b"edited\n")
            wait_for_upload(FILES, "test.txt", b"edited\n")
            run("settle")
            assert FILES["test.txt"] == b"edited\n", FILES
            file.write_bytes(b"normal save")
            wait_for_upload(FILES, "test.txt", b"normal save")
            run("settle")
            (drive / "new+file.txt").write_bytes(b"new")
            assert create_retried.wait(45), "Finder did not retry the lost create"
            assert create_attempts == [
                ("created", "new+file.txt", b"new"),
                ("exists", "new+file.txt", b"new"),
            ]
            run("settle")
            assert FILES["new+file.txt"] == b"new"
            assert not json.loads(run("binding"))["failed"]
            # Only the ID lookup can find this previously unseen destination.
            moved.set()
            FILES["test.txt"] = b"remote\n"
            run("refresh")
            for _ in range(30):
                if file.read_bytes() == b"remote\n":
                    break
                time.sleep(0.5)
            else:
                raise AssertionError("missed remote update")
            assert located.wait(10), "No lookup for the moved Drive file"
            assert recovered.wait(10), "No archive listing before destination read"
            # The request can precede publication of the working-set changes.
            destination = drive / "archive/new+file.txt"
            deadline = time.monotonic() + 10
            while not destination.exists() or (drive / "new+file.txt").exists():
                if time.monotonic() >= deadline:
                    raise AssertionError("Finder did not publish the Drive move")
                time.sleep(0.1)
            assert destination.read_bytes() == b"new"
            lease = {**lease, "token": "renewed", "expires": lease["expires"] + 600}
            renewed.set()
            assert run("connect", lease) == "on" and Path(run("root")) == root
            assert json.loads(run("binding"))["expires"] == lease["expires"]
            run("refresh")
            assert used_new_token.wait(10), "Extension did not use the renewed lease"
            assert not any(
                e == "write" and "transcripts" in path for _, e, path in requests
            )
            # Reusing the file ID for a folder can leave the open file in place
            # even when the system reports that the item changed.
            with notes.open("rb") as document:
                assert document.read() == b"normal save"
                replaced.set()
                run("refresh")
                for _ in range(30):
                    if notes.is_dir():
                        break
                    time.sleep(0.5)
                else:
                    raise AssertionError("open memory file did not become a folder")
                assert (notes / "child.txt").read_bytes() == b"child"
            # Simulate a concurrent edit at the server after the listing.
            conflict.set()
            file.write_bytes(b"stale")
            # The folder barrier can return before the write is discovered.
            # Use the fixture to establish that the save reached the server.
            assert refused.wait(10), "no conditional upload"
            for _ in range(30):
                if json.loads(run("binding"))["failed"]:
                    break
                time.sleep(0.2)
            else:
                raise AssertionError("no desktop upload warning")
            assert FILES["test.txt"] == b"concurrent"
            assert file.read_bytes() == b"stale"
            conflict.clear()
            # A fresh account must not inherit the divergent local copy.
            assert run("connect", {**lease, "account": "other"}) == "on"
            binding = json.loads(run("binding"))
            assert binding["account"] == "other" and not binding["failed"]
            assert (
                Path(run("root")) / "Drive/personal/test.txt"
            ).read_bytes() == b"concurrent"
            print(
                "Read, refusal, revocation, conditional save, create, refresh, renewal, conflict and account change passed"
            )
        finally:
            run("disconnect")
            assert run("binding") == "null" and run("status") == "off"
            server.shutdown()


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())
