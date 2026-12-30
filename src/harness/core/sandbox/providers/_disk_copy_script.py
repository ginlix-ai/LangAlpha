"""Make this computer's disk the same as another one's. Runs on both of them.

Sent to the computers as it is, so it imports only the standard library. The
old one runs ``serve`` and the new one ``pull``: ``pull`` compares the two
trees, removes what only it has, fetches what differs and compares again. Two
computers made from one image differ only by what was done on the old one, so
that is all that travels.

A tree is compared by what ``rsync -X`` looks at: type, mode, owner, size,
mtime, link target and extended attributes. The content comes as one compressed ``tar``, cut into blocks
fetched side by side, because the link between two computers is slow per
connection and not in total.
"""

import concurrent.futures
import errno
import hashlib
import http.client
import http.server
import json
import os
import shutil
import ssl
import stat
import subprocess
import sys
import threading
import urllib.parse
import zlib

# What belongs to the running system rather than to its owner. ``rlp`` is
# Daytona's, written at each boot. Each side adds its own mount points.
SKIP = (
    "/dev", "/proc", "/run", "/sys", "/tmp", "/etc/rlp", "/.rlp-launch",
    "/etc/hostname", "/etc/hosts", "/etc/machine-id", "/etc/mtab", "/etc/resolv.conf",
)
BLOCK = 2 * 1024 * 1024
FETCHERS = 16
SCANNERS = 32
# Blocks the old side keeps: every fetcher's, and as many again made ahead.
WINDOW = 3 * FETCHERS
TRIES = 5
PASSES = 3
# How much of an entry says what it is.
WHAT = 8
# The old side stops on its own, should nobody be left to stop it.
SERVES_S = 45 * 60
# Room the new disk must have left once everything is on it.
SPARE_BYTES = 256 * 1024 * 1024


class TooSmall(Exception):
    pass


def mounts():
    with open("/proc/self/mounts", encoding="utf-8", errors="surrogateescape") as f:
        points = [line.split(" ")[1] for line in f]
    # The kernel writes a space, a tab, a newline and a backslash in octal.
    for code, char in ((r"\040", " "), (r"\011", "\t"), (r"\012", "\n"), (r"\134", "\\")):
        points = [p.replace(code, char) for p in points]
    return [p for p in points if p != "/"]


def attributes(path):
    """Its extended attributes, which hold capabilities and access lists."""
    try:
        return {
            name: os.getxattr(path, name, follow_symlinks=False).hex()
            for name in os.listxattr(path, follow_symlinks=False)
        }
    except OSError as e:
        if e.errno in (errno.ENOTSUP, errno.ENODATA, errno.ENOENT):
            return {}
        raise


def look(root, skip, parent):
    """What *parent* holds: each path, and what it is."""
    try:
        entries = list(os.scandir(root + parent + "/"))
    except FileNotFoundError:
        return []
    found = []
    for entry in entries:
        path = parent + "/" + entry.name
        if path in skip:
            continue
        try:
            st = entry.stat(follow_symlinks=False)
            target = os.readlink(entry.path) if entry.is_symlink() else ""
        except FileNotFoundError:
            continue
        kind = stat.S_IFMT(st.st_mode)
        if kind == stat.S_IFSOCK:
            continue
        is_file = kind == stat.S_IFREG
        found.append((path, [
            kind,
            0 if target else stat.S_IMODE(st.st_mode),
            st.st_uid,
            st.st_gid,
            st.st_size if is_file else 0,
            st.st_mtime_ns if is_file else 0,
            target,
            attributes(entry.path),
            # The rest says nothing of what it is: which file on the disk, if
            # that one has other names too, what it takes up, and when it was
            # last written to in any way (``differing``).
            f"{st.st_dev}:{st.st_ino}" if is_file and st.st_nlink > 1 else "",
            st.st_blocks * 512 if is_file else 4096,
            st.st_ctime_ns if is_file else 0,
        ]))
    return found


def scan(root, skip):
    """Every path under *root* (empty for the whole computer) but those in
    *skip*. Many folders at once: a computer that has just booted reads each
    from a disk across the network."""
    skip, tree, dirs = set(skip), {}, [""]
    with concurrent.futures.ThreadPoolExecutor(SCANNERS) as pool:
        while dirs:
            level = list(pool.map(lambda parent: look(root, skip, parent), dirs))
            dirs = [path for found in level for path, e in found if e[0] == stat.S_IFDIR]
            for found in level:
                tree.update(found)
    return tree


def room(fetch, theirs):
    """What fetching takes up. A file with several names is sent once.
    Replacing one of the image's files frees nothing: the disk is a layer over
    the image and never held it."""
    seen, need = set(), 0
    for path in fetch:
        link, size = theirs[path][-3:-1]
        if not link or link not in seen:
            seen.add(link)
            need += size
    return need


def differing(mine, theirs, skip, fetched):
    """The paths to fetch and the ones to remove first, children before parents.

    A file that looks the same may still hold something else, where a program
    set its date back. Only a write sets ``ctime``, and a file nobody wrote to
    has its image's on both sides; so one is taken for the same if both agree
    on that, or if it was *fetched* as it still is there.
    """
    # A folder something skipped lives in stays with it.
    holders = {p[:i] for p in skip for i, c in enumerate(p) if c == "/"}

    def same(path, there):
        here = mine.get(path)
        if here is None or here[:WHAT] != there[:WHAT]:
            return False
        return here[-1] == there[-1] or fetched.get(path) == there

    def kept(path):
        while path:
            if path in skip:
                return False
            path = path.rpartition("/")[0]
        return True

    fetch = [p for p, e in theirs.items() if not same(p, e) and kept(p)]
    remove = [
        p
        for p, e in mine.items()
        if (p not in theirs or theirs[p][0] != e[0]) and p not in holders and kept(p)
    ]
    return sorted(fetch), sorted(remove, reverse=True)


# -- The old computer --


class Pack:
    """The files asked for, as numbered blocks; an old block goes once every
    fetcher is well past it."""

    def __init__(self, root, names):
        self.blocks, self.made, self.asked = {}, 0, 0
        self.end = self.error = None
        self.turn = threading.Condition()
        threading.Thread(target=self._fill, args=(root, names), daemon=True).start()

    def _fill(self, root, names):
        try:
            tar = subprocess.Popen(
                ["tar", "-C", root or "/", "--format=posix", "--numeric-owner", "--sparse", "--acls",
                 "--xattrs", "--no-recursion", "--null", "--verbatim-files-from", "-T", "-",
                 "-cf", "-"],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            )
            errors = []
            sides = [
                threading.Thread(target=lambda: errors.append(tar.stderr.read()), daemon=True),
                threading.Thread(target=self._feed, args=(tar.stdin, names), daemon=True),
            ]
            for side in sides:
                side.start()
            squeeze = subprocess.Popen(
                [shutil.which("pigz") or "gzip", "-1"], stdin=tar.stdout, stdout=subprocess.PIPE
            )
            tar.stdout.close()
            while block := squeeze.stdout.read(BLOCK):
                with self.turn:
                    self.turn.wait_for(lambda: self.made < self.asked + WINDOW)
                    self.blocks[self.made] = block
                    self.made += 1
                    self.turn.notify_all()
            sides[0].join()
            # 1 is a file that changed or went while it was read, which the
            # next comparison finds.
            if tar.wait() > 1 or squeeze.wait():
                raise RuntimeError(b"".join(errors).decode(errors="replace")[-400:])
            error = None
        except Exception as e:
            error = f"{type(e).__name__}: {e}"
        with self.turn:
            self.end, self.error = self.made, error
            self.turn.notify_all()

    @staticmethod
    def _feed(pipe, names):
        with pipe:
            for name in names:
                pipe.write(os.fsencode(name[1:]) + b"\0")

    def block(self, number):
        """Block *number*, or None past the last."""
        with self.turn:
            self.asked = max(self.asked, number - FETCHERS)
            for old in [n for n in self.blocks if n < self.asked - FETCHERS]:
                del self.blocks[old]
            self.turn.notify_all()
            self.turn.wait_for(lambda: number < self.made or self.end is not None)
            if self.error:
                raise RuntimeError(self.error)
            if number >= self.made:
                return None
            return self.blocks[number]


def serve(root, token, port_file):
    packs = {}

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def _answer(self, status, body=b""):
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Content-Digest", hashlib.sha256(body).hexdigest())
            self.end_headers()
            self.wfile.write(body)

        def _run(self):
            asked = urllib.parse.urlsplit(self.path).path.strip("/").split("/")
            # Before the body is read: it is as large as whoever sends it likes.
            if asked[0] != token:
                self.close_connection = True
                return self._answer(404)
            body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            try:
                if asked[1] == "tree":
                    skip = [*SKIP, *mounts()]
                    found = json.dumps({"skip": skip, "tree": scan(root, skip)})
                    return self._answer(200, zlib.compress(found.encode(), 1))
                if asked[1] == "pack":
                    packs[asked[2]] = Pack(root, json.loads(zlib.decompress(body)))
                    return self._answer(200)
                block = packs[asked[2]].block(int(asked[3]))
                return self._answer(204) if block is None else self._answer(200, block)
            except Exception as e:
                return self._answer(500, f"{type(e).__name__}: {e}".encode())

        do_GET = do_POST = _run

    server = http.server.ThreadingHTTPServer(("0.0.0.0", 0), Handler)
    with open(port_file + ".new", "w") as f:
        f.write(str(server.server_port))
    os.replace(port_file + ".new", port_file)
    end = threading.Timer(SERVES_S, os._exit, (0,))
    end.daemon = True
    end.start()
    server.serve_forever()


# -- The new computer --


class Source:
    """The old computer's end, over one kept connection a thread."""

    def __init__(self, url, token):
        self.url, self.token = urllib.parse.urlsplit(url), token
        self.local = threading.local()
        self.tls = ssl.create_default_context() if self.url.scheme == "https" else None
        # HTTPS out of a computer holding managed Secrets is signed by its host.
        if self.tls and os.path.exists("/etc/rlp/ca.pem"):
            self.tls.load_verify_locations("/etc/rlp/ca.pem")

    def _connect(self):
        if self.tls:
            return http.client.HTTPSConnection(self.url.netloc, timeout=60, context=self.tls)
        return http.client.HTTPConnection(self.url.netloc, timeout=60)

    def ask(self, what, body=None):
        path = f"{self.url.path.rstrip('/')}/{self.token}/{what}"
        if self.url.query:
            path += "?" + self.url.query
        failed = None
        for attempt in range(TRIES):
            link = getattr(self.local, "link", None) or self._connect()
            self.local.link = link
            try:
                link.request("GET" if body is None else "POST", path, body=body)
                answer = link.getresponse()
                got = answer.read()
                if answer.status == 204:
                    return None
                if answer.status == 200:
                    if hashlib.sha256(got).hexdigest() == answer.headers["Content-Digest"]:
                        return got
                    got = b"the block arrived damaged"
                failed = RuntimeError(f"{answer.status} {got[:300]!r}")
            except (OSError, http.client.HTTPException) as e:
                failed = e
            link.close()
            self.local.link = None
            threading.Event().wait(0.3 * 2**attempt)
        raise RuntimeError(f"the old computer did not answer {what}: {failed}")


def fetch_into(root, source, names, pack):
    source.ask(f"pack/{pack}", zlib.compress(json.dumps(names).encode(), 1))
    turn, ready, state = threading.Condition(), {}, {"next": 0, "written": 0, "error": None}

    def run():
        try:
            while True:
                with turn:
                    if state["error"] or state.get("end") is not None:
                        return
                    number = state["next"]
                    state["next"] += 1
                    # Never further ahead of the slowest than the other side keeps.
                    turn.wait_for(lambda: number < state["written"] + FETCHERS or state["error"])
                block = source.ask(f"block/{pack}/{number}")
                with turn:
                    if block is None:
                        state["end"] = min(number, state.get("end", number))
                    else:
                        ready[number] = block
                    turn.notify_all()
        except Exception as e:
            with turn:
                state["error"] = state["error"] or e
                turn.notify_all()

    for _ in range(FETCHERS):
        threading.Thread(target=run, daemon=True).start()
    expand = subprocess.Popen(
        [shutil.which("pigz") or "gzip", "-dc"], stdin=subprocess.PIPE, stdout=subprocess.PIPE
    )
    tar = subprocess.Popen(
        ["tar", "-C", root or "/", "--numeric-owner", "--acls", "--xattrs", "--xattrs-include=*",
         "-xpf", "-"],
        stdin=expand.stdout, stderr=subprocess.PIPE,
    )
    expand.stdout.close()
    said = []
    reader = threading.Thread(target=lambda: said.append(tar.stderr.read()), daemon=True)
    reader.start()
    moved = 0
    try:
        with expand.stdin as out:
            while True:
                with turn:
                    at = state["written"]
                    turn.wait_for(lambda: at in ready or state["error"] or state.get("end") == at)
                    if state["error"]:
                        raise state["error"]
                    if at not in ready:
                        break
                    block = ready.pop(at)
                out.write(block)
                moved += len(block)
                with turn:
                    state["written"] += 1
                    turn.notify_all()
    except BrokenPipeError:
        pass
    finally:
        with turn:
            state["error"] = state["error"] or RuntimeError("done")
            turn.notify_all()
        if sys.exc_info()[0] is not None:
            tar.kill()
    bad = tar.wait()
    reader.join()
    if bad or expand.wait():
        raise RuntimeError("could not unpack: " + b"".join(said).decode(errors="replace")[-400:])
    return moved


def pull(root, url, token):
    source, moved, copied, removed, fetched = Source(url, token), 0, 0, 0, {}
    for number in range(PASSES + 1):
        skip = {*SKIP, *mounts()}
        with concurrent.futures.ThreadPoolExecutor(1) as beside:
            asked = beside.submit(source.ask, "tree")
            mine = scan(root, skip)
            found = json.loads(zlib.decompress(asked.result()))
        skip.update(found["skip"])
        theirs = found["tree"]
        fetch, remove = differing(mine, theirs, skip, fetched)
        if not fetch and not remove:
            return {"copied": copied, "removed": removed, "moved_bytes": moved}
        if number == PASSES:
            left = fetch + remove
            raise RuntimeError(f"{len(left)} files did not end up the same, {left[0]!r} first")
        need = room(fetch, theirs)
        disk = os.statvfs(root or "/")
        free = disk.f_bavail * disk.f_frsize - SPARE_BYTES
        if need > free:
            raise TooSmall({"need_bytes": need, "free_bytes": max(0, free)})
        for path in remove:
            full = root + path
            try:
                os.rmdir(full) if mine[path][0] == stat.S_IFDIR else os.unlink(full)
            except OSError as e:
                raise RuntimeError(f"could not remove {path!r}: {e}") from e
        if fetch:
            moved += fetch_into(root, source, fetch, number)
        copied, removed = copied + len(fetch), removed + len(remove)
        fetched.update((p, theirs[p]) for p in fetch)


def main():
    token = os.environ["DISK_COPY_TOKEN"]
    root = os.environ.get("DISK_COPY_ROOT", "")
    if sys.argv[1] == "serve":
        serve(root, token, sys.argv[2])
        return
    try:
        answer = pull(root, os.environ["DISK_COPY_URL"], token)
    except TooSmall as e:
        answer = {"too_small": e.args[0]}
    except Exception as e:
        answer = {"error": f"{type(e).__name__}: {e}"}
    print(json.dumps(answer), flush=True)
    # Fetchers may still sit on a connection.
    os._exit(0)


if __name__ == "__main__":
    main()
