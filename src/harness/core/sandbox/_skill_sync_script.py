"""The skill sync's work on the computer, one mode per exec.

Run with the computer's Python in isolated mode (``python3 -I -c``), the
arguments in an environment variable or a private file it names; only the
stdlib is available. ``skill_sync.py`` is the host side and documents each
mode. Every ledger write happens here under the tier's flock, so two runs
(two workers, or a reconcile racing an asset sync) never interleave a
read-modify-write of ``skills-lock.json``.

A tree's hash is over the same projection the server's validator keeps
(``validate.py::_ignored``, and with ``upload`` also ``_not_uploaded``), one
line per file: its path, its sha256 and, for an executable file only, a
marker, so a tree with no executable hashes as it did before the marker.
"""

import errno
import fcntl
import hashlib
import json
import os
import re
import shutil
import stat
import sys
import time
import zipfile

ARGS_ENV = "LANGALPHA_SKILL_SYNC_ARGS"
ARGS_FILE_ENV = "LANGALPHA_SKILL_SYNC_ARGS_FILE"

LOCK_NAME = "skills-lock.json"
FLOCK_NAME = ".skills-sync.flock"
DELETING = ".deleting-"
# A delivered folder the agent edited, set aside before a delivery replaced
# or removed it: ".kept-<name>-<tag>", published whole by one rename. The
# server adopts it as an account skill (user_skills/kept_edits.py).
KEPT = ".kept-"
# One the server has claimed; one left by a crash is claimed again.
ADOPTING = ".adopting-"
# A set-aside copy still being made, never claimed; swept once stale.
KEEPING = ".keeping-"
# The ledger's record of the tree a delivery put at a name.
DELIVERED = "deliveredTreeHash"
# Leaf names the projection drops wherever they sit.
_DROPPED = ("LICENSE.txt", "__pycache__", "__MACOSX", ".DS_Store")

# Set by configure() from the arguments of the run.
ARGS = {}
BASE = ""
LOCK_PATH = ""
STAGING = ""
INTERNAL = ""
LOCK_VERSION = 1
MANAGED_SOURCE_TYPE = ""
ORPHAN_TTL = 3600


def configure(args):
    global ARGS, BASE, LOCK_PATH, STAGING, INTERNAL
    global LOCK_VERSION, MANAGED_SOURCE_TYPE, ORPHAN_TTL
    ARGS = args
    BASE = args["base"]
    LOCK_PATH = os.path.join(BASE, LOCK_NAME)
    STAGING = os.path.join(BASE, ".staging")
    INTERNAL = args.get("internal", "")
    LOCK_VERSION = args.get("lockVersion", 1)
    MANAGED_SOURCE_TYPE = args.get("managedSourceType", "")
    ORPHAN_TTL = args.get("orphanTtl", 3600)


def load_args():
    path = os.environ.get(ARGS_FILE_ENV)
    if path:
        with open(path) as f:
            return json.load(f)
    return json.loads(os.environ[ARGS_ENV])


def fail(msg, code=None):
    out = {"status": "error", "error": msg}
    if code:
        out["code"] = code
    print(json.dumps(out))
    sys.exit(1)


def acquire_flock(base=None):
    base = base or BASE
    os.makedirs(base, exist_ok=True)
    fh = open(os.path.join(base, FLOCK_NAME), "w")
    deadline = time.time() + 15
    while True:
        try:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return fh
        except OSError:
            if time.time() > deadline:
                fail("flock timeout")
            time.sleep(0.2)


def release(fh):
    fcntl.flock(fh, fcntl.LOCK_UN)
    fh.close()


def read_lock(path=None):
    path = path or LOCK_PATH
    empty = {"version": LOCK_VERSION, "skills": {}}
    if not os.path.isfile(path):
        return empty
    try:
        with open(path) as f:
            data = json.load(f)
    except (ValueError, OSError):
        return empty
    if not isinstance(data, dict) or not isinstance(data.get("skills"), dict):
        return empty
    return data


def write_lock(data):
    tmp = LOCK_PATH + ".%d.tmp" % os.getpid()
    with open(tmp, "w") as f:
        json.dump(data, f, sort_keys=True, indent=2, ensure_ascii=False)
        f.write("\n")
    os.replace(tmp, LOCK_PATH)


def is_skill_name(name):
    """A name one entry of the tier may hold: never hidden, never a path."""
    return bool(name) and not name.startswith(".") and "/" not in name


# --------------------------------------------------------------------------
# The projection and the tree hash
# --------------------------------------------------------------------------


def left_out_of_upload(name):
    """What a person's upload leaves out (validate.py::_not_uploaded): hidden
    entries and installed dependencies."""
    return name.startswith(".") or name == "node_modules"


def left_out(rel, upload):
    """Whether ``projected_files`` drops the file at ``rel``, for a file list
    read off a manifest rather than a walk."""
    parts = rel.split("/")
    if "__pycache__" in parts or "__MACOSX" in parts:
        return True
    if parts[-1] in _DROPPED or parts[-1].startswith("._"):
        return True
    return upload and any(left_out_of_upload(p) for p in parts)


def projected_files(skill_dir, upload=False, links_ok=False):
    """Walk one skill dir: (relpath, lstat) for projection files, plus a
    reason for anything unsyncable (symlink, special or hardlinked file,
    something unreadable). ``upload`` projects it as a person's upload,
    never descending into what that leaves out, so a dependency tree neither
    counts against the caps nor refuses the folder for a link inside it.
    ``links_ok`` passes over what the projection could never carry (links,
    special files) instead of refusing the tree for it, and hashes a
    hardlinked file by its bytes: what an edit check reads. Something
    unreadable is a reason whatever it says."""
    out = []
    special = None
    # os.walk skips a folder it cannot list unless told, which would leave a
    # readable SKILL.md beside it reading as the whole tree: hashed as synced
    # and archived as complete, while missing everything in that folder.
    unlisted = []
    for root, dirs, names in os.walk(skill_dir, onerror=unlisted.append, followlinks=False):
        keep = []
        for d in dirs:
            if d in ("__pycache__", "__MACOSX") or (upload and left_out_of_upload(d)):
                continue
            # os.walk sorts entries with is_dir(), which follows the link, so
            # a symlink pointing at a directory lands here and is then never
            # descended into. It would leave no trace in the hash and none in
            # `special` either, and the tree would read as fully synced while
            # holding something the projection cannot carry.
            dp = os.path.join(root, d)
            if os.path.islink(dp):
                if not links_ok:
                    special = "symlinked directory: %s" % _rel(dp, skill_dir)
                continue
            keep.append(d)
        dirs[:] = keep
        for n in names:
            # Mirror the host projection exactly (validate.py::_ignored): it
            # drops any path component named __pycache__, files included, so
            # skipping only the directory here would false-dirty forever.
            if n in _DROPPED or n.startswith("._") or (upload and left_out_of_upload(n)):
                continue
            p = os.path.join(root, n)
            rel = _rel(p, skill_dir)
            try:
                st = os.lstat(p)
            except OSError:
                # Listed but not searchable: a folder without its x bit.
                special = "unreadable file: %s" % rel
                continue
            if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
                if not links_ok:
                    special = "non-regular file: %s" % rel
                continue
            if st.st_nlink > 1 and not links_ok:
                special = "hardlinked file: %s" % rel
                continue
            out.append((rel, st))
    if unlisted:
        special = "unreadable directory: %s" % _rel(unlisted[0].filename, skill_dir)
    out.sort()
    return out, special


def _rel(path, top):
    return os.path.relpath(path, top).replace(os.sep, "/")


def hash_file(path):
    h = hashlib.sha256()
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 16), b""):
            h.update(chunk)
    return h.hexdigest()


def tree_line(rel, sha, executable):
    # The marker only for an executable file, so a tree with none hashes as
    # it did before modes were part of it.
    return rel + "\x00" + sha + ("\x00x" if executable else "")


def tree_hash(lines):
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()


def tree_state(skill_dir, cache, upload=False, links_ok=False):
    """(tree_hash, new_cache, special_reason)."""
    files, special = projected_files(skill_dir, upload, links_ok)
    new_cache = {}
    lines = []
    for rel, st in files:
        cached = cache.get(rel)
        # ctime rides along with mtime and size. A write that restores the
        # mtime -- cp -p, an archive extract, an editor that preserves times --
        # and lands on the same byte count would otherwise hand back the
        # previous hash. ctime moves on any inode write, a chmod included,
        # and userspace has no call to set it back. The length check retires
        # the 3-field entries written before this: they recompute once.
        if (
            cached
            and len(cached) == 4
            and cached[0] == st.st_mtime_ns
            and cached[1] == st.st_size
            and cached[2] == st.st_ctime_ns
        ):
            sha = cached[3]
        else:
            try:
                sha = hash_file(os.path.join(skill_dir, rel))
            except OSError:
                special = special or ("unreadable file: %s" % rel)
                continue
        new_cache[rel] = [st.st_mtime_ns, st.st_size, st.st_ctime_ns, sha]
        lines.append(tree_line(rel, sha, st.st_mode & 0o111))
    return tree_hash(lines), new_cache, special


def delivered_state(skill_dir):
    """(hash, unreadable) of a delivered folder as the server would adopt it:
    the upload projection, so what a run leaves behind (``node_modules``, a
    hidden ``.venv``, caches, links) is no edit."""
    th, _, special = tree_state(skill_dir, {}, upload=True, links_ok=True)
    return th, special


def manifest_baseline(name):
    """What a delivery at ``name`` hashed to, from the last sync's manifest,
    for a ledger entry from before the ledger recorded it. None when the host
    had none."""
    return record_hash((ARGS.get("delivered") or {}).get(name))


def record_hash(record):
    """The tree hash of a manifest's record of one skill (``{"files": {rel:
    sha256}, "executable": [rel]}``), by the projection ``delivered_state``
    hashes a folder with; None for no record."""
    if not isinstance(record, dict) or not isinstance(record.get("files"), dict):
        return None
    executable = set(record.get("executable") or [])
    files = record["files"]
    return tree_hash([
        tree_line(rel, files[rel], rel in executable)
        for rel in sorted(files)
        if isinstance(files[rel], str) and not left_out(rel, True)
    ])


# --------------------------------------------------------------------------
# Files
# --------------------------------------------------------------------------


def parse_frontmatter(skill_dir):
    """Minimal frontmatter read: name and description. Returns None when
    SKILL.md is missing or has no frontmatter block."""
    md = os.path.join(skill_dir, "SKILL.md")
    if not os.path.isfile(md):
        return None
    try:
        fd = os.open(md, os.O_RDONLY | os.O_NOFOLLOW)
        with os.fdopen(fd, "r", errors="replace") as f:
            content = f.read(1048576)
    except OSError:
        return None
    content = content.replace("\r\n", "\n")
    m = re.match(r"^---\s*\n(.*?)\n---\s*(?:\n|$)", content, re.DOTALL)
    if not m:
        return None
    fm = {}
    for line in m.group(1).splitlines():
        line = line.strip()
        if ":" not in line or line.startswith("#"):
            continue
        k, _, v = line.partition(":")
        fm[k.strip()] = v.strip().strip("\"'")
    return {
        "name": fm.get("name", ""),
        "description": fm.get("description", ""),
    }


def open_up(p):
    try:
        st = os.lstat(p)
        if stat.S_ISDIR(st.st_mode) and st.st_mode & 0o700 != 0o700:
            os.chmod(p, stat.S_IMODE(st.st_mode) | 0o700)
    except OSError:
        pass


def remove_path(p):
    """Delete ``p`` whatever it is; raises OSError if it is not all gone."""
    if not os.path.lexists(p):
        return
    # rmtree removes only a real dir, and an agent can leave a symlink or a
    # file at a skill's name.
    if os.path.islink(p) or not os.path.isdir(p):
        os.unlink(p)
        return
    # A folder in it made read-only (a read-only delivery, or the agent)
    # refuses a delete inside until it is opened up again.
    open_up(p)
    for d, dirs, _ in os.walk(p):
        for name in dirs:
            open_up(os.path.join(d, name))
    shutil.rmtree(p)


def discard(p):
    """remove_path for what nothing needs back: a trash or staging dir. One
    that survives is swept by the next report's GC once it is stale."""
    try:
        remove_path(p)
    except OSError:
        pass


def delete_in_place(p):
    # SKILL.md first: a delete cut short leaves a dir that holds no skill, which
    # the next sync installs again, not one that reads as an edit made here and
    # goes up over the server's copy. The mark beside it outlasts the rest, so
    # the next GC finishes the delete: left as it was, the dir would read as
    # one the agent made, which an install may not overwrite. With no mark it
    # is not begun: the skill stays whole, and the caller finds it there.
    mark = os.path.join(os.path.dirname(p), DELETING + os.path.basename(p))
    if os.path.isdir(p) and not os.path.islink(p):
        try:
            open(mark, "w").close()
        except OSError:
            return
        md = os.path.join(p, "SKILL.md")
        # A folder made read-only refuses the unlink until opened.
        open_up(p)
        try:
            os.unlink(md)
        except OSError:
            pass
        if os.path.lexists(md):
            # The rest going without it would leave part of a skill that
            # reads as an edit, so it is not begun.
            try:
                os.unlink(mark)
            except OSError:
                pass
            return
    if os.path.lexists(p):
        try:
            remove_path(p)
        except OSError:
            # The mark stays, and the next GC finishes it.
            return
    if not os.path.lexists(p) and os.path.lexists(mark):
        os.unlink(mark)


def being_deleted(name):
    """A delete in place of ``name`` was cut short: what is left holds no
    SKILL.md and is no skill, let alone an edit."""
    p = os.path.join(BASE, name)
    return os.path.lexists(os.path.join(BASE, DELETING + name)) and not os.path.lexists(
        os.path.join(p, "SKILL.md")
    )


def replace_live(live, staged, trash):
    """Rename ``staged`` in at ``live``; True if the old dir went to ``trash``.

    A dir a Daytona sandbox restored from its archive sits in a read-only
    overlay layer that refuses to rename it (EXDEV), so it is deleted where it
    is instead, the name empty only under the flock a link pass reads it
    under. The staged dir, made since, still renames; should that rename
    fail, the name stays empty until the next sync installs the skill again.
    """
    displaced = os.path.lexists(live)
    if displaced:
        try:
            os.rename(live, trash)
        except OSError as e:
            if e.errno != errno.EXDEV:
                raise
            delete_in_place(live)
            if os.path.lexists(live):
                raise OSError(e.errno, "could not delete %s where it is" % live)
            displaced = False
    try:
        os.rename(staged, live)
    except OSError:
        # Never leave the name with nothing: put the live dir back before
        # surfacing the failure.
        if displaced:
            os.rename(trash, live)
        raise
    return displaced


def copy_published(src, dst, tmp):
    """Copy ``src`` to ``dst`` as one complete tree: built at ``tmp``, a
    name nothing reads, then renamed in. Links stay links."""
    try:
        shutil.copytree(src, tmp, symlinks=True)
        os.rename(tmp, dst)
    except Exception:
        discard(tmp)
        raise


def gc_orphans():
    now = time.time()

    def stale(p):
        return now - os.lstat(p).st_mtime > ORPHAN_TTL

    try:
        names = os.listdir(INTERNAL) if INTERNAL else []
    except OSError:
        # Nothing was ever uploaded there.
        names = []
    for name in names:
        if not (
            (name.startswith(".skill-sync-") and name.endswith((".py", ".json")))
            or (name.startswith(".tree-upload-") and name.endswith(".tar.gz"))
        ):
            continue
        p = os.path.join(INTERNAL, name)
        try:
            if stale(p):
                os.unlink(p)
        except OSError:
            pass
    if os.path.isdir(STAGING):
        for entry in os.listdir(STAGING):
            p = os.path.join(STAGING, entry)
            try:
                # remove_path: a download's leftover is a zip, not a dir.
                if stale(p):
                    remove_path(p)
            except OSError:
                pass
    for entry in os.listdir(BASE) if os.path.isdir(BASE) else []:
        p = os.path.join(BASE, entry)
        if entry.startswith((".trash-", KEEPING)):
            try:
                if stale(p):
                    remove_path(p)
            except OSError:
                pass
        elif entry.startswith(DELETING):
            # A delete in place runs only under this flock, so one marked
            # here was cut short. It is only ever of a skill's own name:
            # anything else, as "" or "..", would reach past one. And it took
            # SKILL.md first, so a dir that holds one is a skill made at the
            # name since, or one cut short before anything went: it stays,
            # and only the mark goes.
            name = entry[len(DELETING):]
            target = os.path.join(BASE, name)
            try:
                if (
                    is_skill_name(name)
                    and os.path.isdir(target)
                    and not os.path.islink(target)
                    and not os.path.lexists(os.path.join(target, "SKILL.md"))
                ):
                    delete_in_place(target)
                else:
                    os.unlink(p)
            except OSError:
                pass


def skill_dirs():
    out = set()
    if os.path.isdir(BASE):
        for name in os.listdir(BASE):
            if name.startswith("."):
                continue
            p = os.path.join(BASE, name)
            if os.path.isdir(p) and not os.path.islink(p) and os.path.isfile(os.path.join(p, "SKILL.md")):
                out.add(name)
    return out


def kept_dirs(base):
    """The set-aside folders in ``base`` waiting for, or claimed by, the
    server's adoption."""
    try:
        names = os.listdir(base)
    except OSError:
        return []
    return sorted(
        n
        for n in names
        if n.startswith((KEPT, ADOPTING))
        and os.path.isdir(os.path.join(base, n))
        and not os.path.islink(os.path.join(base, n))
    )


# --------------------------------------------------------------------------
# report / apply / download: the workspace reconciler's modes
# --------------------------------------------------------------------------


def run_report():
    fh = acquire_flock()
    gc_orphans()
    lock_data = read_lock()
    entries = lock_data.get("skills", {})
    dirs = skill_dirs()
    names = dirs | set(entries.keys())
    result = {}
    cache_dirty = False
    for name in sorted(names):
        entry = entries.get(name)
        info = {"present": name in dirs, "entry": None}
        if entry is not None:
            info["entry"] = {
                "owner": entry.get("owner"),
                "sourceType": entry.get("sourceType"),
                "sync": {k: v for k, v in (entry.get("sync") or {}).items() if k != "statCache"} or None,
            }
        if name in dirs:
            skill_dir = os.path.join(BASE, name)
            cache = ((entry or {}).get("sync") or {}).get("statCache") or {}
            th, new_cache, special = tree_state(skill_dir, cache)
            fm = parse_frontmatter(skill_dir)
            well_formed = bool(fm and fm["name"] == name and fm["description"])
            reason = None
            if special:
                reason = special
            elif not well_formed:
                reason = "frontmatter missing, unparsable, or name mismatch"
            info.update({
                "treeHash": th if not special else None,
                "wellFormed": well_formed,
                "syncable": special is None,
                "reason": reason,
                "frontmatter": fm,
            })
            if entry is not None and "sync" in entry and new_cache != cache:
                entry["sync"]["statCache"] = new_cache
                cache_dirty = True
        result[name] = info
    if cache_dirty:
        write_lock(lock_data)
    release(fh)
    # Read with no lock of the shared tier's: only a hint that the server's
    # adoption has work, which claims under that lock.
    shared = ARGS.get("shared")
    kept = len(kept_dirs(shared)) if shared else 0
    print(json.dumps({"status": "ok", "skills": result, "kept": kept}))


def _current_tree(name):
    """(state, treeHash) with state in 'missing' | 'unsyncable' | 'ok'.

    The two None cases are distinct decisions for a destructive op: a missing
    dir is nothing to protect, an unsyncable one is content we can't verify
    and therefore must not destroy.

    Deliberately hashes from bytes with no stat cache. This hash is what a
    delete or an overwrite is checked against, so it answers "what is on
    disk right now"; the cache accelerates the bulk push, where a stale
    entry costs a redundant upload instead of a wrong decision.
    """
    skill_dir = os.path.join(BASE, name)
    if not os.path.isdir(skill_dir):
        return "missing", None
    th, _, special = tree_state(skill_dir, {})
    if special:
        return "unsyncable", None
    return "ok", th


def _drifted(name, action):
    """Whether the live tree still matches what the server decided against.

    A missing dir never blocks: the server's decision was about content it
    owns, and re-creating it is the heal. ``expectAbsent`` is the inverse
    guard for a create that must not clobber a dir that appeared since.
    """
    state, current = _current_tree(name)
    if action.get("expectAbsent"):
        return state != "missing", current
    expect = action.get("expectTreeHash")
    if expect is None or state == "missing":
        return False, current
    return current != expect, current


def run_apply():
    fh = acquire_flock()
    lock_data = read_lock()
    entries = lock_data.setdefault("skills", {})
    results = []
    trashed = []
    for action in ARGS.get("actions", []):
        op = action.get("op")
        name = action.get("name")
        res = {"op": op, "name": name, "ok": True}
        try:
            if op == "set_entry":
                prior_cache = ((entries.get(name) or {}).get("sync") or {}).get("statCache")
                entry = action["entry"]
                if prior_cache and "sync" in entry and "statCache" not in entry["sync"]:
                    entry["sync"]["statCache"] = prior_cache
                entries[name] = entry
            elif op == "update_sync":
                entry = entries.get(name)
                if entry is None:
                    res.update(ok=False, error="no entry")
                else:
                    expect = action.get("expectTreeHash")
                    if expect is not None:
                        state, current = _current_tree(name)
                        if state != "ok" or current != expect:
                            res.update(ok=False, drift=True, treeHash=current)
                            results.append(res)
                            continue
                    new_sync = action.get("sync")
                    if new_sync is None:
                        entry.pop("sync", None)
                    else:
                        prior_cache = (entry.get("sync") or {}).get("statCache")
                        if prior_cache and "statCache" not in new_sync:
                            new_sync["statCache"] = prior_cache
                        entry["sync"] = new_sync
            elif op == "remove_entry":
                entries.pop(name, None)
            elif op == "delete_dir":
                drift, current = _drifted(name, action)
                if drift:
                    res.update(ok=False, drift=True, treeHash=current)
                else:
                    # SKILL.md first, as an install's delete: a delete cut
                    # short leaves no skill to pull up as an edit, and keeps
                    # its entry, so neither side reads it as done.
                    live = os.path.join(BASE, name)
                    delete_in_place(live)
                    if os.path.lexists(live):
                        res.update(ok=False, error="the folder could not be deleted")
                    else:
                        entries.pop(name, None)
            elif op == "swap_staged":
                staged = action["staged"]
                drift, current = _drifted(name, action)
                if not os.path.isdir(staged):
                    res.update(ok=False, error="staged dir missing")
                elif drift:
                    res.update(ok=False, drift=True, treeHash=current)
                    discard(staged)
                else:
                    live = os.path.join(BASE, name)
                    trash = os.path.join(BASE, ".trash-%s" % os.path.basename(staged))
                    if replace_live(live, staged, trash):
                        trashed.append(trash)
                    entry = action["entry"]
                    th, new_cache, special = tree_state(live, {})
                    sync = entry.setdefault("sync", {})
                    sync["syncedTreeHash"] = th
                    sync["statCache"] = new_cache
                    entries[name] = entry
                    res["treeHash"] = th
            else:
                res.update(ok=False, error="unknown op")
        except Exception as e:
            res.update(ok=False, error="%s: %s" % (type(e).__name__, e))
        results.append(res)
    write_lock(lock_data)
    release(fh)
    for trash in trashed:
        discard(trash)
    print(json.dumps({"status": "ok", "results": results}))


def zip_entry(path, executable):
    """A zip entry as validate.py::zip_entry makes one: a Unix mode of 0755
    or 0644, a fixed time."""
    info = zipfile.ZipInfo(path, date_time=(1980, 1, 1, 0, 0, 0))
    info.compress_type = zipfile.ZIP_DEFLATED
    info.create_system = 3
    info.external_attr = (0o100755 if executable else 0o100644) << 16
    return info


def run_download():
    name = ARGS["name"]
    skill_dir = os.path.join(BASE, name)
    upload = ARGS.get("upload", False)
    if upload and os.path.islink(skill_dir):
        fail("unsyncable tree: the folder is a symbolic link", "unsyncable")
    # ``missing`` only for a folder confirmed absent: a caller may read it as
    # gone and delete what holds it, so a stat that fails otherwise is the
    # computer failing to answer.
    try:
        is_dir = stat.S_ISDIR(os.stat(skill_dir).st_mode)
    except OSError as e:
        if e.errno not in (errno.ENOENT, errno.ENOTDIR):
            fail("skill dir unreadable: %s" % e)
        is_dir = False
    if not is_dir:
        fail("skill dir missing", "missing")
    # ``linksOk`` reads the folder as the edit check did (delivered_state),
    # for a set-aside edit: a link beside the edit is left out, not a reason
    # to refuse the folder that check kept.
    files, special = projected_files(skill_dir, upload, ARGS.get("linksOk", False))
    if special:
        # Unreadable is its own code: permissions mend it without a change
        # to the tree's hash, so it must not be refused as the content's.
        code = "unreadable" if special.startswith("unreadable ") else "unsyncable"
        fail("unsyncable tree: %s" % special, code)
    if len(files) > ARGS["maxFiles"]:
        fail("too many files: %d" % len(files), "too_many_files")
    total = sum(st.st_size for _, st in files)
    if total > ARGS["maxTotalBytes"]:
        fail("tree too large: %d bytes" % total, "tree_too_large")
    lines = []
    out = ARGS["out"]
    # An upload is unwrapped whatever its one folder is called, and the
    # folder's own name may be one an upload leaves out (".draft").
    root = "skill" if upload else name

    def refuse(msg, code):
        # The caller never learns the path of an archive refused half made.
        try:
            os.unlink(out)
        except OSError:
            pass
        fail(msg, code)

    def too_large(rel):
        refuse("file too large: %s" % rel, "file_too_large")

    os.makedirs(os.path.dirname(out), exist_ok=True)
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as zf:
        for rel, st in files:
            if st.st_size > ARGS["maxFileBytes"]:
                too_large(rel)
            try:
                fd = os.open(os.path.join(skill_dir, rel), os.O_RDONLY | os.O_NOFOLLOW)
                with os.fdopen(fd, "rb") as f:
                    data = f.read(ARGS["maxFileBytes"] + 1)
            except OSError:
                refuse("unsyncable tree: unreadable file: %s" % rel, "unreadable")
            if len(data) > ARGS["maxFileBytes"]:
                too_large(rel)
            executable = bool(st.st_mode & 0o111)
            lines.append(tree_line(rel, hashlib.sha256(data).hexdigest(), executable))
            zf.writestr(zip_entry(root + "/" + rel, executable), data)
    print(json.dumps({
        "status": "ok",
        "path": out,
        "bytes": os.path.getsize(out),
        "treeHash": tree_hash(lines),
    }))


# --------------------------------------------------------------------------
# link: a workspace tier's view of the shared one
# --------------------------------------------------------------------------


def linkable_dirs(path):
    """Top-level real skill dirs holding a SKILL.md, links excluded."""
    out = set()
    for name in (os.listdir(path) if os.path.isdir(path) else []):
        if name.startswith("."):
            continue
        p = os.path.join(path, name)
        if os.path.isdir(p) and not os.path.islink(p) and os.path.isfile(os.path.join(p, "SKILL.md")):
            out.add(name)
    return out


def is_linked_entry(entry):
    # Mirrors lock.py is_linked.
    sync = entry.get("sync")
    return isinstance(sync, dict) and bool(sync.get("linkedSkillId"))


def shared_tier(entry):
    # Mirrors lock.py is_shared_tier.
    if is_linked_entry(entry):
        return False
    return entry.get("owner") == "platform" or entry.get("sourceType") == MANAGED_SOURCE_TYPE


def unpin_shared_copies(served, own):
    """Drop this tier's copies of skills the shared tier serves, entries and
    dirs alike.

    They arrive with a backup taken while the workspace lived at the computer
    root, where the shared tier was its own. Left as real dirs they would
    outrank the shared skill below and never update again. A name the shared
    tier does not serve yet keeps its copy: a skill just promoted to the user
    tier is ledgered as delivered before the asset sync delivers it. A name
    in ``own`` is a workspace skill whatever its entry says, and the skill
    sync, not this pass, decides its bytes.
    """
    lock_data = read_lock()
    entries = lock_data["skills"]
    unpinned = []
    for name in sorted(entries):
        entry = entries[name]
        # Served names are real directory names, so they are safe to join.
        if (
            name not in served
            or name in own
            or not isinstance(entry, dict)
            or not shared_tier(entry)
        ):
            continue
        p = os.path.join(BASE, name)
        if os.path.isdir(p) and not os.path.islink(p):
            trash = os.path.join(BASE, ".trash-unpin-%s-%d" % (name, time.time_ns()))
            try:
                os.rename(p, trash)
            except OSError as e:
                if e.errno != errno.EXDEV:
                    continue
                # Restored from an archive, it cannot move: deleted where it is.
                delete_in_place(p)
            else:
                discard(trash)
            if os.path.lexists(p):
                continue
        del entries[name]
        unpinned.append(name)
    if unpinned:
        write_lock(lock_data)
    return unpinned


def run_link():
    """Reconcile this tier's links into the computer's shared skill dir.

    The shared dir is read under its own flock too, so an install's swap is
    never seen half done and its skill's link pruned. The order is always
    this tier, then the shared one, and nothing holds the shared flock while
    it waits for a workspace tier's, so the two cannot deadlock.
    """
    user_base = ARGS["userBase"]
    prefix = ARGS["targetPrefix"]
    disabled = set(ARGS.get("disabled") or [])
    own = set(ARGS.get("own") or [])
    fh = acquire_flock()
    # The shared tier's own copies are the ones being linked to.
    same_tier = os.path.realpath(BASE) == os.path.realpath(user_base)
    if same_tier or not os.path.isdir(user_base):
        served = linkable_dirs(user_base)
    else:
        shared_fh = acquire_flock(user_base)
        try:
            served = linkable_dirs(user_base)
            # A user upload can shadow a later bundled skill of the same name.
            # Read ownership under the same lock as the directories it describes.
            withheld = set(ARGS.get("withheld") or []) & served
            if withheld:
                entries = read_lock(os.path.join(user_base, LOCK_NAME))["skills"]
                for name in withheld:
                    entry = entries.get(name)
                    if not (
                        isinstance(entry, dict)
                        and entry.get("owner") == "user"
                        and entry.get("sourceType") == MANAGED_SOURCE_TYPE
                    ):
                        disabled.add(name)
        finally:
            release(shared_fh)
    unpinned = [] if same_tier else unpin_shared_copies(served, own)
    # A real dir here is the workspace's own skill, which outranks anything
    # it shares a name with in the shared tier. So does a workspace row whose
    # dir is not here: a link would take the name its restore brings back.
    owned = set()
    for name in (os.listdir(BASE) if os.path.isdir(BASE) else []):
        if name.startswith("."):
            continue
        p = os.path.join(BASE, name)
        if os.path.isdir(p) and not os.path.islink(p):
            owned.add(name)
    want = served - owned - own - disabled
    linked, relinked, pruned, blocked = [], [], [], []
    for name in sorted(want):
        link = os.path.join(BASE, name)
        target = prefix + "/" + name
        if os.path.islink(link):
            if os.readlink(link) == target:
                continue
            os.unlink(link)
            relinked.append(name)
        elif os.path.lexists(link):
            blocked.append(name)
            continue
        else:
            linked.append(name)
        os.symlink(target, link)
    for name in (os.listdir(BASE) if os.path.isdir(BASE) else []):
        link = os.path.join(BASE, name)
        if os.path.islink(link) and name not in want:
            os.unlink(link)
            pruned.append(name)
    release(fh)
    print(json.dumps({
        "status": "ok",
        "linked": linked,
        "relinked": relinked,
        "pruned": sorted(pruned),
        "blocked": blocked,
        "unpinned": unpinned,
    }))


# --------------------------------------------------------------------------
# install / prune: the asset sync's writes to the shared tier
# --------------------------------------------------------------------------


def protected_entry(entry):
    # Mirrors lock.py is_agent_installed / is_linked: content the asset sync
    # may never displace.
    return isinstance(entry, dict) and (
        (entry.get("owner") == "user" and entry.get("sourceType") != MANAGED_SOURCE_TYPE)
        or is_linked_entry(entry)
    )


def merge_authoritative(auth, delivered):
    """Write the authoritative entries over a fresh read under the caller's flock.

    The asset-sync path computes its authoritative (platform + managed)
    entries from a lock snapshot taken before a multi-second prune/upload;
    writing that merge back blind would clobber anything the reconciler
    committed in between. Re-reading here closes the window. Entries the
    authoritative set may never displace always survive from the fresh read,
    and a racing claim on an authoritative name is reported rather than taken.
    A delivered entry the set no longer names survives while its folder does:
    a prune that could not take the folder leaves it claimed, so the next
    prune tries again rather than finding a folder nobody owns.
    """
    entries = read_lock().get("skills", {})
    merged = {}
    skipped = []
    for name, entry in entries.items():
        if protected_entry(entry):
            merged[name] = entry
            if name in auth:
                skipped.append(name)
        elif name not in auth and is_skill_name(name) and isinstance(entry, dict):
            p = os.path.join(BASE, name)
            if os.path.isdir(p) and not os.path.islink(p):
                merged[name] = entry
    for name, entry in auth.items():
        if name in skipped:
            continue
        # What the edit check compares against: the tree this exec put in
        # place, else whatever the dir still holds was recorded as.
        th = delivered.get(name) or (entries.get(name) or {}).get(DELIVERED)
        merged[name] = dict(entry, **{DELIVERED: th}) if th else entry
    write_lock({"version": LOCK_VERSION, "skills": merged})
    return merged, skipped


def must_keep(name, entry, incoming, path=None):
    """Whether the delivered folder at ``name`` (or taken from it to
    ``path``) holds an edit to keep before it is replaced by a tree hashing
    to ``incoming``, or removed (None).

    Read as the server would adopt it (``delivered_state``). The edit is
    measured from the tree the ledger records delivering, else the last
    manifest's; a folder equal to what arrives needs no copy whatever it was
    measured from, and one with nothing to measure from is kept: content
    that cannot be verified is never destroyed. Unreadable content cannot be
    verified either.
    """
    p = path or os.path.join(BASE, name)
    if os.path.islink(p) or not os.path.isdir(p) or (path is None and being_deleted(name)):
        return False
    th, unreadable = delivered_state(p)
    if unreadable:
        return True
    if incoming is not None and th == incoming:
        return False
    baseline = (entry.get(DELIVERED) if isinstance(entry, dict) else None) or manifest_baseline(name)
    return baseline is None or th != baseline


def set_aside(name, tag):
    """Take the edited folder at ``name`` out of its name as ``.kept-``: one
    rename, so the server's adoption only ever claims a whole one. A folder
    restored into a read-only overlay layer cannot be renamed (EXDEV): it is
    copied under a name nothing claims, published by rename, then deleted
    where it is. Raises OSError, the name still holding its folder, when any
    of that fails before the delete began."""
    live = os.path.join(BASE, name)
    kept = os.path.join(BASE, "%s%s-%s" % (KEPT, name, tag))
    try:
        os.rename(live, kept)
        return
    except OSError as e:
        if e.errno != errno.EXDEV:
            raise
    copy_published(live, kept, os.path.join(BASE, "%s%s-%s" % (KEEPING, name, tag)))
    delete_in_place(live)
    if os.path.lexists(live):
        if os.path.lexists(os.path.join(live, "SKILL.md")):
            # Not begun: the folder is whole where it is, so the copy goes,
            # or the next sync would keep the same edit a second time.
            discard(kept)
        # Begun and cut short, the copy is the one whole version, and the
        # next GC finishes the delete.
        raise OSError(errno.EXDEV, "could not delete %s where it is" % live)


def keep_late_edit(name, entry, incoming, trash, tag):
    """The ``trash`` to delete, or None when it is set aside instead.

    ``must_keep`` read the folder while it still had its name, so a write by
    path (an editor over SSH, an agent in another workspace) could land after
    that read and go to the trash with it. Renamed away, no path reaches it,
    and this second read is final."""
    if not must_keep(name, entry, incoming, trash):
        return trash
    try:
        # Beside the trash, so never across filesystems.
        os.rename(trash, os.path.join(BASE, "%s%s-%s" % (KEPT, name, tag)))
    except OSError as e:
        # Left where it is rather than deleted now.
        sys.stderr.write("keep %s: %s\n" % (name, e))
    return None


def retire(name, tag):
    """Take an unedited delivered folder out of its name: the trash path to
    delete outside the flock, or None when it went where it was. Raises
    OSError when the folder is still there."""
    live = os.path.join(BASE, name)
    trash = os.path.join(BASE, ".trash-%s-%s" % (tag, name))
    try:
        os.rename(live, trash)
        return trash
    except OSError as e:
        if e.errno != errno.EXDEV:
            raise
    delete_in_place(live)
    if os.path.lexists(live):
        raise OSError(errno.EXDEV, "could not delete %s where it is" % live)
    return None


def make_readonly(p):
    """Files 0444 (0555 if executable) and dirs 0555, deepest first, so a
    write by a non-root agent fails at once. remove_path opens the dirs again,
    which is all a delete needs."""
    for root, dirs, names in os.walk(p, topdown=False):
        for n in names:
            fp = os.path.join(root, n)
            try:
                st = os.lstat(fp)
                if stat.S_ISREG(st.st_mode):
                    os.chmod(fp, 0o555 if st.st_mode & 0o111 else 0o444)
            except OSError:
                pass
        for d in dirs:
            dp = os.path.join(root, d)
            if not os.path.islink(dp):
                try:
                    os.chmod(dp, 0o555)
                except OSError:
                    pass
    try:
        os.chmod(p, 0o555)
    except OSError:
        pass


def run_prune():
    """Delete the delivered skills the server no longer serves, an edited
    one set aside instead, and drop their ledger entries. A name the ledger
    does not claim as delivered, or claims for the agent or a workspace row,
    is left alone, as the host's listing decided under no lock. A folder
    that cannot be taken keeps its entry and is reported ``held``."""
    tag = "prune%x" % time.time_ns()
    fh = acquire_flock()
    gc_orphans()
    lock_data = read_lock()
    entries = lock_data["skills"]
    removed, trashed, held = [], [], []
    for name in ARGS["names"]:
        entry = entries.get(name)
        if not is_skill_name(name) or not isinstance(entry, dict) or protected_entry(entry):
            continue
        live = os.path.join(BASE, name)
        if os.path.lexists(live):
            try:
                if must_keep(name, entry, None):
                    set_aside(name, tag)
                else:
                    trash = retire(name, tag)
                    if trash:
                        trash = keep_late_edit(name, entry, None, trash, tag)
                    if trash:
                        trashed.append(trash)
            except OSError as e:
                sys.stderr.write("prune %s: %s\n" % (name, e))
                held.append(name)
                continue
            removed.append(name)
        del entries[name]
    write_lock(lock_data)
    release(fh)
    for trash in trashed:
        discard(trash)
    print(json.dumps({
        "status": "ok",
        "removed": removed,
        "held": held,
        "kept": len(kept_dirs(BASE)),
    }))


def run_install():
    """Swap the asset sync's staged skill dirs into place, then merge its
    entries, in one flock hold.

    A workspace link pass prunes every link the shared tier does not serve,
    so a skill must never be absent here while its new bytes upload. They
    land in a staging dir and replace the live dir by rename under the flock
    the link pass reads this tier under. A name claimed since the caller's
    snapshot keeps its bytes as well as its entry. A staged dir that is
    already gone was swapped by an earlier attempt of this same exec, so a
    retry is harmless, and records what ``incoming`` says it delivered. A
    live folder holding an edit is set aside first; one that cannot be keeps
    its staged dir, so a retry decides it again rather than reading it as
    swapped.
    """
    staging = ARGS["staging"]
    tag = os.path.basename(staging).replace("-", "")
    readonly = set(ARGS.get("readonly") or [])
    fh = acquire_flock()
    gc_orphans()
    entries = read_lock().get("skills", {})
    held = set()
    unkept = False
    trashed = []
    installed = {}
    for name in ARGS["names"]:
        entry = entries.get(name)
        if not is_skill_name(name) or protected_entry(entry):
            held.add(name)
            continue
        staged = os.path.join(staging, name)
        live = os.path.join(BASE, name)
        if not os.path.isdir(staged):
            # Swapped by an earlier attempt of this exec. What it delivered is
            # the host's record, never the live folder's hash: an edit made
            # since that attempt's lost reply would pass for the delivery and
            # be replaced unkept. With no record, the ledger keeps what it has.
            th = record_hash((ARGS.get("incoming") or {}).get(name))
            if th:
                installed[name] = th
            continue
        incoming, _ = delivered_state(staged)
        try:
            if must_keep(name, entry, incoming):
                set_aside(name, tag)
        except OSError as e:
            # Kept where it is rather than replaced; the skipped name makes
            # the next sync try again.
            sys.stderr.write("keep %s: %s\n" % (name, e))
            held.add(name)
            unkept = True
            continue
        trash = os.path.join(BASE, ".trash-%s-%s" % (tag, name))
        try:
            displaced = replace_live(live, staged, trash)
        except OSError as e:
            fail("install %s: %s" % (name, e))
        if displaced and keep_late_edit(name, entry, incoming, trash, tag):
            trashed.append(trash)
        if name in readonly:
            make_readonly(live)
        installed[name] = incoming
    merged, skipped = merge_authoritative(ARGS["entries"], installed)
    kept = len(kept_dirs(BASE))
    release(fh)
    # Outside the flock: a link pass waits on it, and a big tree takes a while
    # to delete. A trash dir nothing deletes is swept once it is an hour old.
    for trash in trashed:
        discard(trash)
    if not unkept:
        # A name whose edit could not be set aside keeps its staged dir for
        # a retry of this exec; the GC sweeps it once stale.
        discard(staging)
    print(json.dumps({
        "status": "ok",
        "skills": merged,
        "skipped": sorted(held | set(skipped)),
        "kept": kept,
    }))


# --------------------------------------------------------------------------
# claim / settle: the server's adoption of what was set aside
# --------------------------------------------------------------------------


def is_aside(entry):
    """Whether ``entry`` names a set-aside folder of the tier, and only one."""
    return (
        isinstance(entry, str)
        and entry.startswith((KEPT, ADOPTING))
        and entry not in (KEPT, ADOPTING)
        and "/" not in entry
        and entry not in (".", "..")
    )


def kept_name(entry):
    """The skill name a set-aside folder's name carries, "" if none."""
    for prefix in (ADOPTING, KEPT):
        if entry.startswith(prefix):
            rest = entry[len(prefix):]
            return rest.rsplit("-", 1)[0] if "-" in rest else ""
    return ""


def run_claim():
    """Claim every set-aside folder for the adoption running now: ``.kept-``
    renamed to ``.adopting-``, and one a crashed adoption left claimed taken
    up again. The server serializes adoptions, so a claimed one is never
    another live run's."""
    fh = acquire_flock()
    claimed = []
    for entry in kept_dirs(BASE):
        if entry.startswith(KEPT):
            new = ADOPTING + entry[len(KEPT):]
            if not os.path.lexists(os.path.join(BASE, new)):
                try:
                    os.rename(os.path.join(BASE, entry), os.path.join(BASE, new))
                    entry = new
                except OSError:
                    # Claimed where it is: settle takes either prefix.
                    pass
        claimed.append({"dir": entry, "name": kept_name(entry)})
    release(fh)
    print(json.dumps({"status": "ok", "claimed": claimed}))


def run_settle():
    """Finish what the adoption decided: ``remove`` the folders it adopted
    (or found adopted already), move each of ``leftover`` to its name under
    ``leftovers``, where a folder no skill can be made of is kept for the
    owner. A folder this cannot move or delete stays claimed for the next
    adoption, reported ``failed``."""
    leftovers = ARGS.get("leftovers") or ""
    fh = acquire_flock()
    removed, moved, failed, trashed = [], {}, [], []
    for entry in ARGS.get("remove") or []:
        p = os.path.join(BASE, entry)
        if not is_aside(entry) or not os.path.lexists(p):
            continue
        trash = os.path.join(BASE, ".trash-" + entry.lstrip("."))
        try:
            os.rename(p, trash)
            trashed.append(trash)
        except OSError:
            try:
                remove_path(p)
            except OSError as e:
                sys.stderr.write("settle %s: %s\n" % (entry, e))
                failed.append(entry)
                continue
        removed.append(entry)
    for entry, dest_name in sorted((ARGS.get("leftover") or {}).items()):
        p = os.path.join(BASE, entry)
        if (
            not is_aside(entry)
            or not is_skill_name(dest_name)
            or not leftovers
            or not os.path.lexists(p)
        ):
            continue
        dest = os.path.join(leftovers, dest_name)
        try:
            os.makedirs(leftovers, exist_ok=True)
            if os.path.lexists(dest):
                # An earlier settle that copied across filesystems and could
                # not then delete the folder: finish the delete once the copy
                # holds every file left in it.
                if not holds_all(dest, p):
                    raise OSError(errno.EEXIST, "%s exists" % dest)
                remove_path(p)
                moved[entry] = dest
                continue
            try:
                os.rename(p, dest)
            except OSError as e:
                if e.errno != errno.EXDEV:
                    raise
                copy_published(p, dest, os.path.join(leftovers, KEEPING + dest_name))
                remove_path(p)
        except OSError as e:
            sys.stderr.write("settle %s: %s\n" % (entry, e))
            failed.append(entry)
            continue
        moved[entry] = dest
    release(fh)
    for trash in trashed:
        discard(trash)
    print(json.dumps({"status": "ok", "removed": removed, "moved": moved, "failed": failed}))


def holds_all(dest, src):
    """Whether everything left in ``src`` is in ``dest``: each file with the
    same bytes and executable bit, each link with the same target. The whole
    tree, not the upload projection, so a file a skill upload leaves out
    (``LICENSE.txt``, a link) is never deleted unseen."""
    if os.path.islink(dest) or not os.path.isdir(dest):
        return False
    try:
        for root, dirs, files in os.walk(src, onerror=_raise):
            for name in dirs + files:
                p = os.path.join(root, name)
                q = os.path.join(dest, os.path.relpath(p, src))
                st, dt = os.lstat(p), os.lstat(q)
                if stat.S_ISLNK(st.st_mode):
                    if not stat.S_ISLNK(dt.st_mode) or os.readlink(p) != os.readlink(q):
                        return False
                elif stat.S_ISDIR(st.st_mode):
                    if not stat.S_ISDIR(dt.st_mode):
                        return False
                elif stat.S_ISREG(st.st_mode):
                    if (
                        not stat.S_ISREG(dt.st_mode)
                        or bool(st.st_mode & 0o111) != bool(dt.st_mode & 0o111)
                        or hash_file(p) != hash_file(q)
                    ):
                        return False
                else:
                    return False
    except OSError:
        return False
    return True


def _raise(e):
    raise e


def run_pending():
    """How many set-aside folders the tier holds; nothing moves. A sandbox
    is destroyed on a zero, so the count waits for the flock every rename of
    one runs under (a listing that races a rename may see neither name), a
    folder that cannot be read is counted, and a tier that cannot be listed
    or locked is an error, not a zero."""
    try:
        os.lstat(BASE)
    except FileNotFoundError:
        print(json.dumps({"status": "ok", "kept": 0}))
        return
    except OSError as e:
        # An ancestor the login cannot search reads as absent to lexists.
        fail("cannot read %s: %s" % (BASE, e))
    fh = acquire_flock()
    try:
        names = os.listdir(BASE)
    except OSError as e:
        fail("cannot list %s: %s" % (BASE, e))
    kept = 0
    for name in names:
        if not name.startswith((KEPT, ADOPTING)):
            continue
        try:
            st = os.lstat(os.path.join(BASE, name))
        except FileNotFoundError:
            continue
        except OSError:
            kept += 1
            continue
        if stat.S_ISDIR(st.st_mode):
            kept += 1
    release(fh)
    print(json.dumps({"status": "ok", "kept": kept}))


MODES = {
    "report": run_report,
    "apply": run_apply,
    "download": run_download,
    "install": run_install,
    "prune": run_prune,
    "link": run_link,
    "claim": run_claim,
    "settle": run_settle,
    "pending": run_pending,
}


def main():
    configure(load_args())
    run = MODES.get(ARGS.get("mode"))
    if run is None:
        fail("unknown mode")
    run()


if __name__ == "__main__":
    main()
