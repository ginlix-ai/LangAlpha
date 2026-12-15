"""Run with the computer's Python in isolated mode. Only the stdlib is available."""

import errno
import fcntl
import hashlib
import json
import os
import shutil
import stat
import sys
import tarfile
import tempfile
import time
import unicodedata
import uuid
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Literal, Optional, TypedDict

if TYPE_CHECKING:
    from ._tool_reconcile import OverlayArgs

BASE_CHANGED = 91
ARCHIVE_GONE = 92
RECEIPT = ".package-version"
RECEIPT_LIMIT = 98  # sha256 + ":" + optional cleanup marker + publication ID


class PackageIndex(TypedDict):
    operation: Literal["packages"]
    expected: str
    publication: str
    files: dict[str, tuple[str, int]]
    version: str
    previous: dict[str, str]


class ToolIndex(TypedDict):
    operation: Literal["tools"]
    publication: str
    files: dict[str, tuple[str, Optional[int]]]
    args: "OverlayArgs"


def asset_parts(name):
    path = Path(name)
    if path.is_absolute() or ".." in path.parts or "\0" in name or str(path) != name:
        return ()
    return path.parts


def path_without_symlinks(root, name):
    """Stop at the first symlink, before inspecting anything beneath it."""
    parts = asset_parts(name)
    if not parts:
        raise ValueError("Invalid asset path")
    out = root
    for part in parts:
        out /= part
        if out.is_symlink():
            return None
    return out


def destination(root, name, *, allow_directory=False):
    out = path_without_symlinks(root, name)
    if out is None:
        raise ValueError("Asset path contains a symlink")
    if out.exists() and not out.is_file() and not (allow_directory and out.is_dir()):
        raise ValueError("Invalid asset destination")
    return out


def stream_digest(source, destination_file=None):
    # A missing runtime can leave python3 pointing to macOS Python 3.9.
    digest = hashlib.sha256()
    while chunk := source.read(256 * 1024):
        digest.update(chunk)
        if destination_file is not None:
            destination_file.write(chunk)
    return digest.hexdigest()


def matches(path, digest, mode):
    try:
        with path.open("rb") as fh:
            return (
                stat.S_IMODE(os.fstat(fh.fileno()).st_mode) == mode
                and stream_digest(fh) == digest
            )
    except (FileNotFoundError, PermissionError, IsADirectoryError, NotADirectoryError):
        return False


def tool_destination(root, name, args):
    # Legacy workers could link a wrapper named __init__ over the workspace
    # initializer. Replace that exact link atomically without following it.
    path = root / name
    if path == Path(args["wsTools"], "__init__.py") and asset_parts(name):
        parent = path_without_symlinks(root, str(Path(name).parent))
        if parent is not None and path.is_symlink():
            target = os.readlink(path)
            folder, wrapper = os.path.split(target)
            if (
                folder == os.path.relpath(args["unionTools"], parent)
                and wrapper.casefold() == "__init__.py"
                and (parent / wrapper).is_symlink()
                and os.path.samestat(path.lstat(), (parent / wrapper).lstat())
            ):
                return path
    return destination(root, name)


def stage(archive, root, staging):
    # Never extract paths, links, permissions or owners from an archive.
    pending = {}
    with tarfile.open(fileobj=archive, mode="r:gz") as tar:
        header = tar.next()
        if header is None or header.name != "index.json" or not header.isfile():
            raise ValueError("Missing asset index")
        index = json.load(tar.extractfile(header))
        while (entry := tar.next()) is not None:
            if not entry.isfile() or entry.name in pending:
                raise ValueError("Invalid asset member")
            if index["operation"] == "tools":
                out = tool_destination(root, entry.name, index["args"])
            else:
                out = destination(root, entry.name, allow_directory=True)
            digest, mode = index["files"][entry.name]
            tmp = staging / str(len(pending))
            with tar.extractfile(entry) as source, tmp.open("xb") as fh:
                if stream_digest(source, fh) != digest:
                    raise ValueError("Asset digest mismatch")
            if mode is not None:
                tmp.chmod(mode)
            pending[entry.name] = (tmp, out)
    return index, pending


def record_stage(journal, record):
    with tempfile.TemporaryDirectory(dir=journal.parent) as tmp:
        record_inventory(journal, Path(tmp), record)


def recover_stage(root, journal):
    """Only a cross-mount package copy stages inside a rollback subtree."""
    try:
        record = json.loads(journal.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return
    name = record["path"]
    prefix = ".assets-stage-"
    filename = Path(name).name
    token = filename[len(prefix) :]
    if (
        not name.startswith("_internal/src/")
        or not filename.startswith(prefix)
        or len(token) != 32
        or any(c not in "0123456789abcdef" for c in token)
    ):
        raise ValueError("Invalid package staging path")
    path = path_without_symlinks(root, name)
    if path is not None and path.is_file():
        info = path.stat()
        if record.get("identity") == [info.st_dev, info.st_ino]:
            path.unlink()
        elif "identity" not in record and info.st_size == 0:
            # Killed between exclusive creation and recording its inode.
            path.unlink()
    journal.unlink()


def move_file(source, target, *, journal=None, restaged=None):
    try:
        os.replace(source, target)
        return
    except OSError as exc:
        if exc.errno != errno.EXDEV:
            raise

    # A workspace or package folder can be a separate mount. Finish the copy
    # there before replacing the destination, keeping its old contents on error.
    local = target.parent / (".assets-stage-" + uuid.uuid4().hex)
    if journal is not None:
        record = {"path": str(local.relative_to(journal.parent.parent))}
        record_stage(journal, record)
    try:
        fd = os.open(local, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except OSError:
        if journal is not None:
            journal.unlink()
        raise
    try:
        with os.fdopen(fd, "wb") as dst, source.open("rb") as src:
            if journal is not None:
                info = os.fstat(fd)
                record["identity"] = [info.st_dev, info.st_ino]
                record_stage(journal, record)
            shutil.copyfileobj(src, dst)
            # A write after chmod can clear the set-ID bits on Linux.
            dst.flush()
            os.fchmod(dst.fileno(), stat.S_IMODE(os.fstat(src.fileno()).st_mode))
        if restaged is not None:
            restaged(local)
        os.replace(local, target)
    except BaseException:
        local.unlink(missing_ok=True)
        raise
    finally:
        if journal is not None and not local.exists():
            journal.unlink()
    source.unlink()


def staged_identity(path):
    info = path.stat()
    return [info.st_dev, info.st_ino, info.st_mtime_ns]


class Replacements:
    """Identify staged files installed at previously unowned paths."""

    def __init__(self, pending):
        self.pending = pending
        self.records = {}

    def track(self, name, digest):
        tmp, out = self.pending[name]
        record = [*staged_identity(tmp), digest]
        self.records[out] = record
        return record

    def restaged(self, path, save):
        record = self.records.get(path)
        if record is None:
            return None

        # EXDEV installs a different inode. Persist it before the local rename.
        def update(local):
            record[:3] = staged_identity(local)
            save()

        return update


def publish(pending, *, replacements, save, journal=None):
    for tmp, out in pending.values():
        out.parent.mkdir(parents=True, exist_ok=True)
        move_file(tmp, out, journal=journal, restaged=replacements.restaged(out, save))


def legacy_manifest(internal, *, saved=False):
    # A pre-batch worker only knows the unified manifest. Its last completed
    # write may include packages the sender never saw.
    path = internal / ".sandbox_manifest.json"
    try:
        if not stat.S_ISREG(path.lstat().st_mode):
            return None, {}, True
        manifest = json.loads(path.read_bytes())
    except FileNotFoundError:
        return None, {}, False
    except ValueError:
        # A corrupt cache cannot establish ownership. Keep the saved bytes
        # for inspection without forcing every warm sync to retry parsing.
        return None, {}, not saved
    except OSError:
        return None, {}, True
    if not isinstance(manifest, dict) or manifest.get("schema_version") != 1:
        return None, {}, False
    modules = manifest.get("modules")
    module = modules.get("internal_packages") if isinstance(modules, dict) else None
    return manifest, module if isinstance(module, dict) else {}, False


def save_legacy_manifest(internal):
    # Full sync replaces the unified manifest after package publication.
    # Keep its only record of older files until we can adopt them.
    path = internal / ".sandbox_manifest.json"
    try:
        if not stat.S_ISREG(path.lstat().st_mode):
            return
    except FileNotFoundError:
        return
    folder = internal / (".legacy-manifest-" + uuid.uuid4().hex)
    folder.mkdir(mode=0o700)
    saved = folder / path.name
    try:
        os.replace(path, saved)
    except FileNotFoundError:
        folder.rmdir()
        return
    info = saved.lstat()
    # Restore read access only on our own private, single-link cache.
    if (
        stat.S_ISREG(info.st_mode)
        and not info.st_mode & stat.S_IRUSR
        and info.st_nlink == 1
        and info.st_uid == os.getuid()
    ):
        try:
            os.chmod(saved, 0o600, follow_symlinks=False)
        except (OSError, NotImplementedError):
            pass  # Retry when permissions allow it.


def recover_legacy_manifests(internal, owned, imported):
    adopted = []
    pending = False
    for folder in internal.glob(".legacy-manifest-*"):
        suffix = folder.name.removeprefix(".legacy-manifest-")
        if len(suffix) != 32 or any(c not in "0123456789abcdef" for c in suffix):
            continue
        if folder.is_symlink() or not folder.is_dir():
            continue
        if folder.name in imported:
            # Already in the durable inventory. Retry only the unlink, even
            # if the owner has since restored a retired file.
            adopted.append(folder)
            continue
        manifest, module, retry = legacy_manifest(folder, saved=True)
        if retry:
            pending = True
        elif manifest is not None:
            adopt_legacy_files(owned, module)
            adopted.append(folder)
    return adopted, pending


def replaced_files(root, replacements, unresolved):
    # Older triples identified the original inode. A different inode alone
    # cannot prove we published it: an editor may have saved by rename.
    if not isinstance(replacements, dict):
        return
    for name, record in replacements.items():
        if not name.startswith("_internal/src/") or not asset_parts(name):
            continue
        if not isinstance(record, list):
            continue
        possible = [
            item for item in record
            if isinstance(item, list) and len(item) == 4 and isinstance(item[3], str)
        ]
        try:
            path = path_without_symlinks(root, name)
            if path is None or not path.is_file():
                continue
            identity = staged_identity(path)
            possible = [r for r in possible if r[:3] == identity]
            if not possible:
                continue
            with path.open("rb") as source:
                digest = stream_digest(source)
            if any(digest == r[3] for r in possible):
                yield name, [digest]
        except PermissionError:
            unresolved[name] = possible
        except FileNotFoundError:
            continue


def read_inventory(path, previous, unresolved, receipt, staging):
    """Salvage interrupted writes even if part of the inventory is corrupt."""
    try:
        entries = json.loads(path.read_text(encoding="utf-8"))
    except (
        FileNotFoundError,
        PermissionError,
        UnicodeDecodeError,
        json.JSONDecodeError,
    ):
        entries = None

    def package_path(name):
        return name.startswith("_internal/src/") and asset_parts(name)

    owned = {}
    healthy = False
    imported = []
    if isinstance(entries, dict):
        replacements = entries.pop("replacements", {})
        adoption = entries.pop("adoption", None)
        if (
            isinstance(adoption, dict)
            and receipt and not receipt.startswith(b":")
            and adoption.get("receipt") == receipt.hex()
            and isinstance(adoption.get("files"), dict)
        ):
            entries.update(adoption["files"])
            # Preserve the committed adoption if the next worker dies just
            # after replacing the receipt with its in-progress marker.
            record_inventory(path, staging, dict(entries, replacements=replacements))
        imported = entries.pop("imported", [])
        if not isinstance(imported, list):
            imported = []
        owned = {
            name: digests
            for name, digests in entries.items()
            if package_path(name)
            and isinstance(digests, list)
            and all(isinstance(d, str) for d in digests)
        }
        healthy = len(owned) == len(entries)
        owned.update(replaced_files(path.parent.parent, replacements, unresolved))

    # An intact inventory supersedes stale sender hints.
    if not healthy:
        for name, digest in previous.items():
            if package_path(name) and isinstance(digest, str):
                if digest not in owned.setdefault(name, []):
                    owned[name].append(digest)
    return owned, imported


def adopt_legacy_files(owned, module):
    files = module.get("files")
    if not module.get("version") or not isinstance(files, dict):
        return
    for name, digest in files.items():
        path = "_internal/src/" + name
        if asset_parts(path) and isinstance(digest, str) and len(digest) == 64:
            if digest not in owned.setdefault(path, []):
                owned[path].append(digest)


def record_inventory(path, staging, entries):
    tmp = staging / "inventory"
    tmp.write_text(json.dumps(entries), encoding="utf-8")
    tmp.chmod(0o600)
    os.replace(tmp, path)


def retire_if_unchanged(held, hashes):
    # A writer can still have the renamed inode open. Keep our descriptor
    # through unlink so a save between the hash and unlink is recoverable.
    with held.open("rb") as fh:
        before = os.fstat(fh.fileno())
        digest = stream_digest(fh)
        if digest not in hashes:
            return False
        after = os.fstat(fh.fileno())
        if before.st_ctime_ns != after.st_ctime_ns:
            return False
        # Keep the inode linked through the last check. Even a full disk
        # during recovery must leave the entire edit reachable.
        backup = held.parent / uuid.uuid4().hex
        try:
            os.link(held, backup)
        except OSError as exc:
            if exc.errno not in {
                errno.EPERM, errno.EXDEV, errno.ENOTSUP, errno.EOPNOTSUPP, errno.EMLINK
            }:
                raise
            # Without a second link we cannot safely discard an open inode.
            return False
        held.unlink()
        final = os.fstat(fh.fileno())
        if (before.st_size, before.st_mtime_ns) == (final.st_size, final.st_mtime_ns):
            backup.unlink()
            return True
        os.replace(backup, held)
        return False


def folded(path):
    return unicodedata.normalize("NFD", str(path)).casefold()


def aliases_current(root, path, aliases):
    key = folded(path)
    for candidate in aliases.get(key, ()):
        old = path_without_symlinks(root, str(path))
        target = path_without_symlinks(root, candidate)
        if not (old and target and old.exists() and target.exists() and old.samefile(target)):
            continue
        # Hard links share an inode but occupy distinct directory entries.
        if not old.parent.samefile(target.parent):
            continue
        if old.name != target.name and old.stat().st_nlink > 1:
            entries = os.listdir(old.parent)
            if old.name in entries and target.name in entries:
                continue
        return True
    return False


def rollback_ancestor(root, parents, current, aliases):
    for i, parent in enumerate(parents):
        if str(parent) in current:
            return i
        if aliases_current(root, parent, aliases):
            return i
    return None


def remove_empty_parents(directory, stop):
    """Return the first directory still present and whether to retry promptly."""
    while directory != stop:
        try:
            directory.rmdir()
        except FileNotFoundError:
            pass
        except OSError as exc:
            if isinstance(exc, PermissionError) or exc.errno == errno.EROFS:
                try:
                    # Some filesystems check write access before emptiness.
                    return directory, not any(directory.iterdir())
                except OSError:
                    return directory, True
            return directory, False
        directory = directory.parent
    return None, False


@contextmanager
def retirement_path(old, internal, directories):
    # The first rename must itself be recoverable after a hard stop. Start at
    # _internal and, across mounts, use the outermost same-mount directory.
    # Never leave a hold inside a directory the rollback needs to collapse.
    source = internal / "src"
    parents = list(old.parents)
    for parent in reversed(parents[: parents.index(internal) + 1]):
        if parent in directories:
            break
        try:
            recovery = Path(tempfile.mkdtemp(prefix=".retired-packages-", dir=parent))
        except OSError as exc:
            if isinstance(exc, PermissionError) or exc.errno == errno.EROFS:
                continue
            raise
        held = recovery / old.relative_to(source if parent == internal else parent)
        try:
            held.parent.mkdir(parents=True, exist_ok=True)
            try:
                os.replace(old, held)
            except OSError as exc:
                if exc.errno == errno.EXDEV:
                    continue
                if isinstance(exc, FileNotFoundError):
                    try:
                        old.lstat()
                    except FileNotFoundError:
                        yield None
                        return
                raise
            yield held
            return
        finally:
            remove_empty_parents(held.parent, parent)
    raise PermissionError(errno.EACCES, "No writable recovery directory", old)


def retire_packages(root, internal, owned, current):
    deferred = {}
    directories = set()
    retired_parents = {}
    retired = owned.keys() - current.keys()
    aliases = {}
    live_dirs = set()
    if retired:
        for path in current:
            live_dirs.update((root / path).parents)
            aliases.setdefault(folded(path), []).append(path)
    for name in retired:
        # A rollback can turn pkg/data/item back into a file named pkg/data.
        # Only the ancestor chain of a tracked child is ours to remove.
        parents = list(Path(name).parents)
        rollback = None
        try:
            if aliases_current(root, name, aliases):
                continue
            rollback = rollback_ancestor(root, parents, current, aliases)
            if rollback is not None:
                old = destination(root, name, allow_directory=True)
                directories.update(root / p for p in parents[: rollback + 1])
            else:
                # An empty hash list only tracks the parent. Whatever now
                # occupies the child path belongs to the owner.
                if not owned[name]:
                    parent = path_without_symlinks(root, str(parents[0]))
                    if parent is not None and not any(folded(p) in aliases for p in parents):
                        retired_parents[parent] = name
                    continue
                old = path_without_symlinks(root, name)
                # Once the last tracked child leaves the inventory, an empty
                # directory could block a later rollback to a file. Leave
                # distinct case variants of a live path alone on Linux.
                if (
                    old is not None
                    and not any(folded(p) in aliases for p in parents)
                    and not old.is_dir()
                ):
                    retired_parents[old.parent] = name
            if not owned[name] or old is None or not old.is_file():
                continue
            with retirement_path(old, internal, directories) as held:
                if held is None or held.is_symlink() or not held.is_file():
                    continue
                try:
                    if retire_if_unchanged(held, owned[name]):
                        continue
                except PermissionError:
                    pass
                # Copying back to _internal would lose later writes through
                # open descriptors. Keep the original on its own mount.
                print(f"Preserved retired package file at {held}", file=sys.stderr)
        except OSError as exc:
            # A rollback must clear this subtree. Otherwise leave files we
            # cannot inspect, remove or move in the owner's directory.
            if rollback is not None or not (
                isinstance(exc, PermissionError) or exc.errno == errno.EROFS
            ):
                raise
            deferred[name] = owned[name]
            print(f"Could not retire {name}: {exc}", file=sys.stderr)

    for parent, name in retired_parents.items():
        remaining, retry = remove_empty_parents(parent, internal / "src")
        if remaining is None or remaining in live_dirs:
            continue
        # Only rmdir is authorized. Remember a nonempty directory for future
        # rollbacks without forcing a new transfer on every warm sync.
        if retry:
            deferred.setdefault(name, [])
        elif name not in deferred:
            current[name] = []
    for directory in sorted(directories, key=lambda p: len(p.parts), reverse=True):
        if directory.is_dir():
            directory.rmdir()
    return deferred


def install_packages(root, receipt, index: PackageIndex, pending, staging, consume):
    # A worker can outlive its sync lease. Validate the base and commit its
    # replacement under the same machine-local lock, including on macOS.
    with receipt.with_suffix(".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        consume()
        try:
            with receipt.open("rb") as source:
                actual = source.read(RECEIPT_LIMIT + 1)
        except FileNotFoundError:
            actual = b""
        if len(actual) > RECEIPT_LIMIT:
            actual = b""
        if actual.hex() != index["expected"]:
            raise RuntimeError("Package installation superseded by another sync")
        for name, (digest, mode) in index["files"].items():
            if name not in pending and not matches(
                destination(root, name, allow_directory=True), digest, mode
            ):
                # The host retries once with every member.
                sys.exit(BASE_CHANGED)
        copy_journal = receipt.with_name(".package-stage.json")
        recover_stage(root, copy_journal)
        writer = index["publication"]
        # Existing managed files may have either digest after a crash. An
        # untracked file can already match the incoming bytes, so adopt it
        # only once publication succeeds.
        inventory = receipt.with_name(".package-files.json")
        unresolved = {}
        manifest, module, legacy_pending = legacy_manifest(receipt.parent)
        owned, imported = read_inventory(
            inventory, index["previous"], unresolved, actual, staging
        )
        adopt_legacy_files(owned, module)
        adopted, retry_legacy = recover_legacy_manifests(receipt.parent, owned, imported)
        current = {name: [digest] for name, (digest, _) in index["files"].items()}
        tracked = Replacements(pending)
        omitted = {}
        replacements = dict(unresolved)
        for name, (digest, _) in index["files"].items():
            if not owned.get(name):
                owned.pop(name, None)
            if name not in owned and name not in pending:
                omitted[name] = current[name]
                continue
            if name not in owned:
                # A previous rename may be unverifiable until permissions
                # return. Keep its evidence through this attempt's rename.
                replacements[name] = [
                    *unresolved.get(name, ()),
                    tracked.track(name, digest),
                ]
                continue
            if digest not in owned.setdefault(name, []):
                owned[name].append(digest)

        # A failed update must also supersede earlier snapshots, including
        # those taken while another installation was still in progress.
        dirty = staging / "pending"
        dirty.write_text(f":{writer}", encoding="ascii")
        dirty.chmod(0o600)
        os.replace(dirty, receipt)
        journal = dict(owned, replacements=replacements) if replacements else owned
        if adopted:
            journal = dict(journal, imported=[folder.name for folder in adopted])
        record_inventory(inventory, staging, journal)
        remaining = []
        for folder in adopted:
            try:
                (folder / ".sandbox_manifest.json").unlink(missing_ok=True)
                remove_empty_parents(folder, receipt.parent)
            except OSError as exc:
                if not isinstance(exc, PermissionError) and exc.errno != errno.EROFS:
                    raise
                remaining.append(folder.name)
                retry_legacy = True
        if legacy_pending:
            save_legacy_manifest(receipt.parent)
        if manifest is not None and "version" in module:
            # A rollback to a pre-batch worker must detect the change even
            # if this worker dies before writing the final unified manifest.
            del module["version"]
            record_inventory(
                receipt.parent / ".sandbox_manifest.json", staging, manifest
            )
        deferred = retire_packages(root, receipt.parent, owned, current)
        publish(
            pending, journal=copy_journal, replacements=tracked,
            save=lambda: record_inventory(inventory, staging, journal),
        )
        for name, (digest, mode) in index["files"].items():
            path = destination(root, name)
            if not path.is_file():
                raise RuntimeError("Missing package file after publication")
            # Local edits to omitted files do not take the package lock.
            if not matches(path, digest, mode):
                raise RuntimeError(f"Package verification failed for {name}")
        unresolved = {k: v for k, v in unresolved.items() if k not in current}
        current.update(deferred)
        if unresolved:
            current["replacements"] = unresolved
        incomplete = deferred or unresolved or legacy_pending or retry_legacy
        marker = "~" if incomplete else ""
        committed = f"{index['version']}:{marker}{writer}".encode("ascii")
        if omitted:
            # The inventory rename can succeed while the receipt rename fails.
            for name in omitted:
                del current[name]
            current["adoption"] = {"receipt": committed.hex(), "files": omitted}
        if remaining:
            current["imported"] = remaining
        if journal != current:
            record_inventory(inventory, staging, current)
        stamp = staging / "version"
        stamp.write_bytes(committed)
        stamp.chmod(0o600)
        os.replace(stamp, receipt)


class FolderStaged(Exception):
    """A crashed folder pass still has to land or reverse the rename."""


def folder_moved(root, archive):
    """Resolve a folder pass killed on either side of the rename."""
    try:
        raw = Path(str(archive) + ".move").read_text(encoding="utf-8")
    except FileNotFoundError:
        return False

    def unchanged(record):
        name, device, inode = record
        folder = path_without_symlinks(root, name)
        if folder is None:
            raise ValueError("Folder move contains a symlink")
        try:
            st = folder.stat()
        except FileNotFoundError:
            return False
        return (st.st_dev, st.st_ino) == (device, inode)

    guard = json.loads(raw)
    if "stage" in guard and unchanged(guard["stage"]):
        raise FolderStaged
    return not unchanged(guard["source"]) or (
        "landing" in guard and unchanged(guard["landing"])
    )


def install(path, digest, reconcile_tools):
    internal = path.parent
    if internal.is_symlink():
        raise ValueError("Invalid internal directory")
    root = internal.parent
    with ExitStack() as stack:
        # A concurrent replay can consume the archive after the shell check.
        # Tool archives remain revocable until the receiver owns the union
        # lock. A folder move can win even after the archive has been read.
        def consume():
            if index["operation"] == "tools" and folder_moved(root, path):
                sys.exit(ARCHIVE_GONE)
            try:
                path.unlink()
            except FileNotFoundError:
                sys.exit(ARCHIVE_GONE)

        try:
            archive = stack.enter_context(path.open("rb"))
        except FileNotFoundError:
            sys.exit(ARCHIVE_GONE)
        # The shell trap also covers a failed interpreter or a killed process.
        stack.callback(path.unlink, missing_ok=True)
        tmp = stack.enter_context(
            tempfile.TemporaryDirectory(dir=internal, prefix=".assets-stage-")
        )
        if stream_digest(archive) != digest:
            raise ValueError("Asset archive digest mismatch")
        archive.seek(0)
        staging = Path(tmp)
        try:
            index, pending = stage(archive, root, staging)
        except (OSError, ValueError):
            # A competing receiver can consume the archive and replace the
            # very paths we are inspecting. Let the sender check its receipt.
            try:
                path.lstat()
            except FileNotFoundError:
                sys.exit(ARCHIVE_GONE)
            raise
        if index["operation"] == "packages":
            install_packages(root, internal / RECEIPT, index, pending, staging, consume)
        elif index["operation"] == "tools":
            if len(pending) != len(index["files"]):
                raise ValueError("Incomplete tool archive")
            tracked = Replacements(pending)
            # A move may have died while the original folder was in staging.
            # Release the lock between checks so recovery can put it back.
            deadline = time.monotonic() + 10
            while True:
                try:
                    result = reconcile_tools(
                        index["args"],
                        consume=consume,
                        publish=lambda save: publish(pending, replacements=tracked, save=save),
                        track=tracked.track,
                        files=index["files"],
                        publication=index["publication"],
                    )
                    break
                except FolderStaged:
                    if time.monotonic() >= deadline:
                        raise RuntimeError("Workspace move still pending, retry sync") from None
                    time.sleep(0.2)
            print(json.dumps(result))
        else:
            raise ValueError("Unknown asset operation")
