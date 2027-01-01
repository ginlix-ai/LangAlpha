"""Bind-mount file I/O: a Docker sandbox's files read and written on the
server's own host, in the folder its working directory is bound to."""

from __future__ import annotations

import contextlib
import errno
import os
import stat

import structlog

from src.utils.refusals import refused

logger = structlog.get_logger(__name__)


def make_work_folder(parent: str, name: str) -> str:
    """Make the folder *name* under *parent* for one container to share, with
    *parent*'s permission bits and, where the server may, its owner: the
    image's user is rarely the server's, and writes where the operator
    allowed others to."""
    path = os.path.join(parent, name)
    os.makedirs(path, exist_ok=True)
    info = os.stat(parent)
    os.chmod(path, stat.S_IMODE(info.st_mode))
    # Only a privileged server may give a folder to another owner.
    with contextlib.suppress(OSError, AttributeError):
        os.chown(path, info.st_uid, info.st_gid)
    return path


def _in_host_folder(working_dir: str, sandbox_path: str) -> bool:
    """Whether *sandbox_path* is under *working_dir*, the one part of the
    container the host folder holds. A relative path is."""
    return not sandbox_path.startswith("/") or f"{sandbox_path}/".startswith(f"{working_dir}/")


def _host_resolve(host_work_dir: str, working_dir: str, sandbox_path: str) -> str:
    """Map a path ``_in_host_folder`` to a host filesystem path, unresolved:
    the sandbox writes this folder, so only ``_host_open`` may open it."""
    return os.path.join(host_work_dir, sandbox_path.removeprefix(working_dir).lstrip("/"))


def _host_open(host_work_dir: str, working_dir: str, sandbox_path: str, flags: int) -> int:
    """Open *sandbox_path* in *host_work_dir*, the folder the container's
    *working_dir* is bound to, never anything outside it.

    The sandbox makes links in that folder, and the server follows them
    on its own host, so a link out of the folder would be followed with the
    server's own access. The path is
    resolved first and refused unless it lands inside the folder; then
    each component is opened in turn without following a link, so a link
    swapped in after the check fails the open rather than escaping. Only
    a regular file opens, never a FIFO that would hold the read forever.
    """
    creating = bool(flags & os.O_CREAT)
    if creating:
        # The folder itself is the server's to make, as create does.
        os.makedirs(host_work_dir, exist_ok=True)
    root = os.path.realpath(host_work_dir)
    resolved = os.path.realpath(_host_resolve(host_work_dir, working_dir, sandbox_path))
    if os.path.commonpath([root, resolved]) != root:
        _refuse(host_work_dir, sandbox_path, "it leads outside the sandbox's folder")
        raise PermissionError(f"{sandbox_path} leads outside the sandbox's folder")
    parts = [p for p in os.path.relpath(resolved, root).split(os.sep) if p != "."]
    if not parts:
        raise IsADirectoryError(f"{sandbox_path} is a folder")
    folder = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        for name in parts[:-1]:
            if creating:
                try:
                    os.mkdir(name, 0o755, dir_fd=folder)
                except FileExistsError:
                    pass
            inner = _open_unfollowed(
                sandbox_path,
                name,
                os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC,
                folder,
            )
            os.close(folder)
            folder = inner
        fd = _open_unfollowed(
            sandbox_path, parts[-1], flags | os.O_NONBLOCK | os.O_CLOEXEC, folder
        )
    finally:
        os.close(folder)
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        _refuse(host_work_dir, sandbox_path, "it is not a regular file")
        raise PermissionError(f"{sandbox_path} is not a regular file")
    os.set_blocking(fd, True)
    return fd


def _refuse(host_work_dir: str, sandbox_path: str, why: str) -> None:
    refused(
        logger,
        "sandbox.host_file",
        "Docker dev-mode file access to %s refused: %s (host folder %s)",
        sandbox_path,
        why,
        host_work_dir,
        key=f"{host_work_dir}:{sandbox_path}",
    )


def _host_write(
    host_work_dir: str, working_dir: str, sandbox_path: str, content: bytes
) -> None:
    fd = _host_open(
        host_work_dir, working_dir, sandbox_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC
    )
    with os.fdopen(fd, "wb") as f:
        f.write(content)


def _open_unfollowed(sandbox_path: str, name: str, flags: int, folder: int) -> int:
    """Open *name* in the directory *folder* without following a link, which
    is refused with PermissionError: Linux answers a link opened so with
    ELOOP, macOS a link opened as a directory with ENOTDIR."""
    try:
        return os.open(name, flags | os.O_NOFOLLOW, 0o644, dir_fd=folder)
    except OSError as e:
        if e.errno in (errno.ELOOP, errno.EMLINK) or (
            e.errno == errno.ENOTDIR
            and stat.S_ISLNK(os.stat(name, dir_fd=folder, follow_symlinks=False).st_mode)
        ):
            refused(
                logger,
                "sandbox.host_file",
                "Docker dev-mode file access to %s refused: it changed into a link "
                "while it was opened",
                sandbox_path,
                key=sandbox_path,
            )
            raise PermissionError(
                f"{sandbox_path} changed into a link while it was opened"
            ) from e
        raise
