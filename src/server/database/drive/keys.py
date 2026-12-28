"""What a Drive path may be, and the key two paths collide on.

Rules a copy of the tree to a POSIX disk keeps: a segment fits a file name
there (at most 255 bytes, never ``.`` or ``..``), with no control character
and no space at either end. Names Windows refuses (``?``, ``:``, ``<`` and
its reserved names) are allowed. The service checks what a caller sends
(``normalize``); the writes check the names they build themselves (a
restored entry set beside a taken one).
"""

from __future__ import annotations

import posixpath
import unicodedata
from typing import Literal

from src.server.database.drive.records import DriveError

#: The limits below are also spelled out for the person in the web app's
#: ``drive`` copy (``errors.name.*``).
#:
#: Bytes of UTF-8, so a path under a computer's mount prefix stays well inside
#: Linux's 4096-byte path limit.
MAX_PATH_BYTES = 1024
MAX_DEPTH = 32
MAX_SEGMENT_BYTES = 255


def split_path(path: str) -> tuple[str, str]:
    """``path``'s parent folder and its name."""
    parent, _, name = path.rpartition("/")
    return parent, name


def path_from(file: str, path: str) -> str:
    """``path`` as a page at ``file`` would name it (``../data/x.json``), or
    ``.`` for the page itself, so it holds when either is renamed or the folder
    both are in moves."""
    return "." if path == file else posixpath.relpath(f"/{path}", f"/{split_path(file)[0]}")


def path_at(file: str, relative: str) -> str:
    """The path ``relative`` (``path_from``) names from ``file``. One that
    climbs past the top folder starts with ``..``, which names no file."""
    return file if relative == "." else posixpath.normpath(posixpath.join(split_path(file)[0], relative))


def path_depth(path: str) -> int:
    return path.count("/") + 1


def path_bytes(path: str) -> int:
    return len(path.encode("utf-8"))


def _fold(segment: str) -> str:
    return unicodedata.normalize("NFC", unicodedata.normalize("NFC", segment).casefold())


def path_key(path: str) -> str:
    """What a case-insensitive disk would take ``path`` for: full case
    folding, so ``straße`` meets ``STRASSE`` and ``ς`` meets ``σ``, which
    ``lower()`` keeps apart. Folded a segment at a time, so the key of a
    path under a folder starts with the folder's key and a slash."""
    return "/".join(_fold(s) for s in path.split("/")) if path else ""


def at_or_below(path: str, top: str) -> bool:
    """Whether ``path`` is the entry at ``top`` or under it, by the names a
    case-insensitive disk would take them for; everything is under ``''``."""
    return not top or f"{path_key(path)}/".startswith(f"{path_key(top)}/")


#: The rule a path breaks: an ``invalid_path``'s ``reason``, for an app that
#: words it in the person's language. The rest only a program's path breaks.
Broken = Literal[
    "name_too_long", "path_too_long", "too_deep", "dot_name", "edge_space", "control_character"
]


def _invalid(message: str, reason: Broken | None = None) -> DriveError:
    return DriveError("invalid_path", message, {"reason": reason} if reason else None)


def check(path: str) -> None:
    """Raise ``invalid_path`` unless ``path`` (already NFC, no leading or
    trailing slash) keeps every rule."""
    if not path:
        raise _invalid("A path is required")
    if any("\ud800" <= ch <= "\udfff" for ch in path):
        # A lone surrogate has no UTF-8: refused here, before anything encodes it.
        raise _invalid("A path is not valid Unicode")
    if len(path.encode("utf-8")) > MAX_PATH_BYTES:
        raise _invalid(f"A path is at most {MAX_PATH_BYTES} bytes", "path_too_long")
    segments = path.split("/")
    if len(segments) > MAX_DEPTH:
        raise _invalid(f"A path is at most {MAX_DEPTH} levels deep", "too_deep")
    for segment in segments:
        if not segment:
            raise _invalid("A path has no empty segments")
        if segment in (".", ".."):
            raise _invalid("A path segment cannot be . or ..", "dot_name")
        if len(segment.encode("utf-8")) > MAX_SEGMENT_BYTES:
            raise _invalid(f"A name is at most {MAX_SEGMENT_BYTES} bytes", "name_too_long")
        if segment != segment.strip(" "):
            raise _invalid("A name cannot start or end with a space", "edge_space")
        if any(unicodedata.category(ch) == "Cc" for ch in segment):
            raise _invalid("A name cannot hold control characters", "control_character")


def check_under(top: str, below: int, deeper: int) -> None:
    """Raise ``invalid_path`` unless a folder at ``top`` keeps the limits
    with ``below`` more bytes and ``deeper`` more levels under it."""
    too_long = path_bytes(top) + below > MAX_PATH_BYTES
    if too_long or path_depth(top) + deeper > MAX_DEPTH:
        reason: Broken = "path_too_long" if too_long else "too_deep"
        raise _invalid("A path under the folder would grow past the limit", reason)


def normalize(path: str, *, root: bool = False) -> str:
    """``path`` NFC-normalised, with a leading or trailing slash dropped.
    ``root`` admits ``''``, the space's top folder, for the calls that read
    a folder.

    Raises:
        DriveError: ``invalid_path``.
    """
    path = unicodedata.normalize("NFC", path or "")
    path = path.removeprefix("/").removesuffix("/")
    if not path and root:
        return ""
    check(path)
    return path
