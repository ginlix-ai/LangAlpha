"""A version's files, and what changed between two versions."""

from __future__ import annotations

import asyncio
import base64
import difflib
from collections.abc import Callable, Mapping
from typing import Any, NamedTuple

from src.server.models.org_catalog import DiffOut, FileEntry, FilesOut
from src.server.services.org_catalog import rights
from src.server.services.org_catalog.archive import version_archive
from src.server.services.org_catalog.errors import no_version
from src.server.services.org_catalog.rights import Viewer
from src.server.services.org_catalog.views import readable_versions, visible_item
from src.server.services.user_skills.validate import archive_entries

#: The text diffs one answer carries in all, so a large skill cannot make one
#: unbounded.
DIFF_CAP_BYTES = 200 * 1024

#: A text file with a side over this many bytes or lines gets no text diff:
#: difflib's matching grows with the square of a file's repeated lines, so
#: the cap on the answer alone would not bound the work (a 200 KB file of
#: repeated lines took seconds).
DIFF_FILE_MAX_BYTES = 256 * 1024
DIFF_FILE_MAX_LINES = 5_000


class File(NamedTuple):
    """One file of a version: its bytes and whether it is executable."""

    data: bytes
    executable: bool = False


async def archive_files(raw: bytes) -> dict[str, File]:
    """An archive's files by path."""
    entries = await asyncio.to_thread(archive_entries, raw)
    return {path: File(data, executable) for path, data, executable in entries}


async def _readable(viewer: Viewer, item: dict[str, Any], versions: list[int]) -> list[int]:
    """Refuse a version the viewer may not read as one that does not exist;
    the numbers of those they may read, newest first."""
    readable = [v["version"] for v in await readable_versions(viewer, item)]
    if not set(versions) <= set(readable):
        raise no_version("No such version.")
    return readable


async def files(viewer: Viewer, item_id: str, version: int) -> FilesOut:
    item, _ = await visible_item(viewer, item_id)
    await _readable(viewer, item, [version])
    found = await archive_files(await version_archive(item_id, version))
    return FilesOut(
        files=[
            FileEntry(
                path=p, bytes=len(f.data), content=base64.b64encode(f.data).decode(),
                executable=f.executable,
            )
            for p, f in sorted(found.items())
        ]
    )


async def archive(viewer: Viewer, item_id: str, version: int) -> tuple[str, bytes]:
    """A version's whole folder as the zip it was published as, with the
    skill's name, for someone who may read that version."""
    item, _ = await visible_item(viewer, item_id)
    await _readable(viewer, item, [version])
    return item["name"], await version_archive(item_id, version)


def _text(data: bytes) -> str | None:
    if b"\0" in data:
        return None
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        return None


def _lines(text: str) -> list[str]:
    """``text`` split on ``"\\n"`` alone (not ``\\r`` or form feeds), newlines kept."""
    lines = [line + "\n" for line in text.split("\n")]
    lines[-1] = lines[-1][:-1]
    return lines if lines[-1] else lines[:-1]


def _unified(old: str, new: str, *, fromfile: str, tofile: str, budget: int) -> str | None:
    """The unified diff of two texts, or ``None`` once it outgrows ``budget``
    bytes, so a large diff is never built whole. A last line without a newline
    is marked as ``diff`` does, so it cannot run into the next line."""
    parts: list[str] = []
    size = 0
    for line in difflib.unified_diff(_lines(old), _lines(new), fromfile=fromfile, tofile=tofile):
        if not line.endswith("\n"):
            line += "\n\\ No newline at end of file\n"
        size += len(line.encode())
        if size > budget:
            return None
        parts.append(line)
    return "".join(parts)


def _too_large(data: bytes) -> bool:
    return len(data) > DIFF_FILE_MAX_BYTES or data.count(b"\n") > DIFF_FILE_MAX_LINES


def _utf8_size(text: str) -> int:
    return len(text.encode())


def _mode(old: File | None, new: File | None) -> str | None:
    """The executable bit's move from ``old`` to ``new``; a removed file has none."""
    if new is None:
        return None
    was = old is not None and old.executable
    if new.executable == was:
        return None
    return "+x" if new.executable else "-x"


def compare(
    old: Mapping[str, File],
    new: Mapping[str, File],
    *,
    a: str,
    b: str,
    cap: int = DIFF_CAP_BYTES,
    size: Callable[[str], int] = _utf8_size,
) -> tuple[list[dict[str, Any]], bool]:
    """Each file added, removed or changed from ``old`` to ``new``, in path
    order; a file whose executable bit alone moved is changed too, with an
    empty diff, and ``mode`` says how the bit moved. Text gets a unified
    diff while ``cap`` lasts (each diff counted by ``size``). A file without
    one says why in ``omitted``: ``binary``, ``too_large`` (over the
    per-file bounds) or ``cap``. One file left out costs only itself: a
    smaller one after it still gets its diff. The second value is whether
    any file was left out for the cap."""
    out: list[dict[str, Any]] = []
    budget = cap
    truncated = False
    for path in sorted(old.keys() | new.keys()):
        before, after = old.get(path), new.get(path)
        if before == after:
            continue
        change = "added" if before is None else "removed" if after is None else "changed"
        sides = [before.data if before else b"", after.data if after else b""]
        text: str | None = None
        omitted: str | None = None
        if sides[0] == sides[1]:
            text = ""
        elif None in (texts := [_text(d) for d in sides]):
            omitted = "binary"
        elif any(_too_large(d) for d in sides):
            omitted = "too_large"
        else:
            # ``size`` counts no less than UTF-8 bytes, so the remaining
            # budget also stops the build of a diff that cannot fit.
            text = _unified(
                texts[0], texts[1], fromfile=f"{a}/{path}", tofile=f"{b}/{path}", budget=budget
            )
            if text is not None and (cost := size(text)) <= budget:
                budget -= cost
            else:
                text, omitted, truncated = None, "cap", True
        out.append({
            "path": path, "change": change, "diff": text, "omitted": omitted,
            "mode": _mode(before, after),
        })
    return out, truncated


async def diff(
    viewer: Viewer, item_id: str, from_version: int, to_version: int | None
) -> DiffOut:
    item, _ = await visible_item(viewer, item_id)
    asked = [from_version] if to_version is None else [from_version, to_version]
    readable = await _readable(viewer, item, asked)
    if to_version is None:
        draft = item["draft_version"] if rights.may_maintain(viewer, item) else None
        to_version = draft or item["live_version"] or readable[0]

    async def read(version: int) -> dict[str, File]:
        return await archive_files(await version_archive(item_id, version))

    old, new = await asyncio.gather(read(from_version), read(to_version))
    changes, truncated = await asyncio.to_thread(
        compare, old, new, a=f"v{from_version}", b=f"v{to_version}"
    )
    return DiffOut.model_validate(
        {"from_version": from_version, "to_version": to_version, "files": changes, "truncated": truncated}
    )
