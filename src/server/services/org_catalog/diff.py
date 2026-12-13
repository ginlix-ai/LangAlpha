"""A version's files, and what changed between two versions."""

from __future__ import annotations

import asyncio
import base64
import difflib
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from src.server.models.org_catalog import DiffOut, FileEntry, FilesOut
from src.server.services.org_catalog import rights
from src.server.services.org_catalog.archive import version_archive
from src.server.services.org_catalog.errors import no_version
from src.server.services.org_catalog.rights import Viewer
from src.server.services.org_catalog.views import readable_versions, visible_item
from src.server.services.user_skills.validate import archive_file_pairs

#: The text diffs one answer carries in all, so a large skill cannot make one
#: unbounded.
DIFF_CAP_BYTES = 200 * 1024

#: A text file with a side over this many bytes or lines gets no text diff:
#: difflib's matching grows with the square of a file's repeated lines, so
#: the cap on the answer alone would not bound the work (a 200 KB file of
#: repeated lines took seconds).
DIFF_FILE_MAX_BYTES = 256 * 1024
DIFF_FILE_MAX_LINES = 5_000


async def archive_files(raw: bytes) -> dict[str, bytes]:
    """An archive's files by path."""
    return dict(await asyncio.to_thread(archive_file_pairs, raw))


@dataclass(frozen=True)
class ChangedPaths:
    added: list[str]
    changed: list[str]
    removed: list[str]


def changed_paths(old: Mapping[str, bytes], new: Mapping[str, bytes]) -> ChangedPaths:
    """The paths ``new`` adds, changes and removes against ``old``, sorted."""
    return ChangedPaths(
        added=sorted(new.keys() - old.keys()),
        changed=sorted(p for p in old.keys() & new.keys() if old[p] != new[p]),
        removed=sorted(old.keys() - new.keys()),
    )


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
    pairs = await archive_files(await version_archive(item_id, version))
    return FilesOut(
        files=[
            FileEntry(path=p, bytes=len(d), content=base64.b64encode(d).decode())
            for p, d in sorted(pairs.items())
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


def compare(
    old: Mapping[str, bytes], new: Mapping[str, bytes], *, a: str, b: str
) -> tuple[list[dict[str, Any]], bool]:
    """Each file added, removed or changed from ``old`` to ``new``, with a
    unified diff for text until :data:`DIFF_CAP_BYTES` is spent. A file over
    the size bounds, or any after the budget is spent, gets no diff and
    marks the answer truncated."""
    paths = changed_paths(old, new)
    kinds = {
        **dict.fromkeys(paths.added, "added"),
        **dict.fromkeys(paths.changed, "changed"),
        **dict.fromkeys(paths.removed, "removed"),
    }
    out: list[dict[str, Any]] = []
    budget = DIFF_CAP_BYTES
    truncated = False
    for path in sorted(kinds):
        sides = [old.get(path, b""), new.get(path, b"")]
        texts = [_text(old[path]) if path in old else "", _text(new[path]) if path in new else ""]
        entry: dict[str, Any] = {
            "path": path, "change": kinds[path], "diff": None, "binary": None in texts,
        }
        if not entry["binary"]:
            diff = None
            if not truncated and not any(_too_large(d) for d in sides):
                diff = _unified(
                    texts[0], texts[1], fromfile=f"{a}/{path}", tofile=f"{b}/{path}", budget=budget
                )
            if diff is None:
                truncated = True
            else:
                entry["diff"] = diff
                budget -= len(diff.encode())
        out.append(entry)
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

    async def read(version: int) -> dict[str, bytes]:
        return await archive_files(await version_archive(item_id, version))

    old, new = await asyncio.gather(read(from_version), read(to_version))
    changes, truncated = await asyncio.to_thread(
        compare, old, new, a=f"v{from_version}", b=f"v{to_version}"
    )
    return DiffOut.model_validate(
        {"from_version": from_version, "to_version": to_version, "files": changes, "truncated": truncated}
    )
