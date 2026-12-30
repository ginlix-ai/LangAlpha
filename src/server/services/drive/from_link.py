"""Files saved into a Drive from someone's share link.

Everything a copy makes is marked (``drive_entries.from_link``): a page among
them was written by someone else, and is shown reading no further than the
copy it came in (``drive_page_grants``).
"""

from __future__ import annotations

from dataclasses import dataclass

from src.server.database.drive import writes
from src.server.database.drive.keys import normalize, path_bytes, path_key
from src.server.database.drive.records import Actor, DriveError, Space
from src.server.services.drive import content_bytes
from src.server.services.drive import service as drive


@dataclass(frozen=True)
class NewFile:
    #: Under the folder it is added in; the name alone for one added by itself.
    path: str
    data: bytes
    content_type: str | None = None


async def add_files(
    space: Space, dst: str, files: list[NewFile], *, actor: Actor, folder: bool
) -> str:
    """Save ``files`` as new files, all in one change or none: the one of
    them at ``dst``, or with ``folder`` each at its path in a new folder
    there. A name taken at ``dst`` puts it beside under a numbered name; the
    answer is where it landed. Refused, before any byte is stored, for room
    and for two files whose names a Drive takes for one (``path_key``)."""
    drive.refuse_read_only(space)
    dst = normalize(dst)
    bounds = await drive.limits(space)
    kept: list[tuple[str, writes.ContentRef, bytes]] = []
    named: dict[str, tuple[str, str]] = {}
    for file in files:
        path = normalize(f"{dst}/{file.path}") if folder else dst
        ref = await content_bytes.described(path, file.data, bounds, file.content_type)
        other, sha = named.setdefault(path_key(path), (file.path, ref.sha256))
        if sha != ref.sha256:
            raise DriveError(
                "exists",
                f"A Drive takes {other} and {file.path} for one file, and they differ."
                " Save this to a workspace instead",
            )
        kept.append((path[len(dst) :], ref, file.data))
    storing = {ref.sha256: data for _, ref, data in kept if content_bytes.for_store(ref)}

    async def land(tx: writes.Tx) -> str:
        at = await tx.free_name(dst, folder=folder, below=max(path_bytes(p) for p, _, _ in kept))
        for under, ref, data in kept:
            # By the file, not its bytes: a text file is kept as text whatever
            # else in the copy holds the same.
            stored = content_bytes.for_store(ref)
            await tx.save(
                at + under,
                ref,
                actor,
                data=None if stored else data,
                blob_user_id=space.bytes_owner if stored else None,
            )
        top = await tx.found(at)
        await tx.mark_from_link(top)
        return top.path

    if storing:
        await writes.trial(space.space_id, bounds, land)
        await content_bytes.upload_all(space.bytes_owner, storing)
    async with drive.changing(space, bounds) as tx:
        return await land(tx)
