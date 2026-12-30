"""Reading a shared Drive file's side of a version.

A Drive file has no computer to start and no stored copy that can lag: its
bytes are Postgres's and object storage's, so every mode of read is the same.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence

from src.server.database.artifacts import Artifact
from src.server.database.drive import reads
from src.server.database.drive.keys import normalize, path_key
from src.server.database.drive.records import DriveError, Entry
from src.server.services.artifacts.reader import Reader
from src.server.services.drive import content_bytes


class DriveReader:
    """Sizes and bytes of a space's live files, for one read of them: a file
    is read at the head it was found at."""

    def __init__(self, space_id: str) -> None:
        self._space_id = space_id
        #: By each path asked for, and by the file's own where that differs
        #: (a Drive tells no case apart, and a manifest lists both).
        self.entries: dict[str, Entry] = {}
        #: By folded path, so another spelling found later is the same head.
        self._by_key: dict[str, Entry] = {}

    async def _find(self, paths: Sequence[str]) -> None:
        keys: dict[str, str] = {}
        for path in paths:
            try:
                keys[path] = path_key(normalize(path))
            except DriveError:
                # A string no file here can be named.
                continue
        for entry in await reads.live_files_at(self._space_id, list(set(keys.values()) - self._by_key.keys())):
            self._by_key.setdefault(path_key(entry.path), entry)
        for path, key in keys.items():
            if (entry := self._by_key.get(key)) is not None:
                self.entries[path] = self.entries[entry.path] = entry

    async def stat(self, paths: list[str]) -> dict[str, tuple[str, int]]:
        await self._find([p for p in paths if p not in self.entries])
        return {p: (e.path, e.size or 0) for p in paths if (e := self.entries.get(p)) is not None}

    async def read(self, path: str) -> bytes | None:
        if path not in self.entries:
            await self._find([path])
        entry = self.entries.get(path)
        if entry is None or entry.sha256 is None:
            return None
        # By digest: a save in the same sitting rewrites the version in place.
        content = await reads.content_by_sha(self._space_id, entry.sha256)
        if content is None:
            return None
        return await content_bytes.read_range(content, 0, content.size)


def drive_reader(space_id: str) -> Reader:
    files = DriveReader(space_id)
    return Reader(files, "/", (), markdown_beside=True, entries=files.entries)


async def secrets_of(artifact: Artifact, entries: Iterable[Entry], actor: str | None) -> set[str]:
    """The people whose secrets a version of ``entries`` keeps out. A space is
    no person and has no vault, and in a team's anyone's agent may have written
    a value of theirs into any of its files: so everyone who saved one, whoever
    publishes, and all the link has kept out before (``Artifact.secrets_of``)."""
    savers = await reads.writers_of([e.entry_id for e in entries])
    return {*artifact.secrets_of, *savers, *([actor] if actor else ())}
