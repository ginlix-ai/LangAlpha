"""A published version as the files a person saves for themselves.

One file is saved as it is. Several go in a folder of their own, each where it
was beside the others, so a page's relative references hold. A Markdown
document's are respelled, since a workspace reads them from its top folder and
a Drive from the document's own, and a copy may land in the other.
"""

from __future__ import annotations

import asyncio
import posixpath
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from itertools import takewhile

from src.server.database.artifacts import StoredVersionFile, Version
from src.server.database.workspace_file_blobs import fetch_blob
from src.server.services.artifacts.manifest import resolve_ref
from src.server.services.artifacts.references import file_kind, respelled_markdown

_READS_AT_ONCE = 8
_NAME_CHARS = 80
#: A dot (the group) or a slash as a URL, markup or a JSON string may escape it.
_ESCAPED = re.compile(
    # HTML reads a number without its ";" too.
    rb"(%2e|&#0*46(?![0-9]);?|&#x0*2e(?![0-9a-f]);?|&period;)"
    rb"|%2f|&#0*47(?![0-9]);?|&#x0*2f(?![0-9a-f]);?|&sol;|\\/",
    re.IGNORECASE,
)
#: A backslash climbs too, where an address starts: elsewhere ``..\\n`` is text.
#: Opens on the dots, so the search can skip to them.
_CLIMB = re.compile(rb"""\.\.(?:/(?:\.\./)*|(?<=["'(=]\.\.)\\{1,2}(?:\.\.\\{1,2})*)""")

#: The path in the version that a reference names in one of its Markdown
#: documents, by the document's own path there; None for one that names none.
Names = Callable[[str, str], str | None]


def names_in_workspace(work_dir: str = "/", previous_dirs: Sequence[str] = ()) -> Names:
    """A workspace's Markdown is read from its top folder, ``work_dir`` on its
    computer."""
    return lambda ref, document: resolve_ref(ref, "", work_dir, previous_dirs)


def names_in_drive(dropped: int) -> Names:
    """A Drive's is read from the document's folder. ``dropped``: the folders
    above it that the version's paths leave out, which a reference still
    climbs or spells (``Version.folders_dropped``)."""

    def named(ref: str, document: str) -> str | None:
        found = resolve_ref(ref, "-/" * dropped + document, "/")
        return "/".join(found.split("/")[dropped:]) if found else None

    return named


@dataclass(frozen=True)
class CopiedFile:
    #: Under the copy's folder; the name alone for a copy of one file.
    path: str
    #: Its path in the version.
    was: str
    data: bytes
    content_type: str


@dataclass(frozen=True)
class SavedCopy:
    #: What the copy is called: its one file, or the folder its files go in.
    name: str
    #: The published file's path in the copy.
    entry: str
    files: list[CopiedFile]
    names: Names

    @property
    def folder(self) -> bool:
        return len(self.files) > 1

    def spelled(self, top: str | None = None) -> list[CopiedFile]:
        """The files, the Markdown among them naming the others from ``top``,
        the copy's folder in a workspace, or in a Drive (None) from the
        document's own."""
        now = {file.was: file.path for file in self.files}
        return [
            replace(file, data=self._respelled(file, now, top))
            if file_kind(file.path) == "markdown" else file
            for file in self.files
        ]

    def _respelled(self, file: CopiedFile, now: Mapping[str, str], top: str | None) -> bytes:
        def spell(ref: str) -> str | None:
            path = now.get(self.names(ref, file.was) or "")
            if path is None:
                return None
            if not self.folder:
                # Itself, under whatever name it is saved: the section alone.
                return "" if "#" in ref else None
            if top is not None:
                return f"{top}/{path}"
            return posixpath.relpath(path, posixpath.dirname(file.path) or ".")

        try:
            text = file.data.decode("utf-8")
        except UnicodeDecodeError:
            return file.data
        return respelled_markdown(text, spell).encode("utf-8")


async def _bytes_of(files: Mapping[str, StoredVersionFile]) -> dict[str, bytes]:
    room = asyncio.Semaphore(_READS_AT_ONCE)

    async def one(file: StoredVersionFile) -> bytes:
        if file.content is not None:
            return file.content
        async with room:
            return await fetch_blob(file.user_id, file.sha256)

    # Every read has ended before a failure is raised: what is held for the
    # copy is let go then.
    read = await asyncio.gather(*map(one, files.values()), return_exceptions=True)
    for data in read:
        if isinstance(data, BaseException):
            raise data
    return dict(zip(files, read))


def _folder_name(version: Version) -> str:
    """The published file's name, or for a page every site calls the same
    (``index.html``) its title."""
    stem = posixpath.splitext(posixpath.basename(version.entry_path))[0]
    if stem.lower() != "index" or not version.title:
        return stem
    title = " ".join(version.title.replace("/", " ").replace("\\", " ").split())
    return title[:_NAME_CHARS].strip(". ") or stem


def _climbs(body: bytes) -> int:
    """The most folders one address in ``body`` climbs."""
    plain = _ESCAPED.sub(lambda m: b"." if m.group(1) else b"/", body)
    return max((run.count(b"..") for run in _CLIMB.findall(plain)), default=0)


def _folders_left_out(data: Mapping[str, bytes]) -> int:
    """How many of the folders every file is under the copy does without. One
    stays where a page, or a file it loads, climbs out of it and may name it
    on the way back in (``../report/logo.png``): only Markdown is respelled. A
    script climbs from its own folder or from that of a page that loads it."""
    levels = zip(*(path.split("/")[:-1] for path in data))
    common = sum(1 for _ in takewhile(lambda names: len(set(names)) == 1, levels))
    page = min((path.count("/") for path in data if file_kind(path) == "html"), default=0)
    for path, body in data.items() if common else ():
        # A NUL: no text, so what reads as a climb in it is none.
        if file_kind(path) != "markdown" and b"\x00" not in body:
            climb = _climbs(body)
            level = path.count("/")
            if climb and file_kind(path) == "script":
                level = min(level, page)
            common = min(common, max(level - climb, 0))
    return common


async def copy_of(
    version: Version, files: Mapping[str, StoredVersionFile], names: Names
) -> SavedCopy:
    """``version``'s ``files`` as a copy. Raises ``BlobError`` where the store
    cannot give their bytes."""
    data = await _bytes_of(files)
    if len(files) == 1:
        paths = {p: posixpath.basename(p) for p in files}
        name = paths[version.entry_path]
    else:
        # Reads every byte, off the event loop.
        left_out = await asyncio.to_thread(_folders_left_out, data)
        paths = {p: p.split("/", left_out)[-1] for p in files}
        name = _folder_name(version)
    return SavedCopy(
        name,
        paths[version.entry_path],
        [CopiedFile(paths[p], p, data[p], f.content_type) for p, f in files.items()],
        names,
    )
