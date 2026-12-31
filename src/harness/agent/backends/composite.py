"""Composite filesystem backend — prefix-routed fan-out over the rich-method surface."""

from __future__ import annotations

import asyncio
import functools
import posixpath
from typing import Any, Callable, Protocol, Sequence, TypeVar

import structlog

from harness.agent.backends.results import (
    EditTextResult,
    GrepAnswer,
    RouteRefused,
    RouteUnavailable,
    WriteTextResult,
)
from harness.agent.backends.sandbox import SandboxBackend
from harness.agent.backends.search_match import DiskGlob, RgRefused, RgWalk
from harness.agent.backends.text_grep import UnsupportedPattern
from harness.core.paths import grep_working_dir, lexical_path
from harness.core.path_fold import FOLDER_LINKED_AGENT_SUBDIRS, computer_tier_relative_path
from harness.core.sandbox.glob_runtime import expand_braces
from harness.core.sandbox.grep_render import GrepLine

logger = structlog.get_logger(__name__)

_T = TypeVar("_T")

# A Grep filter longer than this is matched off the event loop: matching
# costs about what the filter is long for each route file, and one of
# thousands of alternatives over a thousand files would hold the loop for
# a third of a second.
_INLINE_FILTER_CHARS = 1024

# The channel of a file call a route answers in process, never reaching the
# machine.
IN_PROCESS_CHANNEL = "server"



class FilesystemRoute(Protocol):
    """Structural contract for a prefix-mounted route (StoreBackend,
    WorkflowsBackend, a part's ``file_routes``, …): the composite dispatches these
    seven members, and reads the optional one below where a route has it.

    Glob lists a route with ``aglob_paths("*", path)``, ``path`` being the
    deepest folder of the route every pattern names, else its root; it has
    to name at least every file the route holds under ``path``. Glob's
    pattern and Grep's ``glob`` and ``type`` are matched here, against each
    file's path, so ``agrep_rich`` is never handed a filter or a type.

    ``fixed_names`` (None when absent) names every file the route can hold,
    relative to its root, for a route that knows them without a read. A
    search at or above such a route skips it when its pattern can match none
    of them, and Grep reads only the ones it can match, each by
    ``agrep_rich`` at that file's path, which has to search that file alone.

    ``refuses_writes`` (False when absent) marks a route no write reaches,
    which a path may enter through ``..``.

    ``searched_only_inside`` (False when absent) marks a route Grep searches
    only when its path is at or inside the route's root, never from above:
    where the file mount serves such files they sit behind a link, which rg
    follows only when it is the path it was given. ``link_dir`` (the root
    when absent) names that link where it sits above the root, as a thread's
    own folder sits inside the transcripts link: a Grep of the link searches
    the route too, as rg given the link walks into the folder.

    ``reached_only_inside`` (False when absent) marks a route no search from
    above reaches, Glob's or Grep's: only one whose path is at or inside its
    root lists it, so its files never show beside the folder's own.

    ``takes_walk`` (False when absent) marks a route whose ``agrep_rich``
    takes ``searches``, the walk's verdict on a file of its own by path, and
    honors ``head_limit``, counting only entries the walk keeps: a route that
    fetches each file it searches then fetches no file the walk skips and
    stops once the page has enough. Any route's answer may carry ``notes``
    (a ``GrepAnswer``), which the composite passes on, and a route whose
    search refuses the pattern raises ``UnsupportedPattern``, which the
    composite answers with a note naming what it did not search. A route
    that cannot answer a Glob or Grep at all raises ``RouteUnavailable``,
    whose text becomes the note, and the rest of the search stands.

    ``adownload_file_bytes_capped`` (the sandbox's, when absent) hands out a
    file's raw bytes for a Read that attaches them, with the sandbox
    download's signature and cap; a route that holds bytes the sandbox does
    not have it, and so does one the disk must not answer for (a refusing or
    closed route), or the disk's file at its path is attached."""

    @property
    def root_prefix(self) -> str: ...

    async def aread_text(self, file_path: str) -> str | None: ...

    async def aread_range(
        self, file_path: str, offset: int = 0, limit: int = 2000
    ) -> str | None: ...

    async def awrite_text(
        self, file_path: str, content: str
    ) -> bool | WriteTextResult: ...

    async def aedit_text(
        self,
        file_path: str,
        old_string: str,
        new_string: str,
        *,
        replace_all: bool = False,
    ) -> EditTextResult: ...

    async def aglob_paths(self, pattern: str, path: str = ".") -> list[str]: ...

    async def agrep_rich(self, pattern: str, path: str = ".", **kwargs: Any) -> Any: ...


def _grep_entry_path(entry: Any, output_mode: str) -> str | None:
    """The file a grep entry came from, in any output mode; None for a line
    that names none, such as the ``--`` between groups."""
    if output_mode == "count":
        return str(entry[0])
    if output_mode == "content":
        return entry.path if isinstance(entry, GrepLine) else None
    return str(entry)


def _spelled_below(route: FilesystemRoute, rel: str, path: str) -> str:
    """A route's file spelled from the base, its root being ``rel`` there."""
    return posixpath.join(rel, path[len(route.root_prefix) :])


def _finds_from(walk: RgWalk, base: str, path: str) -> bool:
    """Whether a walk of ``base``, the path a Grep was given inside a route,
    searches the route's file ``path``."""
    inside = path.startswith(base + "/")
    return walk.finds(base, path[len(base) + 1 :] if inside else "")


def _finds_below(
    walk: RgWalk, start: str, route: FilesystemRoute, rel: str, path: str
) -> bool:
    """Whether a walk from ``start``, where the route's root is ``rel``,
    searches the route's file ``path``."""
    return walk.finds(start, _spelled_below(route, rel, path))


def _within(path: str, directory: str | None) -> bool:
    """Whether ``path`` is ``directory`` or below it; never for no directory."""
    if not directory:
        return False
    directory = directory.rstrip("/")
    return path == directory or path.startswith(directory + "/")


def _page(entries: list[Any], offset: int, head_limit: int | None) -> list[Any]:
    """The slice of ``entries`` a Grep's ``offset`` and ``head_limit`` ask for."""
    start = max(0, offset)
    if head_limit is not None:
        return entries[start : start + head_limit]
    return entries[start:]


def _walked(
    route: FilesystemRoute, searches: Callable[[str], bool], head_limit: int | None
) -> dict[str, Any]:
    """What a route that ``takes_walk`` is told of the walk: which of its
    files it searches, and how many entries the page needs at most."""
    if getattr(route, "takes_walk", False):
        return {"searches": searches, "head_limit": head_limit}
    return {"head_limit": None}


def _answer(entries: list[Any], answers: Sequence[Any]) -> list[Any]:
    """``entries`` with the notes the ``answers`` carry, if any, each once (a
    route read at each of its files may say the same of all of them), cut
    where any of them was."""
    notes = list(
        dict.fromkeys(note for answer in answers for note in getattr(answer, "notes", ()))
    )
    cut = any(getattr(answer, "cut", False) for answer in answers)
    return GrepAnswer(entries, notes, cut=cut) if notes or cut else entries


async def _matched(match: Callable[[], _T], glob: str | None) -> _T:
    """``match()``, off the event loop for a long filter."""
    if glob is not None and len(glob) > _INLINE_FILTER_CHARS:
        return await asyncio.to_thread(match)
    return match()


class CompositeFilesystemBackend:
    """Rich-method filesystem backend that routes by path prefix."""

    def __init__(
        self,
        *,
        sandbox: SandboxBackend,
        routes: Sequence[FilesystemRoute],
        refuse: Callable[[str], str | None] | None = None,
    ) -> None:
        """``refuse`` says why a normalized path may not be written, on a route
        or the disk alike; None where it may."""
        self._sandbox = sandbox
        self._refuse = refuse
        # Longest prefix wins.
        self._routes: list[FilesystemRoute] = sorted(
            routes, key=lambda b: len(b.root_prefix), reverse=True
        )

    def _escapes_a_mount(self, path: str) -> bool:
        """True if a `..` in `path` steps out of — or into — a mounted route.

        Asked of every route rather than a fixed tier list, so a new mount is
        covered the moment it is registered. Both directions have to be
        checked: the head before each `..` catches a path leaving a mount,
        which the collapse the sandbox normalizer now does would otherwise
        hide, and the collapsed target catches one walking back in, which
        would route to the sandbox FS and shadow the store's copy for good.
        A route that refuses every write has no copy to shadow, so a path may
        walk into it: the prompts name the thread index as ``../.agents/``.
        """
        segments = path.split("/")
        if ".." not in segments:
            return False
        for index, segment in enumerate(segments):
            if segment != "..":
                continue
            head = "/".join(segments[:index])
            if head and self._route_for(self._sandbox.normalize_path(head)):
                return True
        collapsed = posixpath.normpath(self._sandbox.normalize_path(path))
        target = self._route_for(collapsed)
        return target is not None and not getattr(target, "refuses_writes", False)

    def normalize_path(self, path: str) -> str:
        # `..` on a mounted path could normalize into the sandbox FS and
        # silently bypass the store. Reject at the perimeter.
        if self._escapes_a_mount(path):
            raise ValueError("Path traversal (..) is not allowed on mounted paths")
        return self._sandbox.normalize_path(path)

    def virtualize_path(self, path: str) -> str:
        return self._sandbox.virtualize_path(path)

    def validate_path(self, path: str) -> bool:
        return self._sandbox.validate_path(path)

    @property
    def filesystem_config(self) -> Any:
        return self._sandbox.filesystem_config

    @property
    def sandbox(self) -> SandboxBackend:
        return self._sandbox

    @property
    def routes(self) -> list[FilesystemRoute]:
        return list(self._routes)

    def __getattr__(self, name: str) -> Any:
        # Only fires when normal attribute lookup fails, so never shadows
        # methods defined on the composite. Delegates non-filesystem ops
        # (aexecute, skills_manifest, etc.) to the sandbox.
        sandbox = self.__dict__.get("_sandbox")
        if sandbox is None:
            raise AttributeError(name)
        return getattr(sandbox, name)

    def with_routes(self, routes: Sequence[FilesystemRoute]) -> CompositeFilesystemBackend:
        """This backend with ``routes`` mounted beside its own."""
        return CompositeFilesystemBackend(
            sandbox=self._sandbox, routes=[*self._routes, *routes], refuse=self._refuse
        )

    def refusing(self, refuse: Callable[[str], str | None]) -> CompositeFilesystemBackend:
        """This backend held to ``refuse`` in place of its own rule. The routes
        are shared, so what one view writes the other reads."""
        return CompositeFilesystemBackend(
            sandbox=self._sandbox, routes=self._routes, refuse=refuse
        )

    def write_refusal(self, path: str) -> str | None:
        """Why ``path`` may not be written, None where it may."""
        return self._refuse(self.normalize_path(path)) if self._refuse is not None else None

    def route_for(self, path: str) -> FilesystemRoute | None:
        """The mounted route that owns ``path``, or None where the sandbox does."""
        return self._route_for(self.normalize_path(path))

    def channel_for(self, path: str) -> str:
        """The channel a file call on ``path`` takes: ``server`` where a route
        owns it and answers in process, else the sandbox's."""
        if self.route_for(path) is not None:
            return IN_PROCESS_CHANNEL
        return self._sandbox.channel_for(path)

    def _route_for(self, normalized_path: str) -> FilesystemRoute | None:
        for route in self._routes:
            prefix = route.root_prefix
            if normalized_path.startswith(prefix):
                return route
            if normalized_path.rstrip("/") == prefix.rstrip("/"):
                return route
        return None

    def _spelling(self, path: str) -> str | None:
        """``path`` relative to the turn's folder, as the agent may spell it;
        None where it has no such spelling, such as the computer root or
        another workspace's folder."""
        virtual = self._sandbox.virtualize_path(path)
        return virtual.strip("/") if virtual != path else None

    def _routes_below(self, base: str) -> list[tuple[FilesystemRoute, str]]:
        """Every route a search from ``base`` reaches, each with its root
        spelled relative to ``base``.

        A route is below ``base`` where its root is, and also where the
        agent's spelling of its root is. The user tier is rooted at the
        computer root, but from the turn's folder it is spelled
        ``.agents/user/...``, which is where a read of that name lands, so a
        search from the folder reaches it at that spelling. Nothing else at
        the root is reached that way, nor anything in another folder. A route
        marked ``reached_only_inside`` is below nothing: only a search of its
        own folder reaches it, as Glob's does.
        """
        base = base.rstrip("/")
        base_spelling = self._spelling(base) if base else None
        reached: list[tuple[FilesystemRoute, str]] = []
        for route in self._routes:
            if getattr(route, "reached_only_inside", False):
                continue
            root = route.root_prefix.rstrip("/")
            if not base or root.startswith(base + "/"):
                reached.append((route, root[len(base) :].lstrip("/")))
                continue
            spelled = self._spelling(root) if base_spelling is not None else None
            if spelled is None:
                continue
            if not base_spelling:
                reached.append((route, spelled))
            elif spelled.startswith(base_spelling + "/"):
                reached.append((route, spelled[len(base_spelling) + 1 :]))
        return reached

    def read_cap(self, path: str) -> int | None:
        """The most characters one Read shows of ``path``, where its route
        sets fewer than Read's own cap (``read_chars``)."""
        try:
            route = self._route_for(self.normalize_path(path))
        except ValueError:
            return None
        return getattr(route, "read_chars", None) if route is not None else None

    def _closed_to_search(self, path: str | None) -> bool:
        """Whether ``path``, at its route's root, is in a route a search from
        above never reaches (``reached_only_inside``). What the disk holds
        there is no file of that route, so a search above it drops it rather
        than show it as one."""
        if path is None:
            return False
        route = self._route_for(path)
        return route is not None and getattr(route, "reached_only_inside", False)

    def _found_at(self, path: str) -> str:
        """Where the agent finds ``path``: at its spelling in the turn's
        folder, where the file mount links the user tier in, or, where it has
        no spelling there, at ``path`` itself."""
        spelled = self._spelling(path.rstrip("/"))
        if spelled is None:
            return path.rstrip("/")
        return posixpath.join(self._sandbox.workspace_dir, spelled).rstrip("/")

    def _grep_starts(
        self, base: str, below: list[tuple[FilesystemRoute, str]]
    ) -> list[tuple[FilesystemRoute, str, str]]:
        """``below`` with where rg starts the walk to each route, and the
        route's root spelled from there: ``base``, except for a Grep from the
        turn's folder. A route searched only from inside is left out.

        That one also searches the folder's own routes, the ones it spells
        outside the computer tier, as though ``path`` named them beside the
        folder, so it searches this workspace's ``.agents/memory/`` by
        default. Such a route's walk starts at its root, spelled ``""``, and
        only a dot-name below that is skipped. The user tier is the
        computer's, not the folder's, so its walk starts at the folder."""
        start = base.rstrip("/")
        below = [
            (route, rel)
            for route, rel in below
            if not getattr(route, "searched_only_inside", False)
            or _within(start, getattr(route, "link_dir", None))
        ]
        if self._spelling(start) != "":
            return [(route, rel, start) for route, rel in below]
        return [
            (route, rel, start)
            if computer_tier_relative_path(rel) is not None
            else (route, "", self._found_at(route.root_prefix))
            for route, rel in below
        ]

    def _spellings(self, route: FilesystemRoute) -> tuple[str, ...]:
        """Where a route's root is on disk: at the root and, for a route at
        the computer root, at its spelling in the turn's folder, where the
        file mount is linked in too. Its files are files at either."""
        root = route.root_prefix.rstrip("/")
        found = self._found_at(root)
        return (root,) if found == root else (root, found)

    def _aliases(self) -> list[tuple[str, str]]:
        """Each spelling of each route's root, longest route first, with the
        root it stands for: the pairs ``_canonical`` reads, worked out once
        for a whole answer, since each spelling asks the sandbox."""
        return [
            (spelled, route.root_prefix.rstrip("/"))
            for route in self._routes
            for spelled in self._spellings(route)
        ]

    @staticmethod
    def _canonical(path: str, aliases: list[tuple[str, str]]) -> str:
        """``path`` at its route's root where it is a route's file under
        either spelling, as both name the one file; any other path as is."""
        plain = lexical_path(path)
        for spelled, root in aliases:
            if plain == spelled or plain.startswith(spelled + "/"):
                return root + plain[len(spelled) :]
        return path

    def _glob_roots(self, route: FilesystemRoute, wanted: DiskGlob) -> tuple[str, ...]:
        """The spellings of ``route``'s root a Glob walks into: every one,
        but for a route under a linked computer folder only those where the
        walk enters the folder's link."""
        roots = self._spellings(route)
        rel = self._spelling(route.root_prefix.rstrip("/"))
        if rel is None:
            return roots
        # The sandbox glob goes through a linked folder only by the pattern's
        # literal prefix, so Glob finds its files only that way.
        for linked in FOLDER_LINKED_AGENT_SUBDIRS:
            if rel == linked or rel.startswith(linked + "/"):
                below = len(rel) - len(linked)
                return tuple(
                    root for root in roots if wanted.enters(root[: len(root) - below])
                )
        return roots

    def _glob_lists(self, route: FilesystemRoute, wanted: DiskGlob) -> bool:
        """Whether Glob could find one of ``route``'s files, without a read
        for a route whose ``fixed_names`` say none can match."""
        roots = self._glob_roots(route, wanted)
        if not any(wanted.reaches(root) for root in roots):
            return False
        names = getattr(route, "fixed_names", None)
        if names is None:
            return True
        return any(wanted.finds(f"{root}/{name}") for root in roots for name in names)

    def _glob_found(
        self,
        routes: list[FilesystemRoute],
        listings: list[list[str]],
        wanted: Sequence[DiskGlob],
    ) -> list[str]:
        """The listed files one of the patterns finds, each at the spellings
        of their route its own walk goes into."""
        found: list[str] = []
        for route, listing in zip(routes, listings):
            walked = [(glob, self._glob_roots(route, glob)) for glob in wanted]
            for path in listing:
                if path.startswith(route.root_prefix):
                    rel = path[len(route.root_prefix) :]
                    if any(
                        glob.finds(f"{root}/{rel}")
                        for glob, roots in walked
                        for root in roots
                    ):
                        found.append(path)
        return found

    @staticmethod
    def _grep_reads(
        route: FilesystemRoute, rel: str, start: str, walk: RgWalk
    ) -> list[str]:
        """Where a walk from ``start`` reads a route whose root it spells
        ``rel``: at its root, or, for a route with ``fixed_names``, at each
        file it searches, so that no other is fetched. Nowhere when it can
        search none of them."""
        if not walk.reaches(start, rel):
            return []
        names = getattr(route, "fixed_names", None)
        if names is None:
            return [route.root_prefix]
        return [
            posixpath.join(route.root_prefix, name)
            for name in sorted(names)
            if walk.finds(start, posixpath.join(rel, name))
        ]

    def _respelled(self, entries: list[Any], output_mode: str) -> list[Any]:
        """The sandbox's grep entries with each route file's path at its
        route's root, however rg reached it."""
        aliases = self._aliases()
        if output_mode == "count":
            return [
                (self._canonical(str(path), aliases), count) for path, count in entries
            ]
        if output_mode != "content":
            return [self._canonical(str(path), aliases) for path in entries]
        canonical: dict[str, str] = {}
        respelled = []
        for line in entries:
            if isinstance(line, GrepLine):
                if line.path not in canonical:
                    canonical[line.path] = self._canonical(line.path, aliases)
                line = line.at(canonical[line.path])
            respelled.append(line)
        return respelled

    async def aread_text(self, file_path: str) -> str | None:
        normalized = self.normalize_path(file_path)
        route = self._route_for(normalized)
        if route is not None:
            return await route.aread_text(normalized)
        return await self._sandbox.aread_text(normalized)

    async def aread_range(
        self, file_path: str, offset: int = 0, limit: int = 2000
    ) -> str | None:
        normalized = self.normalize_path(file_path)
        route = self._route_for(normalized)
        if route is not None:
            return await route.aread_range(normalized, offset, limit)
        return await self._sandbox.aread_range(normalized, offset, limit)

    async def awrite_text(
        self, file_path: str, content: str
    ) -> bool | WriteTextResult:
        if refused := self.write_refusal(file_path):
            raise RouteRefused(refused)
        normalized = self.normalize_path(file_path)
        route = self._route_for(normalized)
        if route is not None:
            return await route.awrite_text(normalized, content)
        return await self._sandbox.awrite_text(normalized, content)

    async def adownload_file_bytes_capped(
        self, filepath: str, cap: Callable[[bytes], int]
    ) -> bytes | None:
        normalized = self.normalize_path(filepath)
        route = self._route_for(normalized)
        download = getattr(route, "adownload_file_bytes_capped", None)
        if download is not None:
            return await download(normalized, cap)
        return await self._sandbox.adownload_file_bytes_capped(normalized, cap)

    async def aedit_text(
        self,
        file_path: str,
        old_string: str,
        new_string: str,
        *,
        replace_all: bool = False,
    ) -> EditTextResult:
        if refused := self.write_refusal(file_path):
            return {"success": False, "error": refused}
        normalized = self.normalize_path(file_path)
        route = self._route_for(normalized)
        if route is not None:
            return await route.aedit_text(
                normalized, old_string, new_string, replace_all=replace_all
            )
        return await self._sandbox.aedit_text(
            normalized, old_string, new_string, replace_all=replace_all
        )

    async def aglob_paths(self, pattern: str, path: str = ".") -> list[str]:
        normalized = self.normalize_path(path)
        route = self._route_for(normalized)
        # Each route lists its files and they are matched here, since a route
        # knows neither the base nor the names the agent gives its root. Its files
        # are files at both of their spellings, matched as the sandbox glob
        # matches the disk: each pattern the braces expand to on its own.
        wanted = [DiskGlob(each, normalized) for each in expand_braces(pattern)]
        if route is not None and not any(w.absolute or w.climbs for w in wanted):
            # Below a path inside a route are the route's files alone, so
            # the sandbox is not asked.
            reached = (
                [route] if any(self._glob_lists(route, w) for w in wanted) else []
            )
            aliases = self._aliases()
            answers = await asyncio.gather(
                *(self._route_listing(r, wanted, aliases) for r in reached)
            )
            return _answer(self._glob_found(reached, answers, wanted), answers)

        # Above or beside the routes, or with an absolute pattern, which
        # names files wherever they are whatever the path, the sandbox's own
        # hits come first, newest first, each route file at its route's
        # root, and a route adds the files they lack. With a `..`, which the
        # disk alone resolves, they are all there is.
        # A route searched only from inside still answers a search of its
        # own folder, whatever the pattern.
        reached = [
            r
            for r in self._routes
            if (r is route or not getattr(r, "reached_only_inside", False))
            and any(self._glob_lists(r, w) for w in wanted)
        ]
        aliases = self._aliases()
        sandbox_paths, *answers = await asyncio.gather(
            self._sandbox.aglob_paths(pattern, normalized),
            *(self._route_listing(r, wanted, aliases) for r in reached),
        )
        found = [
            canonical
            for canonical in (self._canonical(p, aliases) for p in sandbox_paths)
            if not self._closed_to_search(canonical)
        ]
        found.extend(self._glob_found(reached, answers, wanted))
        return _answer(list(dict.fromkeys(found)), [sandbox_paths, *answers])

    async def _route_listing(
        self,
        route: FilesystemRoute,
        wanted: Sequence[DiskGlob],
        aliases: list[tuple[str, str]],
    ) -> GrepAnswer:
        """What Glob lists of ``route``, asked below the deepest folder every
        pattern names inside it, so a Glob of one folder of a large route
        never lists the rest; with a note where the route could not answer."""
        start = route.root_prefix
        root = start.rstrip("/")
        dirs = [w.literal_dir for w in wanted]
        if all(dirs):
            under = [self._canonical(d, aliases) for d in dirs if d]
            if all(d == root or d.startswith(root + "/") for d in under):
                start = posixpath.commonpath(under)
        try:
            return GrepAnswer(await route.aglob_paths("*", start))
        except RouteUnavailable as gone:
            return GrepAnswer((), [str(gone)])

    async def _route_grep(
        self, route: FilesystemRoute, searched: str, pattern: str, **kwargs: Any
    ) -> Any:
        """``route``'s answer to a Grep of ``searched``. One that refuses the
        pattern searched nothing, which no matches would hide, so it says so."""
        try:
            return await route.agrep_rich(pattern, **kwargs)
        except UnsupportedPattern as refused:
            return GrepAnswer((), [refused.note(lexical_path(searched))])
        except RouteUnavailable as gone:
            return GrepAnswer((), [str(gone)])

    async def agrep_rich(
        self,
        pattern: str,
        path: str = ".",
        output_mode: str = "files_with_matches",
        glob: str | None = None,
        type: str | None = None,  # noqa: A002
        *,
        case_insensitive: bool = False,
        show_line_numbers: bool = True,
        lines_after: int | None = None,
        lines_before: int | None = None,
        lines_context: int | None = None,
        multiline: bool = False,
        head_limit: int | None = None,
        offset: int = 0,
    ) -> Any:
        normalized = self.normalize_path(path)
        route = self._route_for(normalized)
        # Grep walks as rg walks the disk: the path it is given is searched
        # whatever its name, and below it each entry meets the filter, then
        # the type, then the dot-name rule. rg matches the filter against
        # each path from the directory it runs in, and the walk here starts
        # from the same one, so a filter matches a route's file as rg would
        # match it on disk. A route's files are held to the same rules as the
        # sandbox's, so no route sees the filter or type.
        cwd = grep_working_dir(
            normalized,
            folder=self._sandbox.workspace_dir,
            root=self._sandbox.computer_root,
        )
        try:
            walk: RgWalk | None = RgWalk(glob, type, cwd)
        except RgRefused:
            walk = None
        sandbox_kwargs: dict[str, Any] = dict(
            output_mode=output_mode,
            glob=glob,
            type=type,
            case_insensitive=case_insensitive,
            show_line_numbers=show_line_numbers,
            lines_after=lines_after,
            lines_before=lines_before,
            lines_context=lines_context,
            multiline=multiline,
        )
        if route is not None:
            if walk is None:
                # The walk refuses the filter or the type (rg refuses it before
                # it searches anything, or the walk cannot follow it); rg's
                # answer is the one a search outside a route gets. In a route
                # no search reaches, what the disk holds is none of its files,
                # so none of it is shown, as a search from above drops it.
                found = await self._sandbox.agrep_rich(
                    pattern,
                    path=normalized,
                    head_limit=head_limit,
                    offset=offset,
                    **sandbox_kwargs,
                )
                if not isinstance(found, list) or not getattr(route, "reached_only_inside", False):
                    return found
                return _answer(
                    [
                        entry
                        for entry in self._respelled(found, output_mode)
                        if not self._closed_to_search(_grep_entry_path(entry, output_mode))
                    ],
                    [found],
                )
            base = normalized.rstrip("/")
            # The route's own folder is read as a search from above reads it,
            # at each file the walk can search; a path below it, as given.
            if base == route.root_prefix.rstrip("/"):
                wheres = await _matched(
                    functools.partial(self._grep_reads, route, "", base, walk), glob
                )
            else:
                wheres = [normalized]
            searches = functools.partial(_finds_from, walk, base)
            # Nothing else comes before the route's entries here, so the page
            # needs no more of them than its own end.
            wanted = None if head_limit is None else max(0, offset) + head_limit
            results = await asyncio.gather(
                *(
                    self._route_grep(
                        route,
                        base,
                        pattern,
                        path=where,
                        output_mode=output_mode,
                        case_insensitive=case_insensitive,
                        show_line_numbers=show_line_numbers,
                        lines_after=lines_after,
                        lines_before=lines_before,
                        lines_context=lines_context,
                        multiline=multiline,
                        offset=0,
                        **_walked(route, searches, wanted),
                    )
                    for where in wheres
                )
            )
            for found in results:
                if not isinstance(found, list):
                    return found

            def kept() -> list[Any]:
                # Every line of a file meets the walk as the file does, so
                # each file is asked about once.
                verdicts: dict[str | None, bool] = {None: True}
                kept: list[Any] = []
                for found in results:
                    for entry in found:
                        hit = _grep_entry_path(entry, output_mode)
                        if hit not in verdicts:
                            verdicts[hit] = searches(hit)
                        if verdicts[hit]:
                            kept.append(entry)
                return kept

            found = await _matched(kept, glob)
            return _answer(_page(found, offset, head_limit), results)

        # Gather all hits first, then apply one global offset/head_limit slice:
        # per-backend pagination would produce the wrong slice at the root.
        def reads(
            starts: list[tuple[FilesystemRoute, str, str]], walk: RgWalk
        ) -> list[tuple[FilesystemRoute, str, str, str]]:
            return [
                (route, rel, start, where)
                for route, rel, start in starts
                for where in self._grep_reads(route, rel, start, walk)
            ]

        searched: list[tuple[FilesystemRoute, str, str, str]] = []
        told: list[dict[str, Any]] = []
        below = self._routes_below(normalized)
        if walk is not None:
            starts = self._grep_starts(normalized, below)
            searched = await _matched(functools.partial(reads, starts, walk), glob)
            # No limit: which of a route's entries survive rg's own is only
            # known once both have answered.
            told = [
                _walked(
                    route, functools.partial(_finds_below, walk, start, route, rel), None
                )
                for route, rel, start, _ in searched
            ]
        # Where no route adds entries or has its own dropped, rg's are the page,
        # so it needs no more of them than the page's end.
        inside = f"{normalized.rstrip('/')}/"
        others = bool(below) or any(
            getattr(route, "reached_only_inside", False) and route.root_prefix.startswith(inside)
            for route in self._routes
        )
        wanted = None if others or (head_limit or 0) <= 0 else max(0, offset) + head_limit
        sandbox_result, *route_results = await asyncio.gather(
            self._sandbox.agrep_rich(
                pattern, path=normalized, head_limit=wanted, offset=0, **sandbox_kwargs
            ),
            *(
                self._route_grep(
                    route,
                    route.root_prefix.rstrip("/"),
                    pattern,
                    path=where,
                    output_mode=output_mode,
                    case_insensitive=case_insensitive,
                    show_line_numbers=show_line_numbers,
                    offset=0,
                    **walked,
                )
                for (route, _, _, where), walked in zip(searched, told)
            ),
        )

        if not isinstance(sandbox_result, list):
            return sandbox_result

        # rg's own hits stand, a route's file among them however it reached
        # one, and a route adds only the files rg did not list: rg's copy of
        # a file carries what a route's cannot, such as context lines and
        # multiline matches, and stands when a route fails to answer.
        combined = [
            entry
            for entry in self._respelled(sandbox_result, output_mode)
            if not self._closed_to_search(_grep_entry_path(entry, output_mode))
        ]
        rg_files = {_grep_entry_path(entry, output_mode) for entry in combined}

        def added(walk: RgWalk) -> list[Any]:
            verdicts: dict[str, bool] = {}
            added: list[Any] = []
            for (route, rel, start, _), route_result in zip(searched, route_results):
                if not isinstance(route_result, list):
                    continue
                for entry in route_result:
                    hit = _grep_entry_path(entry, output_mode)
                    if hit is None:
                        continue
                    if hit not in verdicts:
                        verdicts[hit] = hit not in rg_files and _finds_below(
                            walk, start, route, rel, hit
                        )
                    if verdicts[hit]:
                        added.append(entry)
            return added

        # A route's files follow what rg kept, so only rg's own entries fill a
        # page that the cut lost nothing from.
        kept = len(combined)
        if walk is not None and searched:
            combined.extend(await _matched(functools.partial(added, walk), glob))
        page = _page(combined, offset, head_limit)
        filled = head_limit is not None and kept >= offset + head_limit
        rg_answer = [] if filled else [sandbox_result]
        return _answer(page, [*rg_answer, *route_results])
