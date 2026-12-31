"""Unit tests for ``CompositeFilesystemBackend``.

Verifies prefix routing: `.agents/user/memory/**` hits the user-tier
``StoreBackend``, `.agents/workspace/memory/**` hits the workspace-tier
``StoreBackend``, and everything else falls through to the sandbox. Uses
``InMemoryStore`` for the store-backed routes and a ``MagicMock`` for the
sandbox.
"""

from __future__ import annotations

import posixpath
from unittest.mock import AsyncMock, MagicMock

import pytest
from langgraph.store.memory import InMemoryStore

from harness.agent.backends.composite import CompositeFilesystemBackend
from harness.agent.backends.langgraph_store import StoreBackend
from harness.agent.backends.results import GrepAnswer

USER_PREFIX = "/home/workspace/.agents/user/memory/"
WORKSPACE_PREFIX = "/home/workspace/.agents/workspace/memory/"
WORKING_DIR = "/home/workspace"


def _make_sandbox():
    """Minimal sandbox stand-in with the rich-method surface used here."""
    sb = MagicMock()
    sb.root_dir = WORKING_DIR

    def _normalize(p: str) -> str:
        if p.startswith("/"):
            return p
        return f"{WORKING_DIR}/{p}"

    sb.normalize_path.side_effect = _normalize
    sb.virtualize_path.side_effect = lambda p: (
        p[len(WORKING_DIR):] if p.startswith(WORKING_DIR) else p
    )
    sb.validate_path.return_value = True
    sb.filesystem_config.enable_path_validation = True
    sb.sandbox_id = "sbx-1"
    sb.id = "sbx-1"
    sb.skills_manifest = None

    # Async stubs for the rich-method surface
    sb.aread_text = AsyncMock(return_value="sandbox content")
    sb.aread_range = AsyncMock(return_value="sandbox range")
    sb.awrite_text = AsyncMock(return_value=True)
    sb.aedit_text = AsyncMock(return_value={"success": True, "occurrences": 1})
    sb.aglob_paths = AsyncMock(return_value=[f"{WORKING_DIR}/work/sandbox_match.md"])
    sb.agrep_rich = AsyncMock(return_value=[f"{WORKING_DIR}/work/sandbox_hit.md"])
    return sb


@pytest.fixture
def sandbox():
    return _make_sandbox()


@pytest.fixture
def store():
    return InMemoryStore()


@pytest.fixture
def composite(sandbox, store):
    user_backend = StoreBackend(
        store=store,
        namespace_factory=lambda: ("user_abc", "memory"),
        root_prefix=USER_PREFIX,
        sandbox_backend=sandbox,
    )
    workspace_backend = StoreBackend(
        store=store,
        namespace_factory=lambda: ("user_abc", "workspaces", "ws_42", "memory"),
        root_prefix=WORKSPACE_PREFIX,
        sandbox_backend=sandbox,
    )
    return CompositeFilesystemBackend(
        sandbox=sandbox, routes=[user_backend, workspace_backend]
    )


class TestRouting:
    @pytest.mark.asyncio
    async def test_user_memory_path_routes_to_store(self, composite, sandbox, store):
        await composite.awrite_text(USER_PREFIX + "memory.md", "user-memory")
        # Store has the item
        item = await store.aget(("user_abc", "memory"), "memory.md")
        assert item is not None
        assert item.value["content"] == "user-memory"
        # Sandbox write was never called
        sandbox.awrite_text.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_workspace_memory_path_routes_to_store(self, composite, store, sandbox):
        await composite.awrite_text(WORKSPACE_PREFIX + "memory.md", "workspace-memory")
        item = await store.aget(
            ("user_abc", "workspaces", "ws_42", "memory"), "memory.md"
        )
        assert item is not None
        assert item.value["content"] == "workspace-memory"
        sandbox.awrite_text.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_sandbox_path_bypasses_store(self, composite, sandbox, store):
        await composite.awrite_text(f"{WORKING_DIR}/work/scratch.md", "just sandbox")
        sandbox.awrite_text.assert_awaited_once_with(
            f"{WORKING_DIR}/work/scratch.md", "just sandbox"
        )
        # Store untouched — list all namespaces, should be empty
        namespaces = await store.alist_namespaces()
        assert namespaces == []

    @pytest.mark.asyncio
    async def test_read_routes_correctly(self, composite, sandbox):
        # Memory path — pre-seed via write, then read
        await composite.awrite_text(USER_PREFIX + "note.md", "from memory")
        content = await composite.aread_text(USER_PREFIX + "note.md")
        assert content == "from memory"

        # Sandbox path — handler returns mock value
        content = await composite.aread_text(f"{WORKING_DIR}/work/other.md")
        assert content == "sandbox content"
        sandbox.aread_text.assert_awaited_once_with(f"{WORKING_DIR}/work/other.md")

    @pytest.mark.asyncio
    async def test_edit_routes_correctly(self, composite, sandbox):
        await composite.awrite_text(USER_PREFIX + "note.md", "hello world")
        result = await composite.aedit_text(
            USER_PREFIX + "note.md", "world", "WORLD"
        )
        assert result["success"] is True
        assert await composite.aread_text(USER_PREFIX + "note.md") == "hello WORLD"
        # Sandbox edit was never called
        sandbox.aedit_text.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_longest_prefix_wins(self, sandbox, store):
        """Overlapping routes: the longer prefix must be selected."""
        # Fabricate an overlapping outer backend to verify ordering
        outer = StoreBackend(
            store=store,
            namespace_factory=lambda: ("outer",),
            root_prefix="/home/workspace/.agents/",
            sandbox_backend=sandbox,
        )
        inner = StoreBackend(
            store=store,
            namespace_factory=lambda: ("inner",),
            root_prefix=USER_PREFIX,
            sandbox_backend=sandbox,
        )
        composite = CompositeFilesystemBackend(
            sandbox=sandbox, routes=[outer, inner]
        )

        await composite.awrite_text(USER_PREFIX + "file.md", "inner")
        inner_item = await store.aget(("inner",), "file.md")
        assert inner_item is not None
        outer_item = await store.aget(("outer",), "user/memory/file.md")
        assert outer_item is None


class TestPathHelpers:
    def test_normalize_path_delegates_to_sandbox(self, composite, sandbox):
        assert composite.normalize_path("foo.md") == f"{WORKING_DIR}/foo.md"
        sandbox.normalize_path.assert_called_with("foo.md")

    def test_virtualize_path_delegates_to_sandbox(self, composite):
        assert composite.virtualize_path(f"{WORKING_DIR}/foo.md") == "/foo.md"

    def test_filesystem_config_delegates_to_sandbox(self, composite):
        assert composite.filesystem_config.enable_path_validation is True

    def test_validate_path_delegates_to_sandbox(self, composite):
        assert composite.validate_path("/anywhere") is True


class TestPathTraversal:
    def test_memory_path_with_dot_dot_is_rejected(self, composite):
        """Traversal-looking writes aimed at memory must NOT silently reroute
        to the sandbox FS after normalization resolves the `..`. The composite
        refuses them at the perimeter instead."""
        with pytest.raises(ValueError, match="traversal"):
            composite.normalize_path(".agents/user/memory/../escape.md")

    def test_non_memory_dot_dot_paths_still_normalize(self, composite, sandbox):
        """Traversal only triggers rejection when aimed at a memory tier;
        regular sandbox-bound paths retain normal sandbox behavior."""
        # Does not raise — sandbox normalizer is still consulted (returns whatever).
        composite.normalize_path("work/../other.md")


class TestRelativePathRouting:
    @pytest.mark.asyncio
    async def test_relative_memory_path_routes_to_store(self, composite, store, sandbox):
        """Callers that pass a relative path must still hit the memory backend.
        Composite normalizes before routing — the sandbox write stays untouched.
        """
        await composite.awrite_text(".agents/user/memory/rel.md", "rel-body")
        item = await store.aget(("user_abc", "memory"), "rel.md")
        assert item is not None
        assert item.value["content"] == "rel-body"
        sandbox.awrite_text.assert_not_awaited()


class TestDelegation:
    def test_getattr_falls_through_to_sandbox(self, composite, sandbox):
        """Attributes not defined on the composite delegate to the sandbox so
        callers swapping raw backend -> composite don't trip AttributeError."""
        sandbox.arbitrary_method = "sentinel"
        assert composite.arbitrary_method == "sentinel"


class TestSearchFanOut:
    @pytest.mark.asyncio
    async def test_glob_at_workspace_root_includes_memory(self, composite):
        # Seed user memory
        await composite.awrite_text(USER_PREFIX + "a.md", "A")
        await composite.awrite_text(WORKSPACE_PREFIX + "b.md", "B")

        matches = await composite.aglob_paths("*.md", WORKING_DIR)
        # Sandbox-returned matches are included
        assert f"{WORKING_DIR}/work/sandbox_match.md" in matches
        # The workspace's memory is included too, but not the user tier's,
        # whose folder is the file mount's link, which a wildcard passes by
        assert USER_PREFIX + "a.md" not in matches
        assert WORKSPACE_PREFIX + "b.md" in matches

    @pytest.mark.asyncio
    async def test_glob_inside_memory_tier_skips_sandbox(self, composite, sandbox):
        await composite.awrite_text(USER_PREFIX + "a.md", "A")
        matches = await composite.aglob_paths("*.md", USER_PREFIX)
        assert matches == [USER_PREFIX + "a.md"]
        sandbox.aglob_paths.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_glob_the_sandbox_cut_keeps_its_note_beside_the_routes(
        self, composite, sandbox
    ):
        await composite.awrite_text(WORKSPACE_PREFIX + "b.md", "B")
        sandbox.aglob_paths.return_value = GrepAnswer(
            [f"{WORKING_DIR}/work/a.md"], ["[cut]"], cut=True
        )

        matches = await composite.aglob_paths("**/*.md", WORKING_DIR)

        assert f"{WORKING_DIR}/work/a.md" in matches
        assert WORKSPACE_PREFIX + "b.md" in matches
        assert matches.notes == ("[cut]",) and matches.cut

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("head_limit", "noted"), [(None, True), (5, True), (1, False)])
    async def test_a_grep_the_sandbox_cut_says_so_unless_the_page_is_full(
        self, composite, sandbox, head_limit, noted
    ):
        """At the root the sandbox is asked for everything and the page is
        cut here, so a page the cut left full lost nothing it shows."""
        sandbox.workspace_dir = sandbox.computer_root = WORKING_DIR
        sandbox.agrep_rich.return_value = GrepAnswer(
            [f"{WORKING_DIR}/work/a.md", f"{WORKING_DIR}/work/b.md"], ["[cut]"], cut=True
        )

        found = await composite.agrep_rich("x", WORKING_DIR, head_limit=head_limit)

        assert len(found) == (1 if head_limit == 1 else 2)
        assert getattr(found, "notes", ()) == (("[cut]",) if noted else ())
        assert getattr(found, "cut", False) is noted

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("path", "inside", "asked"),
        [("work", "other", 5), (WORKING_DIR, "other", None), ("work", "work", None)],
        ids=["nothing joins", "a route's files join", "a closed route's are dropped"],
    )
    async def test_the_sandbox_is_asked_for_a_page_where_its_entries_are_the_page(
        self, sandbox, store, path, inside, asked
    ):
        sandbox.workspace_dir = sandbox.computer_root = WORKING_DIR
        memory, closed = (
            StoreBackend(
                store=store,
                namespace_factory=lambda: ("user_abc", "memory"),
                root_prefix=root,
                sandbox_backend=sandbox,
            )
            for root in (USER_PREFIX, f"{WORKING_DIR}/{inside}/kept/")
        )
        closed.reached_only_inside = True
        files = [f"{WORKING_DIR}/work/{n}.md" for n in range(5)]
        sandbox.agrep_rich.return_value = files
        composite = CompositeFilesystemBackend(sandbox=sandbox, routes=[memory, closed])

        found = await composite.agrep_rich("x", path, head_limit=2, offset=3)

        assert list(found) == files[3:]
        assert sandbox.agrep_rich.await_args.kwargs["head_limit"] == asked


# A read-only store tier whose name shares memory's first letters, so a route
# matched by string prefix would take memory's paths.
READ_ONLY_PREFIX = "/home/workspace/.agents/user/mem/"
READ_ONLY_NAMESPACE = ("user_abc", "mem")
READ_ONLY_ERROR = "These files are kept by the user. Ask the user to change them."


@pytest.fixture
def three_route_composite(sandbox, store):
    """Composite with memory (writable) + a read-only tier + sandbox."""
    user_memory = StoreBackend(
        store=store,
        namespace_factory=lambda: ("user_abc", "memory"),
        root_prefix=USER_PREFIX,
        sandbox_backend=sandbox,
    )
    workspace_memory = StoreBackend(
        store=store,
        namespace_factory=lambda: ("user_abc", "workspaces", "ws_42", "memory"),
        root_prefix=WORKSPACE_PREFIX,
        sandbox_backend=sandbox,
    )
    read_only_tier = StoreBackend(
        store=store,
        namespace_factory=lambda: READ_ONLY_NAMESPACE,
        root_prefix=READ_ONLY_PREFIX,
        sandbox_backend=sandbox,
        read_only=True,
        read_only_error=READ_ONLY_ERROR,
    )
    return CompositeFilesystemBackend(
        sandbox=sandbox, routes=[user_memory, workspace_memory, read_only_tier]
    )


class TestThreeRouteBoundary:
    """Memory, a read-only tier, and sandbox coexist under `.agents/user/` — confirm no cross-wire."""

    @pytest.mark.asyncio
    async def test_write_to_memory_still_lands_in_store(
        self, three_route_composite, store, sandbox
    ):
        ok = await three_route_composite.awrite_text(USER_PREFIX + "foo.md", "memory body")
        assert ok is True
        item = await store.aget(("user_abc", "memory"), "foo.md")
        assert item is not None and item.value["content"] == "memory body"
        sandbox.awrite_text.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_write_to_the_read_only_tier_is_rejected(
        self, three_route_composite, store, sandbox
    ):
        from harness.agent.backends import ReadOnlyStoreError

        with pytest.raises(ReadOnlyStoreError) as excinfo:
            await three_route_composite.awrite_text(
                READ_ONLY_PREFIX + "doc.md", "agent tried"
            )
        assert str(excinfo.value) == READ_ONLY_ERROR
        # Nothing stored in either namespace
        assert await store.aget(READ_ONLY_NAMESPACE, "doc.md") is None
        assert await store.aget(("user_abc", "memory"), "doc.md") is None
        # Sandbox not touched either
        sandbox.awrite_text.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_edit_on_the_read_only_tier_returns_its_error(
        self, three_route_composite
    ):
        result = await three_route_composite.aedit_text(
            READ_ONLY_PREFIX + "doc.md", "old", "new"
        )
        assert result["success"] is False
        assert READ_ONLY_ERROR in result["error"]

    @pytest.mark.asyncio
    async def test_read_on_the_read_only_tier_hits_its_namespace(
        self, three_route_composite, store
    ):
        # Server-side write to seed (bypasses the read_only flag).
        await store.aput(
            READ_ONLY_NAMESPACE,
            "q1-thesis.md",
            {
                "content": "kept body",
                "encoding": "utf-8",
                "created_at": "2026-04-24T10:00:00Z",
                "modified_at": "2026-04-24T10:00:00Z",
            },
        )
        content = await three_route_composite.aread_text(READ_ONLY_PREFIX + "q1-thesis.md")
        assert content == "kept body"

    @pytest.mark.asyncio
    async def test_write_outside_all_routes_goes_to_sandbox(
        self, three_route_composite, sandbox, store
    ):
        await three_route_composite.awrite_text(
            f"{WORKING_DIR}/work/scratch.md", "just sandbox"
        )
        sandbox.awrite_text.assert_awaited_once()
        # Neither store namespace touched
        assert await store.aget(("user_abc", "memory"), "scratch.md") is None
        assert await store.aget(READ_ONLY_NAMESPACE, "scratch.md") is None

    @pytest.mark.asyncio
    async def test_glob_at_user_prefix_sees_both_tiers(
        self, three_route_composite, store
    ):
        # Seed memory
        await three_route_composite.awrite_text(USER_PREFIX + "m.md", "memory entry")
        # Seed the read-only tier (direct store put bypasses read-only)
        await store.aput(
            READ_ONLY_NAMESPACE,
            "p.md",
            {
                "content": "kept entry",
                "encoding": "utf-8",
                "created_at": "2026-04-24T10:00:00Z",
                "modified_at": "2026-04-24T10:00:00Z",
            },
        )
        matches = await three_route_composite.aglob_paths(
            "*.md", "/home/workspace/.agents/user"
        )
        assert USER_PREFIX + "m.md" in matches
        assert READ_ONLY_PREFIX + "p.md" in matches

    @pytest.mark.asyncio
    async def test_similar_prefix_no_false_match(
        self, three_route_composite, store, sandbox
    ):
        # `.agents/user/memory/x.md` MUST NOT be routed to `mem` even though
        # "mem" starts the same as "memory". Regression guard for prefix matching.
        await three_route_composite.awrite_text(
            USER_PREFIX + "nested.md", "still memory"
        )
        assert await store.aget(("user_abc", "memory"), "nested.md") is not None
        assert await store.aget(READ_ONLY_NAMESPACE, "nested.md") is None


WORKFLOW_PREFIX = "/home/workspace/.agents/workflows/"


class TestMountTraversalGuard:
    """`..` must not walk a mounted path back out into the sandbox FS.

    The guard used to name the memory tiers literally, so every later mount
    (workflows, profile) escaped silently.
    """

    @pytest.fixture
    def workflow_composite(self, sandbox, store):
        return CompositeFilesystemBackend(
            sandbox=sandbox,
            routes=[
                StoreBackend(
                    store=store,
                    namespace_factory=lambda: ("user_abc", "workflows"),
                    root_prefix=WORKFLOW_PREFIX,
                    sandbox_backend=sandbox,
                )
            ],
        )

    @pytest.mark.parametrize(
        "path",
        [
            WORKFLOW_PREFIX + "../escaped.js",
            ".agents/workflows/../escaped.js",
            ".agents/workflows/nested/../../escaped.js",
        ],
    )
    def test_traversal_off_a_non_memory_mount_is_rejected(
        self, workflow_composite, path
    ):
        with pytest.raises(ValueError, match="Path traversal"):
            workflow_composite.normalize_path(path)

    def test_traversal_off_a_memory_mount_is_still_rejected(self, composite):
        with pytest.raises(ValueError, match="Path traversal"):
            composite.normalize_path(".agents/user/memory/../escaped.md")

    def test_traversal_outside_every_mount_is_allowed(self, workflow_composite):
        assert workflow_composite.normalize_path("work/sub/../out.md")
        assert workflow_composite.normalize_path("../out.md")

    # The mirror image of the cases above: these do not *leave* a mount, they
    # walk back *into* one. Nothing before the `..` is mounted, so a head-only
    # walk passes them through, and the sandbox normalizer keeps the `..` — so
    # routing saw a plain sandbox path and the store was bypassed.
    @pytest.mark.parametrize(
        "path",
        [
            "work/../.agents/workflows/w.js",
            "results/../.agents/workflows/w.js",
            "work/./../.agents/workflows/w.js",
            "work/../work/../.agents/workflows/w.js",
            ".agents/../.agents/workflows/w.js",
            "./work/sub/../../.agents/workflows/w.js",
            "work/sub/../../.agents/workflows/w.js",
            WORKING_DIR + "/work/../.agents/workflows/w.js",
        ],
    )
    def test_traversal_into_a_mount_is_rejected(self, workflow_composite, path):
        with pytest.raises(ValueError, match="Path traversal"):
            workflow_composite.normalize_path(path)

    @pytest.mark.parametrize(
        "path",
        [
            "work/../.agents/user/memory/x.md",
            "work/../.agents/workspace/memory/x.md",
            WORKING_DIR + "/work/../.agents/user/memory/x.md",
        ],
    )
    def test_traversal_into_a_memory_mount_is_rejected(self, composite, path):
        with pytest.raises(ValueError, match="Path traversal"):
            composite.normalize_path(path)

    @pytest.mark.asyncio
    async def test_traversal_write_is_not_silently_shadowed(
        self, three_route_composite, sandbox, store
    ):
        """What the hole actually cost: the write reported success, landed on
        an ephemeral sandbox path, and no later read could ever see it."""
        with pytest.raises(ValueError, match="Path traversal"):
            await three_route_composite.awrite_text(
                "work/../.agents/user/memory/note.md", "remembered"
            )
        sandbox.awrite_text.assert_not_awaited()
        assert await store.aget(("user_abc", "memory"), "note.md") is None

    @pytest.mark.asyncio
    async def test_traversal_write_to_the_read_only_tier_keeps_its_refusal(
        self, three_route_composite, sandbox
    ):
        """The read-only tier must not be talked out of its refusal by a `..`
        — that turned a raised error into a plain `True`."""
        with pytest.raises(ValueError, match="Path traversal"):
            await three_route_composite.awrite_text(
                "work/../.agents/user/mem/doc.md", "agent tried"
            )
        sandbox.awrite_text.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_traversal_read_does_not_fall_through_to_the_sandbox(
        self, three_route_composite, sandbox
    ):
        """Reads route through the same normalizer, so they had the same hole."""
        with pytest.raises(ValueError, match="Path traversal"):
            await three_route_composite.aread_text(
                "work/../.agents/user/memory/note.md"
            )
        sandbox.aread_text.assert_not_awaited()


class _ReadOnlyRoute:
    refuses_writes = True
    root_prefix = "/home/workspace/.agents/history/"

    def __init__(self):
        self.aread_text = AsyncMock(return_value="history text")
        self.awrite_text = AsyncMock(side_effect=PermissionError("read only"))


class TestWalkingIntoAReadOnlyRoute:
    """A route that refuses every write has no copy to shadow, so a `..` may
    walk into it, as `../.agents/threads.jsonl` does from a workspace folder."""

    @pytest.fixture
    def route(self):
        return _ReadOnlyRoute()

    @pytest.fixture
    def read_only(self, sandbox, route):
        sandbox.normalize_path.side_effect = lambda p: posixpath.normpath(
            p if p.startswith("/") else f"{WORKING_DIR}/Home/{p}"
        )
        return CompositeFilesystemBackend(sandbox=sandbox, routes=[route])

    @pytest.mark.parametrize(
        "path",
        ["work/../../.agents/history/a.jsonl", "../.agents/history/a.jsonl"],
    )
    def test_the_path_normalizes(self, read_only, path):
        assert read_only.normalize_path(path)

    @pytest.mark.asyncio
    async def test_a_read_reaches_the_route(self, read_only, route, sandbox):
        text = await read_only.aread_text("../.agents/history/a.jsonl")

        assert text == "history text"
        sandbox.aread_text.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_write_still_fails_at_the_route(self, read_only, route, sandbox):
        with pytest.raises(PermissionError):
            await read_only.awrite_text("../.agents/history/a.jsonl", "x")
        sandbox.awrite_text.assert_not_awaited()

    def test_leaving_the_route_by_a_dot_dot_is_still_rejected(self, read_only):
        with pytest.raises(ValueError, match="Path traversal"):
            read_only.normalize_path(WORKING_DIR + "/.agents/history/../escaped.jsonl")
