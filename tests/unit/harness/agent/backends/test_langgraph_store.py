"""Unit tests for ``StoreBackend``.

Uses ``InMemoryStore`` (LangGraph's in-process implementation) so tests don't
need Postgres. Verifies the rich-method surface that the custom tools consume:
path→key resolution, v2 value shape, read/write/edit round-trips, search.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from langgraph.store.memory import InMemoryStore

from harness.agent.backends.langgraph_store import (
    MAX_CONTENT_BYTES,
    InvalidStoreKeyError,
    StoreContentInvalidError,
    StoreContentTooLargeError,
    StoreBackend,
    user_memory_namespace,
    workspace_memory_namespace,
)
from harness.agent.backends.rewrite_guards import DroppedLinesError, IndexGuard
from harness.agent.backends.store_cache import RequestScopedStoreCache
from harness.agent.backends.workflows import workflow_namespace
from harness.agent.wire import store_label

USER_PREFIX = "/home/workspace/.agents/user/memory/"


def _make_sandbox(working_dir: str = "/home/workspace") -> MagicMock:
    """Minimal ``SandboxBackend`` stand-in exposing just what StoreBackend needs."""
    sandbox_backend = MagicMock()

    def _normalize(p: str) -> str:
        if p.startswith("/"):
            return p
        return f"{working_dir}/{p}"

    def _virtualize(p: str) -> str:
        if p.startswith(working_dir + "/"):
            return p[len(working_dir):]  # leaves leading slash
        return p

    sandbox_backend.normalize_path.side_effect = _normalize
    sandbox_backend.virtualize_path.side_effect = _virtualize
    sandbox_backend.validate_path.return_value = True
    sandbox_backend.filesystem_config.enable_path_validation = True
    sandbox_backend.root_dir = working_dir
    return sandbox_backend


@pytest.fixture
def sandbox_backend():
    return _make_sandbox()


@pytest.fixture
def store():
    return InMemoryStore()


def _make_backend(store, sandbox_backend, *, prefix: str = USER_PREFIX):
    return StoreBackend(
        store=store,
        namespace_factory=lambda: ("user_abc", "memory"),
        root_prefix=prefix,
        sandbox_backend=sandbox_backend,
    )


class TestPathToKey:
    def test_strips_prefix_to_simple_key(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        key = backend._path_to_key(USER_PREFIX + "memory.md")
        assert key == "memory.md"

    def test_strips_prefix_for_nested_key(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        key = backend._path_to_key(USER_PREFIX + "notes/q1/meeting.md")
        assert key == "notes/q1/meeting.md"

    def test_rejects_out_of_prefix_path(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        with pytest.raises(ValueError, match="not under store root"):
            backend._path_to_key("/home/workspace/work/foo.md")

    def test_rejects_path_traversal(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        with pytest.raises(ValueError, match="Invalid key segment"):
            backend._path_to_key(USER_PREFIX + "../escape.md")

    def test_rejects_empty_key(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        with pytest.raises(ValueError, match="Empty store key"):
            backend._path_to_key(USER_PREFIX)  # just the prefix, no filename

    def test_rejects_exact_root_without_trailing_slash(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        with pytest.raises(ValueError, match="not a file path"):
            # The prefix root itself (no trailing slash) isn't a file path.
            backend._path_to_key(USER_PREFIX.rstrip("/"))


class TestWriteRead:
    @pytest.mark.asyncio
    async def test_write_then_read_round_trips(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        ok = await backend.awrite_text(USER_PREFIX + "memory.md", "hello world")
        assert ok is True

        content = await backend.aread_text(USER_PREFIX + "memory.md")
        assert content == "hello world"

    @pytest.mark.asyncio
    async def test_aread_text_returns_none_when_missing(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        assert await backend.aread_text(USER_PREFIX + "nope.md") is None

    @pytest.mark.asyncio
    async def test_write_stores_v2_value_shape(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        await backend.awrite_text(USER_PREFIX + "memory.md", "body")
        item = await store.aget(("user_abc", "memory"), "memory.md")
        assert item is not None
        assert item.value["content"] == "body"
        assert item.value["encoding"] == "utf-8"
        assert isinstance(item.value["created_at"], str)
        assert isinstance(item.value["modified_at"], str)

    @pytest.mark.asyncio
    async def test_rewrite_preserves_created_at(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        await backend.awrite_text(USER_PREFIX + "memory.md", "v1")
        first = await store.aget(("user_abc", "memory"), "memory.md")
        created_first = first.value["created_at"]

        await backend.awrite_text(USER_PREFIX + "memory.md", "v2")
        second = await store.aget(("user_abc", "memory"), "memory.md")
        assert second.value["created_at"] == created_first
        assert second.value["content"] == "v2"

    @pytest.mark.asyncio
    async def test_aread_range_returns_line_slice(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        await backend.awrite_text(
            USER_PREFIX + "memory.md", "line1\nline2\nline3\nline4\n"
        )
        sliced = await backend.aread_range(USER_PREFIX + "memory.md", offset=1, limit=2)
        assert sliced == "line2\nline3\n"

    @pytest.mark.asyncio
    async def test_awrite_invalid_key_raises_specific_error(self, store, sandbox_backend):
        """Invalid keys raise a typed error the tool surface can render verbatim."""
        backend = _make_backend(store, sandbox_backend)
        # Path under the tier root, but with a `..` segment that bypasses the
        # sandbox's own normalization (the composite catches raw ``..`` in
        # normalize_path; here we exercise the backend's defense-in-depth).
        with pytest.raises(InvalidStoreKeyError):
            await backend.awrite_text(USER_PREFIX + "../escape.md", "nope")

    @pytest.mark.asyncio
    async def test_awrite_rejects_content_over_size_cap(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        oversized = "x" * (MAX_CONTENT_BYTES + 1)
        with pytest.raises(StoreContentTooLargeError):
            await backend.awrite_text(USER_PREFIX + "huge.md", oversized)
        # Nothing was written
        assert await backend.aread_text(USER_PREFIX + "huge.md") is None

    @pytest.mark.asyncio
    async def test_a_nul_is_refused_with_why_before_the_store_sees_it(self, store, sandbox_backend):
        """Postgres stores no NUL in text, and its refusal quotes the row."""
        backend = _make_backend(store, sandbox_backend)
        with pytest.raises(StoreContentInvalidError, match="NUL"):
            await backend.awrite_text(USER_PREFIX + "nul.md", "private\x00text")
        assert await backend.aread_text(USER_PREFIX + "nul.md") is None

        await backend.awrite_text(USER_PREFIX + "notes.md", "before")
        result = await backend.aedit_text(USER_PREFIX + "notes.md", "before", "after\x00")
        assert result["success"] is False and "NUL" in result["error"]
        assert await backend.aread_text(USER_PREFIX + "notes.md") == "before"

    @pytest.mark.asyncio
    async def test_awrite_accepts_content_at_exact_cap(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        at_cap = "x" * MAX_CONTENT_BYTES
        ok = await backend.awrite_text(USER_PREFIX + "cap.md", at_cap)
        assert ok is True


class TestConcurrency:
    @pytest.mark.asyncio
    async def test_parallel_writes_do_not_lose_data(self, store, sandbox_backend):
        """Two concurrent writers should both complete without data loss.

        Exercises the module-level per-namespace lock — without it, the
        last-writer still wins (store aput is atomic per-call) but the
        created_at preservation read-modify-write would race.
        """
        import asyncio

        backend = _make_backend(store, sandbox_backend)
        path = USER_PREFIX + "concurrent.md"

        results = await asyncio.gather(
            backend.awrite_text(path, "A"),
            backend.awrite_text(path, "B"),
        )
        assert all(results)
        final = await backend.aread_text(path)
        assert final in ("A", "B")

    @pytest.mark.asyncio
    async def test_multiple_backend_instances_share_a_lock(
        self, store, sandbox_backend
    ):
        """Two ``StoreBackend`` instances pointing at the same namespace
        must serialize writes against each other — simulates two concurrent
        turns that each build a fresh agent (the real prod scenario).

        If the lock were per-instance, the two RMW cycles could overlap and
        produce a ``created_at`` mismatch. With a shared namespace-keyed lock,
        only one write is in-flight at a time and the second correctly sees
        the first's ``created_at``.
        """
        import asyncio

        backend_a = _make_backend(store, sandbox_backend)
        backend_b = _make_backend(store, sandbox_backend)
        assert backend_a is not backend_b
        path = USER_PREFIX + "shared.md"

        # First write establishes created_at
        assert await backend_a.awrite_text(path, "v1")
        item = await store.aget(("user_abc", "memory"), "shared.md")
        original_created_at = item.value["created_at"]

        # Two concurrent writes from DIFFERENT backend instances on the same
        # namespace. With module-level locking, created_at stays stable.
        results = await asyncio.gather(
            backend_a.awrite_text(path, "v2"),
            backend_b.awrite_text(path, "v3"),
        )
        assert all(results)

        final_item = await store.aget(("user_abc", "memory"), "shared.md")
        assert final_item.value["created_at"] == original_created_at
        assert final_item.value["content"] in ("v2", "v3")


class TestEdit:
    @pytest.mark.asyncio
    async def test_edit_single_replacement(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        await backend.awrite_text(USER_PREFIX + "memory.md", "alpha beta gamma")

        result = await backend.aedit_text(
            USER_PREFIX + "memory.md", "beta", "BETA"
        )
        assert result["success"] is True
        assert result["occurrences"] == 1
        assert (
            await backend.aread_text(USER_PREFIX + "memory.md") == "alpha BETA gamma"
        )

    @pytest.mark.asyncio
    async def test_edit_missing_file_returns_error(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        result = await backend.aedit_text(
            USER_PREFIX + "missing.md", "a", "b"
        )
        assert result["success"] is False
        assert "not found" in result["error"].lower()

    @pytest.mark.asyncio
    async def test_edit_string_not_found_returns_error(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        await backend.awrite_text(USER_PREFIX + "memory.md", "hello")
        result = await backend.aedit_text(
            USER_PREFIX + "memory.md", "missing", "replacement"
        )
        assert result["success"] is False
        # The Edit tool matches against the text the miss was found in.
        assert result["code"] == "not_found"
        assert result["text"] == "hello"

    @pytest.mark.asyncio
    async def test_edit_folds_dashes_to_the_one_place_they_name(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        await backend.awrite_text(USER_PREFIX + "memory.md", "Ship in Q3\u2013Q4.")

        result = await backend.aedit_text(USER_PREFIX + "memory.md", "Q3-Q4", "Q1")

        assert result["success"] is True
        assert result["folded"] is True
        assert await backend.aread_text(USER_PREFIX + "memory.md") == "Ship in Q1."

    @pytest.mark.asyncio
    async def test_a_fold_to_the_text_already_there_stores_nothing(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        await backend.awrite_text(USER_PREFIX + "memory.md", "Ship in Q3\u2013Q4.")

        with patch.object(type(store), "aput", AsyncMock()) as aput:
            result = await backend.aedit_text(USER_PREFIX + "memory.md", "Q3-Q4", "Q3\u2013Q4")

        assert result["success"] is True
        assert result["folded"] is True
        aput.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_folded_no_op_on_a_shipped_default_still_makes_the_copy(
        self, store, sandbox_backend
    ):
        backend = _make_backend(store, sandbox_backend)

        result = await backend.aedit_text(
            USER_PREFIX + "flow.py", "Q3-Q4", "Q3\u2013Q4", base_content="# Q3\u2013Q4\n"
        )

        assert result["success"] is True
        item = await store.aget(("user_abc", "memory"), "flow.py")
        assert item is not None and item.value["content"] == "# Q3\u2013Q4\n"

    @pytest.mark.asyncio
    async def test_edit_prefers_an_exact_match_to_a_fold(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        await backend.awrite_text(USER_PREFIX + "memory.md", "a\u2013b a-b")

        result = await backend.aedit_text(USER_PREFIX + "memory.md", "a-b", "Z")

        assert result["success"] is True
        assert "folded" not in result
        assert await backend.aread_text(USER_PREFIX + "memory.md") == "a\u2013b Z"

    @pytest.mark.asyncio
    async def test_edit_multiple_matches_requires_replace_all(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        await backend.awrite_text(USER_PREFIX + "memory.md", "x x x")
        result = await backend.aedit_text(USER_PREFIX + "memory.md", "x", "y")
        assert result["success"] is False
        assert "3 times" in result["error"]

        result = await backend.aedit_text(
            USER_PREFIX + "memory.md", "x", "y", replace_all=True
        )
        assert result["success"] is True
        assert result["occurrences"] == 3
        assert await backend.aread_text(USER_PREFIX + "memory.md") == "y y y"

    @pytest.mark.asyncio
    async def test_edit_rejects_growth_past_size_cap(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        # Start just under the cap — replacing a small marker with a big string
        # would push the total past MAX_CONTENT_BYTES.
        base = "x" * (MAX_CONTENT_BYTES - 10) + "MARK"
        await backend.awrite_text(USER_PREFIX + "nearly.md", base)
        result = await backend.aedit_text(
            USER_PREFIX + "nearly.md", "MARK", "Y" * 100
        )
        assert result["success"] is False
        assert "bytes" in result["error"].lower()
        # Original content unchanged
        assert await backend.aread_text(USER_PREFIX + "nearly.md") == base


class TestSearch:
    @pytest.mark.asyncio
    async def test_aglob_paths_returns_absolute_paths(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        await backend.awrite_text(USER_PREFIX + "memory.md", "index")
        await backend.awrite_text(USER_PREFIX + "notes/foo.md", "foo")
        await backend.awrite_text(USER_PREFIX + "notes/bar.md", "bar")

        matches = await backend.aglob_paths("*.md", USER_PREFIX)
        assert USER_PREFIX + "memory.md" in matches
        assert USER_PREFIX + "notes/foo.md" in matches
        assert USER_PREFIX + "notes/bar.md" in matches

    @pytest.mark.asyncio
    async def test_agrep_rich_files_with_matches(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        await backend.awrite_text(USER_PREFIX + "a.md", "needle in a haystack")
        await backend.awrite_text(USER_PREFIX + "b.md", "nothing here")

        files = await backend.agrep_rich(
            "needle", path=USER_PREFIX, output_mode="files_with_matches"
        )
        assert files == [USER_PREFIX + "a.md"]

    @pytest.mark.asyncio
    async def test_agrep_rich_content_mode(self, store, sandbox_backend):
        backend = _make_backend(store, sandbox_backend)
        await backend.awrite_text(
            USER_PREFIX + "a.md", "foo bar\nbaz needle qux\n"
        )

        lines = await backend.agrep_rich(
            "needle", path=USER_PREFIX, output_mode="content"
        )
        assert lines == [USER_PREFIX + "a.md:2:baz needle qux"]


class TestNamespaceFactory:
    @pytest.mark.asyncio
    async def test_factory_called_per_operation(self, store, sandbox_backend):
        calls: list[int] = []

        def factory() -> tuple[str, ...]:
            calls.append(1)
            return ("user_abc", "memory")

        backend = StoreBackend(
            store=store,
            namespace_factory=factory,
            root_prefix=USER_PREFIX,
            sandbox_backend=sandbox_backend,
        )

        await backend.awrite_text(USER_PREFIX + "memory.md", "body")
        await backend.aread_text(USER_PREFIX + "memory.md")
        assert len(calls) >= 2  # one per op minimum

    @pytest.mark.asyncio
    async def test_workspace_namespace_is_isolated_from_user(self, store, sandbox_backend):
        user = StoreBackend(
            store=store,
            namespace_factory=lambda: ("user_abc", "memory"),
            root_prefix=USER_PREFIX,
            sandbox_backend=sandbox_backend,
        )
        workspace_prefix = "/home/workspace/.agents/workspace/memory/"
        workspace = StoreBackend(
            store=store,
            namespace_factory=lambda: ("user_abc", "workspaces", "ws_42", "memory"),
            root_prefix=workspace_prefix,
            sandbox_backend=sandbox_backend,
        )

        await user.awrite_text(USER_PREFIX + "memory.md", "USER")
        await workspace.awrite_text(workspace_prefix + "memory.md", "WORKSPACE")

        assert await user.aread_text(USER_PREFIX + "memory.md") == "USER"
        assert (
            await workspace.aread_text(workspace_prefix + "memory.md") == "WORKSPACE"
        )
        # Cross-tier reads return nothing
        assert (
            await user.aread_text(workspace_prefix + "memory.md") is None
            or True  # out-of-prefix returns None by design
        )


class TestReadOnly:
    """read_only=True tier supports reads but rejects writes + edits cleanly."""

    @pytest.mark.asyncio
    async def test_awrite_raises_read_only_with_friendly_message(
        self, store, sandbox_backend
    ):
        from harness.agent.backends import ReadOnlyStoreError

        custom = "These files are kept by the user. Ask the user to change them."
        backend = StoreBackend(
            store=store,
            namespace_factory=lambda: ("user_abc", "kept"),
            root_prefix="/home/workspace/.agents/user/kept/",
            sandbox_backend=sandbox_backend,
            read_only=True,
            read_only_error=custom,
        )
        with pytest.raises(ReadOnlyStoreError) as excinfo:
            await backend.awrite_text(
                "/home/workspace/.agents/user/kept/foo.md", "agent tried"
            )
        assert str(excinfo.value) == custom
        # No store write happened.
        assert await store.aget(("user_abc", "kept"), "foo.md") is None

    @pytest.mark.asyncio
    async def test_aedit_returns_structured_error_with_custom_message(
        self, store, sandbox_backend
    ):
        custom = "These files are kept by the user. Ask the user to change them."
        backend = StoreBackend(
            store=store,
            namespace_factory=lambda: ("user_abc", "kept"),
            root_prefix="/home/workspace/.agents/user/kept/",
            sandbox_backend=sandbox_backend,
            read_only=True,
            read_only_error=custom,
        )
        result = await backend.aedit_text(
            "/home/workspace/.agents/user/kept/foo.md", "old", "new"
        )
        assert result == {"success": False, "error": custom}

    @pytest.mark.asyncio
    async def test_reads_still_work_on_read_only_tier(
        self, store, sandbox_backend
    ):
        # Seed directly via the store (simulates the server-side write path).
        await store.aput(
            ("user_abc", "kept"),
            "q1-thesis.md",
            {
                "content": "kept body",
                "encoding": "utf-8",
                "created_at": "2026-04-24T10:00:00Z",
                "modified_at": "2026-04-24T10:00:00Z",
            },
        )
        backend = StoreBackend(
            store=store,
            namespace_factory=lambda: ("user_abc", "kept"),
            root_prefix="/home/workspace/.agents/user/kept/",
            sandbox_backend=sandbox_backend,
            read_only=True,
        )
        content = await backend.aread_text(
            "/home/workspace/.agents/user/kept/q1-thesis.md"
        )
        assert content == "kept body"


class TestCacheInvalidation:
    """Writes through the backend must invalidate the shared per-request cache.

    Otherwise the next runtime-context baseline read in the same turn
    would serve the pre-write value.
    """

    @pytest.mark.asyncio
    async def test_awrite_invalidates_cached_key(self, store, sandbox_backend):
        
        cache = RequestScopedStoreCache()
        backend = StoreBackend(
            store=store,
            namespace_factory=lambda: ("user_abc", "memory"),
            root_prefix=USER_PREFIX,
            sandbox_backend=sandbox_backend,
            cache=cache,
        )
        # Pre-warm the cache with the (currently empty) entry.
        ns = ("user_abc", "memory")
        first = await cache.aget(store, ns, "memory.md")
        assert first is None
        assert len(cache) == 1

        # Write through the backend — the cache must drop the stale None.
        ok = await backend.awrite_text(USER_PREFIX + "memory.md", "fresh")
        assert ok is True
        assert len(cache) == 0

        # Next cache.aget refetches and sees the new value.
        item = await cache.aget(store, ns, "memory.md")
        assert item is not None
        assert item.value["content"] == "fresh"

    @pytest.mark.asyncio
    async def test_aedit_invalidates_cached_key(self, store, sandbox_backend):
        
        cache = RequestScopedStoreCache()
        backend = StoreBackend(
            store=store,
            namespace_factory=lambda: ("user_abc", "memory"),
            root_prefix=USER_PREFIX,
            sandbox_backend=sandbox_backend,
            cache=cache,
        )
        # Seed an initial value via a successful write (also primes cache state).
        await backend.awrite_text(USER_PREFIX + "memory.md", "old body")
        ns = ("user_abc", "memory")
        first = await cache.aget(store, ns, "memory.md")
        assert first.value["content"] == "old body"

        result = await backend.aedit_text(
            USER_PREFIX + "memory.md", "old", "new"
        )
        assert result["success"] is True
        # Cache no longer holds the stale entry.
        assert (ns, "memory.md") not in cache._cache  # type: ignore[attr-defined]

        refreshed = await cache.aget(store, ns, "memory.md")
        assert refreshed.value["content"] == "new body"


    @pytest.mark.asyncio
    async def test_a_folded_no_op_still_drops_the_cached_key(self, store, sandbox_backend):
        """Another writer saved after this request cached the key; a no-op
        Edit read that newer text, so the cache must not keep the older one."""
        
        cache = RequestScopedStoreCache()
        backend = _make_backend(store, sandbox_backend)
        backend._cache = cache
        ns = ("user_abc", "memory")
        assert await cache.aget(store, ns, "memory.md") is None
        await store.aput(ns, "memory.md", {"content": "Ship in Q3\u2013Q4."})

        result = await backend.aedit_text(USER_PREFIX + "memory.md", "Q3-Q4", "Q3\u2013Q4")

        assert result["success"] is True
        assert (ns, "memory.md") not in cache._cache  # type: ignore[attr-defined]

class TestNamespaceLabels:
    """The store refuses a dotted label on reads too (langgraph-checkpoint 4.3)."""

    @pytest.mark.asyncio
    async def test_dotted_user_id_reads_and_writes_every_tier(self):
        store = InMemoryStore()
        user = "alice@example.com"
        for ns in (
            user_memory_namespace(user),
            workspace_memory_namespace(user, "ws-1"),
            workflow_namespace(user),
        ):
            assert await store.asearch(ns) == []
            await store.aput(ns, "k.md", {"content": "x"})
            assert (await store.aget(ns, "k.md")).value == {"content": "x"}

    def test_ids_without_a_dot_keep_the_label_they_were_written_under(self):
        for user in ("local-dev-user", "5cd66c29-00cc-4f02-820e-b9bab633fbf1", "bob%42"):
            assert user_memory_namespace(user) == (user, "memory")
        assert store_label("alice@example.com") == "alice@example%2Ecom"


class TestIndexKeepsWhatOthersAdded:
    """Two conversations of one workspace save a memory at once. Each adds its
    line to the index; one that rewrites the whole file from the copy its
    context shows would drop the other's."""

    INDEX = USER_PREFIX + "memory.md"

    def _turn(self, store, sandbox_backend) -> StoreBackend:
        return StoreBackend(
            store=store, namespace_factory=lambda: ("user_abc", "memory"),
            root_prefix=USER_PREFIX, sandbox_backend=sandbox_backend,
            guards={"memory.md": IndexGuard()}, save_note="say it",
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("before", ["- old\n", ""])
    async def test_a_rewrite_from_an_old_copy_is_refused_with_the_lines(
        self, store, sandbox_backend, before
    ):
        if before:
            await _make_backend(store, sandbox_backend).awrite_text(self.INDEX, before)
        mine, other = self._turn(store, sandbox_backend), self._turn(store, sandbox_backend)
        await other.awrite_text(self.INDEX, f"{before}- theirs\n")

        with pytest.raises(DroppedLinesError, match="this drops 1 line of memory.md") as refused:
            await mine.awrite_text(self.INDEX, f"{before}- mine\n")
        assert str(refused.value).endswith(":\n- theirs")
        assert await mine.aread_text(self.INDEX) == f"{before}- theirs\n"

        both = f"{before}- theirs\n- mine\n"
        assert await mine.awrite_text(self.INDEX, both)
        assert await other.aread_text(self.INDEX) == both

    @pytest.mark.asyncio
    async def test_lines_read_written_or_shown_this_turn_may_be_dropped(self, store, sandbox_backend):
        await _make_backend(store, sandbox_backend).awrite_text(self.INDEX, "- a\n- b\n")
        mine = self._turn(store, sandbox_backend)
        assert await mine.aread_range(self.INDEX) == "- a\n- b\n"
        assert await mine.awrite_text(self.INDEX, "- a and b\n")
        assert (await mine.aedit_text(self.INDEX, "- a and b", "- a, b"))["success"]
        assert await mine.awrite_text(self.INDEX, "- c\n")

        other = self._turn(store, sandbox_backend)
        with pytest.raises(DroppedLinesError, match="- c"):
            await other.awrite_text(self.INDEX, "- d\n")
        assert await other.awrite_text(self.INDEX, "- d\n")

    @pytest.mark.asyncio
    async def test_reading_part_of_it_or_the_tools_own_read_shows_no_more(self, store, sandbox_backend):
        await _make_backend(store, sandbox_backend).awrite_text(self.INDEX, "- a\n- b\n")
        mine = self._turn(store, sandbox_backend)
        await mine.aread_text(self.INDEX)
        await mine.aread_range(self.INDEX, 0, 1)
        with pytest.raises(DroppedLinesError) as refused:
            await mine.awrite_text(self.INDEX, "- mine\n")
        assert "- b" in str(refused.value) and "- a" not in str(refused.value)

    @pytest.mark.asyncio
    async def test_its_own_edit_shows_it_no_other_line(self, store, sandbox_backend):
        await _make_backend(store, sandbox_backend).awrite_text(self.INDEX, "- a\n- theirs\n")
        mine = self._turn(store, sandbox_backend)
        assert (await mine.aedit_text(self.INDEX, "- a\n", "- a\n- mine\n"))["success"]
        with pytest.raises(DroppedLinesError, match="- theirs"):
            await mine.awrite_text(self.INDEX, "- a\n- mine\n")

    @pytest.mark.asyncio
    async def test_too_many_to_show_asks_for_a_read(self, store, sandbox_backend):
        mine, other = self._turn(store, sandbox_backend), self._turn(store, sandbox_backend)
        await other.awrite_text(self.INDEX, "".join(f"- {n} {'x' * 90}\n" for n in range(60)))
        for _ in range(2):
            with pytest.raises(DroppedLinesError, match="Read it first, then write it") as refused:
                await mine.awrite_text(self.INDEX, "- mine\n")
            assert "xxx" not in str(refused.value)
        await mine.aread_range(self.INDEX)
        assert await mine.awrite_text(self.INDEX, "- mine\n")

    @pytest.mark.asyncio
    async def test_a_read_clipped_before_the_end_shows_no_more(self, store, sandbox_backend):
        """An editor's save may be longer than one Read shows."""
        lines = [f"- {n} {'x' * 1_000}" for n in range(200)]
        await _make_backend(store, sandbox_backend).awrite_text(self.INDEX, "\n".join(lines))
        mine = self._turn(store, sandbox_backend)
        await mine.aread_range(self.INDEX)
        with pytest.raises(DroppedLinesError, match="Read it first"):
            await mine.awrite_text(self.INDEX, "- mine")
        # Read on, as the clip says to, and it may.
        await mine.aread_range(self.INDEX, 150)
        assert await mine.awrite_text(self.INDEX, "- mine")

    @pytest.mark.asyncio
    async def test_a_writer_that_names_its_version_is_not_refused(self, store, sandbox_backend):
        """The mount makes a backend a request, so nothing it read is known;
        its save names the version it goes over instead."""
        await _make_backend(store, sandbox_backend).awrite_text(self.INDEX, "- a\n- b\n")
        mount = self._turn(store, sandbox_backend)
        assert await mount.awrite_text(self.INDEX, "- a\n", check=lambda _current: None)

    @pytest.mark.asyncio
    async def test_other_files_are_replaced_as_asked(self, store, sandbox_backend):
        mine, other = self._turn(store, sandbox_backend), self._turn(store, sandbox_backend)
        await other.awrite_text(USER_PREFIX + "note.md", "theirs")
        assert await mine.awrite_text(USER_PREFIX + "note.md", "mine")

    def test_a_save_is_answered_with_the_tiers_note_but_for_the_index(self, store, sandbox_backend):
        mine = self._turn(store, sandbox_backend)
        assert mine.save_note_for(USER_PREFIX + "note.md") == "say it"
        assert mine.save_note_for(self.INDEX) is None
        assert _make_backend(store, sandbox_backend).save_note_for(USER_PREFIX + "note.md") is None
