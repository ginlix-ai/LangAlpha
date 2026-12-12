"""Tests for the Glob tool's result cap.

A recursive glob over a project with a dependency tree can match tens of
thousands of files; without a cap the single tool message can exceed the model
context window. These pin down the cap and the truncation banner. Directory
exclusion (node_modules, .git, …) happens in the sandbox backend and is covered
by the integration suite.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from harness.agent.backends.sandbox import _glob_answer
from harness.agent.tools.glob import GLOB_MATCH_LIMIT, create_glob_tool
from harness.core.sandbox.search_found import GlobListing


def _make_backend(matches: list[str]) -> Any:
    """Build a minimal backend stub the Glob tool will accept.

    Only the surface the tool uses is mocked: `normalize_path`,
    `virtualize_path`, `validate_path`, `filesystem_config`, `aglob_paths`.
    """
    backend = SimpleNamespace()
    backend.normalize_path = lambda p: p
    backend.virtualize_path = lambda p: p
    backend.validate_path = lambda p: True
    backend.filesystem_config = SimpleNamespace(enable_path_validation=False)
    backend.aglob_paths = AsyncMock(return_value=matches)
    return backend


class TestGlobCap:
    @pytest.mark.asyncio
    async def test_result_capped_and_banner_present(self):
        total = GLOB_MATCH_LIMIT + 500
        backend = _make_backend([f"/w/f{i}.py" for i in range(total)])
        glob = create_glob_tool(backend)

        result = await glob.ainvoke({"pattern": "**/*.py"})

        # Header reports the true total, not the capped count.
        assert f"Found {total} file(s)" in result
        # Only GLOB_MATCH_LIMIT paths are listed.
        listed = [ln for ln in result.splitlines() if ln.startswith("/w/f")]
        assert len(listed) == GLOB_MATCH_LIMIT
        # Truncation banner tells the agent how to narrow.
        assert f"showing first {GLOB_MATCH_LIMIT} of {total}" in result
        assert "narrow the pattern" in result

    @pytest.mark.asyncio
    async def test_under_cap_has_no_banner(self):
        backend = _make_backend([f"/w/f{i}.py" for i in range(3)])
        glob = create_glob_tool(backend)

        result = await glob.ainvoke({"pattern": "**/*.py"})

        assert "Found 3 file(s)" in result
        assert "showing first" not in result
        listed = [ln for ln in result.splitlines() if ln.startswith("/w/f")]
        assert len(listed) == 3

    @pytest.mark.asyncio
    async def test_a_listing_the_search_cut_counts_at_least_what_came(self):
        """The header's count is a floor and the listing ends saying why,
        rather than reading as every file that matches."""
        total = GLOB_MATCH_LIMIT + 500
        paths = [f"/w/f{i}.py" for i in range(total)]
        backend = _make_backend(_glob_answer(GlobListing(paths, cut=True)))

        result = await create_glob_tool(backend).ainvoke({"pattern": "**/*.py"})

        assert result.startswith(f"Found at least {total} file(s) matching '**/*.py':")
        listed = [ln for ln in result.splitlines() if ln.startswith("/w/f")]
        assert listed == paths[:GLOB_MATCH_LIMIT]
        assert f"[showing first {GLOB_MATCH_LIMIT} of at least {total} matches" in result
        assert result.endswith(
            f"[The listing stopped after {total} files: the search printed more "
            "than one search brings back, so more files match than these. Narrow "
            "the pattern or pass a subdirectory path.]"
        )

    @pytest.mark.asyncio
    async def test_a_whole_listing_reads_as_it_always_did(self):
        paths = [f"/w/f{i}.py" for i in range(3)]
        backend = _make_backend(_glob_answer(GlobListing(paths)))

        result = await create_glob_tool(backend).ainvoke({"pattern": "**/*.py"})

        assert result == "Found 3 file(s) matching '**/*.py':\n" + "\n".join(paths)

    @pytest.mark.asyncio
    async def test_no_matches_message(self):
        backend = _make_backend([])
        glob = create_glob_tool(backend)

        result = await glob.ainvoke({"pattern": "**/*.py"})

        assert "No files matching" in result


class TestGlobHeader:
    @pytest.mark.asyncio
    async def test_a_pattern_with_line_breaks_keeps_a_one_line_header(self):
        backend = _make_backend(["/w/a.py", "/w/b.py"])
        glob = create_glob_tool(backend)

        result = await glob.ainvoke({"pattern": "*.py\n\n\nx\r\u00e9"})

        header, *rest = result.split("\n")
        assert header == "Found 2 file(s) matching '*.py\\n\\n\\nx\\r\u00e9':"
        assert rest == ["/w/a.py", "/w/b.py"]
        # What is matched is the pattern as given.
        assert backend.aglob_paths.await_args.args[0] == "*.py\n\n\nx\r\u00e9"


class TestGlobBraces:
    @pytest.mark.asyncio
    async def test_a_pattern_past_the_brace_cap_is_refused_before_any_search(self):
        """The sandbox's walk would answer an overflow with no matches, which
        reads as an empty folder."""
        backend = _make_backend([])
        glob = create_glob_tool(backend)

        result = await glob.ainvoke({"pattern": "{a,b}" * 7})

        assert result.startswith("ERROR: pattern expands to more than")
        backend.aglob_paths.assert_not_awaited()
