"""A pattern no search route runs is an error, not a search with no lines;
a search cut short says so, not reading as every match."""

from unittest.mock import AsyncMock, MagicMock

import pytest

from harness.agent.backends.sandbox import _grep_answer
from harness.agent.tools.grep import _needs_backtracking, create_grep_tool
from harness.core.sandbox.search_found import GrepFound


@pytest.mark.asyncio
@pytest.mark.parametrize("pattern", ["(?<=def )run", "(?!x)y", r"(a)\1", "(?>ab)"])
async def test_a_pattern_no_route_runs_is_reported_not_searched(pattern):
    backend = MagicMock()
    backend.agrep_rich = AsyncMock(return_value=[])

    result = await create_grep_tool(backend).ainvoke({"pattern": pattern})

    assert result.startswith("ERROR: Invalid regex pattern:")
    backend.agrep_rich.assert_not_awaited()


@pytest.mark.parametrize("pattern", ["(?x) def run", r"\bdef\b", r"\(?=", "a*+"])
def test_syntax_rg_runs_is_searched(pattern):
    assert not _needs_backtracking(pattern)


def _backend(answer) -> MagicMock:
    backend = MagicMock()
    backend.normalize_path = lambda p: p
    backend.virtualize_path = lambda p: p
    backend.filesystem_config.enable_path_validation = False
    backend.agrep_rich = AsyncMock(return_value=answer)
    return backend


@pytest.mark.asyncio
async def test_matches_the_search_cut_end_saying_how_many_came_and_what_to_do():
    lines = [f"/w/hay.txt:{n}:needle {n}" for n in range(1, 4)]
    backend = _backend(_grep_answer(GrepFound(lines, cut_after=3), "content"))

    result = await create_grep_tool(backend).ainvoke(
        {"pattern": "needle", "output_mode": "content"}
    )

    assert result == (
        "Matches for pattern 'needle':\n\n" + "\n".join(lines) + "\n\n"
        "[Only the first 3 lines of matches came back: the search printed more "
        "than one search brings back, so the rest were not read. Narrow the "
        "pattern or the path, add a glob or type filter, or count them with "
        'output_mode="count".]'
    )


@pytest.mark.asyncio
async def test_files_the_search_cut_count_at_least_what_came():
    backend = _backend(_grep_answer(GrepFound(["/w/a", "/w/b"], cut_after=2), "files_with_matches"))

    result = await create_grep_tool(backend).ainvoke({"pattern": "needle"})

    assert result.startswith("Found matches in at least 2 file(s):\n/w/a\n/w/b\n\n[The search")


@pytest.mark.asyncio
async def test_a_whole_search_reads_as_it_always_did():
    backend = _backend(_grep_answer(GrepFound(["/w/a", "/w/b"]), "files_with_matches"))

    result = await create_grep_tool(backend).ainvoke({"pattern": "needle"})

    assert result == "Found matches in 2 file(s):\n/w/a\n/w/b"


@pytest.mark.asyncio
async def test_no_output_mode_lists_the_files():
    backend = _backend(_grep_answer(GrepFound(["/w/a", "/w/b"]), "files_with_matches"))

    result = await create_grep_tool(backend).ainvoke({"pattern": "needle", "output_mode": None})

    assert result.startswith("Found matches in 2 file(s):\n/w/a\n/w/b")
    assert backend.agrep_rich.await_args.kwargs["output_mode"] == "files_with_matches"
