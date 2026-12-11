"""Glob tool for file pattern matching."""

import structlog
from langchain_core.tools import BaseTool

from harness.agent.backends import FilesystemBackend
from harness.agent.tools.turn_tool import turn_tool
from harness.agent.tools.utils import mark_sandbox_raised, stamp_sandbox_served
from harness.core.paths import logged_path
from harness.core.sandbox.glob_runtime import TooManyPatterns, expand_braces
from src.observability.private_errors import failure

logger = structlog.get_logger(__name__)

# Hard cap on paths returned to the model. A recursive glob over a project with a
# dependency tree (node_modules, etc.) can match tens of thousands of files; without
# a cap the single tool message can exceed every model's context window. Matches are
# backend-sorted (sandbox: most-recent first), so the head is the most useful slice.
# Kept well under LargeResultEvictionMiddleware's threshold, which now also backstops
# this tool if the cap is ever raised.
GLOB_MATCH_LIMIT = 1000


def glob_cut_note(shown: int, total: int, *, at_least: bool = False) -> str:
    """What a listing cut short ends with, after a blank line; ``at_least``
    when ``total`` is itself a floor."""
    of = f"at least {total}" if at_least else f"{total}"
    return (
        f"\n\n[showing first {shown} of {of} matches — narrow "
        f"the pattern or pass a subdirectory path to see the rest]"
    )


def create_glob_tool(backend: FilesystemBackend) -> BaseTool:
    """Factory function to create Glob tool.

    Args:
        backend: Rich-method filesystem backend (``SandboxBackend`` or
            ``CompositeFilesystemBackend``).

    Returns:
        Configured Glob tool function
    """

    @turn_tool("Glob")
    async def glob(pattern: str, path: str | None = None) -> str:
        """Find files matching a glob pattern.

        Use for: Finding files by name. For content search, use Grep.

        Args:
            pattern: Glob pattern (e.g., "**/*.py", "<task>/*.csv")
            path: Search directory (default: your workspace folder)

        Returns:
            File paths only, not contents; newest first.
        """
        search_path = path if path is not None else "."
        try:
            # Normalize virtual path to absolute sandbox path
            normalized_path = backend.normalize_path(search_path)

            logger.info(
                "Globbing files",
                pattern_length=len(pattern),
                path=logged_path(search_path),
                normalized_path=logged_path(normalized_path),
            )

            # Validate normalized path
            if backend.filesystem_config.enable_path_validation and not backend.validate_path(search_path):
                error_msg = f"Access denied: {search_path} is not in allowed directories"
                logger.error("Access denied: path outside the allowed directories", path=logged_path(search_path))
                return f"ERROR: {error_msg}"

            # Each backend expands the braces itself; checked here because
            # the sandbox's walk answers an overflow with no matches.
            try:
                expand_braces(pattern)
            except TooManyPatterns as e:
                return f"ERROR: {e}"

            stamp_sandbox_served(backend, normalized_path)
            matches = await backend.aglob_paths(pattern, normalized_path)
            # What the listing left out, such as a server-held folder that
            # did not answer.
            notes = "".join(f"\n\n{note}" for note in getattr(matches, "notes", ()))

            if not matches:
                logger.info("No files found", path=logged_path(search_path))
                return f"No files matching pattern '{pattern}' found in '{search_path}'{notes}"

            # Cap the number of paths returned to the model (see GLOB_MATCH_LIMIT),
            # virtualizing only the shown slice so a pathological match set doesn't pay
            # full virtualization cost before truncation. The header keeps the true
            # total, or its floor where the search itself was cut (its note says so).
            total = len(matches)
            truncated = total > GLOB_MATCH_LIMIT
            shown = [backend.virtualize_path(m) for m in matches[:GLOB_MATCH_LIMIT]]
            at_least = "at least " if getattr(matches, "cut", False) else ""

            # Line breaks in the pattern are shown escaped, so the header stays one line.
            shown_pattern = pattern.replace("\r", "\\r").replace("\n", "\\n")
            lines = [f"Found {at_least}{total} file(s) matching '{shown_pattern}':", *shown]
            result = (
                "\n".join(lines)
                + (
                    glob_cut_note(GLOB_MATCH_LIMIT, total, at_least=bool(at_least))
                    if truncated
                    else ""
                )
                + notes
            )

            logger.info(
                "Glob completed successfully",
                path=logged_path(search_path),
                matches=total,
                truncated=truncated,
            )

            return result.rstrip()

        except Exception as e:
            mark_sandbox_raised(e)
            error_msg = f"Failed to glob files: {e!s}"
            fields, trace = failure(e)
            logger.error("Failed to glob files", path=logged_path(search_path), exc_info=trace, **fields)
            return f"ERROR: {error_msg}"

    return glob
