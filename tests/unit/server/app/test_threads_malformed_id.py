"""Route-level regression: a non-UUID thread id is a clean 404, not a 500.

Mirrors the workspace malformed-id tests for the ``get_thread_owner_id`` guard.
A file/dir name from the SPA tree reaching the uuid column used to raise psycopg
InvalidTextRepresentation (22P02) → 500; ``require_thread_owner`` must now return
a clean 404 (the guard short-circuits to None before any DB access).
"""

import pytest


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "path",
    [
        # Directory-name variant (e.g. the `results` dir from the agent file tree).
        "/api/v1/threads/results",
        # Memory-file-key variant on a sub-route that also guards via require_thread_owner.
        "/api/v1/threads/my_notes.md/status",
        "/api/v1/threads/results/messages/replay",
    ],
    ids=["get", "status", "replay"],
)
async def test_thread_malformed_id_returns_404(threads_client, path):
    resp = await threads_client.get(path)
    assert resp.status_code == 404
