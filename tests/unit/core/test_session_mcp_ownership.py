"""Verify Session borrow/own semantics for the process-global MCPRegistry.

The borrow path is the load-bearing point of the global-frozen-registry
refactor — every Session that finds an installed global must reuse it
instead of spawning its own MCP cohort, and stop/cleanup must NEVER call
disconnect_all on a borrowed instance.
"""

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from harness.core.mcp_registry import (
    MCPRegistry,
    set_global_registry,
)
from harness.core.session import Session


def _make_frozen_registry() -> MCPRegistry:
    registry = MCPRegistry(MagicMock(mcp=MagicMock(servers=[])))
    registry._frozen = True
    return registry


def _patch_session_init_collaborators():
    """Patch sandbox + per-instance MCPRegistry so we don't hit Daytona."""
    sandbox = MagicMock()
    sandbox.setup_sandbox_workspace = AsyncMock(return_value=("snapshot", None))
    sandbox.setup_tools_and_mcp = AsyncMock(return_value=None)
    sandbox.cleanup = AsyncMock(return_value=None)
    sandbox.stop_sandbox = AsyncMock(return_value=None)
    sandbox.close = AsyncMock(return_value=None)
    return sandbox


@pytest.mark.asyncio
async def test_initialize_borrows_global_when_installed():
    """When a frozen global exists, Session reuses it and marks itself
    as a non-owner — disconnect_all must never reach the global."""
    global_registry = _make_frozen_registry()
    set_global_registry(global_registry)
    sandbox = _patch_session_init_collaborators()

    session = Session("conv-1", MagicMock())

    with patch("harness.core.session.Sandbox", return_value=sandbox):
        await session.initialize()

    assert session.mcp_registry is global_registry
    assert session._owns_mcp_registry is False


@pytest.mark.asyncio
async def test_initialize_creates_own_registry_when_no_global():
    """No global installed → Session creates a per-instance live registry
    and takes ownership so cleanup tears it down."""
    sandbox = _patch_session_init_collaborators()
    fake_registry = MagicMock(spec=MCPRegistry)
    fake_registry.connect_all = AsyncMock(return_value=None)
    fake_registry.disconnect_all = AsyncMock(return_value=None)

    session = Session("conv-2", MagicMock())

    with patch("harness.core.session.Sandbox", return_value=sandbox), \
         patch("harness.core.session.MCPRegistry", return_value=fake_registry):
        await session.initialize()

    assert session.mcp_registry is fake_registry
    assert session._owns_mcp_registry is True
    fake_registry.connect_all.assert_awaited_once()


@pytest.mark.asyncio
async def test_cleanup_skips_disconnect_for_borrowed_global():
    """A borrowed global must survive any one Session's cleanup."""
    global_registry = _make_frozen_registry()
    global_registry.disconnect_all = AsyncMock(return_value=None)
    set_global_registry(global_registry)
    sandbox = _patch_session_init_collaborators()

    session = Session("conv-3", MagicMock())

    with patch("harness.core.session.Sandbox", return_value=sandbox):
        await session.initialize()
        await session.cleanup()

    global_registry.disconnect_all.assert_not_called()


@pytest.mark.asyncio
async def test_cleanup_disconnects_owned_registry():
    """Owned per-instance registry must be torn down on cleanup."""
    sandbox = _patch_session_init_collaborators()
    fake_registry = MagicMock(spec=MCPRegistry)
    fake_registry.connect_all = AsyncMock(return_value=None)
    fake_registry.disconnect_all = AsyncMock(return_value=None)

    session = Session("conv-4", MagicMock())

    with patch("harness.core.session.Sandbox", return_value=sandbox), \
         patch("harness.core.session.MCPRegistry", return_value=fake_registry):
        await session.initialize()
        await session.cleanup()

    fake_registry.disconnect_all.assert_awaited_once()


@pytest.mark.asyncio
async def test_cleanup_keeps_a_sandbox_a_restart_installs_during_the_teardown():
    """A stop and restart on one worker reuse the Session and put a newer
    sandbox on it while an older cleanup awaits its teardown: that sandbox,
    its registry and the cache entry stay."""
    from harness.core.session import SessionManager

    session = Session("computer-a", MagicMock())
    old = _patch_session_init_collaborators()
    newer = _patch_session_init_collaborators()
    newer_registry = MagicMock(spec=MCPRegistry)
    newer_registry.disconnect_all = AsyncMock(return_value=None)

    async def restarted_meanwhile():
        session.sandbox = newer
        session.mcp_registry = newer_registry
        session._builtin_mcp_registry = newer_registry
        session._owns_mcp_registry = True
        session._initialized = True

    old.cleanup = AsyncMock(side_effect=restarted_meanwhile)
    session.sandbox = old
    original = SessionManager._sessions
    SessionManager._sessions = {"computer-a": session}
    try:
        await SessionManager.cleanup_session("computer-a")

        old.cleanup.assert_awaited_once()
        assert session.sandbox is newer
        assert session.mcp_registry is newer_registry
        assert session._initialized is True
        newer_registry.disconnect_all.assert_not_awaited()
        assert SessionManager._sessions == {"computer-a": session}
    finally:
        SessionManager._sessions = original


@pytest.mark.asyncio
async def test_cleanup_without_a_restart_still_evicts():
    from harness.core.session import SessionManager

    session = Session("computer-a", MagicMock())
    session.sandbox = _patch_session_init_collaborators()
    original = SessionManager._sessions
    SessionManager._sessions = {"computer-a": session}
    try:
        await SessionManager.cleanup_session("computer-a")

        assert session.sandbox is None
        assert SessionManager._sessions == {}
    finally:
        SessionManager._sessions = original


@pytest.mark.asyncio
@pytest.mark.parametrize("created", [True, False])
async def test_a_build_that_fails_after_the_create_deletes_what_it_made(created):
    """No row names the sandbox yet and the session drops it, so nothing else
    could delete it, and a cloud one would go on billing."""
    set_global_registry(_make_frozen_registry())
    sandbox = _patch_session_init_collaborators()
    sandbox.runtime = MagicMock() if created else None
    sandbox.setup_sandbox_workspace.side_effect = RuntimeError("workspace dirs failed")
    session = Session("conv-9", MagicMock())

    with patch("harness.core.session.Sandbox", return_value=sandbox):
        with pytest.raises(RuntimeError, match="workspace dirs failed"):
            await session.initialize()

    assert sandbox.cleanup.await_count == int(created)
    assert session.sandbox is None


@pytest.mark.asyncio
async def test_a_cancelled_reconnect_leaves_the_session_empty():
    """As a failed one does, so its holder's next connect builds a session from
    the machine's current settings instead of finishing this one on its own."""
    set_global_registry(_make_frozen_registry())
    sandbox = _patch_session_init_collaborators()
    sandbox.reconnect = AsyncMock(side_effect=asyncio.CancelledError)
    session = Session("conv-cancelled", MagicMock())

    with patch("harness.core.session.Sandbox", return_value=sandbox):
        with pytest.raises(asyncio.CancelledError):
            await session.initialize(sandbox_id="sandbox-1")

    assert session.sandbox is None and not session._initialized
    sandbox.cleanup.assert_not_awaited()
