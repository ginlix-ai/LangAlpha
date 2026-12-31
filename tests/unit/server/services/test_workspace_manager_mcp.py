"""Per-project MCP resolution + composite caching on a machine's session.

Covers the session-lifecycle deliverables: the session caches the resolved
composite + tool summary (reused without re-resolving), the version-delta check
piggybacks the post-cooldown read (regression #5: zero queries within cooldown),
and a config-version delta triggers a re-resolve + BACKGROUND discovery that is
never awaited inline and never under the machine lock.

The session, the locks and the cooldown are the computer's, so every cache key
here is a computer id and every entry point takes a ``ComputerBinding``.
"""

import asyncio
import hashlib
import uuid
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from contextlib import asynccontextmanager, contextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from harness.config.core import DaytonaConfig

from harness.core.sandbox.asset_gate import AssetGate
from src.server.models.computer import ComputerStatus

from src.server.services.computer_manager import ComputerBinding, MachineTarget
from src.server.services.egress.session_binding import RelayBind
from src.server.services.workspace_manager import WorkspaceManager
from tests.computer_manager_patch import cm_patch
from tests.unit.server.mcp_builders import resolved_mcp
from tests.unit.server.services.conftest import _patch_identity, _patch_machine_bind
from tests.unit.sandbox_call_fakes import with_call_helpers

_NOT_SSH = MachineTarget(kind="daytona")


@pytest.fixture(autouse=True)
def _stub_sibling_restore_flags():
    """A recreate flags its siblings' restores pending, a row write these
    pool-less tests would see raise."""
    with patch(
        "src.server.services.computer_manager._provisioning.flag_sibling_restores_pending",
        new=AsyncMock(return_value=0),
    ):
        yield


def _make_config():
    config = MagicMock()
    config.to_core_config.return_value = MagicMock()
    core_sandbox = config.to_core_config.return_value.sandbox
    core_sandbox.settings_for.side_effect = lambda kind: getattr(core_sandbox, kind)
    config.daytona = MagicMock(api_key="k", base_url="https://daytona.test")
    config.sandbox = MagicMock(provider="daytona")
    config.filesystem = MagicMock(working_directory="/home/workspace")
    config.skills = MagicMock(enabled=False)
    config.mcp = MagicMock(tool_exposure_mode="summary")
    return config


def _make_workspace(workspace_id, *, status="running", mcp_config_version=0, **kw):
    now = datetime.now(timezone.utc)
    data = {
        "workspace_id": workspace_id,
        "user_id": "user-1",
        "name": "WS",
        "description": None,
        "sandbox_id": "sb-1",
        "status": status,
        "mode": "ptc",
        "sort_order": 0,
        "created_at": now,
        "updated_at": now,
        "last_activity_at": now,
        "mcp_config_version": mcp_config_version,
    }
    data.update(kw)
    return data


def _make_computer(
    computer_id, *, status="running", resource_tier="max", provider_ref="sb-1"
):
    return {
        "computer_id": computer_id,
        "user_id": "user-1",
        "kind": "daytona",
        "status": status,
        "resource_tier": resource_tier,
        "provider_ref": provider_ref,
        "is_always_on": False,
    }


def _make_binding(workspace_id, computer_id, *, provider_ref="sb-1", **kw):
    """Which machine the project is on, as every entry point below takes it.

    ``provider_ref`` defaults to _make_workspace's sandbox_id, so the machine
    and the project shadow agree unless a test says otherwise.
    """
    kw.setdefault("kind", "daytona")
    return ComputerBinding(
        workspace_id=workspace_id,
        computer_id=computer_id,
        provider_ref=provider_ref,
        **kw,
    )


def _make_session(*, version=None, summary=None, config_owner="ws"):
    session = MagicMock()
    session.conversation_id = "ws"
    session._initialized = True
    session.config = MagicMock()
    session.config.mcp = MagicMock(servers=[])
    session.sandbox = MagicMock()
    # Must match _make_workspace's sandbox_id: every cached return validates the
    # session's binding against the row before handing it out.
    session.sandbox.sandbox_id = "sb-1"
    session.sandbox.assets = AssetGate()
    session.sandbox.is_ready = MagicMock(return_value=True)
    session.sandbox.has_failed = MagicMock(return_value=False)
    session.sandbox.ensure_sandbox_ready = AsyncMock()
    session.sandbox.config = MagicMock()
    session.sandbox.config.mcp = MagicMock(servers=[])
    session.mcp_registry = MagicMock()
    session._builtin_mcp_registry = session.mcp_registry
    # No reconnect has replaced the global snapshot, so it is the borrowed one.
    session.refresh_builtin_registry = MagicMock(
        side_effect=lambda: session._builtin_mcp_registry
    )
    session.mcp_tool_summary = summary
    session.mcp_config_version = version
    # Whose composite the version belongs to. A MagicMock default would read as
    # a foreign workspace and defeat every skip this file asserts.
    session.mcp_config_workspace_id = config_owner
    session.egress_binding = None
    return session


def _srv(name, *, source="user", oauth_connection_id=None):
    """A stand-in server config (MagicMock: only the read fields matter)."""
    server = MagicMock()
    server.name = name
    server.source = source
    server.oauth_connection_id = oauth_connection_id
    return server


def _resolved(version, servers=None):
    """A real ResolvedMCP whose ``servers`` are active user entries."""
    return resolved_mcp(version=version, inherited=list(servers or []))


def _patch_certify():
    """Provisioning certifies the platform secret before any row names the sandbox."""
    return patch(
        "src.server.services.platform_secret_rollout.certify_platform_secrets",
        new=AsyncMock(return_value=0),
    )


@contextmanager
def _patch_computer_for_workspace(computer, *, moving=False):
    """Stub the lookups the proactive-apply path makes: the machine, for the
    cooldown, and whether a move holds the workspace."""
    with (
        patch(
            "src.server.services.computer_manager._mcp.get_computer_for_workspace",
            new=AsyncMock(return_value=computer),
        ),
        patch(
            "src.server.services.computer_manager._mcp.workspace_is_moving",
            new=AsyncMock(return_value=moving),
        ),
    ):
        yield


# ---------------------------------------------------------------------------
# Regression #5 — warm acquire within cooldown issues no workspace query
# ---------------------------------------------------------------------------


_SPEC = "src.server.services.computer_manager._spec"

class TestWarmCooldownNoQuery:
    def setup_method(self):
        WorkspaceManager.reset_instance()

    def teardown_method(self):
        WorkspaceManager.reset_instance()

    @pytest.mark.asyncio
    @cm_patch("db_get_workspace", new_callable=AsyncMock)
    async def test_warm_cooldown_reads_identity_only(self, mock_get_ws):
        """A ready cached session inside the 30s cooldown returns after exactly one
        narrow ``status, sandbox_id`` read — never the full row.

        The identity read is not optional: workers are spawn-isolated, so a
        cached handle can name a sandbox Postgres has already replaced and every
        warm path returns without consulting the row. What the hot path must
        keep avoiding is ``db_get_workspace``, which drags the JSONB ``config``
        and ``artifacts`` columns along with it.
        """
        wm = WorkspaceManager.get_instance(config=_make_config())
        ws_id = str(uuid.uuid4())
        computer_id = str(uuid.uuid4())
        binding = _make_binding(ws_id, computer_id)
        wm.resolve_binding = AsyncMock(return_value=binding)
        wm._ensure_project_attached = AsyncMock()
        # The composite has to be this project's own; a sibling's is never
        # handed out warm, cooldown or not.
        session = _make_session(version=0, summary="cached", config_owner=ws_id)
        wm._machine(computer_id).session = session
        wm._record_sync(computer_id)  # cooldown active

        identity = AsyncMock(return_value={"status": "running", "sandbox_id": "sb-1"})
        # resolve must NOT be called within cooldown.
        with (
            patch(
                "src.server.services.mcp_config.resolve_mcp_config",
                new_callable=AsyncMock,
            ) as mock_resolve,
            cm_patch(
                "db_get_workspace_identity",
                identity,
            ),
        ):
            result = await wm.get_session_for_workspace(ws_id, user_id="user-1")

        assert result is session
        identity.assert_awaited_once_with(ws_id)
        mock_get_ws.assert_not_awaited()
        mock_resolve.assert_not_awaited()

    @pytest.mark.asyncio
    @cm_patch("db_get_workspace", new_callable=AsyncMock)
    # Only _lifecycle binds the status write now, so it is a dotted-path patch.
    @patch(
        "src.server.services.computer_manager._lifecycle.update_workspace_status",
        new_callable=AsyncMock,
    )
    @cm_patch("update_workspace_activity", new_callable=AsyncMock)
    async def test_a_superseded_resolve_gets_past_the_cooldown(
        self, mock_activity, mock_status, mock_get_ws
    ):
        """The withheld version stamp only closes the loop if something reads it.

        A superseded resolve clears ``mcp_config_version`` so the next acquire
        re-resolves, but the version is read on the slow path and the cooldown
        returns before it. So the stamp alone bought nothing: for a full cooldown
        the session kept serving a composite built from grants a newer resolve
        had already replaced -- the declined tools' wrappers and docs among them.
        """
        wm = WorkspaceManager.get_instance(config=_make_config())
        ws_id = str(uuid.uuid4())
        computer_id = str(uuid.uuid4())
        binding = _make_binding(ws_id, computer_id)
        wm.resolve_binding = AsyncMock(return_value=binding)
        wm._ensure_project_attached = AsyncMock()
        session = _make_session(version=None, summary="stale")
        wm._machine(computer_id).session = session
        wm._record_sync(computer_id)  # cooldown active
        # The mark rides the machine, the way the cooldown it has to bypass does.
        wm._machine(computer_id).resolve_superseded.add(ws_id)

        workspace = _make_workspace(ws_id, mcp_config_version=5)
        mock_get_ws.return_value = workspace
        wm._apply_session_platform_secret = AsyncMock()
        wm._sync_sandbox_assets = AsyncMock()
        wm._maybe_restore_files = AsyncMock()

        with (
            patch(
                "src.server.services.mcp_config.resolve_mcp_config",
                new_callable=AsyncMock,
                return_value=_resolved(5),
            ) as mock_resolve,
            patch(
                "src.server.services.computer_manager._mcp.sync_egress_relay",
                new=AsyncMock(return_value=RelayBind.APPLIED),
            ),
            patch(
                "harness.core.mcp_registry.build_composite_registry",
                return_value=MagicMock(),
            ),
            patch(
                "harness.agent.prompts.formatter.build_tool_summary_from_registry",
                return_value="NEW",
            ),
            _patch_identity(workspace),
        ):
            await wm.get_session_for_workspace(ws_id, user_id="user-1")

        mock_resolve.assert_awaited_once()
        assert session.mcp_config_version == 5
        # Spent, not held: the mark exists to get one acquire to the version
        # read, and the resolve it forced either succeeded or re-marked.
        assert not wm._machine(computer_id).resolve_superseded


class TestWarmSessionOnAMachineThatIsAway:
    """A cached session does not change when its machine goes to sleep, so a
    warm acquire must ask whether the machine's tunnel is up before handing
    it out, and fail as a dial through the gateway would."""

    def setup_method(self):
        WorkspaceManager.reset_instance()

    def teardown_method(self):
        WorkspaceManager.reset_instance()

    async def _acquire(self, binding, *, tunnel_down):
        wm = WorkspaceManager.get_instance(config=_make_config())
        wm.resolve_binding = AsyncMock(return_value=binding)
        wm._ensure_project_attached = AsyncMock()
        session = _make_session(version=0, summary="cached", config_owner=binding.workspace_id)
        wm._machine(binding.computer_id).session = session
        wm._record_sync(binding.computer_id)  # cooldown active
        identity = AsyncMock(
            return_value={
                "status": "running",
                "sandbox_id": "sb-1",
                "computer_status": "running",
                "provider_ref": "sb-1",
            }
        )
        with (
            patch("src.server.services.mcp_config.resolve_mcp_config", new_callable=AsyncMock),
            cm_patch("db_get_workspace_identity", identity),
            patch("src.server.services.ssh_tunnel_reach.computer_tunnel", tunnel_down),
        ):
            return session, await wm.get_session_for_workspace(
                binding.workspace_id, user_id="user-1"
            )

    @staticmethod
    def _mac(**kw):
        return _make_binding(
            str(uuid.uuid4()),
            str(uuid.uuid4()),
            kind="ssh",
            root_dir="/Users/me/langalpha",
            provider_config={"host": "mac-mini.local", "user": "me", "tunnel": "tun-1"},
            # A machine the user brought is asked about under its owner's policy.
            user_id="user-1",
            **kw,
        )

    @pytest.mark.asyncio
    async def test_a_tunnel_that_is_down_fails_the_acquire_as_a_dial_would(self):
        from harness.core.sandbox.providers.ssh_errors import SSHConnectError
        from harness.core.sandbox.providers.ssh_errors import unreachable_computer_id
        from src.server.services.runs.stream_errors import unreachable_kind

        binding = self._mac()
        tunnel_down = AsyncMock(return_value=(True, None))
        with pytest.raises(SSHConnectError) as refused:
            await self._acquire(binding, tunnel_down=tunnel_down)

        tunnel_down.assert_awaited_once_with(binding.computer_id, "tun-1")
        assert unreachable_kind(refused.value) == {
            "error_kind": "computer_unreachable",
            "error_code": "not_connected",
        }
        assert unreachable_computer_id(refused.value) == binding.computer_id

    @pytest.mark.asyncio
    async def test_a_machine_that_is_connected_pays_one_read(self):
        binding = self._mac()
        tunnel_down = AsyncMock(return_value=(False, None))
        session, result = await self._acquire(binding, tunnel_down=tunnel_down)

        assert result is session
        tunnel_down.assert_awaited_once_with(binding.computer_id, "tun-1")

    @pytest.mark.asyncio
    async def test_a_cloud_computer_pays_no_read(self):
        binding = _make_binding(str(uuid.uuid4()), str(uuid.uuid4()))
        tunnel_down = AsyncMock(return_value=(True, None))
        session, result = await self._acquire(binding, tunnel_down=tunnel_down)

        assert result is session
        tunnel_down.assert_not_awaited()


# ---------------------------------------------------------------------------
# Session caches registry + summary; second acquire reuses without re-resolve
# ---------------------------------------------------------------------------


class TestSessionCachesMcp:
    def setup_method(self):
        WorkspaceManager.reset_instance()

    def teardown_method(self):
        WorkspaceManager.reset_instance()

    @pytest.mark.asyncio
    async def test_apply_session_mcp_skips_when_current(self):
        """Same version + an installed summary ⇒ _apply_session_mcp returns None
        and never resolves (zero extra reads on an unchanged-config sync)."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=3, summary="already")

        with patch(
            "src.server.services.mcp_config.resolve_mcp_config",
            new_callable=AsyncMock,
        ) as mock_resolve:
            out = await wm._apply_session_mcp(
                _make_binding("ws", "computer-1"), "user-1", session, ws_version=3
            )

        assert out is None
        mock_resolve.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_siblings_version_is_not_this_workspaces_version(self):
        """Config versions are per workspace and both start at zero.

        Siblings share one session on a computer, so a number match alone would
        let whoever resolved first define the tool set for the rest.
        """
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=3, summary="already", config_owner="ws-a")
        resolved = _resolved(3)

        with (
            patch(
                "src.server.services.mcp_config.resolve_mcp_config",
                new_callable=AsyncMock,
                return_value=resolved,
            ) as mock_resolve,
            patch(
                "src.server.services.computer_manager._mcp.sync_egress_relay",
                new=AsyncMock(return_value=RelayBind.APPLIED),
            ),
            patch(
                "harness.core.mcp_registry.build_composite_registry",
                return_value=MagicMock(),
            ),
            patch(
                "harness.agent.prompts.formatter.build_tool_summary_from_registry",
                return_value="SUMMARY",
            ),
        ):
            out = await wm._apply_session_mcp(
                _make_binding("ws-b", "computer-1"), "user-1", session, ws_version=3
            )

        assert out is resolved
        mock_resolve.assert_awaited_once()
        assert session.mcp_config_workspace_id == "ws-b"

    @pytest.mark.asyncio
    async def test_a_renewed_relay_token_keeps_a_view_stored_meanwhile(self):
        """The renewal awaits, and a background discovery may land in between."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=2, summary="old")
        session.mcp_config_workspace_id = "ws"
        wm._machine("computer-1").session = session
        old = wm._freeze_tool_view("computer-1", "ws", session)
        renewed = object()

        async def remint(_workspace_id, _computer_id, relay_session):
            wm._store_tool_view("computer-1", replace(old, mcp_tool_summary="new"))
            relay_session.egress_binding = renewed

        with patch(
            "src.server.services.computer_manager._mcp.maybe_remint_egress_jwt", new=remint
        ):
            await wm._apply_session_mcp(
                _make_binding("ws", "computer-1"), "user-1", session, ws_version=2
            )

        view = wm._workspace_tool_view("computer-1", "ws", session)
        assert (view.mcp_tool_summary, view.egress_binding) == ("new", renewed)

    @pytest.mark.asyncio
    async def test_alternating_siblings_reuse_their_own_composites(self):
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=None, summary=None, config_owner=None)
        session.computer_id = "computer-1"
        registries = [MagicMock(name="registry-a"), MagicMock(name="registry-b")]
        resolved = [_resolved(4), _resolved(7)]

        with (
            patch(
                "src.server.services.mcp_config.resolve_mcp_config",
                new=AsyncMock(side_effect=resolved),
            ) as resolve,
            patch(
                "src.server.services.computer_manager._mcp.sync_egress_relay",
                new=AsyncMock(return_value=RelayBind.APPLIED),
            ),
            patch(
                "src.server.services.computer_manager._mcp.maybe_remint_egress_jwt",
                new=AsyncMock(),
            ),
            patch(
                "harness.core.mcp_registry.build_composite_registry",
                side_effect=registries,
            ),
            patch(
                "harness.agent.prompts.formatter.build_tool_summary_from_registry",
                side_effect=["A", "B"],
            ),
        ):
            for workspace_id, version in (
                ("ws-a", 4),
                ("ws-b", 7),
                ("ws-a", 4),
                ("ws-b", 7),
            ):
                await wm._apply_session_mcp(
                    _make_binding(workspace_id, "computer-1"),
                    "user-1",
                    session,
                    ws_version=version,
                )

        assert resolve.await_count == 2
        assert wm.tool_view(session, "ws-a").mcp_registry is registries[0]
        assert wm.tool_view(session, "ws-b").mcp_registry is registries[1]

    @pytest.mark.asyncio
    async def test_apply_session_mcp_resolves_and_caches(self):
        """First apply resolves, installs the composite, and stamps version +
        summary on the session."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=None, summary=None)
        resolved = _resolved(2)

        composite = MagicMock()
        with (
            patch(
                "src.server.services.mcp_config.resolve_mcp_config",
                new_callable=AsyncMock,
                return_value=resolved,
            ) as mock_resolve,
            patch(
                "src.server.services.computer_manager._mcp.sync_egress_relay",
                new=AsyncMock(return_value=RelayBind.APPLIED),
            ),
            patch(
                "harness.core.mcp_registry.build_composite_registry",
                return_value=composite,
            ),
            patch(
                "harness.agent.prompts.formatter.build_tool_summary_from_registry",
                return_value="SUMMARY",
            ),
        ):
            out = await wm._apply_session_mcp(
                _make_binding("ws", "computer-1"), "user-1", session, ws_version=2
            )

        assert out is resolved
        mock_resolve.assert_awaited_once()
        assert session.mcp_registry is composite
        assert session.sandbox.mcp_registry is composite
        assert session.mcp_tool_summary == "SUMMARY"
        assert session.mcp_config_version == 2
        assert session.mcp_config_workspace_id == "ws"

    @pytest.mark.asyncio
    async def test_phase2_waiter_installs_its_own_workspace_view(self):
        wm = WorkspaceManager.get_instance(config=_make_config())
        computer_id = str(uuid.uuid4())
        workspace_a = str(uuid.uuid4())
        workspace_b = str(uuid.uuid4())
        bindings = {
            workspace_a: _make_binding(workspace_a, computer_id),
            workspace_b: _make_binding(workspace_b, computer_id),
        }
        rows = {
            workspace_a: _make_workspace(workspace_a, mcp_config_version=1),
            workspace_b: _make_workspace(workspace_b, mcp_config_version=1),
        }
        session = _make_session(version=None, summary=None, config_owner=None)
        session.computer_id = computer_id
        wm._machine(computer_id).session = session
        wm.resolve_binding = AsyncMock(
            side_effect=lambda workspace_id: bindings[workspace_id]
        )
        wm._ensure_project_attached = AsyncMock()
        wm._apply_session_platform_secret = AsyncMock()
        wm._sync_sandbox_assets = AsyncMock()
        wm._servers_needing_discovery = MagicMock(return_value=[])

        owner_started = asyncio.Event()
        release_owner = asyncio.Event()
        registries = {
            workspace_a: MagicMock(name="registry-a"),
            workspace_b: MagicMock(name="registry-b"),
        }

        async def apply(binding, _user_id, active_session, *, ws_version):
            if binding.workspace_id == workspace_a:
                owner_started.set()
                await release_owner.wait()
            active_session.mcp_config_workspace_id = binding.workspace_id
            active_session.mcp_config_version = ws_version
            active_session.mcp_registry = registries[binding.workspace_id]
            active_session.mcp_tool_summary = f"summary-{binding.workspace_id}"
            active_session.direct_mcp_tools = {}
            return _resolved(ws_version or 0)

        wm._apply_session_mcp = AsyncMock(side_effect=apply)

        async def workspace_row(workspace_id):
            return rows[workspace_id]

        identity = AsyncMock(
            side_effect=lambda workspace_id: {
                "status": "running",
                "sandbox_id": rows[workspace_id]["sandbox_id"],
            }
        )
        with (
            cm_patch("db_get_workspace", AsyncMock(side_effect=workspace_row)),
            cm_patch("db_get_workspace_identity", identity),
        ):
            owner = asyncio.create_task(
                wm.get_session_for_workspace(workspace_a, user_id="user-1")
            )
            await owner_started.wait()
            waiter = asyncio.create_task(
                wm.get_session_for_workspace(workspace_b, user_id="user-1")
            )
            await asyncio.sleep(0)
            release_owner.set()
            await asyncio.gather(owner, waiter)

        view_b = wm.tool_view(session, workspace_b)
        assert view_b.mcp_registry is registries[workspace_b]

    @pytest.mark.asyncio
    async def test_a_superseded_resolve_publishes_nothing(self):
        """A resolve a newer version has overtaken must not reach the sandbox.

        Everything derived from it is stale by the same amount, including the
        tool set the wrappers and per-tool docs come from. Reporting no change
        keeps asset sync from running, and withholding the workspace entry
        forces a re-resolve without changing a sibling's view.
        """
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=None, summary=None)
        resolved = _resolved(2)
        computer_id = "computer-1"

        composite = MagicMock()
        with (
            patch(
                "src.server.services.mcp_config.resolve_mcp_config",
                new_callable=AsyncMock,
                return_value=resolved,
            ),
            patch(
                "src.server.services.computer_manager._mcp.sync_egress_relay",
                new=AsyncMock(return_value=RelayBind.SUPERSEDED),
            ),
            patch(
                "harness.core.mcp_registry.build_composite_registry",
                return_value=composite,
            ),
            patch(
                "harness.agent.prompts.formatter.build_tool_summary_from_registry",
                return_value="SUMMARY",
            ),
        ):
            out = await wm._apply_session_mcp(
                _make_binding("ws", computer_id), "user-1", session, ws_version=2
            )

        # None is what the callers read as "nothing changed", and it is the only
        # thing standing between a stale composite and the asset sync.
        assert out is None
        assert session.mcp_config_version is None
        assert session.mcp_registry is session._builtin_mcp_registry
        view = wm._workspace_tool_view(computer_id, "ws", session)
        assert view is not None
        assert view.mcp_registry is session._builtin_mcp_registry
        assert view.mcp_config_version is None
        # The stamp is read on the slow path only, so the mark is what carries
        # the next acquire past the sync cooldown far enough to read it. The
        # cooldown is the machine's, so the mark is too.
        assert wm._machine(computer_id).resolve_superseded == {"ws"}

    @pytest.mark.asyncio
    async def test_apply_session_mcp_withholds_the_stamp_on_a_refused_push(self):
        """A refused relay-credential push must not be stamped as applied:
        nothing else re-pushes the file, so the version stays None (the
        busted-stamp idiom) and the next acquire re-resolves and retries.
        The composite still installs — non-OAuth tools stay live."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=None, summary=None)
        resolved = _resolved(2)

        composite = MagicMock()
        with (
            patch(
                "src.server.services.mcp_config.resolve_mcp_config",
                new_callable=AsyncMock,
                return_value=resolved,
            ),
            patch(
                "src.server.services.computer_manager._mcp.sync_egress_relay",
                new=AsyncMock(return_value=RelayBind.REFUSED),
            ),
            patch(
                "harness.core.mcp_registry.build_composite_registry",
                return_value=composite,
            ),
            patch(
                "harness.agent.prompts.formatter.build_tool_summary_from_registry",
                return_value="SUMMARY",
            ),
        ):
            out = await wm._apply_session_mcp(
                _make_binding("ws", "computer-1"), "user-1", session, ws_version=2
            )

        assert out is resolved
        assert session.mcp_registry is composite
        assert session.mcp_tool_summary == "SUMMARY"
        assert session.mcp_config_version is None

    @pytest.mark.asyncio
    async def test_apply_session_mcp_withholds_the_stamp_when_the_sync_raises(self):
        """The swallowed-exception path is a failed publication too — it must
        leave the same retry signal as an explicit refusal."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=None, summary=None)
        resolved = _resolved(2)

        with (
            patch(
                "src.server.services.mcp_config.resolve_mcp_config",
                new_callable=AsyncMock,
                return_value=resolved,
            ),
            patch(
                "src.server.services.computer_manager._mcp.sync_egress_relay",
                new=AsyncMock(side_effect=RuntimeError("relay down")),
            ),
            patch(
                "harness.core.mcp_registry.build_composite_registry",
                return_value=MagicMock(),
            ),
            patch(
                "harness.agent.prompts.formatter.build_tool_summary_from_registry",
                return_value="SUMMARY",
            ),
        ):
            out = await wm._apply_session_mcp(
                _make_binding("ws", "computer-1"), "user-1", session, ws_version=2
            )

        assert out is resolved
        assert session.mcp_config_version is None

    @pytest.mark.asyncio
    async def test_install_composite_builds_from_builtin_not_prior_composite(self):
        """A re-resolve must build from the BUILTIN registry, never a prior
        composite (no composite-of-composite)."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        builtin = MagicMock(name="builtin")
        prior_composite = MagicMock(name="prior")
        session = _make_session(version=1, summary="old")
        session._builtin_mcp_registry = builtin
        session.mcp_registry = prior_composite  # simulate a prior swap

        resolved = _resolved(2)
        captured = {}

        def fake_build(reg, user_servers, schemas, disabled=frozenset()):
            captured["reg"] = reg
            return MagicMock(name="new_composite")

        with (
            patch(
                "harness.core.mcp_registry.build_composite_registry",
                side_effect=fake_build,
            ),
            patch(
                "harness.agent.prompts.formatter.build_tool_summary_from_registry",
                return_value="S",
            ),
        ):
            await wm._install_session_composite(session, resolved, workspace_id="ws")

        assert captured["reg"] is builtin

    @pytest.mark.asyncio
    async def test_composite_prefers_the_user_tier_for_inherited_servers(self):
        """A workspace snapshot of an inherited server is OAuth-blind and can
        outlive a disconnect/reconnect; the host-side user snapshot is purged
        and refreshed with the connection. The agent lane must serve the user
        tier — the same precedence the effective-list API already used."""
        from harness.config.core import MCPServerConfig
        from src.server.services.mcp_discovery import mcp_discovery_fingerprint

        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=1, summary="old")
        inherited = MCPServerConfig(
            name="robinhood",
            transport="http",
            url="https://api.example.test/mcp",
            source="user",
        )
        resolved = resolved_mcp(version=2, inherited=[inherited])

        def _row(tool_name):
            return {
                "server_name": "robinhood",
                "status": "ok",
                "config_hash": mcp_discovery_fingerprint(inherited),
                "tools": [{"name": tool_name}],
            }

        captured = {}

        def fake_build(reg, servers, schemas, disabled=frozenset()):
            captured["schemas"] = schemas
            return MagicMock()

        with (
            patch(
                "src.server.database.mcp_tool_schemas.get_tool_schemas",
                new=AsyncMock(return_value=[_row("stale_in_sandbox")]),
            ),
            patch(
                "src.server.database.mcp_tool_schemas.get_user_tool_schemas",
                new=AsyncMock(return_value=[_row("fresh_host_side")]),
            ),
            patch(
                "harness.core.mcp_registry.build_composite_registry",
                side_effect=fake_build,
            ),
            patch(
                "harness.agent.prompts.formatter.build_tool_summary_from_registry",
                return_value="S",
            ),
        ):
            await wm._install_session_composite(
                session, resolved, user_id="user-1", workspace_id="ws"
            )

        assert [t["name"] for t in captured["schemas"]["robinhood"]] == [
            "fresh_host_side"
        ]

    @pytest.mark.asyncio
    async def test_homes_stand_in_reads_and_writes_homes_tool_snapshots(self):
        """A stdio server of Home's, seen first in a turn on Home's stand-in,
        is served from the snapshot Home's turns already wrote, and what the
        stand-in discovers is written where Home's turns read it."""
        from harness.config.core import MCPServerConfig
        from src.server.database.home_workspace import (
            get_home_stand_in_id,
            get_home_workspace_id,
        )
        from src.server.services.mcp_discovery import mcp_discovery_fingerprint

        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=1, summary="old")
        server = MCPServerConfig(
            name="notes", transport="stdio", command="notes-mcp", source="user"
        )
        home, stand_in = get_home_workspace_id("user-1"), get_home_stand_in_id("user-1")
        rows = {
            home: [
                {
                    "server_name": "notes",
                    "status": "ok",
                    "config_hash": mcp_discovery_fingerprint(server),
                    "tools": [{"name": "find_note"}],
                }
            ]
        }
        captured = {}

        def fake_build(reg, servers, schemas, disabled=frozenset()):
            captured["schemas"] = schemas
            return MagicMock()

        with (
            patch(
                "src.server.database.mcp_tool_schemas.get_tool_schemas",
                new=AsyncMock(side_effect=lambda ws: rows.get(ws, [])),
            ),
            # Only a server whose OAuth runs host-side has a user-tier snapshot.
            patch(
                "src.server.database.mcp_tool_schemas.get_user_tool_schemas",
                new=AsyncMock(return_value=[]),
            ),
            patch("harness.core.mcp_registry.build_composite_registry", side_effect=fake_build),
            patch(
                "harness.agent.prompts.formatter.build_tool_summary_from_registry",
                return_value="S",
            ),
        ):
            await wm._install_session_composite(
                session,
                resolved_mcp(version=2, inherited=[server]),
                user_id="user-1",
                workspace_id=stand_in,
            )
        assert [t["name"] for t in captured["schemas"]["notes"]] == ["find_note"]

        computer_id = str(uuid.uuid4())
        wm._machine(computer_id).session = session
        discover = AsyncMock(return_value=[])
        with patch("src.server.services.mcp_discovery.discover_and_cache", new=discover):
            wm._kick_mcp_discovery(
                _make_binding(stand_in, computer_id), "user-1", session, [server], 2
            )
            await next(iter(wm._mcp_discovery_tasks))
        assert discover.await_args.args[0] == home


# ---------------------------------------------------------------------------
# Version-delta on the post-cooldown read → re-resolve + background discovery
# ---------------------------------------------------------------------------


class TestVersionDeltaBackgroundDiscovery:
    def setup_method(self):
        WorkspaceManager.reset_instance()

    def teardown_method(self):
        WorkspaceManager.reset_instance()

    @pytest.mark.asyncio
    async def test_kick_discovery_is_background_not_awaited(self):
        """_kick_mcp_discovery schedules a task and returns immediately — the
        slow discovery+sync never runs inline on the caller's coroutine."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=2, summary="s")
        computer_id = str(uuid.uuid4())
        # The session must be the live one for the machine, else the liveness
        # re-check short-circuits discovery (see _cancel/_session_live).
        wm._machine(computer_id).session = session

        started = asyncio.Event()
        release = asyncio.Event()

        async def slow_discover(*a, **k):
            started.set()
            await release.wait()
            return []

        server = MagicMock()
        server.name = "alpha"
        with patch(
            "src.server.services.mcp_discovery.discover_and_cache",
            new=AsyncMock(side_effect=slow_discover),
        ):
            wm._kick_mcp_discovery(
                _make_binding("ws", computer_id), "user-1", session, [server], 2
            )
            # The call returned synchronously; the discovery has not finished.
            assert len(wm._mcp_discovery_tasks) == 1
            # Let the background task start, then confirm it's still pending.
            await started.wait()
            task = next(iter(wm._mcp_discovery_tasks))
            assert not task.done()
            release.set()
            await task  # drain for clean teardown

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("live_version", "installed"),
        [(3, True), (4, False)],
        ids=["its-own-bump", "someone-edited-too"],
    )
    async def test_a_changed_list_installs_over_its_own_bump_only(
        self, live_version, installed
    ):
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=2, summary="s")
        computer_id = str(uuid.uuid4())
        wm._machine(computer_id).session = session
        wm._freeze_tool_view(computer_id, "ws", session)
        server = _srv("alpha")
        rows = [{"status": "ok", "version_bumped": True}, {"status": "ok"}]
        with (
            patch(
                "src.server.services.mcp_discovery.discover_and_cache",
                new=AsyncMock(return_value=rows),
            ),
            patch(
                "src.server.services.mcp_config.resolve_mcp_config",
                new=AsyncMock(return_value=_resolved(live_version)),
            ),
            patch.object(wm, "_sync_project_assets", new=AsyncMock()) as sync,
        ):
            wm._kick_mcp_discovery(
                _make_binding("ws", computer_id), "user-1", session, [server], 2
            )
            await next(iter(wm._mcp_discovery_tasks))

        assert sync.await_count == int(installed)
        view = wm._workspace_tool_view(computer_id, "ws", session)
        assert view.mcp_config_version == (3 if installed else 2)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("synced", "owed_before", "owed_after"),
        [(object(), False, False), (None, False, True), (object(), True, True)],
        ids=["uploaded", "failed", "more-was-owed"],
    )
    async def test_an_upload_that_fails_is_owed_to_the_next_acquire(
        self, synced, owed_before, owed_after
    ):
        """The view is stored before the upload, so its version alone would
        tell the next acquire that nothing is left to do."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=2, summary="s")
        computer_id = str(uuid.uuid4())
        wm._machine(computer_id).session = session
        wm._freeze_tool_view(computer_id, "ws", session)
        if owed_before:
            wm._machine(computer_id).sync_owed["ws"] = object()
        with (
            patch(
                "src.server.services.mcp_discovery.discover_and_cache",
                new=AsyncMock(return_value=[{"status": "ok"}]),
            ),
            patch(
                "src.server.services.mcp_config.resolve_mcp_config",
                new=AsyncMock(return_value=_resolved(2)),
            ),
            patch.object(wm, "_sync_project_assets", new=AsyncMock(return_value=synced)),
        ):
            wm._kick_mcp_discovery(
                _make_binding("ws", computer_id), "user-1", session, [_srv("alpha")], 2
            )
            await next(iter(wm._mcp_discovery_tasks))
        assert wm._sync_owed(computer_id, "ws") is owed_after

    @pytest.mark.asyncio
    async def test_an_older_sync_that_ends_meanwhile_settles_only_itself(self):
        """It read the view before this one was stored, so what it uploaded
        says nothing of this upload, which then fails."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=2, summary="s")
        computer_id = str(uuid.uuid4())
        binding = _make_binding("ws", computer_id)
        wm._machine(computer_id).session = session
        wm._freeze_tool_view(computer_id, "ws", session)
        ours_began, older_done = asyncio.Event(), asyncio.Event()

        async def older_sync(*a, **k):
            await ours_began.wait()
            return object()

        async def our_sync(*a, **k):
            ours_began.set()
            await older_done.wait()

        with (
            patch(
                "src.server.services.mcp_discovery.discover_and_cache",
                new=AsyncMock(return_value=[{"status": "ok"}]),
            ),
            patch(
                "src.server.services.mcp_config.resolve_mcp_config",
                new=AsyncMock(return_value=_resolved(2)),
            ),
            patch.object(wm, "_sync_sandbox_assets", new=older_sync),
            patch.object(wm, "_sync_project_assets", new=our_sync),
        ):
            older = asyncio.create_task(
                wm._sync_or_catch_up(
                    binding, "user-1", session, later=False, what="warm", link_source=None
                )
            )
            await asyncio.sleep(0)
            wm._kick_mcp_discovery(binding, "user-1", session, [_srv("alpha")], 2)
            await older
            older_done.set()
            await next(iter(wm._mcp_discovery_tasks))
        assert wm._sync_owed(computer_id, "ws")

    @pytest.mark.asyncio
    async def test_kick_discovery_noop_when_no_servers(self):
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session()
        wm._kick_mcp_discovery(
            _make_binding("ws", "computer-1"), "user-1", session, [], 2
        )
        assert len(wm._mcp_discovery_tasks) == 0

    @pytest.mark.asyncio
    async def test_kick_discovery_short_circuits_when_session_not_live(self):
        """If the session was evicted (stopped/deleted) before the task runs,
        discovery short-circuits and never calls discover_and_cache."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=2, summary="s")
        # Session is NOT registered as the live session for the machine.
        server = MagicMock()
        server.name = "alpha"
        mock_discover = AsyncMock(return_value=[])
        with patch(
            "src.server.services.mcp_discovery.discover_and_cache",
            new=mock_discover,
        ):
            wm._kick_mcp_discovery(
                _make_binding("ws", "computer-1"), "user-1", session, [server], 2
            )
            task = next(iter(wm._mcp_discovery_tasks))
            await task
        mock_discover.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_cancel_mcp_discovery_cancels_in_flight_task(self):
        """_cancel_mcp_discovery cancels a machine's in-flight discovery task
        and prunes the per-machine map (used by stop/delete)."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=2, summary="s")
        computer_id = str(uuid.uuid4())
        wm._machine(computer_id).session = session

        started = asyncio.Event()
        release = asyncio.Event()

        async def slow_discover(*a, **k):
            started.set()
            await release.wait()
            return []

        server = MagicMock()
        server.name = "alpha"
        with patch(
            "src.server.services.mcp_discovery.discover_and_cache",
            new=AsyncMock(side_effect=slow_discover),
        ):
            wm._kick_mcp_discovery(
                _make_binding("ws", computer_id), "user-1", session, [server], 2
            )
            await started.wait()
            task = next(iter(wm._machine(computer_id).discovery_tasks))

            wm._cancel_mcp_discovery(computer_id)

            with pytest.raises(asyncio.CancelledError):
                await task
            assert task.cancelled()
            # The record's task set is pruned; the global set drains via the
            # done callback.
            assert not wm._machine(computer_id).discovery_tasks
            assert task not in wm._mcp_discovery_tasks

    @pytest.mark.asyncio
    @cm_patch("db_get_workspace", new_callable=AsyncMock)
    async def test_stop_machine_cancels_discovery(self, mock_get_ws):
        """A machine stop cancels the in-flight discovery on the machine it stops.

        The sandbox goes with the computer, so every project's probe on it has
        to go too, not just the one that asked for the stop.
        """
        wm = WorkspaceManager.get_instance(config=_make_config())
        ws_id = str(uuid.uuid4())
        computer_id = str(uuid.uuid4())
        binding = _make_binding(ws_id, computer_id)
        wm.resolve_binding = AsyncMock(return_value=binding)
        mock_get_ws.return_value = _make_workspace(ws_id, status="stopped")

        async def never_returns(*a, **k):
            await asyncio.Event().wait()
            return []

        session = _make_session(version=1, summary="s")
        session.stop = AsyncMock()
        wm._machine(computer_id).session = session
        wm._machine_has_active_tasks = AsyncMock(return_value=False)
        # Winning the claim is what elects this task the one that tears down,
        # and its row is where the teardown reads the sandbox to stop.
        wm._claim_machine_for_stop = AsyncMock(
            return_value=_make_computer(computer_id, status="stopping")
        )
        wm._backup_machine_files_to_db = AsyncMock()
        wm._settle_machine_stop = AsyncMock()

        with (
            patch(
                "src.server.services.mcp_discovery.discover_and_cache",
                new=AsyncMock(side_effect=never_returns),
            ),
            patch(
                "src.server.services.computer_manager._machines.update_computer_status",
                new=AsyncMock(
                    return_value=_make_computer(computer_id, status="stopping")
                ),
            ),
        ):
            server = MagicMock()
            server.name = "alpha"
            wm._kick_mcp_discovery(binding, "user-1", session, [server], 1)
            task = next(iter(wm._machine(computer_id).discovery_tasks))
            # Give the task a tick to enter discover_and_cache.
            await asyncio.sleep(0)

            await wm._stop_machine(computer_id, workspace_id=ws_id)

            with pytest.raises(asyncio.CancelledError):
                await task
        assert not wm._machine(computer_id).discovery_tasks

    @pytest.mark.asyncio
    async def test_servers_needing_discovery_settles_on_snapshot_not_tools(self):
        """Settlement is the recorded ok-snapshot set, not the composite's tool
        count — alpha is settled even though it contributes zero tools."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session()
        session.mcp_settled_servers = {"alpha"}
        # The registry would have called alpha unsettled (zero tools) — the
        # predicate must not consult it.
        session.mcp_registry.get_all_tools = MagicMock(
            return_value={"alpha": [], "beta": []}
        )
        resolved = _resolved(2, servers=[_srv("alpha"), _srv("beta")])

        needing = wm._servers_needing_discovery(session, resolved)
        assert [s.name for s in needing] == ["beta"]

    @pytest.mark.asyncio
    async def test_a_day_old_list_is_asked_for_again_where_it_was_made(self):
        """Resolving is when a server in use is noticed to be due: a remote one
        is asked by this process, a command by the sandbox that runs it, and
        so is a remote one this process cannot reach. All keep serving what
        they had meanwhile."""
        from harness.config.core import MCPServerConfig
        from src.server.services.mcp_discovery import mcp_discovery_fingerprint

        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=1, summary="old")
        remote = MCPServerConfig(
            name="remote", transport="http", url="https://api.example.test/mcp", source="user"
        )
        nearby = MCPServerConfig(
            name="nearby", transport="http", url="http://10.0.0.5/mcp", source="user"
        )
        command = MCPServerConfig(name="command", transport="stdio", command="npx", source="user")
        fresh = MCPServerConfig(name="fresh", transport="stdio", command="uvx", source="user")
        resolved = resolved_mcp(version=2, inherited=[remote, nearby, command, fresh])

        def _row(owner, server, hours, status="ok"):
            listed = datetime.now(timezone.utc) - timedelta(hours=hours)
            return {
                owner: "owner", "server_name": server.name, "status": status, "tools": [],
                "config_hash": mcp_discovery_fingerprint(server),
                "discovered_at": listed.isoformat(),
            }

        with (
            patch(
                "src.server.database.mcp_tool_schemas.get_tool_schemas",
                new=AsyncMock(return_value=[
                    _row("workspace_id", nearby, 30),
                    _row("workspace_id", command, 30),
                    _row("workspace_id", fresh, 1),
                ]),
            ),
            patch(
                "src.server.database.mcp_tool_schemas.get_user_tool_schemas",
                new=AsyncMock(return_value=[
                    _row("user_id", remote, 30),
                    _row("user_id", nearby, 30, status="error"),
                ]),
            ),
            patch(
                "harness.core.mcp_registry.build_composite_registry", return_value=MagicMock()
            ),
            patch(
                "harness.agent.prompts.formatter.build_tool_summary_from_registry",
                return_value="S",
            ),
            patch(
                "src.server.services.mcp_oauth.discovery.schedule_catalog_discovery"
            ) as scheduled,
        ):
            view = await wm._install_session_composite(
                session, resolved, user_id="user-1", workspace_id="ws"
            )
            wm._kick_host_discovery("user-1", resolved, view)

        assert view.mcp_settled_servers == {"remote", "nearby", "command", "fresh"}
        scheduled.assert_called_once_with("user-1", "remote", reason="relist", relist=True)
        wm._workspace_tool_view = MagicMock(return_value=view)
        needing = wm._servers_needing_discovery(session, resolved, workspace_id="ws")
        assert {s.name for s in needing} == {"nearby", "command"}

    def test_a_session_kept_warm_for_a_day_resolves_again(self):
        from src.server.services.computer_manager._types import (
            _RESOLVE_AFTER_S,
            WorkspaceToolView,
        )
        from src.server.services.mcp_discovery import RELIST_AFTER_S

        view = WorkspaceToolView.from_session("ws", _make_session())
        assert not view.outdated()
        assert replace(view, resolved_at=view.resolved_at - _RESOLVE_AFTER_S).outdated()
        # Equal, a list asked for just after one look is not yet due at the next.
        assert RELIST_AFTER_S < _RESOLVE_AFTER_S

    @pytest.mark.asyncio
    async def test_an_ok_empty_snapshot_settles_discovery(self):
        """A server that legitimately advertises zero tools (or whose tools
        were all sanitized out) has an ok snapshot and must NOT re-probe on
        every acquire — its untrusted process would otherwise respawn forever."""
        from harness.config.core import MCPServerConfig
        from src.server.services.mcp_discovery import mcp_discovery_fingerprint

        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=1, summary="old")
        server = MCPServerConfig(
            name="zerotool",
            transport="stdio",
            command="npx",
            args=["-y", "zero-tool-server"],
            source="user",
        )
        resolved = resolved_mcp(version=2, inherited=[server])

        with (
            patch(
                "src.server.database.mcp_tool_schemas.get_tool_schemas",
                new=AsyncMock(
                    return_value=[
                        {
                            "server_name": "zerotool",
                            "status": "ok",
                            "config_hash": mcp_discovery_fingerprint(server),
                            "tools": [],
                        }
                    ]
                ),
            ),
            patch(
                "harness.core.mcp_registry.build_composite_registry",
                return_value=MagicMock(),
            ),
            patch(
                "harness.agent.prompts.formatter.build_tool_summary_from_registry",
                return_value="S",
            ),
        ):
            await wm._install_session_composite(session, resolved, workspace_id="ws")

        assert session.mcp_settled_servers == {"zerotool"}
        assert wm._servers_needing_discovery(session, resolved) == []

    @pytest.mark.asyncio
    async def test_an_error_snapshot_still_needs_discovery(self):
        """Error rows are not settlement — the next acquire retries them."""
        from harness.config.core import MCPServerConfig
        from src.server.services.mcp_discovery import mcp_discovery_fingerprint

        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=1, summary="old")
        server = MCPServerConfig(
            name="flaky",
            transport="stdio",
            command="npx",
            args=["-y", "flaky-server"],
            source="user",
        )
        resolved = resolved_mcp(version=2, inherited=[server])

        with (
            patch(
                "src.server.database.mcp_tool_schemas.get_tool_schemas",
                new=AsyncMock(
                    return_value=[
                        {
                            "server_name": "flaky",
                            "status": "error",
                            "config_hash": mcp_discovery_fingerprint(server),
                            "tools": [],
                        }
                    ]
                ),
            ),
            patch(
                "harness.core.mcp_registry.build_composite_registry",
                return_value=MagicMock(),
            ),
            patch(
                "harness.agent.prompts.formatter.build_tool_summary_from_registry",
                return_value="S",
            ),
        ):
            await wm._install_session_composite(session, resolved, workspace_id="ws")

        assert session.mcp_settled_servers == set()
        assert [s.name for s in wm._servers_needing_discovery(session, resolved)] == [
            "flaky"
        ]

    @pytest.mark.asyncio
    @cm_patch("db_get_workspace", new_callable=AsyncMock)
    @patch(
        "src.server.services.computer_manager._lifecycle.update_workspace_status",
        new_callable=AsyncMock,
    )
    @cm_patch("update_workspace_activity", new_callable=AsyncMock)
    async def test_version_delta_triggers_resolve_off_the_lock(
        self, mock_activity, mock_status, mock_get_ws
    ):
        """A cached ready session whose cooldown expired + version drift triggers
        a re-resolve in Phase 2 (OUTSIDE the machine lock)."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        ws_id = str(uuid.uuid4())
        computer_id = str(uuid.uuid4())
        binding = _make_binding(ws_id, computer_id)
        wm.resolve_binding = AsyncMock(return_value=binding)
        wm._ensure_project_attached = AsyncMock()
        # Session is on version 0; workspace row now says version 5.
        session = _make_session(version=0, summary="old")
        wm._machine(computer_id).session = session
        # Cooldown expired, so the slow path runs.
        wm._machine(computer_id).last_sync_at = None

        workspace = _make_workspace(ws_id, mcp_config_version=5)
        mock_get_ws.return_value = workspace

        # Assert the resolve does NOT run while the machine lock is held.
        lock_held_during_resolve = {"value": False}
        orig_apply = wm._apply_session_mcp

        async def tracking_apply(*a, **k):
            lock_held_during_resolve["value"] = wm._machine_lock(computer_id).locked()
            return await orig_apply(*a, **k)

        wm._apply_session_mcp = tracking_apply
        wm._apply_session_platform_secret = AsyncMock()
        wm._sync_sandbox_assets = AsyncMock()
        wm._maybe_restore_files = AsyncMock()

        resolved = _resolved(5)
        with (
            patch(
                "src.server.services.mcp_config.resolve_mcp_config",
                new_callable=AsyncMock,
                return_value=resolved,
            ) as mock_resolve,
            patch(
                "src.server.services.computer_manager._mcp.sync_egress_relay",
                new=AsyncMock(return_value=RelayBind.APPLIED),
            ),
            patch(
                "harness.core.mcp_registry.build_composite_registry",
                return_value=MagicMock(),
            ),
            patch(
                "harness.agent.prompts.formatter.build_tool_summary_from_registry",
                return_value="NEW",
            ),
            _patch_identity(workspace),
        ):
            await wm.get_session_for_workspace(ws_id, user_id="user-1")

        mock_resolve.assert_awaited_once()
        assert session.mcp_config_version == 5
        # Re-resolve happened OUTSIDE the lock (regression #3).
        assert lock_held_during_resolve["value"] is False
        # Wrappers re-synced after the config change.
        wm._sync_sandbox_assets.assert_awaited()


# ---------------------------------------------------------------------------
# Applied-version getter + proactive apply (front-load config to a live session)
# ---------------------------------------------------------------------------


class TestAppliedVersionAndProactiveApply:
    def setup_method(self):
        WorkspaceManager.reset_instance()

    def teardown_method(self):
        WorkspaceManager.reset_instance()

    def test_applied_version_none_without_session(self):
        """No warm session ⇒ the config isn't loaded anywhere live ⇒ None."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        assert (
            wm.get_applied_mcp_config_version(
                "ws-x", expected_sandbox_id="sb-1", target=_NOT_SSH
            )
            is None
        )

    def test_applied_version_reads_warm_session(self):
        wm = WorkspaceManager.get_instance(config=_make_config())
        # _put_session is what indexes the project onto the machine holding its
        # session; without it the getter answers None for every workspace.
        wm._put_session(
            "computer-1", _make_session(version=7, summary="s"), workspace_id="ws"
        )
        assert (
            wm.get_applied_mcp_config_version(
                "ws", expected_sandbox_id="sb-1", target=_NOT_SSH
            )
            == 7
        )

    def test_applied_version_none_when_session_holds_a_superseded_sandbox(self):
        """The version claims what a LIVE sandbox applied. A session bound to a
        replaced sandbox can only name a number no live sandbox has."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        wm._put_session(
            "computer-1", _make_session(version=7, summary="s"), workspace_id="ws"
        )
        assert (
            wm.get_applied_mcp_config_version(
                "ws", expected_sandbox_id="sb-2", target=_NOT_SSH
            )
            is None
        )

    @pytest.mark.asyncio
    async def test_proactive_apply_warms_without_ready_session(self):
        """No live session ⇒ still acquire, which warms (cold-starts) the
        sandbox. A user who just configured a server expects it to come up and
        verify regardless of whether the sandbox happened to be running."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        wm._acquire_session = AsyncMock()
        with _patch_computer_for_workspace(None):
            await wm.proactively_apply_mcp_config("ws-x", "user-1")
        wm._acquire_session.assert_awaited_once_with("ws-x", user_id="user-1")

    @pytest.mark.asyncio
    async def test_proactive_apply_clears_cooldown_and_reacquires(self):
        """A warm session ⇒ clear the 30s sync cooldown (so the re-acquire
        actually re-syncs rather than short-circuiting) and re-acquire.

        The cooldown is keyed by machine, so clearing it means resolving the
        project to its computer first.
        """
        wm = WorkspaceManager.get_instance(config=_make_config())
        computer_id = str(uuid.uuid4())
        wm._put_session(
            computer_id, _make_session(version=2, summary="s"), workspace_id="ws"
        )
        session = wm._cached_session(computer_id)
        assert session is not None
        wm._freeze_tool_view(computer_id, "ws", session)
        wm._record_sync(computer_id, "ws")
        assert wm._sync_cooldown_ok(computer_id, "ws")
        wm._acquire_session = AsyncMock()

        with _patch_computer_for_workspace(_make_computer(computer_id)):
            await wm.proactively_apply_mcp_config("ws", "user-1")

        assert not wm._sync_cooldown_ok(computer_id, "ws")
        wm._acquire_session.assert_awaited_once_with("ws", user_id="user-1")

    @pytest.mark.asyncio
    async def test_proactive_apply_leaves_a_moving_workspace_alone(self):
        """An acquire would lay again the folder a move has set aside; the
        next message applies the change wherever the move ends."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        wm._acquire_session = AsyncMock()
        with _patch_computer_for_workspace(None, moving=True):
            await wm.proactively_apply_mcp_config("ws-x", "user-1")
        wm._acquire_session.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_proactive_apply_swallows_errors(self):
        """Best-effort: a failure never propagates — it just falls back to the
        next-message apply, so a mutation response is never affected."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        computer_id = str(uuid.uuid4())
        wm._put_session(
            computer_id, _make_session(version=2, summary="s"), workspace_id="ws"
        )
        wm._acquire_session = AsyncMock(side_effect=RuntimeError("boom"))
        with _patch_computer_for_workspace(_make_computer(computer_id)):
            await wm.proactively_apply_mcp_config("ws", "user-1")  # must not raise

    @pytest.mark.asyncio
    async def test_refresh_busts_session_version_then_applies(self):
        """An out-of-band schema-cache update (manual /discover probe) has no
        version bump, so the apply path would short-circuit; refresh busts the
        session's cached version first so the re-acquire actually rebuilds."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=4, summary="cached")
        wm._put_session("computer-1", session, workspace_id="ws")
        wm._freeze_tool_view("computer-1", "ws", session)
        wm.proactively_apply_mcp_config = AsyncMock()

        await wm.refresh_session_mcp("ws", "user-1")

        view = wm._workspace_tool_view("computer-1", "ws", session)
        assert view is not None
        assert view.mcp_config_version is None
        wm.proactively_apply_mcp_config.assert_awaited_once_with("ws", "user-1")

    @pytest.mark.asyncio
    async def test_refresh_without_live_session_still_applies(self):
        wm = WorkspaceManager.get_instance(config=_make_config())
        wm.proactively_apply_mcp_config = AsyncMock()

        await wm.refresh_session_mcp("ws-x", "user-1")

        wm.proactively_apply_mcp_config.assert_awaited_once_with("ws-x", "user-1")


# ---------------------------------------------------------------------------
# Discovery kick must see the session already cached (recover/attach paths)
# ---------------------------------------------------------------------------


class TestDiscoveryKickSeesCachedSession:
    """The background discovery task's liveness gate is
    ``self._cached_session(computer_id) is session``; if the kick fires before
    the session is cached, the task exits permanently. Both _recover_sandbox
    and _attach_running_session must cache the session BEFORE the kick.
    """

    def setup_method(self):
        WorkspaceManager.reset_instance()

    def teardown_method(self):
        WorkspaceManager.reset_instance()

    @pytest.fixture(autouse=True)
    def _no_activity_stamp(self):
        """A cold attach stamps the machine's activity, a DB write."""
        with patch(
            "src.server.services.computer_manager._lifecycle.stamp_running_computer",
            AsyncMock(return_value=True),
        ):
            yield

    @staticmethod
    def _stub_provisioning(wm):
        """Everything the provision path reaches that is not the kick itself."""
        wm._workspace_folder = AsyncMock(return_value="ws")
        wm._keep_data_token = AsyncMock()
        wm._apply_session_mcp = AsyncMock(
            return_value=_resolved(1, servers=[_srv("alpha")])
        )
        wm._servers_needing_discovery = MagicMock(
            return_value=[MagicMock(name="alpha")]
        )
        wm._sync_sandbox_assets = AsyncMock()
        wm._reconcile_skills = AsyncMock()
        wm._restore_files = AsyncMock()
        wm._maybe_restore_files = AsyncMock()

    @pytest.mark.asyncio
    @cm_patch("update_workspace_activity", new_callable=AsyncMock)
    @cm_patch("SessionManager")
    async def test_recover_sandbox_caches_before_kick(
        self, mock_session_mgr, mock_activity
    ):
        """_recover_sandbox caches the session before _kick_mcp_discovery, so the
        kick's liveness check (``_cached_session(computer) is session``) passes."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        ws_id = str(uuid.uuid4())
        computer_id = str(uuid.uuid4())
        binding = _make_binding(ws_id, computer_id, resource_tier="standard")

        session = _make_session(version=1, summary="s")
        session.initialize = AsyncMock()
        session.sandbox.sandbox_id = "sb-new"
        mock_session_mgr.get_session.return_value = session

        self._stub_provisioning(wm)

        # Spy: record whether the session was already cached at kick time.
        cached_at_kick = {"value": None}

        def spy_kick(bound, *a, **k):
            cached_at_kick["value"] = wm._cached_session(bound.computer_id) is session
            # Don't actually schedule the background task.

        wm._kick_mcp_discovery = spy_kick

        with (
            _patch_certify(),
            _patch_machine_bind(_make_workspace(ws_id), computer_id=computer_id),
        ):
            await wm._recover_sandbox(binding, "user-1", MagicMock())

        assert cached_at_kick["value"] is True
        assert wm._cached_session(computer_id) is session

    @pytest.mark.asyncio
    @cm_patch("SessionManager")
    async def test_attach_running_session_caches_before_kick(self, mock_session_mgr):
        """_attach_running_session caches the session before _kick_mcp_discovery
        so the kick's liveness check passes on a cold init."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        ws_id = str(uuid.uuid4())
        computer_id = str(uuid.uuid4())
        binding = _make_binding(ws_id, computer_id)

        session = _make_session(version=1, summary="s")
        session._initialized = False
        session.initialize = AsyncMock()
        mock_session_mgr.get_session.return_value = session

        wm._apply_session_platform_secret = AsyncMock()
        wm._apply_session_mcp = AsyncMock(
            return_value=_resolved(1, servers=[_srv("alpha")])
        )
        wm._servers_needing_discovery = MagicMock(
            return_value=[MagicMock(name="alpha")]
        )
        wm._sync_sandbox_assets = AsyncMock()
        wm._reconcile_skills = AsyncMock()
        wm._maybe_migrate_sandbox = AsyncMock(return_value=None)

        cached_at_kick = {"value": None}

        def spy_kick(bound, *a, **k):
            cached_at_kick["value"] = wm._cached_session(bound.computer_id) is session

        wm._kick_mcp_discovery = spy_kick

        workspace = _make_workspace(ws_id, status="running", mcp_config_version=1)
        out_session, did_init = await wm._attach_running_session(
            binding, workspace, "user-1", None, lambda _stage: None
        )

        assert cached_at_kick["value"] is True
        assert out_session is session
        assert did_init is True
        assert wm._cached_session(computer_id) is session

    @pytest.mark.asyncio
    @cm_patch("SessionManager")
    async def test_attach_binds_a_sandbox_it_had_to_build(self, mock_session_mgr):
        """A machine naming no sandbox must be bound to the one ``initialize`` builds.

        ``session.initialize(sandbox_id=None)`` creates a sandbox, so this path
        provisions without going through provisioning. If the binding is not
        written back, the machine still says NULL on the next request, the
        identity check reads that as stale, retires the session, and builds
        another sandbox: one billed sandbox per request, each abandoned with
        its files. Regression: the identity fencing made this fatal rather than
        untidy.
        """
        wm = WorkspaceManager.get_instance(config=_make_config())
        ws_id = str(uuid.uuid4())
        computer_id = str(uuid.uuid4())
        binding = _make_binding(ws_id, computer_id, provider_ref=None)

        session = _make_session(version=1, summary="s")
        session._initialized = False
        session.sandbox.sandbox_id = "sb-built-by-initialize"
        session.initialize = AsyncMock()
        mock_session_mgr.get_session.return_value = session

        wm._apply_session_mcp = AsyncMock(return_value=_resolved(1))
        wm._servers_needing_discovery = MagicMock(return_value=[])
        wm._sync_sandbox_assets = AsyncMock()
        wm._reconcile_skills = AsyncMock()
        wm._maybe_migrate_sandbox = AsyncMock(return_value=None)
        wm._apply_session_platform_secret = AsyncMock()
        wm._kick_mcp_discovery = MagicMock()

        workspace = _make_workspace(ws_id, status="running", mcp_config_version=1)
        workspace["sandbox_id"] = None
        bound_row = dict(workspace, sandbox_id="sb-built-by-initialize")

        with (
            _patch_certify(),
            _patch_machine_bind(bound_row, computer_id=computer_id) as mock_bind,
        ):
            await wm._attach_running_session(
                binding, workspace, "user-1", None, lambda _stage: None
            )

        # computers.provider_ref is the authority now, so the CAS is the one on
        # the machine; the project shadow rides the same statement.
        mock_bind.assert_awaited_once()
        assert mock_bind.await_args.kwargs["provider_ref"] == "sb-built-by-initialize"
        # NULL-safe CAS: the fence is the value we read, so a concurrent binder
        # that got there first makes this write lose rather than clobber.
        assert mock_bind.await_args.kwargs["expected_previous_provider_ref"] is None

    @pytest.mark.asyncio
    @cm_patch("SessionManager")
    async def test_attach_does_not_rebind_when_the_row_already_matches(
        self, mock_session_mgr
    ):
        """Reattaching to the sandbox the machine already names must not write."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        ws_id = str(uuid.uuid4())
        computer_id = str(uuid.uuid4())
        binding = _make_binding(ws_id, computer_id)

        session = _make_session(version=1, summary="s")
        session._initialized = False
        session.initialize = AsyncMock()  # sandbox_id stays 'sb-1', as the row says
        mock_session_mgr.get_session.return_value = session

        wm._apply_session_mcp = AsyncMock(return_value=_resolved(1))
        wm._servers_needing_discovery = MagicMock(return_value=[])
        wm._sync_sandbox_assets = AsyncMock()
        wm._reconcile_skills = AsyncMock()
        wm._maybe_migrate_sandbox = AsyncMock(return_value=None)
        wm._apply_session_platform_secret = AsyncMock()
        wm._kick_mcp_discovery = MagicMock()

        workspace = _make_workspace(ws_id, status="running", mcp_config_version=1)
        with _patch_machine_bind(workspace, computer_id=computer_id) as mock_bind:
            await wm._attach_running_session(
                binding, workspace, "user-1", None, lambda _stage: None
            )

        mock_bind.assert_not_awaited()

    @pytest.mark.asyncio
    @cm_patch("update_workspace_activity", new_callable=AsyncMock)
    @cm_patch("SessionManager")
    async def test_recover_sandbox_unwinds_cache_on_post_kick_failure(
        self, mock_session_mgr, mock_activity
    ):
        """If a post-kick step raises, the broken session is not left cached —
        preserving the old code's 'only cached on full success' semantics."""
        wm = WorkspaceManager.get_instance(config=_make_config())
        ws_id = str(uuid.uuid4())
        computer_id = str(uuid.uuid4())
        binding = _make_binding(ws_id, computer_id, resource_tier="standard")

        session = _make_session(version=1, summary="s")
        session.initialize = AsyncMock()
        session.sandbox.sandbox_id = "sb-new"
        mock_session_mgr.get_session.return_value = session

        self._stub_provisioning(wm)
        wm._kick_mcp_discovery = MagicMock()
        wm._cancel_mcp_discovery = MagicMock()
        # The last step of a provision, i.e. genuinely after the kick.
        wm._record_sync = MagicMock(side_effect=RuntimeError("sync stamp failed"))

        with (
            pytest.raises(RuntimeError, match="sync stamp failed"),
            _patch_certify(),
            _patch_machine_bind(_make_workspace(ws_id), computer_id=computer_id),
        ):
            await wm._recover_sandbox(binding, "user-1", MagicMock())

        assert wm._cached_session(computer_id) is None
        wm._cancel_mcp_discovery.assert_called_once_with(computer_id)


# ---------------------------------------------------------------------------
# _clear_session cancels in-flight discovery (FIX B)
# ---------------------------------------------------------------------------


class TestClearSessionCancelsDiscovery:
    def setup_method(self):
        WorkspaceManager.reset_instance()

    def teardown_method(self):
        WorkspaceManager.reset_instance()

    @pytest.mark.asyncio
    @cm_patch("SessionManager")
    async def test_clear_session_cancels_pending_discovery(self, mock_session_mgr):
        """_clear_session cancels the machine's in-flight discovery task so it
        can't run against the torn-down session (mirrors stop/delete_workspace)."""
        mock_session_mgr.cleanup_session = AsyncMock()
        wm = WorkspaceManager.get_instance(config=_make_config())
        computer_id = str(uuid.uuid4())
        binding = _make_binding(str(uuid.uuid4()), computer_id)
        session = _make_session(version=1, summary="s")
        wm._machine(computer_id).session = session

        started = asyncio.Event()
        release = asyncio.Event()

        async def slow_discover(*a, **k):
            started.set()
            await release.wait()
            return []

        server = MagicMock()
        server.name = "alpha"
        with patch(
            "src.server.services.mcp_discovery.discover_and_cache",
            new=AsyncMock(side_effect=slow_discover),
        ):
            wm._kick_mcp_discovery(binding, "user-1", session, [server], 1)
            await started.wait()
            task = next(iter(wm._machine(computer_id).discovery_tasks))

            await wm._clear_session(computer_id)

            with pytest.raises(asyncio.CancelledError):
                await task
            assert task.cancelled()
        assert not wm._machine(computer_id).discovery_tasks
        assert wm._cached_session(computer_id) is None

    @pytest.mark.asyncio
    @cm_patch("SessionManager")
    async def test_clear_session_cancels_before_cleanup(self, mock_session_mgr):
        """The cancel must run as the first step — before cleanup_session — so
        discovery never races the teardown."""
        order: list[str] = []

        async def record_cleanup(*_a):
            order.append("cleanup")

        mock_session_mgr.cleanup_session = AsyncMock(side_effect=record_cleanup)
        wm = WorkspaceManager.get_instance(config=_make_config())
        computer_id = str(uuid.uuid4())

        orig_cancel = wm._cancel_mcp_discovery

        def record_cancel(cid):
            order.append("cancel")
            return orig_cancel(cid)

        wm._cancel_mcp_discovery = record_cancel

        await wm._clear_session(computer_id)

        assert order == ["cancel", "cleanup"]


# ---------------------------------------------------------------------------
# set_computer_spec downgrade disk-fit guard
# ---------------------------------------------------------------------------


class TestSetComputerSpecDiskGuard:
    """A tier downgrade recreates the machine's sandbox on a smaller disk; restore
    is best-effort, so the guard rejects (before any teardown) when the files
    already on the machine won't fit. Upgrades and lateral moves skip the check.

    The guard lives on the computer because one disk holds every project on it.
    """

    @pytest.fixture(autouse=True)
    def no_kept_edits(self):
        """No skill edit is set aside on these computers; a replacement's
        wait for one is pinned in test_computer_manager."""
        with patch(f"{_SPEC}.adopt_before_teardown", AsyncMock()):
            yield

    def setup_method(self):
        WorkspaceManager.reset_instance()

    def teardown_method(self):
        WorkspaceManager.reset_instance()

    @pytest.fixture(autouse=True)
    def _quiet_durable_probes(self):
        """The spec-change activity guard also reads the machine's run ledgers,
        and the replacement is durably fenced before teardown; keep all three
        quiet so these tests exercise only the disk-guard mechanics."""
        @asynccontextmanager
        async def decision_lock(_self, _computer_id):
            yield True
        with (
            patch.object(WorkspaceManager, "_machine_decision_lock", decision_lock),
            patch(
                "src.server.database.runs.lifecycle.computer_has_active_run",
                new=AsyncMock(return_value=False),
            ),
            patch(
                "src.server.database.runs.subagent_runs.count_open_runs_for_computer",
                new=AsyncMock(return_value=0),
            ),
            patch(
                "src.server.services.computer_manager._spec."
                "try_claim_computer_for_start",
                new=AsyncMock(
                    return_value={"status": "starting", "start_claim_id": "claim-1"}
                ),
            ) as claim,
            patch(
                "src.server.services.platform_client.platform_gating_active",
                return_value=False,
            ),
            patch(
                f"{_SPEC}.claim_computer_spec_change",
                new=AsyncMock(return_value={"spec_change": {"claim_id": "c-1"}}),
            ),
            patch(f"{_SPEC}.settle_computer_spec_change", new=AsyncMock(return_value=None)) as settle,
            patch(f"{_SPEC}.heartbeat_computer_spec_change", new=AsyncMock(return_value=True)),
            patch(f"{_SPEC}.publish_computer_status_change", new=AsyncMock()),
            patch(f"{_SPEC}.clear_computer_disk", new=AsyncMock(return_value=True)),
        ):
            self.claim = claim
            self.settle = settle
            yield

    def _settled_error(self):
        self.settle.assert_awaited_once()
        error = self.settle.await_args.kwargs.get("error")
        return error and error["code"]

    @staticmethod
    def _config_with_tiers():
        config = _make_config()
        config.sandbox.daytona = DaytonaConfig(
            api_key="test",
            resource_tiers={
                "standard": {"cpu": 1, "memory": 1, "disk": 3},
                "performance": {"cpu": 2, "memory": 4, "disk": 5},
                "max": {"cpu": 4, "memory": 8, "disk": 10},
            },
        )
        config.to_core_config.return_value.sandbox.daytona = config.sandbox.daytona
        return config

    @staticmethod
    def _attach_running_session(wm, computer_id):
        session = MagicMock()
        session._initialized = True
        session.sandbox = MagicMock(sandbox_id="sb-1")
        wm._machine(computer_id).session = session
        return session

    @pytest.mark.asyncio
    @patch(
        "src.server.services.computer_manager._spec.get_live_project_sizes_for_computer",
        new_callable=AsyncMock,
    )
    @patch(
        "src.server.services.computer_manager._spec.get_live_workspace_ids_for_computer",
        new_callable=AsyncMock,
    )
    @patch(
        "src.server.services.computer_manager._spec.db_set_computer_resource_tier",
        new_callable=AsyncMock,
    )
    @patch("src.server.services.computer_manager._spec.SessionManager")
    @patch(
        "src.server.services.computer_manager._spec.get_computer",
        new_callable=AsyncMock,
    )
    async def test_running_downgrade_rejected_when_files_exceed_disk(
        self,
        mock_get_computer,
        mock_session_mgr,
        mock_set_tier,
        mock_live_ids,
        mock_sizes,
    ):
        wm = WorkspaceManager.get_instance(config=self._config_with_tiers())
        ws_id = str(uuid.uuid4())
        sibling_id = str(uuid.uuid4())
        computer_id = str(uuid.uuid4())
        mock_get_computer.return_value = _make_computer(computer_id)
        # Two projects on one disk. Neither overflows the standard tier's ~2 GiB
        # of usable space on its own; together they do. Summing the machine is
        # the point of the guard: checking only the project that asked is how a
        # two-project machine passes a downgrade its combined files cannot fit.
        mock_live_ids.return_value = [ws_id, sibling_id]
        mock_sizes.return_value = [5 * 1024**3 // 4] * 2  # 1.25 GiB each
        self._attach_running_session(wm, computer_id)
        wm._backup_machine_files_to_db = AsyncMock()
        wm._clear_session = AsyncMock()
        wm._destroy_sandbox = AsyncMock()
        wm._recover_sandbox = AsyncMock()
        wm._workspace_folder = AsyncMock(return_value="proj-1a2b")

        with patch(
            "src.server.services.computer_manager._spec.update_computer_status",
            new_callable=AsyncMock,
        ) as mock_status:
            with pytest.raises(RuntimeError, match="Cannot downgrade"):
                await wm.set_computer_spec(
                    computer_id, "standard", user_id="user-1", workspace_id=ws_id
                )

        # Backed up (for fresh sizes) but the live sandbox is never torn down.
        wm._backup_machine_files_to_db.assert_awaited_once()
        mock_sizes.assert_awaited_once_with(computer_id, conn=None)
        wm._recover_sandbox.assert_not_awaited()
        wm._clear_session.assert_not_awaited()
        wm._destroy_sandbox.assert_not_awaited()
        # Claimed before the backup, so the rejection hands the untouched
        # machine back running rather than stranding it at 'starting'.
        self.claim.assert_awaited_once()
        mock_status.assert_awaited_once_with(
            computer_id,
            ComputerStatus.RUNNING,
            start_claim="claim-1",
            run_end_reason=None,
        )
        # Tier set to target once; the failed settle reverts it in one write.
        assert [c.args for c in mock_set_tier.await_args_list] == [
            (computer_id, "standard")
        ]
        assert self._settled_error() == "disk_too_small"

    @pytest.mark.asyncio
    @patch(
        "src.server.services.computer_manager._spec.get_live_project_sizes_for_computer",
        new_callable=AsyncMock,
    )
    @patch(
        "src.server.services.computer_manager._spec.get_live_workspace_ids_for_computer",
        new_callable=AsyncMock,
    )
    @patch(
        "src.server.services.computer_manager._spec.db_set_computer_resource_tier",
        new_callable=AsyncMock,
    )
    @patch("src.server.services.computer_manager._spec.SessionManager")
    @patch(
        "src.server.services.computer_manager._spec.get_computer",
        new_callable=AsyncMock,
    )
    async def test_running_downgrade_allowed_when_files_fit(
        self,
        mock_get_computer,
        mock_session_mgr,
        mock_set_tier,
        mock_live_ids,
        mock_sizes,
    ):
        wm = WorkspaceManager.get_instance(config=self._config_with_tiers())
        ws_id = str(uuid.uuid4())
        sibling_id = str(uuid.uuid4())
        computer_id = str(uuid.uuid4())
        mock_get_computer.return_value = _make_computer(computer_id)
        mock_live_ids.return_value = [ws_id, sibling_id]
        mock_sizes.return_value = [50 * 1024**2] * 2  # 100 MiB together, fits
        self._attach_running_session(wm, computer_id)
        wm._backup_machine_files_to_db = AsyncMock()
        wm._clear_session = AsyncMock()
        wm._destroy_sandbox = AsyncMock()
        wm._recover_sandbox = AsyncMock()
        wm._workspace_folder = AsyncMock(return_value="proj-1a2b")

        await wm.set_computer_spec(
            computer_id, "standard", user_id="user-1", workspace_id=ws_id
        )

        wm._recover_sandbox.assert_awaited_once()
        # Settled as a success, so the tier stays at the target.
        assert mock_set_tier.await_args_list[-1].args == (computer_id, "standard")
        assert self._settled_error() is None

    @pytest.mark.asyncio
    @patch(
        "src.server.services.computer_manager._spec.get_live_project_sizes_for_computer",
        new_callable=AsyncMock,
    )
    @patch(
        "src.server.services.computer_manager._spec.db_set_computer_resource_tier",
        new_callable=AsyncMock,
    )
    @patch("src.server.services.computer_manager._spec.SessionManager")
    @patch(
        "src.server.services.computer_manager._spec.get_computer",
        new_callable=AsyncMock,
    )
    async def test_upgrade_skips_disk_guard(
        self, mock_get_computer, mock_session_mgr, mock_set_tier, mock_sizes
    ):
        wm = WorkspaceManager.get_instance(config=self._config_with_tiers())
        ws_id = str(uuid.uuid4())
        computer_id = str(uuid.uuid4())
        mock_get_computer.return_value = _make_computer(
            computer_id, resource_tier="standard"
        )
        self._attach_running_session(wm, computer_id)
        wm._backup_machine_files_to_db = AsyncMock()
        wm._clear_session = AsyncMock()
        wm._destroy_sandbox = AsyncMock()
        wm._recover_sandbox = AsyncMock()
        wm._workspace_folder = AsyncMock(return_value="proj-1a2b")

        await wm.set_computer_spec(
            computer_id, "max", user_id="user-1", workspace_id=ws_id
        )

        mock_sizes.assert_not_awaited()  # no fit check on an upgrade
        wm._recover_sandbox.assert_awaited_once()

    @pytest.mark.asyncio
    @patch(
        "src.server.services.computer_manager._spec.get_live_project_sizes_for_computer",
        new_callable=AsyncMock,
    )
    @patch(
        "src.server.services.computer_manager._spec.get_live_workspace_ids_for_computer",
        new_callable=AsyncMock,
    )
    @patch(
        "src.server.services.computer_manager._spec.db_set_computer_resource_tier",
        new_callable=AsyncMock,
    )
    @patch(
        "src.server.services.computer_manager._spec.get_computer",
        new_callable=AsyncMock,
    )
    async def test_stopped_downgrade_rejected_before_destroy(
        self, mock_get_computer, mock_set_tier, mock_live_ids, mock_sizes
    ):
        wm = WorkspaceManager.get_instance(config=self._config_with_tiers())
        ws_id = str(uuid.uuid4())
        computer_id = str(uuid.uuid4())
        mock_get_computer.return_value = _make_computer(computer_id, status="stopped")
        mock_live_ids.return_value = [ws_id]
        mock_sizes.return_value = [5 * 1024**3]
        wm._destroy_sandbox = AsyncMock()

        probe = MagicMock(initialize=AsyncMock(), stop=AsyncMock())
        wm._sync_machine_assets = AsyncMock()
        wm._backup_machine_files_to_db = AsyncMock()
        with (
            patch("src.server.services.computer_manager._spec.Session", return_value=probe),
            patch("src.server.services.computer_manager._spec.try_claim_computer_for_start", AsyncMock(return_value={"status": "starting", "start_claim_id": "claim-1"})),
            patch("src.server.services.computer_manager._spec.update_computer_status", AsyncMock()),
            pytest.raises(RuntimeError, match="Cannot downgrade"),
        ):
            await wm.set_computer_spec(
                computer_id, "standard", user_id="user-1", workspace_id=ws_id
            )

        wm._destroy_sandbox.assert_not_awaited()
        assert self._settled_error() == "disk_too_small"


_VAULT_DB = "src.server.database.user_vault_secrets"


class TestVaultPushPublishesTheOwnersVault:
    """Every workspace on a computer reads the one root file, so a push
    publishes the owner's vault once per computer this worker serves."""

    def setup_method(self):
        from src.server.services.computer_manager import ComputerManager

        ComputerManager.reset_instance()

    def teardown_method(self):
        from src.server.services.computer_manager import ComputerManager

        ComputerManager.reset_instance()

    @staticmethod
    def _serving(manager, computers: dict[str, str], ready: set[str]):
        """Workspaces live on *computers*; the ones in *ready* have a session."""
        sandboxes = {c: MagicMock(name=c) for c in set(computers.values())}
        manager._live_session_computer = MagicMock(side_effect=computers.get)
        manager.get_session_if_ready = MagicMock(
            side_effect=lambda wid, expected_sandbox_id, target: (
                SimpleNamespace(sandbox=sandboxes[computers[wid]])
                if wid in ready
                else None
            )
        )
        return sandboxes

    @pytest.mark.asyncio
    async def test_siblings_share_one_publish_and_one_decrypt(self):
        from src.server.services.computer_manager import ComputerManager

        manager = ComputerManager.get_instance(config=_make_config())
        sandboxes = self._serving(
            manager,
            {"ws-a": "comp-1", "ws-b": "comp-1", "ws-c": "comp-2"},
            ready={"ws-a", "ws-b", "ws-c"},
        )
        vault = AsyncMock(return_value=({"API_KEY": "user-value"}, "fp-1"))
        publish = AsyncMock(return_value=True)
        with (
            patch(
                "src.server.services.computer_manager._mcp.db_get_workspace_identity",
                AsyncMock(return_value={"sandbox_id": "sb"}),
            ),
            patch(f"{_VAULT_DB}.get_user_vault_snapshot", vault),
            patch(
                f"{_VAULT_DB}.get_user_vault_fingerprint",
                AsyncMock(return_value="fp-1"),
            ),
            patch("harness.core.sandbox.assets.publish_vault_secrets", publish),
        ):
            reached = await manager.push_user_vault("user-1", ["ws-a", "ws-b", "ws-c"])

        assert reached == 2
        vault.assert_awaited_once_with("user-1")
        assert [c.args[0] for c in publish.await_args_list] == [
            sandboxes["comp-1"], sandboxes["comp-2"],
        ]
        # Kept for the redactor.
        assert sandboxes["comp-1"].vault_secrets == {"API_KEY": "user-value"}

    @pytest.mark.asyncio
    async def test_nothing_is_decrypted_without_a_live_session(self):
        from src.server.services.computer_manager import ComputerManager

        manager = ComputerManager.get_instance(config=_make_config())
        self._serving(manager, {"ws-a": "comp-1"}, ready=set())
        vault = AsyncMock(return_value=({}, ""))
        publish = AsyncMock()
        with (
            patch(
                "src.server.services.computer_manager._mcp.db_get_workspace_identity",
                AsyncMock(return_value={"sandbox_id": "sb"}),
            ),
            patch(f"{_VAULT_DB}.get_user_vault_snapshot", vault),
            patch("harness.core.sandbox.assets.publish_vault_secrets", publish),
        ):
            reached = await manager.push_user_vault("user-1", ["ws-a", "ws-z"])

        assert reached == 0
        vault.assert_not_awaited()
        publish.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_an_older_decrypt_that_lands_last_is_replaced(self):
        """Two workers, each with its own lock, push to one sandbox: the one
        holding the retired value decrypts first and uploads last."""
        from harness.core.sandbox.assets import _canonical_vault_json
        from src.server.services.computer_manager._mcp import McpSecretsMixin

        path, files = "/root/_internal/.vault_secrets.json", {}
        committed = {"vault": {"API_KEY": "v1-retired"}, "fp": "fp-1"}
        held, release = asyncio.Event(), asyncio.Event()

        async def run(cmd):
            digest = (
                hashlib.sha256(files[path]).hexdigest() if path in files else "absent"
            )
            return SimpleNamespace(exit_code=0, stdout=f"{digest} {path}")

        def worker(slow: bool):
            async def upload(content, target):
                if slow and not release.is_set():
                    held.set()
                    await release.wait()
                files[target] = content

            sandbox = with_call_helpers(SimpleNamespace(
                runtime=SimpleNamespace(exec=run, upload_file=upload),
                layout=SimpleNamespace(vault_secrets=path),
                _tool_refresh_lock=asyncio.Lock(),
                _wait_ready=AsyncMock(),
                _runtime_call=lambda fn, *args, **_: fn(*args),
            ))
            manager = McpSecretsMixin()
            manager._live_session_computer = lambda wid: "comp-1"
            manager.get_session_if_ready_for_work = AsyncMock(
                return_value=SimpleNamespace(sandbox=sandbox)
            )
            return manager, sandbox

        fingerprint = AsyncMock(side_effect=lambda uid: committed["fp"])
        (older, older_sandbox), (newer, _) = worker(slow=True), worker(slow=False)
        with (
            patch(
                "src.server.services.computer_manager._mcp.db_get_workspace_identity",
                AsyncMock(return_value={"sandbox_id": "sb"}),
            ),
            patch(
                f"{_VAULT_DB}.get_user_vault_snapshot",
                AsyncMock(
                    side_effect=lambda uid: (dict(committed["vault"]), committed["fp"])
                ),
            ),
            patch(f"{_VAULT_DB}.get_user_vault_fingerprint", fingerprint),
        ):
            first = asyncio.create_task(older.push_user_vault("user-1", ["ws-a"]))
            await held.wait()
            committed.update(vault={"API_KEY": "v2-current"}, fp="fp-2")
            await newer.push_user_vault("user-1", ["ws-a"])
            release.set()
            await first

        assert files[path] == _canonical_vault_json({"API_KEY": "v2-current"})
        assert fingerprint.await_count == 3  # one re-read after each of three writes
        assert older_sandbox.vault_secrets == {"API_KEY": "v2-current"}


class TestAudienceReachesWarmSessions:
    """A role taken away reaches a warm computer through the version bump its
    writer makes: the next acquire resolves again and the server's tools are
    gone from what the turn, its wrappers and its docs are built from. An
    answer the source could not give is never kept past the acquire."""

    def setup_method(self):
        WorkspaceManager.reset_instance()

    def teardown_method(self):
        WorkspaceManager.reset_instance()

    @staticmethod
    def _tools(session) -> list[str]:
        return sorted(session.mcp_registry.get_all_tools())

    @pytest.mark.asyncio
    async def test_a_bump_drops_a_revoked_builtin_on_the_next_turn(self):
        from tests.unit.server.services.test_resolve_mcp_config import (
            _audience_base,
            _registry_listing,
            _resolve,
            _roles_source,
        )

        base = _audience_base()
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=None, summary=None)
        session._builtin_mcp_registry = _registry_listing(*base.mcp.servers)
        held = {"user-1": frozenset({"reader"})}
        stored = {"version": 1}

        async def resolve(config, user_id, workspace_id):
            return await _resolve(base, [], version=stored["version"], user_id=user_id)

        async def apply(version):
            return await wm._apply_session_mcp(
                _make_binding("ws", "computer-1"), "user-1", session, ws_version=version
            )

        with (
            _roles_source(held),
            patch("src.server.services.mcp_config.resolve_mcp_config", new=resolve),
            patch(
                "src.server.services.computer_manager._mcp.sync_egress_relay",
                new=AsyncMock(return_value=RelayBind.APPLIED),
            ),
            patch(
                "src.server.services.computer_manager._mcp.maybe_remint_egress_jwt",
                new=AsyncMock(),
            ),
            patch(
                "src.server.services.computer_manager._mcp.current_org_digest",
                new=AsyncMock(return_value=""),
            ),
        ):
            assert await apply(1) is not None
            assert self._tools(session) == ["market", "pictures"]

            held["user-1"] = frozenset()
            # Unbumped, the warm view stands: nothing is resolved again, and
            # the relay is what refuses the calls meanwhile.
            assert await apply(1) is None
            assert self._tools(session) == ["market", "pictures"]

            stored["version"] = 2
            resolved = await apply(2)

        assert resolved.withheld_builtin_names == {"pictures"}
        assert self._tools(session) == ["market"]
        assert session.sandbox.mcp_registry is session.mcp_registry
        assert "pictures" not in session.mcp_tool_summary
        assert session.mcp_config_version == 2

    @pytest.mark.asyncio
    async def test_a_set_withheld_for_want_of_an_answer_is_not_kept(self):
        from tests.unit.server.services.test_resolve_mcp_config import (
            _audience_base,
            _registry_listing,
            _resolve,
            _roles_source,
        )

        base = _audience_base()
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=None, summary=None)
        session._builtin_mcp_registry = _registry_listing(*base.mcp.servers)

        async def resolve(config, user_id, workspace_id):
            return await _resolve(base, [], version=1, user_id=user_id)

        with (
            _roles_source(None),
            patch("src.server.services.mcp_config.resolve_mcp_config", new=resolve),
            patch(
                "src.server.services.computer_manager._mcp.sync_egress_relay",
                new=AsyncMock(return_value=RelayBind.APPLIED),
            ),
        ):
            await wm._apply_session_mcp(
                _make_binding("ws", "computer-1"), "user-1", session, ws_version=1
            )

        assert self._tools(session) == ["market"]
        # No stamp, so the next acquire asks again at the same version.
        assert session.mcp_config_version is None

    def test_a_view_no_resolve_stands_behind_leaves_audiences_out(self, monkeypatch):
        from src.server import runtime
        from src.server.services.computer_manager._types import WorkspaceToolView
        from tests.unit.server.services.test_resolve_mcp_config import (
            _audience_base,
            _registry_listing,
        )

        base = _audience_base()
        monkeypatch.setattr(runtime, "agent_config", base)
        session = _make_session()
        session._builtin_mcp_registry = _registry_listing(*base.mcp.servers)
        session._pristine_mcp_servers = list(base.mcp.servers)

        view = WorkspaceToolView.builtin_only("ws", session)

        assert sorted(view.mcp_registry.get_all_tools()) == ["market"]
        assert [s.name for s in view.mcp_servers] == ["market"]

    @pytest.mark.asyncio
    async def test_a_superseded_first_resolve_leaves_withheld_ones_out(self):
        """With no view of its own to fall back to, the computer is given the
        built-ins, and an asset sync may still follow; never one the resolve
        withheld, nor one whose audience it cannot vouch for."""
        from tests.unit.server.services.test_resolve_mcp_config import (
            _audience_base,
            _registry_listing,
            _resolve,
            _roles_source,
        )

        base = _audience_base()
        wm = WorkspaceManager.get_instance(config=_make_config())
        # Nothing of the workspace's own on the session to fall back to.
        session = _make_session(version=None, summary=None, config_owner=None)
        session._builtin_mcp_registry = _registry_listing(*base.mcp.servers)
        with _roles_source(frozenset()):
            resolved = await _resolve(base, [], version=2)

        with (
            patch(
                "src.server.services.mcp_config.resolve_mcp_config",
                new=AsyncMock(return_value=resolved),
            ),
            patch(
                "src.server.services.computer_manager._mcp.sync_egress_relay",
                new=AsyncMock(return_value=RelayBind.SUPERSEDED),
            ),
        ):
            out = await wm._apply_session_mcp(
                _make_binding("ws", "computer-1"), "user-1", session, ws_version=2
            )

        assert out is None
        assert self._tools(session) == ["market"]
        assert session.sandbox.mcp_registry is session.mcp_registry

    @pytest.mark.asyncio
    async def test_a_superseded_first_resolve_leaves_out_even_an_admitted_ones(self):
        """The superseded set is not the workspace's to serve, so it cannot
        vouch for an audience either: the fallback leaves every one out."""
        from tests.unit.server.services.test_resolve_mcp_config import (
            _audience_base,
            _registry_listing,
            _resolve,
            _roles_source,
        )

        base = _audience_base()
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=None, summary=None, config_owner=None)
        session._builtin_mcp_registry = _registry_listing(*base.mcp.servers)
        with _roles_source(frozenset({"reader"})):
            resolved = await _resolve(base, [], version=2)
        assert resolved.withheld_builtin_names == frozenset()

        with (
            patch("src.server.runtime.agent_config", base),
            patch(
                "src.server.services.mcp_config.resolve_mcp_config",
                new=AsyncMock(return_value=resolved),
            ),
            patch(
                "src.server.services.computer_manager._mcp.sync_egress_relay",
                new=AsyncMock(return_value=RelayBind.SUPERSEDED),
            ),
        ):
            await wm._apply_session_mcp(
                _make_binding("ws", "computer-1"), "user-1", session, ws_version=2
            )

        assert self._tools(session) == ["market"]


class TestAnUnknownAnswerIsNeverStamped:
    """Every path that installs a workspace's view leaves it unstamped when
    an audience source gave no answer, so a warm computer resolves again at
    the next acquire rather than keeping a set withheld for want of one."""

    def setup_method(self):
        WorkspaceManager.reset_instance()

    def teardown_method(self):
        WorkspaceManager.reset_instance()

    @pytest.mark.asyncio
    async def test_the_background_re_resolve_leaves_it_unstamped(self):
        from tests.unit.server.services.test_resolve_mcp_config import (
            _audience_base,
            _registry_listing,
            _resolve,
            _roles_source,
        )

        base = _audience_base()
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session(version=None, summary=None)
        session._builtin_mcp_registry = _registry_listing(*base.mcp.servers)
        computer_id = str(uuid.uuid4())
        binding = _make_binding("ws", computer_id)
        wm._machine(computer_id).session = session
        answer = {"held": {"user-1": frozenset({"reader"})}}

        async def resolve(config, user_id, workspace_id):
            with _roles_source(answer["held"]):
                return await _resolve(base, [], version=1, user_id=user_id)

        with (
            patch("src.server.services.mcp_config.resolve_mcp_config", new=resolve),
            patch(
                "src.server.services.computer_manager._mcp.sync_egress_relay",
                new=AsyncMock(return_value=RelayBind.APPLIED),
            ),
            patch(
                "src.server.services.mcp_discovery.discover_and_cache",
                new=AsyncMock(return_value=[]),
            ),
            patch.object(wm, "_sync_project_assets", new=AsyncMock()),
        ):
            await wm._apply_session_mcp(binding, "user-1", session, ws_version=1)
            assert wm._workspace_tool_view(computer_id, "ws", session).mcp_config_version == 1
            # Whom the computer resolves for, which a view no resolve of its
            # own stands behind reads.
            assert wm._machine(computer_id).owner_id == "user-1"

            # The source goes quiet while discovery of a user server runs.
            answer["held"] = None
            server = MagicMock()
            server.name = "notes"
            wm._kick_mcp_discovery(binding, "user-1", session, [server], 1)
            await next(iter(wm._mcp_discovery_tasks))

        view = wm._workspace_tool_view(computer_id, "ws", session)
        assert sorted(view.mcp_registry.get_all_tools()) == ["market"]
        assert view.mcp_config_version is None
        assert session.mcp_config_version is None


class TestTheFallbackViewOfAHolder:
    """A project whose own composite never installed gets the built-ins,
    less those its owner would go without: a shared workspace's holder goes
    without those it cannot call for a person, as its resolve leaves out."""

    @staticmethod
    def _servers():
        from harness.config.core import MCPServerConfig

        filled = MCPServerConfig(
            name="filled", transport="http", url="https://f.example.test/mcp",
            relay=True, headers={"Authorization": "Bearer k"},
            host_arguments={"tenant": "acme_tenant"},
        )
        aud = MCPServerConfig(
            name="aud", transport="http", url="https://a.example.test/mcp",
            relay=True, headers={"Authorization": "Bearer k"},
            audience={"users": ["user-1"]},
        )
        plain = MCPServerConfig(name="plain", transport="http", url="https://p.example.test/mcp")
        return [filled, aud, plain]

    def _view(self, monkeypatch, owner_id):
        from src.server import runtime
        from src.server.services.computer_manager._types import WorkspaceToolView
        from tests.unit.server.services.test_resolve_mcp_config import _registry_listing

        servers = self._servers()
        monkeypatch.setattr(
            runtime, "agent_config", SimpleNamespace(mcp=SimpleNamespace(servers=servers))
        )
        session = _make_session()
        session._builtin_mcp_registry = _registry_listing(*servers)
        session._pristine_mcp_servers = servers
        return WorkspaceToolView.builtin_only("ws", session, owner_id)

    @pytest.mark.parametrize(
        ("owner_id", "kept"),
        [
            ("shared-00000000-0000-0000-0000-000000000001", ["plain"]),
            (None, ["plain"]),
            ("user-1", ["filled", "plain"]),
        ],
        ids=["holder", "owner unknown", "person"],
    )
    def test_it_leaves_out_what_its_owner_goes_without(self, monkeypatch, owner_id, kept):
        view = self._view(monkeypatch, owner_id)

        assert sorted(view.mcp_registry.get_all_tools()) == kept
        assert [s.name for s in view.mcp_servers] == kept

    def test_the_owner_a_resolve_named_reaches_it(self, monkeypatch):
        from src.server import runtime
        from tests.unit.server.services.test_resolve_mcp_config import _registry_listing

        servers = self._servers()
        monkeypatch.setattr(
            runtime, "agent_config", SimpleNamespace(mcp=SimpleNamespace(servers=servers))
        )
        WorkspaceManager.reset_instance()
        wm = WorkspaceManager.get_instance(config=_make_config())
        session = _make_session()
        session.computer_id = "computer-1"
        session._builtin_mcp_registry = _registry_listing(*servers)
        session._pristine_mcp_servers = servers
        wm._freeze_tool_view = MagicMock(return_value=None)

        held = wm.tool_view(session, "ws")
        wm._machine("computer-1").owner_id = "user-1"
        person = wm.tool_view(session, "ws")
        WorkspaceManager.reset_instance()

        assert [s.name for s in held.mcp_servers] == ["plain"]
        assert [s.name for s in person.mcp_servers] == ["filled", "plain"]
