"""Per-workspace MCP sandbox sync: manifest regression, config hash, discovery.

Covers the sandbox-side deliverables: a zero-user-server workspace's manifest
inputs stay byte-identical (regression #1), the user-server config hash is gated
on the presence of user servers, the effective/builtin server split routes each
audited read site correctly, and discover_user_mcp_schemas isolates per-server
errors + parses file-IPC output.
"""

import asyncio
import errno
import hashlib
import io
import json
import os
import shutil
import tarfile
from functools import partial
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from harness.config.core import (
    CoreConfig,
    DaytonaConfig,
    FilesystemConfig,
    LoggingConfig,
    MCPConfig,
    MCPServerConfig,
    SandboxConfig,
    SecurityConfig,
)
from harness.core.mcp_schema import MCPToolInfo
from harness.core.paths import SandboxLayout
from harness.core.project_context import ProjectContext
from harness.core.sandbox._tool_reconcile import prune_union
from harness.core.sandbox.assets import asset_sync_context
from harness.core.sandbox.providers._image_recipe import builtin_mcp_packages
from harness.core.sandbox.runtime import ExecResult, SandboxRuntime
from harness.core.sandbox.tool_overlay import (
    ToolOverlayError,
    doc_name,
    install_tool_modules,
    overlay_claim_missing,
)
from harness.core.sandbox.vault_helper import VAULT_MODULE_SOURCE
from tests.unit.core.sandbox.fake_provider import fake_provider
from tests.unit.sandbox_call_fakes import with_runtime_deadlines


def _make_config(servers=None) -> CoreConfig:
    return CoreConfig(
        sandbox=SandboxConfig(daytona=DaytonaConfig(api_key="test-key")),
        security=SecurityConfig(),
        mcp=MCPConfig(servers=servers or []),
        logging=LoggingConfig(),
        filesystem=FilesystemConfig(),
    )


def _builtin(name, **kw):
    return MCPServerConfig(name=name, source="builtin", **kw)


def _user(name, **kw):
    return MCPServerConfig(name=name, source="user", **kw)


def _connector(name, **kw):
    """A Connectors-tier (``source='user'``) server — the only tier that can
    carry an OAuth binding."""
    return MCPServerConfig(name=name, source="user", **kw)


def _make_sandbox(config):
    from harness.core.sandbox.sandbox import Sandbox

    with patch(
        "harness.core.sandbox.sandbox.create_provider",
        return_value=fake_provider(),
    ):
        sandbox = Sandbox(config=config)
    return sandbox


# ---------------------------------------------------------------------------
# Regression #1 — zero-user-server manifest inputs unchanged
# ---------------------------------------------------------------------------


class TestManifestRegression:
    """A builtin-only workspace's manifest inputs are byte-identical to the
    pre-change algorithm (gated user_mcp_config hash never appears)."""

    def test_user_mcp_config_hash_empty_for_builtin_only(self):
        config = _make_config(
            servers=[_builtin("yfinance"), _builtin("sec", transport="http", url="https://x")]
        )
        sandbox = _make_sandbox(config)
        # No user servers ⇒ empty hash, so the source_versions dict is untouched.
        assert sandbox._compute_user_mcp_config_hash() == ""

    def test_user_mcp_config_hash_present_with_user_server(self):
        config = _make_config(
            servers=[
                _builtin("yfinance"),
                _user("notes", transport="http", url="https://example.test/mcp"),
            ]
        )
        sandbox = _make_sandbox(config)
        h = sandbox._compute_user_mcp_config_hash()
        assert h != ""
        # Stable across calls (deterministic).
        assert h == sandbox._compute_user_mcp_config_hash()

    def test_user_mcp_config_hash_changes_on_literal_value(self):
        """Rotating a literal (non-vault) value under the same key MUST churn the
        manifest — the regenerated client embeds that literal, so a stale value
        would otherwise never re-upload. Stored values are vault-ref strings or
        non-secret literals (e.g. ``MODE=prod`` -> ``staging``), never a resolved
        secret, so hashing them leaks nothing (regression: literal edits were
        silently ignored)."""
        c1 = _make_config(
            servers=[
                _user(
                    "notes",
                    transport="http",
                    url="https://example.test/mcp",
                    headers={"X-Mode": "prod"},
                )
            ]
        )
        c2 = _make_config(
            servers=[
                _user(
                    "notes",
                    transport="http",
                    url="https://example.test/mcp",
                    headers={"X-Mode": "staging"},
                )
            ]
        )
        assert (
            _make_sandbox(c1)._compute_user_mcp_config_hash()
            != _make_sandbox(c2)._compute_user_mcp_config_hash()
        )

    def test_user_mcp_config_hash_changes_on_vault_ref_retarget(self):
        """Retargeting a vault ref under the SAME key (${vault:A} → ${vault:B})
        changes which secret the regenerated client embeds, so the hash MUST
        churn → re-upload (regression: stale secret ref otherwise)."""
        c1 = _make_config(
            servers=[
                _user(
                    "notes",
                    transport="http",
                    url="https://example.test/mcp",
                    headers={"Authorization": "${vault:SECRET_A}"},
                )
            ]
        )
        c2 = _make_config(
            servers=[
                _user(
                    "notes",
                    transport="http",
                    url="https://example.test/mcp",
                    headers={"Authorization": "${vault:SECRET_B}"},
                )
            ]
        )
        assert (
            _make_sandbox(c1)._compute_user_mcp_config_hash()
            != _make_sandbox(c2)._compute_user_mcp_config_hash()
        )

    def test_user_mcp_config_hash_changes_on_url_vault_ref_retarget(self):
        """A vault ref retarget inside the URL also churns the hash."""
        c1 = _make_config(
            servers=[
                _user("notes", transport="http", url="https://example.test/${vault:SECRET_A}")
            ]
        )
        c2 = _make_config(
            servers=[
                _user("notes", transport="http", url="https://example.test/${vault:SECRET_B}")
            ]
        )
        assert (
            _make_sandbox(c1)._compute_user_mcp_config_hash()
            != _make_sandbox(c2)._compute_user_mcp_config_hash()
        )

    def test_user_mcp_config_hash_changes_on_header_name(self):
        """Adding a header NAME (config-only edit) changes the hash → re-upload."""
        c1 = _make_config(
            servers=[_user("notes", transport="http", url="https://example.test/mcp")]
        )
        c2 = _make_config(
            servers=[
                _user(
                    "notes",
                    transport="http",
                    url="https://example.test/mcp",
                    headers={"X-Api-Key": "${vault:K}"},
                )
            ]
        )
        assert (
            _make_sandbox(c1)._compute_user_mcp_config_hash()
            != _make_sandbox(c2)._compute_user_mcp_config_hash()
        )

    def test_user_mcp_config_hash_changes_on_discovery_uses_secrets_toggle(self):
        """Flipping discovery_uses_secrets changes the generated client's vault
        gating, so the manifest hash MUST churn → re-upload.

        Uses a STDIO server: the flag is meaningful there (it guards an
        untrusted subprocess). For a remote server with a vault-ref header the
        effective value is always on, so the toggle is a no-op — covered by
        ``test_remote_auth_header_forces_discovery_secrets_in_hash`` below.
        """
        c_off = _make_config(
            servers=[
                _user(
                    "notes",
                    transport="stdio",
                    command="npx",
                    args=["x"],
                    env={"TOK": "${vault:K}"},
                    discovery_uses_secrets=False,
                )
            ]
        )
        c_on = _make_config(
            servers=[
                _user(
                    "notes",
                    transport="stdio",
                    command="npx",
                    args=["x"],
                    env={"TOK": "${vault:K}"},
                    discovery_uses_secrets=True,
                )
            ]
        )
        assert (
            _make_sandbox(c_off)._compute_user_mcp_config_hash()
            != _make_sandbox(c_on)._compute_user_mcp_config_hash()
        )

    def test_remote_auth_header_forces_discovery_secrets_in_hash(self):
        """A remote server with a vault-ref header is authenticated: its
        effective discovery-uses-secrets is on regardless of the stored flag, so
        toggling the stored flag does NOT churn the hash (the runtime behavior
        is identical)."""
        def _cfg(flag):
            return _make_config(
                servers=[
                    _user(
                        "notes",
                        transport="http",
                        url="https://example.test/mcp",
                        headers={"Authorization": "${vault:K}"},
                        discovery_uses_secrets=flag,
                    )
                ]
            )

        assert (
            _make_sandbox(_cfg(False))._compute_user_mcp_config_hash()
            == _make_sandbox(_cfg(True))._compute_user_mcp_config_hash()
        )

    def test_user_mcp_config_hash_changes_when_oauth_binding_attaches(self):
        """A first OAuth connect flips codegen to a relay-bound entry (url and
        headers dropped), so the manifest MUST churn — even though the vendor's
        tool set, and therefore the discovery fingerprint, is unchanged."""
        def _cfg(**extra):
            return _make_config(
                servers=[
                    _connector(
                        "notes",
                        transport="http",
                        url="https://example.test/mcp",
                        headers={"Authorization": "${vault:K}"},
                        **extra,
                    )
                ]
            )

        assert (
            _make_sandbox(_cfg())._compute_user_mcp_config_hash()
            != _make_sandbox(
                _cfg(oauth_connection_id="conn-1")
            )._compute_user_mcp_config_hash()
        )

    def test_user_mcp_config_hash_stable_across_oauth_id_rotation(self):
        """The binding is hashed as a BOOL: a reconnect mints a new connection
        id, but codegen only branches on is-not-None, so the generated client is
        byte-identical and re-uploading it would be pure churn."""
        def _cfg(connection_id):
            return _make_config(
                servers=[
                    _connector(
                        "notes",
                        transport="http",
                        url="https://example.test/mcp",
                        oauth_connection_id=connection_id,
                    )
                ]
            )

        assert (
            _make_sandbox(_cfg("conn-1"))._compute_user_mcp_config_hash()
            == _make_sandbox(_cfg("conn-2"))._compute_user_mcp_config_hash()
        )

    @pytest.mark.asyncio
    async def test_manifest_tool_modules_omits_user_key_builtin_only(self):
        """A builtin-only config's tool_modules.source_versions has NO
        user_mcp_config key — identical to pre-change (regression #1)."""
        config = _make_config(servers=[_builtin("yfinance")])
        sandbox = _make_sandbox(config)
        sandbox.mcp_registry = MagicMock()
        sandbox.mcp_registry.get_all_tools = MagicMock(return_value={})
        manifest = await sandbox._compute_sandbox_manifest()
        source_versions = manifest["modules"]["tool_modules"]["source_versions"]
        assert "user_mcp_config" not in source_versions
        # client_codegen is folded in unconditionally (forces re-upload on a
        # codegen bump); user_mcp_config stays gated on user-server presence.
        assert set(source_versions.keys()) == {
            "mcp_servers",
            "tool_schemas",
            "client_codegen",
            "overlay_selection",
        }

    @pytest.mark.asyncio
    async def test_manifest_tool_modules_carries_codegen_version(self):
        """tool_modules.source_versions pins MCP_CLIENT_CODEGEN_VERSION, so a
        generator-only change (invisible to the input hashes) re-uploads the
        regenerated mcp_client.py to existing sandboxes on the next sync."""
        from harness.core.tool_generator import MCP_CLIENT_CODEGEN_VERSION

        config = _make_config(servers=[_builtin("yfinance")])
        sandbox = _make_sandbox(config)
        sandbox.mcp_registry = MagicMock()
        sandbox.mcp_registry.get_all_tools = MagicMock(return_value={})
        manifest = await sandbox._compute_sandbox_manifest()
        source_versions = manifest["modules"]["tool_modules"]["source_versions"]
        assert source_versions["client_codegen"] == MCP_CLIENT_CODEGEN_VERSION

    @pytest.mark.asyncio
    async def test_manifest_tool_modules_includes_user_key_with_user_server(self):
        """A user server adds the gated user_mcp_config component → tool_modules
        version changes, re-uploading the regenerated client."""
        config = _make_config(
            servers=[
                _builtin("yfinance"),
                _user("notes", transport="http", url="https://example.test/mcp"),
            ]
        )
        sandbox = _make_sandbox(config)
        sandbox.mcp_registry = MagicMock()
        sandbox.mcp_registry.get_all_tools = MagicMock(return_value={})
        manifest = await sandbox._compute_sandbox_manifest()
        source_versions = manifest["modules"]["tool_modules"]["source_versions"]
        assert "user_mcp_config" in source_versions

    @pytest.mark.asyncio
    async def test_remote_builtin_edits_move_tool_modules_but_headers_do_not(self):
        """A remote built-in ships no server file and can keep its tools, so
        only its own digest tells a warm sandbox that the URL or ``auth`` its
        generated client dials has changed. Its headers are host-side
        discovery credentials the client never carries."""

        async def tool_modules(**fields):
            server = {
                "transport": "http",
                "url": "https://data.example/mcp",
                "auth": "data_token",
                "headers": {"Authorization": "Bearer one"},
                **fields,
            }
            sandbox = _make_sandbox(_make_config(servers=[_builtin("price", **server)]))
            sandbox.mcp_registry = MagicMock()
            sandbox.mcp_registry.get_all_tools = MagicMock(return_value={})
            manifest = await sandbox._compute_sandbox_manifest()
            return manifest["modules"]["tool_modules"]

        base = await tool_modules()
        assert "builtin_remote_config" in base["source_versions"]
        assert (await tool_modules(url="https://other.example/mcp"))["version"] != base["version"]
        assert (await tool_modules(auth=None))["version"] != base["version"]
        assert (
            await tool_modules(headers={"Authorization": "Bearer two"})
        )["version"] == base["version"]

    @pytest.mark.asyncio
    async def test_manifest_ships_shared_runtime_siblings_with_server_files(self):
        """When a builtin ``uv run python`` server file ships, the shared
        runtime siblings (_bootstrap.py, _envelope.py) are hashed with it —
        the servers import them, so an unsynced sibling crashes the server."""
        config = _make_config(
            servers=[
                _builtin(
                    "price",
                    transport="stdio",
                    command="uv",
                    args=[
                        "run",
                        "python",
                        "plugins/langalpha_market_data/price_data_mcp_server.py",
                    ],
                )
            ]
        )
        sandbox = _make_sandbox(config)
        sandbox.mcp_registry = MagicMock()
        sandbox.mcp_registry.get_all_tools = MagicMock(return_value={})
        manifest = await sandbox._compute_sandbox_manifest()
        mcp_files = manifest["modules"]["mcp_servers"]["files"]
        assert "price_data_mcp_server.py" in mcp_files
        assert "_bootstrap.py" in mcp_files
        assert "_envelope.py" in mcp_files
        assert "_schemas.py" in mcp_files

    def test_shared_runtime_files_cover_all_sibling_imports(self):
        """Every ``_x`` sibling a shipped file imports must itself be in
        ``_MCP_SHARED_RUNTIME_FILES`` — an unshipped sibling crashes the
        server on import in synced sandboxes (and prune would delete it).

        Scans the shared files too, not just the entry points: they import each
        other, so a missing leaf is just as fatal one level down.
        """
        import re
        from pathlib import Path

        from harness.core.sandbox._shared import _MCP_SHARED_RUNTIME_FILES

        repo = Path(__file__).resolve().parents[4]
        root = repo / "mcp_servers"
        pattern = re.compile(
            r"^\s*(?:from (_[a-z]\w*) import|from mcp_servers\.(_[a-z]\w*) import"
            r"|from mcp_servers import (_[a-z]\w*)|import (_[a-z]\w*))",
            re.MULTILINE,
        )
        shipped = set(_MCP_SHARED_RUNTIME_FILES)
        # Entrypoints live in their bundles now; the siblings they import are
        # still shipped from mcp_servers/, which is what this gate is about.
        entrypoints = sorted(repo.glob("plugins/*/*_mcp_server.py"))
        assert entrypoints, "no bundled entrypoints found; this gate would pass vacuously"
        importers = entrypoints + [root / name for name in _MCP_SHARED_RUNTIME_FILES]
        for source_file in importers:
            for match in pattern.finditer(source_file.read_text()):
                module = next(g for g in match.groups() if g)
                assert f"{module}.py" in shipped, (
                    f"{source_file.name} imports {module} but {module}.py is "
                    f"not in _MCP_SHARED_RUNTIME_FILES"
                )

    @pytest.mark.asyncio
    async def test_manifest_omits_shared_siblings_without_server_files(self):
        """No builtin uv-run server file → no shared siblings either; the
        mcp_servers hash stays byte-identical for such workspaces."""
        config = _make_config(servers=[_builtin("yfinance")])
        sandbox = _make_sandbox(config)
        sandbox.mcp_registry = MagicMock()
        sandbox.mcp_registry.get_all_tools = MagicMock(return_value={})
        manifest = await sandbox._compute_sandbox_manifest()
        assert manifest["modules"]["mcp_servers"]["files"] == {}

    @pytest.mark.asyncio
    async def test_manifest_ships_internal_packages_with_data_seed(self):
        """The builtin MCP servers import ``src.data_client``/``market_protocol``
        at the sandbox boundary, so both are mirrored into ``_internal/src`` and
        hashed as one all-or-nothing manifest module — every file, data seeds
        included. An unsynced package crashes every server on import."""
        config = _make_config(servers=[_builtin("yfinance")])
        sandbox = _make_sandbox(config)
        sandbox.mcp_registry = MagicMock()
        sandbox.mcp_registry.get_all_tools = MagicMock(return_value={})
        manifest = await sandbox._compute_sandbox_manifest()
        files = manifest["modules"]["internal_packages"]["files"]
        assert "__init__.py" in files
        # Both packages present (any module file — names may be refactored)…
        assert any(f.startswith("data_client/") and f.endswith(".py") for f in files)
        assert any(f.startswith("market_protocol/") and f.endswith(".py") for f in files)
        # …and the load-bearing non-.py seed is hashed, so it can't drop silently.
        assert "market_protocol/instruments.yaml" in files
        # The generated vault helper rides the same upload, so an edit to its
        # source has to move this module's version too.
        assert files["vault.py"] == hashlib.sha256(
            VAULT_MODULE_SOURCE.encode("utf-8")
        ).hexdigest()
        assert manifest["modules"]["internal_packages"]["version"]


# ---------------------------------------------------------------------------
# Warm-sandbox sync — the OAuth binding is a codegen input
# ---------------------------------------------------------------------------


class TestWarmSandboxOAuthBinding:
    """A warm sandbox re-uploads its generated client when a server becomes
    relay-bound.

    The binding is invisible to every other version input — the tool set is the
    vendor's either way, and the discovery fingerprint ignores it by design — so
    the manifest diff is the only thing that can carry it into a live sandbox.
    """

    TOOLS = {
        "notes": [MCPToolInfo("list_notes", "", {"type": "object"}, "notes")]
    }

    def _sandbox(self, *, oauth_connection_id=None):
        config = _make_config(
            servers=[
                _builtin("yfinance"),
                _connector(
                    "notes",
                    transport="http",
                    url="https://example.test/mcp",
                    headers={"Authorization": "${vault:K}"},
                    oauth_connection_id=oauth_connection_id,
                ),
            ]
        )
        sandbox = _make_sandbox(config)
        sandbox.mcp_registry = MagicMock()
        # Byte-identical schemas on both sides: only the binding differs.
        sandbox.mcp_registry.get_all_tools = MagicMock(return_value=self.TOOLS)
        return sandbox

    async def _sync(
        self, sandbox, remote_manifest, *, mid_sync=None, installing=None, migrating=None
    ):
        """Drive the real sync against a sandbox already holding
        ``remote_manifest``, with every upload/exec seam stubbed."""
        sandbox._wait_ready = AsyncMock()
        sandbox.ensure_sandbox_ready = AsyncMock(side_effect=mid_sync)
        sandbox._prune_disabled_tool_modules = AsyncMock()
        sandbox.adownload_file_bytes = AsyncMock(return_value=None)
        sandbox._read_unified_manifest = AsyncMock(return_value=remote_manifest)
        sandbox._install_tool_modules = AsyncMock(side_effect=installing)
        sandbox._start_internal_mcp_servers = AsyncMock()
        sandbox._write_unified_manifest = AsyncMock()
        sandbox._cleanup_legacy_manifests = AsyncMock()
        sandbox._upload_mcp_server_files_impl = AsyncMock()
        sandbox._upload_internal_packages = AsyncMock()

        async def no_move(_runtime, _work_dir, remote_layout, **_):
            return remote_layout

        with patch(
            "harness.core.sandbox.assets.run_layout_migrations", migrating or no_move
        ):
            return await sandbox.sync_sandbox_assets(reusing_sandbox=True)

    @pytest.mark.asyncio
    async def test_a_registry_a_sibling_installs_mid_sync_is_neither_published_nor_undone(self):
        """A sibling workspace's connector install reassigns the sandbox's
        registry under no lock, while this workspace's sync awaits."""
        pre_connect = await self._sandbox()._compute_sandbox_manifest()
        bound = self._sandbox(oauth_connection_id="conn-1")
        own, siblings = bound.mcp_registry, MagicMock()
        siblings.get_all_tools = MagicMock(return_value={})

        async def sibling_installs():
            bound.mcp_registry = siblings

        with asset_sync_context(mcp_registry=own, mcp_servers=None, vault_secrets=None):
            await self._sync(bound, pre_connect, mid_sync=sibling_installs)

        assert bound._install_tool_modules.await_args.kwargs["mcp_registry"] is own
        assert bound.mcp_registry is siblings

    @pytest.mark.asyncio
    async def test_binding_flip_regenerates_the_client(self):
        """Connect-then-sync on a warm sandbox: the manifest the sandbox wrote
        before the connect no longer matches, so mcp_client.py is regenerated.
        Without it the sandbox keeps dialing the vendor directly with the
        headers the connection displaced."""
        pre_connect = await self._sandbox()._compute_sandbox_manifest()

        bound = self._sandbox(oauth_connection_id="conn-1")
        result = await self._sync(bound, pre_connect)

        assert "tool_modules" in result.refreshed_modules
        bound._install_tool_modules.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_unchanged_binding_regenerates_nothing(self):
        """Negative control: a sync with nothing moved must stay a no-op, or the
        assertion above would pass on an unconditional re-upload."""
        settled = await self._sandbox(
            oauth_connection_id="conn-1"
        )._compute_sandbox_manifest()

        same = self._sandbox(oauth_connection_id="conn-1")
        result = await self._sync(same, settled)

        assert result.refreshed_modules == []
        same._install_tool_modules.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_sync_that_writes_holds_every_workspace_until_it_ends(self):
        """The wrappers and client it replaces are what a sibling workspace's
        commands import, so the sibling's calls wait at the gate meanwhile."""
        pre_connect = await self._sandbox()._compute_sandbox_manifest()
        bound = self._sandbox(oauth_connection_id="conn-1")
        settled_mid_write: list[bool] = []

        async def installing(**_):
            settled_mid_write.append(bound.assets.settled("a-sibling"))

        await self._sync(bound, pre_connect, installing=installing)

        assert settled_mid_write == [False]
        assert bound.assets.settled("a-sibling")

    @pytest.mark.asyncio
    async def test_a_sync_that_fails_mid_write_lets_every_workspace_go(self):
        pre_connect = await self._sandbox()._compute_sandbox_manifest()
        bound = self._sandbox(oauth_connection_id="conn-1")

        async def refused(**_):
            raise RuntimeError("install refused")

        with pytest.raises(RuntimeError, match="install refused"):
            await self._sync(bound, pre_connect, installing=refused)

        assert bound.assets.settled("a-sibling")

    @pytest.mark.asyncio
    async def test_a_sync_with_nothing_to_write_holds_no_workspace(self):
        """Most syncs compare and return, and a sibling pays nothing for them."""
        settled = await self._sandbox(
            oauth_connection_id="conn-1"
        )._compute_sandbox_manifest()
        same = self._sandbox(oauth_connection_id="conn-1")
        same.assets.hold_computer = MagicMock(wraps=same.assets.hold_computer)

        await self._sync(same, settled)

        same.assets.hold_computer.assert_not_called()

    @pytest.mark.asyncio
    async def test_a_sync_that_only_rewrites_the_vault_holds_every_workspace_for_it(self):
        """The vault file is one for the whole computer, and it is written
        before the sync knows whether any module changed."""
        settled = await self._sandbox(
            oauth_connection_id="conn-1"
        )._compute_sandbox_manifest()
        same = self._sandbox(oauth_connection_id="conn-1")
        same.runtime = MagicMock()
        settled_mid_upload: list[bool] = []

        async def upload(call, *_args, **_kwargs):
            if call is same.runtime.upload_file:
                settled_mid_upload.append(same.assets.settled("a-sibling"))

        same._runtime_call = AsyncMock(side_effect=upload)
        with (
            patch(
                "harness.core.sandbox.assets._read_vault_digest",
                AsyncMock(return_value=None),
            ),
            asset_sync_context(
                mcp_registry=same.mcp_registry,
                mcp_servers=None,
                vault_secrets={"KEY": "value"},
            ),
        ):
            result = await self._sync(same, settled)

        assert result.refreshed_modules == []
        assert settled_mid_upload == [False]
        assert same.assets.settled("a-sibling")

    @pytest.mark.asyncio
    async def test_a_sync_that_owes_a_layout_migration_holds_every_workspace_for_it(self):
        """The migration moves the folders the workspaces work in, before the
        sync has compared a single module."""
        from harness.core.sandbox.migration import CURRENT_LAYOUT_VERSION

        behind = {
            **await self._sandbox(oauth_connection_id="conn-1")._compute_sandbox_manifest(),
            "layout_version": CURRENT_LAYOUT_VERSION - 1,
        }
        same = self._sandbox(oauth_connection_id="conn-1")
        settled_mid_move: list[bool] = []

        async def migrating(_runtime, _work_dir, _remote_layout, **_):
            settled_mid_move.append(same.assets.settled("a-sibling"))
            return CURRENT_LAYOUT_VERSION

        await self._sync(same, behind, migrating=migrating)

        assert settled_mid_move == [False]
        assert same.assets.settled("a-sibling")


class TestInternalPackagesUpload:
    """``vault.py`` is hashed into the ``internal_packages`` version, so the
    manifest may only record that version once the helper is really there."""

    @pytest.mark.asyncio
    async def test_a_failed_vault_helper_upload_leaves_the_set_unstamped(self):
        sandbox = _make_sandbox(_make_config(servers=[_builtin("yfinance")]))
        sandbox.mcp_registry = MagicMock()
        sandbox.mcp_registry.get_all_tools = MagicMock(return_value={})
        remote = await sandbox._compute_sandbox_manifest()
        remote["modules"]["internal_packages"]["version"] = "before-this-helper"

        def refuse_vault(dest: str) -> None:
            if dest.endswith("/vault.py"):
                raise RuntimeError("upload refused")

        async def upload_files(batch):
            for _, dest in batch:
                refuse_vault(dest)

        async def upload_file(_content, dest):
            refuse_vault(dest)

        runtime = with_runtime_deadlines(AsyncMock(spec=SandboxRuntime))
        runtime.exec.return_value = ExecResult(stdout="", stderr="", exit_code=0)
        runtime.upload_files.side_effect = upload_files
        runtime.upload_file.side_effect = upload_file
        sandbox.runtime = runtime
        sandbox.provider.is_transient_error = MagicMock(return_value=False)

        sandbox._wait_ready = AsyncMock()
        sandbox.ensure_sandbox_ready = AsyncMock()
        sandbox._prune_disabled_tool_modules = AsyncMock()
        sandbox.adownload_file_bytes = AsyncMock(return_value=None)
        sandbox._read_unified_manifest = AsyncMock(return_value=remote)
        sandbox._install_tool_modules = AsyncMock()
        sandbox._start_internal_mcp_servers = AsyncMock()
        sandbox._write_unified_manifest = AsyncMock()
        sandbox._cleanup_legacy_manifests = AsyncMock()
        with (
            patch("harness.core.sandbox.assets.run_layout_migrations", AsyncMock()),
            pytest.raises(RuntimeError, match="upload refused"),
        ):
            await sandbox.sync_sandbox_assets(reusing_sandbox=True)

        # Stamping here would record a helper that never landed, and the next
        # sync would see nothing left to redo.
        sandbox._write_unified_manifest.assert_not_awaited()


# ---------------------------------------------------------------------------
# A workspace joining a computer whose union is already current
# ---------------------------------------------------------------------------


class TestWorkspaceOverlayGate:
    """The overlay needs a gate of its own, and a folder it can be told.

    The shared manifest cannot prove that a particular workspace installed its
    current tool schemas. The union ledger records that version per claim.
    The folder has to
    be passed in too: a sync runs at session acquisition, outside the turn that
    binds the project, so reading the ambient one would build every overlay for
    the computer root.
    """

    TOOLS = {
        "yfinance": [MCPToolInfo("quote", "", {"type": "object"}, "yfinance")]
    }
    DIR = "alpha-ab12"
    WORKSPACE = "ws-alpha"

    def _sandbox(self):
        sandbox = _make_sandbox(_make_config(servers=[_builtin("yfinance")]))
        sandbox.mcp_registry = MagicMock()
        sandbox.mcp_registry.get_all_tools = MagicMock(return_value=self.TOOLS)
        return sandbox

    def _ledger(self, *claims):
        return {
            "schema_version": 1,
            "union_version": 3,
            "claims": {"yfinance": sorted(claims)},
            "servers": {"yfinance": {"enabled": True}},
        }

    async def _settled_sync(self, sandbox, ledger, *, remote_manifest=None, **kwargs):
        """A sync whose every module hash already matches the sandbox."""
        settled = remote_manifest or await self._sandbox()._compute_sandbox_manifest()
        sandbox._wait_ready = AsyncMock()
        sandbox.ensure_sandbox_ready = AsyncMock()
        sandbox._prune_disabled_tool_modules = AsyncMock(
            side_effect=kwargs.pop("prune", None)
        )
        sandbox._read_unified_manifest = AsyncMock(return_value=settled)
        sandbox._install_tool_modules = AsyncMock()
        sandbox._start_internal_mcp_servers = AsyncMock()
        sandbox._write_unified_manifest = AsyncMock()
        sandbox._cleanup_legacy_manifests = AsyncMock()
        sandbox._upload_mcp_server_files_impl = AsyncMock(return_value=set())
        sandbox._prune_mcp_server_files = AsyncMock()
        sandbox._upload_internal_packages = AsyncMock(
            return_value=kwargs.pop("packages_replaced", False)
        )
        sandbox.adownload_file_bytes = AsyncMock(
            return_value=json.dumps(ledger).encode("utf-8"),
            side_effect=kwargs.pop("ledger_error", None),
        )
        with patch(
            "harness.core.sandbox.assets.run_layout_migrations",
            AsyncMock(return_value=settled["layout_version"]),
        ):
            return await sandbox.sync_sandbox_assets(
                reusing_sandbox=True,
                project=kwargs.pop("project", ProjectContext(self.WORKSPACE, self.DIR)),
                **kwargs,
            )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("provider", ["ssh", "daytona", "e2b", "docker"])
    async def test_ledger_read_failure_stops_before_server_uploads(self, provider):
        sandbox = self._sandbox()
        sandbox.provider = fake_provider(provider)
        sandbox.adownload_file_bytes_capped = AsyncMock(return_value=b"")
        failed = asyncio.Event()
        release = asyncio.Event()
        finished = asyncio.Event()

        async def prune(**kwargs):
            await release.wait()
            assert sandbox._tool_refresh_lock.locked()
            finished.set()

        async def fail(path):
            failed.set()
            raise TimeoutError("ledger unavailable")

        sync = asyncio.create_task(
            self._settled_sync(sandbox, {}, ledger_error=fail, prune=prune, force_refresh=True)
        )
        try:
            await asyncio.wait_for(failed.wait(), timeout=5)
            # Give the failed read's callback a chance to release the lock.
            await asyncio.sleep(0)
            assert not sync.done()
        finally:
            release.set()
            with pytest.raises(TimeoutError, match="ledger unavailable"):
                await sync
        assert finished.is_set()
        sandbox._upload_mcp_server_files_impl.assert_not_awaited()
        sandbox._install_tool_modules.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("repaired", [False, True])
    async def test_retirement_restarts_daemon_only_on_repair(self, repaired):
        sandbox = self._sandbox()
        sandbox.provider = fake_provider("ssh")
        manifest = await sandbox._compute_sandbox_manifest()
        version = manifest["modules"]["internal_packages"]["version"]
        receipt = f"{version}:~{'a' * 32}".encode()
        sandbox.adownload_file_bytes_capped = AsyncMock(return_value=receipt)
        ledger = self._ledger(self.WORKSPACE)
        ledger["publication"] = "batch"
        ledger["tool_versions"] = {
            self.WORKSPACE: manifest["modules"]["tool_modules"]["version"]
        }
        await self._settled_sync(
            sandbox, ledger, remote_manifest=manifest, packages_replaced=repaired
        )
        sandbox._upload_internal_packages.assert_awaited_once()
        assert sandbox._upload_internal_packages.await_args.kwargs["expected_receipt"] == receipt
        if repaired:
            sandbox._start_internal_mcp_servers.assert_awaited_once_with(replace=True)
        else:
            sandbox._start_internal_mcp_servers.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_failed_replacement_retries_without_reuploading(self):
        sandbox = self._sandbox()
        manifest = await sandbox._compute_sandbox_manifest()
        manifest["modules"]["internal_packages"]["version"] = "previous"
        ledger = await self._current_ledger(sandbox)
        sandbox.mcp_server_sessions = {"supervisor": {"started": False}}
        await self._settled_sync(sandbox, ledger, remote_manifest=manifest)
        pending = sandbox._write_unified_manifest.await_args.args[0]
        assert pending["supervisor_restart_pending"]

        other = self._sandbox()
        other.mcp_server_sessions = {"supervisor": {"started": True}}
        await self._settled_sync(other, ledger, remote_manifest=pending)
        other._start_internal_mcp_servers.assert_awaited_once_with(replace=True)
        other._upload_internal_packages.assert_not_awaited()
        other._install_tool_modules.assert_not_awaited()
        complete = other._write_unified_manifest.await_args.args[0]
        assert "supervisor_restart_pending" not in complete
        await self._settled_sync(other, ledger, remote_manifest=complete)
        other._start_internal_mcp_servers.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_workspace_with_no_claim_gets_its_overlay(self):
        sandbox = self._sandbox()
        result = await self._settled_sync(sandbox, self._ledger("ws-sibling"))

        assert "tool_modules" in result.refreshed_modules
        sandbox._install_tool_modules.assert_awaited_once()
        project = sandbox._install_tool_modules.await_args.kwargs["project"]
        assert (project.workspace_id, project.dir_name) == (self.WORKSPACE, self.DIR)

    @pytest.mark.asyncio
    async def test_a_workspace_that_already_claims_the_union_is_left_alone(self):
        """Negative control: without it the assertion above would pass on an
        unconditional re-install of every warm sync."""
        sandbox = self._sandbox()
        manifest = await sandbox._compute_sandbox_manifest()
        ledger = self._ledger("ws-sibling", self.WORKSPACE)
        ledger["tool_versions"] = {
            self.WORKSPACE: manifest["modules"]["tool_modules"]["version"]
        }
        result = await self._settled_sync(sandbox, ledger)

        assert result.refreshed_modules == []
        sandbox._install_tool_modules.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_sibling_discovery_does_not_satisfy_this_workspaces_install(self):
        sandbox = self._sandbox()
        manifest = await sandbox._compute_sandbox_manifest()
        version = manifest["modules"]["tool_modules"]["version"]
        ledger = self._ledger("ws-sibling", self.WORKSPACE)
        ledger["tool_versions"] = {
            "ws-sibling": version,
            self.WORKSPACE: "before-discovery",
        }

        result = await self._settled_sync(sandbox, ledger)

        assert "tool_modules" in result.refreshed_modules
        sandbox._install_tool_modules.assert_awaited_once_with(
            project=ProjectContext(self.WORKSPACE, self.DIR),
            tool_version=version,
            union_ledger=ledger,
            mcp_registry=sandbox.mcp_registry,
        )

    @pytest.mark.asyncio
    async def test_siblings_last_manifest_does_not_reinstall_current_overlay(self):
        sandbox = self._sandbox()
        manifest = await sandbox._compute_sandbox_manifest()
        version = manifest["modules"]["tool_modules"]["version"]
        ledger = self._ledger("ws-sibling", self.WORKSPACE)
        ledger["tool_versions"] = {self.WORKSPACE: version}
        manifest["modules"]["tool_modules"]["version"] = "siblings-different-tools"

        result = await self._settled_sync(sandbox, ledger, remote_manifest=manifest)

        assert result.refreshed_modules == []
        sandbox._install_tool_modules.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("force", "existing"), [(False, False), (False, True), (True, False), (True, True)]
    )
    async def test_ssh_bare_start_never_claims_tools_for_the_root(self, force, existing):
        sandbox = self._sandbox()
        sandbox.provider = fake_provider("ssh")
        manifest = await sandbox._compute_sandbox_manifest()
        previous = {"version": "sibling", "source_versions": {"overlay_selection": "prior"}}
        if existing:
            manifest["modules"]["tool_modules"] = previous.copy()
            manifest["modules"]["mcp_servers"] = {"version": "prior"}
        else:
            manifest["modules"].pop("tool_modules")
            manifest["modules"].pop("mcp_servers")
        sandbox.adownload_file_bytes_capped = AsyncMock(
            return_value=manifest["modules"]["internal_packages"]["version"].encode()
        )
        result = await self._settled_sync(
            sandbox, self._ledger("sibling"), remote_manifest=manifest,
            project=None, force_refresh=force,
        )
        sandbox.adownload_file_bytes.assert_not_awaited()
        assert "tool_modules" not in result.refreshed_modules
        assert "mcp_servers" not in result.refreshed_modules
        sandbox._upload_mcp_server_files_impl.assert_not_awaited()
        sandbox._prune_mcp_server_files.assert_not_awaited()
        sandbox._install_tool_modules.assert_not_awaited()
        sandbox._prune_disabled_tool_modules.assert_not_awaited()
        if force:
            sandbox._write_unified_manifest.assert_awaited_once()
        if sandbox._write_unified_manifest.await_count:
            written = sandbox._write_unified_manifest.await_args.args[0]
            if existing:
                assert written["modules"]["tool_modules"] == previous
                assert written["modules"]["mcp_servers"] == {"version": "prior"}
            else:
                assert "tool_modules" not in written["modules"]
                assert "mcp_servers" not in written["modules"]

    @pytest.mark.asyncio
    async def test_ssh_bare_repair_waits_for_workspace_tool_publication(self):
        sandbox = self._sandbox()
        sandbox.provider = fake_provider("ssh")
        ledger = await self._current_ledger(sandbox)
        installer = sandbox.asset_installer
        with (
            patch.object(installer, "_state", AsyncMock(return_value=(b"", "repair"))),
            patch.object(installer, "finish_repair", AsyncMock()) as finish,
        ):
            await self._settled_sync(sandbox, ledger, project=None)
            sandbox._install_tool_modules.assert_not_awaited()
            finish.assert_not_awaited()
            await self._settled_sync(sandbox, ledger)
            sandbox._install_tool_modules.assert_awaited_once()
            finish.assert_awaited_once_with(sandbox, "repair")

    @pytest.mark.asyncio
    async def test_ssh_root_repairs_an_interrupted_install_with_a_current_manifest(self):
        self.DIR = ""
        sandbox = self._sandbox()
        sandbox.provider = fake_provider("ssh")
        manifest = await sandbox._compute_sandbox_manifest()
        sandbox.adownload_file_bytes_capped = AsyncMock(
            return_value=manifest["modules"]["internal_packages"]["version"].encode()
        )
        ledger = self._ledger(self.WORKSPACE)
        ledger["tool_versions"] = {}

        result = await self._settled_sync(sandbox, ledger, remote_manifest=manifest)

        assert result.refreshed_modules == ["tool_modules"]
        sandbox._install_tool_modules.assert_awaited_once()
        sandbox._upload_internal_packages.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_overlay_selection_change_refreshes_tools_once_without_daemon_restart(self):
        sandbox = self._sandbox()
        with patch("harness.core.sandbox.assets.OVERLAY_SELECTION_VERSION", "older"):
            ledger = await self._current_ledger(sandbox)
            older = await sandbox._compute_sandbox_manifest()

        result = await self._settled_sync(sandbox, ledger, remote_manifest=older)
        assert result.refreshed_modules == ["tool_modules"]
        sandbox._start_internal_mcp_servers.assert_awaited_once_with(replace=False)
        ledger["tool_versions"][self.WORKSPACE] = sandbox._install_tool_modules.await_args.kwargs["tool_version"]

        written = sandbox._write_unified_manifest.await_args.args[0]
        await self._settled_sync(sandbox, ledger, remote_manifest=written)
        sandbox._install_tool_modules.assert_not_awaited()
        sandbox._start_internal_mcp_servers.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("legacy", [False, True])
    async def test_ssh_cleanup_retries_with_current_tool_version(self, legacy):
        sandbox = self._sandbox()
        sandbox.provider = fake_provider("ssh")
        manifest = await sandbox._compute_sandbox_manifest()
        sandbox.adownload_file_bytes_capped = AsyncMock(
            return_value=manifest["modules"]["internal_packages"]["version"].encode()
        )
        ledger = await self._current_ledger(sandbox)
        if not legacy:
            ledger["publication"] = "batch"
            ledger["pending_files"] = {"demo": {"demo.py": ["hash"]}}
        await self._settled_sync(sandbox, ledger, remote_manifest=manifest)
        sandbox._install_tool_modules.assert_awaited_once()
        ledger.pop("pending_files", None)
        ledger["publication"] = "clean"
        await self._settled_sync(sandbox, ledger, remote_manifest=manifest)
        sandbox._install_tool_modules.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_legacy_claim_without_install_version_is_rebuilt(self):
        sandbox = self._sandbox()

        result = await self._settled_sync(
            sandbox, self._ledger("ws-sibling", self.WORKSPACE)
        )

        assert "tool_modules" in result.refreshed_modules
        sandbox._install_tool_modules.assert_awaited_once()

    async def _current_ledger(self, sandbox):
        manifest = await sandbox._compute_sandbox_manifest()
        ledger = self._ledger("ws-sibling", self.WORKSPACE)
        ledger["tool_versions"] = {
            self.WORKSPACE: manifest["modules"]["tool_modules"]["version"]
        }
        return ledger

    @pytest.mark.asyncio
    async def test_a_rebuild_installs_a_current_overlay_and_reuploads_nothing_shared(
        self,
    ):
        """A rebuild is for one workspace's damaged overlay; the files its
        siblings share still follow the manifest."""
        sandbox = self._sandbox()
        ledger = await self._current_ledger(sandbox)

        result = await self._settled_sync(sandbox, ledger, rebuild_overlay=True)

        assert result.refreshed_modules == ["tool_modules"]
        sandbox._install_tool_modules.assert_awaited_once()
        sandbox._upload_mcp_server_files_impl.assert_not_awaited()
        sandbox._upload_internal_packages.assert_not_awaited()

    @pytest.mark.parametrize(
        ("stale", "replace"),
        [
            (None, False),
            ("client", True),
            ("mcp_servers", True),
            ("internal_packages", True),
        ],
        ids=["same-code", "client-changed", "servers-changed", "packages-changed"],
    )
    @pytest.mark.asyncio
    async def test_the_daemon_is_replaced_only_when_it_runs_code_this_sync_replaced(
        self, stale, replace
    ):
        """A replacement waits out the calls the daemon is running, a
        sibling workspace's included, so one on current code is left be."""
        sandbox = self._sandbox()
        manifest = await sandbox._compute_sandbox_manifest()
        if stale == "client":
            versions = manifest["modules"]["tool_modules"]["source_versions"]
            versions["client_codegen"] = "before-this-sync"
        elif stale:
            manifest["modules"][stale]["version"] = "before-this-sync"

        await self._settled_sync(
            sandbox, self._ledger("ws-sibling"), remote_manifest=manifest
        )

        sandbox._start_internal_mcp_servers.assert_awaited_once_with(replace=replace)

    @pytest.mark.asyncio
    async def test_packages_replaced_under_a_current_overlay_still_replace_the_daemon(
        self,
    ):
        """The daemon's own package ships with the internal packages, which
        no workspace's tool version covers: waiting for the next install
        could leave it on the old code until the computer stops."""
        sandbox = self._sandbox()
        manifest = await sandbox._compute_sandbox_manifest()
        manifest["modules"]["internal_packages"]["version"] = "before-this-sync"

        await self._settled_sync(
            sandbox, await self._current_ledger(sandbox), remote_manifest=manifest
        )

        sandbox._install_tool_modules.assert_not_awaited()
        sandbox._start_internal_mcp_servers.assert_awaited_once_with(replace=True)

    @pytest.mark.asyncio
    async def test_the_prune_is_told_the_same_folder(self):
        """A disable withdraws a wrapper from the folder that disabled it, so
        the prune cannot be left reading the ambient project either."""
        sandbox = self._sandbox()
        await self._settled_sync(sandbox, self._ledger(self.WORKSPACE))

        project = sandbox._prune_disabled_tool_modules.await_args.kwargs["project"]
        assert (project.workspace_id, project.dir_name) == (self.WORKSPACE, self.DIR)


# ---------------------------------------------------------------------------
# The claim probe the sync and the session manager share
# ---------------------------------------------------------------------------


class TestTheClaimProbe:
    """One definition of "this workspace still owes itself an overlay".

    The sync reads it to decide whether to install, and a session manager
    reads it to decide whether to run a sync at all for a project joining a
    machine another one provisioned. Two copies of the answer would let those
    two disagree, which reads as a workspace with no wrappers and no gate.
    """

    DIR = "alpha-ab12"
    WORKSPACE = "ws-alpha"

    def _sandbox(self, ledger=None, *, registry=True, unreadable=False):
        sandbox = _make_sandbox(_make_config(servers=[_builtin("yfinance")]))
        sandbox.mcp_registry = MagicMock() if registry else None
        sandbox.adownload_file_bytes = AsyncMock(
            side_effect=FileNotFoundError("no ledger") if unreadable else None,
        )
        if not unreadable:
            sandbox.adownload_file_bytes.return_value = json.dumps(ledger or {}).encode(
                "utf-8"
            )
        return sandbox

    def _project(self, dir_name=None):
        return ProjectContext(
            workspace_id=self.WORKSPACE,
            dir_name=self.DIR if dir_name is None else dir_name,
        )

    def _ledger(self, *claims):
        return {"workspace_id": self.WORKSPACE if self.WORKSPACE in claims else "other", "servers": {"yfinance": {}}}

    @pytest.mark.asyncio
    async def test_a_workspace_the_ledger_omits_owes_itself_one(self):
        sandbox = self._sandbox(self._ledger("ws-sibling", "_root"))

        assert await overlay_claim_missing(sandbox, self._project()) is True

    @pytest.mark.asyncio
    async def test_a_workspace_the_ledger_names_owes_nothing(self):
        sandbox = self._sandbox(self._ledger("ws-sibling", self.WORKSPACE))

        assert await overlay_claim_missing(sandbox, self._project()) is False

    @pytest.mark.asyncio
    async def test_an_unreadable_ledger_reads_as_owing(self):
        """A sandbox whose union predates the ledger has no claims to hold, and
        one sync is the cheap way to be wrong about it."""
        sandbox = self._sandbox(unreadable=True)

        assert await overlay_claim_missing(sandbox, self._project()) is True

    @pytest.mark.asyncio
    async def test_the_machine_root_requires_its_own_config(self):
        """A project that owns the root imports the union directly, so there is
        no folder an overlay could go in."""
        sandbox = self._sandbox(self._ledger("ws-sibling"))

        assert await overlay_claim_missing(sandbox, self._project(dir_name="")) is True
        sandbox.adownload_file_bytes.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_a_sandbox_with_no_registry_still_requires_config(self):
        sandbox = self._sandbox(self._ledger("ws-sibling"), registry=False)

        assert await overlay_claim_missing(sandbox, self._project()) is True
        sandbox.adownload_file_bytes.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_the_sandbox_answers_for_a_caller_outside_this_package(self):
        """The seam the session manager codes against: it holds a workspace id
        and a folder, and must not have to build a view or reach into the
        sandbox to ask."""
        sandbox = self._sandbox(self._ledger("ws-sibling"))

        assert (
            await sandbox.workspace_overlay_missing(
                workspace_id=self.WORKSPACE, dir_name=self.DIR
            )
            is True
        )


# ---------------------------------------------------------------------------
# Regression #3 — doc filename can't traverse out of the docs dir
# ---------------------------------------------------------------------------


class TestDocPathTraversal:
    """A hostile workspace tool name maps to a contained doc filename."""

    def _doc_path(self, work_dir, server_name, tool_name, source):
        # The shipped helper, not a copy of it: this test used to re-derive the
        # filename, which is the same duplication that let a doc survive the
        # sweep meant to delete it.
        name = doc_name(tool_name, source == "user")
        docs = SandboxLayout(work_dir).tools_docs
        return f"{docs}/{server_name}/{name}.md"

    def test_traversal_name_is_contained(self):
        work_dir = "/home/workspace"
        server = "user_srv"
        base = f"{SandboxLayout(work_dir).tools_docs}/{server}/"
        for hostile in ("../mcp_client", "../../_internal/.vault_secrets", "a/b", ".."):
            path = self._doc_path(work_dir, server, hostile, "user")
            assert path.startswith(base)
            # No traversal component or separator escapes the server's docs dir.
            assert ".." not in path[len(base):]
            assert "/" not in path[len(base):].removesuffix(".md")

    def test_builtin_doc_path_unchanged(self):
        # Builtin names are already valid identifiers ⇒ byte-identical path.
        work_dir = "/home/workspace"
        path = self._doc_path(work_dir, "market", "get_price", "builtin")
        assert path == "/home/workspace/.agents/tools/docs/market/get_price.md"


# ---------------------------------------------------------------------------
# Stale per-tool docs are swept, not just stale server dirs
# ---------------------------------------------------------------------------


class TestStaleDocSweep:
    """A tool that leaves a server's set loses its doc in the same sync.

    The wrapper module is one file rewritten whole, so it drops a withdrawn
    tool for free. ``tools/docs/<server>/`` is one file per tool and drops
    nothing on its own, and the tool guide points the agent at that directory
    as the answer to "what can this server do". Capability consent withdraws
    tools on a user toggle, so without this the agent goes on reading that it
    may place live orders for someone who declined exactly that.

    The sweep runs inside the sandbox now, so it has two halves: the host
    publishes which docs each server still has (``expectedDocs`` in the
    uploaded args), and the reconcile deletes every other ``.md`` beside them.
    These drive the real host and the real prune, joined by the host's own
    argument, because a faithful list and a pass that ignores it read the same
    from either side alone.
    """

    WORK_DIR = "/home/workspace"
    DIR = "broker-ab12"

    _OK = json.dumps(
        {
            "status": "ok",
            "unionVersion": 1,
            "unionServers": ["broker"],
            "orphaned": [],
            "pruned": [],
            "swept": [],
            "linked": 1,
        }
    )

    def _sandbox(self, tools, *, stdout=None):
        config = _make_config(
            servers=[_connector("broker", transport="http", url="https://example.test/mcp")]
        )
        sandbox = _make_sandbox(config)
        sandbox._work_dir = self.WORK_DIR
        sandbox.mcp_registry = MagicMock()
        sandbox.mcp_registry.get_all_tools = MagicMock(return_value=tools)
        sandbox.runtime = MagicMock()
        # The two config builders return real dicts: both are JSON written into
        # the upload batch, so a MagicMock there fails at serialization rather
        # than at the assertion.
        sandbox.tool_generator = MagicMock()
        sandbox.tool_generator.compose_mcp_client_code = MagicMock(return_value="")
        sandbox.tool_generator.generate_client_config = MagicMock(
            return_value={"servers": {name: {"transport": "http"} for name in tools}}
        )
        sandbox.tool_generator.generate_workspace_tool_config = MagicMock(
            return_value={"servers": {name: {"enabled": True} for name in tools}}
        )
        sandbox.tool_generator.generate_tool_module = MagicMock(return_value="")
        sandbox.tool_generator.generate_tool_documentation = MagicMock(return_value="")
        sandbox._runtime_call = AsyncMock(
            return_value=ExecResult(
                stdout=self._OK if stdout is None else stdout, stderr="", exit_code=0
            )
        )
        return sandbox

    async def _reconcile_args(self, tools):
        """The args file the host uploads for the in-sandbox pass."""
        sandbox = self._sandbox(tools)
        await install_tool_modules(
            sandbox,
            project=ProjectContext("ws-broker", self.DIR),
            mcp_registry=sandbox.mcp_registry,
            union_ledger={},
        )
        return self._uploaded_args(sandbox)

    @staticmethod
    def _uploaded_args(sandbox):
        archive = sandbox._runtime_call.await_args_list[0].args[1]
        with tarfile.open(fileobj=io.BytesIO(archive), mode="r:gz") as batch:
            return json.load(batch.extractfile("index.json"))["args"]

    async def _sweep(self, tmp_path, tools, on_disk):
        """One server's docs after the real pass over a real directory."""
        args = await self._reconcile_args(tools)
        docs = tmp_path / "docs"
        (docs / "broker").mkdir(parents=True)
        for name in on_disk:
            (docs / "broker" / name).touch()
        prune = partial(
            prune_union,
            union_tools=str(tmp_path / "tools"),
            union_docs=str(docs),
            expected=args["expectedDocs"],
            legacy_client=str(tmp_path / "tools" / "mcp_client.py"),
        )
        gone = prune([])
        return sorted(p.name for p in (docs / "broker").iterdir()), gone

    @pytest.mark.asyncio
    async def test_a_builtin_this_worker_never_reached_is_held(self):
        tools = {"broker": [MCPToolInfo("get_quote", "", {}, "broker")]}
        sandbox = self._sandbox(tools)
        sandbox.config.mcp.servers = [
            *sandbox.config.mcp.servers,
            _builtin("market", transport="http", url="https://market.test/mcp"),
            _builtin("news", transport="http", url="https://news.test/mcp", enabled=False),
        ]
        sandbox.mcp_registry.failed_builtin_remote = {"market": "down", "news": "down"}

        await install_tool_modules(
            sandbox,
            project=ProjectContext("ws-broker", self.DIR),
            mcp_registry=sandbox.mcp_registry,
            union_ledger={},
        )

        args = self._uploaded_args(sandbox)
        assert args["held"] == ["market"]
        assert set(args["servers"]) == {"broker"}

    @pytest.mark.asyncio
    async def test_a_withdrawn_tools_doc_is_removed(self, tmp_path):
        tools = {"broker": [MCPToolInfo("get_quote", "", {}, "broker")]}
        left, gone = await self._sweep(
            tmp_path, tools, ["get_quote.md", "place_order.md"]
        )
        assert left == ["get_quote.md"]
        assert [os.path.basename(p) for p in gone] == ["place_order.md"]

    @pytest.mark.asyncio
    async def test_a_surviving_tools_doc_is_left_alone(self, tmp_path):
        tools = {
            "broker": [
                MCPToolInfo("get_quote", "", {}, "broker"),
                MCPToolInfo("place_order", "", {}, "broker"),
            ]
        }
        left, gone = await self._sweep(
            tmp_path, tools, ["get_quote.md", "place_order.md"]
        )
        assert left == ["get_quote.md", "place_order.md"]
        assert gone == []

    @pytest.mark.asyncio
    async def test_a_failed_sweep_is_not_reported_as_a_clean_one(self):
        """A silent failure is indistinguishable from never sweeping.

        The sync would go on to stamp the manifest current, so the doc for a
        declined tool would survive every later sync too. The pass reports its
        own failure now, and the host has to turn that into a raise.
        """
        tools = {"broker": [MCPToolInfo("get_quote", "", {}, "broker")]}
        sandbox = self._sandbox(
            tools,
            stdout=json.dumps(
                {"status": "error", "error": "cannot remove place_order.md: denied"}
            ),
        )
        with pytest.raises(ToolOverlayError, match="cannot remove"):
            await install_tool_modules(
                sandbox,
                project=ProjectContext("ws-broker", self.DIR),
                mcp_registry=sandbox.mcp_registry,
                union_ledger={},
            )

    def test_a_path_another_writer_took_is_not_a_failure(
        self, tmp_path, monkeypatch
    ):
        """A writer racing the prune does not end the sync.

        A path gone between the check and the unlink, or a file landing in a
        tree mid-delete, leaves this pass nothing it could do, so the prune
        reports what is on disk instead of failing.
        """
        docs = tmp_path / "docs"
        (docs / "broker").mkdir(parents=True)
        (docs / "broker" / "place_order.md").touch()
        (docs / "retired").mkdir()
        prune = partial(
            prune_union,
            union_tools=str(tmp_path / "tools"),
            union_docs=str(docs),
            expected={"broker": []},
            legacy_client=str(tmp_path / "tools" / "mcp_client.py"),
        )
        real_unlink = os.unlink

        def taken_first(path, *args, **kwargs):
            real_unlink(path, *args, **kwargs)
            raise FileNotFoundError(errno.ENOENT, "No such file or directory", path)

        def written_into(path, *args, **kwargs):
            raise OSError(errno.ENOTEMPTY, "Directory not empty", path)

        with monkeypatch.context() as m:
            m.setattr(os, "unlink", taken_first)
            m.setattr(shutil, "rmtree", written_into)
            gone = prune(["retired"])

        assert gone == [str(docs / "broker" / "place_order.md")]
        assert (docs / "retired").is_dir()

    @pytest.mark.asyncio
    async def test_an_unlistable_docs_dir_is_not_read_as_nothing_to_sweep(
        self, tmp_path, capsys
    ):
        """An absent directory is genuinely empty; anything else is a failure.

        ``listdir`` swallows FileNotFoundError only, so a docs path that cannot
        be listed ends the pass instead of reading as "no stale docs here".
        """
        expected = {"broker": ["get_quote.md"]}
        prune = partial(
            prune_union,
            union_tools=str(tmp_path / "tools"),
            union_docs=str(tmp_path / "docs"),
            expected=expected,
            legacy_client=str(tmp_path / "tools" / "mcp_client.py"),
        )
        assert prune([]) == []

        (tmp_path / "docs").mkdir()
        (tmp_path / "docs" / "broker").touch()
        with pytest.raises(SystemExit):
            prune([])
        assert json.loads(capsys.readouterr().out)["status"] == "error"

    @pytest.mark.asyncio
    async def test_a_sanitized_name_matches_the_doc_the_writer_produced(self, tmp_path):
        """The sweep and the writer derive the filename the same way.

        A user-tier name is sanitized before it becomes a filename, so a sweep
        comparing against the raw name would delete the doc it just wrote.
        """
        tools = {"broker": [MCPToolInfo("get quote", "", {}, "broker")]}
        written = f"{doc_name('get quote', True)}.md"
        left, gone = await self._sweep(tmp_path, tools, [written])
        assert left == [written]
        assert gone == []


# ---------------------------------------------------------------------------
# Effective vs built-in server split — per-site audit
# ---------------------------------------------------------------------------


class TestServerSplit:
    """_builtin_servers / _user_servers partition the effective set so each
    audited read site sees the right subset."""

    def test_split(self):
        config = _make_config(
            servers=[
                _builtin("yfinance"),
                _user("notes", transport="http", url="https://example.test"),
                _builtin("sec"),
            ]
        )
        sandbox = _make_sandbox(config)
        assert [s.name for s in sandbox._builtin_servers()] == ["yfinance", "sec"]
        assert [s.name for s in sandbox._user_servers()] == ["notes"]

    def test_mcp_packages_excludes_user_npx(self):
        """A user npx server must NOT be pre-installed globally (call-time fetch)."""
        config = _make_config(
            servers=[
                _builtin("bi", transport="stdio", command="npx", args=["-y", "builtin-pkg"]),
                _user("up", transport="stdio", command="npx", args=["-y", "user-pkg"]),
            ]
        )
        assert builtin_mcp_packages(config) == ["builtin-pkg"]

    def test_build_env_vars_excludes_user_env(self, monkeypatch):
        """User-server env is never injected into the sandbox os.environ."""
        monkeypatch.setattr("src.config.env.HOST_MODE", "oss")
        config = _make_config(
            servers=[
                _builtin("bi", env={"BUILTIN_KEY": "literal-val"}),
                _user("up", env={"USER_KEY": "${vault:SECRET}"}),
            ]
        )
        sandbox = _make_sandbox(config)
        env = sandbox._build_sandbox_env_vars({})
        assert env.get("BUILTIN_KEY") == "literal-val"
        assert "USER_KEY" not in env

    def test_build_env_vars_skips_a_remote_builtins_env(self, monkeypatch):
        """Config that switches a bundled stdio server to http keeps the base's
        env; only a stdio server has a process here to inherit it."""
        monkeypatch.setattr("src.config.env.HOST_MODE", "oss")
        config = _make_config(
            servers=[
                _builtin("local", env={"LOCAL_KEY": "literal-val"}),
                _builtin(
                    "remote",
                    transport="http",
                    url="https://data.example/mcp",
                    env={"VENDOR_KEY": "literal-val"},
                ),
            ]
        )
        env = _make_sandbox(config)._build_sandbox_env_vars({})
        assert env.get("LOCAL_KEY") == "literal-val"
        assert "VENDOR_KEY" not in env


# ---------------------------------------------------------------------------
# discover_user_mcp_schemas — file IPC, per-server isolation, timeout
# ---------------------------------------------------------------------------


@pytest.fixture
def discovery_sandbox():
    config = _make_config(
        servers=[
            _user("alpha", transport="http", url="https://a.test"),
            _user("beta", transport="http", url="https://b.test"),
        ]
    )
    runtime = with_runtime_deadlines(AsyncMock(spec=SandboxRuntime))
    runtime.id = "rt-1"
    runtime.working_dir = "/home/workspace"
    runtime.exec = AsyncMock(return_value=ExecResult("", "", 0))
    runtime.upload_file = AsyncMock()
    provider = fake_provider()
    with patch(
        "harness.core.sandbox.sandbox.create_provider", return_value=provider
    ):
        from harness.core.sandbox.sandbox import Sandbox

        sandbox = Sandbox(config=config)
    sandbox.runtime = runtime
    sandbox.tool_generator = MagicMock()
    sandbox.tool_generator.generate_mcp_client_code = MagicMock(return_value="# client")
    return sandbox


class TestDiscoverUserMcpSchemas:
    @pytest.mark.asyncio
    async def test_parses_file_ipc_and_isolates_errors(self, discovery_sandbox):
        sandbox = discovery_sandbox

        async def fake_download(path):
            if "alpha" not in path and "beta" not in path:
                return None
            # The temp file name uses a hash of the server name; route by which
            # download call this is via a counter on the mock.
            return None

        # Map output files by server: alpha → ok with one tool, beta → error.
        results_by_server = {
            "alpha": {
                "server": "alpha",
                "status": "ok",
                "error": "",
                "tools": [{"name": "do_a", "description": "d", "input_schema": {}}],
            },
            "beta": {
                "server": "beta",
                "status": "error",
                "error": "boom",
                "tools": [],
            },
        }
        # Track which out_path maps to which server by intercepting exec.
        path_to_server = {}

        async def fake_exec(cmd, **kwargs):
            # The discover command embeds the server name and out path.
            for name in ("alpha", "beta"):
                if f"discover '{name}'" in cmd or f"discover {name} " in cmd:
                    # Last token is the out path.
                    out = cmd.strip().split()[-1].strip("'")
                    path_to_server[out] = name
            return ExecResult("", "", 0)

        async def fake_download_bytes(path):
            server = path_to_server.get(path)
            if server is None:
                return None
            import json

            return json.dumps(results_by_server[server]).encode()

        sandbox.runtime.exec = AsyncMock(side_effect=fake_exec)
        sandbox.adownload_file_bytes = AsyncMock(side_effect=fake_download_bytes)

        out = await sandbox.discover_user_mcp_schemas(sandbox._user_servers())

        assert set(out.keys()) == {"alpha", "beta"}
        assert out["alpha"]["status"] == "ok"
        assert out["alpha"]["tools"][0]["name"] == "do_a"
        assert out["beta"]["status"] == "error"
        assert out["beta"]["error"] == "boom"

    @pytest.mark.asyncio
    async def test_missing_output_is_error(self, discovery_sandbox):
        sandbox = discovery_sandbox
        sandbox.adownload_file_bytes = AsyncMock(return_value=None)

        out = await sandbox.discover_user_mcp_schemas(
            [_user("alpha", transport="http", url="https://a.test")]
        )
        assert out["alpha"]["status"] == "error"
        assert "no output" in out["alpha"]["error"]

    @pytest.mark.asyncio
    async def test_exec_timeout_isolated_to_one_server(self, discovery_sandbox):
        sandbox = discovery_sandbox

        async def fake_exec(cmd, **kwargs):
            if "alpha" in cmd:
                raise TimeoutError("discovery timed out")
            return ExecResult("", "", 0)

        async def fake_download_bytes(path):
            import json

            return json.dumps(
                {"server": "beta", "status": "ok", "error": "", "tools": []}
            ).encode()

        sandbox.runtime.exec = AsyncMock(side_effect=fake_exec)
        sandbox.adownload_file_bytes = AsyncMock(side_effect=fake_download_bytes)

        out = await sandbox.discover_user_mcp_schemas(sandbox._user_servers())
        # One server timing out must not starve the other.
        assert out["alpha"]["status"] == "error"
        assert out["beta"]["status"] == "ok"

    @pytest.mark.asyncio
    async def test_pending_server_merged_into_discovery_client(self, discovery_sandbox):
        """On-demand discovery of a server the live session has not re-resolved
        yet (added/edited post-warm) regenerates the client INCLUDING it,
        without dropping the session's other servers (the /discover staleness
        fix)."""
        sandbox = discovery_sandbox
        captured: dict[str, list[str]] = {}

        def capture(servers, working_dir="/home/workspace", **options):
            captured["names"] = [s.name for s in servers]
            captured["fold_union"] = options.get("fold_union")
            return "# client"

        sandbox.tool_generator.generate_mcp_client_code = MagicMock(side_effect=capture)
        sandbox.adownload_file_bytes = AsyncMock(return_value=None)

        # 'gamma' is NOT in the session config (alpha, beta) — a pending add.
        gamma = _user("gamma", transport="http", url="https://g.test")
        await sandbox.discover_user_mcp_schemas([gamma])

        assert "gamma" in captured["names"]  # pending server reaches the client
        assert {"alpha", "beta"}.issubset(
            set(captured["names"])
        )  # session servers not dropped
        # The probe must see the edited config it embeds, not the union's
        # pre-edit copy of the same server.
        assert captured["fold_union"] is False

    @pytest.mark.asyncio
    async def test_discovery_client_path_unique_per_call(self, discovery_sandbox):
        """Each discovery call uploads its client to its own temp path — never
        the runtime ``tools/mcp_client.py`` — and removes it afterwards."""
        sandbox = discovery_sandbox
        uploaded: list[str] = []
        exec_cmds: list[str] = []

        async def fake_upload(data, path, **k):
            uploaded.append(path)

        async def fake_exec(cmd, **k):
            exec_cmds.append(cmd)
            return ExecResult("", "", 0)

        sandbox.runtime.upload_file = AsyncMock(side_effect=fake_upload)
        sandbox.runtime.exec = AsyncMock(side_effect=fake_exec)
        sandbox.adownload_file_bytes = AsyncMock(return_value=None)

        server = _user("alpha", transport="http", url="https://a.test")
        await sandbox.discover_user_mcp_schemas([server])
        await sandbox.discover_user_mcp_schemas([server])

        client_paths = [p for p in uploaded if p.endswith(".py")]
        assert len(client_paths) == 2
        assert len(set(client_paths)) == 2  # unique per call
        for path in client_paths:
            assert "/_internal/" in path
            assert not path.endswith("tools/mcp_client.py")
        # The discover exec targets the client uploaded by ITS OWN call, and
        # the client temp file is cleaned up afterwards.
        first_discover = next(c for c in exec_cmds if " discover " in c)
        assert client_paths[0] in first_discover
        # python3 explicitly: the no-snapshot image has no `python` alias.
        assert " python3 " in first_discover
        assert any(
            c.startswith("rm -f") and client_paths[0] in c for c in exec_cmds
        )

    @pytest.mark.asyncio
    async def test_concurrent_discoveries_do_not_clobber_each_other(
        self, discovery_sandbox
    ):
        """Regression: two concurrent discovery calls (bulk-import probe storm)
        must each exec against a client containing THEIR server. With a shared
        client path, the second upload clobbers the first and discovery reports
        a spurious ``unknown server``."""
        import asyncio
        import shlex

        sandbox = discovery_sandbox
        uploads: dict[str, str] = {}
        both_uploaded = asyncio.Event()

        def gen(servers, working_dir="/home/workspace", **options):
            return "# client " + ",".join(s.name for s in servers)

        sandbox.tool_generator.generate_mcp_client_code = MagicMock(side_effect=gen)

        async def fake_upload(data, path, **k):
            uploads[path] = data.decode()
            if len([p for p in uploads if p.endswith(".py")]) >= 2:
                both_uploaded.set()

        seen: dict[str, bool] = {}

        async def fake_exec(cmd, **k):
            if " discover " in cmd:
                # Hold every exec until BOTH calls uploaded their client, so a
                # shared-path implementation is guaranteed to be clobbered.
                await asyncio.wait_for(both_uploaded.wait(), timeout=5)
                tokens = shlex.split(cmd)
                client = next(t for t in tokens if t.endswith(".py"))
                name = tokens[tokens.index("discover") + 1]
                seen[name] = name in uploads.get(client, "")
            return ExecResult("", "", 0)

        sandbox.runtime.upload_file = AsyncMock(side_effect=fake_upload)
        sandbox.runtime.exec = AsyncMock(side_effect=fake_exec)
        sandbox.adownload_file_bytes = AsyncMock(return_value=None)

        await asyncio.gather(
            sandbox.discover_user_mcp_schemas(
                [_user("gamma", transport="http", url="https://g.test")]
            ),
            sandbox.discover_user_mcp_schemas(
                [_user("delta", transport="http", url="https://d.test")]
            ),
        )
        assert seen == {"gamma": True, "delta": True}

    @pytest.mark.asyncio
    async def test_uploads_client_before_discovery(self, discovery_sandbox):
        """mcp_client.py is uploaded FIRST (bootstrapping order) so discovery
        runs against the current config."""
        sandbox = discovery_sandbox
        call_order = []

        async def track_upload(*a, **k):
            call_order.append("upload_client")

        async def track_exec(cmd, **k):
            if "discover" in cmd:
                call_order.append("discover")
            return ExecResult("", "", 0)

        sandbox.runtime.upload_file = AsyncMock(side_effect=track_upload)
        sandbox.runtime.exec = AsyncMock(side_effect=track_exec)
        sandbox.adownload_file_bytes = AsyncMock(return_value=None)

        await sandbox.discover_user_mcp_schemas(
            [_user("alpha", transport="http", url="https://a.test")]
        )
        assert call_order.index("upload_client") < call_order.index("discover")


# ---------------------------------------------------------------------------
# The prune is best effort per path, and claimed only when it finished
# ---------------------------------------------------------------------------


class TestPruneIsBestEffort:
    def _sandbox(self, calls):
        config = _make_config(
            servers=[
                _user("gone", transport="http", url="https://x", enabled=False),
                _user("also", transport="http", url="https://y", enabled=False),
            ]
        )
        sandbox = _make_sandbox(config)
        sandbox.runtime = MagicMock()

        async def runtime_call(fn, cmd, **kw):
            calls.append(cmd)
            if "gone.py" in cmd:
                raise RuntimeError("exec failed")
            return ExecResult(exit_code=0, stdout="", stderr="")

        sandbox._runtime_call = AsyncMock(side_effect=runtime_call)
        return sandbox

    @pytest.mark.asyncio
    async def test_one_failed_removal_keeps_the_rest_and_leaves_the_claim_open(self):
        calls: list[str] = []
        sandbox = self._sandbox(calls)
        project = ProjectContext(workspace_id="ws-a", dir_name="ws-a")

        await sandbox._prune_disabled_tool_modules(project=project)

        # Every path was attempted despite the failure, and nothing is claimed,
        # so the next sync tries the leftover again.
        assert any("also.py" in c for c in calls)
        assert any("gone.py" in c for c in calls)
        assert sandbox._disabled_modules_pruned == set()

        calls.clear()
        await sandbox._prune_disabled_tool_modules(project=project)
        assert calls, "a failed prune is retried on the next sync"
