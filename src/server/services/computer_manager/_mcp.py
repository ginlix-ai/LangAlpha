"""Seam: what a live session carries besides files: MCP config, secrets, skills.

One file of the ComputerManager split; see the package __init__."""

import asyncio
import logging
import time
from collections.abc import Awaitable
from dataclasses import replace
from types import MappingProxyType, SimpleNamespace
from typing import TYPE_CHECKING, Any

from harness.core.mcp_sanitize import is_untrusted_server
from harness.core.project_context import ProjectContext
from harness.core.session import Session

from src.server.services.mcp_tool_split import build_direct_entries
from src.server.services.org_connectors import current_org_digest
from src.server.services.turn_profile import pack_turn_profile
from src.server.services.egress.session_binding import (
    maybe_remint_egress_jwt,
    RelayBind,
    sync_egress_relay,
)

if TYPE_CHECKING:
    from harness.core.sandbox import Sandbox

from src.server.database.computer import get_computer_for_workspace
from src.server.database.session_lock import await_settled
from src.server.database.workspace import (
    get_workspace as db_get_workspace,
    get_workspace_identity as db_get_workspace_identity,
    workspace_is_moving,
)
from src.server.database.workspace_folders import WorkspaceFolderMoving
from src.server.services.computer_manager._types import (
    ComputerBinding,
    MachineTarget,
    WorkspaceToolView,
    builtin_without,
)
from src.server.services.user_skills.kept_edits import adopt_kept_edits
from src.server.services.user_skills.reconcile import (
    SkillSaved,
    reconcile_workspace_skills,
    save_workspace_skill,
)


logger = logging.getLogger(__name__)

_VAULT_SETTLE_ATTEMPTS = 5


async def _each(*steps: Awaitable[None]) -> None:
    """Run independent steps at once, each to its end whatever another does;
    then raise the first one's error, if any did."""
    for outcome in await asyncio.gather(*steps, return_exceptions=True):
        if isinstance(outcome, BaseException):
            raise outcome


class McpSecretsMixin:
    async def _vault_snapshot(
        self, workspace_id: str, user_id: str | None
    ) -> tuple[str | None, dict[str, str], str]:
        """The workspace owner, whose vault every workspace on the computer
        reads, with that vault and its fingerprint; no owner reads as empty."""
        from src.server.database.user_vault_secrets import get_user_vault_snapshot

        if user_id is None:
            workspace = await db_get_workspace(workspace_id)
            user_id = (workspace or {}).get("user_id")
        if not user_id:
            return None, {}, ""
        secrets, fingerprint = await get_user_vault_snapshot(user_id)
        return user_id, secrets, fingerprint

    async def _settle_vault(
        self,
        user_id: str,
        sandbox: "Sandbox",
        secrets: dict[str, str],
        fingerprint: str,
        *,
        published: bool = False,
    ) -> dict[str, str]:
        """Publish ``secrets`` until the committed vault stops moving; returns
        what the file was left holding. ``published``: the caller already wrote it.

        Writers decrypt outside the sandbox's lock, which is per worker anyway,
        so an older decrypt can land last. The last write to the file is always
        followed by its writer's re-read, which sees a committed state at least
        as new as anything an earlier writer decrypted, and every commit also
        pushes, so the file converges on the committed vault.
        """
        from harness.core.sandbox.assets import publish_vault_secrets
        from src.server.database.user_vault_secrets import (
            get_user_vault_fingerprint,
            get_user_vault_snapshot,
        )

        if not published:
            await publish_vault_secrets(sandbox, secrets)
        for _ in range(_VAULT_SETTLE_ATTEMPTS):
            if await get_user_vault_fingerprint(user_id) == fingerprint:
                return secrets
            secrets, fingerprint = await get_user_vault_snapshot(user_id)
            await publish_vault_secrets(sandbox, secrets)
        logger.warning(
            f"[vault] still changing after {_VAULT_SETTLE_ATTEMPTS} republishes; "
            "leaving it to the next change's push",
            extra={"user_id": user_id},
        )
        return secrets

    async def _apply_session_platform_secret(
        self,
        binding: ComputerBinding,
        session: "Session",
        *,
        ws_version: int | None,
    ) -> None:
        """Only hot-resync here; PlatformSecretSweeper owns destructive scrubbing.

        No busy guard or eviction is needed for this non-destructive work. Failures
        propagate, and slow-path acquisitions retry using the session generation."""
        from harness.core.sandbox.platform_secrets import (
            PlatformSecretReplacementRequired,
            platform_secrets_active,
        )

        core_config = self.config.to_core_config()
        # Each kind has its own rollout, so a computer kept from before a
        # provider switch converges onto its own provider's Secrets.
        kind = binding.kind
        if not platform_secrets_active(core_config, kind=kind):
            return
        sandbox = session.sandbox
        runtime = getattr(sandbox, "runtime", None) if sandbox else None
        if runtime is None:
            return

        from src.server.services.platform_secret_rollout import (
            resync_computer_platform_secret,
        )

        try:
            applied = await resync_computer_platform_secret(
                core_config,
                runtime,
                kind=kind,
                computer_id=binding.computer_id,
                sandbox_id=getattr(sandbox, "sandbox_id", None),
                db_version=ws_version or 0,
                applied_generation=session.platform_secret_version,
            )
        except PlatformSecretReplacementRequired:
            # Rebuilding here would take the sandbox from under this turn and
            # any sibling's, so it is served as it is, unstamped, until the
            # sweep rebuilds it while idle. It holds nothing it did not hold
            # before the catalog changed.
            logger.warning(
                "Computer %s needs a new sandbox for its platform secrets; "
                "serving the current one until the sweep rebuilds it",
                binding.computer_id,
            )
            return
        if applied is not None:
            session.platform_secret_version = applied

    async def push_user_vault(self, user_id: str, workspace_ids: list[str]) -> int:
        """Publish the owner's vault once to each computer this worker serves.

        Every workspace on a computer reads its one root file, so siblings on a
        computer share one publish, and the vault is decrypted once, only when
        a live session will receive it. A handle whose sandbox the workspace no
        longer names is skipped: mutation fan-outs report no failure, and the
        version bump drives convergence there. Returns the computers reached.
        """
        sandboxes: dict[str, "Sandbox"] = {}
        for workspace_id in workspace_ids:
            computer_id = self._live_session_computer(workspace_id)
            if computer_id is None or computer_id in sandboxes:
                continue
            identity = await db_get_workspace_identity(workspace_id)
            session = await self.get_session_if_ready_for_work(
                workspace_id,
                expected_sandbox_id=(identity or {}).get("sandbox_id"),
                target=MachineTarget.of_workspace(identity),
                owner_id=user_id,
            )
            if session is not None:
                sandboxes[computer_id] = session.sandbox
        if not sandboxes:
            return 0

        from src.server.database.user_vault_secrets import get_user_vault_snapshot

        secrets, fingerprint = await get_user_vault_snapshot(user_id)
        reached = 0
        for computer_id, sandbox in sandboxes.items():
            try:
                # Outlives the route's cancellation: a write left without its
                # re-read is exactly the stale write the settle is there to catch.
                published = await await_settled(
                    asyncio.ensure_future(
                        self._settle_vault(user_id, sandbox, secrets, fingerprint)
                    )
                )
            except Exception:
                logger.warning(
                    f"[vault] push to computer {computer_id} failed",
                    exc_info=True,
                )
                continue
            sandbox.vault_secrets = dict(published)
            reached += 1
        logger.debug(
            f"[vault] Pushed {len(secrets)} secret(s) to {reached} computer(s)",
            extra={"user_id": user_id},
        )
        return reached

    @staticmethod
    async def _keep_data_token(
        computer_id: str, user_id: str | None, sandbox: Any
    ) -> None:
        """Write the machine's market-data token, which every project on it
        shares, when the sandbox holds none with long enough left."""
        from src.server.services import data_tokens

        if sandbox is None:
            return

        # Looked up only once a token is owed, inside keep()'s guard: every
        # acquire calls this, and nothing on the token's path may fail one.
        async def write(payload: dict[str, Any]) -> bool:
            return await sandbox.publish_token_file(sandbox.layout.mcp_tokens, payload)

        await data_tokens.keep(
            computer_id, user_id, getattr(sandbox, "sandbox_id", None), write
        )

    @staticmethod
    async def _revoke_data_token(computer_id: Any) -> None:
        """A machine leaving service loses market data at once, rather than
        when the token it holds would have run out."""
        from src.server.services import data_tokens

        await data_tokens.revoke(computer_id)

    async def _keep_cli_token(
        self, computer_id: str, user_id: str | None, sandbox: Any
    ) -> None:
        """Write the token the ``la`` CLI calls the API with, when the
        sandbox holds none with long enough left."""
        from src.server.services import cli_tokens

        if sandbox is None:
            return

        async def write(payload: dict[str, Any]) -> bool:
            return await sandbox.publish_token_file(sandbox.layout.cli_token, payload)

        await cli_tokens.keep(
            computer_id,
            user_id,
            getattr(sandbox, "sandbox_id", None),
            self._livefs_provider(sandbox),
            write,
        )

    async def _keep_computer_tokens(
        self, computer_id: str, user_id: str | None, sandbox: Any, *, owner_id: str | None = None
    ) -> None:
        """The data token follows the sender. The CLI always acts for the computer owner."""
        await _each(
            self._keep_data_token(computer_id, user_id, sandbox),
            self._keep_cli_token(computer_id, owner_id or user_id, sandbox),
        )

    async def _revoke_computer_tokens(self, computer_id: Any) -> None:
        from src.server.services import cli_tokens
        from src.server.services.finder import leases

        await _each(
            self._revoke_data_token(computer_id),
            cli_tokens.revoke(computer_id),
            leases.retire(str(computer_id)),
        )

    # Cache resolution on the session so the agent's build performs no per-turn DB
    # resolution. Check mcp_config_version on the post-cooldown read; discovery
    # must stay off the turn and outside the workspace lock.

    async def _apply_session_mcp(
        self,
        binding: ComputerBinding,
        user_id: str | None,
        session: Session,
        *,
        ws_version: int | None,
    ) -> Any | None:
        """Keep discovery off this path; only resolve and build the composite here.

        ws_version piggybacks the workspace read. None means no composite change,
        so callers skip discovery."""
        sandbox = session.sandbox
        if sandbox is None:
            return None
        if user_id:
            self._machine(binding.computer_id).owner_id = user_id
        workspace_id = binding.workspace_id
        prior = self._workspace_tool_view(binding.computer_id, workspace_id, session)
        if prior is None:
            prior = self._freeze_tool_view(binding.computer_id, workspace_id, session)

        # An unchanged workspace entry adds no resolution reads. Config versions
        # are per workspace, so a sibling's matching number says nothing here,
        # and ``outdated`` covers what moves without a new number.
        # The organization's connector list is asked last, and costs nothing
        # where the deployment serves none: a change to it bumps the version
        # through its notice, and the digest covers a notice this worker's
        # membership cache has not seen yet.
        if (
            prior is not None
            and prior.mcp_config_version is not None
            and ws_version is not None
            and prior.mcp_config_version == ws_version
            and prior.mcp_tool_summary is not None
            and not prior.outdated()
            and prior.org_digest == await current_org_digest(user_id)
        ):
            # The relay JWT ages independently of the config version.
            relay_session = SimpleNamespace(
                sandbox=session.sandbox,
                config=session.config,
                egress_binding=prior.egress_binding,
            )
            await maybe_remint_egress_jwt(
                workspace_id, binding.computer_id, relay_session
            )
            if relay_session.egress_binding is not prior.egress_binding:
                # A discovery may have stored a newer view while this waited.
                view = self._workspace_tool_view(binding.computer_id, workspace_id, session)
                self._store_tool_view(
                    binding.computer_id,
                    replace(view or prior, egress_binding=relay_session.egress_binding),
                )
            return None

        from src.server.services.mcp_config import resolve_mcp_config

        try:
            resolved = await resolve_mcp_config(
                self.config, user_id or "", workspace_id
            )
        except Exception as e:
            logger.warning(
                "[ASSET_SYNC] MCP resolve failed for %s: %s, keeping prior set",
                workspace_id,
                e,
            )
            return None

        # Bind before copying configs so codegen receives grant annotations. Relay
        # failures leave OAuth clients unbound without blocking non-OAuth tools.
        relay_session = SimpleNamespace(
            sandbox=session.sandbox,
            config=session.config,
            egress_binding=prior.egress_binding if prior is not None else None,
        )
        egress_bind = RelayBind.APPLIED
        try:
            egress_bind = await sync_egress_relay(
                workspace_id, binding.computer_id, user_id, relay_session, resolved
            )
        except Exception as e:
            egress_bind = RelayBind.REFUSED
            logger.warning("[EGRESS] relay binding failed for %s: %s", workspace_id, e)

        view = await self._install_session_composite(
            session,
            resolved,
            user_id=user_id,
            workspace_id=workspace_id,
            egress_binding=relay_session.egress_binding,
        )
        if egress_bind is RelayBind.SUPERSEDED:
            # Returning None skips asset sync. Keep the workspace's prior snapshot,
            # if any, and bypass cooldown so the next acquire re-resolves. Never let
            # this stale result replace either the prior workspace view or a sibling.
            logger.info(
                "[EGRESS] resolve for %s superseded by a newer config version; "
                "keeping the prior workspace view and withholding the version stamp",
                workspace_id,
            )
            if prior is not None:
                self._mirror_tool_view_on_session(session, prior)
            else:
                session.mcp_registry = builtin_without(
                    session._builtin_mcp_registry, resolved.hidden_builtin_names
                )
                session.mcp_tool_summary = None
                session.direct_mcp_tools = {}
                session.turn_profile = None
                session.egress_binding = None
                session.mcp_config_version = None
                session.mcp_config_workspace_id = None
                session.mcp_settled_servers = set()
                if session.sandbox is not None:
                    session.sandbox.mcp_registry = session.mcp_registry
            self._machine(binding.computer_id).resolve_superseded.add(workspace_id)
            return None
        if egress_bind is not RelayBind.APPLIED:
            # Withhold the stamp so failed credential pushes retry on acquire; JWT
            # remint only re-sends the stale in-memory map. Keep non-OAuth tools usable.
            view = replace(view, mcp_config_version=None)
        self._store_tool_view(binding.computer_id, view)
        self._mirror_tool_view_on_session(session, view)
        self._kick_host_discovery(user_id, resolved, view)
        return resolved

    @staticmethod
    def _kick_host_discovery(
        user_id: str | None, resolved: Any, view: WorkspaceToolView
    ) -> None:
        """What this process lists itself: the organization connectors this view
        has no tools for yet, which the sandbox holds no credential to probe,
        and every server it listed that is due to be asked again. Throttled
        across workers by the schedulers."""
        if not user_id:
            return
        from src.server.services.mcp_config import Origin, State
        from src.server.services.mcp_oauth.discovery import schedule_catalog_discovery
        from src.server.services.mcp_oauth.org_discovery import schedule_org_discovery

        active = [e for e in resolved.entries if e.state is State.ACTIVE]
        for entry in active:
            if entry.origin is Origin.USER and entry.name in view.mcp_relist_on_host:
                schedule_catalog_discovery(
                    user_id, entry.name, reason="relist", relist=True
                )
        connectors = getattr(resolved, "org_connectors", ())
        org = {e.name for e in active if e.origin is Origin.ORG}
        schedule_org_discovery(
            user_id,
            [c for c in connectors if c.name in org - view.mcp_settled_servers],
        )
        schedule_org_discovery(
            user_id,
            [c for c in connectors if c.name in org & view.mcp_relist_on_host],
            relist=True,
        )

    async def _install_session_composite(
        self,
        session: Session,
        resolved: Any,
        *,
        workspace_id: str,
        user_id: str | None = None,
        egress_binding: Any = None,
    ) -> WorkspaceToolView:
        """Codegen and per-turn prompts must share the same effective registry.

        CoreConfig is a per-workspace deep copy, safe to replace with the effective
        server set. Without user servers, preserve the built-in registry identity.
        workspace_id names the project this composite is for: the session is cached
        per machine, so its own label is whichever sibling built it."""
        from harness.core.mcp_registry import build_composite_registry
        from harness.agent.prompts.formatter import (
            build_tool_summary_from_registry,
        )

        # ToolSnapshotIndex requires current fingerprints and USER-tier snapshots
        # for inherited servers; workspace OAuth snapshots can outlive disconnects.
        untrusted_servers = [s for s in resolved.servers if is_untrusted_server(s)]
        tool_schemas: dict[str, list[dict]] = {}
        settled: set[str] = set()
        relist_on_host: set[str] = set()
        relist_in_sandbox: set[str] = set()
        if untrusted_servers:
            from src.server.database.home_workspace import acting_for
            from src.server.database.mcp_tool_schemas import (
                get_tool_schemas,
                get_user_tool_schemas,
            )
            from src.server.services.mcp_discovery import ToolSnapshotIndex, relist_due

            user_rows: list[dict] = []
            if user_id and any(s.source in ("user", "org") for s in untrusted_servers):
                user_rows = await get_user_tool_schemas(user_id)
            snapshots = ToolSnapshotIndex(
                # Home's stand-in serves Home's servers, so their snapshots
                # are Home's too: read and written under one id, and dropped
                # with Home's when a server goes.
                workspace_rows=await get_tool_schemas(acting_for(user_id, workspace_id)),
                user_rows=user_rows,
            )
            # Filter consent here: shared discovery snapshots must describe all vendor
            # capabilities, with consent-independent schema_digest values. Remove only
            # declined groups so newly added vendor tools remain available.
            tool_schemas, direct_mcp_tools = build_direct_entries(
                untrusted_servers,
                snapshots,
                denied=resolved.denied_tools_by_name,
                plans=resolved.binding_plans_by_name,
            )
            # Only a usable snapshot lets a server answer for itself.
            settled = set(tool_schemas)
            for server in untrusted_servers:
                listed = snapshots.ok(server)
                if relist_due(listed):
                    # A workspace's snapshot is the one its sandbox reported.
                    due = relist_in_sandbox if "workspace_id" in listed else relist_on_host
                    due.add(server.name)
        else:
            direct_mcp_tools = {}

        # Rebuild from built-ins, never from an earlier composite, and from the
        # current snapshot of them: this rebuild and the asset sync after it are
        # where a reconnected built-in server reaches the workspace.
        builtin_registry = session.refresh_builtin_registry() or session.mcp_registry
        composite = build_composite_registry(
            builtin_registry,
            untrusted_servers,
            tool_schemas,
            resolved.hidden_builtin_names,
        )

        try:
            tool_exposure = self.config.mcp.tool_exposure_mode
        except Exception:
            tool_exposure = "summary"
        tool_summary = build_tool_summary_from_registry(composite, mode=tool_exposure)
        view = WorkspaceToolView(
            workspace_id=workspace_id,
            session=session,
            mcp_registry=composite,
            mcp_tool_summary=tool_summary,
            direct_mcp_tools=MappingProxyType(dict(direct_mcp_tools)),
            egress_binding=egress_binding,
            # A built-in may be withheld only because its audience source did
            # not answer: such a set serves this turn, and is resolved again at
            # the next acquire rather than kept until the version moves.
            mcp_config_version=(
                None if getattr(resolved, "_audience_unknown", False) is True else resolved.version
            ),
            mcp_servers=tuple(resolved.servers),
            mcp_settled_servers=frozenset(settled),
            mcp_relist_on_host=frozenset(relist_on_host),
            mcp_relist_in_sandbox=frozenset(relist_in_sandbox),
            turn_profile=pack_turn_profile(resolved),
            org_digest=getattr(resolved, "org_digest", ""),
        )
        self._mirror_tool_view_on_session(session, view)
        return view

    @staticmethod
    def _mirror_tool_view_on_session(session: Session, view: WorkspaceToolView) -> None:
        """Keep legacy readers usable while turns consume the frozen view."""
        session.mcp_registry = view.mcp_registry
        session.mcp_tool_summary = view.mcp_tool_summary
        session.direct_mcp_tools = dict(view.direct_mcp_tools)
        session.turn_profile = view.turn_profile
        session.egress_binding = view.egress_binding
        session.mcp_config_version = view.mcp_config_version
        session.mcp_config_workspace_id = view.workspace_id
        session.mcp_settled_servers = set(view.mcp_settled_servers)
        if session.sandbox is not None:
            session.sandbox.mcp_registry = view.mcp_registry

    def _servers_needing_discovery(
        self,
        session: Session,
        resolved: Any,
        *,
        workspace_id: str | None = None,
    ) -> list[Any]:
        """Use fingerprint-valid snapshots, not tool counts, to decide discovery.

        Zero-tool or fully sanitized servers are settled. Pending, failed or
        config-invalidated snapshots must be probed again, and so must a server
        the sandbox listed that is due to be asked again."""
        from src.server.services.mcp_config import State

        view = (
            self._workspace_tool_view(
                str(session.computer_id or ""), workspace_id, session
            )
            if workspace_id
            else None
        )
        settled = (
            view.mcp_settled_servers
            if view is not None
            else session.mcp_settled_servers
        )
        relist = view.mcp_relist_in_sandbox if view is not None else frozenset()
        return [
            e.config
            for e in resolved.entries
            if e.state is State.ACTIVE
            and is_untrusted_server(e.config)
            # OAuth discovery is host-side; the sandbox has no vendor token.
            and not e.host_side_oauth
            and (e.name not in settled or e.name in relist)
        ]

    def _kick_mcp_discovery(
        self,
        binding: ComputerBinding,
        user_id: str | None,
        session: Session,
        servers: list[Any],
        version: int,
    ) -> None:
        """Keep the up-to-30s stdio cold start off the turn and workspace lock.

        Mid-turn composite swaps are safe: the agent's build reads at turn start, so new
        tools appear at most one turn later."""
        if not servers:
            return
        workspace_id = binding.workspace_id
        computer_id = binding.computer_id

        def _session_live() -> bool:
            # Do not probe torn-down sandboxes or write schemas for retired sessions.
            if self._cached_session(computer_id) is not session:
                return False
            sandbox = session.sandbox
            if sandbox is None:
                return False
            is_ready = getattr(sandbox, "is_ready", None)
            return is_ready() if callable(is_ready) else True

        async def _run() -> None:
            try:
                if not _session_live():
                    return
                from src.server.database.home_workspace import acting_for
                from src.server.services.mcp_discovery import discover_and_cache

                _t_disc = time.time()
                rows = await discover_and_cache(
                    acting_for(user_id, workspace_id), session.sandbox, servers
                )
                logger.info(
                    "[ASSET_SYNC] workspace_id=%s mcp_discovery=%.0fms servers=%d",
                    workspace_id,
                    (time.time() - _t_disc) * 1000,
                    len(servers),
                )
                # Publish discoveries immediately, but never overwrite a newer
                # config or session. The version is a per-workspace counter, so
                # the workspace has to match as well: two siblings both at
                # version 1 must not install over each other. Each changed list
                # moved the counter by one itself; any further is an edit.
                expected = version + sum(bool(r.get("version_bumped")) for r in rows)
                current = self._workspace_tool_view(computer_id, workspace_id, session)
                if (
                    current is not None
                    and current.mcp_config_version == version
                    and _session_live()
                ):
                    from src.server.services.mcp_config import (
                        resolve_mcp_config,
                    )

                    resolved = await resolve_mcp_config(
                        self.config, user_id or "", workspace_id
                    )
                    if resolved.version == expected and _session_live():
                        updated = await self._install_session_composite(
                            session,
                            resolved,
                            user_id=user_id,
                            workspace_id=workspace_id,
                            egress_binding=current.egress_binding,
                        )
                        # The stored view reads as applied, so an upload that
                        # fails is owed, or no later acquire would run it. A
                        # sync owed already stays owed: it may want more than
                        # this uploads, and may have read the view before this.
                        owed, records = object(), self._machine(computer_id).sync_owed
                        earlier = records.get(workspace_id)
                        records[workspace_id] = owed
                        self._store_tool_view(computer_id, updated)
                        # Only the tool modules changed; the mount is the
                        # turn's to bring up.
                        synced = await self._sync_project_assets(
                            binding,
                            user_id,
                            session.sandbox,
                            reusing_sandbox=True,
                        )
                        if (
                            synced is not None
                            and earlier is None
                            and records.get(workspace_id) is owed
                        ):
                            del records[workspace_id]
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.warning(
                    "[ASSET_SYNC] background MCP discovery failed for %s: %s",
                    workspace_id,
                    e,
                )

        task = asyncio.create_task(_run())
        self._mcp_discovery_tasks.add(task)
        self._machine(computer_id).discovery_tasks.add(task)

        def _on_done(t: asyncio.Task) -> None:
            self._mcp_discovery_tasks.discard(t)
            machine = self._machine_if_known(computer_id)
            if machine is not None:
                machine.discovery_tasks.discard(t)

        task.add_done_callback(_on_done)

    def _cancel_mcp_discovery(self, computer_id: str) -> None:
        """Cancel before teardown to prevent dead-sandbox probes and orphan schemas."""
        machine = self._machine_if_known(computer_id)
        if machine is None:
            return
        for task in list(machine.discovery_tasks):
            task.cancel()
        # The flat registry keeps each task alive until its done callback runs,
        # so a cancelled probe is never collected mid-cancellation.
        machine.discovery_tasks.clear()

    def get_applied_mcp_config_version(
        self,
        workspace_id: str,
        *,
        expected_sandbox_id: str | None,
        target: MachineTarget,
    ) -> int | None:
        """Only report versions from a ready, identity-checked session.

        The UI treats this as applied state; a superseded session cannot vouch for
        what the live sandbox has loaded."""
        session = self.get_session_if_ready(
            workspace_id, expected_sandbox_id=expected_sandbox_id, target=target
        )
        if session is None:
            return None
        computer_id = self._live_session_computer(workspace_id) or str(
            session.computer_id or ""
        )
        view = self._workspace_tool_view(computer_id, workspace_id, session)
        if view is None:
            view = self._freeze_tool_view(computer_id, workspace_id, session)
        return view.mcp_config_version if view is not None else None

    async def _reconcile_skills(
        self,
        workspace_id: str,
        user_id: str | None,
        sandbox: Any,
        *,
        source: str,
        attach_key: tuple[str, str | None] | None = None,
    ) -> bool:
        """Reconcile after asset sync and restore so skills see the final disk state.

        Never raises; anonymous sessions have no skill rows. Says whether a
        pass ran to the end and linked the folder, for a caller that retries
        one that did not. The pass writes into the folder read under the
        folder hold, as the asset sync does, and not at all while it is
        staged: the pass's first script creates its skill directory, and a
        staging folder that exists is what the next settle lands in place of
        the content still at the old name.

        ``attach_key`` is an attachment the caller recorded on the strength of
        this pass (see ``_claim_attached``); it is withdrawn unless a full pass
        ran after the folder's restore, so the attach runs its own."""
        stats = None
        complete = False
        try:
            if not user_id or sandbox is None:
                complete = True
            else:
                try:
                    async with self._held_workspace_folder(workspace_id) as dir_name:
                        stats = await reconcile_workspace_skills(
                            sandbox,
                            user_id=user_id,
                            workspace_id=workspace_id,
                            source=source,
                            # With no folder the service refuses the pass; an empty
                            # one would name the computer root, whose prune reaches
                            # every sibling.
                            project=ProjectContext(workspace_id, dir_name) if dir_name else None,
                        )
                    complete = stats is not None and not stats.link_failed
                    if stats is not None and stats.kept_edits:
                        self._schedule_kept_edits(sandbox, user_id)
                except WorkspaceFolderMoving:
                    logger.info(f"[skill_sync] {source} pass for {workspace_id} waits for its folder to land")
                except Exception as e:
                    logger.warning(f"[skill_sync] {source} pass for {workspace_id} skipped: {e}")
        finally:
            # In a finally: a pass cancelled midway has not linked the folder
            # either, and would otherwise leave the attachment recorded.
            if attach_key is not None and not (
                complete and stats is not None and not stats.restore_incomplete
            ):
                self._projects_attached.pop(attach_key, None)
        return complete

    # Strong refs prevent task GC; never consult this set as state.
    _skill_reconcile_tasks: set[asyncio.Task] = set()

    @classmethod
    def _schedule_kept_edits(cls, sandbox: Any, user_id: str) -> None:
        """Adopt the edits a delivery set aside on this computer, off the
        pass's path: the adoption downloads and stores each one, and its
        own lock keeps a second run from overlapping it."""
        task = asyncio.create_task(adopt_kept_edits(sandbox, user_id))
        cls._skill_reconcile_tasks.add(task)
        task.add_done_callback(cls._skill_reconcile_tasks.discard)

    @classmethod
    def schedule_skill_reconcile(
        cls, workspace_id: str, user_id: str, *, source: str
    ) -> None:
        """Best-effort delivery falls back to cold acquire or post-turn reconciliation.

        That fallback covers uninitialized managers, stopped sandboxes and sessions
        held by another worker."""
        try:
            manager = cls.get_instance()
        except Exception:
            return

        async def _run() -> None:
            try:
                await manager.reconcile_skills_if_running(
                    workspace_id, user_id, source=source
                )
            except Exception as e:
                logger.warning(
                    f"[skill_sync] proactive reconcile failed for {workspace_id}: {e}"
                )

        task = asyncio.create_task(_run())
        cls._skill_reconcile_tasks.add(task)
        task.add_done_callback(cls._skill_reconcile_tasks.discard)

    async def reconcile_skills_if_running(
        self, workspace_id: str, user_id: str, *, source: str
    ) -> None:
        """Never wake a sandbox for a skill mutation.

        Stopped or other-worker sessions converge at cold acquire or post-turn sync;
        only this worker's ready, identity-checked session can be updated here."""
        ws = await db_get_workspace(workspace_id)
        if not ws or not ws.get("sandbox_id"):
            return
        # The skills the computer holds are its owner's, whoever asked.
        owner_id = ws.get("user_id") or user_id
        session = await self.get_session_if_ready_for_work(
            workspace_id,
            expected_sandbox_id=str(ws["sandbox_id"]),
            target=MachineTarget.of_workspace(ws),
            owner_id=owner_id,
        )
        if session is None:
            return
        await self._reconcile_skills(
            workspace_id, owner_id, session.sandbox, source=source
        )

    async def save_skill(
        self, workspace_id: str, user_id: str, sandbox: Any, name: str
    ) -> SkillSaved:
        """Save one skill folder on request, under the folder hold every pass
        writes through, so a rename cannot move the folder beneath it."""
        try:
            async with self._held_workspace_folder(workspace_id) as dir_name:
                if not dir_name:
                    return SkillSaved(
                        False, reason="this workspace has no folder on the computer yet"
                    )
                return await save_workspace_skill(
                    sandbox,
                    user_id=user_id,
                    workspace_id=workspace_id,
                    name=name,
                    project=ProjectContext(workspace_id, dir_name),
                )
        except WorkspaceFolderMoving:
            return SkillSaved(
                False,
                reason="this workspace's folder is being moved; run it again in a moment",
            )

    async def proactively_apply_mcp_config(
        self, workspace_id: str, user_id: str | None = None
    ) -> None:
        """Apply mutations before the next turn, even when the sandbox needs waking.

        A DB version bump alone waits for acquisition, and a warm session can skip
        it for 30s unless cooldown is cleared. Failures fall back to next-message
        application."""
        computer = await get_computer_for_workspace(workspace_id)
        if computer is not None:
            self._invalidate_workspace_tool_view(
                str(computer["computer_id"]), workspace_id
            )
        try:
            # An acquire would lay again the folder a move has set aside. This
            # is the next-message fallback's to apply, wherever the move ends.
            if await workspace_is_moving(workspace_id):
                return
            await self._acquire_session(workspace_id, user_id=user_id)
        except Exception as e:
            logger.warning(
                "[ASSET_SYNC] proactive MCP apply failed for %s: %s, "
                "falling back to next-message apply",
                workspace_id,
                e,
            )

    async def refresh_session_mcp(
        self, workspace_id: str, user_id: str | None = None
    ) -> None:
        """Manual /discover can change schema snapshots without bumping mcp_config_version.

        Invalidate the session stamp so application reloads snapshots and wrappers."""
        # Lock-free invalidation costs at most a redundant resolve: proactive apply
        # re-enters the lock, so none is missed. Locking here would contend with chat.
        computer_id = self._live_session_computer(workspace_id)
        session = self._cached_session(computer_id) if computer_id else None
        if session is not None:
            self._invalidate_workspace_tool_view(
                computer_id or "", workspace_id, clear_version=True
            )
        await self.proactively_apply_mcp_config(workspace_id, user_id)
