"""What the server starts before it serves and stops after it, in that order.

Shutdown is deliberately not the reverse of startup: see the numbered steps in
``_lifespan``.
"""

import asyncio
import gc
import logging
import os
import signal
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from fastapi import FastAPI

from harness.config import ConfigRefused
from harness.config.file_utils import overlays_layered
from harness.core.sandbox.platform_secrets import PlatformSecretError
from src.packs import ServerPart, load_packs
from src.server import runtime
from src.server.builtin import check_clashes, server_parts
from src.config.logging_config import configure_logging
from src.config.settings import get_allowed_origins
from src.observability import init_otel_runtime, shutdown_otel_runtime
from src.server.services.runs.executor import LocalRunExecutor
from src.server.services import activity
from src.utils.refusals import refused
from src.server.services.background_registry_store import BackgroundRegistryStore
from src.config.env import RenamedSettingError
from src.server.services.preview_base import (
    PreviewProxyConfigurationError,
    check_preview_proxy_config,
    preview_proxy_requirements,
)

logger = logging.getLogger("src.server.app.setup")

# PID 1 process names that correctly reap orphaned subprocesses.
# `docker-init` is Docker's bundled tini wrapper (what `init: true` in compose
# launches when no explicit entrypoint uses tini); `podman-init` is the
# equivalent shim rootless podman injects for `init: true` (catatonit under the
# hood). Must be in the allowlist or this diagnostic logs a false "init: true
# failed" warning on every startup of an otherwise-correctly-hardened container.
_ACCEPTABLE_INIT_COMMS = (
    "tini",
    "docker-init",
    "catatonit",
    "dumb-init",
    "podman-init",
)


def _note_ca_bundle() -> None:
    """Say when outbound TLS verifies against a bundle the deployment named
    instead of certifi's, which ``setup`` uses only when none is named."""
    import certifi

    own = certifi.where()
    for name in ("SSL_CERT_FILE", "REQUESTS_CA_BUNDLE"):
        path = os.environ.get(name)
        if path and path != own:
            refused(
                logger,
                "tls.ca_bundle",
                "Outbound HTTPS verifies against %s=%s, not certifi's bundle; a bundle "
                "without the public CAs fails every call to a public host. Unset %s "
                "to use certifi's",
                name,
                path,
                name,
            )


def _log_container_hardening() -> None:
    """Log PID 1 comm and cgroup PID limits so deploys catch missing tini."""
    try:
        with open("/proc/1/comm", encoding="utf-8", errors="replace") as f:
            pid1 = f.read().strip()
    except (FileNotFoundError, OSError):
        return  # Not Linux (macOS dev, etc.) — skip silently

    try:
        with open("/sys/fs/cgroup/pids.max", encoding="utf-8", errors="replace") as f:
            pids_max = f.read().strip()
        with open(
            "/sys/fs/cgroup/pids.current", encoding="utf-8", errors="replace"
        ) as f:
            pids_current = f.read().strip()
    except (FileNotFoundError, OSError):
        pids_max = pids_current = "unknown"

    logger.info(
        f"Container hardening: PID 1 = {pid1!r}, "
        f"pids.current = {pids_current}, pids.max = {pids_max}"
    )
    if pid1 not in _ACCEPTABLE_INIT_COMMS:
        logger.warning(
            f"PID 1 is {pid1!r}, not an init process. `init: true` in compose "
            "may have silently failed — orphaned subprocesses will not be reaped. "
            "Verify tini is installed in the image."
        )


#: What the server's own domains add to the server, in ``BUILTIN`` order.
_builtin_parts: tuple[ServerPart, ...] = ()
#: What each loaded pack adds to the server.
_pack_parts: tuple[ServerPart, ...] = ()


def load_server_parts() -> tuple[tuple[ServerPart, ...], tuple[ServerPart, ...]]:
    """Read the server's own parts and load the packs, keeping what each adds
    to the server for startup; a name two of them declare stops it.

    Setup calls it where it builds the app, so the packs load at that point of
    the import, after the app exists and before the agent runtime is installed.
    """
    global _builtin_parts, _pack_parts
    _builtin_parts = server_parts()
    _pack_parts = tuple(pack.server for pack in load_packs() if pack.server is not None)
    check_clashes()
    return _builtin_parts, _pack_parts


# ============================================================================
# Lifespan Context Manager
# ============================================================================
async def _close_db_pools() -> None:
    """Close the writer-guard, checkpointer and database pools.

    Shutdown calls it after BTM shutdown; a startup refused after the pools
    opened calls it too, since their workers keep the process from exiting.
    """
    # 6c. Close the writer-guard pool AFTER BTM shutdown: the final
    # finalizes run on pinned guard sessions checked out of this pool.
    try:
        from src.server.services.writer_guard import close_writer_pool

        await close_writer_pool()
    except Exception as e:
        logger.warning(f"Error closing writer-guard pool: {e}")

    # 6d. Close the checkpointer pool AFTER BTM shutdown, for the same reason
    # as 6b/6c: cancelling a live run flushes its checkpoint on the way out.
    # Closing first left that flush — and the history projection behind it —
    # retrying against a dead pool and falling back to a slow listing, which
    # dragged graceful shutdown past the deploy's grace period.
    if runtime.checkpointer is not None:
        try:
            from src.server.utils.checkpointer import close_checkpointer_pool

            logger.info("Closing the agent checkpointer pool...")
            await close_checkpointer_pool(runtime.checkpointer)
            logger.info("Agent checkpointer pool closed")
        except Exception as e:
            logger.warning(f"Error closing the agent checkpointer pool: {e}")

    # 6e. Let the fence presence lock go once this process's runs are
    # finalized and its checkpoints flushed, above: a successor that starts
    # unfenced then reaps only what this process truly left.
    try:
        from src.server.services.runs import fence_presence

        await fence_presence.release()
    except Exception as e:
        logger.warning(f"Error releasing the run fence presence lock: {e}")

    # 7. Close database pools, and the session folder holds share
    try:
        from src.server.database.session_lock import close_shared_lock_session

        await close_shared_lock_session()
    except Exception as e:
        logger.warning(f"Error closing shared lock session: {e}")

    try:
        from src.server.database.pool import get_or_create_pool

        conv_pool = get_or_create_pool()
        if not conv_pool.closed:
            logger.info("Closing conversation database pool...")
            await conv_pool.close()
            logger.info("Conversation database pool closed successfully")
    except Exception as e:
        logger.warning(f"Error closing conversation database pool: {e}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Run the server; a startup that fails once the database pools are open
    closes them, so the process exits instead of waiting on their workers.
    The parts' services it entered stop first, the packs' and then the
    server's own, while the pools they may use are still open.

    Under several workers a refusal at launch also stops the supervisor
    (server.py), which would otherwise start a new worker in its place for ever.
    """
    started = False
    builtin_services, pack_services = AsyncExitStack(), AsyncExitStack()
    try:
        async with _lifespan(app, builtin_services, pack_services):
            if refusals := os.environ.get("LANGALPHA_STARTUP_REFUSALS"):
                Path(f"{refusals}.ready").touch()
            started = True
            yield
    except BaseException as exc:
        if not started:
            await _stop_services(pack_services, "the packs' services")
            await _stop_services(builtin_services, "the server's own services")
            await _close_db_pools()
            if isinstance(exc, Exception):
                _stop_supervisor(exc)
        raise


async def _stop_services(services: AsyncExitStack, what: str) -> None:
    """Stop what ``services`` holds, saying so where a stop raises, so the
    failure that ended the start is the one that propagates."""
    try:
        await services.aclose()
    except Exception as e:
        logger.warning(f"Error stopping {what}: {e}")


def _stop_supervisor(exc: Exception) -> None:
    """Under several workers, a refusal before any worker started records why
    and stops the supervisor (server.py), which exits non-zero with it, as one
    worker would. A worker refused once others serve is left to uvicorn to
    start again, since its failure may be its own."""
    refusals = os.environ.get("LANGALPHA_STARTUP_REFUSALS")
    if not refusals or os.path.exists(f"{refusals}.ready"):
        return
    try:
        with open(refusals, "a") as f:
            f.write(f"{type(exc).__name__}: {exc}\n")
    finally:
        os.kill(os.getppid(), signal.SIGTERM)


class FenceSetupFailed(RuntimeError):
    """The configuration asks for the WriterGuard fence and it would not open."""


#: Tries, and how long each waits for its first connection, before a start
#: the configuration fences refuses to go on unfenced.
_FENCE_ATTEMPTS = 3
_FENCE_WAIT_S = 10.0


async def _open_fence() -> bool:
    """Open the WriterGuard's pinned-session pool where the configuration
    puts the checkpointer in the app tables' database, whether or not the
    agent's own setup got as far as the checkpointer; True when open.

    Unfenced is only what the configuration asks for. A fence that failed to
    open would leave the process unfenced, holding the presence lock
    exclusively and keeping every fenced process out for its life
    (``fence_presence``), so after a few tries the start is refused instead.
    Advisory locks are database-local, so a checkpointer elsewhere has no
    fence to open.
    """
    from src.server.database.pool import get_db_connection_string
    from src.server.services import writer_guard

    if os.getenv("MEMORY_DB_TYPE", "postgres") != "postgres":
        logger.warning(
            "WriterGuard off: the checkpointer is not Postgres; runs are unfenced, "
            "so this must be the only server process on its database"
        )
        return False
    app_dsn = get_db_connection_string()
    cp_pool = getattr(runtime.checkpointer, "conn", None)
    if cp_pool is not None:
        cp_dsn = getattr(cp_pool, "conninfo", None) or getattr(cp_pool, "_conninfo", "")
        if not writer_guard.same_database(app_dsn, cp_dsn):
            logger.warning(
                "WriterGuard off: the checkpointer's database differs from the app "
                "database; runs are unfenced, so this must be the only server process "
                "on its database"
            )
            return False
    failure: Exception | None = None
    for attempt in range(1, _FENCE_ATTEMPTS + 1):
        try:
            pool = await writer_guard.open_writer_pool(app_dsn)
            # Opening does not connect; a fence that cannot connect is none.
            await pool.wait(timeout=_FENCE_WAIT_S)
            return True
        except Exception as e:
            failure = e
            logger.warning(f"WriterGuard setup failed (try {attempt} of {_FENCE_ATTEMPTS}): {e}")
            await writer_guard.close_writer_pool()
            if attempt < _FENCE_ATTEMPTS:
                await asyncio.sleep(2.0)
    raise FenceSetupFailed(
        f"the checkpointer is Postgres in the app database, so runs are fenced, and "
        f"the WriterGuard pool would not open: {failure}"
    )


async def _prebuild_calendars() -> None:
    """Build every market calendar, so session lookups never build on a request path."""
    try:
        from market_protocol.calendars import prebuild_calendars

        built = await asyncio.to_thread(prebuild_calendars)
        logger.info(f"Market calendars pre-built: {built}")
    except Exception as e:
        logger.warning(f"Market calendar pre-build failed: {e}")


@contextmanager
def _agent_setup() -> Iterator[None]:
    """Setting the agent up fails soft, leaving its endpoints off, except
    where going on would run something other than what was configured."""
    try:
        yield
    except FileNotFoundError as e:
        logger.warning(f"Agent config not found: {e}")
        logger.warning("Agent endpoints will not be available")
    except PlatformSecretError:
        # Required platform Secrets are a configuration gate. Hosted mode
        # must never continue into a plaintext fallback or partial startup.
        raise
    except PreviewProxyConfigurationError:
        # The same kind of gate: private computers with nowhere to serve
        # their previews would hand out only dead links.
        raise
    except RenamedSettingError:
        # A config file still naming a renamed setting would load with that
        # value missing.
        raise
    except ConfigRefused:
        # A key or word this build does not have: the server would run
        # without what the operator asked for, with its health green.
        raise
    except Exception as e:
        logger.warning(f"Failed to initialize the agent: {e}")
        logger.warning("Agent endpoints may not work correctly")


@asynccontextmanager
async def _lifespan(
    app: FastAPI, builtin_services: AsyncExitStack, pack_services: AsyncExitStack
):
    """Initialize resources when server starts, cleanup when stops. The
    parts' services are entered on the stacks ``lifespan`` holds, so a start
    that fails after entering them stops them there."""
    workspace_manager = None

    # Configure logging based on environment settings (first thing on startup)
    configure_logging()
    logger.info(f"Event loop: {type(asyncio.get_running_loop()).__module__}")
    # Each overlay's own line came before logging was set up to show it (the
    # setup reads config.yaml), so they are named again here.
    if layered := overlays_layered():
        logger.info(f"Config overlays layered: {', '.join(layered)}")
    # Before anything starts a child: MCP servers below, CLIs and commands later.
    from src.server.utils.child_fds import keep_descriptors_from_children

    keep_descriptors_from_children()

    # Phase 2 of the OTel bootstrap (see module-top init_otel comment). Runs
    # per-worker so BatchSpanProcessor / PeriodicExportingMetricReader daemon
    # threads are owned by the worker process, not a dead pre-fork parent.
    init_otel_runtime()

    from src.server.telemetry.sentry import init_sentry

    init_sentry()

    from src.observability.langsmith_tracer import configure_trace_payloads

    configure_trace_payloads()

    # Container hardening diagnostics: confirm tini is PID 1 and log cgroup PID limit.
    # If PID 1 is python (not tini), `init: true` in compose silently failed and
    # orphaned browser subprocesses will accumulate until cgroup exhausts.
    _log_container_hardening()

    # Where each URL setting came from, and the URL settings a managed
    # deployment cannot run on, checked before anything opens: a refusal once
    # the pools are open leaves the process waiting on their tasks.
    from src.config.urls import check_at_boot

    check_at_boot()
    _note_ca_bundle()

    # What the open-source server's guard accepts, built with the app.
    if (loopback_guard := getattr(app.state, "loopback_guard", None)) is not None:
        logger.info(loopback_guard.describe())
    # Which pages' requests CORS answers, so a preflight answered 400
    # ("Disallowed CORS origin") can be read against it.
    if (cors_origins := getattr(app.state, "cors_origins", None)) is not None:
        logger.info(
            "CORS: answering pages at %s (allowed_origins in config.yaml; empty is "
            "SERVER_BASE_URL and PUBLIC_APP_URL)",
            cors_origins,
        )

    # Security warnings (one-time, startup only)
    from src.config.env import HOST_MODE

    if HOST_MODE == "oss":
        logger.warning(
            "HOST_MODE=oss: authentication is disabled. "
            "All endpoints are accessible without a token. "
            "Set HOST_MODE=platform for production use."
        )
    from src.config.encryption import check_key_at_boot

    if key_warning := check_key_at_boot():
        logger.warning(key_warning)

    # A multi-user server whose Postgres or Redis connection does not verify
    # the other end's certificate, warned once here rather than per connection.
    from src.config import connection_tls
    from src.utils.cache.redis_cache import get_cache_client

    redis_cache = get_cache_client()
    connection_tls.check_at_boot(redis_cache.url if redis_cache.enabled else None)

    # What a part will not start with fails the boot here, before the pools
    # open.
    for part in (*_builtin_parts, *_pack_parts):
        for check in part.boot_checks:
            check()

    # Initialize and open conversation database pool
    from src.server.database.pool import get_or_create_pool

    conv_pool = get_or_create_pool()
    # Extract connection details from pool
    conninfo = conv_pool._conninfo if hasattr(conv_pool, "_conninfo") else "unknown"
    try:
        # Parse basic connection info (format: postgresql://user:pass@host:port/dbname?sslmode=...)
        import re

        match = re.search(r"@([^:]+):(\d+)/([^?]+)", conninfo)
        if match:
            db_host, db_port, db_name = match.groups()
            await conv_pool.open()
            # Validate pool is ready with a simple health check
            async with conv_pool.connection() as conn:
                await conn.execute("SELECT 1")
            logger.info(f"Conversation DB: Connected to {db_host}:{db_port}/{db_name}")
        else:
            await conv_pool.open()
            # Validate pool is ready with a simple health check
            async with conv_pool.connection() as conn:
                await conn.execute("SELECT 1")
            logger.info("Conversation DB: Connected successfully")
    except Exception as e:
        if match:
            logger.error(
                f"Conversation DB: Failed to connect to {db_host}:{db_port}/{db_name} - {e}"
            )
        else:
            logger.error(f"Conversation DB: Failed to connect - {e}")
        raise

    # A database behind this build's base chain, or a pack on disk behind
    # its own, refuses the start, before anything reads or writes the tables.
    from src.server.services.pack_migrations import check_migrations

    await check_migrations(conv_pool)

    # Auto-provision local dev user when Supabase auth is disabled
    from src.config.settings import HOST_MODE, LOCAL_DEV_USER_ID

    if HOST_MODE == "oss":
        from src.server.database.user import get_user, create_user_from_auth

        # Only provision if name is missing or user doesn't exist
        existing = await get_user(LOCAL_DEV_USER_ID)
        if not existing or not existing.get("name"):
            await create_user_from_auth(
                user_id=LOCAL_DEV_USER_ID,
                name="Local User",
            )
            logger.info(f"[auth] Local dev user provisioned: {LOCAL_DEV_USER_ID}")

    # Initialize Redis cache
    try:
        from src.utils.cache.redis_cache import init_cache

        logger.info("Initializing Redis cache client...")
        await init_cache()
        logger.info("Redis cache client initialized")

    except Exception as e:
        logger.warning(f"Redis cache initialization failed: {e}")
        logger.warning("Server will continue without caching")

    # Report-back state an earlier build wrote under the Flash agent's names
    # is renamed before this worker serves; nothing reads the old names.
    from src.server.services.report_back.handoff.retired_names import (
        rename_retired_names,
    )

    await rename_retired_names()

    # Sandbox path writes take a Redis lease so the workers agree on one
    # writer per file. Fails open when the cache is down (see the module).
    from src.server.services.path_lock_coordination import install as install_path_lease

    install_path_lease()

    # Built beside the config load and MCP discovery below, which mostly wait on
    # other processes and read no calendar; awaited ahead of the first service.
    calendars = asyncio.create_task(_prebuild_calendars(), name="prebuild-calendars")

    # Start LocalRunExecutor cleanup task
    try:
        manager = LocalRunExecutor.get_instance()
        await manager.start_cleanup_task()
    except Exception as e:
        logger.warning(f"Failed to start LocalRunExecutor cleanup task: {e}")

    # Warm and validate repository-shipped workflows so bad seeds are logged
    # during startup rather than on the first request.
    try:
        from harness.agent.middleware.background_subagent.workflow.prebuilt import (
            get_prebuilt_workflows,
        )

        prebuilts = get_prebuilt_workflows()
        logger.info(f"Loaded {len(prebuilts.names())} pre-built workflow(s)")
    except Exception as e:
        logger.warning(f"Pre-built workflow warmup failed: {e}")

    # Keys and the sandbox choice saved in the setup step read like any other
    # environment value, so they have to be there before config is loaded.
    from src.server.services.setup_settings import lifecycle as setup_settings

    config_reading = await setup_settings.boot()

    # Initialize the agent's configuration and session service
    with _agent_setup():
        from harness.config import load_from_files, ConfigContext

        logger.info("Loading agent configuration...")
        runtime.agent_config = await load_from_files(
            context=ConfigContext.SDK,
            autodetect=config_reading.autodetect,
            in_reach=config_reading.in_reach,
        )

        from src.config.env import PUBLIC_APP_URL, SERVER_BASE_URL

        check_preview_proxy_config(
            proxy_required_by=preview_proxy_requirements(
                runtime.agent_config.sandbox
            ),
            app_urls=(SERVER_BASE_URL, PUBLIC_APP_URL, *get_allowed_origins()),
        )

        from src.server.services.plugins.bundled import component_owners

        runtime.bundle_owners = component_owners()

        from src.server.services.platform_secret_rollout import (
            reconcile_platform_secrets_at_boot,
        )

        await reconcile_platform_secrets_at_boot(runtime.agent_config)

        from src.server.services.firecrawl_accounts import warn_if_discovery_keyless

        warn_if_discovery_keyless(runtime.agent_config)

        from src.server.services.egress.platform_accounts import (
            disable_unreachable_platform_servers,
        )

        disable_unreachable_platform_servers(runtime.agent_config)
        logger.info("Agent configuration loaded successfully")

        # Connect once, freeze, install as the process-global registry so every
        # Session borrows the same tool snapshot instead of spawning its own
        # MCP cohort. Failures here are non-fatal: Sessions fall back to a
        # per-instance registry.
        from harness.core.mcp_registry import (
            MCPRegistry,
            set_global_registry,
        )

        mcp_registry = None
        try:
            core_config = runtime.agent_config.to_core_config()
            mcp_registry = MCPRegistry(core_config)
            await mcp_registry.connect_all(retry_builtin_remote=True, share_bundled=True)
            await mcp_registry.freeze()
            set_global_registry(mcp_registry)
            logger.info(
                "Global MCP registry frozen at startup (servers=%d)",
                len(mcp_registry.connectors),
            )
        except Exception as exc:
            # Tear down any subprocesses connect_all already spawned, regardless
            # of how far freeze() got. ``disconnect_all`` short-circuits when
            # _frozen=True, so use the force variant here to avoid leaks if the
            # exception fired between freeze setting _frozen and the install.
            if mcp_registry is not None:
                try:
                    await mcp_registry._force_disconnect_all()
                except Exception:
                    pass
            logger.warning(
                "Failed to install global MCP registry "
                "(error_type=%s); sessions will fall back to per-instance "
                "registries.",
                type(exc).__name__,
            )

        # Everything from here on may read one, and none is left to build on
        # the event loop.
        await calendars

        # Initialize generic one-shot LLM call wrapper. Constructed once so
        # every server-side utility LLM call (thread titles,
        # follow-up suggestions, etc.) shares a single BYOK/OAuth-aware entry
        # point.
        from src.server.services.llm.service import LLMService

        runtime.llm_service = LLMService(
            agent_config=runtime.agent_config, logger=logger
        )
        logger.info("LLMService initialized")

        # Initialize workspace manager. Its idle sweep times each computer by
        # that computer's own provider settings.
        from src.server.services.workspace_manager import WorkspaceManager

        workspace_manager = WorkspaceManager.get_instance(
            config=runtime.agent_config,
            cleanup_interval=300,  # 5 minutes
        )
        await workspace_manager.start_cleanup_task()
        logger.info("Workspace Manager initialized")

        # What each sandbox was in before a start, and the provider's own
        # start time, reach the computer events and the usage ledger from here.
        from src.server.services.computer_usage.reconnects import (
            install_reconnect_listener,
        )

        install_reconnect_listener()

        # An ssh computer logs in with its owner's key, which the provider
        # reads through this loader; any worker may start one. A machine that
        # connects out is reached through the gateway the second loader names.
        from src.server.services.ssh_computers import install_client_key_loader
        from src.server.services.ssh_tunnels import install_gateway_loader

        install_client_key_loader()
        install_gateway_loader()

        # A create that fails may still leave a sandbox running; the provider
        # records it for the sweep, in whichever worker the create ran.
        from src.server.services.abandoned_sandbox_sweep import (
            install_abandoned_sink,
        )

        install_abandoned_sink()

        # Platform-secret migration sweep: converges running sandboxes left
        # behind the fleet generation (always-on sandboxes never re-init, so
        # only this sweep ever scrubs them). Inert without an active catalog.
        # Started after the Workspace Manager, which creates the
        # ComputerManager its first pass needs.
        try:
            from src.server.services.platform_secret_sweep import (
                PlatformSecretSweeper,
            )

            PlatformSecretSweeper.get_instance().start(
                runtime.agent_config.to_core_config()
            )
        except Exception as e:
            logger.warning(f"Failed to start PlatformSecretSweeper: {e}")

        # Tool-table sweep: converges running computers whose tools are behind
        # the server's table, which always-on computers' warm sessions would
        # otherwise never reach. Needs the ComputerManager, as above.
        try:
            from src.server.services.toolset_sweep import ToolsetSweeper

            ToolsetSweeper.get_instance().start()
        except Exception as e:
            logger.warning(f"Failed to start ToolsetSweeper: {e}")

        # Initialize the agent's checkpointer for state persistence
        from src.server.utils.checkpointer import (
            get_checkpointer,
            open_checkpointer_pool,
            get_store,
            setup_store,
        )

        runtime.checkpointer = get_checkpointer(
            memory_type=os.getenv("MEMORY_DB_TYPE", "postgres"),
            db_host=os.getenv("DB_HOST", "localhost"),
            db_port=os.getenv("DB_PORT", "5432"),
            db_name=os.getenv("DB_NAME", "postgres"),
            db_user=os.getenv("DB_USER", "postgres"),
            db_password=os.getenv("DB_PASSWORD", "postgres"),
        )
        await open_checkpointer_pool(runtime.checkpointer)
        # Validate checkpointer pool is ready with a health check
        if runtime.checkpointer and hasattr(runtime.checkpointer, "conn"):
            pool = runtime.checkpointer.conn
            async with pool.connection() as conn:
                await conn.execute("SELECT 1")
        logger.info("Agent checkpointer initialized")

        # Initialize LangGraph Store (shares pool with checkpointer)
        try:
            runtime.store = get_store(runtime.checkpointer)
            if runtime.store:
                await setup_store(runtime.store)
                logger.info("LangGraph Store initialized")
        except Exception as e:
            logger.warning(f"LangGraph Store setup failed: {e}")
            logger.warning("Offloaded ID dedup will use in-memory fallback")
            runtime.store = None

    # Again for a setup that failed softly above before it waited.
    await calendars

    # A gate of the same kind, outside the catch-all: with the CLI inside
    # cloud computers' sandboxes, a kind with no Medium tier would refuse every
    # one of its computers as too small.
    if runtime.agent_config is not None:
        from src.server.services.claude_code.hosted import check_sandbox_tiers
        from src.server.services.egress.reachability import (
            check_sandbox_urls,
            routed_egress_warning,
        )

        check_sandbox_tiers(runtime.agent_config.sandbox)
        # Whether the provider's sandboxes can dial the addresses minted for them.
        check_sandbox_urls(runtime.agent_config.sandbox)
        # What Docker sandboxes reach that only the host's firewall closes.
        if egress_warning := routed_egress_warning(runtime.agent_config.sandbox):
            refused(logger, "sandbox.docker_egress", "%s", egress_warning)

    setup_settings.start()

    # The writer guard, outside the agent init catch-all: fenced wherever the
    # configuration asks, or no start at all.
    await _open_fence()

    # Multi-worker hard gate: without the fence, two workers could both
    # write one thread's checkpoints. Refuse to boot rather than corrupt.
    from src.server.services import writer_guard as _wg

    _workers = int(os.getenv("LANGALPHA_WORKERS", "1") or 1)
    if _workers > 1:
        if not _wg.guard_enabled():
            raise RuntimeError(
                f"--workers={_workers} requires the WriterGuard fence: "
                f"use a Postgres checkpointer in the same database as "
                f"the app tables, or run a single worker."
            )
    # The same rule across processes this one cannot count, other pods and
    # hosts included, read from Postgres: an unfenced process starts only as
    # the one on this database, and nothing fenced starts beside it. Ahead of
    # the startup recovery below, which reaps unprobed when unfenced.
    from src.server.services.runs import fence_presence

    await fence_presence.claim(fenced=_wg.guard_enabled())

    # Start the hook-outbox drainer BEFORE the stale-run sweep so the jobs
    # the sweep enqueues (and any left over from the previous process — the
    # lease-expiry reclaim doubles as startup recovery) start executing
    # immediately. Executor registration must precede start(): the outbox
    # never imports handlers, and a type this drainer cannot run is left to
    # another live drainer that can, or nacked toward dead.
    # Imports + registration OUTSIDE the guard: a failure there is a code bug
    # that must crash the worker loudly — swallowed, it leaves the drainer
    # permanently off behind one WARN line (report-backs undelivered, burst
    # slots leaking).
    from src.server.services.features import register_feature_off_hook
    from src.server.services.hook_outbox import HookOutboxDrainer
    from src.server.services.wakeups import cancel as wakeups_cancel

    _register_executors((*_builtin_parts, *_pack_parts))
    # Turning wakeups off ends what the agent set, on every thread.
    register_feature_off_hook("wakeups", wakeups_cancel.setting_off)
    # Turning Claude Code off deletes a setup token stored for the user.
    from src.server.services.claude_code.hosted import register_opt_out

    register_opt_out()
    try:
        HookOutboxDrainer.get_instance().start()
        logger.info("HookOutboxDrainer started")
    except Exception as e:
        logger.warning(f"Failed to start HookOutboxDrainer: {e}")

    # Recovery scanner (turn lifecycle v4, Phase 2.2): one startup pass
    # (assume_dead covers the unfenced case: the presence lock above makes this
    # the only process, so its restart proves any open run's executor is
    # dead), one-time thread
    # projection heal, then the periodic guarded loop when the fence is up.
    try:
        from src.server.services.runs.recovery import RecoveryScanner

        scanner = RecoveryScanner.get_instance()
        recovered = await scanner.scan_once(assume_dead=True)
        if recovered:
            logger.warning(f"Startup recovery finalized {recovered} stale run(s)")
        await scanner.heal_thread_projections()
        scanner.start()
    except Exception as e:
        logger.warning(f"Recovery scanner startup failed: {e}")

    # Graceful restart: drain on request or on SIGTERM, leaving this worker's
    # running work for the next process to resume.
    from src.server.services.runs import restart_drain

    restart_drain.start(
        asyncio.get_running_loop(),
        turn_starters=_drain_turn_starters((*_builtin_parts, *_pack_parts)),
    )

    # Turn-cancel nudge listener (v4 Phase 2.4e): a /cancel landing on
    # another worker signals this one's executor via pub/sub.
    try:
        from src.server.services.runs.cancel import TurnCancelListener

        TurnCancelListener.get_instance().start()
        logger.info("TurnCancelListener started")
    except Exception as e:
        logger.warning(f"Failed to start TurnCancelListener: {e}")

    # The server's own parts' services, exited in reverse at step 0.0b below.
    # The services this lifespan starts and stops by hand at their own places
    # stay out of the parts, since their stops are deliberately not the
    # reverse of their starts, which a part's services cannot say.
    await _enter_services(_builtin_parts, builtin_services)

    # Start AutomationScheduler (polling loop for time-based triggers)
    try:
        from src.server.services.automation_scheduler import AutomationScheduler

        automation_scheduler = AutomationScheduler.get_instance()
        await automation_scheduler.start()
        logger.info("AutomationScheduler started")
    except Exception as e:
        logger.warning(f"Failed to start AutomationScheduler: {e}")
        logger.warning("Scheduled automations will not run")

    # Start WakeupSweeper (fires agents' timed wakeups). Every worker runs
    # one: its fires are guarded claims, so none doubles another's.
    try:
        from src.server.services.wakeups.sweep import WakeupSweeper

        await WakeupSweeper.get_instance().start()
        logger.info("WakeupSweeper started")
    except Exception as e:
        logger.warning(f"Failed to start WakeupSweeper: {e}")

    # Start IdleCompactionSweeper (summarizes idle threads while their prompt
    # cache is warm). Every worker runs one: a claim deletes its row.
    try:
        from src.server.handlers.idle_compaction import fire as fire_idle_compaction
        from src.server.services.idle_compaction import start_sweeper

        if await start_sweeper(fire_idle_compaction):
            logger.info("IdleCompactionSweeper started")
        else:
            logger.info("IdleCompactionSweeper not started: the idle_compaction feature is off")
    except Exception as e:
        logger.warning(f"Failed to start IdleCompactionSweeper: {e}")

    # Start ProvenanceGCService (daily mark-sweep of orphaned result bodies)
    try:
        from src.server.services.provenance_gc import ProvenanceGCService

        provenance_gc = ProvenanceGCService.get_instance()
        await provenance_gc.start()
        logger.info("ProvenanceGCService started")
    except Exception as e:
        logger.warning(f"Failed to start ProvenanceGCService: {e}")

    # Start the Drive's trash sweep (purges what the trash has kept long enough)
    try:
        from src.server.services.drive.sweep import DriveTrashSweep

        await DriveTrashSweep.get_instance().start()
    except Exception as e:
        logger.warning(f"Failed to start DriveTrashSweep: {e}")

    # Start WorkspaceFileGCService (condemn-then-reap of unreferenced file blobs)
    try:
        from src.server.services.workspace_file_gc import WorkspaceFileGCService

        await WorkspaceFileGCService.get_instance().start()
    except Exception as e:
        logger.warning(f"Failed to start WorkspaceFileGCService: {e}")

    # A multipart upload the process died holding is never aborted by us;
    # only the bucket's own expiry rule reclaims its parts. The check only
    # feeds a warning, so an unresponsive store must not hold up startup.
    try:
        from src.server.database.blob_keys import UPLOAD_KEY_PREFIX
        from src.server.database.drive.uploads import MAX_AGE
        from src.utils.storage import has_multipart_cleanup_rule

        if (
            await asyncio.wait_for(
                asyncio.to_thread(
                    has_multipart_cleanup_rule,
                    min_days=MAX_AGE.days + 1,
                    prefix=UPLOAD_KEY_PREFIX,
                ),
                timeout=5,
            )
            is False
        ):
            logger.warning(
                "Storage bucket has no rule expiring incomplete multipart uploads, "
                "or one sooner than 7 days; parts of an upload interrupted "
                "mid-transfer are kept and billed without one, and a Drive file "
                "sent in parts may stay open up to 6 days before one aborts it. "
                "Add an AbortIncompleteMultipartUpload lifecycle rule of at least 7 days."
            )
    except Exception as e:
        logger.info(f"Skipped the multipart cleanup rule check: {e!r}")

    # Confirm the runtime credit gate can reach its lease service, and on
    # terms its refresher can work with. Both failures it catches are silent
    # at request time.
    try:
        from src.server.services.credit_gate_port import verify_credit_gate_wiring

        await verify_credit_gate_wiring()
    except Exception as e:
        logger.warning(f"Credit gate wiring check failed: {e}")

    from src.server.auth.jwt_bearer import warm_jwks
    from src.server.auth.oauth_resource import warm_oauth_resource_keys

    await warm_jwks()
    await warm_oauth_resource_keys()

    # The packs' background work, now that the server's own runs. A service
    # that cannot start says so itself and the rest go on; what raises here
    # is a fault in the pack, and stops the boot.
    await _enter_services(_pack_parts, pack_services)

    # A built-in remote server still down after boot's retry budget, or
    # awaiting a credential, is retried in the background, so this worker
    # heals when it answers instead of serving without its tools until a
    # restart. Last, so nothing above can fail startup with the task running.
    from harness.core.mcp_registry import get_global_registry, reconnect_builtin_remote

    mcp_reconnect: asyncio.Task[None] | None = None
    booted_registry = get_global_registry()
    if booted_registry is not None and (
        booted_registry.failed_builtin_remote or booted_registry.awaiting_credential
    ):
        mcp_reconnect = asyncio.create_task(
            reconnect_builtin_remote(), name="mcp-builtin-reconnect"
        )
        logger.info(
            "Reconnecting built-in MCP servers in the background: %s",
            ", ".join(
                sorted({*booted_registry.failed_builtin_remote, *booted_registry.awaiting_credential})
            ),
        )

    # Startup leaves ~700k import-time objects (pydantic schemas, routes,
    # module state) that never die, and every full collection re-walks them
    # while the loop is frozen. Freezing moves them out of the collector for
    # good; the collect first keeps startup garbage from being frozen with them.
    gc.collect()
    gc.freeze()
    logger.info(f"Froze {gc.get_freeze_count()} startup objects out of the GC")
    # And what the first turns load for good, once the worker is idle.
    from src.server.services import heap_settle

    settle = asyncio.create_task(heap_settle.run(), name="heap-settle")

    yield  # Server is running

    # Shutdown
    logger.info("Application shutdown started...")
    # Before anything stops: running turns and subagents are cancelled and
    # recorded for the next process to resume, while every pool is open.
    try:
        from src.server.services.runs import restart_drain

        await restart_drain.stop()
    except Exception as e:
        logger.warning(f"Error draining for restart: {e}")
    # Then let those runs settle, before the steps below take the subagent
    # registry, the computers and the sessions their endings still use.
    try:
        await LocalRunExecutor.get_instance().shutdown()
    except Exception as e:
        logger.error(f"Error settling runs for shutdown: {e}")
    # The packs' services next, in the reverse of the order they started,
    # while everything of the server's but its turn starters still runs.
    try:
        await pack_services.aclose()
    except Exception as e:
        logger.warning(f"Error stopping the packs' services: {e}")
    # Before the registry is cleared below, which would end it anyway, so an
    # attempt in flight closes its connection while the loop still runs.
    if mcp_reconnect is not None:
        mcp_reconnect.cancel()
        await asyncio.gather(mcp_reconnect, return_exceptions=True)
    # And those a settings reload started since.
    from harness.core.mcp_registry import stop_healing

    await stop_healing()
    settle.cancel()
    await asyncio.gather(settle, return_exceptions=True)
    # After the packs' services, one of which may have started a refresh.
    from src.server.services.brand_icons import stop_refreshes

    await stop_refreshes()

    # 0.0. Stop the recovery scanner first — no new recovery work while the
    # process drains (live runs hold their guards and are skipped anyway).
    try:
        from src.server.services.runs.recovery import RecoveryScanner

        await RecoveryScanner.get_instance().stop()
    except Exception as e:
        logger.warning(f"Error stopping RecoveryScanner: {e}")

    # 0.0a. Stop the platform-secret sweep — no new scrubs while draining.
    try:
        from src.server.services.platform_secret_sweep import (
            PlatformSecretSweeper,
        )

        await PlatformSecretSweeper.get_instance().stop()
    except Exception as e:
        logger.warning(f"Error stopping PlatformSecretSweeper: {e}")

    try:
        from src.server.services.toolset_sweep import ToolsetSweeper

        await ToolsetSweeper.get_instance().stop()
    except Exception as e:
        logger.warning(f"Error stopping ToolsetSweeper: {e}")

    try:
        # Before the client its probes dial with closes.
        from src.server.services.egress.refusal_watch import drain

        await drain()
    except Exception as e:
        logger.warning(f"Error finishing the relay's credential checks: {e}")

    try:
        from src.server.services.egress.relay import close_relay_client

        await close_relay_client()
    except Exception as e:
        logger.warning(f"Error closing egress relay client: {e}")

    try:
        from src.server.services.firecrawl_accounts import close_partner_client

        await close_partner_client()
    except Exception as e:
        logger.warning(f"Error closing Firecrawl partner client: {e}")

    # 0.0b. Stop the turn-cancel nudge listener.
    try:
        from src.server.services.runs.cancel import TurnCancelListener

        await TurnCancelListener.get_instance().stop()
    except Exception as e:
        logger.warning(f"Error stopping TurnCancelListener: {e}")

    # 0.0b. Stop the server's own parts' services, in reverse start order so
    # nothing is still publishing into a listener that has gone.
    try:
        await builtin_services.aclose()
    except Exception as e:
        logger.warning(f"Error stopping the server's own services: {e}")

    # 0.1. Shutdown ProvenanceGCService
    try:
        from src.server.services.provenance_gc import ProvenanceGCService

        await ProvenanceGCService.get_instance().stop()
    except Exception as e:
        logger.warning(f"Error shutting down ProvenanceGCService: {e}")

    try:
        from src.server.services.drive.sweep import DriveTrashSweep

        await DriveTrashSweep.get_instance().stop()
    except Exception as e:
        logger.warning(f"Error stopping DriveTrashSweep: {e}")

    try:
        from src.server.services.workspace_file_gc import WorkspaceFileGCService

        await WorkspaceFileGCService.get_instance().stop()
    except Exception as e:
        logger.warning(f"Error shutting down WorkspaceFileGCService: {e}")

    # 0.1b. Stop following the saved setup settings
    try:
        from src.server.services.setup_settings import lifecycle as setup_settings

        await setup_settings.stop()
    except Exception as e:
        logger.warning(f"Error stopping the setup settings follower: {e}")

    try:
        from src.server.services.wakeups.sweep import WakeupSweeper

        await WakeupSweeper.get_instance().stop()
    except Exception as e:
        logger.warning(f"Error shutting down WakeupSweeper: {e}")

    try:
        from src.server.services.idle_compaction import IdleCompactionSweeper

        await IdleCompactionSweeper.get_instance().stop()
    except Exception as e:
        logger.warning(f"Error shutting down IdleCompactionSweeper: {e}")

    # 1. Shutdown AutomationScheduler
    try:
        from src.server.services.automation_scheduler import AutomationScheduler

        scheduler = AutomationScheduler.get_instance()
        await scheduler.shutdown()
    except Exception as e:
        logger.warning(f"Error shutting down AutomationScheduler: {e}")

    # 2. Cancel background subagent tasks
    try:
        registry_store = BackgroundRegistryStore.get_instance()
        await registry_store.cancel_all(force=True)
    except Exception as e:
        logger.warning(f"Error cancelling background subagent tasks: {e}")

    # 2.5. Close the preview proxy's upstream pool; its keep-alive renewals
    # reach the Workspace Manager, so they go before it does.
    preview_proxy = getattr(app.state, "preview_proxy", None)
    if preview_proxy is not None:
        try:
            await preview_proxy.aclose()
        except Exception as e:
            logger.warning(f"Error closing the preview proxy: {e}")

    # 3. Shutdown Workspace Manager (stop cleanup task, clear cache)
    if workspace_manager is not None:
        try:
            # Drain in-flight warm tasks first so a task cancelled mid-Phase-2
            # reverts its 'starting' row to 'stopped' (CancelledError revert)
            # instead of being torn down abruptly and left wedged.
            from src.server.services.background_starts import drain_start_tasks

            await drain_start_tasks()
        except Exception as e:
            logger.warning(f"Error draining background starts: {e}")
        try:
            logger.info("Shutting down Workspace Manager...")
            await workspace_manager.shutdown()
            logger.info("Workspace Manager shutdown complete")
        except Exception as e:
            logger.warning(f"Error during Workspace Manager shutdown: {e}")

    # 4. Forget this worker's session handles. A sibling worker may still be using
    # the same computer, so process shutdown must not stop the shared sandbox.
    try:
        from harness.core.session import SessionManager

        logger.info("Detaching agent sessions...")
        SessionManager.detach_all()
        logger.info("Agent sessions detached")
    except Exception as e:
        logger.warning(f"Error stopping agent sessions: {e}")

    # 4.5. Drop the global MCP registry reference (frozen snapshot — no
    # subprocesses to terminate). Hygiene only.
    try:
        from harness.core.mcp_registry import clear_global_registry

        clear_global_registry()
    except Exception as e:
        logger.debug(f"Error clearing global MCP registry: {e}")

    # 6. Again, for a turn that slipped in while the steps above ran.
    try:
        manager = LocalRunExecutor.get_instance()
        await manager.shutdown()  # Uses shutdown_timeout from config.yaml
    except Exception as e:
        logger.error(f"Error during LocalRunExecutor shutdown: {e}")

    # 6a. In the desktop app, its computer goes with its server: after the runs
    # on it have settled, while the pools are still open.
    try:
        from src.server.services.desktop_app import stop_this_computer

        await stop_this_computer()
    except Exception as e:
        logger.warning(f"Error stopping this computer: {e}")

    # 6b. Stop the hook-outbox drainer AFTER BTM shutdown so jobs enqueued by
    # those final finalizes still execute; anything unclaimed survives
    # durably for the next startup's reclaim.
    try:
        from src.server.services.hook_outbox import HookOutboxDrainer

        await HookOutboxDrainer.get_instance().stop()
        logger.info("HookOutboxDrainer stopped")
    except Exception as e:
        logger.warning(f"Error stopping HookOutboxDrainer: {e}")

    # Then the automation settlements still sending their webhooks, now that
    # every settler (scheduler, price monitor, drainer) has stopped and before
    # the pools they write to close: a settled row is never found again.
    try:
        from src.server.services.automation_settlement import drain_tails

        await drain_tails()
    except Exception as e:
        logger.warning(f"Error draining automation settlements: {e}")

    # Then the activity log's pending writes, briefly, while the pools, Redis
    # and the auth service's client they use are still open.
    try:
        await activity.drain(timeout=activity.SHUTDOWN_DRAIN_S)
    except Exception as e:
        logger.warning(f"Error draining activity writes: {e}")

    # 6c-7. The writer-guard, checkpointer and database pools, AFTER BTM
    # shutdown (see _close_db_pools).
    await _close_db_pools()

    # 8. Close the Redis pools. All three, unconditionally — the status pubsub
    # pool used to be closed only when a workspace manager existed, so some
    # shutdown paths leaked it.
    try:
        from src.utils.cache.pubsub_pool import close_status_pubsub_pool

        await close_status_pubsub_pool()
    except Exception as e:
        logger.warning(f"Error closing status pubsub pool: {e}")

    try:
        from src.utils.cache.stream_pool import close_stream_reader_pool

        await close_stream_reader_pool()
    except Exception as e:
        logger.warning(f"Error closing Redis stream-reader pool: {e}")

    try:
        from src.utils.cache.redis_cache import close_cache

        logger.info("Closing Redis cache client...")
        await close_cache()
        logger.info("Redis cache client closed")
    except Exception as e:
        logger.warning(f"Error closing Redis cache: {e}")

    # 9. Close usage-limits HTTP client
    try:
        from src.server.utils.http_client import close_http_client

        await close_http_client()
        logger.info("Usage limits HTTP client closed")
    except Exception as e:
        logger.warning(f"Error closing usage limits HTTP client: {e}")

    try:
        from src.server.services.push.apns import close_apns_client

        await close_apns_client()
    except Exception as e:
        logger.warning(f"Error closing APNs client: {e}")

    # 9.1. Close the messaging gateway HTTP client
    try:
        from src.tools.messaging.tools import close_client

        await close_client()
    except Exception as e:
        logger.warning(f"Error closing messaging HTTP client: {e}")

    # 9.5. Close the PDF render browser singleton (headless Chromium), if one
    # was launched to serve ?format=pdf. No-op when the pdf extra is unused.
    try:
        from src.server.services.pdf_render import close_browser

        await close_browser()
    except Exception as e:
        logger.warning(f"Error closing PDF render browser: {e}")

    # 10. Flush + shut down OTel providers last, so spans/metrics emitted by
    # the earlier shutdown steps reach the collector before the daemon threads
    # exit. No-op when OTel is disabled. Run on a worker thread because
    # BatchSpanProcessor.force_flush() is synchronous and can block up to its
    # default 30s timeout — we must not stall the event loop here.
    try:
        await asyncio.to_thread(shutdown_otel_runtime)
    except Exception as e:
        logger.warning(f"Error shutting down OTel runtime: {e}")

    logger.info("Application shutdown complete")


def _register_executors(parts: tuple[ServerPart, ...]) -> None:
    for part in parts:
        for register in part.outbox_executors:
            register()


def _drain_turn_starters(parts: tuple[ServerPart, ...]) -> tuple[tuple[str, Any], ...]:
    """The loops a restart drain stops, in the order it stops them: each
    part's in turn, the server's own before the packs'. A stop reads its
    loop's singleton when it runs."""
    return tuple(starter for part in parts for starter in part.turn_starters)


async def _enter_services(parts: tuple[ServerPart, ...], services: AsyncExitStack) -> None:
    """Start each part's services in order on ``services``, which stops them
    in reverse and goes on past one whose stop raises. One that raises on
    entry leaves those before it on the stack."""
    for part in parts:
        for service in part.services:
            await services.enter_async_context(service())
