"""
FastAPI application setup, initialization, and middleware configuration.

This module contains:
- Application lifespan management (startup/shutdown)
- Global state initialization (agent_config, workspace_manager, checkpointer)
- Middleware setup (CORS, request ID)
- Router registration
"""

# ============================================================================
# Windows Event Loop Fix (must be before any async imports)
# ============================================================================
# On Windows, Python 3.8+ defaults to ProactorEventLoop, which is incompatible
# with psycopg's async mode. Set WindowsSelectorEventLoopPolicy before any
# async code runs to avoid "ProactorEventLoop" errors when opening connection pools.
import sys
import asyncio
import gc

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

# ============================================================================
# Imports and Global Variables
# ============================================================================
import importlib
import logging
import os
import re
import signal
import certifi

os.environ["SSL_CERT_FILE"] = certifi.where()
os.environ["REQUESTS_CA_BUNDLE"] = certifi.where()

from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from uuid import uuid4

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exception_handlers import http_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from starlette.middleware.gzip import GZipMiddleware

from ptc_agent.core.sandbox.livefs_runtime.protocol import PREFIX as LIVEFS_PREFIX
from ptc_agent.core.sandbox.platform_secrets import PlatformSecretError
from ptc_agent.core.sandbox.providers.ssh_errors import SSHConnectError
from src.server.services.computer_errors import NeedsComputer
from ptc_agent.core.sandbox.runtime import SandboxGoneError, SandboxTransientError
from src.server.app.logos import LOGOS_PREFIX, router as logos_router
from src.server.preview_proxy import install_preview_proxy
from src.config.logging_config import configure_logging
from src.config.settings import (
    get_allowed_origins,
    is_brokerage_marks_warm_on_startup_enabled,
)
from src.observability import init_otel, init_otel_runtime, shutdown_otel_runtime
from src.observability.private_query import drop_span_query
from src.server.services.runs.executor import LocalRunExecutor
from src.server.services import activity
from src.server.services.policy import PolicyDenied
from src.server.services.cli_calls import CliCallRecorder
from src.server.services.membership import MembershipReadScope
from src.server.utils.request_client import RequestClientMiddleware
from src.server.services.background_registry_store import BackgroundRegistryStore
from src.server.utils.api import caller_of
from src.server.utils.api import find_malformed_route_ids  # TEMP (malformed-id-diag)
from src.config.env import RenamedSettingError
from src.server.services.preview_base import (
    PreviewProxyConfigurationError,
    check_preview_proxy_config,
    preview_proxy_requirements,
)
from src.server.utils.pg_sanitize import drop_non_finite
from src.server.utils.error_sanitization import (
    COMPUTER_UNREACHABLE_HEADER,
    sandbox_failure_http,
    single_line,
)

# Phase 1: install fork-safe class-level instrumentor patches BEFORE FastAPI(...)
# is constructed. FastAPIInstrumentor patches the FastAPI class — must run
# before any instance exists. No providers, no daemon threads here.
#
# Phase 2 (init_otel_runtime) runs in the lifespan startup below, AFTER any
# fork performed by uvicorn --workers N. Daemon threads inside BatchSpanProcessor
# / PeriodicExportingMetricReader do not survive fork(), so they must be
# created per-worker.
#
# No-op when OTEL_EXPORTER_OTLP_ENDPOINT is unset; wrapped in try/except
# internally so a broken instrumentor cannot prevent server startup.
_otel_enabled = init_otel()

logger = logging.getLogger(__name__)


INTERNAL_SERVER_ERROR_DETAIL = "Internal Server Error"

# Global variables
agent_config = None  # PTC Agent configuration (loaded from config files)
# Which bundle owns each shipped MCP server and skill, as of the read that
# composed `agent_config`. Enforcement reads this rather than re-reading
# plugins/, so it cannot disagree with the server set actually running; the
# Plugins page keeps the live read, where showing an edited manifest at once
# is the point. See services/plugins/bundled.enforcement_owners.
bundle_owners = None
workspace_manager = None  # Workspace manager instance
checkpointer = None  # PTC Agent LangGraph checkpointer for state persistence
store = None  # LangGraph Store for cross-turn metadata persistence
llm_service = None  # Generic one-shot LLM call wrapper (BYOK/OAuth-aware)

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


# Per-worker background singletons sharing one lifecycle shape: importable
# lazily, ``get_instance()``, sync ``start()``, async ``stop()``. A table
# rather than a stanza each, so adding one is a row and neither direction can
# drift out of sync with the other.
_REDIS_BACKGROUND_SINGLETONS: tuple[tuple[str, str], ...] = (
    # A run that dies before its terminal never stamps a TTL, so its event
    # stream would stay resident forever.
    ("StreamRetentionSweeper", "src.server.services.stream_retention_sweep"),
    # One PSUBSCRIBE per worker feeds every open /watch, instead of one pinned
    # Redis connection per viewer.
    ("ThreadWakeListener", "src.server.services.report_back.handoff.wake_listener"),
    # Tells apart "Redis is slow" from "this worker's loop was blocked", which
    # read identically at the redis-py boundary.
    ("EventLoopLagMonitor", "src.observability.loop_lag"),
    # Refreshes expiring MCP OAuth connections ahead of the hot path; the
    # per-connection advisory try-lock dedups it across workers.
    ("McpOAuthRefreshSweeper", "src.server.services.mcp_oauth.sweep"),
    # Keeps running sandboxes' market-data tokens fresh between turns; a
    # claim on each computer's row in Postgres dedups it across workers.
    ("DataTokenSweeper", "src.server.services.data_token_sweep"),
    # The same for the token the `la` CLI calls the API with, on every
    # deployment.
    ("CliTokenSweeper", "src.server.services.cli_token_sweep"),
    # Takes tunnels no computer uses off their machines; a claim on each
    # tunnel's row in Postgres dedups it across workers.
    ("TunnelSweeper", "src.server.services.ssh_tunnel_sweep"),
    # Deletes sandboxes a create gave up on once their provider lets it; a
    # claim on each row in Postgres dedups it across workers.
    ("AbandonedSandboxSweeper", "src.server.services.abandoned_sandbox_sweep"),
    # Ends uploads their browser abandoned and takes over pulls whose worker
    # died; a claim on each upload's row in Postgres dedups it across workers.
    ("UploadSweeper", "src.server.services.workspace_upload_pull"),
    # Ends chat attachments their composer abandoned and drops the bytes of
    # ones past use; a claim on each row in Postgres dedups it across workers.
    ("AttachmentSweeper", "src.server.services.chat_attachments"),
    # Follows handed-off background commands to their end and keeps their
    # computers up while covered; claims on each command's row in Postgres
    # dedup it across workers.
    ("CommandWatcher", "src.server.services.commands.watcher"),
    # Has a model describe MCP servers; a claim on each job's row under its
    # scope's advisory lock dedups it across workers.
    ("McpDescriptionWorker", "src.server.services.mcp_descriptions.worker"),
    # Indexes for conversation search the turns their settle missed, and
    # backfills older ones; an advisory lock keeps it to one worker a pass.
    ("ThreadSearchSweeper", "src.server.services.search.sweep"),
    # Copies what Home's stand-in wrote into Home once Home's computer is
    # back; a per-user advisory lock and a guarded watermark dedup it.
    ("HomeHandbackSweeper", "src.server.services.home_handback"),
)


def _background_singleton(name: str, module: str):
    """Resolve one singleton, importing its module on first use.

    Imports stay lazy for the same reason the hand-written blocks did it: these
    modules pull in Redis and service layers that must not load at import time.
    """
    return getattr(importlib.import_module(module), name).get_instance()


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
    if checkpointer is not None:
        try:
            from src.server.utils.checkpointer import close_checkpointer_pool

            logger.info("Closing PTC Agent checkpointer pool...")
            await close_checkpointer_pool(checkpointer)
            logger.info("PTC Agent checkpointer pool closed")
        except Exception as e:
            logger.warning(f"Error closing PTC Agent checkpointer pool: {e}")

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

    Under several workers a refusal at launch also stops the supervisor
    (server.py), which would otherwise start a new worker in its place for ever.
    """
    started = False
    try:
        async with _lifespan(app):
            if refusals := os.environ.get("LANGALPHA_STARTUP_REFUSALS"):
                Path(f"{refusals}.ready").touch()
            started = True
            yield
    except BaseException as exc:
        if not started:
            await _close_db_pools()
            if isinstance(exc, Exception):
                _stop_supervisor(exc)
        raise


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


@asynccontextmanager
async def _lifespan(app: FastAPI):
    """Initialize resources when server starts, cleanup when stops."""
    global \
        agent_config, \
        bundle_owners, \
        workspace_manager, \
        checkpointer, \
        store, \
        llm_service

    # Configure logging based on environment settings (first thing on startup)
    configure_logging()
    logger.info(f"Event loop: {type(asyncio.get_running_loop()).__module__}")
    # Before anything starts a child: MCP servers below, CLIs and commands later.
    from src.server.utils.child_fds import keep_descriptors_from_children

    keep_descriptors_from_children()

    # Phase 2 of the OTel bootstrap (see module-top init_otel comment). Runs
    # per-worker so BatchSpanProcessor / PeriodicExportingMetricReader daemon
    # threads are owned by the worker process, not a dead pre-fork parent.
    init_otel_runtime()

    from src.observability.sentry import init_sentry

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

    # Security warnings (one-time, startup only)
    from src.config.env import HOST_MODE

    if HOST_MODE == "oss":
        logger.warning(
            "HOST_MODE=oss: authentication is disabled. "
            "All endpoints are accessible without a token. "
            "Set HOST_MODE=platform for production use."
        )
    if os.getenv("BYOK_ENCRYPTION_KEY") == "langalpha-local-dev-encryption-key":
        logger.warning(
            "BYOK_ENCRYPTION_KEY is set to the default value from the repository. "
            "User API keys are encrypted with a publicly known key. "
            "Set a unique BYOK_ENCRYPTION_KEY (openssl rand -hex 32)."
        )

    # A routing ruleset under a renamed provider fails the boot here, before
    # the pools open, rather than at the first uncached market-data read.
    from src.data_client.registry import read_routing_ruleset

    read_routing_ruleset()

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

    # Pre-build market calendars so session lookups never build on a request path
    try:
        from market_protocol.calendars import prebuild_calendars

        built = await asyncio.to_thread(prebuild_calendars)
        logger.info(f"Market calendars pre-built: {built}")
    except Exception as e:
        logger.warning(f"Market calendar pre-build failed: {e}")

    # Start LocalRunExecutor cleanup task
    try:
        manager = LocalRunExecutor.get_instance()
        await manager.start_cleanup_task()
    except Exception as e:
        logger.warning(f"Failed to start LocalRunExecutor cleanup task: {e}")

    # Warm and validate repository-shipped workflows so bad seeds are logged
    # during startup rather than on the first request.
    try:
        from ptc_agent.agent.middleware.background_subagent.workflow.prebuilt import (
            get_prebuilt_workflows,
        )

        prebuilts = get_prebuilt_workflows()
        logger.info(f"Loaded {len(prebuilts.names())} pre-built workflow(s)")
    except Exception as e:
        logger.warning(f"Pre-built workflow warmup failed: {e}")

    # Keys and the sandbox choice saved in the setup step read like any other
    # environment value, so they have to be there before config is loaded.
    from src.server.services import setup_settings

    config_reading = await setup_settings.boot()

    # Initialize PTC Agent configuration and session service
    try:
        from ptc_agent.config import load_from_files, ConfigContext

        logger.info("Loading PTC Agent configuration...")
        agent_config = await load_from_files(
            context=ConfigContext.SDK,
            autodetect=config_reading.autodetect,
            in_reach=config_reading.in_reach,
        )

        from src.config.env import PUBLIC_APP_URL, SERVER_BASE_URL

        check_preview_proxy_config(
            proxy_required_by=preview_proxy_requirements(agent_config.sandbox),
            app_urls=(SERVER_BASE_URL, PUBLIC_APP_URL, *get_allowed_origins()),
        )

        from src.server.services.plugins.bundled import component_owners

        bundle_owners = component_owners()

        from src.server.services.platform_secret_rollout import (
            reconcile_platform_secrets_at_boot,
        )

        await reconcile_platform_secrets_at_boot(agent_config)

        from src.server.services.firecrawl_accounts import warn_if_discovery_keyless

        warn_if_discovery_keyless(agent_config)

        from src.server.services.egress.platform_accounts import (
            disable_unreachable_platform_servers,
        )

        disable_unreachable_platform_servers(agent_config)
        logger.info("PTC Agent configuration loaded successfully")

        # Connect once, freeze, install as the process-global registry so every
        # Session borrows the same tool snapshot instead of spawning its own
        # MCP cohort. Failures here are non-fatal: Sessions fall back to a
        # per-instance registry.
        from ptc_agent.core.mcp_registry import (
            MCPRegistry,
            set_global_registry,
        )

        mcp_registry = None
        try:
            core_config = agent_config.to_core_config()
            mcp_registry = MCPRegistry(core_config)
            await mcp_registry.connect_all(retry_builtin_remote=True)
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

        # Initialize generic one-shot LLM call wrapper. Constructed once so
        # every server-side utility LLM call (memo metadata, thread titles,
        # follow-up suggestions, etc.) shares a single BYOK/OAuth-aware entry
        # point.
        from src.server.services.llm.service import LLMService

        llm_service = LLMService(agent_config=agent_config, logger=logger)
        logger.info("LLMService initialized")

        # Initialize workspace manager. Its idle sweep times each computer by
        # that computer's own provider settings.
        from src.server.services.workspace_manager import WorkspaceManager

        workspace_manager = WorkspaceManager.get_instance(
            config=agent_config,
            cleanup_interval=300,  # 5 minutes
        )
        await workspace_manager.start_cleanup_task()
        logger.info("Workspace Manager initialized")

        # What each sandbox was in before a start, and the provider's own
        # start time, reach the computer events from here.
        from src.server.services.computer_usage.events import (
            install_runtime_start_listener,
        )

        install_runtime_start_listener()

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
                agent_config.to_core_config()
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

        # Initialize PTC Agent checkpointer for state persistence
        from src.server.utils.checkpointer import (
            get_checkpointer,
            open_checkpointer_pool,
            get_store,
            setup_store,
        )

        checkpointer = get_checkpointer(
            memory_type=os.getenv("MEMORY_DB_TYPE", "postgres"),
            db_host=os.getenv("DB_HOST", "localhost"),
            db_port=os.getenv("DB_PORT", "5432"),
            db_name=os.getenv("DB_NAME", "postgres"),
            db_user=os.getenv("DB_USER", "postgres"),
            db_password=os.getenv("DB_PASSWORD", "postgres"),
        )
        await open_checkpointer_pool(checkpointer)
        # Validate checkpointer pool is ready with a health check
        if checkpointer and hasattr(checkpointer, "conn"):
            pool = checkpointer.conn
            async with pool.connection() as conn:
                await conn.execute("SELECT 1")
        logger.info("PTC Agent checkpointer initialized")

        # Initialize LangGraph Store (shares pool with checkpointer)
        try:
            store = get_store(checkpointer)
            if store:
                await setup_store(store)
                logger.info("LangGraph Store initialized")
        except Exception as e:
            logger.warning(f"LangGraph Store setup failed: {e}")
            logger.warning("Offloaded ID dedup will use in-memory fallback")
            store = None

        # Phase 2 (I2): the pinned-session writer pool. Only meaningful with
        # a Postgres checkpointer in the SAME database as the app tables —
        # advisory locks are database-local, so a split deployment gets no
        # fence (and must stay single-worker).
        try:
            from src.server.database.pool import get_db_connection_string
            from src.server.services import writer_guard

            if checkpointer is not None and hasattr(checkpointer, "conn"):
                app_dsn = get_db_connection_string()
                cp_pool = checkpointer.conn
                cp_dsn = getattr(cp_pool, "conninfo", None) or getattr(
                    cp_pool, "_conninfo", ""
                )
                if writer_guard.same_database(app_dsn, cp_dsn):
                    await writer_guard.open_writer_pool(app_dsn)
                else:
                    logger.warning(
                        "WriterGuard disabled: checkpointer database differs "
                        "from the app database; runs are unfenced and "
                        "--workers>1 is unsupported"
                    )
            else:
                logger.warning(
                    "WriterGuard disabled: non-Postgres checkpointer; runs "
                    "are unfenced and --workers>1 is unsupported"
                )
        except Exception as e:
            logger.warning(f"WriterGuard pool setup failed: {e}; running unfenced")

    except FileNotFoundError as e:
        logger.warning(f"PTC Agent config not found: {e}")
        logger.warning("PTC Agent endpoints will not be available")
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
    except Exception as e:
        logger.warning(f"Failed to initialize PTC Agent: {e}")
        logger.warning("PTC Agent endpoints may not work correctly")

    # A gate of the same kind, outside the catch-all: with the CLI inside
    # cloud computers' sandboxes, a kind with no Medium tier would refuse every
    # one of its computers as too small.
    if agent_config is not None:
        from src.server.services.claude_code.hosted import check_sandbox_tiers
        from src.server.services.egress.reachability import check_sandbox_urls

        check_sandbox_tiers(agent_config.sandbox)
        # Whether the provider's sandboxes can dial the addresses minted for them.
        check_sandbox_urls(agent_config.sandbox)

    setup_settings.start()

    # Multi-worker hard gate (top level — must not be swallowed by the PTC
    # init catch-all): without the fence, two workers could both write one
    # thread's checkpoints. Refuse to boot rather than corrupt.
    _workers = int(os.getenv("LANGALPHA_WORKERS", "1") or 1)
    if _workers > 1:
        from src.server.services import writer_guard as _wg

        if not _wg.guard_enabled():
            raise RuntimeError(
                f"--workers={_workers} requires the WriterGuard fence: "
                f"use a Postgres checkpointer in the same database as "
                f"the app tables, or run a single worker."
            )

    # Start the hook-outbox drainer BEFORE the stale-run sweep so the jobs
    # the sweep enqueues (and any left over from the previous process — the
    # lease-expiry reclaim doubles as startup recovery) start executing
    # immediately. Executor registration must precede start(): the outbox
    # never imports handlers, and an unregistered type's jobs nack toward
    # dead.
    # Imports + registration OUTSIDE the guard: a failure there is a code bug
    # that must crash the worker loudly — swallowed, it leaves the drainer
    # permanently off behind one WARN line (report-backs undelivered, burst
    # slots leaking).
    from src.server.services.report_back import command as command_report
    from src.server.services.report_back import restart as restart_resume
    from src.server.services import automation_executor
    from src.server.services.report_back import steer_executor, subagent
    from src.server.services.report_back.handoff import core as handoff_core
    from src.server.services import automation_settlement, idle_compaction, notices, thread_lifecycle_feed
    from src.server.services.features import register_feature_off_hook
    from src.server.services.hook_outbox import HookOutboxDrainer
    from src.server.services.market_targets import delivery as market_target_delivery
    from src.server.services.push import notify as push_notify
    from src.server.services.wakeups import cancel as wakeups_cancel
    from src.server.services.wakeups import delivery as wakeup_delivery

    handoff_core.register_outbox_executors()
    subagent.register_outbox_executors()
    command_report.register_outbox_executors()
    restart_resume.register_outbox_executors()
    automation_executor.register_outbox_executors()
    steer_executor.register_outbox_executors()
    thread_lifecycle_feed.register_outbox_executors()
    automation_settlement.register_outbox_executors()
    market_target_delivery.register_outbox_executors()
    notices.register_outbox_executors()
    # Registered with push off too: its rows then ack as no-ops.
    push_notify.register_outbox_executors()
    idle_compaction.register_outbox_executors()
    wakeup_delivery.register_wakeup_executors()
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
    # (assume_dead covers the unfenced single-worker case — this process
    # restarting proves any open run's executor is dead), one-time thread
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

    restart_drain.start(asyncio.get_running_loop())

    # Turn-cancel nudge listener (v4 Phase 2.4e): a /cancel landing on
    # another worker signals this one's executor via pub/sub.
    try:
        from src.server.services.runs.cancel import TurnCancelListener

        TurnCancelListener.get_instance().start()
        logger.info("TurnCancelListener started")
    except Exception as e:
        logger.warning(f"Failed to start TurnCancelListener: {e}")

    for name, module in _REDIS_BACKGROUND_SINGLETONS:
        try:
            _background_singleton(name, module).start()
            logger.info(f"{name} started")
        except Exception as e:
            logger.warning(f"Failed to start {name}: {e}")

    # Start MarketDataFeed (shared upstream WS to LangAlpha Data)
    try:
        from src.server.services.market_data_feed import (
            DEFAULT_WS_FEEDS,
            MarketDataFeed,
        )

        for market, interval, tier in DEFAULT_WS_FEEDS:
            ws = MarketDataFeed.get_instance(market, interval, tier)
            await ws.start()
        logger.info("MarketDataFeed instances started")
    except Exception as e:
        logger.warning(f"Failed to start MarketDataFeed: {e}")

    # Start AutomationScheduler (polling loop for time-based triggers)
    try:
        from src.server.services.automation_scheduler import AutomationScheduler

        automation_scheduler = AutomationScheduler.get_instance()
        await automation_scheduler.start()
        logger.info("AutomationScheduler started")
    except Exception as e:
        logger.warning(f"Failed to start AutomationScheduler: {e}")
        logger.warning("Scheduled automations will not run")

    # Start PriceMonitorService (real-time price condition triggers)
    try:
        from src.server.services.price_monitor import PriceMonitorService

        price_monitor = PriceMonitorService.get_instance()
        await price_monitor.start()
        logger.info("PriceMonitorService started")
    except Exception as e:
        logger.warning(f"Failed to start PriceMonitorService: {e}")
        logger.warning("Price-triggered automations will not run")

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

    # Start MarketInsightService (schedule-based market news gathering)
    try:
        from src.server.services.insight_service import InsightService

        insight_service_inst = InsightService.get_instance()
        await insight_service_inst.start()
    except Exception as e:
        logger.warning(f"Failed to start MarketInsightService: {e}")

    # Start NewsRefreshService (delta-poll global news feeds keep-warm)
    try:
        from src.server.services.news_refresh_service import NewsRefreshService

        news_refresh = NewsRefreshService.get_instance()
        await news_refresh.start()
    except Exception as e:
        logger.warning(f"Failed to start NewsRefreshService: {e}")

    # Start OrderReconciler (asks each brokerage what became of an open order)
    try:
        from src.server.services.orders import OrderReconciler

        OrderReconciler.get_instance().start()
    except Exception as e:
        logger.warning(f"Failed to start OrderReconciler: {e}")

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

    # The shipped brokers' logos, fetched here rather than in front of the first
    # person to open a page that draws one. In the background: a vendor's site
    # can take seconds, and nothing at startup waits on a logo.
    mark_warmup: asyncio.Task[None] | None = None
    if is_brokerage_marks_warm_on_startup_enabled():
        from src.server.services.brand_icons import warm_marks
        from src.server.services.brokerages import BROKERAGES

        mark_warmup = asyncio.create_task(
            warm_marks(b.mark_sources for b in BROKERAGES),
            name="warm-brokerage-marks",
        )

    # A built-in remote server still down after boot's retry budget is retried
    # in the background, so this worker heals when it answers instead of
    # serving without its tools until a restart. Last, so nothing above can
    # fail startup with the task running.
    from ptc_agent.core.mcp_registry import get_global_registry, reconnect_builtin_remote

    mcp_reconnect: asyncio.Task[None] | None = None
    booted_registry = get_global_registry()
    if booted_registry is not None and booted_registry.failed_builtin_remote:
        mcp_reconnect = asyncio.create_task(
            reconnect_builtin_remote(), name="mcp-builtin-reconnect"
        )
        logger.info(
            "Reconnecting built-in MCP servers in the background: %s",
            ", ".join(sorted(booted_registry.failed_builtin_remote)),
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
    # Awaited, so a warm-up stopped midway releases its lock while Redis is
    # still open; a lock left to expire skips the warm-up of a quick restart.
    # The refreshes go after it, since the warm-up can start them.
    if mark_warmup is not None:
        mark_warmup.cancel()
        await asyncio.gather(mark_warmup, return_exceptions=True)
    # Before the registry is cleared below, which would end it anyway, so an
    # attempt in flight closes its connection while the loop still runs.
    if mcp_reconnect is not None:
        mcp_reconnect.cancel()
        await asyncio.gather(mcp_reconnect, return_exceptions=True)
    settle.cancel()
    await asyncio.gather(settle, return_exceptions=True)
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

    # 0.0b. Stop the Redis-backed background singletons, in reverse start
    # order so nothing is still publishing into a listener that has gone.
    for name, module in reversed(_REDIS_BACKGROUND_SINGLETONS):
        try:
            await _background_singleton(name, module).stop()
        except Exception as e:
            logger.warning(f"Error stopping {name}: {e}")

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
        from src.server.services import setup_settings

        await setup_settings.stop()
    except Exception as e:
        logger.warning(f"Error stopping the setup settings follower: {e}")

    # 0.2. Shutdown NewsRefreshService
    try:
        from src.server.services.news_refresh_service import NewsRefreshService

        await NewsRefreshService.get_instance().stop()
    except Exception as e:
        logger.warning(f"Error shutting down NewsRefreshService: {e}")

    # 0.2b. Shutdown OrderReconciler
    try:
        from src.server.services.orders import OrderReconciler

        await OrderReconciler.get_instance().stop()
    except Exception as e:
        logger.warning(f"Error shutting down OrderReconciler: {e}")

    # 0.3. Shutdown MarketInsightService
    try:
        from src.server.services.insight_service import InsightService

        insight_svc = InsightService.get_instance()
        await insight_svc.shutdown()
    except Exception as e:
        logger.warning(f"Error shutting down MarketInsightService: {e}")

    # 0.5. Shutdown PriceMonitorService (before scheduler so executions can drain)
    try:
        from src.server.services.price_monitor import PriceMonitorService

        price_mon = PriceMonitorService.get_instance()
        await price_mon.stop()
    except Exception as e:
        logger.warning(f"Error shutting down PriceMonitorService: {e}")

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

    # 1.5. Shutdown MarketDataFeed
    try:
        from src.server.services.market_data_feed import MarketDataFeed

        for ws in MarketDataFeed.all_instances():
            await ws.stop()
    except Exception as e:
        logger.warning(f"Error shutting down MarketDataFeed: {e}")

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

    # 4. Forget this worker's PTC handles. A sibling worker may still be using
    # the same computer, so process shutdown must not stop the shared sandbox.
    try:
        from ptc_agent.core.session import SessionManager

        logger.info("Detaching PTC sessions...")
        SessionManager.detach_all()
        logger.info("PTC sessions detached")
    except Exception as e:
        logger.warning(f"Error stopping PTC sessions: {e}")

    # 4.5. Drop the global MCP registry reference (frozen snapshot — no
    # subprocesses to terminate). Hygiene only.
    try:
        from ptc_agent.core.mcp_registry import clear_global_registry

        clear_global_registry()
    except Exception as e:
        logger.debug(f"Error clearing global MCP registry: {e}")

    # 6. Gracefully shutdown background workflows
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
        from src.server.services.workspace_status_pubsub import (
            close_status_pubsub_pool,
        )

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

    try:
        from src.data_client.ginlix_data.logos import close_logo_client

        await close_logo_client()
    except Exception as e:
        logger.warning(f"Error closing logo HTTP client: {e}")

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


# ============================================================================
# FastAPI App Initialization and Middleware Setup
# ============================================================================
app = FastAPI(
    version="0.1.0",
    lifespan=lifespan,
)

# Per-app FastAPI instrumentation. The global ``FastAPIInstrumentor().instrument()``
# called in ``init_otel()`` only patches the class — instances constructed inside a
# uvicorn ``--reload`` worker can race against that patching depending on import
# order. Explicit per-app instrumentation here closes the gap with a known-good app.
if _otel_enabled:
    try:
        from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

        FastAPIInstrumentor.instrument_app(app, server_request_hook=drop_span_query)
    except Exception as _otel_exc:  # noqa: BLE001
        logger.warning("FastAPIInstrumentor.instrument_app failed: %s", _otel_exc)


class RequestIDMiddleware:
    """Add request ID for tracing without using BaseHTTPMiddleware"""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        # Let OPTIONS requests pass through immediately for CORS preflight
        if scope.get("method") == "OPTIONS":
            await self.app(scope, receive, send)
            return

        trace_id = str(uuid4())
        scope["state"] = {"trace_id": trace_id}
        activity.bind_request(scope)

        async def send_wrapper(message):
            if message["type"] == "http.response.start":
                headers = list(message.get("headers", []))
                headers.append((b"x-trace-id", trace_id.encode()))
                message["headers"] = headers
            await send(message)

        await self.app(scope, receive, send_wrapper)


class MalformedIdDiagnosticMiddleware:
    """TEMP (malformed-id-diag): log non-UUID workspace/thread ids with their Referer.

    Pairs with the ``db_get_workspace`` UUID guard. When a file/dir name from the
    SPA file tree reaches a workspace_id/thread_id slot the request now 404s
    cleanly; this records the bad value, route, and Referer/User-Agent so the
    next real prod occurrence names the SPA page that built it. Remove (with
    ``find_malformed_route_ids``) once the frontend writer is identified.
    """

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and scope.get("method") != "OPTIONS":
            try:
                findings = find_malformed_route_ids(
                    scope.get("path", ""), scope.get("query_string", b"")
                )
                if findings:
                    headers = {
                        k.decode("latin-1").lower(): v.decode("latin-1")
                        for k, v in scope.get("headers", [])
                    }
                    # %r on every user-controlled field so repr() escapes any
                    # embedded CR/LF (the ASGI path is percent-decoded, so a
                    # %0a in the URL would otherwise forge a log line); length
                    # caps bound the log volume an attacker can spam.
                    path = scope.get("path", "")[:512]
                    referer = headers.get("referer", "")[:256]
                    user_id = headers.get("x-user-id", "")[:128]
                    ua = headers.get("user-agent", "")[:256]
                    for slot, value in findings:
                        logger.warning(
                            "[malformed-id-diag] %s=%r path=%r "
                            "referer=%r user_id=%r ua=%r",
                            slot,
                            value[:256],
                            path,
                            referer,
                            user_id,
                            ua,
                        )
            except Exception:  # noqa: BLE001 — diagnostics must never break a request
                pass
        await self.app(scope, receive, send)


def _gzip_exempt(path: str) -> bool:
    """Whether GZip leaves the response at ``path`` as it is.

    The workspace file download is the file's own bytes, often already
    compressed, and can be gigabytes streamed from a sandbox: compressing it
    spends a worker's CPU for little, and drops the Content-Length the
    client's progress bar needs.

    The file mount's endpoint names a file's version in an ETag, which the
    next save is checked against. A CDN in front of the server (Cloudflare
    for one) asks for gzip whatever its client asked, and decompressing for
    the daemon, which asks for no encoding, weakens or drops that tag.

    A ticker logo is an already compressed image whose ETag a browser sends
    back to revalidate it, for the same reason.

    The Drive's file content answers ranges, whose Content-Range counts the
    stored bytes: compressed, the bytes sent no longer match it.
    """
    return (
        path.endswith("/files/download")
        or (path.startswith("/api/v1/drive/") and path.endswith("/content"))
        or path.startswith(f"{LIVEFS_PREFIX}/")
        or path.startswith(f"{LOGOS_PREFIX}/")
    )


class _SelectiveGZip(GZipMiddleware):
    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and _gzip_exempt(scope["path"]):
            await self.app(scope, receive, send)
            return
        await super().__call__(scope, receive, send)


# Register GZip compression middleware (compresses JSON responses >= 1KB)
app.add_middleware(_SelectiveGZip, minimum_size=1000)

# TEMP (malformed-id-diag): log malformed workspace/thread ids + Referer so the next
# real prod occurrence names the SPA route that built the bad request.
# To remove (once the frontend writer is identified): delete this call, the
# MalformedIdDiagnosticMiddleware class above, the setup.py import of
# find_malformed_route_ids, then find_malformed_route_ids + its module
# constants in src/server/utils/api.py and the test file
# tests/unit/server/utils/test_malformed_route_ids.py. Every site is tagged
# `malformed-id-diag` — `grep -rn malformed-id-diag src tests` lists them all.
app.add_middleware(MalformedIdDiagnosticMiddleware)

# Records every request a computer's `la` makes, with the thread whose command
# made it (src/server/services/cli_calls.py).
app.add_middleware(CliCallRecorder)

# One shared membership read per request (services/membership.py).
app.add_middleware(MembershipReadScope)
# Which of our apps sent each request, for computer start telemetry
# (src/server/utils/request_client.py).
app.add_middleware(RequestClientMiddleware)

# Register request ID middleware (will be executed after CORS)
# Note: In FastAPI, middleware is executed in reverse order (last added = first executed)
# So we add RequestIDMiddleware first, then CORS, so CORS executes first
app.add_middleware(RequestIDMiddleware)

# Add CORS middleware LAST (will be executed FIRST)
# This ensures CORS headers are properly set for all requests including OPTIONS preflight
# Allowed origins loaded from config.yaml
allowed_origins = get_allowed_origins()

logger.info(f"Allowed origins: {allowed_origins}")

# Routes whose URL is the whole credential (a grant or share code in the path).
# Their documents run on an opaque origin, so their own reads arrive as
# Origin: null; any origin may read them, and never with credentials, which
# the app's CORS below would add by echoing that origin back.
_URL_CREDENTIAL_ROUTES = re.compile(
    r"/api/v1/(?:wsfiles/g/|artifacts/g/|public/shared/[^/]+/files/serve/)"
)


class _CORSMiddleware(CORSMiddleware):
    def __init__(self, app, **options):
        super().__init__(app, **options)
        self._url_credential = CORSMiddleware(
            app, allow_origins=["*"], allow_methods=["GET", "HEAD"]
        )

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and _URL_CREDENTIAL_ROUTES.match(scope["path"]):
            await self._url_credential(scope, receive, send)
            return
        await super().__call__(scope, receive, send)


app.add_middleware(
    _CORSMiddleware,
    allow_origins=allowed_origins,  # Restrict to specific origins
    allow_credentials=True,
    allow_methods=[
        "GET",
        "POST",
        "PUT",
        "PATCH",
        "DELETE",
        "OPTIONS",
    ],  # Use the configured list of methods
    allow_headers=["*"],  # Now allow all headers, but can be restricted further
    # A ranged file download is read by script, which sees only these past the
    # safelisted few when the app is served from another origin; the file panel
    # words an unreachable computer's 503 from the last, and the Drive waits
    # as long as ``Retry-After`` says for a text still being read out.
    expose_headers=[
        "Content-Range",
        "Accept-Ranges",
        "ETag",
        "Retry-After",
        COMPUTER_UNREACHABLE_HEADER,
    ],
)


def _install_loopback_guard() -> None:
    """Ahead of CORS, whose configured list may allow every origin."""
    from ptc_agent.core.sandbox.providers.local import local_computer_allowed

    if not local_computer_allowed():
        return
    from src.config.env import PUBLIC_APP_URL, SERVER_BASE_URL
    from src.server.app.loopback_guard import LoopbackOriginGuard

    app.add_middleware(
        LoopbackOriginGuard,
        app_origins=(SERVER_BASE_URL, PUBLIC_APP_URL),
        opaque_origin_routes=_URL_CREDENTIAL_ROUTES,
    )


_install_loopback_guard()

# Previews of private sandboxes, picked out by Host before any middleware
# above sees the request. Installed last, around the stack the tracing wraps.
install_preview_proxy(app)


# ============================================================================
# Exception Handlers
# ============================================================================


async def _sandbox_failure_handler(request: Request, exc: Exception) -> JSONResponse:
    """Answer a sandbox failure once, for every route, as the computer routes do.

    ``sandbox_failure_http`` decides, so one failure gets one status whichever
    route met it: 422 with the owner's own sentence when their SSH machine
    answered and refused, which a retry cannot fix, and 503 otherwise. The 503
    detail is a wire contract, not a message: the file panel categorizes the
    error by matching it, and it never quotes the raw exception, which carries
    provider URLs and SDK response bodies that must not leave the server.
    """
    # The exception is the live carrier: it quotes provider response bodies, so
    # it can hold a newline and a forged entry. Starlette's path is already
    # CR/LF-free (urlsplit drops them); it is escaped to keep the rule uniform.
    logger.warning(
        f"Sandbox unreachable for {single_line(request.url.path)}: {single_line(str(exc))}"
    )
    answer = sandbox_failure_http(exc)
    return JSONResponse(
        status_code=answer.status_code,
        content={"detail": answer.detail},
        headers=answer.headers,
    )


# The most of one refused text a 422 quotes back.
_QUOTED_BACK_CHARS = 2000


def _quoted_back(value: Any) -> Any:
    """What a 422 says of a refused request, each long text in it cut short."""
    if isinstance(value, bytes):
        # Read as text here: the encoder decodes bytes strictly, so a cut that
        # splits a character, or a body that is no UTF-8, would end as a 500.
        return value[:_QUOTED_BACK_CHARS].decode(errors="replace")
    if isinstance(value, str) and len(value) > _QUOTED_BACK_CHARS:
        return value[:_QUOTED_BACK_CHARS]
    if isinstance(value, dict):
        return {k: _quoted_back(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_quoted_back(v) for v in value]
    return value


async def _request_validation_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    """FastAPI's own 422, with any non-finite number it quotes back as null
    and any long text it quotes back cut short.

    A body is read by Python's JSON, which takes a raw ``NaN`` or
    ``Infinity``, and an error that quotes the value it refused cannot be
    written as JSON with one in it: the 422 would end as a 500. A body may
    also carry megabytes in one field (a picture as base64), and an error
    quotes the field it refused, or the whole body: sent back whole, a
    refused request would cost its size again to answer."""
    # Cut before it is encoded: a body that is no JSON is quoted as its bytes.
    detail = jsonable_encoder(_quoted_back(exc.errors()))
    return JSONResponse(status_code=422, content={"detail": drop_non_finite(detail)})


async def _policy_denied_handler(request: Request, exc: PolicyDenied):
    """Answer a refusal by policy exactly as any ``HTTPException`` is answered,
    recording it first in the organization's activity log: every route's
    refusal passes here, so no route records its own."""
    caller = caller_of(request.scope)
    activity.record_refusal(exc, caller.user_id if caller is not None else None)
    return await http_exception_handler(request, exc)


app.add_exception_handler(PolicyDenied, _policy_denied_handler)
app.add_exception_handler(RequestValidationError, _request_validation_handler)
app.add_exception_handler(SandboxGoneError, _sandbox_failure_handler)
app.add_exception_handler(SandboxTransientError, _sandbox_failure_handler)
# A refusal a caller let through unwrapped, which would otherwise answer 500.
app.add_exception_handler(SSHConnectError, _sandbox_failure_handler)


async def _needs_computer_handler(request: Request, exc: NeedsComputer) -> JSONResponse:
    """The one answer to a user with no computer Home can live on: every
    route lets the refusal through to here, and the client offers a way out."""
    return JSONResponse(status_code=409, content={"detail": exc.detail})


app.add_exception_handler(NeedsComputer, _needs_computer_handler)


# ============================================================================
# Router Registration
# ============================================================================
# Import routers
from src.server.app.threads import router as threads_router
from src.server.app.sessions import router as sessions_router
from src.server.app.utilities import health_router
from src.server.app.computers import router as computers_router
from src.server.app.computers_ssh import router as computers_ssh_router
from src.server.app.computers_browser import router as computers_browser_router
from src.server.app.workspaces import router as workspaces_router
from src.server.app.home import router as home_router
from src.server.app.workspace_files import router as workspace_files_router
from src.server.app.workspace_files import wsfiles_router
from src.server.app.attachments import router as attachments_router
from src.server.app.workspace_sandbox import router as workspace_sandbox_router
from src.server.app.workspace_browser import router as workspace_browser_router
from src.server.app.chart_annotations import router as chart_annotations_router
from src.server.app.artifact_frames import frame_router as artifact_frame_router
from src.server.app.artifacts import router as artifacts_router
from src.server.app.artifacts import workspace_router as artifact_records_router
from src.server.app.workspace_sandbox import preview_redirect_router
from src.server.app.market_data import router as market_data_router
from src.server.app.bars import router as bars_router
from src.server.app.user_events import router as user_events_router
from src.server.app.cli_approvals import router as cli_approvals_router
from src.server.app.vendor_terms import router as vendor_terms_router
from src.server.app.users import router as users_router
from src.server.app.reports import router as reports_router
from src.server.app.trading_permission import router as trading_permission_router
from src.server.app.push_devices import router as push_devices_router
from src.server.app.features import router as features_router
from src.server.app.claude_code import router as claude_code_router
from src.server.app.claude_code_computers import router as claude_code_computers_router
from src.server.app.watchlist import router as watchlist_router
from src.server.app.portfolio import router as portfolio_router
from src.server.app.news import router as news_router
from src.server.app.calendar import router as calendar_router
from src.server.app.sec_proxy import router as sec_proxy_router
from src.server.app.api_keys import router as api_keys_router
from src.server.app.automations import router as automations_router
from src.server.app.insights import router as insights_router
from src.server.app.oauth import OAuthRefusal, router as oauth_router
from src.server.app.orders import router as orders_router
from src.server.app.activity import router as activity_router
from src.server.app.org_library import router as org_library_router
from src.server.app.drive import router as drive_router
from src.server.app.drive_memo import router as drive_memo_router
from src.server.app.shared_workspaces import router as shared_workspaces_router
from src.server.app.public import router as public_router
from src.server.app.share_links import (
    owner_router as share_link_owner_router,
    router as share_links_router,
)
from src.server.app.skills import router as skills_router
from src.server.app.subagents import router as subagents_router
from src.server.app.skills import workspace_router as workspace_skills_router
from src.server.app.memo import router as memo_router
from src.server.app.memory import router as memory_router
from src.server.app.workflows import include_workflow_router
from src.server.app.egress_relay import router as egress_relay_router
from src.server.app.livefs import router as livefs_router
from src.server.app.drive_mount import router as drive_mount_router
from src.server.app.mcp_catalog import router as mcp_catalog_router
from src.server.app.mcp_brokerages import router as mcp_brokerages_router
from src.server.app.mcp_builtin import router as mcp_builtin_router
from src.server.app.mcp_org_connectors import router as mcp_org_connectors_router
from src.server.app.mcp_icons import router as mcp_icons_router
from src.server.app.mcp_oauth import router as mcp_oauth_router
from src.server.app.plugins import router as plugins_router
from src.server.app.marketplace import router as marketplace_router
from src.server.app.user_vault import router as user_vault_router
from src.server.app.mcp_servers import router as mcp_servers_router
from src.server.app.search import router as search_router
from src.server.app.web_dist import serve_web_dist

# The LangAlpha Data WS proxy, only when LANGALPHA_DATA_URL is set
from src.config.settings import LANGALPHA_DATA_ENABLED

if LANGALPHA_DATA_ENABLED:
    from src.server.app.market_data_ws import router as market_data_ws_router

    logger.info("LangAlpha Data WS proxy enabled")
else:
    # Register a minimal status endpoint so the frontend preflight check
    # gets a clean 200 instead of a noisy 404.
    from fastapi import APIRouter as _APIRouter

    market_data_ws_router = _APIRouter()

    @market_data_ws_router.get("/ws/v1/market-data/status")
    async def market_data_ws_status_disabled():
        return {"enabled": False}

    logger.info("LangAlpha Data WS proxy disabled (LANGALPHA_DATA_URL not set)")

# The setup step exists only where the owner sets the server up in the app.
from src.server.services.setup_settings import self_hosted

if self_hosted():
    from src.server.app.deployment_setup import router as deployment_setup_router

    app.include_router(
        deployment_setup_router
    )  # /api/v1/setup/* - Self-hosted setup step: vendor keys, where agent code runs

# Include all routers
app.include_router(threads_router)  # /api/v1/threads/* - Thread CRUD, messages, control
app.include_router(search_router)  # /api/v1/search - Conversation search (command palette)
app.include_router(sessions_router)  # /api/v1/sessions - Active session stats
app.include_router(home_router)  # /api/v1/workspaces/home* - Home and its stand-in
app.include_router(workspaces_router)  # /api/v1/workspaces/* - Workspace CRUD
app.include_router(
    computers_ssh_router
)  # /api/v1/computers/ssh/* - Adding an SSH machine, ahead of /{computer_id}
app.include_router(
    computers_router
)  # /api/v1/computers/* - Computer lifecycle (the workspace routes alias these)
app.include_router(
    computers_browser_router
)  # /api/v1/computers/{id}/browser* - Browser choices, and bringing in an everyday browser's sign-ins
app.include_router(
    workspace_files_router
)  # /api/v1/workspaces/{id}/files/* - Live file access
app.include_router(
    attachments_router
)  # /api/v1/attachments/* - Chat composer attachments, uploaded before the message
app.include_router(
    workspace_sandbox_router
)  # /api/v1/workspaces/{id}/sandbox/* - Sandbox stats & packages
app.include_router(
    workspace_browser_router
)  # /api/v1/workspaces/{id}/sandbox/browser-* - The computer's browser
app.include_router(
    chart_annotations_router
)  # /api/v1/workspaces/{id}/chart-annotations - Agent-drawn chart annotations
app.include_router(
    artifact_records_router
)  # /api/v1/workspaces/{id}/artifacts - A workspace file's artifact record (owner)
app.include_router(
    artifacts_router
)  # /api/v1/artifacts/{id}/* - Versions, publishing and comments (owner)
app.include_router(market_data_router)  # /api/v1/market-data/* - Market data proxy
app.include_router(logos_router)  # /api/v1/market-data/logos/{symbol} - Public logo relay
app.include_router(
    bars_router
)  # /api/v1/market-data/bars/* - Protocol-native progressive bars
app.include_router(users_router)  # /api/v1/users/* - User management
app.include_router(cli_approvals_router)  # /api/v1/cli/approvals - What la asks the user
app.include_router(vendor_terms_router)  # /api/v1/vendor-terms - Terms the user accepts
app.include_router(reports_router)  # /api/v1/reports - Reports forwarded to the platform
app.include_router(
    trading_permission_router
)  # /api/v1/users/me/trading-permission - Order approval level
app.include_router(
    user_events_router
)  # /api/v1/users/me/thread-events - Thread lifecycle SSE feed
app.include_router(
    push_devices_router
)  # /api/v1/users/me/push-devices - Phones for push notifications
app.include_router(features_router)  # /api/v1/features/* - Feature flags (per-user resolved)
app.include_router(claude_code_router)  # /api/v1/claude-code/* - Claude Code setup token and readiness
app.include_router(claude_code_computers_router)  # /api/v1/claude-code/computers/* - Claude Code on own computers
app.include_router(
    watchlist_router
)  # /api/v1/users/me/watchlist/* - Watchlist management
app.include_router(
    portfolio_router
)  # /api/v1/users/me/portfolio/* - Portfolio management
app.include_router(news_router)  # /api/v1/news - News feed (general + ticker-filtered)
app.include_router(
    calendar_router
)  # /api/v1/calendar/* - Economic & earnings calendars
app.include_router(sec_proxy_router)  # /api/v1/sec-proxy/* - SEC EDGAR document proxy
app.include_router(
    api_keys_router
)  # /api/v1/users/me/api-keys + /api/v1/models - BYOK & model config
app.include_router(
    automations_router
)  # /api/v1/automations/* - Scheduled automation triggers
app.include_router(insights_router)  # /api/v1/insights/* - AI market insights
app.include_router(oauth_router)  # /api/v1/oauth/* - OAuth provider connections (Codex)


# OAuth refusals carry a structured ``error`` beside the plain ``detail``.
async def _oauth_refusal_handler(request: Request, exc: OAuthRefusal) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status_code,
        content={"detail": exc.detail, "error": exc.error},
        headers=exc.headers,
    )


app.add_exception_handler(OAuthRefusal, _oauth_refusal_handler)

app.include_router(
    orders_router
)  # /api/v1/orders/* - Order attempt ledger (read-only, user-scoped)
app.include_router(
    activity_router
)  # /api/v1/activity - An organization's activity log (service token, no user)
app.include_router(
    org_library_router
)  # /api/v1/org-library - The organization library (flag org_library)
app.include_router(drive_router)  # /api/v1/drive/* - The user's Drive (flag drive)
app.include_router(drive_memo_router)  # /api/v1/drive/* - Its memos, records and undo
app.include_router(
    shared_workspaces_router
)  # /api/v1/shared-workspaces, /api/v1/workspaces/{id}/members (flag shared_workspaces)
app.include_router(
    public_router
)  # /api/v1/public/* - Public shared thread access (no auth)
app.include_router(
    share_links_router
)  # /api/v1/workspaces/{id}/share-links, file-grant - Owner share links
app.include_router(
    share_link_owner_router
)  # /api/v1/share-links/{code} - One of the owner's links, any workspace
app.include_router(skills_router)  # /api/v1/skills - Available agent skills
app.include_router(subagents_router)  # /api/v1/subagents - The user's subagents (Plugins pane)
app.include_router(
    workspace_skills_router
)  # /api/v1/workspaces/{id}/skills - Workspace-scoped skills
app.include_router(
    memory_router
)  # /api/v1/memory/* - Read agent long-term memory (user + workspace tiers)
app.include_router(
    memo_router
)  # /api/v1/memo/* - User-managed document memos (upload, read, write, delete, download)
include_workflow_router(app)  # /api/v1/workflows/* - Reusable JavaScript workflows
app.include_router(
    mcp_catalog_router
)  # /api/v1/mcp/servers - User-level MCP servers (Plugins backing store)
app.include_router(
    mcp_builtin_router
)  # /api/v1/mcp/builtin-servers - This build's own MCP servers, per-user toggle
app.include_router(
    mcp_org_connectors_router
)  # /api/v1/mcp/org-connectors - The organization's connectors, as a member sees them
app.include_router(
    mcp_brokerages_router
)  # /api/v1/mcp/brokerages - Shipped brokerage connectors
app.include_router(
    mcp_icons_router
)  # /api/v1/mcp/server-icons/{handle} - Marks MCP servers declare, proxied
app.include_router(
    mcp_oauth_router
)  # /api/v1/mcp/servers/{name}/oauth + /api/v1/mcp/oauth/callback - MCP OAuth
app.include_router(
    user_vault_router
)  # /api/v1/mcp/vault/secrets - User-level vault (merged into sandbox pushes)
app.include_router(
    plugins_router
)  # /api/v1/plugins/* - Agent Plugins packages (install/manage/export)
app.include_router(
    marketplace_router
)  # /api/v1/marketplace/* - Plugin catalog for the Discover tab
app.include_router(
    egress_relay_router
)  # /v1/egress/{grant_id} - Sandbox egress relay (relay-JWT auth, not user auth)
app.include_router(
    livefs_router
)  # /api/v1/livefs/* - Sandbox file mount (mount-token auth, not user auth)
app.include_router(
    drive_mount_router
)  # /api/v1/livefs/drive/* - Sandbox Drive mount (mount-token auth, flag drive)
app.include_router(
    mcp_servers_router
)  # /api/v1/workspaces/{id}/mcp/servers - Per-workspace MCP server config
app.include_router(health_router)  # /health - Health check
app.include_router(
    preview_redirect_router
)  # /api/v1/preview/{workspace_id}/{port} - Old preview URLs, redirected to /a/<code>
app.include_router(
    wsfiles_router
)  # /api/v1/wsfiles/g/{grant}/{path} - Grant-gated path-style file serving
app.include_router(
    artifact_frame_router
)  # /api/v1/artifacts/g/{grant}/v/{seq}/{path} - A version's files, without a preview base

app.include_router(
    market_data_ws_router
)  # /ws/v1/market-data/* - Real-time WS proxy (or just status endpoint when disabled)

# Last, and only ever reached by a request no route above matched.
serve_web_dist(app)
