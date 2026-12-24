"""
The FastAPI application, built at import.

The app's parts sit beside this module, and it puts them together in the order
the app needs them:
- lifespan.py: what starts before the server serves and stops after
- middleware.py: the middleware and the preview proxy around it
- errors.py: the exception handlers
- routes.py: the routers, the packs' after the server's own parts'
"""

# ============================================================================
# Windows Event Loop Fix (must be before any async imports)
# ============================================================================
# On Windows, Python 3.8+ defaults to ProactorEventLoop, which is incompatible
# with psycopg's async mode. Set WindowsSelectorEventLoopPolicy before any
# async code runs to avoid "ProactorEventLoop" errors when opening connection pools.
import sys
import asyncio

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

# ============================================================================
# Imports and Global Variables
# ============================================================================
import logging
import os
import certifi

# certifi's bundle, unless the deployment names one of its own (a private CA
# appended to the system bundle).
os.environ.setdefault("SSL_CERT_FILE", certifi.where())
os.environ.setdefault("REQUESTS_CA_BUNDLE", certifi.where())

from fastapi import FastAPI

from src.server.agent_runtime import install_agent_runtime
from src.server.services.automations.lifecycle import trigger_types as automation_trigger_types
from src.server.database.runs.alerts import table as outbox_alert_table
from src.server.services.artifacts.anchors import registry as comment_anchor_registry
from src.server.services.connector_families import registry as connector_family_registry
from src.server.services.profile_files import profile_files as profile_file_table
from src.tools.wakeups.kinds import registry as wakeup_registry
from src.tools.wakeups.schedule import kinds as wakeup_kinds
from src.server.app.middleware import exempt_from_gzip, install_middleware
from src.server.app.errors import install_exception_handlers
from src.server.app.lifespan import lifespan, load_server_parts
from src.observability import init_otel
from src.observability.otel import FASTAPI_INSTRUMENT_KWARGS

# Phase 1: install fork-safe class-level instrumentor patches BEFORE FastAPI(...)
# is constructed. FastAPIInstrumentor patches the FastAPI class — must run
# before any instance exists. No providers, no daemon threads here.
#
# Phase 2 (init_otel_runtime) runs in the lifespan startup (lifespan.py), AFTER any
# fork performed by uvicorn --workers N. Daemon threads inside BatchSpanProcessor
# / PeriodicExportingMetricReader do not survive fork(), so they must be
# created per-worker.
#
# No-op when OTEL_EXPORTER_OTLP_ENDPOINT is unset; wrapped in try/except
# internally so a broken instrumentor cannot prevent server startup.
_otel_enabled = init_otel()

logger = logging.getLogger(__name__)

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

        FastAPIInstrumentor.instrument_app(app, **FASTAPI_INSTRUMENT_KWARGS)
    except Exception as _otel_exc:  # noqa: BLE001
        logger.warning("FastAPIInstrumentor.instrument_app failed: %s", _otel_exc)

#: What the server's own domains and each loaded pack add to the server.
_builtin_parts, _pack_parts = load_server_parts()
# And to every agent this process builds, with the server as their host.
install_agent_runtime()
# The kinds the packs add, read now so one that clashes with a base kind
# stops the start rather than the first wakeup or automation, and a pack whose
# wakeup handlers do not match its kinds stops it before the first sweep; the
# connector families likewise, so two packs claiming one stops it before the
# first save, and the comment anchor kinds before the first comment sent; the
# outbox alerts before the first statement on one; the profile files before
# the first read of the folder.
wakeup_kinds()
wakeup_registry()
automation_trigger_types()
connector_family_registry()
comment_anchor_registry()
outbox_alert_table()
profile_file_table()

install_middleware(app)
install_exception_handlers(app)

# ============================================================================
# Router Registration
# ============================================================================
# The routers' modules load here, once the app, its middleware and its
# exception handlers exist.
from src.server.app.routes import include_routers

exempt_from_gzip(include_routers(app, _builtin_parts, _pack_parts))
