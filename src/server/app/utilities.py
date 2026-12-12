"""
Utility endpoints for TTS, podcast, RAG, config, health checks, and WebSocket.

This module handles miscellaneous endpoints:
- Text-to-speech conversion
- Podcast generation
- RAG configuration and resources
- Server configuration
- WebSocket chat
- Health checks
- Custom metrics
"""

import logging
from datetime import datetime

from fastapi import APIRouter
from fastapi.responses import JSONResponse

from src.utils.refusals import refused

logger = logging.getLogger(__name__)
INTERNAL_SERVER_ERROR_DETAIL = "Internal Server Error"

# Create router (health checks are unversioned at /health)
health_router = APIRouter(tags=["Health"])

@health_router.get("/health")
async def health_check():
    """Health check endpoint with checkpointer pool stats.

    A built-in remote MCP server that failed boot discovery makes this a 503,
    not only a body field: readiness probes read the status code, and this
    process serves without that server's tools until its background reconnect
    gets through. One the operator marked ``readiness: optional`` leaves it
    200 with the server named as degraded, and one awaiting its first
    credential leaves it 200 with the server named as awaiting. The body names
    servers and never why: a diagnosis can name an address. Each worker
    discovers and reconnects on its own, so the answer is this worker's.

    ``capabilities`` names what whatever restarts the server may rely on:
    ``restart_resume_v1`` is a process that hands its running work over when
    asked and resumes what another one handed over (``runs/restart_drain``).
    A draining process answers 503 with ``draining`` true, so nothing new is
    routed to it. So does one taking its presence lock again after its
    session ended (``runs/fence_presence``), with ``presence`` ``retaking``:
    until it holds the lock it cannot tell whether a process it may not
    serve beside has started.
    """
    from harness.core.mcp_registry import get_global_registry
    from src.server import runtime
    from src.server.services.runs import fence_presence, restart_drain
    from src.server.utils.checkpointer import get_checkpointer_health

    result = {
        "status": "healthy",
        "timestamp": datetime.utcnow().isoformat(),
        "version": "0.1.0",
        "service": "langalpha",
        "capabilities": [restart_drain.CAPABILITY],
        "draining": restart_drain.draining(),
    }
    if result["draining"]:
        result["status"] = "draining"
        return JSONResponse(result, status_code=503)
    if fence_presence.retaking():
        result["status"] = "unhealthy"
        result["presence"] = "retaking"
        return JSONResponse(result, status_code=503)

    # Include checkpointer pool health if configured. The route is
    # unauthenticated and a driver's error names the database host, so the
    # error text goes to the log only.
    try:
        checkpointer_health = await get_checkpointer_health(runtime.checkpointer)
        error = checkpointer_health.pop("error", None)
        if error:
            refused(
                logger, "health.error_withheld",
                "Checkpointer health check failed (error kept out of /health): %s",
                error, key="checkpointer",
            )
        result["checkpointer"] = checkpointer_health
        if checkpointer_health.get("status") == "unhealthy":
            result["status"] = "degraded"
    except Exception as e:
        refused(
            logger, "health.error_withheld",
            "Checkpointer health check raised (error kept out of /health): %s",
            e, key="checkpointer",
        )
        result["checkpointer"] = {"status": "error"}
        result["status"] = "degraded"

    registry = get_global_registry()
    failed = sorted(getattr(registry, "failed_builtin_remote", None) or {})
    awaiting = sorted(getattr(registry, "awaiting_credential", None) or {})
    if failed or awaiting:
        mcp: dict[str, object] = {"status": "degraded" if failed else "awaiting_credential"}
        if failed:
            mcp["failed_servers"] = failed
        if awaiting:
            mcp["awaiting_credential"] = awaiting
        result["mcp"] = mcp
        optional = _optional_servers(registry)
        if any(name not in optional for name in failed):
            result["status"] = "unhealthy"
            return JSONResponse(result, status_code=503)
        if failed:
            result["status"] = "degraded"

    return result


def _optional_servers(registry: object) -> set[str]:
    """The servers whose failure readiness does not wait on. A name the
    config no longer declares counts as required."""
    servers = getattr(getattr(getattr(registry, "config", None), "mcp", None), "servers", None)
    return {
        server.name
        for server in servers or ()
        if getattr(server, "readiness", "required") == "optional"
    }