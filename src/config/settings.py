"""
Centralized configuration access.

Credentials come from environment variables (.env). Infrastructure settings
come from config.yaml via InfrastructureConfig. Agent/tool settings come from
agent_config.yaml via AgentConfig (harness.config).
"""

import logging
import math
import os
import re
from datetime import timedelta
from typing import Any, Dict, List, Optional

from src.config.core import get_infrastructure_config
from src.config.models import (
    ClaudeCodeConfig,
    CliApprovalsConfig,
    McpDescriptionsConfig,
    NewsPollConfig,
    OrderReconcileConfig,
    ThreadSearchConfig,
    WorkflowOrchestrationConfig,
)

# Re-export env-var constants for backward compatibility
from src.config.env import (  # noqa: F401
    PLATFORM_SERVICE_URL,
    AUTOMATION_WEBHOOK_SECRET,
    AUTOMATION_WEBHOOK_URL,
    LANGALPHA_DATA_ENABLED,
    LANGALPHA_DATA_SEC_ENABLED,
    LANGALPHA_DATA_URL,
    LANGALPHA_DATA_WS_URL,
    HOST_MODE,
    LOCAL_DEV_USER_ID,
    SEARCH_PROVIDER_MIN_TIER,
    SUPABASE_URL,
)

logger = logging.getLogger(__name__)


def multi_user() -> bool:
    """Whether this server holds more than one user's data: every deployment
    but one explicitly self-hosted (``HOST_MODE=oss``). What guards one user
    from another, or the server's network from a user, asks this, so a mode it
    does not know is guarded."""
    return HOST_MODE != "oss"


def background_dispatch_requires_token() -> bool:
    """True when auth is enabled but no INTERNAL_SERVICE_TOKEN is configured.

    Internal background dispatch is rejected with 403 in that state, so callers
    must not fire one. In oss mode the self-dispatch is trusted without a token.
    """
    return HOST_MODE != "oss" and not os.environ.get("INTERNAL_SERVICE_TOKEN", "").strip()


def ssh_gateway_wss_listen_enabled() -> bool:
    """Bind the loopback WebSocket listener behind the deployment's TLS proxy."""
    return os.getenv("SSH_GATEWAY_WSS_LISTEN") == "1"


def ssh_gateway_wss_offer() -> tuple[str, str] | None:
    """The WebSocket route machines are told, as the word and value both a
    pairing's answer and the gateway's ``settings`` say it with. Offer only one
    route. Old helpers ignore a separate HTTPS host."""
    if os.getenv("SSH_GATEWAY_WSS") != "1":
        return None
    host = os.getenv("SSH_GATEWAY_WSS_HOST", "").strip()
    if not host:
        return "gateway_wss", "1"
    if (
        len(host) > 253
        or not re.search("[a-zA-Z]", host.rpartition(".")[2])
        or not all(
            re.fullmatch(r"[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?", label)
            for label in host.split(".")
        )
    ):
        logger.error("Invalid SSH_GATEWAY_WSS_HOST, offering direct SSH only")
        return None
    return "gateway_wss_host", host


def channel_gateway_configured() -> bool:
    """Whether a channel gateway is configured to deliver through: its URL and
    the service token it is called with.

    Read per call, so what depends on it follows the deployment's
    configuration rather than anything a request says.
    """
    from src.config import env

    return bool(env.CHANNEL_GATEWAY_URL and os.getenv("INTERNAL_SERVICE_TOKEN", "").strip())


# =============================================================================
# Application Settings — delegates to InfrastructureConfig
# =============================================================================


def get_debug_mode() -> bool:
    return get_infrastructure_config().debug


def get_workflow_timeout() -> int:
    """Workflow timeout in seconds."""
    return get_infrastructure_config().workflow_timeout


def get_workflow_orchestration_config() -> WorkflowOrchestrationConfig:
    """Caps and timeouts for RunWorkflow programmatic subagent runs."""
    return get_infrastructure_config().workflow


def get_sse_keepalive_interval() -> float:
    """SSE keepalive interval in seconds."""
    return get_infrastructure_config().sse_keepalive_interval


def get_prompt_guidance_default() -> str | None:
    """Deployment-pinned prompt scaffolding level, or None for 'auto'."""
    guidance = get_infrastructure_config().prompt.guidance
    return None if guidance == "auto" else guidance


# =============================================================================
# Feature Flags
# =============================================================================


def get_market_data_providers() -> list[dict]:
    """Return the ordered provider list from ``market_data.providers`` in config.yaml."""
    cfg = get_infrastructure_config()
    providers = cfg.market_data.providers
    if not providers:
        return [{"name": "fmp", "markets": ["all"]}]
    return [p.model_dump() for p in providers]


def get_news_data_providers() -> list[dict]:
    """Return the ordered provider list from ``news_data.providers`` in config.yaml."""
    cfg = get_infrastructure_config()
    providers = cfg.news_data.providers
    if not providers:
        return [{"name": "fmp"}]
    return [p.model_dump() for p in providers]


def is_result_log_db_enabled() -> bool:
    return get_infrastructure_config().result_log_db_enabled


def is_redis_warm_on_startup_enabled() -> bool:
    return get_infrastructure_config().redis_warm_on_startup


def is_brokerage_marks_warm_on_startup_enabled() -> bool:
    return get_infrastructure_config().brokerage_marks_warm_on_startup


def is_langsmith_tracing_enabled() -> bool:
    return get_infrastructure_config().langsmith_tracing


def is_langsmith_full_payloads_enabled() -> bool:
    return get_infrastructure_config().langsmith_full_payloads


# =============================================================================
# SSE Event Logging
# =============================================================================


def is_sse_event_log_enabled() -> bool:
    return get_infrastructure_config().sse_event_log_enabled


def get_sse_event_log_level() -> str:
    return get_infrastructure_config().sse_event_log_level


# =============================================================================
# General Application Logging
# =============================================================================


def get_log_level() -> str:
    return get_infrastructure_config().log_level.upper()


def get_log_format() -> str:
    return get_infrastructure_config().log_format


def get_module_log_levels() -> dict:
    levels = get_infrastructure_config().module_log_levels
    return {k: v.upper() for k, v in levels.items()} if levels else {}


# =============================================================================
# CORS Settings
# =============================================================================


def get_allowed_origins() -> List[str]:
    return get_infrastructure_config().allowed_origins


# =============================================================================
# Locale and Timezone Configuration
# =============================================================================


def get_locale_config(locale: str, prompt_language: str) -> Dict[str, str]:
    """Get locale-specific timezone configuration."""
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from src.utils.timezone_utils import get_timezone_label

    locale_lower = locale.lower() if locale else ""

    if locale_lower == "en-us":
        timezone = "America/New_York"
    elif locale_lower == "zh-cn":
        timezone = "Asia/Shanghai"
    else:
        timezone = "UTC"

    tz = ZoneInfo(timezone)
    current_time = datetime.now(tz)
    timezone_label = get_timezone_label(current_time)

    return {
        "locale": locale,
        "prompt_language": prompt_language,
        "timezone": timezone,
        "timezone_label": timezone_label,
    }


# =============================================================================
# Redis Configuration
# =============================================================================


def is_redis_cache_enabled() -> bool:
    return get_infrastructure_config().redis.cache_enabled


def get_news_poll_config() -> NewsPollConfig:
    """News refresh poller config (enabled / interval / max_items / feeds)."""
    return get_infrastructure_config().news_poll


def get_mcp_descriptions_config() -> McpDescriptionsConfig:
    """MCP server description service (enabled / user servers / cadence)."""
    return get_infrastructure_config().mcp_descriptions


def get_order_reconcile_config() -> OrderReconcileConfig:
    """Order reconciliation sweep config (enabled / cadence / windows / batch)."""
    return get_infrastructure_config().order_reconcile


def get_thread_search_config() -> ThreadSearchConfig:
    """Conversation search index sweep config (enabled / cadence / batch)."""
    return get_infrastructure_config().thread_search


def get_redis_max_connections() -> int:
    """Get Redis connection pool max connections.

    Env var REDIS_MAX_CONNECTIONS overrides config.yaml so operators can
    bump the pool size without a redeploy when diagnosing pool exhaustion.
    """
    env_override = os.getenv("REDIS_MAX_CONNECTIONS")
    if env_override:
        try:
            parsed = int(env_override)
        except ValueError:
            # A typo during incident response would otherwise silently ignore
            # the operator's intent and use the YAML default — log loudly.
            logger.warning(
                "REDIS_MAX_CONNECTIONS=%r is not an integer; "
                "falling back to config.yaml value",
                env_override,
            )
        else:
            # Bound-check: 0 is a footgun (redis-py silently coerces to a
            # 31-bit cap), negatives break the pool, huge values exhaust fds.
            if 1 <= parsed <= 10000:
                return parsed
            logger.warning(
                "REDIS_MAX_CONNECTIONS=%d is outside the safe range [1, 10000]; "
                "falling back to config.yaml value",
                parsed,
            )
    return get_infrastructure_config().redis.max_connections


def get_redis_stream_max_connections() -> int:
    """Pool size for blocking stream readers. Env REDIS_STREAM_MAX_CONNECTIONS."""
    return _env_pool_size(
        "REDIS_STREAM_MAX_CONNECTIONS",
        default=get_infrastructure_config().redis.stream_max_connections,
        ceiling=10000,
    )


def get_redis_pubsub_max_connections() -> int:
    """Pool size for long-lived subscriptions. Env REDIS_PUBSUB_MAX_CONNECTIONS."""
    return _env_pool_size(
        "REDIS_PUBSUB_MAX_CONNECTIONS",
        default=get_infrastructure_config().redis.pubsub_max_connections,
        ceiling=10000,
    )


def get_redis_pool_timeout() -> float:
    """Seconds a caller queues for a free cache connection. Env REDIS_POOL_TIMEOUT.

    Converts "no slot right now" from an instant error that kills a turn into
    a short wait — safe only because every long-held connection moved off the
    cache pool.
    """
    raw = os.getenv("REDIS_POOL_TIMEOUT")
    if raw:
        try:
            parsed = float(raw)
        except ValueError:
            logger.warning("REDIS_POOL_TIMEOUT=%r is not a number; using config", raw)
        else:
            if 0 < parsed <= 60:
                return parsed
            logger.warning(
                "REDIS_POOL_TIMEOUT=%s outside (0, 60]; using config", parsed
            )
    return get_infrastructure_config().redis.pool_timeout


def get_redis_socket_timeout() -> int:
    """Socket read/write timeout in seconds."""
    return get_infrastructure_config().redis.socket_timeout


def _env_pool_size(env_var: str, default: int, ceiling: int = 500) -> int:
    """Read a pool-size env var with bounds check; fall back to `default`."""
    raw = os.getenv(env_var)
    if not raw:
        return default
    try:
        parsed = int(raw)
    except ValueError:
        logger.warning("%s=%r is not an integer; using default=%d", env_var, raw, default)
        return default
    if 1 <= parsed <= ceiling:
        return parsed
    logger.warning("%s=%d outside [1, %d]; using default=%d", env_var, parsed, ceiling, default)
    return default


def get_checkpointer_pool_max() -> int:
    """Env POSTGRES_CHECKPOINTER_POOL_MAX, default 25."""
    return _env_pool_size("POSTGRES_CHECKPOINTER_POOL_MAX", default=25)


def get_conversation_pool_max() -> int:
    """Env POSTGRES_CONVERSATION_POOL_MAX, default 50."""
    return _env_pool_size("POSTGRES_CONVERSATION_POOL_MAX", default=50)


def get_writer_pool_max() -> int:
    """Env POSTGRES_WRITER_POOL_MAX, default 25.

    The pinned-session budget: one physical connection is held per live run
    (WriterGuard), so this IS the effective concurrent-run cap when the
    guard is active. Exhaustion is a bounded 503, never an unfenced run.
    """
    return _env_pool_size("POSTGRES_WRITER_POOL_MAX", default=25)


def get_recovery_scan_interval() -> float:
    """Env RECOVERY_SCAN_INTERVAL seconds, default 30. Bounds how long a
    dead worker's orphaned runs stay in_progress before another worker's
    scanner finalizes them."""
    raw = os.getenv("RECOVERY_SCAN_INTERVAL", "30")
    try:
        value = float(raw)
    except ValueError:
        return 30.0
    # isfinite: "Infinity" parses as a float > 0 but would silently disable
    # scanning forever.
    return value if math.isfinite(value) and value > 0 else 30.0


def get_redis_socket_connect_timeout() -> int:
    return get_infrastructure_config().redis.socket_connect_timeout


def get_redis_ttl_results_list() -> int:
    return get_infrastructure_config().redis.ttl.results_list


def get_redis_ttl_result_detail() -> int:
    return get_infrastructure_config().redis.ttl.result_detail


def get_redis_ttl_metadata() -> int:
    return get_infrastructure_config().redis.ttl.metadata


def get_redis_ttl_metadata_summary() -> int:
    return get_infrastructure_config().redis.ttl.metadata_summary


def get_redis_ttl_workflow_status() -> int:
    return get_infrastructure_config().redis.ttl.workflow_status


def get_redis_ttl_cancel_flag() -> int:
    return get_infrastructure_config().redis.ttl.cancel_flag


def get_market_watch_min_interval() -> int:
    return get_infrastructure_config().market_watch.min_interval_seconds


def get_market_watch_max_symbols() -> int:
    return get_infrastructure_config().market_watch.max_symbols


def get_market_watch_target_warning_minutes() -> int:
    return get_infrastructure_config().market_watch.target_warning_minutes


def get_claude_code_config() -> ClaudeCodeConfig:
    return get_infrastructure_config().claude_code


def get_cli_approvals_config() -> CliApprovalsConfig:
    return get_infrastructure_config().cli_approvals


def get_cli_approval_hold_seconds() -> float:
    return get_cli_approvals_config().hold_seconds


def get_cli_approval_pending_ttl() -> timedelta:
    return timedelta(minutes=get_cli_approvals_config().pending_minutes)


def get_cli_approval_approved_ttl() -> timedelta:
    return timedelta(minutes=get_cli_approvals_config().approved_minutes)


def get_cli_approval_max_pending() -> int:
    return get_cli_approvals_config().max_pending


def get_redis_ttl_market_watch() -> int:
    return get_infrastructure_config().redis.ttl.market_watch


# Fallback TTLs matching config.yaml defaults (interval_seconds × 1.5)
_DEFAULT_OHLCV_TTLS: Dict[str, int] = {
    "1min": 90,
    "5min": 360,
    "15min": 1080,
    "30min": 2100,
    "1hour": 4200,
    "4hour": 16200,
    "1day": 86400,
}


def get_ohlcv_ttl(interval: str) -> int:
    """Get the Redis TTL for a given OHLCV interval."""
    cfg = get_infrastructure_config()
    if interval in cfg.redis.ttl.ohlcv:
        return cfg.redis.ttl.ohlcv[interval]
    return _DEFAULT_OHLCV_TTLS.get(interval, 90)


# =============================================================================
# Background Execution Configuration
# =============================================================================


def get_max_concurrent_workflows() -> int:
    return get_infrastructure_config().background_execution.max_concurrent_workflows


def get_workflow_result_ttl() -> int:
    return get_infrastructure_config().background_execution.workflow_result_ttl


def get_abandoned_workflow_timeout() -> int:
    """Timeout in seconds for workflows with no active connections."""
    return get_infrastructure_config().background_execution.abandoned_workflow_timeout


def get_cleanup_interval() -> int:
    return get_infrastructure_config().background_execution.cleanup_interval


def is_intermediate_storage_enabled() -> bool:
    return get_infrastructure_config().background_execution.enable_intermediate_storage


def get_max_stored_messages_per_agent() -> int:
    return get_infrastructure_config().background_execution.max_stored_messages_per_agent


def get_max_stream_bytes_per_run() -> int:
    return get_infrastructure_config().background_execution.max_stream_bytes_per_run


def get_subagent_collector_timeout() -> float:
    return get_infrastructure_config().background_execution.subagent_collector_timeout


def get_event_storage_backend() -> str:
    return get_infrastructure_config().background_execution.event_storage_backend


def get_subagent_task_max_wait() -> int:
    return get_infrastructure_config().background_execution.subagent_task_max_wait


def get_in_memory_event_tail_max_events() -> int:
    """Max captured-event records held in the per-subagent in-memory hot tail."""
    return get_infrastructure_config().background_execution.in_memory_event_tail_max_events


def is_subagent_event_redis_spill_enabled() -> bool:
    """Kill-switch for the per-event Redis spill of subagent captured events."""
    return get_infrastructure_config().background_execution.spill_subagent_events_to_redis


def get_sse_drain_timeout() -> float:
    return get_infrastructure_config().background_execution.sse_drain_timeout


def get_shutdown_timeout() -> float:
    return get_infrastructure_config().background_execution.shutdown_timeout


def get_checkpoint_flush_timeout() -> float:
    return get_infrastructure_config().background_execution.checkpoint_flush_timeout


def get_admission_compaction_wait_timeout() -> float:
    return get_infrastructure_config().background_execution.admission_compaction_wait_timeout


def get_compaction_timeout() -> float:
    return get_infrastructure_config().background_execution.compaction_timeout


def get_wait_for_persistence_timeout() -> float:
    return get_infrastructure_config().background_execution.wait_for_persistence_timeout


def get_stop_drain_timeout() -> float:
    return get_infrastructure_config().background_execution.stop_drain_timeout


def get_max_workflow_retries() -> int:
    return get_infrastructure_config().background_execution.max_workflow_retries


def get_redis_ttl_workflow_events() -> int:
    return get_infrastructure_config().redis.ttl.workflow_events


# =============================================================================
# Nested config accessor — kept for remaining callers
# =============================================================================


def get_nested_config(
    key_path: str, default: Any = None, config_path: Optional[Any] = None
) -> Any:
    """Dot-notation config lookup; kept for backward-compat callers."""
    cfg = get_infrastructure_config()
    # Walk the pydantic model using getattr for typed access
    keys = key_path.split(".")
    value: Any = cfg
    for key in keys:
        if isinstance(value, dict):
            if key in value:
                value = value[key]
            else:
                return default
        elif hasattr(value, key):
            value = getattr(value, key)
        else:
            return default
    return value


def get_config(
    key: str, default: Any = None, config_path: Optional[Any] = None
) -> Any:
    """Top-level config lookup; kept for backward compatibility."""
    return get_nested_config(key, default)


# =============================================================================
# LangSmith Tracing Configuration
# =============================================================================


def get_langsmith_tags(locale: Optional[str] = None) -> List[str]:
    """Build LangSmith tags list for a chat turn."""
    tags = ["workflow:chat"]
    if locale:
        tags.append(f"locale:{locale}")

    return tags


def get_langsmith_metadata(
    user_id: Optional[str] = None,
    workspace_id: Optional[str] = None,
    thread_id: Optional[str] = None,
    workflow_type: Optional[str] = None,
    locale: Optional[str] = None,
    timezone: Optional[str] = None,
    llm_model: Optional[str] = None,
    platform: Optional[str] = None,
) -> Dict[str, Any]:
    """Build LangSmith metadata dict for a workflow run (omits None values).

    Turn identity only. How the model was tuned for a call — effort, guidance,
    compaction preset, billing — is stamped on the client in ``LLM.get_llm``
    and lands on the LLM run, because a subagent inherits this dict wholesale
    while running a different model. ``llm_model`` stays as the turn's own
    selection, which is a different question from what any one call hit.
    """
    metadata = {}

    if user_id:
        metadata["user_id"] = user_id
    if workspace_id:
        metadata["workspace_id"] = workspace_id
    if thread_id:
        metadata["thread_id"] = thread_id
    if workflow_type:
        metadata["workflow_type"] = workflow_type
    if locale:
        metadata["locale"] = locale
    if timezone:
        metadata["timezone"] = timezone
    if llm_model:
        metadata["llm_model"] = llm_model
    if platform:
        metadata["platform"] = platform

    return metadata


RENDER_BROWSER_SANDBOX_ENV = "LANGALPHA_RENDER_BROWSER_SANDBOX"


def render_browser_sandbox_mode() -> str:
    """How the render browser treats Chromium's own sandbox: ``auto``, ``required`` or ``off``.

    Unset (or blank) is ``auto``: launch with the sandbox, and where it cannot
    start on this host launch without it and say so in the log once.
    ``LANGALPHA_RENDER_BROWSER_SANDBOX=1`` (or any other value but ``0``) is
    ``required``: a sandbox that cannot start fails the render. ``0`` is
    ``off``: no sandbox, for a host that cannot give it one.
    """
    value = os.getenv(RENDER_BROWSER_SANDBOX_ENV, "").strip()
    if not value:
        return "auto"
    return "off" if value == "0" else "required"
