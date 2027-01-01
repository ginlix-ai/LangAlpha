"""Shared configuration utilities.

This module provides common helpers for env loading and config validation.
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any

import structlog
from dotenv import load_dotenv

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from harness.config.core import (
        FilesystemConfig,
        KindsInReach,
        LoggingConfig,
        MCPConfig,
        SandboxConfig,
    )


async def load_dotenv_async(env_file: Path | None = None) -> None:
    """Load environment variables from .env file asynchronously.

    Args:
        env_file: Optional path to .env file. If None, searches default locations.
    """
    if env_file:
        await asyncio.to_thread(load_dotenv, env_file)
    else:
        await asyncio.to_thread(load_dotenv)


def validate_required_sections(
    config_data: dict[str, Any],
    required_sections: list[str],
    config_name: str = "agent_config.yaml"
) -> None:
    """Validate that all required sections exist in config data.

    Args:
        config_data: Parsed config dictionary
        required_sections: List of required section names
        config_name: Name of config file for error messages

    Raises:
        ValueError: If any required sections are missing
    """
    missing = [s for s in required_sections if s not in config_data]
    if missing:
        raise ValueError(
            f"Missing required sections in {config_name}: {', '.join(missing)}\n"
            f"Please add these sections to your agent_config.yaml file."
        )


def validate_section_fields(
    section_data: dict[str, Any],
    required_fields: list[str],
    section_name: str
) -> None:
    """Validate that all required fields exist in a config section.

    Args:
        section_data: Section dictionary
        required_fields: List of required field names
        section_name: Name of section for error messages

    Raises:
        ValueError: If any required fields are missing
    """
    missing = [f for f in required_fields if f not in section_data]
    if missing:
        raise ValueError(
            f"Missing required fields in {section_name} section: {', '.join(missing)}"
        )


# Common field requirements for shared config sections
DAYTONA_REQUIRED_FIELDS = [
    "base_url",
    "auto_stop_interval",
    "auto_archive_interval",
    "auto_delete_interval",
    "python_version",
]

MCP_REQUIRED_FIELDS = ["tool_discovery_enabled"]

LOGGING_REQUIRED_FIELDS = ["level", "file"]

FILESYSTEM_REQUIRED_FIELDS: list[str] = []  # all fields derive from working_directory


# Factory functions for creating config objects from dictionaries


def configured_provider(config_data: dict[str, Any]) -> str | None:
    """The provider the config file names, or None to read it from the keys.

    Settings under ``sandbox.daytona`` choose nothing: the default config ships
    them for whoever picks Daytona. Only ``sandbox.provider``, or the legacy
    top-level ``daytona:`` section, names a provider.
    """
    if "sandbox" in config_data:
        return (config_data["sandbox"] or {}).get("provider") or None
    return "daytona" if "daytona" in config_data else None


def resolve_sandbox_provider(
    config_data: dict[str, Any],
    *,
    autodetect: bool = True,
    environ: Mapping[str, str] | None = None,
) -> str:
    """``SANDBOX_PROVIDER``, else the config file's choice, else what is left.

    What is left is the API keys only with ``autodetect``, which an open-source
    server passes. A hosted one that names nothing runs Daytona, so a blank key
    is refused at validation rather than quietly moving every new computer onto
    another provider. ``environ`` reads another environment than the process's.
    """
    from harness.config.core import detect_provider_kind

    environ = os.environ if environ is None else environ
    chosen = environ.get("SANDBOX_PROVIDER", "") or configured_provider(config_data)
    if chosen:
        return chosen
    return detect_provider_kind(environ=environ) if autodetect else "daytona"


def create_sandbox_config(
    config_data: dict[str, Any],
    *,
    autodetect: bool = True,
    in_reach: KindsInReach | None = None,
) -> SandboxConfig:
    """Create SandboxConfig from top-level config data.

    Supports both new "sandbox:" key and legacy "daytona:" key for backward compat.
    SANDBOX_PROVIDER env var can override the provider.

    Args:
        config_data: Top-level parsed config dictionary (entire agent_config.yaml)
        autodetect: Read the provider from the keys when nothing names one.
        in_reach: A self-hosted owner's choice in the app, which offers every
            kind that can run now beside the configured list.

    Returns:
        Configured SandboxConfig object
    """
    from harness.config.core import (
        DaytonaConfig,
        DaytonaV2Config,
        DockerConfig,
        E2BConfig,
        IdleStopConfig,
        LocalConfig,
        SandboxConfig,
        SSHConfig,
    )

    idle_stop = IdleStopConfig()
    if "sandbox" in config_data:
        sandbox_data = config_data["sandbox"]
        # Without a section, the credentials still come from the environment:
        # a deployment on another provider keeps serving its Daytona computers.
        daytona_cfg = DaytonaConfig.from_section(
            (sandbox_data["daytona"] or {}) if "daytona" in sandbox_data else None
        )
        daytona_v2_cfg = DaytonaV2Config.from_section(sandbox_data.get("daytona_v2"))
        e2b_cfg = E2BConfig.from_section(sandbox_data.get("e2b"))
        docker_cfg = (
            DockerConfig(**sandbox_data["docker"])
            if "docker" in sandbox_data
            else DockerConfig()
        )
        ssh_cfg = SSHConfig.from_section(sandbox_data.get("ssh"))
        local_cfg = LocalConfig(**(sandbox_data.get("local") or {}))
        idle_stop = IdleStopConfig(**(sandbox_data.get("idle_stop") or {}))
        platform_secrets = sandbox_data.get("platform_secrets") or []
        offered_providers = sandbox_data.get("offered_providers") or []
        granted_providers = sandbox_data.get("granted_providers") or []
        paced = {
            key: sandbox_data[key]
            for key in ("progress_exec_budget", "progress_followers_max")
            if sandbox_data.get(key) is not None
        }
    elif "daytona" in config_data:
        # Backward compat: top-level "daytona:" key — implicitly daytona provider
        daytona_cfg = DaytonaConfig.from_section(config_data["daytona"] or {})
        daytona_v2_cfg = DaytonaV2Config.from_section(None)
        e2b_cfg = E2BConfig.from_section(None)
        docker_cfg = DockerConfig()
        ssh_cfg = SSHConfig()
        local_cfg = LocalConfig()
        platform_secrets = []
        offered_providers = []
        granted_providers = []
        paced = {}
    else:
        raise ValueError(
            "Missing required section: either 'sandbox' or 'daytona' must be present "
            "in agent_config.yaml"
        )

    if in_reach is not None:
        offered_providers = _offered_in_reach(
            offered_providers, in_reach, platform_secrets=bool(platform_secrets)
        )

    sandbox_config = SandboxConfig(
        provider=resolve_sandbox_provider(config_data, autodetect=autodetect),
        offered_providers=offered_providers,
        granted_providers=granted_providers,
        daytona=daytona_cfg,
        daytona_v2=daytona_v2_cfg,
        idle_stop=idle_stop,
        e2b=e2b_cfg,
        docker=docker_cfg,
        ssh=ssh_cfg,
        local=local_cfg,
        platform_secrets=platform_secrets,
        **paced,
    )

    # Docker-specific env var overrides, whatever the deployment offers: a
    # docker computer kept from before docker stopped being offered is rebuilt
    # from these same settings, and losing its mounts would lose its files.
    if os.getenv("DOCKER_SANDBOX_IMAGE"):
        sandbox_config.docker.image = os.environ["DOCKER_SANDBOX_IMAGE"]
    if os.getenv("DOCKER_SANDBOX_DEV_MODE", "").lower() in ("1", "true"):
        sandbox_config.docker.dev_mode = True
    if os.getenv("DOCKER_SANDBOX_HOST_DIR"):
        sandbox_config.docker.host_work_dir = os.environ["DOCKER_SANDBOX_HOST_DIR"]
    if os.getenv("DOCKER_SANDBOX_VOLUMES"):
        # Comma-separated: "/host/a:/container/a:ro,/host/b:/container/b"
        sandbox_config.docker.volumes = [
            v.strip() for v in os.environ["DOCKER_SANDBOX_VOLUMES"].split(",") if v.strip()
        ]

    return sandbox_config


def _offered_in_reach(
    declared: list[str], in_reach: KindsInReach, *, platform_secrets: bool
) -> list[str]:
    """The configured list with what the owner's choice brings in. A catalog of
    platform Secrets keeps every kind that cannot hold them off it."""
    offered = list(dict.fromkeys((*declared, *in_reach.offered())))
    if not platform_secrets:
        return offered
    from harness.core.sandbox.platform_secrets import (
        provider_kind_supports_platform_secrets,
    )

    return [kind for kind in offered if provider_kind_supports_platform_secrets(kind)]


def default_search_api(config_data: Mapping[str, Any], *, autodetect: bool = True) -> str:
    """The search engine the config runs, as the installed web tools read it;
    with none installed, the one it names or ``tavily``."""
    from harness.agent.parts import web_tools

    web = web_tools()
    if web is None:
        return str(config_data.get("search_api") or "tavily")
    return web.default_engine(config_data, autodetect=autodetect)


def create_mcp_config(data: dict[str, Any]) -> MCPConfig:
    """Create MCPConfig from config data dictionary.

    Args:
        data: MCP section from agent_config.yaml

    Returns:
        Configured MCPConfig object
    """
    from harness.config.core import (
        ConfigRefused,
        MCPConfig,
        MCPServerConfig,
        audience_refusal,
        auth_refusal,
        headers_refusal,
        host_arguments_refusal,
        identity_headers_refusal,
    )
    from harness.config.plugins import absent_server_names, read_bundled_servers

    validate_section_fields(data, MCP_REQUIRED_FIELDS, "mcp")
    # A key the models do not know would otherwise be dropped without a word,
    # so a setting misspelt, or one this build does not have, would look
    # applied while the server ran without it.
    for key in data:
        if key not in MCPConfig.model_fields:
            raise ConfigRefused(
                f"agent_config.yaml mcp.{key} is not an MCP setting; the section "
                f"takes {', '.join(MCPConfig.model_fields)}"
            )
    for position, server in enumerate(data.get("servers") or []):
        label = server.get("name", position) if isinstance(server, dict) else position
        if not isinstance(server, dict):
            raise ConfigRefused(f"agent_config.yaml mcp.servers[{label}] is not a mapping")
        for key in server:
            if key not in MCPServerConfig.model_fields:
                raise ConfigRefused(
                    f"agent_config.yaml mcp.servers[{label}].{key} is not a key of an MCP server"
                )
        # ``audience:`` left empty reads as null, which would offer the server
        # to everyone where the operator meant to narrow it.
        if "audience" in server and server["audience"] is None:
            raise ConfigRefused(
                f"agent_config.yaml mcp.servers[{label}].audience is empty; list users "
                f"or roles in it, or leave the key out to offer the server to everyone"
            )
        # ``backend_url:`` left empty, or naming a variable set to nothing,
        # would dial url with the server's headers where the operator meant
        # to keep them off it.
        written = server.get("backend_url", "absent")
        if written is None or (isinstance(written, str) and not written.strip()):
            raise ConfigRefused(
                f"agent_config.yaml mcp.servers[{label}].backend_url is empty; an empty "
                f"value would dial url, so set the address the backend dials, or leave "
                f"the key out to dial url"
            )
    # The bundles under plugins/ are where the shipped servers are declared;
    # what is left in YAML is the operator's own list. A name that appears in
    # both is an override: the YAML keys are laid over the bundled server and
    # every key left out keeps the shipped value, so switching one off or
    # retuning one field costs two lines instead of retyping the entry. The
    # alternative, replacing the whole server, reads the same in the file and
    # silently drops the command a partial override never restates.
    #
    # The merge is one level deep. ``env`` and ``headers`` are replaced whole
    # rather than key-merged, because an operator pointing a server somewhere
    # else needs to be able to take a variable away, and a deep merge has no
    # way to say that.
    #
    # A YAML server is always source="builtin"; an explicit ``source`` key is
    # ignored so a config file can't mark one as an (untrusted) workspace
    # server. ``headers`` passes through as a model field (built-ins may
    # declare http/sse headers too).
    mcp_servers, unserved, _ = read_bundled_servers()
    bundled = len(mcp_servers)
    overridden = 0
    index = {s.name: i for i, s in enumerate(mcp_servers)}
    absent = absent_server_names()
    for server in data.get("servers") or []:
        fields = {k: v for k, v in server.items() if k != "source"}
        # An override of a server a pack that does not run ships, or of one
        # its bundle left out for a credential this process cannot attach,
        # has nothing to lay over, and is not a server of the operator's own.
        if fields.get("name") in absent:
            logger.info(
                "agent_config.yaml overrides MCP server %r, whose pack does "
                "not run here; left out",
                fields.get("name"),
            )
            continue
        if fields.get("name") in unserved:
            logger.info(
                "agent_config.yaml overrides MCP server %r, which its bundle "
                "left out; left out",
                fields.get("name"),
            )
            continue
        position = index.get(fields.get("name"))
        if position is None:
            config = _refused_unless_valid(fields.get("name"), MCPServerConfig, fields)
            index[config.name] = len(mcp_servers)
            mcp_servers.append(config)
            continue
        # Re-validate the merged whole rather than model_copy(update=...),
        # which would write the YAML values in unchecked.
        base = mcp_servers[position]
        kept = base.model_dump()
        if fields.keys() & {"command", "args", "env"}:
            # Its bundle vouched for what it launches, not for this.
            kept["listed_together"] = False
            kept["concurrent_calls"] = 1
        mcp_servers[position] = _refused_unless_valid(
            base.name, MCPServerConfig, {**kept, **fields}
        )
        overridden += 1
        logger.info(
            "agent_config.yaml overrides bundled MCP server %r: %s",
            base.name, ", ".join(sorted(k for k in fields if k != "name")) or "nothing",
        )
    # A bundle's word was asked as the bundle was read, which leaves out a
    # server it cannot serve; one the operator wrote stops the load.
    for server in data.get("servers") or []:
        if server.get("name") in absent | unserved:
            continue
        if "auth" in server:
            refusal = auth_refusal(server["auth"])
            if refusal is not None:
                raise ConfigRefused(
                    f"agent_config.yaml mcp.servers[{server.get('name')}].auth: {refusal}"
                )
        # On the server as merged, so an override of a bundled server's
        # headers is judged against the word its bundle names.
        merged = mcp_servers[index[server["name"]]]
        refusal = headers_refusal(merged)
        if refusal is not None:
            raise ConfigRefused(
                f"agent_config.yaml mcp.servers[{server.get('name')}].headers: {refusal}"
            )
        refusal = (
            host_arguments_refusal(merged.host_arguments)
            or audience_refusal(merged.audience)
            or identity_headers_refusal(merged)
        )
        if refusal is not None:
            raise ConfigRefused(f"agent_config.yaml mcp.servers[{server.get('name')}].{refusal}")
    logger.info(
        "MCP servers configured: %d (%d bundled, %d added, %d overridden)",
        len(mcp_servers), bundled, len(mcp_servers) - bundled, overridden,
    )
    return _refused_unless_valid(
        None,
        MCPConfig,
        {
            "servers": mcp_servers,
            "tool_discovery_enabled": data["tool_discovery_enabled"],
            "lazy_load": data.get("lazy_load", True),
            "cache_duration": data.get("cache_duration"),
            "tool_exposure_mode": data.get("tool_exposure_mode", "summary"),
            "private_networks": data.get("private_networks") or [],
        },
    )


def _refused_unless_valid(name: str | None, model: type, fields: dict[str, Any]) -> Any:
    """``model(**fields)``, or ``ConfigRefused`` naming where in the file.

    A server the operator wrote that does not validate is not one to leave
    out quietly: a ``relay`` that cannot be honoured, or a private network
    list reaching link-local, would otherwise run as something else.
    """
    from pydantic import ValidationError

    from harness.config.core import ConfigRefused

    try:
        return model(**fields)
    except ValidationError as e:
        where = f"mcp.servers[{name}]" if name is not None else "mcp"
        # A field's own bound names the key; a check across fields says it.
        reasons = "; ".join(
            "".join([where, *(f".{part}" for part in error["loc"])]) + f": {error['msg']}"
            for error in e.errors()
        )
        raise ConfigRefused(f"agent_config.yaml {reasons}") from e


def create_logging_config(data: dict[str, Any]) -> LoggingConfig:
    """Create LoggingConfig from config data dictionary.

    Args:
        data: Logging section from agent_config.yaml

    Returns:
        Configured LoggingConfig object
    """
    from harness.config.core import LoggingConfig

    validate_section_fields(data, LOGGING_REQUIRED_FIELDS, "logging")
    return LoggingConfig(
        level=data["level"],
        file=data["file"],
    )


def create_filesystem_config(data: dict[str, Any]) -> FilesystemConfig:
    """Create FilesystemConfig from config data dictionary.

    Args:
        data: Filesystem section from agent_config.yaml

    Returns:
        Configured FilesystemConfig object
    """
    from harness.config.core import FilesystemConfig

    validate_section_fields(data, FILESYSTEM_REQUIRED_FIELDS, "filesystem")
    _fs_defaults = FilesystemConfig()
    return FilesystemConfig(
        working_directory=data.get("working_directory", _fs_defaults.working_directory),
        allowed_directories=data.get("allowed_directories"),  # None → derived from working_directory
        denied_directories=data.get("denied_directories"),    # None → derived from working_directory
        enable_path_validation=data.get("enable_path_validation", True),
    )


def _otel_trace_context_processor(_logger, _method_name, event_dict):
    """Inject trace_id / span_id from the active OTel span into structlog events.

    No-op when OTel isn't installed or no span is active. Stays cheap on the hot
    path: a single ``trace.get_current_span()`` call returns the sentinel
    ``INVALID_SPAN`` when nothing is active and we skip the dict mutation.
    """
    try:
        from opentelemetry import trace as _otel_trace

        span = _otel_trace.get_current_span()
        ctx = span.get_span_context() if span is not None else None
        if ctx is not None and ctx.is_valid:
            event_dict.setdefault("trace_id", format(ctx.trace_id, "032x"))
            event_dict.setdefault("span_id", format(ctx.span_id, "016x"))
    except Exception:  # noqa: BLE001 — never break logging
        pass
    return event_dict


def configure_structlog(level: str = "INFO") -> None:
    """Configure structlog to respect log level from config and join with OTel.

    Adds a processor that injects ``trace_id`` / ``span_id`` from the active
    span (when present) so structlog events emitted from agent code correlate
    with traces.
    """
    log_level = getattr(logging, level.upper(), logging.INFO)

    structlog.configure(
        wrapper_class=structlog.make_filtering_bound_logger(log_level),
        cache_logger_on_first_use=True,
        processors=[
            _otel_trace_context_processor,
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.StackInfoRenderer(),
            # NOTE: ConsoleRenderer formats exceptions itself; do NOT add
            # structlog.processors.format_exc_info upstream of it or structlog
            # warns about double-processing.
            #
            # show_locals defaults to True, which writes every frame local into
            # the log: a single handled `exc_info=True` becomes ~100 lines, and
            # the locals go out verbatim — sandbox commands, script bodies,
            # anything holding a token. Log output never passes through
            # src/server/utils/secret_redactor.py (that covers user-facing file
            # content), so this was the one path that could print a credential.
            _redacting(
                structlog.dev.ConsoleRenderer(
                    exception_formatter=_redacted_traceback,
                )
            ),
        ],
    )


def _redact(text: str) -> str:
    from src.observability.private_query import redact_credentials
    from src.utils.error_text import redact_key_shapes

    return redact_key_shapes(redact_credentials(text))


def _redacting(renderer):
    """``renderer`` with credentials masked in the line it renders.

    structlog prints its lines itself, so the logging handler's
    ``CredentialLogFilter`` never sees them: an event's values (an
    exception's text passed as ``error=``) lose here what a line through the
    handler loses there.
    """

    def render(logger, method_name, event_dict):
        return _redact(renderer(logger, method_name, event_dict))

    return render


def _redacted_traceback(sio, exc_info) -> None:
    """A traceback as the logging handler writes one, credentials masked.

    Plain text, without frame locals: rich's renderer colours a URL in
    pieces and wraps long lines, which leaves a credential in it out of reach
    of the masking.
    """
    import io

    buf = io.StringIO()
    structlog.dev.plain_traceback(buf, exc_info)
    sio.write(_redact(buf.getvalue()))
