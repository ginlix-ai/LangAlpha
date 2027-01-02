"""MCP Server Registry - Connect to and manage external MCP servers.

Connection lifecycle only. Schema translation lives in :mod:`mcp_schema`,
failure diagnosis in :mod:`mcp_diagnostics`, and the per-workspace composite in
:mod:`mcp_composite`; all three are re-exported here because this module is the
documented import surface.
"""

import asyncio
import contextlib
import os
import random
import re
import sys
from collections.abc import AsyncIterator, Mapping
from pathlib import Path
from types import TracebackType
from typing import Any
from urllib.parse import urlsplit

import httpx2
import structlog
from mcp import StdioServerParameters
from mcp.client import Client
from mcp.client.sse import sse_client
from mcp.client.stdio import stdio_client
from mcp.client.streamable_http import streamable_http_client
from mcp.types import Tool

# The SDK's own httpx factory (sse_client's default); no public re-export yet.
from mcp.shared._httpx_utils import (
    MCP_DEFAULT_SSE_READ_TIMEOUT,
    MCP_DEFAULT_TIMEOUT,
    create_mcp_http_client,
)

from harness.agent.host import CredentialPending, LentHeaders, McpDiscovery, host
from harness.config.core import CoreConfig, MCPConfig, MCPServerConfig
from harness.config.header_env import (
    HeaderExpansionError,
    expand_headers,
    legacy_expand_headers,
)
from src.utils.egress_guard import (
    EgressBlockedError,
    EgressResolutionError,
    Network,
    PinnedTarget,
    pin_public_url,
)
from src.observability.tracing import tracer as _otel_tracer
from src.utils.refusals import refused

from .mcp_composite import SchemaOnlyRegistry, build_composite_registry
from .mcp_diagnostics import (
    StderrTail,
    classify_remote_failure,
    classify_startup_failure,
    loggable,
    quotes_the_request,
)
from .mcp_sanitize import app_only, read_only_hint
from .mcp_schema import (
    LIST_MAX_BYTES,
    HostArgumentSpelling,
    MCPToolInfo,
    client_identity,
    fold_name,
    hide_host_arguments,
    list_all_tools,
)
from .mcp_shared_listing import bundled_script, list_together

logger = structlog.get_logger(__name__)

__all__ = [
    "HostArgumentSpelling",
    "MCPRegistry",
    "MCPServerConnector",
    "MCPToolInfo",
    "SchemaOnlyRegistry",
    "build_composite_registry",
    "classify_startup_failure",
    "clear_global_registry",
    "discovery_headers",
    "fold_name",
    "follow_config",
    "get_global_registry",
    "heal_down_servers",
    "hide_host_arguments",
    "reconnect_builtin_remote",
    "set_global_registry",
    "stop_healing",
]


def _stdio_launch(command: str, args: list[str]) -> tuple[str, list[str]]:
    """How this process starts a stdio server, which may not be how it was declared.

    The built-ins declare ``uv run python <file>`` for a project checkout, where
    uv finds the project's environment. A backend running from a prebuilt tree has
    its dependencies in its own interpreter and no project for uv to find, so
    ``LANGALPHA_STDIO_OWN_PYTHON`` runs them on that interpreter directly. ``-B``
    because the subprocess env is filtered and such a tree may be read-only. Only
    this spawn changes: sandboxes still get the declared command.
    """
    if (
        os.environ.get("LANGALPHA_STDIO_OWN_PYTHON") == "1"
        and command == "uv"
        and list(args[:2]) == ["run", "python"]
    ):
        return sys.executable, ["-B", *args[2:]]
    return command, args


class _PinnedTransport(httpx2.AsyncBaseTransport):
    """Sends every request to the address ``target`` pinned, under its name
    (Host and SNI), and refuses any other origin: the relay's pin, for the
    client discovery holds open."""

    def __init__(self, target: PinnedTarget, inner: httpx2.AsyncBaseTransport) -> None:
        pinned = httpx2.URL(target.url)
        self._origin = (pinned.scheme, target.host.lower(), pinned.port)
        self._target = target
        self._inner = inner

    async def handle_async_request(self, request: httpx2.Request) -> httpx2.Response:
        url = request.url
        if (url.scheme, (url.host or "").lower(), url.port) != self._origin:
            raise EgressBlockedError(f"discovery refused a request to {url.host!r}")
        request.url = url.copy_with(host=self._target.ip)
        request.headers["Host"] = self._target.authority
        request.extensions = {**request.extensions, "sni_hostname": self._target.host}
        return await self._inner.handle_async_request(request)

    async def aclose(self) -> None:
        await self._inner.aclose()


def connector_networks(config: CoreConfig, server: MCPServerConfig) -> tuple[Network, ...]:
    """The networks ``server`` may be dialled on: the operator's list, for a
    server that opted into the relay; none for any other."""
    mcp = getattr(config, "mcp", None)
    if not server.relay or not isinstance(mcp, MCPConfig):
        return ()
    return mcp.allowed_networks


def _operator_declared(config: MCPServerConfig) -> bool:
    # This process's environment holds the deployment's own keys: only a
    # server the operator declared may name them.
    return config.source == "builtin"


def _pinned(config: MCPServerConfig) -> bool:
    # A server the computer never dials holds a credential the relay guards
    # on every call; discovery sends it too, so it is dialled the way the
    # relay dials: pinned, no redirect, no proxy.
    return _operator_declared(config) and config.relay_bound


def _backend_url(config: MCPServerConfig) -> str | None:
    """The address this process dials ``config`` at in place of its url
    (``backend_url``), or None to dial the url.

    Config load refuses it on any other server; one that carries it anyway
    is dialled at its url, as every server was before there was one.
    """
    if not config.backend_url:
        return None
    if (
        not _operator_declared(config)
        or config.transport != "http"
        or not config.url
        or config.relay_bound
    ):
        refused(
            logger, "mcp.backend_url",
            "Ignored backend_url of MCP server %r (source %s, transport %s): only a "
            "built-in http server with a url that computers dial may name one; "
            "dialling its url",
            config.name, config.source, config.transport, key=config.name,
        )
        return None
    return config.backend_url


def _where(url: str) -> dict[str, Any]:
    """Which address ``url`` names, for a log line: never its userinfo,
    path or query, and never a raise, whatever ``url`` holds."""
    try:
        parts = urlsplit(url)
        return {"scheme": parts.scheme, "host": parts.hostname, "port": parts.port}
    except Exception:  # noqa: BLE001 - a log line must not fail a connection
        return {"scheme": None, "host": None, "port": None}


# The backend_url each server was last said to be dialled at, by name, so a
# registry built again (a session's own, a reload) does not say it again. A
# log line's memory only: nothing decides by it.
_said_backend_url: dict[str, str] = {}


def _say_backend_url(name: str, url: str) -> None:
    if _said_backend_url.get(name) == url:
        return
    _said_backend_url[name] = url
    logger.info(
        "MCP server dialled at its backend_url; computers dial its url",
        server=name,
        **_where(url),
    )


def _configured_headers(config: MCPServerConfig) -> dict[str, str] | None:
    """Config headers with ``${VAR}`` expanded; None when empty.

    Strictly for a server that opted into the relay (raising
    ``HeaderExpansionError`` naming the variable); with the shell's own
    grammar for any other built-in, where an unset variable stays as its
    text; and not at all for a server the operator did not declare.
    """
    if not config.headers:
        return None
    if not _operator_declared(config):
        return dict(config.headers)
    if config.relay:
        return expand_headers(config.name, config.headers)
    return legacy_expand_headers(config.headers)


async def discovery_headers(
    config: MCPServerConfig, lender: McpDiscovery | None
) -> tuple[dict[str, str] | None, LentHeaders | None]:
    """What discovery sends to ``config``, and what was lent among it: for
    a relay-bound built-in, what ``lender`` lends when it lends anything,
    else the configured headers. The connector's own choice, for a caller
    that needs to see what a connector would send without dialling."""
    if lender is not None and _pinned(config):
        lent = await lender.headers(config)
        if lent is not None:
            return dict(lent.headers) or None, lent
    return _configured_headers(config), None


class MCPServerConnector:
    """Connector for an individual MCP server.

    A background task holds the transport + ``Client`` contexts alive for the
    connection's lifetime; ``Client`` (mode="auto") negotiates the protocol era
    per connection — ``server/discover`` probe with legacy ``initialize``
    fallback.
    """

    def __init__(
        self,
        config: MCPServerConfig,
        *,
        quiet: bool = False,
        networks: tuple[Network, ...] = (),
    ) -> None:
        self.config = config
        # The operator's address for this process to dial in place of the
        # url computers dial; None dials the url.
        self.backend_url = _backend_url(config)
        # Where the operator lets a relayed server sit off the public
        # internet (``MCPConfig.private_networks``); empty for any other.
        self.networks = networks
        # A background reconnect logs one line of its own per attempt, so the
        # per-failure warning (and a 4xx's traceback) would repeat it every
        # minute for as long as the server stays down.
        self._quiet = quiet
        self.session: Client | None = None
        self.tools: list[MCPToolInfo] = []
        # The server's own business card from the handshake, as the wire spelled
        # it, so a builtin and a sandbox-discovered server hand the UI the same
        # shape. Survives disconnect for the same reason ``tools`` does: this
        # process asked once at startup and the answer is what it serves.
        self.server_info: dict[str, Any] | None = None

        # Background task management
        self._connection_task: asyncio.Task | None = None
        self._ready: asyncio.Event = asyncio.Event()
        self._disconnect_event: asyncio.Event = asyncio.Event()
        self._connection_error: Exception | None = None
        # Human diagnosis of a startup failure; connect_all logs this instead
        # of the exception's opaque TaskGroup repr.
        self.failure_reason: str | None = None
        # Whether connecting again could succeed (a remote server restarting),
        # as opposed to a fault every attempt would repeat.
        self.failure_transient: bool = False
        # The application had no credential to lend for discovery yet
        # (``CredentialPending``), or the server refused the one it lent:
        # awaiting one, not failed.
        self.credential_pending: bool = False
        # What the application lent for this attempt's discovery, if anything.
        self._lent: LentHeaders | None = None
        self._last_http_status: int | None = None

        logger.debug("Initialized MCPServerConnector", server=config.name)

    # Env vars safe to forward to MCP server subprocesses.
    # Prevents leaking host secrets (ANTHROPIC_API_KEY, DB_PASSWORD, etc.)
    # to MCP discovery processes. Servers that need additional env vars
    # must declare them explicitly in their config's `env:` block.
    _SAFE_ENV_VARS = frozenset({
        # OS basics
        "PATH", "HOME", "USER", "LOGNAME", "SHELL", "TERM", "LANG",
        "LC_ALL", "LC_CTYPE", "LC_MESSAGES",
        # Temp dirs
        "TMPDIR", "TMP", "TEMP",
        # Node.js (MCP servers are often npx packages)
        "NODE_PATH", "NPM_CONFIG_PREFIX", "NODE_OPTIONS", "NODE_ENV",
        # Python (for uv/pip-based MCP servers)
        "PYTHONPATH", "VIRTUAL_ENV",
        # XDG
        "XDG_RUNTIME_DIR", "XDG_DATA_HOME", "XDG_CONFIG_HOME", "XDG_CACHE_HOME",
    })

    @classmethod
    def safe_env(cls) -> dict[str, str]:
        return {k: os.environ[k] for k in cls._SAFE_ENV_VARS if k in os.environ}

    def _prepare_env(self) -> dict[str, str]:
        """Safe base vars plus the server's declared ``env:``, placeholders expanded.

        Starts from a safe subset of os.environ (not the full environment) to
        prevent leaking host secrets to MCP server subprocesses.
        """
        base_env = self.safe_env()

        if not self.config.env:
            return base_env

        for key, value in self.config.env.items():
            expanded_value = os.path.expandvars(value)
            base_env[key] = expanded_value

            if "${" in value and expanded_value != value:
                logger.debug(
                    "Expanded environment variable",
                    server=self.config.name,
                    var=key,
                    from_placeholder=value,
                )

        return base_env

    def _expand_url(self) -> str | None:
        """The URL this process dials (``backend_url`` when set), or None if
        unconfigured.

        Config load expanded its ``${VAR}`` once; expanding again here could
        address another URL than the one a relay grant is written for.
        """
        url = self.backend_url or self.config.url
        if not url:
            return None
        if "${" in url and _operator_declared(self.config):
            # The variables, not the url: an operator's server may sit at an
            # address the log's readers should not learn.
            logger.warning(
                "URL contains unexpanded environment variables - check if env var is set",
                server=self.config.name,
                **({"setting": "backend_url"} if self.backend_url else {}),
                variables=re.findall(r"\$\{([^}]*)\}", url),
            )
        return url

    def _at_address(self, reason: str) -> str:
        """``reason``, naming ``backend_url`` when that is what was dialled,
        so the operator is not sent to the url computers dial."""
        if self.backend_url:
            return f"{reason} (dialled at backend_url; computers dial url)"
        return reason

    async def __aenter__(self) -> "MCPServerConnector":
        """Start the background connection task and wait for it to be ready."""
        await self.connect()
        return self

    async def connect(self, timeout: float | None = None) -> None:
        """Connect and discover tools, raising the failure if there is one.

        ``timeout`` bounds the whole attempt; on expiry the connection task is
        cancelled, since a server that accepts and never answers would
        otherwise hold it for the transport's own multi-minute read timeout.
        """
        logger.debug("Connecting to MCP server", server=self.config.name)

        # Start background task that keeps nested contexts alive
        self._connection_task = asyncio.create_task(
            self._run_connection(), name=f"mcp-{self.config.name}"
        )

        try:
            await asyncio.wait_for(self._ready.wait(), timeout)
        except TimeoutError:
            await self._abandon_connection()
            self._connection_error = TimeoutError(f"no answer within {timeout:.1f}s")
            self.failure_reason = self._at_address(f"server did not answer within {timeout:.1f}s")
            self.failure_transient = True
            (logger.debug if self._quiet else logger.warning)(
                "Failed to connect to MCP server",
                server=self.config.name,
                diagnosis=self.failure_reason,
            )
        except asyncio.CancelledError:
            # Shutdown cancelling a background reconnect mid-attempt; the
            # attempt's task would otherwise outlive the loop it runs on.
            await self._abandon_connection()
            raise

        if self._connection_error:
            raise self._connection_error

        logger.debug(
            "Connected to MCP server",
            server=self.config.name,
            tool_count=len(self.tools),
        )

    # Cancelling an http connection ends its session with a DELETE on the
    # transport's 300 s read timeout. A server that stalls it must not hold boot
    # or shutdown past the attempt's own deadline, so teardown gets this long
    # before a second cancel interrupts the DELETE itself.
    ABANDON_GRACE_S = 2.0

    async def _abandon_connection(self) -> None:
        assert self._connection_task is not None
        self._disconnect_event.set()
        task = self._connection_task
        for _ in range(2):
            task.cancel()
            done, _ = await asyncio.wait({task}, timeout=self.ABANDON_GRACE_S)
            if done:
                break
        if task.done() and not task.cancelled():
            task.exception()  # retrieved; the attempt records its own failure

    async def _discovery_headers(self) -> dict[str, str] | None:
        headers, self._lent = await discovery_headers(self.config, host().mcp_discovery)
        return headers

    def _tracks(self, request: httpx2.Request) -> bool:
        # Streamable HTTP's GET listen stream and DELETE teardown are optional
        # and many servers refuse them, so only the POSTs discovery depends on
        # say why a connection failed. Every SSE request does.
        return self.config.transport != "http" or request.method == "POST"

    async def _note_request(self, request: httpx2.Request) -> None:
        # A status speaks only for the request it answered: an older server's
        # 400 to the version probe must not name an initialize that then got
        # no answer at all. Discovery sends its requests one at a time.
        if self._tracks(request):
            self._last_http_status = None

    async def _note_response(self, response: httpx2.Response) -> None:
        if self._tracks(response.request):
            self._last_http_status = response.status_code

    def _http_client(
        self,
        headers: dict[str, str] | None = None,
        timeout: httpx2.Timeout | None = None,
        auth: httpx2.Auth | None = None,
        *,
        pinned: PinnedTarget | None = None,
    ) -> httpx2.AsyncClient:
        """The SDK's client, with a hook keeping the status its errors drop;
        for a ``pinned`` target, one that dials only that address, and for a
        ``backend_url``, one that follows no redirect and takes no proxy, so
        the headers reach the operator's address alone."""
        if pinned is None and not self.backend_url:
            client = create_mcp_http_client(headers=headers, timeout=timeout, auth=auth)
        else:
            transport = self._dial_transport()
            client = httpx2.AsyncClient(
                headers=headers,
                timeout=timeout or httpx2.Timeout(MCP_DEFAULT_TIMEOUT, read=MCP_DEFAULT_SSE_READ_TIMEOUT),
                auth=auth,
                # The SDK follows redirects within an origin itself, whatever
                # ``follow_redirects`` says, and stops only at this.
                max_redirects=0,
                trust_env=False,
                transport=transport if pinned is None else _PinnedTransport(pinned, transport),
            )
        client.event_hooks["request"].append(self._note_request)
        client.event_hooks["response"].append(self._note_response)
        return client

    @contextlib.asynccontextmanager
    async def call_as(self, caller: Mapping[str, str], *, max_bytes: int) -> AsyncIterator[Client]:
        """One session of its own for a call this process makes on a person's
        behalf, ``caller``'s headers naming them over the configured ones. For
        a built-in http server computers dial themselves; a relayed one is
        called through the relay, which holds its credential and its rules.
        Use a connector made for the call: this one's state is discovery's."""
        url = self._expand_url()
        if self.config.transport != "http" or self.config.relay_bound or not url:
            raise ValueError(f"MCP server {self.config.name!r} is not one this process calls directly")
        headers = {**(_configured_headers(self.config) or {}), **caller}
        async with self._http_client(headers=headers) as http_client:
            async with Client(
                streamable_http_client(url, http_client=http_client, max_sse_event_size=max_bytes)
            ) as client:
                yield client

    def _dial_transport(self) -> httpx2.AsyncBaseTransport:
        return httpx2.AsyncHTTPTransport()

    async def _pin(self, url: str) -> PinnedTarget:
        """``url`` pinned as the relay pins it, on the networks this server
        may use."""
        if self.networks:
            return await pin_public_url(url, require_https=True, allowed_networks=self.networks)
        return await pin_public_url(url, require_https=True)

    async def _serve(self, client: Client, *, retry_discovery: bool = False) -> None:
        """Discover tools, signal readiness, and hold the connection open."""
        self.session = client
        self.server_info = client_identity(client)
        if retry_discovery:
            await self._discover_tools_with_retry()
        else:
            await self._discover_tools()

        logger.debug(
            "MCP connection established",
            server=self.config.name,
            transport=self.config.transport,
        )

        # Signal that connection is ready, then keep contexts alive until
        # disconnect is signaled.
        self._ready.set()
        await self._disconnect_event.wait()

        logger.debug(
            "MCP connection disconnect signaled",
            server=self.config.name,
        )

    async def _run_connection(self) -> None:
        """Background task that maintains the nested async with contexts.

        Contexts are entered and exited in LIFO order within this single task
        (MCP SDK best practice); the transport variants differ only in how the
        stream contexts are built.
        """
        stderr_capture: StderrTail | None = None
        try:
            if self.config.transport == "http":
                url = self._expand_url()
                if not url:
                    msg = f"URL required for HTTP transport: {self.config.name}"
                    raise ValueError(msg)

                # Custom headers ride on a preconfigured httpx client;
                # streamable_http_client takes no headers of its own.
                headers = await self._discovery_headers()
                pinned = await self._pin(url) if _pinned(self.config) else None
                async with self._http_client(headers=headers, pinned=pinned) as http_client:
                    async with Client(
                        # Room for a whole list in one streamed reply, which
                        # the SDK caps at 1 MiB.
                        streamable_http_client(
                            url, http_client=http_client, max_sse_event_size=LIST_MAX_BYTES
                        )
                    ) as client:
                        await self._serve(client)

            elif self.config.transport == "sse":
                url = self._expand_url()
                if not url:
                    msg = f"URL required for SSE transport: {self.config.name}"
                    raise ValueError(msg)

                # SSE connections need discovery retry due to endpoint event
                # timing. Headers are resolved exactly as on the http arm — an
                # authenticated SSE server 401s without them.
                headers = await self._discovery_headers()
                async with Client(
                    sse_client(
                        url,
                        headers=headers,
                        httpx_client_factory=self._http_client,
                        max_sse_event_size=LIST_MAX_BYTES,
                    )
                ) as client:
                    await self._serve(client, retry_discovery=True)

            else:
                # Stdio transport (default) - use command-based connection
                if not self.config.command:
                    raise ValueError("Command is required for stdio transport")
                command, args = _stdio_launch(self.config.command, self.config.args)
                server_params = StdioServerParameters(
                    command=command,
                    args=args,
                    env=self._prepare_env(),
                )

                stderr_capture = StderrTail()
                async with Client(
                    stdio_client(server_params, errlog=stderr_capture.writer)
                ) as client:
                    await self._serve(client)

        except Exception as e:
            # Store error and signal ready (below, once it is classified) so
            # connect() can raise it
            self._connection_error = e

            import traceback
            error_details = traceback.format_exc()

            stderr_tail = ""
            if stderr_capture is not None:
                # Close the writer and join the drain thread before reading, so
                # the tail can't race the daemon still draining the dying
                # subprocess's traceback into the deque.
                stderr_tail = stderr_capture.tail(drain=True)

            if isinstance(e, CredentialPending):
                # Nothing was dialled; the application says when to expect it.
                self.credential_pending = True
                self.failure_reason = f"awaiting a credential: {e}"
                self.failure_transient = False
                self._ready.set()
                (logger.debug if self._quiet else logger.info)(
                    "MCP server awaits a credential",
                    server=self.config.name,
                    diagnosis=self.failure_reason,
                )
                return
            if self._lent is not None and self._last_http_status in (401, 403):
                # The lent credential, which one person's lapse can spoil, not
                # the server or the operator's config: awaiting another.
                self.credential_pending = True
                self.failure_reason = (
                    f"the credential lent to list its tools was refused "
                    f"(HTTP {self._last_http_status})"
                )
                self.failure_transient = False
                self._ready.set()
                logger.warning(
                    "MCP server refused the credential lent for discovery",
                    server=self.config.name,
                    kind=self.config.auth,
                    status=self._last_http_status,
                )
                if self._lent.refused is not None:
                    try:
                        self._lent.refused(self._last_http_status)
                    except Exception as told:  # noqa: BLE001 - a log line, never the attempt's outcome
                        logger.warning(
                            "Telling the credential kind of a refused discovery failed",
                            server=self.config.name,
                            error_type=type(told).__name__,
                        )
                return
            if self.config.transport == "stdio":
                self.failure_reason = classify_startup_failure(e, stderr_tail) or str(e)
            elif isinstance(e, HeaderExpansionError):
                # The deployment's setting, which waiting does not change.
                self.failure_reason, self.failure_transient = str(e), False
            elif isinstance(e, EgressBlockedError):
                # Names the host, never the url or a header.
                self.failure_reason = f"address refused: {e}"
                self.failure_transient = isinstance(e, EgressResolutionError)
            else:
                reason, self.failure_transient = classify_remote_failure(
                    e, self._last_http_status
                )
                self.failure_reason = self._at_address(reason)
            self._ready.set()

            if self.failure_transient:
                # A server that is down or restarting; the diagnosis says all a
                # traceback would, and the caller decides whether it is final.
                (logger.debug if self._quiet else logger.warning)(
                    "Failed to connect to MCP server",
                    server=self.config.name,
                    diagnosis=self.failure_reason,
                )
                return
            (logger.debug if self._quiet else logger.error)(
                "Failed to connect to MCP server",
                server=self.config.name,
                error=loggable(e),
                error_type=type(e).__name__,
                diagnosis=self.failure_reason,
                # A protocol error's traceback quotes the header it refused.
                traceback=None if quotes_the_request(e) else error_details,
                stderr_tail=stderr_tail or None,
            )
        finally:
            if stderr_capture is not None:
                stderr_capture.close()

    async def _discover_tools(self) -> None:
        """Discover available tools from the server."""
        if not self.session:
            raise RuntimeError("Not connected to server")

        span = _otel_tracer.start_span(
            "mcp.discover", attributes={"server": self.config.name}
        )

        try:
            self._take(await list_all_tools(self.session))

            logger.debug(
                "Discovered tools",
                server=self.config.name,
                tools=[t.name for t in self.tools],
            )

            span.set_attribute("tool_count", len(self.tools))

        except Exception as e:
            logger.error(
                "Failed to discover tools",
                server=self.config.name,
                error=loggable(e),
            )
            span.record_exception(e)
            raise
        finally:
            span.end()

    def _take(self, listed: list[Any]) -> None:
        self.tools = self._allowed(
            [self._tool_info(tool) for tool in listed if not app_only(tool.meta)]
        )

    def hold(self, listing: dict[str, Any]) -> None:
        """Keep a list read without a connection of this server's own
        (``mcp_shared_listing``), as a frozen connector keeps the one it read."""
        self._take([Tool.model_validate(tool) for tool in listing["tools"]])
        self.server_info = listing["server_info"]

    def _tool_info(self, tool: Any) -> MCPToolInfo:
        """One listed tool as every reader takes it, without the parameters
        the host fills (``host_arguments``): wrappers, docs, summaries and
        the schema hash are all made from what this returns. A tool that
        spells a host-filled parameter otherwise than the config fails the
        server's discovery (``HostArgumentSpelling``)."""
        view = hide_host_arguments(
            tool.input_schema or {}, self.config.host_arguments, tool=tool.name
        )
        if view.shown:
            # The relay still overwrites the value; the model is shown the
            # name and may try to set it, to no effect.
            logger.warning(
                "MCP tool shows a host-filled parameter through a schema reference",
                server=self.config.name,
                tool=tool.name,
                parameters=sorted(view.shown),
            )
        return MCPToolInfo(
            name=tool.name,
            description=tool.description or "",
            input_schema=view.schema,
            output_schema=getattr(tool, "output_schema", None),
            server_name=self.config.name,
            filled_params=view.filled,
            read_only_hint=read_only_hint(tool),
        )

    def _allowed(self, listed: list[MCPToolInfo]) -> list[MCPToolInfo]:
        """``listed`` cut to the server's ``tools`` allowlist, when it has one.

        Filtered here, where a built-in's tools are first held, because every
        reader (wrappers, docs, the roster, the schema hash that regenerates a
        warm sandbox's wrappers) takes them from this list. A vendor that lists
        far more than the agent should see would otherwise cost prompt and
        wrapper weight for tools nobody chose.
        """
        allow = self.config.tools
        if allow is None:
            return listed
        allowed = set(allow)
        kept = [t for t in listed if t.name in allowed]
        if withheld := len(listed) - len(kept):
            logger.info(
                "Withheld MCP tools outside the allowlist",
                server=self.config.name,
                listed=len(listed),
                kept=len(kept),
                withheld=withheld,
            )
        # A vendor rename drops the tool silently otherwise.
        listed_names = {t.name for t in listed}
        if missing := [name for name in allow if name not in listed_names]:
            logger.warning(
                "Allowlisted MCP tools the server did not list",
                server=self.config.name,
                missing=missing,
            )
        return kept

    async def _discover_tools_with_retry(self, *, max_retries: int = 3) -> None:
        """Discover tools with exponential backoff, for SSE only.

        An SSE connection can be usable before its endpoint event arrives, so
        the first list_tools may legitimately come back empty.
        """
        for attempt in range(max_retries):
            try:
                await self._discover_tools()
                if self.tools:  # Success if we got tools
                    return

                # Got empty tools list - might be timing issue
                if attempt < max_retries - 1:
                    wait_time = 0.5 * (2 ** attempt)
                    logger.warning(
                        "Tool discovery returned 0 tools, retrying",
                        server=self.config.name,
                        attempt=attempt + 1,
                        wait_time=wait_time,
                    )
                    await asyncio.sleep(wait_time)

            except Exception as e:
                if attempt == max_retries - 1:
                    raise

                wait_time = 0.5 * (2 ** attempt)
                logger.warning(
                    "Tool discovery failed, retrying",
                    server=self.config.name,
                    attempt=attempt + 1,
                    wait_time=wait_time,
                    error=loggable(e),
                )
                await asyncio.sleep(wait_time)

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Signal the background task to disconnect and wait for it to finish."""
        logger.info("Disconnecting from MCP server", server=self.config.name)

        # Signal the background task to disconnect
        self._disconnect_event.set()

        # Wait for the background task to complete
        if self._connection_task:
            try:
                await self._connection_task
            except (asyncio.CancelledError, Exception) as e:
                logger.warning(
                    "Error during disconnect task completion",
                    server=self.config.name,
                    error=str(e),
                )

        # Clean up
        self.session = None
        self._connection_task = None

        logger.debug(
            "Disconnected from MCP server",
            server=self.config.name,
        )


class MCPRegistry:
    """Registry of all configured MCP servers.

    Connects to each server on startup, then optionally freezes (terminates
    subprocesses, retains tool schema snapshot) for process-lifetime sharing.
    """

    def __init__(self, config: CoreConfig) -> None:
        self.config = config
        self.connectors: dict[str, MCPServerConnector] = {}
        self._frozen: bool = False
        # Built-in remote servers that never connected, name -> diagnosis. The
        # process serves without their tools until a background reconnect
        # publishes a successor without the entry, so this is its readiness
        # answer; it says nothing about any other worker.
        self.failed_builtin_remote: dict[str, str] = {}
        # Built-in remote servers whose credential had nothing to lend for
        # discovery yet, name -> why. Healed like a failed one, at the slowest
        # pace, but not a failure: readiness does not wait on them.
        self.awaiting_credential: dict[str, str] = {}

        logger.debug("Initialized MCPRegistry")

    @property
    def frozen(self) -> bool:
        """True once subprocesses are shut down but the tool snapshot is retained."""
        return self._frozen

    # Bounded so a hanging stdio cleanup can't deadlock lifespan startup;
    # any pending __aexit__ work is cancelled on expiry and subprocesses
    # may leak (process exit reaps them).
    FREEZE_TIMEOUT_S = 10.0

    async def _exit_all_connectors(self) -> None:
        """Exit every connector context in parallel, absorbing their failures."""
        await asyncio.gather(
            *[
                connector.__aexit__(None, None, None)
                for connector in self.connectors.values()
            ],
            return_exceptions=True,
        )

    async def freeze(self) -> None:
        """Terminate stdio subprocesses while preserving each connector's ``tools``.

        After this returns, ``connect_all``/``disconnect_all`` are no-ops, so the
        instance is safe to share across Sessions. Idempotent.
        """
        if self._frozen:
            return

        try:
            await asyncio.wait_for(
                self._exit_all_connectors(), timeout=self.FREEZE_TIMEOUT_S
            )
        except asyncio.TimeoutError:
            logger.warning(
                "MCP registry freeze timed out; pending __aexit__ tasks "
                "cancelled, some stdio subprocesses may be leaked until "
                "process exit",
                timeout_s=self.FREEZE_TIMEOUT_S,
                servers=len(self.connectors),
            )

        self._frozen = True

        total_tools = sum(len(c.tools) for c in self.connectors.values())
        logger.info(
            "MCP registry frozen",
            servers=len(self.connectors),
            tools=total_tools,
        )

    # A built-in remote server is part of the deployment, so at boot one that
    # is restarting is waited for rather than dropped for the process's
    # lifetime. A refused connection is retried at about 2, 6, 14 and 22 s; a
    # server that accepts and hangs spends at most the per-attempt cap, and
    # nothing runs past the budget.
    BUILTIN_REMOTE_ATTEMPTS = 5
    BUILTIN_REMOTE_BUDGET_S = 30.0
    BUILTIN_REMOTE_ATTEMPT_TIMEOUT_S = 10.0
    BUILTIN_REMOTE_BACKOFF_S = 2.0
    BUILTIN_REMOTE_MAX_BACKOFF_S = 8.0

    @staticmethod
    def _is_builtin_remote(config: MCPServerConfig) -> bool:
        return config.source == "builtin" and config.transport in ("http", "sse")

    async def _connect_with_retry(self, name: str) -> None:
        """Connect a built-in remote server, retrying transient failures.

        Each attempt replaces ``self.connectors[name]`` with a fresh connector,
        so a concurrent disconnect always reaches the attempt in flight. A 4xx
        is not retried: auth and configuration faults do not heal by waiting.
        """
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.BUILTIN_REMOTE_BUDGET_S
        connector = self.connectors[name]
        for attempt in range(1, self.BUILTIN_REMOTE_ATTEMPTS + 1):
            try:
                await connector.connect(
                    timeout=max(
                        min(deadline - loop.time(), self.BUILTIN_REMOTE_ATTEMPT_TIMEOUT_S), 0.1
                    )
                )
                if attempt > 1:
                    logger.info("Connected to MCP server after retrying", server=name, attempt=attempt)
                return
            except Exception:
                delay = min(
                    self.BUILTIN_REMOTE_BACKOFF_S * 2 ** (attempt - 1),
                    self.BUILTIN_REMOTE_MAX_BACKOFF_S,
                )
                if (
                    not connector.failure_transient
                    or attempt == self.BUILTIN_REMOTE_ATTEMPTS
                    or loop.time() + delay >= deadline
                ):
                    raise
                logger.warning(
                    "Built-in MCP server unavailable, retrying",
                    server=name,
                    attempt=attempt,
                    retry_in_s=delay,
                    diagnosis=connector.failure_reason,
                )
            await asyncio.sleep(delay)
            connector = MCPServerConnector(connector.config, networks=connector.networks)
            self.connectors[name] = connector

    async def _hold_bundled(
        self, scripts: dict[str, Path], held: "dict[str, asyncio.Future[bool]]"
    ) -> None:
        """Read the lists of the repo's own stdio servers from one process, and
        settle each in ``held``: False is for a server to be launched.

        Their lists are all this process wants: it never calls a stdio server,
        whose tools run in the sandbox.
        """
        left = list(scripts)
        try:
            # Twice: one broken server costs the rest no more than a second
            # process, and where more is wrong than that each is launched.
            for _ in range(2):
                # One alone would only be launched under another name.
                if len(left) < 2:
                    break
                listing = list_together(
                    {
                        name: {"script": str(scripts[name]), "env": self.connectors[name]._prepare_env()}
                        for name in left
                    },
                    launch=_stdio_launch,
                    env=MCPServerConnector.safe_env(),
                )
                async with contextlib.aclosing(listing):
                    async for name, listed in listing:
                        self.connectors[name].hold(listed)
                        left.remove(name)
                        held[name].set_result(True)
                if not left:
                    break
                held[left.pop(0)].set_result(False)
        except Exception as e:  # noqa: BLE001 - a server's own launch says what is wrong
            logger.warning(
                "Could not read the bundled MCP servers' lists; launching the rest", error=str(e)
            )
        finally:
            for name in left:
                if not held[name].done():
                    held[name].set_result(False)

    async def _launch_unless(self, held: "asyncio.Future[bool]", name: str) -> None:
        if not await held:
            await self.connectors[name].__aenter__()

    async def connect_all(
        self, *, retry_builtin_remote: bool = False, share_bundled: bool = False
    ) -> None:
        """Connect to all configured MCP servers. Skips servers with enabled=False.

        ``retry_builtin_remote`` is for boot discovery, where a server still
        down after the budget is left to :func:`reconnect_builtin_remote`; a
        per-session registry fails fast instead of holding its session start
        for the retry budget.

        ``share_bundled`` is for boot discovery too, which stops every server
        once it is listed: the repo's own stdio servers are listed by one
        process (``mcp_shared_listing``) instead of connected.

        No-op when the registry is frozen.
        """
        if self._frozen:
            return

        enabled_servers = [s for s in self.config.mcp.servers if s.enabled]
        disabled_count = len(self.config.mcp.servers) - len(enabled_servers)

        if disabled_count > 0:
            disabled_names = [s.name for s in self.config.mcp.servers if not s.enabled]
            logger.debug(
                "Skipping disabled MCP servers",
                disabled_servers=disabled_names,
            )

        logger.debug(
            "Connecting to MCP servers",
            server_count=len(enabled_servers),
        )

        for server_config in enabled_servers:
            connector = MCPServerConnector(
                server_config, networks=connector_networks(self.config, server_config)
            )
            self.connectors[server_config.name] = connector
            if connector.backend_url:
                _say_backend_url(server_config.name, connector.backend_url)

        connector_names = list(self.connectors.keys())
        bundled: dict[str, Path] = {}
        if share_bundled:
            for name in connector_names:
                if script := bundled_script(self.connectors[name].config):
                    bundled[name] = script
        held = {name: asyncio.get_running_loop().create_future() for name in bundled}
        *results, _ = await asyncio.gather(
            *[
                self._connect_with_retry(name)
                if retry_builtin_remote and self._is_builtin_remote(self.connectors[name].config)
                else self._launch_unless(held[name], name)
                if name in held
                else self.connectors[name].__aenter__()
                for name in connector_names
            ],
            self._hold_bundled(bundled, held),
            return_exceptions=True,
        )

        # Drop connectors that failed to connect so a frozen snapshot never
        # contains a server with empty tools. Pre-refactor, a per-workspace
        # registry would retry on next workspace start; post-refactor, one bad
        # boot would otherwise degrade the process for its lifetime.
        failed: list[tuple[str, str]] = []
        for name, result in zip(connector_names, results, strict=True):
            if isinstance(result, Exception):
                connector = self.connectors.pop(name, None)
                reason = getattr(connector, "failure_reason", None) or str(result)
                if getattr(connector, "credential_pending", False):
                    self.awaiting_credential[name] = reason
                    continue
                failed.append((name, reason))
                if connector is not None and self._is_builtin_remote(connector.config):
                    self.failed_builtin_remote[name] = reason

        if failed:
            logger.warning(
                "Some MCP servers failed to connect; dropped from registry",
                error_count=len(failed),
                failed_servers=[name for name, _ in failed],
                errors=[reason for _, reason in failed],
            )
        if self.failed_builtin_remote:
            logger.error(
                "Built-in remote MCP servers unavailable; serving without their tools",
                servers=sorted(self.failed_builtin_remote),
                errors=list(self.failed_builtin_remote.values()),
            )
        if self.awaiting_credential:
            logger.info(
                "Built-in remote MCP servers await a credential; serving without their tools",
                servers=sorted(self.awaiting_credential),
                reasons=list(self.awaiting_credential.values()),
            )

        logger.debug("MCP servers connected", servers=list(self.connectors.keys()))

    async def disconnect_all(self) -> None:
        """Exit all connector contexts in parallel. No-op when frozen."""
        if self._frozen:
            return

        logger.info("Disconnecting from all MCP servers")

        await self._exit_all_connectors()
        self.connectors.clear()

    async def _force_disconnect_all(self) -> None:
        """Tear down every connector regardless of ``_frozen`` state.

        For lifespan-startup error rollback, where a partially-frozen registry
        could otherwise leak its already-spawned subprocesses past the failure
        point. Do not call from normal Session paths — use ``disconnect_all``.
        """
        if not self.connectors:
            return

        await self._exit_all_connectors()
        self.connectors.clear()

    def _succeeded_by(self, connector: MCPServerConnector) -> "MCPRegistry":
        """A frozen copy with ``connector``'s server reconnected.

        Servers keep config order, which is boot order, because the prompt's
        tool summary and the sandbox wrappers are rendered in registry order.
        """
        name = connector.config.name
        connectors = {**self.connectors, name: connector}
        successor = MCPRegistry(self.config)
        successor.connectors = {
            s.name: connectors[s.name] for s in self.config.mcp.servers if s.name in connectors
        }
        successor.failed_builtin_remote = {
            k: v for k, v in self.failed_builtin_remote.items() if k != name
        }
        successor.awaiting_credential = {
            k: v for k, v in self.awaiting_credential.items() if k != name
        }
        successor._frozen = True
        return successor

    def _still_down(self, name: str) -> bool:
        return name in self.failed_builtin_remote or name in self.awaiting_credential

    def _down_as(self, name: str, reason: str, *, pending: bool) -> "MCPRegistry":
        """A frozen copy with ``name`` recorded as awaiting a credential or
        as failed, whichever its last attempt said, and not as the other."""
        successor = MCPRegistry(self.config)
        successor.connectors = dict(self.connectors)
        failed = {k: v for k, v in self.failed_builtin_remote.items() if k != name}
        awaiting = {k: v for k, v in self.awaiting_credential.items() if k != name}
        (awaiting if pending else failed)[name] = reason
        successor.failed_builtin_remote = failed
        successor.awaiting_credential = awaiting
        successor._frozen = True
        return successor

    def get_all_tools(self) -> dict[str, list[MCPToolInfo]]:
        """Return tools grouped by server name."""
        return {name: c.tools for name, c in self.connectors.items()}

    async def __aenter__(self) -> "MCPRegistry":
        """Async context manager entry."""
        await self.connect_all()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Async context manager exit."""
        await self.disconnect_all()


# Process-global frozen registry installed at server lifespan startup
# (see src/server/app/lifespan.py). Sessions borrow this snapshot; when None,
# Session falls back to creating a per-instance registry (tests, standalone).
# A background reconnect replaces it with a successor; a snapshot already
# handed out never changes.
#
# TODO(option-c): eliminate the backend cohort by having the sandbox emit its
# own tool schemas at boot via a one-shot ``--describe`` mode.
_GLOBAL_REGISTRY: MCPRegistry | None = None


def get_global_registry() -> MCPRegistry | None:
    """Return the process-global frozen registry, or None if not installed."""
    return _GLOBAL_REGISTRY


def set_global_registry(registry: MCPRegistry) -> None:
    """Install the process-global registry. The registry must be frozen so
    Sessions borrowing it can rely on the snapshot invariant (no live stdio
    subprocesses, a snapshot's schemas never change). A heal installs a new
    snapshot instead, which is how a borrower tells its view is stale.
    """
    if not registry.frozen:
        raise ValueError(
            "Global MCP registry must be frozen before installing; call "
            "registry.freeze() first."
        )
    global _GLOBAL_REGISTRY
    _GLOBAL_REGISTRY = registry


def clear_global_registry() -> None:
    """Drop the process-global registry reference."""
    global _GLOBAL_REGISTRY
    _GLOBAL_REGISTRY = None


# Built-in remote servers still down after boot's retry budget are retried for
# as long as the process runs: about 5, 10, 20 and 40 s apart, then every
# minute, jittered so the workers of a fleet do not reconnect in lockstep. One
# awaiting a credential is retried every minute from the start: what it waits
# for is a person signing in.
HEAL_INITIAL_DELAY_S = 5.0
HEAL_MAX_DELAY_S = 60.0
HEAL_JITTER = 0.2


# One background reconnect per down server, by name; tracked so a reload's
# newly down server joins the ones boot left, and shutdown stops them all.
# Execution context only: nothing reads it to decide what is down.
_healing: dict[str, asyncio.Task[None]] = {}


def heal_down_servers() -> list[asyncio.Task[None]]:
    """Start a background reconnect for each failed or awaiting built-in
    remote server of the global registry that has none running; return the
    reconnect of every such server."""
    registry = get_global_registry()
    if registry is None:
        return []
    tasks: list[asyncio.Task[None]] = []
    for config in registry.config.mcp.servers:
        if not registry._still_down(config.name):
            continue
        task = _healing.get(config.name)
        if task is None or task.done():
            task = asyncio.create_task(
                _reconnect_one(config, connector_networks(registry.config, config)),
                name=f"mcp-reconnect-{config.name}",
            )
            _healing[config.name] = task
            task.add_done_callback(
                lambda done, name=config.name: _healing.pop(name, None)
                if _healing.get(name) is done
                else None
            )
        tasks.append(task)
    return tasks


async def stop_healing() -> None:
    """Cancel every background reconnect and wait for each to close its
    attempt, for shutdown."""
    tasks = list(_healing.values())
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


async def reconnect_builtin_remote() -> None:
    """Reconnect this worker's failed built-in remote servers, and those
    awaiting a credential, each on its own, until none is left or this is
    cancelled, which cancels them.

    A server that answers is published as it would have been at boot: its
    tools frozen into a successor of the global registry, without its
    ``failed_builtin_remote`` or ``awaiting_credential`` entry. A 4xx is
    retried too, at the slow rate, because the fault is usually the other
    side's deployment and fixing it should not need this process restarted.

    Every worker runs its own, from its own boot and its own reloads
    (``follow_config``): a credential a person stores reaches each worker at
    that worker's next attempt, since the credential is read where the
    application keeps it, not passed between processes.
    """
    tasks = heal_down_servers()
    if not tasks:
        return
    try:
        results = await asyncio.gather(*tasks, return_exceptions=True)
    except asyncio.CancelledError:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise
    for result in results:
        if isinstance(result, Exception):
            # Only a bug gets here; without the log the worker would stay
            # degraded with nothing saying why the reconnects stopped.
            logger.error(
                "Background reconnect of a built-in MCP server stopped",
                error_type=type(result).__name__,
                exc_info=result,
            )


async def _reconnect_one(config: MCPServerConfig, networks: tuple[Network, ...] = ()) -> None:
    loop = asyncio.get_running_loop()
    started = loop.time()
    booted = get_global_registry()
    pending = booted is not None and config.name in booted.awaiting_credential
    delay = HEAL_MAX_DELAY_S if pending else HEAL_INITIAL_DELAY_S
    last_reason: str | None = None
    attempt = 0
    while True:
        await asyncio.sleep(delay * random.uniform(1 - HEAL_JITTER, 1 + HEAL_JITTER))
        current = get_global_registry()
        if current is None or not current._still_down(config.name):
            return
        # As declared now: a save that redeclared the server while it was
        # down (``follow_config``) keeps it here, under the new declaration.
        declared = next((s for s in current.config.mcp.servers if s.name == config.name), None)
        if declared is not None and declared != config:
            config, networks = declared, connector_networks(current.config, declared)
        attempt += 1
        connector = MCPServerConnector(config, quiet=True, networks=networks)
        try:
            await connector.connect(timeout=MCPRegistry.BUILTIN_REMOTE_ATTEMPT_TIMEOUT_S)
        except Exception as e:
            reason = connector.failure_reason or loggable(e)
            pending = connector.credential_pending
            transient = connector.failure_transient
            delay = min(delay * 2, HEAL_MAX_DELAY_S) if transient else HEAL_MAX_DELAY_S
            # A server that now has a credential and fails is failed, and one
            # whose credential went is awaiting again: readiness reads which.
            # Nothing between the read and the install yields.
            current = get_global_registry()
            if (
                current is not None
                and current._still_down(config.name)
                and (config.name in current.awaiting_credential) != pending
            ):
                set_global_registry(current._down_as(config.name, reason, pending=pending))
            if attempt == 1:
                log = logger.info if pending else logger.warning
            elif reason != last_reason:
                log = logger.info
            else:
                log = logger.debug
            log(
                "Built-in MCP server still unavailable; retrying in the background",
                server=config.name,
                attempt=attempt,
                retry_in_s=delay,
                diagnosis=reason,
            )
            last_reason = reason
            continue

        # Freeze it as boot does: the session closes, the tool list stays.
        try:
            await asyncio.wait_for(
                connector.__aexit__(None, None, None), timeout=MCPRegistry.FREEZE_TIMEOUT_S
            )
        except TimeoutError:
            logger.warning(
                "Reconnected MCP server did not close in time; keeping its tools",
                server=config.name,
                timeout_s=MCPRegistry.FREEZE_TIMEOUT_S,
            )
        # Re-read after the await: another server's heal may have published a
        # successor meanwhile, and the swap below must build on it. Nothing
        # between the read and the install yields, so the swap is atomic.
        current = get_global_registry()
        if current is None or not current._still_down(config.name):
            return
        successor = current._succeeded_by(connector)
        set_global_registry(successor)
        logger.info(
            "Built-in MCP server reconnected",
            server=config.name,
            tools=len(connector.tools),
            attempts=attempt,
            retried_for_s=round(loop.time() - started, 1),
            still_failed=sorted(successor.failed_builtin_remote),
            still_awaiting=sorted(successor.awaiting_credential),
        )
        return


async def follow_config(config: CoreConfig) -> None:
    """Publish a successor of the global registry for *config*'s servers.

    For keys saved after boot, which turn servers on or off: one newly on is
    connected and frozen as at boot, one now off is dropped, and the rest keep
    their snapshots. Without it a server the boot turned off for a missing key
    stays missing from every session until a restart. A built-in remote one
    that fails, or awaits a credential, is recorded as boot records it and
    healed in the background (``heal_down_servers``), so it comes up when it
    answers without a restart or another save.

    A server whose declaration changed (an address, a header, ``relay``) is
    connected again under the new one, and publishing the successor is what
    has every workspace resolve again, which rewrites the relay grants to the
    new address; its old snapshot is never kept under the new declaration.
    """
    current = get_global_registry()
    if current is None:
        return
    enabled = [s for s in config.mcp.servers if s.enabled]
    on = {s.name for s in enabled}
    known = (
        set(current.connectors)
        | set(current.failed_builtin_remote)
        | set(current.awaiting_credential)
    )
    added = [s for s in enabled if s.name not in known]
    redeclared = [
        s for s in enabled
        if s.name in current.connectors and current.connectors[s.name].config != s
    ]
    if not added and not redeclared and known <= on:
        return
    connect = [*added, *redeclared]
    fresh = MCPRegistry(config.model_copy(update={"mcp": config.mcp.model_copy(update={"servers": connect})}))
    if connect:
        await fresh.connect_all()
        await fresh.freeze()
    # Re-read after the awaits: a heal may have published a successor meanwhile.
    current = get_global_registry() or current
    stale = {s.name for s in redeclared}
    connectors = {
        **{k: v for k, v in current.connectors.items() if k not in stale},
        **fresh.connectors,
    }
    successor = MCPRegistry(config)
    successor.connectors = {s.name: connectors[s.name] for s in enabled if s.name in connectors}
    successor.failed_builtin_remote = {
        k: v for k, v in current.failed_builtin_remote.items() if k in on
    }
    successor.awaiting_credential = {
        k: v for k, v in current.awaiting_credential.items() if k in on
    }
    for name, reason in fresh.failed_builtin_remote.items():
        successor.failed_builtin_remote[name] = reason
        successor.awaiting_credential.pop(name, None)
    for name, reason in fresh.awaiting_credential.items():
        successor.awaiting_credential[name] = reason
        successor.failed_builtin_remote.pop(name, None)
    successor._frozen = True
    set_global_registry(successor)
    if fresh.failed_builtin_remote or fresh.awaiting_credential:
        heal_down_servers()
    logger.info(
        "MCP servers follow the saved keys",
        added=sorted(set(fresh.connectors) - stale),
        redeclared=sorted(stale & set(fresh.connectors)),
        failed=sorted({s.name for s in connect} - set(fresh.connectors)),
        dropped=sorted(known - on),
    )
