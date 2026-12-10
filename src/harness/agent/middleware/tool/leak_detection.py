"""Leak detection middleware — redacts known secret values from tool outputs.

Discovers secret env var names from MCP server config and resolves their
values from os.environ. Scans ToolMessage.content for exact occurrences
and redacts before they reach the LLM context.

"""

import os
import re
from collections.abc import Awaitable, Callable, Mapping

import structlog
from langchain.agents.middleware import AgentMiddleware
from langchain_core.messages import ToolMessage

logger = structlog.get_logger(__name__)

# Env var names that are injected into the sandbox but are NOT secrets
_NON_SECRET_KEYS = frozenset({
    "GIT_AUTHOR_NAME",
    "GIT_AUTHOR_EMAIL",
    "GIT_COMMITTER_NAME",
    "GIT_COMMITTER_EMAIL",
})


def tool_call_id(request: object) -> str | None:
    call = getattr(request, "tool_call", None)
    return call.get("id") if isinstance(call, dict) else None


class LeakDetectionMiddleware(AgentMiddleware):
    """Scans tool outputs for known secret values and redacts them.

    Discovers secrets from MCP server config env declarations. Matches
    exact values of secrets actually accessible to the agent (sandbox
    env vars like FMP_API_KEY, GITHUB_TOKEN, etc.).
    """

    # Matches sandbox access tokens (gxsa_...) and refresh tokens (gxsr_...)
    _SANDBOX_TOKEN_RE = re.compile(r"gxs[ar]_[A-Za-z0-9_.\-]+")
    # Matches Claude Code setup tokens (sk-ant-oat01-...), the shape the CLI
    # signs in with, wherever a tool printed one: a token file on the user's
    # own computer is readable by any command there.
    _SETUP_TOKEN_RE = re.compile(r"sk-ant-oat\d+-[A-Za-z0-9_-]+")

    def __init__(
        self,
        mcp_servers: list | None = None,
        vault_secrets: dict[str, str] | None = None,
        vault_refresh: Callable[[], Awaitable[Mapping[str, str] | None]] | None = None,
    ) -> None:
        """Initialize by extracting secret values from MCP server config.

        Args:
            mcp_servers: List of MCPServerConfig objects. Each server's
                env dict is scanned for ${VAR} placeholders, which are
                resolved from os.environ to get the actual secret values.
            vault_secrets: The owner's whole vault (name→value), which every
                workspace on their computers can read. Merged into the
                redaction list alongside MCP secrets.
            vault_refresh: Called after each tool call; answers the vault
                again when it changed since it was last read, else None. A
                secret saved mid-turn (``la vault request``) is then redacted
                from the next output that prints it.
        """
        secrets: dict[str, str] = {}

        from harness.core.mcp_sanitize import (
            iter_arg_credentials,
            looks_like_secret,
        )

        for server in mcp_servers or []:
            if not server.enabled:
                continue
            for key, value in (server.env or {}).items():
                if key in _NON_SECRET_KEYS:
                    continue
                # Resolve ${VAR} placeholders to get actual values
                if isinstance(value, str) and value.startswith("${") and value.endswith("}"):
                    var_name = value[2:-1]
                    resolved = os.environ.get(var_name)
                    if resolved and len(resolved) >= 8:
                        secrets[key] = resolved
                elif isinstance(value, str) and len(value) >= 8:
                    # Literal value (not a placeholder)
                    secrets[key] = value
            # Headers carry credentials the same way env does, but also plain
            # protocol config ("application/json") that tool output quotes all
            # the time — so unlike env, only credential-looking literals join.
            # ${...} refs resolve elsewhere (vault covers their values).
            for key, value in (getattr(server, "headers", None) or {}).items():
                if not isinstance(value, str) or value.startswith("${"):
                    continue
                if len(value) >= 8 and looks_like_secret(key, value):
                    secrets[f"{server.name}:{key}"] = value
            # stdio args: only values a flag names as credentials — arg lists
            # are full of paths/URLs the opaque-value heuristic misreads.
            for key, value in iter_arg_credentials(
                getattr(server, "args", None)
            ):
                if len(value) >= 8:
                    secrets[f"{server.name}:{key}"] = value

        self._fixed = secrets
        #: Every vault value read this turn, value to name.
        self._vault: dict[str, str] = {}
        self._vault_refresh = vault_refresh
        self._refreshed_for: str | None = None
        self._merge_vault(vault_secrets or {})

        if self._secrets:
            logger.debug(
                "LeakDetectionMiddleware initialized",
                secret_count=len(self._secrets),
                names=[name for name, _ in self._secrets],
            )

    def redact(self, content: str | None) -> str | None:
        """Public secret-scrub for non-content surfaces (e.g. provenance snippets).

        Provenance fingerprints the raw tool result/artifact, which never passes
        through ``_scan`` (that only touches ToolMessage.content), so the same
        redaction is applied to snippets before they are persisted or streamed.
        """
        if not isinstance(content, str) or not content:
            return content
        return self._scan(content)

    def _merge_vault(self, vault: Mapping[str, str]) -> None:
        """Add the owner's vault secrets (user-provided API keys, one vault for
        all of their workspaces). A value read before stays redacted: a
        deleted or replaced secret can still sit in a file this turn wrote.
        Same >=8 threshold as MCP secrets to avoid false-positive redaction."""
        for name, value in vault.items():
            if value and len(value) >= 8:
                self._vault[value] = name
        secrets = [*self._fixed.items(), *((name, value) for value, name in self._vault.items())]
        # Sort by value length descending so longer matches replace first
        self._secrets = sorted(secrets, key=lambda kv: len(kv[1]), reverse=True)

    def _scan(self, content: str) -> str:
        for name, value in self._secrets:
            if value in content:
                logger.warning("Leak detected in tool output", secret_name=name)
                content = content.replace(value, f"[REDACTED:{name}]")
        # Pattern-based redaction for prefixed sandbox tokens (catches refreshed tokens)
        content = self._SANDBOX_TOKEN_RE.sub("[REDACTED:SANDBOX_TOKEN]", content)
        content = self._SETUP_TOKEN_RE.sub("[REDACTED:CLAUDE_SETUP_TOKEN]", content)
        return content

    def wrap_tool_call(self, request, handler):
        result = handler(request)
        if isinstance(result, ToolMessage) and isinstance(result.content, str):
            result.content = self._scan(result.content)
        return result

    async def refresh(self, call_id: str | None = None) -> None:
        """Read the vault again if it changed since it was last read. Provenance
        sits inside this middleware and redacts a result's snippets before this
        one sees it, so it calls this first; naming the call keeps one tool call
        to one read."""
        if self._vault_refresh is None or (call_id is not None and call_id == self._refreshed_for):
            return
        self._refreshed_for = call_id
        try:
            fresh = await self._vault_refresh()
        except Exception:
            logger.warning("Vault refresh for leak detection failed", exc_info=True)
            return
        if fresh is not None:
            self._merge_vault(fresh)

    async def awrap_tool_call(self, request, handler):
        result = await handler(request)
        await self.refresh(tool_call_id(request))
        if isinstance(result, ToolMessage) and isinstance(result.content, str):
            result.content = self._scan(result.content)
        return result
