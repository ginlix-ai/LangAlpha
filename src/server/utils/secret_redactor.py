"""Secret redactor — redacts known secret values from user-facing content.

Used by file viewer and download endpoints to prevent API key leakage
when agents write secrets to files in the sandbox.

Resolution logic mirrors LeakDetectionMiddleware.__init__ in
src/harness/agent/middleware/tool/leak_detection.py.
"""

import os
import re
from collections.abc import Iterable

import structlog

from src.utils.error_text import CAPABILITY_PATH_RE

logger = structlog.get_logger(__name__)

# Env var names injected into sandbox that are NOT secrets
_NON_SECRET_KEYS = frozenset({
    "GIT_AUTHOR_NAME",
    "GIT_AUTHOR_EMAIL",
    "GIT_COMMITTER_NAME",
    "GIT_COMMITTER_EMAIL",
})

# Matches sandbox access tokens (gxsa_...) and refresh tokens (gxsr_...)
_SANDBOX_TOKEN_RE = re.compile(r"gxs[ar]_[A-Za-z0-9_.\-]+")
# Matches Claude Code setup tokens (sk-ant-oat01-...), as LeakDetectionMiddleware does.
_SETUP_TOKEN_RE = re.compile(r"sk-ant-oat\d+-[A-Za-z0-9_-]+")


class SecretRedactor:
    """Resolves secret values from MCP config and provides redaction methods."""

    def __init__(self) -> None:
        from src.config.tool_settings import _get_agent_config_dict

        secrets: dict[str, str] = {}

        agent_config = _get_agent_config_dict()
        mcp_config = agent_config.get("mcp", {})
        for server in mcp_config.get("servers", []):
            if not server.get("enabled", True):
                continue
            for key, value in (server.get("env") or {}).items():
                if key in _NON_SECRET_KEYS:
                    continue
                if isinstance(value, str) and value.startswith("${") and value.endswith("}"):
                    var_name = value[2:-1]
                    resolved = os.environ.get(var_name)
                    if resolved and len(resolved) >= 8:
                        secrets[key] = resolved
                elif isinstance(value, str) and len(value) >= 8:
                    secrets[key] = value

        self._secrets = list(secrets.items())

        if self._secrets:
            logger.info(
                "SecretRedactor initialized",
                secret_count=len(self._secrets),
                names=[name for name, _ in self._secrets],
            )

    def _known(self, vault_secrets: dict[str, str] | None) -> list[tuple[str, str]]:
        """Both sources' secrets, the longest first, each value once."""
        names: dict[str, str] = {}
        for name, value in [*self._secrets, *(vault_secrets or {}).items()]:
            if value and len(value) >= 8:
                names.setdefault(value, name)
        return sorted(((name, v) for v, name in names.items()), key=lambda kv: len(kv[1]), reverse=True)

    def redact(
        self, text: str, vault_secrets: dict[str, str] | None = None,
    ) -> str:
        """Replace known secret values with [REDACTED:KEY_NAME].

        Args:
            text: Content to scan.
            vault_secrets: The owner's vault secrets ({name: value}).
                Merged into the scan alongside global MCP secrets.
        """
        return _replaced(text, _secret_spans(text, self._known(vault_secrets)))

    def redact_excerpt(self, text: str, vault_secrets: dict[str, str]) -> str:
        """``redact`` for a piece of a text still being written. Either end may
        cut a secret, which no whole value matches, so what is left of one
        there is dropped, with any whole one it overlaps, most of which would
        be left. Runs on the event loop, so its work must stay bounded."""
        # A character cut in two decodes as this, and would hide the start of
        # a secret before it.
        text = text.strip("\ufffd")
        secrets = self._known(vault_secrets)
        end = min((_partial_at(text, v) for _, v in secrets), default=len(text))
        backwards = text[::-1]
        start = len(text) - min((_partial_at(backwards, v[::-1]) for _, v in secrets), default=len(text))
        spans = _secret_spans(text, secrets)
        for first, last, _ in spans:
            start = last if first < start < last else start
            end = first if first < end < last else end
        inside = [(first - start, last - start, name) for first, last, name in spans if start <= first and last <= end]
        return _replaced(text[start:end], inside)

    def redact_bytes(
        self, data: bytes, encoding: str = "utf-8",
        vault_secrets: dict[str, str] | None = None,
    ) -> bytes:
        """Decode bytes, redact secrets, re-encode.

        On a decode failure, fall back to latin-1 — it maps every byte 0–255 to
        a codepoint and round-trips losslessly, so a secret written into a
        non-UTF-8 body is still scrubbed without corrupting binary content (only
        the secret's own byte-run is replaced). Wide (UTF-16) encodings of a
        secret are not caught.
        """
        try:
            text = data.decode(encoding)
            return self.redact(text, vault_secrets=vault_secrets).encode(encoding)
        except (UnicodeDecodeError, LookupError):
            text = data.decode("latin-1")
            return self.redact(text, vault_secrets=vault_secrets).encode("latin-1")


#: The least of a cut secret worth dropping: a shorter piece gives nothing
#: away, and ordinary text often ends with one.
_CUT_MIN = 4


def _replaced(text: str, spans: list[tuple[int, int, str]]) -> str:
    """``text`` with each span as its secret's name, and without the tokens
    their shape tells."""
    kept, at = [], 0
    for start, end, name in spans:
        kept += (text[at:start], f"[REDACTED:{name}]")
        at = end
    text = "".join(kept) + text[at:]
    text = _SANDBOX_TOKEN_RE.sub("[REDACTED:SANDBOX_TOKEN]", text)
    return _SETUP_TOKEN_RE.sub("[REDACTED:CLAUDE_SETUP_TOKEN]", text)


def _secret_spans(text: str, secrets: list[tuple[str, str]]) -> list[tuple[int, int, str]]:
    """Where ``text`` holds a secret, in order, those that overlap as one span
    under the first's name: replacing one alone would leave the rest of the
    other showing. ``secrets`` are the longest first."""
    found: list[tuple[int, int, str]] = []
    backwards = ""
    for name, value in secrets:
        end = 0
        while (start := text.find(value, end)) != -1:
            backwards = backwards or text[::-1]
            size, reach, end = len(value), start, start + len(value)
            # One that repeats within itself: on to the last that starts
            # inside this one, so a long run takes steps of its length. Sought
            # backwards, since ``rfind`` alone is slow on repeated text.
            while (at := backwards.find(value[::-1], max(len(text) - end - size + 1, 0), len(text) - reach - 1)) != -1:
                reach = len(text) - at - size
                end = reach + size
            found.append((start, end, name))
    spans: list[tuple[int, int, str]] = []
    for start, end, name in sorted(found, key=lambda span: span[0]):
        if spans and start < spans[-1][1]:
            spans[-1] = (spans[-1][0], max(end, spans[-1][1]), spans[-1][2])
        else:
            spans.append((start, end, name))
    return spans


def _partial_at(text: str, value: str) -> int:
    """Where ``text`` starts to end with the start of ``value``, its length
    where it does not. The whole of ``value`` is no part of it."""
    at = text.find(value[:_CUT_MIN], max(len(text) - len(value) + 1, 0))
    while at != -1:
        if value.startswith(text[at:]):
            return at
        at = text.find(value[:_CUT_MIN], at + 1)
    return len(text)


_instance: SecretRedactor | None = None


def get_redactor() -> SecretRedactor:
    """Lazy singleton — initialized on first call."""
    global _instance
    if _instance is None:
        _instance = SecretRedactor()
    return _instance


# Paths that are their own credential, as web/src/lib/sentry.ts names them: a
# public share, a file or artifact grant, a share-link code, a helper's
# pairing, and a share page (`/s/`, `/a/` at the root of a path). The first
# pattern is shared with the request logs (``utils.error_text``).
_SHARE_PAGE_RE = re.compile(r"(^|[\s\"'(=])((?:https?://[^/\s\"']+)?/[sa]/)[^/?#\s\"'()<>]+")


def redact_capability_paths(text: str) -> str:
    """The credential segment of a capability URL out of text the service wrote
    itself (an error's message), which a credential scrub does not recognize."""
    text = _SHARE_PAGE_RE.sub(r"\1\2[redacted]", text)
    return CAPABILITY_PATH_RE.sub(r"\1[redacted]", text)


def scrub_outbound_text(text: str, vault_secrets: dict[str, str] | None = None) -> str:
    """Credential shapes, and the values of this deployment's own secrets, out
    of text that leaves for a third party (Sentry, LangSmith, the team's
    Slack). ``vault_secrets`` adds the values of the user the text is about
    (``get_vault_secrets_for_redaction``), which no pattern recognizes."""
    from src.utils.error_text import sanitize_error_text

    return get_redactor().redact(sanitize_error_text(text), vault_secrets=vault_secrets)


async def get_vault_secrets_for_redaction(user_id: str) -> dict[str, str]:
    """The owner's redactable secret set: their whole vault plus
    credential-looking inline connector literals.

    Takes the owner the caller already resolved instead of re-reading the
    workspace: a workspace deleted mid-request names no owner, and reading that
    as "no secrets" would serve the file unredacted. The whole vault counts,
    since every workspace of the user can read every secret.

    Always reads the DB, never a live session's cached copy: that cache is
    process-local and written once at upload, so a rotation handled by another
    worker leaves this process holding the RETIRED value, which would scrub the
    dead secret and pass the live one through in cleartext. A failed read
    propagates: an empty dict means the owner has no secrets, never "the
    lookup failed". Callers serve file bytes on this answer, some of them on
    routes whose only credential is the URL.
    """
    from src.server.database.user_vault_secrets import get_user_secrets_decrypted

    if not user_id:
        raise ValueError("Redacting a workspace file needs its owner")
    literals = await _connector_secret_literals(str(user_id))
    vault = await get_user_secrets_decrypted(str(user_id))
    return {**literals, **vault}


async def get_vault_secrets_of(people: Iterable[str]) -> dict[str, str]:
    """``get_vault_secrets_for_redaction`` for several people at once. Two
    people's secrets may share a name, and both values are kept, the second
    under its name with a mark."""
    secrets: dict[str, str] = {}
    for person in sorted(set(people)):
        for name, value in (await get_vault_secrets_for_redaction(person)).items():
            while secrets.get(name, value) != value:
                name += "'"
            secrets[name] = value
    return secrets


async def _connector_secret_literals(user_id: str) -> dict[str, str]:
    """Inline env/header/arg literals from the user's plugins that read as
    credentials.

    The sanctioned home for these values is a ``${vault:NAME}`` ref, but the
    API accepts plain literals too, and a literal the platform delivers into
    every inheriting workspace deserves the same scrubbing a vault value gets.
    Collection is over-broad on rows (disabled included, as a credential on a
    disabled row is still a credential) and narrow on values:
    ``looks_like_secret`` keeps ordinary config (``application/json``,
    ``LOG_LEVEL=ERROR``) from being redacted out of served files.
    """
    from harness.core.mcp_sanitize import (
        VAULT_REF_RE,
        iter_arg_credentials,
        looks_like_secret,
    )
    from src.server.database.mcp_servers import list_catalog_servers

    def _collect(server: str, mapping, out: dict[str, str]) -> None:
        for key, value in (mapping or {}).items():
            if not isinstance(value, str) or key in _NON_SECRET_KEYS:
                continue
            # A value carrying a ref resolves to a vault value the scan already
            # covers, and the text around it is a template (``Bearer ``), not
            # a credential; ``search`` is the verdict vault extraction reaches.
            if VAULT_REF_RE.search(value):
                continue
            if len(value) < 8 or not looks_like_secret(key, value):
                continue
            out[f"mcp:{server}:{key}"] = value

    def _collect_args(server: str, args, out: dict[str, str]) -> None:
        for key, value in iter_arg_credentials(args):
            if len(value) >= 8:
                out[f"mcp:{server}:{key}"] = value

    entries = [
        (row.get("name") or "", row.get("env"), row.get("headers"), row.get("args"))
        for row in await list_catalog_servers(user_id)
    ]

    literals: dict[str, str] = {}
    for server, env, headers, args in entries:
        _collect(server, env, literals)
        _collect(server, headers, literals)
        _collect_args(server, args, literals)
    return literals
