"""Credential scrubbing for error text that is shown, logged or kept.

``redact_url_credentials`` is also what the request logs and spans use
(``observability.private_query``), so a URL loses the same credentials in
every record that keeps one; it stays stdlib-only for the logging setup.
"""

import re
from urllib.parse import unquote_plus


# httpx includes request URLs in some exception messages. Strip basic-auth
# userinfo before those messages reach clients or durable conversation rows.
# Any scheme, not just http(s): the exceptions most likely to carry a password
# here are the connection failures, and those quote a DSN
# (`postgresql://user:pw@host`, `redis://…`, `amqp://…`) rather than a URL.
# To the last `@` before the host, as a URL parser reads it; failing that, to
# the first `@` across a `?` or `#`, which a DSN's raw password can hold.
# The scheme is capped so a long run of scheme characters is not retried from
# every start position; no real scheme is that long.
_URL_USERINFO_RE = re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]{0,63}://)(?:[^/?#\s]*@|[^@/\s]+@)")

#: Paths that are their own credential (a public share, a file or artifact
#: grant, a share-link code, a helper's pairing): group 1 is the prefix, the
#: segment after it the credential.
CAPABILITY_PATH_RE = re.compile(
    r"(/(?:api/v1/public/shared|wsfiles/g|artifacts/g|share-links|shared-with-me|drive-pages|pairings)/)[^/?#\s\"'()<>]+"
)

#: Query parameters whose value is a credential, compared decoded and
#: lower-cased with ``-`` read as ``_``; a name holding one of
#: ``_CREDENTIAL_PARTS`` is one too (``X-Amz-Signature``, ``client_secret``).
#: ``grant`` and ``ticket`` name bearer capabilities: this app's file and
#: member grants, and a sign-in ticket.
_CREDENTIAL_NAMES = frozenset({
    "code", "state", "key", "api_key", "apikey", "sig", "auth", "jwt", "grant", "ticket",
})
_CREDENTIAL_PARTS = (
    "token", "signature", "secret", "password", "credential", "accesskey", "api_key", "apikey",
)

# A query parameter's name, after a `?` or `&` in a URL alone or in a line of
# text, and the value after its `=`, which ends at whitespace, a quote or the
# next `&`. The value runs on across a `#` or `?`: in text a raw value may
# hold either, and a name inside a credential's value is part of it.
_QUERY_NAME_RE = re.compile(r"(?<=[?&])([^=&#?\s\"'<>]+)=")
_QUERY_VALUE_RE = re.compile(r"[^&\s\"']+")

# Provider exceptions can echo request headers or key parameters. Mask the
# common credential shapes without replacing otherwise useful diagnostics.
_BEARER_TOKEN_RE = re.compile(r"(?i)\b(bearer)\s+[A-Za-z0-9._~+/=-]{8,}")
_KEY_PARAM_RE = re.compile(
    r"(?i)\b(api[-_]?key|x-api-key|authorization|access[-_]?token|client[-_]?secret)"
    r"(\s*[=:]\s*)([\"']?)[A-Za-z0-9._~+/=-]{8,}"
)
_SK_TOKEN_RE = re.compile(r"\bsk-[A-Za-z0-9_-]{8,}\b")
_GOOGLE_KEY_RE = re.compile(r"\bAIza[0-9A-Za-z_-]{16,}\b")


def is_credential_param(name: str) -> bool:
    """Whether a query parameter named ``name`` carries a credential."""
    name = unquote_plus(name).lower().replace("-", "_")
    return name in _CREDENTIAL_NAMES or any(part in name for part in _CREDENTIAL_PARTS)


def redact_url_credentials(text: str, marker: str) -> str:
    """``text`` without the userinfo of any URL in it, and with ``marker`` for
    the value of each credential query parameter; every other parameter stays
    as it was.

    Both are found in ``text`` as given and dropped together, so neither
    hides the other: a userinfo can hold the ``?`` before a credential's
    name, and a credential's value the ``@`` that ends a userinfo."""
    spans: list[tuple[int, int, str]] = []
    if "@" in text:
        spans += ((m.end(1), m.end(), "") for m in _URL_USERINFO_RE.finditer(text))
    if "=" in text:
        end = 0
        # Name by name rather than pair by pair, so a value that is not a
        # credential never hides a `?name=` inside it.
        for name in _QUERY_NAME_RE.finditer(text):
            if name.start() < end or not is_credential_param(name.group(1)):
                continue
            value = _QUERY_VALUE_RE.match(text, name.end())
            if value is not None:
                spans.append((value.start(), value.end(), marker))
                end = value.end()
    if not spans:
        return text
    parts: list[str] = []
    kept = 0
    for start, end, replacement in sorted(spans):
        if start < kept:
            # Overlapping spans go as one, under the marker if either had it.
            if replacement:
                parts[-1] = replacement
            kept = max(kept, end)
            continue
        parts += (text[kept:start], replacement)
        kept = end
    return "".join(parts) + text[kept:]


def sanitize_error_text(text: str) -> str:
    """Scrub credential-shaped values from raw exception text."""
    return redact_key_shapes(redact_url_credentials(text, "[REDACTED]"))


def redact_key_shapes(text: str) -> str:
    """``text`` with bearer tokens, key parameters and provider keys masked."""
    text = _BEARER_TOKEN_RE.sub(r"\1 [REDACTED]", text)
    text = _KEY_PARAM_RE.sub(r"\1\2\3[REDACTED]", text)
    text = _SK_TOKEN_RE.sub("[REDACTED]", text)
    return _GOOGLE_KEY_RE.sub("[REDACTED]", text)


def single_line(text: str) -> str:
    """Escape CR/LF so untrusted text cannot forge log lines.

    Provider exceptions quote response bodies verbatim, and a body the client
    influenced can carry a newline followed by a convincing fake entry.
    """
    return text.replace("\r", "\\r").replace("\n", "\\n")
