"""Sanitization helpers for untrusted (user-configured) MCP server schemas.

Untrusted MCP servers (``source`` ``"user"``) report
arbitrary tool names, parameter names, and descriptions. That text reaches
generated Python code (docstrings, wrapper modules) and the system prompt, so
it is hostile input. These helpers bound identifiers and text before either
boundary.

The ``${vault:NAME}`` reference regex is defined here ONCE
(``VAULT_REF_RE``) and imported by every lane that resolves or validates
vault references — the generated client, the API validator, and the resolver
must agree on the exact syntax.
"""

from __future__ import annotations

import keyword
import re
from dataclasses import dataclass, field

# ---------------------------------------------------------------------------
# Vault reference syntax — the single source of truth.
# ---------------------------------------------------------------------------
# A vault reference looks like ``${vault:SECRET_NAME}``. Only this exact form
# resolves for workspace servers; a bare ``${VAR}`` is intentionally NOT a
# vault reference, so a user cannot name ``${INTERNAL_SERVICE_TOKEN}`` and have
# it resolve from anything. Secret names follow the same identifier shape the
# vault API enforces.
VAULT_REF_RE = re.compile(r"\$\{vault:([A-Za-z_][A-Za-z0-9_]{0,127})\}")

# Default bounds for untrusted tool text entering docstrings / docs / prompt.
DEFAULT_TOOL_TEXT_MAX_LEN = 2048

# An env/header literal reads as a credential when its key name does, or the
# value is a long opaque token. Every lane that must separate credentials from
# ordinary config (import-time vault extraction, output redaction) shares this
# ONE heuristic so a value one lane vaults is never a value another serves.
_SECRET_KEY_RE = re.compile(
    r"(?i)(secret|token|password|passwd|pwd|apikey|api[_-]?key|access[_-]?key|"
    r"authorization|auth|bearer|credential|cred|private[_-]?key|\bpat\b|\bkey\b)"
)
_OPAQUE_TOKEN_MIN_LEN = 20


def looks_like_secret(key: str, value: str) -> bool:
    """Heuristic: is this env/header literal a credential rather than config?"""
    if _SECRET_KEY_RE.search(key or ""):
        return True
    v = value or ""
    return len(v) >= _OPAQUE_TOKEN_MIN_LEN and " " not in v and not v.isdigit()


# A placeholder is the other half of the same question: ``<your-api-key>`` is
# what a vendor's docs print where the key goes, so the same spelling in two
# servers is two blanks rather than one shared credential. Mirrored by
# ``isPlaceholder`` in
# web/src/pages/ChatAgent/components/mcp/mcpImportPlaceholders.ts, which offers
# the user a field per server before the blob is sent.
_PLACEHOLDER_ANGLE_RE = re.compile(r"^<[^<>]{1,80}>\Z")
# Hint words that read as a stand-in wherever they sit in the value:
# ``your-api-key``, ``REPLACE_ME``, ``paste-token-here``.
_PLACEHOLDER_HINT_RE = re.compile(
    r"(?i)\b(your[-_ ]?|replace[-_ ]?me|change[-_ ]?me|todo|placeholder|"
    r"insert[-_ ]|paste[-_ ])"
)
# Words that only read as a stand-in when they are the whole value. ``xxx`` is a
# blank; ``sk-live-xxxx9f8e`` is a key.
_PLACEHOLDER_ALONE_RE = re.compile(r"(?i)^(x{3,}|example)\Z")
_PLACEHOLDER_MAX_LEN = 64


def looks_like_placeholder(value: str) -> bool:
    """Heuristic: is this literal a blank the user still has to fill in?"""
    v = (value or "").strip()
    if not v:
        return False
    if _PLACEHOLDER_ANGLE_RE.match(v):
        return True
    return len(v) <= _PLACEHOLDER_MAX_LEN and bool(
        _PLACEHOLDER_ALONE_RE.match(v) or _PLACEHOLDER_HINT_RE.search(v)
    )


def iter_arg_flag_pairs(args) -> "list[tuple[int, str, str]]":
    """``(value_index, flag, value)`` for space-separated ``--token VALUE`` pairs.

    The one arg shape every lane agrees on, and the reason it is here rather
    than inlined three times: vault extraction and the export scrub have to
    rewrite the value, so they need its index, while output redaction only
    needs the pair — but all three must reach the same verdict or one lane
    serves a value another vaulted.

    Key-signal only, deliberately: the element after a flag is usually a path,
    a port, or a URL, and the opaque-value heuristic reads plenty of those as
    credentials. The flag naming itself is the only signal narrow enough to act
    on, so a bare positional secret is accepted as missed.
    """
    found: list[tuple[int, str, str]] = []
    prev_flag = ""
    for i, arg in enumerate(args or []):
        if not isinstance(arg, str):
            prev_flag = ""
            continue
        if arg.startswith("-"):
            flag, sep, _ = arg.partition("=")
            prev_flag = flag if not sep else ""
            continue
        if (
            prev_flag
            and _SECRET_KEY_RE.search(prev_flag)
            and not VAULT_REF_RE.search(arg)
        ):
            found.append((i, prev_flag.lstrip("-"), arg))
        prev_flag = ""
    return found


def iter_arg_credentials(args) -> "list[tuple[str, str]]":
    """Credential literals in a stdio arg list: ``--token=X`` and ``--token X``.

    Key-signal only — no opaque-value fallback: arg lists are full of paths and
    URLs that the value heuristic reads as secrets, and the redaction lanes
    consuming this would scrub ordinary arguments out of served files. A bare
    positional secret with no flag naming it is accepted as missed.
    """
    found: list[tuple[str, str]] = []
    for arg in args or []:
        if not isinstance(arg, str) or not arg.startswith("-"):
            continue
        flag, sep, val = arg.partition("=")
        if (
            sep
            and val
            and not VAULT_REF_RE.search(val)
            and _SECRET_KEY_RE.search(flag)
        ):
            found.append((flag.lstrip("-"), val))
    found.extend((flag, val) for _, flag, val in iter_arg_flag_pairs(args))
    return found


@dataclass(frozen=True)
class SanitizedToolSet:
    """Result of sanitizing one server's tool list.

    ``kept`` preserves input order; ``skipped`` records ``(original_name,
    reason)`` so callers can surface "N tools skipped: reasons".
    """

    kept: list = field(default_factory=list)
    skipped: list[tuple[str, str]] = field(default_factory=list)


def vault_refs(value: str) -> list[str]:
    """Return the vault secret names referenced in ``value`` (may be empty)."""
    return VAULT_REF_RE.findall(value or "")


def compact_data_shape(output_schema: object) -> str:
    """Describe just the first level of an envelope's data, omitting plain lists."""
    props = output_schema.get("properties") if isinstance(output_schema, dict) else None
    data = props.get("data") if isinstance(props, dict) else None
    if not isinstance(data, dict):
        return ""
    variants = data.get("anyOf", [data])
    if not isinstance(variants, list) or not 1 <= len(variants) <= 2:
        return ""
    shapes = []
    for variant in variants:
        if not isinstance(variant, dict):
            return ""
        if variant.get("type") == "array":
            shapes.append("list")
        elif variant.get("type") == "object":
            fields = variant.get("properties", {})
            if not isinstance(fields, dict):
                return ""
            if not fields:
                shapes.append("record")
            elif len(fields) <= 8 and all(
                isinstance(k, str) and re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]{0,39}", k) for k in fields
            ):
                shapes.append("{" + ", ".join(fields) + "}")
            else:
                return ""
        else:
            return ""
    hint = " | ".join(dict.fromkeys(shapes))
    return hint if hint != "list" and len(hint) <= 128 else ""


def read_only_hint(tool: object) -> bool:
    """Only for documentation. Server annotations never grant permission."""
    annotations = getattr(tool, "annotations", None)
    return (
        getattr(annotations, "read_only_hint", None) is True
        and getattr(annotations, "destructive_hint", None) in (None, False)
    )


def app_only(meta: object) -> bool:
    """Whether a tool's ``_meta`` keeps it for the server's own MCP App.

    Such a tool is a page's plumbing (saving its state, say), and the MCP Apps
    spec has a host leave it out of what the agent is given. A tool that says
    nothing is for both.
    """
    ui = meta.get("ui") if isinstance(meta, dict) else None
    visibility = ui.get("visibility") if isinstance(ui, dict) else None
    return isinstance(visibility, list) and "model" not in visibility


def is_untrusted_server(server) -> bool:
    """True for every server that is not a built-in.

    The single definition of the trust-boundary predicate. Only a built-in (no
    ``source`` attr, or ``'builtin'``) is trusted, so a source this code does
    not know, such as the retired ``'workspace'`` tier, fails closed rather
    than inheriting the sandbox's environment. Named for the property that
    matters, so a caller asks about trust rather than about which tier a
    server came from.
    """
    return getattr(server, "source", "builtin") != "builtin"


def discovery_should_use_secrets(server) -> bool:
    """Whether tool discovery should resolve vault secrets for a server.

    The stored ``discovery_uses_secrets`` flag wins when set. Beyond that, a
    workspace ``sse``/``http`` server whose headers reference a vault secret is
    authenticated: it needs that header even to ``tools/list``, and the
    credential goes to the user's own URL (no untrusted-subprocess concern), so
    discovery resolves secrets for it automatically. Stdio servers keep the
    secret-less default — there the flag guards an untrusted subprocess.
    """
    if bool(getattr(server, "discovery_uses_secrets", False)):
        return True
    if is_untrusted_server(server) and getattr(server, "transport", None) in ("sse", "http"):
        headers = getattr(server, "headers", {}) or {}
        return any(VAULT_REF_RE.search(str(v)) for v in headers.values())
    return False


def discovery_affecting_payload(server, *, include_identity: bool = False) -> dict:
    """Canonical view of the config that changes a server's ``tools/list`` result
    or its generated client — the single source of truth for both the per-server
    discovery-cache key and the workspace asset-upload hash, so the two can never
    silently disagree.

    Includes transport/command/args/url, the EFFECTIVE secret-less-discovery
    decision, and the FULL env/header maps. The stored env/header/url values are
    ``${vault:NAME}`` reference strings or non-secret literals (e.g.
    ``MODE=prod``) — never a resolved secret, which exists only in the sandbox
    vault file at runtime — so a literal edit (``prod`` -> ``staging``) and a
    vault-ref retarget (``${vault:OLD}`` -> ``${vault:NEW}``) both correctly
    churn the hash. ``include_identity`` adds ``name`` + ``enabled`` for the
    whole-workspace upload hash; the per-server discovery key omits them (it is
    keyed by name already and reuses its cache across an enable/disable toggle).
    """
    env = dict(getattr(server, "env", {}) or {})
    headers = dict(getattr(server, "headers", {}) or {})
    payload: dict = {
        "transport": getattr(server, "transport", None),
        "command": getattr(server, "command", None),
        "args": list(getattr(server, "args", []) or []),
        "url": getattr(server, "url", None),
        "discovery_uses_secrets": discovery_should_use_secrets(server),
        "env": {k: env[k] for k in sorted(env)},
        "headers": {k: headers[k] for k in sorted(headers)},
    }
    # An organization connector's revision moves when its admin edits the
    # credential, which the url and headers here cannot show. Written only
    # when set, so every other server's payload is unchanged.
    if revision := getattr(server, "org_revision", None):
        payload["org_revision"] = revision
    if include_identity:
        payload["name"] = getattr(server, "name", None)
        payload["enabled"] = bool(getattr(server, "enabled", True))
    return payload


def sanitize_tool_name(name: str) -> str | None:
    """Coerce a tool name into a legal, non-keyword Python identifier.

    Returns the sanitized identifier, or ``None`` when the name cannot be
    salvaged (empty, or all characters illegal). The transformation matches the
    historical ``foo-bar``/``foo.bar`` -> ``foo_bar`` rewrite but is applied to
    every illegal character, so two distinct inputs CAN collapse to the same
    identifier — callers must run collision detection (see
    :func:`sanitize_tool_set`).
    """
    if not name:
        return None
    # Replace every character that is not a valid identifier char with "_".
    candidate = re.sub(r"[^0-9A-Za-z_]", "_", name)
    # A leading digit is illegal; prefix to make it valid.
    if candidate and candidate[0].isdigit():
        candidate = f"_{candidate}"
    if not candidate or candidate == "_" * len(candidate):
        return None
    if not candidate.isidentifier():
        return None
    # Python forbids assigning __debug__. The generated module needs its
    # dispatcher to stay its own even if a server uses the same name, and
    # every dunder (its missing-name hook, __file__, __name__, __builtins__)
    # to stay the module's.
    if (
        candidate == "_call_mcp_tool"
        or (candidate.startswith("__") and candidate.endswith("__"))
        or keyword.iskeyword(candidate)
        or keyword.issoftkeyword(candidate)
    ):
        candidate = f"{candidate}_"
    return candidate


def wrapper_name(name: str) -> str:
    """Map an MCP tool name to a wrapper function name.

    Uses the shared identifier sanitizer; falls back to a stable placeholder so
    codegen and overlay selection agree even on the fallback name.
    """
    return sanitize_tool_name(name) or "_invalid_tool"


def unsalvageable_required_params(input_schema) -> list[str]:
    """Required wire params whose name can never become a Python identifier.

    Codegen drops such a param from the wrapper signature, so a tool that
    REQUIRES one can never be called correctly — discovery drops the whole tool
    instead of advertising it healthy. Name COLLISIONS are deliberately not
    counted: two params that sanitize to the same identifier are salvageable
    (codegen de-duplicates them) and the tool stays callable.
    """
    if not isinstance(input_schema, dict):
        return []
    properties = input_schema.get("properties")
    required = input_schema.get("required")
    if not isinstance(properties, dict) or not isinstance(required, list):
        return []
    return [
        name
        for name in required
        if isinstance(name, str)
        and name in properties
        and sanitize_tool_name(name) is None
    ]


def sanitize_tool_text(text: str | None, max_len: int = DEFAULT_TOOL_TEXT_MAX_LEN) -> str:
    """Make untrusted text safe to embed inside a triple-quoted docstring.

    Neutralizes triple-quote breakouts, escapes trailing backslashes that would
    eat the closing quotes, strips control characters, and length-caps. The
    result is plain data — it cannot terminate the docstring early or smuggle
    code past the wrapper. Total over untrusted input: a non-string (a hostile
    schema can put a number or a dict where a description belongs) collapses to
    "" instead of raising mid-codegen.
    """
    # Escape real backslashes before neutralizing quote runs. Markdown has
    # no surrounding Python string literal, so it must keep them verbatim.
    if not isinstance(text, str):
        return ""
    return sanitize_tool_markdown(text.replace("\\", "\\\\"), max_len)


def sanitize_tool_markdown(
    text: str | None, max_len: int = DEFAULT_TOOL_TEXT_MAX_LEN
) -> str:
    """Bound untrusted documentation without changing Python literal values."""
    if not isinstance(text, str) or not text:
        return ""
    # Strip control chars except tab/newline (which docstrings tolerate).
    cleaned = "".join(
        ch for ch in text if ch in ("\t", "\n") or (ord(ch) >= 32 and ord(ch) != 127)
    )
    cleaned = cleaned.replace('"""', '\\"\\"\\"').replace("'''", "\\'\\'\\'")
    if len(cleaned) > max_len:
        cleaned = cleaned[:max_len] + "…(truncated)"
    return cleaned


def sanitize_tool_set(tools: list) -> SanitizedToolSet:
    """Validate + de-collide a server's tool names.

    Each tool is expected to expose a ``.name`` attribute (``MCPToolInfo``).
    Tools whose name cannot be made a legal identifier are skipped with a
    reason; tools whose sanitized name collides with an already-kept tool are
    skipped (the first occurrence wins, deterministically).
    """
    result = SanitizedToolSet()
    seen: set[str] = set()
    for tool in tools:
        original = getattr(tool, "name", "") or ""
        sanitized = sanitize_tool_name(original)
        if sanitized is None:
            result.skipped.append((original, "name is not a valid Python identifier"))
            continue
        if sanitized in seen:
            result.skipped.append(
                (original, f"sanitized name {sanitized!r} collides with another tool")
            )
            continue
        seen.add(sanitized)
        result.kept.append(tool)
    return result


def selected_tools(tools: list, *, untrusted: bool) -> list:
    """Descriptors that supply the callable wrappers, in discovery order.

    An untrusted module keeps the first name after sanitization. For
    built-ins Python binds the last definition the generator can emit.
    """
    candidates = sanitize_tool_set(tools).kept if untrusted else tools
    selected = {}
    for tool in candidates:
        if not unsalvageable_required_params(tool.input_schema):
            selected[wrapper_name(tool.name)] = tool
    return list(selected.values())
