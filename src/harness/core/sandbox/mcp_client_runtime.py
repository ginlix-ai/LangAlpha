"""MCP client runtime for the sandbox.

Static: ALL per-workspace variance (server set, working dir, trace caps) is
applied by ``_apply_config_dict`` from a generated JSON epilogue that
``tool_generator.generate_mcp_client_code`` appends when composing the
uploaded ``tools/mcp_client.py`` (discovery probes get their own composed
copy at a unique path, so concurrent probes never share state). Wrapper
modules import ``_call_mcp_tool`` from here.

Runs on the sandbox's bare python3 - stdlib + httpx only, no host packages.
"""

import atexit
import collections
import contextlib
import dataclasses
import datetime
import email.utils
import fcntl
import hashlib
import json
import math
import os
import queue
import random
import re as _re
import signal
import struct
import subprocess
import sys
import termios
import threading
from typing import Any
import time
import httpx

# Global registry of MCP server processes (for stdio)
_server_processes: dict[str, subprocess.Popen] = {}
_server_locks: dict[str, threading.RLock] = {}
_call_turns: dict[tuple[str, int], threading.Semaphore] = {}
_locks_guard = threading.Lock()
_message_id_counter = 0
_message_id_lock = threading.Lock()

# Negotiated protocol state per server, published only after a spawn+negotiate
# transaction completes: {"mode": "modern"|"legacy", "version": str,
# "session_id": str|None}. Per-interpreter (each execute_code is a fresh
# process), so a silent server pays one bounded probe per interpreter.
_PROTO: dict[str, dict] = {}

# Where a 2026-era server stamps its identity on a discover result. The legacy
# handshake returns the same object under `serverInfo`, so both eras answer the
# same question and `_server_identity` reads whichever one applies.
_SERVER_INFO_META_KEY = "io.modelcontextprotocol/serverInfo"

_CLIENT_INFO = {"name": "langalpha", "version": "2.0.0"}
# Modern spec revisions this client speaks, newest first.
_MODERN_VERSIONS = ("2026-07-28",)
# Version offered on the legacy initialize fallback — the latest handshake
# revision, so pre-2026 servers negotiate the newest era they support.
_LEGACY_OFFER = "2025-11-25"
_PROBE_TIMEOUT = 10.0
# How long a freshly spawned server may take to start reading its first request.
# A handshake reply clock (_PROBE_TIMEOUT) starts only once it has: an import on
# a cold disk (a new E2B computer) or a uvx/npx fetch can keep a healthy server
# from listening for tens of seconds, and that is slowness, not silence.
_STARTUP_TIMEOUT = 60.0
# How often a handshake read re-checks whether its request is still unread.
_STARTUP_POLL_S = 0.5
_CALL_TIMEOUT = 120.0

# HTTP wall clocks, in seconds. An HTTP handshake is multi-phase, so each phase
# gets its own deadline carved from the outer budget: one clock shared across
# phases lets a hung server/discover probe hand the legacy initialize an
# already-expired deadline, and the fallback that exists for exactly that
# server can then never send its first byte.
_HTTP_EXCHANGE_BUDGET = 30.0  # a handshake or a tools/list, end to end
_HTTP_PHASE_FLOOR = 10.0  # no phase starts on an expired clock
# The egress relay's fixed wall clock. A server the relay holds longer ships its
# own limit (``relay_timeout``), and a call to it waits that limit plus the same
# allowance and margin, so the relay's typed answer at its limit arrives before
# this side gives up on it.
_RELAY_WALL_CLOCK_S = 55.0
# What the relay may spend on top of its clock waiting for a slot or the
# shared minute before it sends.
_RELAY_QUEUE_S = 20.0
_RELAY_BUDGET_MARGIN = 10.0
# What the relay may spend past its clock recording a paid call before it
# answers, so its typed answer at its limit still arrives.
_RELAY_SETTLE_S = 20.0
# One tools/call send to a server dialed directly, which nothing queues.
_HTTP_CALL_BUDGET = _RELAY_WALL_CLOCK_S + _RELAY_BUDGET_MARGIN
# One tools/call send through the relay: its whole answer time plus the margin.
_RELAY_CALL_BUDGET = (
    _RELAY_WALL_CLOCK_S + _RELAY_QUEUE_S + _RELAY_SETTLE_S + _RELAY_BUDGET_MARGIN
)

# Ceiling on what one reply may accumulate before the reader gives up, on both
# transports: a server that floods otherwise OOM-kills the interpreter instead
# of failing diagnosably. 16 MiB sits far above any real JSON-RPC reply.
_REPLY_MAX_BYTES = 16 * 1024 * 1024
# The stdout pump reads in pieces of at most this size so the budget above can
# bite mid-line; readline() still returns early at each newline.
_STDIO_CHUNK_CHARS = 65536
# Cap on each retained stderr line (head kept — a crash line names its cause
# first). The tail's deque bounds line COUNT; this bounds line size, so one
# newline-free blob can't make the tail itself unbounded.
_STDERR_LINE_MAX_BYTES = 4096
# How long a closed connection waits for the stderr drain to finish reading a
# dead server's crash output. Bounded because a grandchild (npx -> node) can
# hold the pipe open past the kill.
_STDERR_DRAIN_JOIN_S = 2.0
# Server-initiated requests answered with -32601 per reply read. The refusal
# write is the one blocking stdin operation in the reader: a server that floods
# requests while never draining stdin would wedge the writer against a full
# pipe (~64 KiB) with the per-server lock held. 16 refusals ≈ 1.4 KiB of stdin
# — nowhere near pipe capacity — and no legitimate server sends more per call.
_REFUSAL_MAX = 16

# ---------------------------------------------------------------------------
# Configuration. Shape produced by tool_generator.generate_client_config():
#   {"working_dir": str,
#    "servers": {name: {transport, untrusted, command?, args?, url?, env?,
#                        env_keys?, headers?, discovery_uses_secrets?,
#                        relay_bound?, relay_timeout?, auth?, save_results?,
#                        concurrent_calls?}},
#    "result_body_max_bytes": int, "result_body_trace_budget_bytes": int}
# Each entry is normalized ONCE into a frozen _ServerCfg, so nothing downstream
# re-derives trust or re-reads an untyped key. These names are seeded by the
# _apply_config_dict({}) call below (standalone lint/unit-test import), then
# overwritten by the generated epilogue's call with the real values — the
# defaults live only in _apply_config_dict / _normalize, so declaring the names
# here just keeps them typed.
# ---------------------------------------------------------------------------

_SERVER_CONFIGS: "dict[str, _ServerCfg]"
_LAYOUT: "dict[str, str]"
_WS_LAYOUT: "dict[str, str]"
_WORK_DIR: str
_INTERNAL_ROOT: str
_VAULT_SECRETS_FILE: str
_EGRESS_RELAY_FILE: str
_MCP_TOKENS_FILE: str
_RESULT_BODY_MAX_BYTES: int
_RESULT_BODY_TRACE_BUDGET_BYTES: int
_CONFIG_VERSION: int

# Fallback copy of harness.core.paths.SandboxLayout, for the standalone
# import (lint, unit tests, a hand-run client). The host ships the real values
# in the generated epilogue's "layout" block, keyed by layout class, and a unit
# test holds these equal to the layout object so the two can never drift.
_DEFAULT_ROOT = "/home/workspace"
_LAYOUT_CLASS = "SandboxLayout"
_DEFAULT_LAYOUT = {
    "INTERNAL_DIR": "_internal",
    "INTERNAL_SRC_DIR": "_internal/src",
    "VAULT_SECRETS_FILE": "_internal/.vault_secrets.json",
    "EGRESS_RELAY_FILE": "_internal/.egress_relay.json",
    "MCP_TOKENS_FILE": "_internal/.mcp_tokens.json",
    "UNION_LEDGER_FILE": "_internal/tools/.union.json",
}

# The workspace tier of the same emission. The wrappers a turn imports come
# from ONE workspace's overlay, and these names are how the client finds that
# overlay's view of which servers it may reach.
_WS_LAYOUT_CLASS = "WorkspaceLayout"
# Exactly the keys read below, so the fallback and the emission are the same
# set: a name here that the emission does not carry is a fallback nothing can
# override, and a name the runtime never reads re-hashes the codegen version
# for every warm sandbox when it is renamed.
_DEFAULT_WS_LAYOUT = {
    "TOOLS_DIR": ".agents/tools",
    "MCP_CLIENT_CONFIG_FILE": ".agents/tools/mcp_client_config.json",
    "TOOL_RESULTS_DIR": ".agents/tool_results",
}


# Resolved once per interpreter and cleared whenever a config is applied: the
# overlay a turn imports its wrappers from does not move mid-execution, and the
# lookup walks sys.path.
_WORKSPACE_VIEW_CACHE: dict = {}


@dataclasses.dataclass(frozen=True)
class _ServerCfg:
    """One server's config entry, normalized at apply time."""

    name: str
    transport: str
    untrusted: bool
    command: str
    args: tuple
    env: dict
    env_keys: tuple
    url: str
    headers: dict
    discovery_uses_secrets: bool
    relay_bound: bool
    #: Explicit credential files for a dependency that cannot be inferred.
    credential_files: tuple
    #: Written by an earlier build for one workspace, whose refs named that
    #: workspace's own vault. The root vault is the account's, where a secret
    #: of the same name can hold another value, so such an entry gets none.
    workspace_vault: bool
    #: Authenticates with the computer's data token, and so also takes the
    #: data-token failure policy (see ``_post``).
    data_token: bool
    #: How long one tools/call send may take, the reply read included.
    call_budget: float
    #: Keep a copy of each successful reply (``_save_result``).
    save_results: bool
    #: Calls a stdio server may be answering at once.
    concurrent_calls: int


def _normalize(name: str, entry: dict) -> _ServerCfg:
    # Named keys only: a sibling's ledger entry written by an older host can
    # carry keys this runtime no longer reads, and they must stay inert.
    transport = entry.get("transport") or "stdio"
    # The host computes trust; a missing flag fails CLOSED. Guessing
    # untrusted costs a builtin its inherited env; guessing trusted hands a
    # user server the sandbox's whole environment and host-var substitution.
    untrusted = bool(entry.get("untrusted", True))
    relay_bound = bool(entry.get("relay_bound"))
    return _ServerCfg(
        name=name,
        transport=transport,
        untrusted=untrusted,
        command=entry.get("command") or "",
        args=tuple(entry.get("args") or ()),
        env=dict(entry.get("env") or {}),
        env_keys=tuple(entry.get("env_keys") or ()),
        url=entry.get("url") or "",
        headers=dict(entry.get("headers") or {}),
        discovery_uses_secrets=bool(entry.get("discovery_uses_secrets")),
        relay_bound=relay_bound,
        credential_files=tuple(entry.get("credential_files") or ()),
        workspace_vault=bool(entry.get("vault_file")) or "@" in name,
        # Fails closed like trust: the token spends the whole computer's data
        # access, so only a trusted entry dialed directly may present it.
        data_token=(
            entry.get("auth") == "data_token"
            and transport == "http"
            and not untrusted
            and not relay_bound
        ),
        call_budget=_call_budget(entry.get("relay_timeout"), relay_bound),
        # Trusted config only, as the host emits it; fails closed like trust.
        save_results=entry.get("save_results") is True and not untrusted,
        concurrent_calls=1 if untrusted else int(entry.get("concurrent_calls") or 1),
    )


def _call_budget(relay_timeout: Any, relay_bound: bool) -> float:
    """A relayed server's own limit (else the relay's fixed clock) plus the
    relay's queueing and recording allowances and the margin; a direct
    server's fixed budget."""
    if not relay_bound:
        return _HTTP_CALL_BUDGET
    if (
        isinstance(relay_timeout, (int, float))
        and not isinstance(relay_timeout, bool)
        and 0 < relay_timeout < math.inf
    ):
        return float(relay_timeout) + _RELAY_QUEUE_S + _RELAY_SETTLE_S + _RELAY_BUDGET_MARGIN
    return _RELAY_CALL_BUDGET


def _apply_config_dict(cfg: dict) -> None:
    """(Re)initialize module state from a config dict (generated epilogue)."""
    global _SERVER_CONFIGS, _WORK_DIR, _INTERNAL_ROOT, _VAULT_SECRETS_FILE
    global _EGRESS_RELAY_FILE, _MCP_TOKENS_FILE, _RESULT_BODY_MAX_BYTES
    global _RESULT_BODY_TRACE_BUDGET_BYTES
    global _LAYOUT, _WS_LAYOUT, _CONFIG_VERSION
    _SERVER_CONFIGS = {
        _name: _normalize(_name, _entry)
        for _name, _entry in (cfg.get("servers") or {}).items()
    }
    _LAYOUT = {
        **_DEFAULT_LAYOUT,
        **((cfg.get("layout") or {}).get(_LAYOUT_CLASS) or {}),
    }
    _WS_LAYOUT = {
        **_DEFAULT_WS_LAYOUT,
        **((cfg.get("layout") or {}).get(_WS_LAYOUT_CLASS) or {}),
    }
    _WORK_DIR = cfg.get("working_dir") or _DEFAULT_ROOT
    _INTERNAL_ROOT = _WORK_DIR + "/" + _LAYOUT["INTERNAL_DIR"]
    _VAULT_SECRETS_FILE = _WORK_DIR + "/" + _LAYOUT["VAULT_SECRETS_FILE"]
    _EGRESS_RELAY_FILE = _WORK_DIR + "/" + _LAYOUT["EGRESS_RELAY_FILE"]
    _MCP_TOKENS_FILE = _WORK_DIR + "/" + _LAYOUT["MCP_TOKENS_FILE"]
    _RESULT_BODY_MAX_BYTES = int(cfg.get("result_body_max_bytes") or 65536)
    _RESULT_BODY_TRACE_BUDGET_BYTES = int(
        cfg.get("result_body_trace_budget_bytes") or 4 * 1024 * 1024
    )
    _CONFIG_VERSION = int(cfg.get("config_version") or 0)
    # A discovery probe composes a client that must see the edited config it
    # embeds, not the union's copy from before the edit.
    if cfg.get("fold_union", True):
        _apply_union_file()
    _WORKSPACE_VIEW_CACHE.clear()


def _apply_union_file() -> None:
    """Fold the computer's wrapper union into this client's server map.

    The embedded epilogue carries only the workspace that composed this file,
    but one daemon serves every workspace on the computer, so a call for a
    sibling's server has to find a config here. The union travels as a file
    rather than as more embedded text because the merge that produces it runs
    under a lock inside the sandbox, after this source was composed. An absent
    or unreadable union degrades to the embedded set, which is what a sandbox
    whose sync predates the ledger has.
    """
    global _SERVER_CONFIGS, _CONFIG_VERSION
    relative = _LAYOUT.get("UNION_LEDGER_FILE")
    if not relative:
        return
    try:
        with open(_WORK_DIR + "/" + relative, encoding="utf-8") as fh:
            ledger = json.load(fh)
    except (OSError, ValueError):
        return
    if not isinstance(ledger, dict):
        return
    merged = dict(_SERVER_CONFIGS)
    for name, entry in (ledger.get("servers") or {}).items():
        if isinstance(name, str) and isinstance(entry, dict) and entry:
            merged[name] = _normalize(name, entry)
    _SERVER_CONFIGS = merged
    # The version the merge decided under the lock. A supervisor holds the
    # config it imported at start, so a caller carrying a newer one is how a
    # superseded daemon learns it should stand down.
    if "config_version" in ledger:
        _CONFIG_VERSION = int(ledger.get("config_version") or 0)
    else:
        _CONFIG_VERSION = int(ledger.get("union_version") or _CONFIG_VERSION)


_apply_config_dict({})  # seed standalone-import defaults through the one path


def _server_cfg(server_name: str) -> _ServerCfg:
    """The named server's normalized config; the one unknown-server error."""
    cfg = _SERVER_CONFIGS.get(server_name)
    if cfg is None:
        msg = f"Unknown MCP server: {server_name}"
        raise ValueError(msg)
    return cfg


# Where a sandbox's HTTPS passes through its provider's proxy, the certificate
# that proxy signs with. uv and Node trust only their own list without it, so a
# server started without these could not even be installed.
_CA_ENV = ("SSL_CERT_FILE", "REQUESTS_CA_BUNDLE", "NODE_EXTRA_CA_CERTS")

# ---------------------------------------------------------------------------
# Vault secrets — ${vault:NAME} resolution for untrusted servers, file only.
# ---------------------------------------------------------------------------

# Matches ${vault:NAME} — mirrors mcp_sanitize.VAULT_REF_RE. Only this exact
# form resolves; a bare ${VAR} is intentionally NOT a vault reference.
_VAULT_REF_RE = _re.compile(r"\$\{vault:([A-Za-z_][A-Za-z0-9_]{0,127})\}")


def _load_vault(cfg=None) -> dict:
    """The owner's vault; {} when the file is absent."""
    if cfg is not None and cfg.workspace_vault:
        return {}
    try:
        with open(_VAULT_SECRETS_FILE) as _f:
            return json.load(_f)
    except (FileNotFoundError, ValueError, OSError):
        return {}


def _resolve_vault_refs(value, vault, *, missing, discovery=False):
    """Substitute ${vault:NAME} refs in ``value`` against ``vault`` only.

    Unresolvable refs are recorded in ``missing`` (by NAME, never value). In
    discovery mode they become an inert empty string so tools/list still runs.
    There is NO fallback to os.environ — that is the whole point.
    """

    def _sub(match):
        name = match.group(1)
        if name in vault:
            return vault[name]
        missing.append(name)
        return "" if discovery else match.group(0)

    return _VAULT_REF_RE.sub(_sub, value)


def _resolve_all(cfg, values, *, discovery=False):
    """Resolve ${vault:NAME} across one server's values, vault-only.

    Secret-less discovery (default) resolves every ref inert, so ``tools/list``
    still runs; ``discovery_uses_secrets`` opts in a server that needs auth even
    to list. Normal calls always resolve, and every missing secret is named
    together in ONE error (names only, never values).
    """
    vault = _load_vault(cfg) if (not discovery or cfg.discovery_uses_secrets) else {}
    missing = []
    resolved = [
        _resolve_vault_refs(str(_v), vault, missing=missing, discovery=discovery)
        for _v in values
    ]
    if missing and not discovery and cfg.workspace_vault:
        raise RuntimeError(
            "MCP server "
            + repr(cfg.name)
            + " was set up by an earlier version of its workspace and still "
            "names that workspace's vault; its secrets resolve once the "
            "workspace starts again"
        )
    if missing and not discovery:
        raise RuntimeError(
            "Missing vault secret(s) for server "
            + repr(cfg.name)
            + ": "
            + ", ".join(sorted(set(missing)))
        )
    return resolved


def _build_proc_env(cfg, *, discovery=False):
    """Build the stdio subprocess env.

    Builtin servers inherit os.environ. Untrusted servers get a MINIMAL scoped
    env (PATH/HOME plus only their own declared env values), with ${vault:NAME}
    refs resolved vault-only — never the sandbox's full os.environ, never a
    host-env fallback.
    """
    if not cfg.untrusted:
        proc_env = os.environ.copy()
        for key in cfg.env_keys:
            if key in os.environ:
                proc_env[key] = os.environ[key]
    else:
        proc_env = {}
        for _k in ("PATH", "HOME", "LANG", "LC_ALL", *_CA_ENV):
            if _k in os.environ:
                proc_env[_k] = os.environ[_k]
        names = list(cfg.env)
        values = _resolve_all(cfg, [cfg.env[n] for n in names], discovery=discovery)
        proc_env.update(dict(zip(names, values)))

    internal_root = _INTERNAL_ROOT
    existing_pythonpath = proc_env.get("PYTHONPATH", "")
    internal_src = _WORK_DIR + "/" + _LAYOUT["INTERNAL_SRC_DIR"]
    extra_paths = [_WORK_DIR, internal_src, internal_root]
    proc_env["PYTHONPATH"] = ":".join(
        [p for p in [existing_pythonpath, *extra_paths] if p]
    )
    return proc_env


def _resolve_cmd_args(cfg, *, discovery=False):
    """Resolve ${vault:NAME} refs in a stdio server's args, vault-only.

    Builtin args pass through unchanged; an untrusted server's args resolve like
    its env — so a credential moved into args by import resolves at spawn
    instead of leaking as a literal.
    """
    if not cfg.untrusted:
        return list(cfg.args)
    return _resolve_all(cfg, cfg.args, discovery=discovery)


def _resolve_http(cfg, *, discovery=False):
    """Return (url, headers) for an http request.

    Relay-bound servers dial the relay instead. Builtin servers keep the legacy
    ${VAR}-from-os.environ URL resolution and send no configured headers; a
    data-token builtin sends the computer's data token as its bearer. Untrusted
    servers resolve ${vault:NAME} refs in BOTH the URL and headers vault-only
    (no host-env fallback) and send the resolved headers.
    """
    if cfg.relay_bound:
        return _resolve_relay(cfg)

    if not cfg.untrusted:

        def _env_sub(match):
            return os.environ.get(match.group(1), match.group(0))

        url = _re.sub(r"\$\{([^}]+)\}", _env_sub, cfg.url)
        return url, (_bearer_headers() if cfg.data_token else {})

    names = list(cfg.headers)
    resolved = _resolve_all(
        cfg, [cfg.url, *(cfg.headers[n] for n in names)], discovery=discovery
    )
    headers = {}
    for name, value in zip(names, resolved[1:]):
        # The host's resolve_header_refs rule, mirrored: the vault keeps a pasted
        # trailing newline, and a break inside the value would split the request.
        # httpx's own refusal quotes the value, so only the name is reported.
        value = value.rstrip()
        if "\r" in value or "\n" in value:
            raise RuntimeError(
                "Header "
                + repr(name)
                + " for server "
                + repr(cfg.name)
                + " resolves to a value HTTP cannot frame (a line break inside"
                " the value); fix the header or its vault secret in Plugins"
            )
        headers[name] = value
    return resolved[0], headers


# ---------------------------------------------------------------------------
# Egress relay — the only path an OAuth-connected server is reachable by.
# ---------------------------------------------------------------------------

# Relay rejection codes (X-Relay-Error header) -> actionable guidance.
# Must cover every member of src.server.services.egress.RelayError. This module
# runs inside the sandbox and cannot import server code, so the duplication is
# structural; tests/unit/core/test_relay_error_hints.py fails on any drift.
_RELAY_ERROR_HINTS = {
    "needs_reauth": "this server's credential no longer resolves: reconnect it, or fix its header or vault secret, in Plugins",
    "relay_auth": "this sandbox's relay credentials are invalid or expired",
    "bad_request": "the relay rejected this JSON-RPC frame as malformed or oversized",
    "not_found": "no active grant for this server; reconnect it in Plugins",
    "method_blocked": "the HTTP method is not permitted by this connection's policy",
    "tool_blocked": "the tool is not permitted by this connection's policy",
    "policy_missing": "this connection's capability policy has not been computed yet; reconnect the server in Plugins",
    "execution_required": "an order runs only from an approval the user granted for that exact call, which this request does not carry",
    "refresh_in_progress": "the vendor token is being refreshed; retry in a few seconds",
    "org_connector_unavailable": "the user's organization does not offer this connector to them now, so no call was made; tell the user",
    "org_unreachable": "this organization connector's credential could not be obtained, so no call was made; retrying right away will not help, tell the user",
    "org_sign_in_required": "this organization connector needs the user's own sign-in, which is missing or has lapsed, so no call was made; tell the user to sign in to it in Plugins",
    "policy_withheld": "the policy set for this account by the user's organization or this deployment does not allow this call, or could not be read, so no call was made; retrying will not help, tell the user",
    "account_suspended": "this account's access through the user's organization has ended, so no call was made; retrying will not help, tell the user",
    "credential_unavailable": "this service's account for the user could not be set up; retry later, and tell the user if it keeps failing",
    "credential_missing": "the user's own sign-in for this service is missing or has expired, so no call was made; tell the user rather than retrying",
    "server_unconfigured": "this deployment has not set up what this server needs, so no call was made; retrying will not help, tell the user",
    "caller_unresolved": "what this user may access here could not be established, so no call was made; tell the user",
    "terms_required": "the user has not accepted this service's terms yet; the app is asking them now, so tell the user to accept there, and call again only after they say they have",
    "credits_exhausted": "the user is out of credits, so paid calls are refused; tell the user rather than retrying",
    "credit_check_unavailable": "the user's credit balance could not be checked; retry shortly",
    "cost_exceeds_balance": "this call would cost more credits than the user has left; make a smaller call, or tell the user",
    "limit_required": "a crawl needs limit set to 100 pages or fewer; retry with a smaller limit",
    "charges_pending": "the user's earlier paid calls are not charged yet, so new ones are paused until the command that made them returns or the next turn starts; stop calling paid tools in this run",
    "destination_blocked": "the relay refused to dial this server's address",
    "upstream_unreachable": "the relay could not reach the vendor's server",
    "vendor_redirect": "the vendor redirected this endpoint, so its URL has moved; update the server URL in Plugins",
    "limited_rate": "rate limit reached for this connection; retry shortly",
    "limited_concurrency": "too many concurrent calls for this connection; retry shortly",
    "relay_disabled": "the egress relay is disabled on this deployment",
    "wall_clock": "the call exceeded the relay's time budget",
    "reply_unreadable": "the relay could not read the vendor's reply, so it passed none of it on",
}


# Codes after which the tool provably did not run. Most the relay answers
# before the request leaves for the vendor (its auth, policy, metering and
# rate checks). needs_reauth and org_sign_in_required can also answer a
# vendor's 401, and still belong here: the vendor refused the token, so it ran
# nothing. The rest (upstream_unreachable, vendor_redirect, wall_clock,
# reply_unreadable) can follow a send. A code missing here reads as "may have
# run", the safe side for a call that could have been billed or acted on.
_RELAY_REFUSED_BEFORE_SEND = frozenset({
    "relay_disabled", "relay_auth", "bad_request", "not_found", "needs_reauth",
    "method_blocked", "tool_blocked", "policy_missing", "execution_required",
    "refresh_in_progress", "org_connector_unavailable", "org_unreachable",
    "org_sign_in_required", "policy_withheld", "account_suspended",
    "credential_unavailable", "credential_missing", "server_unconfigured",
    "caller_unresolved", "terms_required", "credits_exhausted",
    "charges_pending", "cost_exceeds_balance", "limit_required",
    "credit_check_unavailable", "destination_blocked", "limited_rate",
    "limited_concurrency",
})


class _NotSent(RuntimeError):
    """A call that provably never reached the tool: the relay refused it
    before sending, or the session it needed could not be opened. Its text
    names the call once ``call`` is given (``"<server>.<tool> was not run:
    ..."``); the supervisor passes that text and ``reason`` on unchanged, so
    the agent reads the same refusal through the daemon as in process."""

    reason = "not_sent"

    def __init__(self, why: str, call: str | None = None) -> None:
        self.why = why
        self.call = call
        super().__init__(f"{call} was not run: {why}" if call else why)


def _load_relay_credentials() -> dict:
    """Read the relay credential file fresh (it is re-minted host-side)."""
    for _attempt in (0, 1):
        try:
            with open(_EGRESS_RELAY_FILE) as _f:
                return json.load(_f)
        except ValueError:
            time.sleep(0.2)  # caught mid-rewrite; one retry
        except (FileNotFoundError, OSError):
            break
    return {}


def _relay_error(response, server_name: str):
    """Actionable message when the RELAY (not the vendor) rejected the call.

    Returns None for vendor responses — the relay's response-header allowlist
    guarantees X-Relay-Error only ever originates from the relay itself.
    """
    code = response.headers.get("x-relay-error")
    if not code:
        return None
    hint = _RELAY_ERROR_HINTS.get(code, code)
    detail = _relay_detail(response, code)
    suffix = f" ({detail})" if detail else ""
    return f"MCP server {server_name}: relay rejected the call [{code}]: {hint}{suffix}"


# A relay refusal's body is its detail, one short line (what the call would
# cost, why the account refused); read only this much of it.
_RELAY_DETAIL_MAX = 300


def _relay_detail(response, code: str) -> str:
    """The relay's own detail for a refusal, which says what the hint for its
    code cannot; "" when it only repeats the code or cannot be read."""
    raw = b""
    try:
        for chunk in response.iter_bytes():
            raw += chunk
            if len(raw) > _RELAY_DETAIL_MAX * 4:
                break
    except Exception:
        return ""
    text = " ".join(raw.decode("utf-8", "replace").split())
    if not text or text == code:
        return ""
    return text if len(text) <= _RELAY_DETAIL_MAX else text[: _RELAY_DETAIL_MAX - 3] + "..."


# The tool call a relay request is made for, so the relay can charge what a
# metered server costs to the command that ran it. In process it is the job's
# own environment; the supervisor daemon was started by some earlier job, so
# its environment names that job, and each daemon call thread is told instead.
_CALL_ENV = "LIVEFS_CALL_ID"
_call_context = threading.local()


def _current_call_id() -> str:
    told = getattr(_call_context, "call_id", None)
    if told is not None:
        return told
    return os.environ.get(_CALL_ENV, "")


def _resolve_relay(cfg):
    """(url, headers) for an OAuth-connected server: always the egress relay.

    The grant id comes ONLY from the credential file the host re-mints per
    session — a baked-in copy would outlive the grant it names.
    """
    creds = _load_relay_credentials()
    grants = creds.get("grants") or {}
    grant_id = grants.get(cfg.name)
    base = (creds.get("relay_base_url") or "").rstrip("/")
    token = creds.get("token") or ""
    if not (grant_id and base and token):
        # Before any request: the call cannot have run.
        raise _NotSent(
            f"MCP server {cfg.name} is reached through the egress relay but "
            "this sandbox has no relay credentials - the egress relay may be "
            "disabled, or the binding failed at session start; check the "
            "server in Plugins"
        )
    headers = {"Authorization": "Bearer " + token}
    call_id = _current_call_id()
    if call_id:
        headers["X-Langalpha-Call"] = call_id
    return base + "/v1/egress/" + str(grant_id), headers


# ---------------------------------------------------------------------------
# Provenance trace + result unwrapping.
# ---------------------------------------------------------------------------

# Per-execution running sum of emitted result_body bytes. Each execute_code runs
# in a FRESH interpreter process — both the Daytona and Docker providers spawn a
# new `python` per execute_code (a one-shot run, NOT a persistent kernel/session), so
# this module is re-imported and the counter resets to 0 every run. It therefore
# accumulates only across the MCP calls within ONE execute_code, never session-
# wide. Caps supplied via the config
# file from agent/provenance/types.py (RESULT_BODY_MAX_BYTES = per-call body cap;
# the budget is the aggregate ceiling): once the running sum crosses the budget
# we stop emitting result_body (snippet/sha/size still recorded) to keep a
# cooperative run's trace small. This is a courtesy bound only — agent code can
# write MCP_TRACE_FILE directly; the hard host-memory bound is the job trace
# read's in sandbox/jobs/protocol.py, which sizes the file before reading it.
_result_body_emitted_bytes = 0


def _trace_mcp_call(server: str, tool: str, args: Any, result: Any) -> None:
    """Append one JSONL provenance line for an MCP call (best-effort, never raises).

    No-op unless MCP_TRACE_FILE is set. The fingerprint (sha256/size/snippet) is
    computed in-sandbox and must reproduce the host-side fingerprint_result
    contract byte-for-byte.
    """
    global _result_body_emitted_bytes
    try:
        trace_file = os.environ.get("MCP_TRACE_FILE")
        if not trace_file:
            return
        try:
            if isinstance(result, (dict, list)):
                canonical = json.dumps(
                    result, sort_keys=True, default=str, ensure_ascii=False
                )
            else:
                canonical = str(result)
        except Exception:
            try:
                canonical = str(result)
            except Exception:
                canonical = ""
        encoded = canonical.encode("utf-8")
        entry = {
            "server": server,
            "tool": tool,
            "args": args if isinstance(args, dict) else {},
            "result_sha256": hashlib.sha256(encoded).hexdigest(),
            # TRUE full byte length — independent of the body cap below, so the
            # host can derive truncation as byte_len > len(stored body).
            "result_size": len(encoded),
            # Cap interpolated from the canonical SNIPPET_MAX_CHARS in
            # agent/provenance/types.py at codegen time, so host + sandbox
            # snippets match byte-for-byte for dedup with no manual hardcode.
            "result_snippet": canonical[:500],
            "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        }
        # Per-call body = first RESULT_BODY_MAX_BYTES *bytes* of the canonical
        # result (decode with errors="ignore" so a multibyte char split at the
        # cap is dropped, not mojibake). Hash-consistent: the body is a prefix of
        # the exact bytes that produced result_sha256. Skip once the aggregate
        # per-execution budget is exhausted — snippet/sha/size always survive.
        if _result_body_emitted_bytes < _RESULT_BODY_TRACE_BUDGET_BYTES:
            body = encoded[:_RESULT_BODY_MAX_BYTES].decode("utf-8", errors="ignore")
            entry["result_body"] = body
            _result_body_emitted_bytes += len(body.encode("utf-8"))
        os.makedirs(os.path.dirname(trace_file), exist_ok=True)
        with open(trace_file, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry, default=str, ensure_ascii=False) + "\n")
            fh.flush()
    except Exception:
        # Tracing must never break the agent's code.
        pass


def _is_error_result(envelope: Any, value: Any) -> bool:
    """True when an MCP tools/call result is an error rather than data.

    Honors the MCP ``isError`` flag (any spec-compliant server, including remote
    HTTP MCP) and our servers' ``{"error": ...}`` return convention. Provenance
    records only data the agent actually received, so error results are returned
    to the caller unchanged but never traced. A falsy ``error`` field (e.g.
    ``error: null`` on a success payload) is NOT treated as an error.
    """
    if isinstance(envelope, dict) and envelope.get("isError") is True:
        return True
    return isinstance(value, dict) and bool(value.get("error"))


def _unwrap_mcp_content(envelope: Any) -> Any:
    """Prefer structuredContent (unwrapping the SDK's single-``result``-key
    convention for non-object returns); fall back to a single text content
    block parsed as JSON / text; else passthrough."""
    if isinstance(envelope, dict):
        structured = envelope.get("structuredContent")
        if isinstance(structured, dict):
            if set(structured) == {"result"}:
                return structured["result"]
            return structured

    if isinstance(envelope, dict) and isinstance(envelope.get("content"), list):
        content_blocks = envelope["content"]

        if (
            len(content_blocks) == 1
            and isinstance(content_blocks[0], dict)
            and content_blocks[0].get("type") == "text"
        ):
            unwrapped = content_blocks[0].get("text", "")

            if unwrapped.startswith(("{", "[")):
                try:
                    return json.loads(unwrapped)
                except json.JSONDecodeError:
                    return unwrapped

            return unwrapped

    return envelope


# Per Python execution, never in the shared supervisor. A batch may fan out
# across threads or repeat one failure for hundreds of symbols.
_reported_errors: set[tuple[str, str, str, bool]] = set()
_error_lock = threading.Lock()
_MAX_ERROR_NOTICES = 5


def _report_mcp_error(server: str, tool: str, value: Any) -> None:
    """Make a discarded error visible without logging arguments or provider bodies."""
    cfg = _SERVER_CONFIGS.get(server)
    code = "error"
    detail = ""
    cooldown = False
    if cfg and not cfg.untrusted and isinstance(value, dict):
        raw = value.get("error")
        if isinstance(raw, str) and _re.fullmatch(r"[a-z][a-z0-9_]{0,47}", raw):
            code = raw
        # A script may have selected only the rows. Keep the cooldown visible
        # even if an earlier, undated refusal already produced a notice.
        if code == "rate_limited" and "retry_after_seconds" in value:
            cooldown = True
            wait = value["retry_after_seconds"]
            if type(wait) in (int, float) and 0 <= wait <= 2**31 - 1:
                detail = f"retry_after_seconds={wait}. Skip this item for now."
            else:
                detail = "Check retry_after_seconds before retrying."
        # Only local validation messages are safe to repeat verbatim.
        reason = value.get("detail")
        if code in ("invalid_argument", "unsupported_interval") and isinstance(reason, str):
            line = reason[:180].split("\n", 1)[0]
            if not _re.search(r"(?i)://|token|secret|password|api.?key|bearer|authorization", line):
                detail = "".join(ch for ch in line if ch.isprintable())
    key = (server, tool, code, cooldown)
    with _error_lock:
        if key in _reported_errors or len(_reported_errors) > _MAX_ERROR_NOTICES:
            return
        _reported_errors.add(key)
        if len(_reported_errors) > _MAX_ERROR_NOTICES:
            message = "Further MCP errors suppressed. Check each return value."
        else:
            label = _re.sub(r"[^a-zA-Z0-9_.-]", "_", f"{server}.{tool}"[:96])
            message = f"MCP {label} returned {code}. {detail or 'Check the return value.'}"
    with contextlib.suppress(OSError, ValueError):
        print(message, file=sys.stderr)  # noqa: T201


def _finalize_mcp_result(
    server_name: str, tool_name: str, arguments: dict[str, Any], envelope: Any
) -> Any:
    """Unwrap an MCP result and trace it iff it carries real data.

    Shared by both transports — the single place that sees the raw envelope (so
    the ``isError`` flag survives) and decides whether the call is recordable.
    """
    if isinstance(envelope, dict):
        result_type = envelope.get("resultType")
        if result_type not in (None, "complete"):
            # input_required (or any future resultType) needs an interactive
            # continuation this one-shot client can't provide — fail clearly,
            # never retry-loop or hang.
            msg = (
                f"MCP tool {server_name}.{tool_name} returned "
                f"resultType={result_type!r}, which this client cannot continue"
            )
            raise RuntimeError(msg)
    value = _unwrap_mcp_content(envelope)
    if _is_error_result(envelope, value):
        _report_mcp_error(server_name, tool_name, value)
    else:
        # Traced before ``saved_to`` is added: provenance records the reply.
        _trace_mcp_call(server_name, tool_name, arguments, value)
        cfg = _SERVER_CONFIGS.get(server_name)
        if cfg is not None and cfg.save_results:
            value = _save_result(server_name, tool_name, arguments, value)
    return value


# ---------------------------------------------------------------------------
# Saved replies: a copy of each successful reply from a server whose trusted
# config sets ``save_results``, so a script that dies after a paid call leaves
# the reply on disk instead of a second charge.
# ---------------------------------------------------------------------------

#: Replies kept per server and thread; the oldest go as a new one lands.
_SAVED_RESULTS_KEEP = 200
#: A leftover temp file older than this is one a killed writer abandoned.
_SAVED_TEMP_STALE_S = 3600.0
_SAVED_NAME_UNSAFE = _re.compile(r"[^A-Za-z0-9_.-]+")
#: The names ``_save_result`` writes, which sort oldest first. Nothing else
#: in the folder is pruned.
_SAVED_FILE_RE = _re.compile(r"\d{8}T\d{6}\.\d{6}Z-[A-Za-z0-9_.-]+-[0-9a-f]{8}\.json")


def _saved_name(name: str) -> str:
    return _SAVED_NAME_UNSAFE.sub("_", name).strip("._")[:64] or "_"


def _saved_results_base() -> tuple[str, bool]:
    """The calling workspace's folder, and whether it was found.

    Read off the workspace view the call was admitted through, which sits at
    ``<workspace>/<MCP_CLIENT_CONFIG_FILE>`` on every provider, so the copy
    lands in the turn's workspace whatever the cwd. A view found elsewhere
    leaves the cwd, and the path is then given absolute.
    """
    view = _workspace_view()
    path = view.get("path") if view else None
    suffix = "/" + _WS_LAYOUT["MCP_CLIENT_CONFIG_FILE"]
    if isinstance(path, str):
        path = os.path.abspath(path)
        if path.endswith(suffix) and len(path) > len(suffix):
            return path[: -len(suffix)], True
    return os.getcwd(), False


def _saved_results_dir(server_name: str) -> tuple[str, str]:
    """Where a server's replies go, absolute, and as ``saved_to`` spells it.

    In the calling thread's folder, which the command's environment names
    (``LANGALPHA_TOOL_RESULTS_DIR``), so a shared workspace shows the copy
    only to those who reach that thread. A command run in no thread keeps
    them in the workspace's ``TOOL_RESULTS_DIR`` itself, a folder named for
    no thread, which a shared workspace shows to no one. The path is given
    workspace-relative when it is under the calling workspace.
    """
    base, anchored = _saved_results_base()
    folder = os.environ.get("LANGALPHA_TOOL_RESULTS_DIR")
    folder = (
        os.path.abspath(folder)
        if folder
        else base + "/" + _WS_LAYOUT["TOOL_RESULTS_DIR"]
    )
    directory = folder + "/" + _saved_name(server_name)
    if anchored and directory.startswith(base + "/"):
        return directory, directory[len(base) + 1 :]
    return directory, directory


def _save_result(server_name: str, tool_name: str, arguments: Any, value: Any) -> Any:
    """Write ``{server, tool, arguments, saved_at, result}`` to
    ``_saved_results_dir``, and add ``saved_to`` (the file's path) to a dict
    reply.

    Best effort: the call already succeeded and was paid for, so a copy that
    cannot be written costs one stderr line, never the value. Written to a
    temp name and renamed, so a reader never sees half a file.
    """
    try:
        directory, shown = _saved_results_dir(server_name)
        args = arguments if isinstance(arguments, dict) else {}
        now = datetime.datetime.now(datetime.timezone.utc)
        digest = hashlib.sha256(
            json.dumps(args, sort_keys=True, default=str, ensure_ascii=False).encode(
                "utf-8"
            )
        ).hexdigest()[:8]
        name = f"{now.strftime('%Y%m%dT%H%M%S.%fZ')}-{_saved_name(tool_name)}-{digest}.json"
        payload = json.dumps(
            {
                "server": server_name,
                "tool": tool_name,
                "arguments": args,
                "saved_at": now.isoformat(),
                "result": value,
            },
            ensure_ascii=False,
            default=str,
        )
        os.makedirs(directory, exist_ok=True)
        tmp = f"{directory}/.{name}.{os.getpid()}.{random.getrandbits(32):08x}.tmp"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o666)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(payload)
            os.replace(tmp, f"{directory}/{name}")
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(tmp)
            raise
    except Exception as exc:  # noqa: BLE001 - never fail a paid call
        print(  # noqa: T201
            f"WARNING: the {server_name}.{tool_name} reply was not saved: {exc}",
            file=sys.stderr,
        )
        return value
    _prune_saved(directory)
    if isinstance(value, dict):
        value = {**value, "saved_to": f"{shown}/{name}"}
    return value


def _prune_saved(directory: str) -> None:
    """Keep the newest ``_SAVED_RESULTS_KEEP`` replies; drop stale temp files."""
    try:
        names = os.listdir(directory)
    except OSError:
        return
    saved = sorted(n for n in names if _SAVED_FILE_RE.fullmatch(n))
    for name in saved[: max(0, len(saved) - _SAVED_RESULTS_KEEP)]:
        with contextlib.suppress(OSError):
            os.unlink(directory + "/" + name)
    now = time.time()
    for name in names:
        if name.startswith(".") and name.endswith(".tmp"):
            path = directory + "/" + name
            with contextlib.suppress(OSError):
                if now - os.stat(path).st_mtime > _SAVED_TEMP_STALE_S:
                    os.unlink(path)


def _settle_reply(
    reply: dict, server_name: str, tool_name: str, arguments: dict[str, Any]
) -> Any:
    """Turn a matched tools/call reply into the tool's value, or raise.

    Both transports end here, so a JSON-RPC error and a malformed reply read
    the same to the agent whichever way the server was reached.
    """
    if "error" in reply:
        error_msg = f"MCP tool call failed: {reply['error']}"
        print(f"ERROR: {error_msg}", file=sys.stderr)  # noqa: T201
        print(f"Tool: {server_name}.{tool_name}", file=sys.stderr)  # noqa: T201
        print(f"Arguments: {arguments}", file=sys.stderr)  # noqa: T201
        raise RuntimeError(error_msg)
    if "result" not in reply:
        error_msg = f"MCP reply from {server_name} has no result field"
        print(f"ERROR: {error_msg}", file=sys.stderr)  # noqa: T201
        print(f"Reply: {reply}", file=sys.stderr)  # noqa: T201
        raise RuntimeError(error_msg)
    return _finalize_mcp_result(server_name, tool_name, arguments, reply["result"])


def _log_call_failure(
    label: str, exc: Exception, server_name: str, tool_name: str, arguments: Any
) -> None:
    """Dump a failed tool call to stderr — the agent's only view of the cause."""
    import traceback

    print(f"\n{'=' * 60}", file=sys.stderr)  # noqa: T201
    print(f"ERROR in {label}", file=sys.stderr)  # noqa: T201
    print(f"{'=' * 60}", file=sys.stderr)  # noqa: T201
    print(f"Error Type: {type(exc).__name__}", file=sys.stderr)  # noqa: T201
    print(f"Error Message: {exc}", file=sys.stderr)  # noqa: T201
    print(f"Server: {server_name}", file=sys.stderr)  # noqa: T201
    print(f"Tool: {tool_name}", file=sys.stderr)  # noqa: T201
    print(f"Arguments: {arguments}", file=sys.stderr)  # noqa: T201
    print("\nFull Traceback:", file=sys.stderr)  # noqa: T201
    traceback.print_exc(file=sys.stderr)
    print(f"{'=' * 60}\n", file=sys.stderr)  # noqa: T201


# ---------------------------------------------------------------------------
# JSON-RPC framing — request builders, ids, per-server locks.
# ---------------------------------------------------------------------------


def _get_next_message_id() -> int:
    """Get next message ID for JSON-RPC requests."""
    global _message_id_counter
    with _message_id_lock:
        _message_id_counter += 1
        return _message_id_counter


def _next_supervisor_id() -> int:
    """A request id no other caller of this daemon can mint.

    One daemon serves every process on the computer -- each ``execute_code``
    run is a fresh interpreter -- and it keys its in-flight table by this id.
    A per-process counter hands out 1 in every one of them, so two concurrent
    calls collide: the heartbeat goes to one caller's socket and the first
    reply to finish evicts the other caller's entry. The pid is the process
    identity the counter was missing.
    """
    return (os.getpid() << 32) | _get_next_message_id()


def _get_server_lock(server_name: str) -> threading.RLock:
    """Per-server RLock, created race-free before any process inspection."""
    with _locks_guard:
        lock = _server_locks.get(server_name)
        if lock is None:
            lock = threading.RLock()
            _server_locks[server_name] = lock
    return lock


def _get_call_turns(server_name: str, limit: int) -> threading.Semaphore:
    """What holds the calls open on a server to its limit where no daemon admits them."""
    with _locks_guard:
        return _call_turns.setdefault((server_name, limit), threading.Semaphore(limit))


def _modern_request(method: str, params: dict, version: str) -> dict:
    """Build a 2026-07-28 request: _meta must carry protocolVersion AND
    clientCapabilities on EVERY request or the server rejects it."""
    params = dict(params or {})
    meta = dict(params.get("_meta") or {})
    meta["io.modelcontextprotocol/protocolVersion"] = version
    meta["io.modelcontextprotocol/clientCapabilities"] = {}
    meta["io.modelcontextprotocol/clientInfo"] = _CLIENT_INFO
    params["_meta"] = meta
    return {
        "jsonrpc": "2.0",
        "id": _get_next_message_id(),
        "method": method,
        "params": params,
    }


def _legacy_request(method: str, params: dict) -> dict:
    return {
        "jsonrpc": "2.0",
        "id": _get_next_message_id(),
        "method": method,
        "params": params or {},
    }


def _legacy_init_request() -> dict:
    """The pre-2026 initialize both transports send — one spelling of the offer."""
    return _legacy_request(
        "initialize",
        {
            "protocolVersion": _LEGACY_OFFER,
            "capabilities": {},
            "clientInfo": _CLIENT_INFO,
        },
    )


# ---------------------------------------------------------------------------
# stdio transport — subprocess lifecycle, line framing, negotiation ladder.
# ---------------------------------------------------------------------------

# Queued by the stdout pump on a _REPLY_MAX_BYTES breach; distinct from the
# None EOF sentinel so the reader reports the cause instead of "closed
# connection".
_STDIO_OVERSIZE = object()


class _StartupTimeout(RuntimeError):
    """The server never started reading, so a restart would only wait again."""


def _signal_group(proc: subprocess.Popen, sig: int) -> None:
    """Signal the server's whole process group. The direct child is often a
    launcher (uv run, uvx, npx), and signalling only that orphans the real
    server, which then holds its memory until the computer stops."""
    try:
        os.killpg(proc.pid, sig)
    except OSError:
        try:
            proc.send_signal(sig)
        except OSError:
            pass


def _kill_server(server_name: str, proc: subprocess.Popen) -> None:
    _signal_group(proc, signal.SIGKILL)
    # EOF for anything that left the group: our write end is the only one left.
    try:
        proc.stdin.close()
    except (OSError, ValueError):
        pass
    # An overlapped server's reader can report a death after the next call has
    # already started the replacement.
    with _locks_guard:
        if _server_processes.get(server_name) is proc:
            _server_processes.pop(server_name, None)
            _PROTO.pop(server_name, None)


def _request_unread(proc: subprocess.Popen) -> bool:
    """Whether bytes we wrote still sit in the server's stdin pipe.

    A server reads its first request once its loop is up, so unread bytes mean
    it is still starting, not hung. FIONREAD on a pipe's write end answers on
    Linux, where sandboxes run; elsewhere it reports 0 and this is False.
    """
    try:
        raw = fcntl.ioctl(proc.stdin.fileno(), termios.FIONREAD, b"\0\0\0\0")
    except (OSError, ValueError):
        return False
    return struct.unpack("i", raw)[0] > 0


def _crash_cause(proc: subprocess.Popen) -> str:
    """What a killed server said on stderr as it went, for the error that
    reports its closed connection: the tail, led by a hint when it crashed
    importing an MCP SDK module.

    Waits for the stderr drain first: the server can close its stdout, or
    its stdin under our write, before the drain thread has read the cause.
    The process is dead, so stderr ends promptly."""
    drain = getattr(proc, "mcp_stderr_drain", None)
    if drain is not None:
        drain.join(timeout=_STDERR_DRAIN_JOIN_S)
    stderr_tail = "\n".join(getattr(proc, "mcp_stderr_tail", ()))
    cause = ""
    if "No module named 'mcp." in stderr_tail:
        cause += (
            " — the server crashed importing an MCP SDK module its"
            " runtime does not provide (incompatible mcp version in"
            " its environment); launch it isolated via uvx/npx with"
            " pinned versions"
        )
    if stderr_tail:
        cause += f"\nserver stderr tail:\n{stderr_tail}"
    return cause


def _send_message(server_name: str, proc: subprocess.Popen, message: dict) -> None:
    try:
        proc.stdin.write(json.dumps(message) + "\n")
        proc.stdin.flush()
    except OSError as e:
        _kill_server(server_name, proc)
        # A server that crashed before it read the request closed its stdin:
        # the write fails where a read would have met EOF, with the same cause.
        error_msg = f"Failed to send request to MCP server {server_name}: {e}"
        error_msg += _crash_cause(proc)
        print(f"ERROR: {error_msg}", file=sys.stderr)  # noqa: T201
        raise RuntimeError(error_msg)


def _read_reply(
    server_name: str,
    proc: subprocess.Popen,
    want_id: int,
    timeout: float,
    startup: float = 0.0,
) -> dict:
    """Read the reply matching ``want_id``.

    Skips notifications and stale replies (abandoned ids from a prior timeout),
    answers server-initiated requests with -32601 (server->client requests are
    deprecated in 2026-07-28), and kills the process on timeout / EOF / oversize
    / invalid framing so the next call restarts cleanly. Lines come from the pump
    thread's queue, never select() — a burst of messages lands in Python's
    stdio buffer where select() on the fd would block forever.

    With ``startup`` (a handshake on a process that may still be starting),
    ``timeout`` runs from when the server is first seen reading, and a request
    still unread after ``startup`` seconds raises ``_StartupTimeout``.
    """
    started = time.monotonic()
    deadline = started + timeout
    listening = not startup
    refusals = 0
    while True:
        now = time.monotonic()
        if not listening:
            if not _request_unread(proc):
                listening = True
            elif now - started >= startup:
                _kill_server(server_name, proc)
                error_msg = (
                    f"MCP server {server_name} did not start within "
                    f"{startup:.0f}s [startup_timeout]"
                )
                print(f"ERROR: {error_msg}", file=sys.stderr)  # noqa: T201
                raise _StartupTimeout(error_msg)
            else:
                deadline = now + timeout
        remaining = deadline - now
        if remaining <= 0:
            _kill_server(server_name, proc)
            error_msg = f"MCP server {server_name} timed out after {timeout:.0f}s"
            print(f"ERROR: {error_msg}", file=sys.stderr)  # noqa: T201
            raise RuntimeError(error_msg)
        try:
            line = proc.mcp_stdout_queue.get(
                timeout=remaining if listening else min(remaining, _STARTUP_POLL_S)
            )
        except queue.Empty:
            continue
        if isinstance(line, str):
            # Consumed — retire it from the pump's outstanding-bytes budget.
            with proc.mcp_budget_lock:
                proc.mcp_outstanding[0] -= len(line)
        if line is _STDIO_OVERSIZE:
            _kill_server(server_name, proc)
            raise _ReplyError(
                f"MCP server {server_name}: unconsumed stdout exceeded "
                f"{_REPLY_MAX_BYTES} bytes without a matching reply",
                "reply_too_large",
            )
        if line is None:  # EOF sentinel from the pump thread
            _kill_server(server_name, proc)
            error_msg = f"MCP server {server_name} closed connection"
            error_msg += _crash_cause(proc)
            print(f"ERROR: {error_msg}", file=sys.stderr)  # noqa: T201
            raise RuntimeError(error_msg)
        try:
            message = json.loads(line)
        except json.JSONDecodeError:
            _kill_server(server_name, proc)
            error_msg = f"Invalid JSON from MCP server {server_name}: {line[:200]!r}"
            print(f"ERROR: {error_msg}", file=sys.stderr)  # noqa: T201
            raise RuntimeError(error_msg)
        if not isinstance(message, dict) or "id" not in message:
            continue  # notification (or junk) — never the reply
        if "method" in message:
            refusals += 1
            if refusals > _REFUSAL_MAX:
                _kill_server(server_name, proc)
                error_msg = (
                    f"MCP server {server_name} sent more than {_REFUSAL_MAX} "
                    "requests while a reply was pending [request_flood]"
                )
                print(f"ERROR: {error_msg}", file=sys.stderr)  # noqa: T201
                raise RuntimeError(error_msg)
            refusal = {
                "jsonrpc": "2.0",
                "id": message["id"],
                "error": {"code": -32601, "message": "Method not found"},
            }
            try:
                proc.stdin.write(json.dumps(refusal) + "\n")
                proc.stdin.flush()
            except OSError:
                pass
            continue
        if message.get("id") != want_id:
            continue  # stale reply from an abandoned request
        return message


def _spawn_mcp_process(server_name: str, discovery: bool = False) -> subprocess.Popen:
    """Spawn the server subprocess (no handshake, no registry publication)."""
    cfg = _server_cfg(server_name)
    cmd = [cfg.command] + _resolve_cmd_args(cfg, discovery=discovery)
    proc_env = _build_proc_env(cfg, discovery=discovery)

    proc = subprocess.Popen(
        cmd,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=proc_env,
        text=True,
        bufsize=1,  # Line buffered
        # Its own group, so a kill reaches a server started behind a launcher.
        # Not its own session: whoever bounds this client (the command check)
        # stops its session, and that has to take the servers with it.
        process_group=0,
    )

    # Drain stderr in background to prevent pipe buffer deadlock.
    # MCP servers log INFO to stderr; if the 64KB pipe buffer fills, the
    # server blocks on write(stderr) and can't respond on stdout. A bounded
    # tail is kept so a crash-on-spawn can report its cause.
    err_tail = collections.deque(maxlen=40)

    def _drain_stderr(p=proc, t=err_tail):
        # Capped readline, not line iteration: a stderr stream that never
        # newlines (a \r progress meter) would otherwise assemble one
        # unbounded line in memory before the tail truncation could apply.
        # The first piece of a line is exactly the head the tail keeps; the
        # rest of an overlong line is read and dropped.
        mid_line = False
        try:
            while True:
                piece = p.stderr.readline(_STDERR_LINE_MAX_BYTES)
                if not piece:
                    break
                if not mid_line:
                    t.append(piece.rstrip("\n")[:_STDERR_LINE_MAX_BYTES])
                mid_line = not piece.endswith("\n")
        except (OSError, ValueError):
            pass

    drain = threading.Thread(target=_drain_stderr, daemon=True)
    drain.start()
    proc.mcp_stderr_drain = drain
    proc.mcp_stderr_tail = err_tail

    # Pump stdout lines onto a queue: readers wait on the queue, not
    # select() on the fd, which goes quiet once a message burst has been
    # slurped into Python's stdio buffer.
    out_queue = queue.Queue()

    # The pump also bounds OUTSTANDING bytes — enqueued but not yet consumed by
    # a reader — because unbounded queue depth is the stdio twin of an unbounded
    # HTTP body. Readers retire what they dequeue, so a long-lived server may
    # stream any total volume; only bytes piling up unconsumed (one giant reply,
    # or junk with no reader waiting) breach the cap, kill the server, and let
    # the next call respawn it with an empty queue.
    budget_lock = threading.Lock()
    outstanding = [0]

    def _pump(p=proc, q=out_queue, lock=budget_lock, pending=outstanding):
        # Capped readline pieces, not line iteration: charging only COMPLETED
        # lines would let one no-newline flood assemble unbounded in memory
        # before the cap could bite. Pieces charge as they arrive (so the cap
        # bounds the partially-assembled line too); readline still returns the
        # moment a newline lands, so small replies keep their latency.
        buf: list[str] = []

        def give(item):
            # To the calls waiting on it, once the server answers several at once.
            with lock:
                replies = p.mcp_replies
                if replies is None:
                    q.put(item)
                    return
            replies.feed(item)

        try:
            while True:
                piece = p.stdout.readline(_STDIO_CHUNK_CHARS)
                if not piece:
                    break
                with lock:
                    pending[0] += len(piece)
                    over = pending[0] > _REPLY_MAX_BYTES
                if over:
                    give(_STDIO_OVERSIZE)
                    return
                buf.append(piece)
                if piece.endswith("\n"):
                    give("".join(buf))
                    buf = []
        except (OSError, ValueError):
            pass
        if buf:
            give("".join(buf))  # final unterminated line, as iteration yielded
        give(None)  # EOF sentinel

    proc.mcp_stdout_queue = out_queue
    proc.mcp_budget_lock = budget_lock
    proc.mcp_outstanding = outstanding
    proc.mcp_replies = None
    threading.Thread(target=_pump, daemon=True).start()

    return proc


def _server_identity(result: dict, *, modern: bool) -> dict | None:
    """What the server said it is, from either era's handshake result.

    Display-only per the spec, which is why every malformed shape reads as
    absent: a server that stamps nonsense here still serves tools, and refusing
    the connection over its business card would be the wrong trade.
    """
    if modern:
        meta = result.get("_meta")
        raw = meta.get(_SERVER_INFO_META_KEY) if isinstance(meta, dict) else None
    else:
        raw = result.get("serverInfo")
    return raw if isinstance(raw, dict) else None


def _legacy_initialize(server_name: str, proc: subprocess.Popen) -> dict:
    """Pre-2026 handshake; offer the newest legacy revision, adopt the reply's."""
    request = _legacy_init_request()
    _send_message(server_name, proc, request)
    response = _read_reply(
        server_name, proc, request["id"], _PROBE_TIMEOUT, startup=_STARTUP_TIMEOUT
    )
    if "error" in response:
        _kill_server(server_name, proc)
        msg = f"MCP initialization failed: {response['error']}"
        raise RuntimeError(msg)
    version = (response.get("result") or {}).get("protocolVersion") or _LEGACY_OFFER
    _send_message(
        server_name,
        proc,
        {
            "jsonrpc": "2.0",
            "method": "notifications/initialized",
        },
    )
    return {
        "mode": "legacy",
        "version": version,
        "session_id": None,
        "server_info": _server_identity(response.get("result") or {}, modern=False),
    }


def _negotiate_stdio(
    server_name: str, proc: subprocess.Popen, discovery: bool = False
) -> tuple:
    """server/discover probe with a bounded fallback ladder.

    Mutual modern version => modern. JSON-RPC method error => legacy initialize
    on the SAME stream (a pre-2026 server answered politely; no era latch).
    Discover ok but only legacy versions advertised => legacy initialize on a
    FRESH stream (the v2 server era-latched this connection on first request).
    Timeout / EOF / invalid framing => the probe may have crashed the server:
    restart once, then legacy initialize. Never started reading => slow, not
    legacy: fail without a restart. -32022 with a mutual version in its data =>
    retry discover once with that version.
    """
    version = _MODERN_VERSIONS[0]
    error = None
    for attempt in (1, 2):
        request = _modern_request("server/discover", {}, version)
        try:
            # A probe the server closed its stdin on is a probe it never
            # answered, as one it met with EOF: both restart once.
            _send_message(server_name, proc, request)
            response = _read_reply(
                server_name,
                proc,
                request["id"],
                _PROBE_TIMEOUT,
                startup=_STARTUP_TIMEOUT,
            )
        except _StartupTimeout:
            raise
        except RuntimeError:
            proc = _spawn_mcp_process(server_name, discovery=discovery)
            return proc, _legacy_initialize(server_name, proc)
        error = response.get("error")
        if error is None:
            result = response.get("result") or {}
            supported = result.get("supportedVersions") or []
            mutual = [v for v in _MODERN_VERSIONS if v in supported]
            if mutual:
                return proc, {
                    "mode": "modern",
                    "version": mutual[0],
                    "session_id": None,
                    "server_info": _server_identity(result, modern=True),
                }
            _kill_server(server_name, proc)
            proc = _spawn_mcp_process(server_name, discovery=discovery)
            return proc, _legacy_initialize(server_name, proc)
        code = error.get("code") if isinstance(error, dict) else None
        if code == -32022 and attempt == 1:
            data = error.get("data") or {}
            supported = data.get("supportedVersions") or []
            mutual = [v for v in _MODERN_VERSIONS if v in supported]
            if mutual:
                version = mutual[0]
                continue
        return proc, _legacy_initialize(server_name, proc)
    _kill_server(server_name, proc)
    msg = f"MCP server {server_name} rejected protocol negotiation: {error}"
    raise RuntimeError(msg)


def _ensure_stdio_server(server_name: str, discovery: bool = False) -> tuple:
    """Return (proc, proto); spawn + negotiate + publish is ONE lock-guarded
    transaction, so two racing cold starts produce exactly one process."""
    with _get_server_lock(server_name):
        proc = _server_processes.get(server_name)
        proto = _PROTO.get(server_name)
        if proc is not None and proc.poll() is None and proto is not None:
            return proc, proto
        if proc is not None:
            # A launcher that exited can leave its server running.
            _kill_server(server_name, proc)
        proc = _spawn_mcp_process(server_name, discovery=discovery)
        proc, proto = _negotiate_stdio(server_name, proc, discovery=discovery)
        with _locks_guard:
            _server_processes[server_name] = proc
            _PROTO[server_name] = proto
        return proc, proto


class _Replies:
    """The replies of a server that answers several calls at once, each handed
    to the call that sent its id. The stdout pump feeds it from the first call
    on, the handshake being over."""

    def __init__(self, server_name: str, proc: subprocess.Popen) -> None:
        self._name = server_name
        self._proc = proc
        self._guard = threading.Lock()
        self._waiting: dict[int, queue.Queue] = {}
        self._ended: Exception | None = None
        #: When a reply last came, or a call first waited for one.
        self._quiet_since = 0.0
        with proc.mcp_budget_lock:
            early = proc.mcp_stdout_queue
            leftover = [early.get_nowait() for _ in range(early.qsize())]
            proc.mcp_replies = self
        for item in leftover:
            self.feed(item)

    def expect(self, want_id: int) -> queue.Queue | None:
        """Where the reply will land, taken before the request is written. None
        when this server has ended, so the call needs another one."""
        with self._guard:
            if self._ended is not None:
                return None
            if not self._waiting:
                self._quiet_since = time.monotonic()
            slot = self._waiting[want_id] = queue.Queue(1)
            return slot

    def not_sent(self, want_id: int) -> None:
        with self._guard:
            self._waiting.pop(want_id, None)

    def take(self, want_id: int, slot: queue.Queue, sent: float, deadline: float) -> dict:
        try:
            reply = slot.get(timeout=max(0.0, deadline - time.monotonic()))
        except queue.Empty:
            reply = self._give_up(want_id, slot, sent, deadline)
        if isinstance(reply, Exception):
            raise reply
        return reply

    def _give_up(self, want_id: int, slot: queue.Queue, sent: float, deadline: float):
        now = time.monotonic()
        error = RuntimeError(
            f"MCP server {self._name} timed out after {max(0.0, deadline - sent):.0f}s"
        )
        with self._guard:
            if self._waiting.pop(want_id, None) is None:
                return slot.get()  # It came just now.
            # A server that answered nobody since this call was sent is stuck,
            # so the next call gets a new one. Calls sent with more time than
            # this one had are still owed theirs, up to a whole call's worth.
            stuck = self._quiet_since <= sent and (
                not self._waiting or now - self._quiet_since >= _CALL_TIMEOUT
            )
            if stuck:  # Marked at once, so no call joins it now.
                self._ended = self._ended or error
        if stuck:
            self._end(error)
        else:
            print(f"ERROR: {error}", file=sys.stderr)  # noqa: T201
            self._cancel(want_id)
        return error

    def _cancel(self, want_id: int) -> None:
        """Have the server drop a call nobody waits for, so that it is never
        working on more than the limit."""
        lock = _get_server_lock(self._name)
        # A server that isn't reading would block the write.
        if _request_unread(self._proc) or not lock.acquire(timeout=1.0):
            return
        note = {
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": {"requestId": want_id, "reason": "timed out"},
        }
        try:
            self._proc.stdin.write(json.dumps(note) + "\n")
            self._proc.stdin.flush()
        except (OSError, ValueError):
            pass
        finally:
            lock.release()

    def feed(self, line) -> None:
        if isinstance(line, str):
            with self._proc.mcp_budget_lock:
                self._proc.mcp_outstanding[0] -= len(line)
        if line is _STDIO_OVERSIZE:
            return self._end(
                _ReplyError(
                    f"MCP server {self._name}: a reply exceeded {_REPLY_MAX_BYTES} bytes",
                    "reply_too_large",
                )
            )
        if line is None:
            _kill_server(self._name, self._proc)
            error_msg = f"MCP server {self._name} closed connection"
            return self._end(RuntimeError(error_msg + _crash_cause(self._proc)))
        try:
            message = json.loads(line)
        except json.JSONDecodeError:
            error_msg = f"Invalid JSON from MCP server {self._name}: {line[:200]!r}"
            return self._end(RuntimeError(error_msg))
        # Notifications, and requests, which a server of ours never sends.
        if not isinstance(message, dict) or "id" not in message or "method" in message:
            return
        with self._guard:
            self._quiet_since = time.monotonic()
            slot = self._waiting.pop(message["id"], None)
        if slot is not None:
            slot.put(message)

    def _end(self, error: Exception) -> None:
        """Stop the server and fail every call still waiting on it."""
        with self._guard:
            self._ended = self._ended or error
            if self._ended is not error:
                return
            waiting, self._waiting = self._waiting, {}
        print(f"ERROR: {error}", file=sys.stderr)  # noqa: T201
        _kill_server(self._name, self._proc)
        for slot in waiting.values():
            slot.put(error)


def _stdio_reply(
    server_name: str,
    tool_name: str,
    arguments: dict[str, Any],
    timeout: float = _CALL_TIMEOUT,
) -> dict:
    """The raw JSON-RPC reply from a stdio server.

    Separate from the settling half because the supervisor runs this side in a
    different process from the one that traces and unwraps: the trace budget is
    per execution, so it has to stay in the execution's own interpreter.
    """
    # Queue wait and request/reply share one clock. The daemon normally owns
    # the outer queue, while this also keeps the in-process fallback bounded.
    deadline = time.monotonic() + max(0.0, timeout)
    limit = _server_cfg(server_name).concurrent_calls
    # Waited for before the lock, which the calls already open need.
    turns = _get_call_turns(server_name, limit)
    if not turns.acquire(timeout=max(0.0, deadline - time.monotonic())):
        raise RuntimeError(
            f"MCP server {server_name} call expired waiting for its queue "
            "[queue_timeout]"
        )
    try:
        return _ask_stdio(server_name, tool_name, arguments, limit, deadline)
    finally:
        turns.release()


def _ask_stdio(
    server_name: str,
    tool_name: str,
    arguments: dict[str, Any],
    limit: int,
    deadline: float,
) -> dict:
    lock = _get_server_lock(server_name)
    if not lock.acquire(timeout=max(0.0, deadline - time.monotonic())):
        raise RuntimeError(
            f"MCP server {server_name} call expired waiting for its queue "
            "[queue_timeout]"
        )
    try:
        while True:
            proc, proto = _ensure_stdio_server(server_name)

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError(
                    f"MCP server {server_name} call expired before dispatch [queue_timeout]"
                )

            params = {"name": tool_name, "arguments": arguments}
            if proto["mode"] == "modern":
                request = _modern_request("tools/call", params, proto["version"])
            else:
                request = _legacy_request("tools/call", params)

            if limit == 1:
                _send_message(server_name, proc, request)
                return _read_reply(server_name, proc, request["id"], remaining)

            # Only starting the server and writing the request take turns.
            replies = proc.mcp_replies or _Replies(server_name, proc)
            slot = replies.expect(request["id"])
            if slot is not None:
                break
            _kill_server(server_name, proc)
        sent = time.monotonic()
        try:
            _send_message(server_name, proc, request)
        except BaseException:
            replies.not_sent(request["id"])
            raise
    finally:
        lock.release()
    return replies.take(request["id"], slot, sent, deadline)


def _call_mcp_tool_stdio(
    server_name: str, tool_name: str, arguments: dict[str, Any]
) -> Any:
    """Call an MCP tool via stdio transport (subprocess)."""
    try:
        response = _stdio_reply(server_name, tool_name, arguments)
        return _settle_reply(response, server_name, tool_name, arguments)

    except Exception as e:  # noqa: BLE001 - Top-level error handler for MCP tool call
        _log_call_failure("_call_mcp_tool_stdio", e, server_name, tool_name, arguments)
        raise


# ---------------------------------------------------------------------------
# HTTP transport — spec headers, bounded reply reading, negotiation.
# ---------------------------------------------------------------------------


# Header names a configured header map must never supply. The protocol-owned
# ones would silently desync the wire header from the body ``_meta`` (or forge
# a session); the framing ones belong to whoever frames the request, and
# dict-key casing would even send both spellings. Mirrors the host's
# ``egress_guard.RESERVED_HEADERS`` value for value, spelled out because this
# module is uploaded into the sandbox and cannot import server code. A unit
# test pins the two equal, so a row reads the same on every path that sends it.
_RESERVED_HEADERS = frozenset(
    {
        "host",
        "content-length",
        "transfer-encoding",
        "connection",
        "te",
        "upgrade",
        "expect",
        "content-encoding",
        "mcp-protocol-version",
        "mcp-method",
        "mcp-name",
        "mcp-session-id",
    }
)


def _mcp_headers(method: str, mcp_name: str, proto: dict, extra: dict) -> dict:
    """Spec headers for one HTTP request. Modern adds Mcp-Method/Mcp-Name
    (MCP-Protocol-Version must equal the body _meta); legacy echoes the
    captured Mcp-Session-Id. Configured headers are applied last, minus the
    reserved names. Tool-declared x-mcp-header params are not
    emitted — a known limitation for third-party servers that rely on them."""
    headers = {"Accept": "application/json, text/event-stream"}
    headers["MCP-Protocol-Version"] = proto["version"]
    if proto["mode"] == "modern":
        headers["Mcp-Method"] = method
        if mcp_name:
            try:
                mcp_name.encode("ascii")
            except UnicodeEncodeError:
                raise RuntimeError(
                    f"Non-ASCII MCP name {mcp_name!r}: the base64 Mcp-Name "
                    "sentinel form is not supported by this client"
                )
            headers["Mcp-Name"] = mcp_name
    elif proto.get("session_id"):
        headers["Mcp-Session-Id"] = proto["session_id"]
    for name, value in (extra or {}).items():
        if name.lower() in _RESERVED_HEADERS:
            continue
        headers[name] = value
    return headers


# A single HTTP reply (JSON body or the SSE frames up to the matching message)
# is read incrementally so _REPLY_MAX_BYTES and the deadline below can bite: a
# direct (non-relay) HTTP server is untrusted, and httpx's read timeout resets
# on every byte — so without these a flooding server OOMs the interpreter and a
# slow-drip server hangs it forever. Relay-bound traffic is already time-capped
# by the relay's own wall clock; this is the guard for everything else.


def _deadline_exceeded(deadline: float | None) -> bool:
    return deadline is not None and time.monotonic() > deadline


def _phase_deadline(
    outer: float, *, cap: float | None = None, floor: float = 0.0
) -> float:
    """Deadline for the next phase of a multi-phase exchange.

    ``cap`` bounds what a single phase may take out of the outer budget;
    ``floor`` guarantees the phase after it a usable clock, because a slow
    first phase must not silently expire the fallback that exists to rescue it.
    """
    now = time.monotonic()
    remaining = outer - now
    if cap is not None:
        remaining = min(remaining, cap)
    return now + max(remaining, floor)


class _ReplyError(RuntimeError):
    """A reply this client refused to read: too slow, too large or malformed.

    The server answered, so the request is never resent: the deadline or size
    cap that stopped this read would stop the next one too.
    """

    def __init__(self, message: str, reason: str) -> None:
        super().__init__(f"{message} [{reason}]")
        self.reason = reason


def _parse_http_reply(
    response, want_id: int, server_name: str, deadline: float | None = None
) -> dict:
    """Extract the JSON-RPC reply from a JSON or SSE-framed HTTP response.

    The response must be a streamed httpx response so the body is consumed
    incrementally under the size cap and ``deadline`` (a total-exchange wall
    clock that httpx's per-read timeout can't provide). SSE parsing joins
    multiline data: fields per the eventsource spec, skips comment/priming
    frames and interleaved notifications, and returns the first id match.
    """
    ctype = (response.headers.get("content-type") or "").split(";")[0].strip().lower()
    if ctype != "text/event-stream":
        # A JSON body carries exactly one message, so unlike the SSE scan there
        # is nothing to skip past: anything but the awaited reply is a broken
        # server and gets a named refusal instead of flowing on as the result.
        body = _read_body_capped(response, server_name, deadline)
        try:
            message = json.loads(body)
        except json.JSONDecodeError:
            msg = f"Invalid JSON from MCP server {server_name}: {body[:200]!r}"
            raise _ReplyError(msg, "invalid_reply")
        if not isinstance(message, dict):
            msg = (
                f"MCP server {server_name}: HTTP reply is not a JSON-RPC message object"
            )
            raise _ReplyError(msg, "invalid_reply")
        if "method" in message and "id" in message:
            msg = (
                f"MCP server {server_name}: server-initiated request "
                f"{message['method']!r} is not supported by this client"
            )
            raise _ReplyError(msg, "unsupported_server_request")
        if "method" in message or message.get("id") != want_id:
            msg = (
                f"MCP server {server_name}: HTTP reply did not answer "
                f"request id {want_id}"
            )
            raise _ReplyError(msg, "mismatched_reply")
        return message

    def _frame_reply(payload):
        try:
            message = json.loads(payload)
        except json.JSONDecodeError:
            return None
        if not isinstance(message, dict):
            return None
        if "method" in message and "id" in message:
            # Server-initiated request (sampling/elicitation): unsupported —
            # fail fast instead of scanning on until the stream times out.
            msg = (
                f"MCP server {server_name}: server-initiated request "
                f"{message['method']!r} is not supported by this client"
            )
            raise _ReplyError(msg, "unsupported_server_request")
        if message.get("id") == want_id and "method" not in message:
            return message
        return None

    data_lines = []
    line_parts: list[str] = []
    seen = 0

    def _consume_line(line):
        """One framed SSE line; returns the matching reply or None."""
        if line == "":
            if data_lines:
                reply = _frame_reply("\n".join(data_lines))
                data_lines.clear()
                return reply
            return None
        if line.startswith(":"):
            return None  # comment / keep-alive priming
        if line.startswith("data:"):
            data_lines.append(line[5:].lstrip(" "))
        # other SSE fields (event:, id:, retry:) never carry the payload
        return None

    # Chunked, never line-iterated: iter_lines() buffers an unterminated line
    # without limit inside httpx, so a newline-free flood would blow past both
    # guards below. Chunks arrive at the transport's read granularity, which
    # the server does not control.
    for chunk in response.iter_text():
        if _deadline_exceeded(deadline):
            raise _ReplyError(
                f"MCP server {server_name}: SSE read exceeded the deadline "
                "before a matching reply",
                "stream_deadline",
            )
        seen += len(chunk)
        if seen > _REPLY_MAX_BYTES:
            raise _ReplyError(
                f"MCP server {server_name}: SSE stream exceeded "
                f"{_REPLY_MAX_BYTES} bytes without a matching reply",
                "reply_too_large",
            )
        while chunk:
            newline = chunk.find("\n")
            if newline < 0:
                line_parts.append(chunk)
                break
            line_parts.append(chunk[:newline])
            chunk = chunk[newline + 1 :]
            line = "".join(line_parts).rstrip("\r")
            line_parts.clear()
            reply = _consume_line(line)
            if reply is not None:
                return reply
    if line_parts:
        _consume_line("".join(line_parts).rstrip("\r"))
    if data_lines:
        reply = _frame_reply("\n".join(data_lines))
        if reply is not None:
            return reply
    msg = f"MCP server {server_name}: SSE stream ended without a matching reply"
    raise _ReplyError(msg, "no_reply")


def _read_body_capped(response, server_name: str, deadline: float | None) -> bytes:
    """Read a non-SSE response body incrementally under the size cap + deadline."""
    chunks = []
    seen = 0
    for chunk in response.iter_bytes():
        if _deadline_exceeded(deadline):
            raise _ReplyError(
                f"MCP server {server_name}: HTTP read exceeded the deadline",
                "stream_deadline",
            )
        seen += len(chunk)
        if seen > _REPLY_MAX_BYTES:
            raise _ReplyError(
                f"MCP server {server_name}: HTTP reply exceeded "
                f"{_REPLY_MAX_BYTES} bytes",
                "reply_too_large",
            )
        chunks.append(chunk)
    return b"".join(chunks)


# ---------------------------------------------------------------------------
# Data-token servers: builtin http servers that authenticate with the
# computer's own data token instead of a credential of their own.
# ---------------------------------------------------------------------------

# A pause the server asks for is waited out in place only while it is short,
# so one call never stalls for longer than the agent would take to retry it.
_DATA_TOKEN_MAX_WAIT_S = 10.0
_DATA_TOKEN_RATE_RETRIES = 2
_DATA_TOKEN_RATE_PAUSE_S = 1.0
# The pauses before each resend after a failure that never reached a tool,
# about 7.5 s in all: long enough that a rolling restart or a few seconds of
# outage costs the call latency rather than the call. Each is jittered so the
# computers that lost the service together do not all come back together.
_DATA_TOKEN_TRANSIENT_BACKOFF_S = (0.5, 1.0, 2.0, 4.0)
_DATA_TOKEN_JITTER = 0.2
_DATA_TOKEN_TRANSIENT_STATUSES = frozenset({502, 503, 504})
# What _post answers itself; any other reply is the caller's.
_DATA_TOKEN_REFUSALS = frozenset({401, 403, 429}) | _DATA_TOKEN_TRANSIENT_STATUSES
# Failures before any reply: nothing ran, or the connection died under it, so a
# resend is safe and likely to land. A read timeout is absent on purpose: that
# request is still running at the server, and a resend spends its vendor quota
# and its budget a second time.
_DATA_TOKEN_TRANSIENT_ERRORS = (
    httpx.ConnectError,
    httpx.ConnectTimeout,
    httpx.RemoteProtocolError,
    httpx.ReadError,
    httpx.WriteError,
)
# Short against the budgets, so a connect that timed out can still be retried.
_DATA_TOKEN_CONNECT_TIMEOUT_S = 10.0
# A refused reply's body is read before the connection is let go (see _drain).
# Error bodies run to a few KiB; a larger one is left unread and its connection
# closed, since reading it would cost more than the handshake it saves.
_DATA_TOKEN_DRAIN_MAX_BYTES = 64 * 1024
_DATA_TOKEN_DRAIN_S = 0.5

# One pooled client per process for every data-token server, since they are all
# the one data service: a client per call pays a TCP connect, and in production
# a TLS handshake, on every call. Held with its pid, because a forked child
# writing into the parent's sockets would corrupt both sides' streams.
_data_client_lock = threading.Lock()
_data_client_held: dict = {}


def _ca_file() -> str:
    """The certificates HTTPS is checked against, where the computer names its
    own. A client reads them once, and they change under a daemon that a paused
    computer brings back on another host (``daytona_v2_runtime``)."""
    return os.environ.get("SSL_CERT_FILE", "")


def _data_client() -> httpx.Client:
    held = _data_client_held
    try:
        owner = (os.getpid(), _file_stamp(os.stat(_ca_file())))
    except OSError:
        owner = (os.getpid(), None)
    if held.get("owner") != owner:
        with _data_client_lock:
            if held.get("owner") != owner:
                # Never closed here: an inherited client's sockets are the
                # parent's, and closing them would end its connections; one
                # from before the certificates changed may be mid-call.
                held.update(client=httpx.Client(timeout=_HTTP_CALL_BUDGET), owner=owner)
    return held["client"]


def _forget_data_client_after_fork() -> None:
    # A lock held by another thread at the fork stays held in the child forever.
    global _data_client_lock
    _data_client_lock = threading.Lock()
    _data_client_held.clear()


def _close_data_client() -> None:
    held = _data_client_held
    if held.get("owner", (None,))[0] == os.getpid():
        held.pop("client").close()


os.register_at_fork(after_in_child=_forget_data_client_after_fork)
atexit.register(_close_data_client)


def _client_for(cfg, timeout: float):
    """The client for one exchange: the pooled one for a data-token server.

    Every other server gets a client of its own per exchange, as before. Their
    origins are unrelated, and relay-bound ones share the relay's origin, so a
    shared client would carry one server's cookies into another's requests.
    """
    if cfg.data_token:
        return contextlib.nullcontext(_data_client())
    return httpx.Client(timeout=timeout)


# The daemon calls on threads, and the file is replaced (never edited) when the
# token rotates, so a changed stamp is the one signal to read it again.
_data_token_lock = threading.Lock()
_data_token_cache: dict = {}


class _DataTokenError(RuntimeError):
    """A data-token server's failure, carrying the error envelope it returns."""

    def __init__(self, code: str, detail: str, **context: Any) -> None:
        super().__init__(f"[{code}] {detail}")
        self.envelope = {"error": code, "detail": detail, **context}


def _file_stamp(st: os.stat_result) -> tuple:
    return (st.st_ino, st.st_mtime_ns, st.st_size)


def _data_token() -> str:
    try:
        stamp = _file_stamp(os.stat(_MCP_TOKENS_FILE))
    except OSError:
        raise _DataTokenError(
            "auth_failed", "this computer has no data token yet; retry shortly"
        ) from None
    with _data_token_lock:
        if _data_token_cache.get("stamp") == stamp:
            return _data_token_cache["token"]
        try:
            with open(_MCP_TOKENS_FILE, encoding="utf-8") as fh:
                # Stamped from the open file, so the cache never pairs a token
                # with the stamp of a replacement written in between.
                stamp = _file_stamp(os.fstat(fh.fileno()))
                payload = json.load(fh)
        except (OSError, ValueError):
            raise _DataTokenError(
                "auth_failed", "this computer's data token could not be read"
            ) from None
        token = payload.get("access_token") if isinstance(payload, dict) else None
        token = token.strip() if isinstance(token, str) else ""
        if not token or not (token.isascii() and token.isprintable()):
            raise _DataTokenError(
                "auth_failed", "this computer's data token file holds no usable token"
            )
        _data_token_cache.clear()
        _data_token_cache.update(stamp=stamp, token=token)
        return token


def _drop_data_token() -> None:
    with _data_token_lock:
        _data_token_cache.clear()


def _bearer_headers() -> dict:
    return {"Authorization": "Bearer " + _data_token()}


def _retry_after_s(response) -> float | None:
    """The pause the server asked for, in seconds, or None when it named none."""
    value = (response.headers.get("retry-after") or "").strip()
    if not value:
        return None
    try:
        seconds = float(value)
    except ValueError:
        try:
            when = email.utils.parsedate_to_datetime(value)
        except (TypeError, ValueError):
            return None
        if when.tzinfo is None:
            when = when.replace(tzinfo=datetime.timezone.utc)
        seconds = (when - datetime.datetime.now(datetime.timezone.utc)).total_seconds()
    return max(0.0, seconds) if math.isfinite(seconds) else None


def _auth_challenge(response) -> dict:
    match = _re.search(
        r'error="?([A-Za-z_]+)', response.headers.get("www-authenticate") or ""
    )
    return {"reason": match.group(1)} if match else {}


def _resend_pause(deadline: float, pause: float) -> float | None:
    """``pause`` when a resend after it still fits the budget, else None.

    A resend needs ``_HTTP_PHASE_FLOOR`` of the budget left for its reply, so
    waiting closer to the deadline would only turn this failure into a timeout.
    """
    if time.monotonic() + pause + _HTTP_PHASE_FLOOR > deadline:
        return None
    return pause


def _transient_pause(
    attempt: int, deadline: float, asked: float | None = None
) -> float | None:
    """The wait before transient resend ``attempt + 1``, or None to give up."""
    if attempt >= len(_DATA_TOKEN_TRANSIENT_BACKOFF_S):
        return None
    if asked is None:
        pause = _DATA_TOKEN_TRANSIENT_BACKOFF_S[attempt] * random.uniform(
            1 - _DATA_TOKEN_JITTER, 1 + _DATA_TOKEN_JITTER
        )
    elif asked > _DATA_TOKEN_MAX_WAIT_S:
        return None
    else:
        pause = _stretched(asked)
    return _resend_pause(deadline, pause)


def _stretched(pause: float) -> float:
    """``pause`` lengthened by up to ``_DATA_TOKEN_JITTER``, never shortened.

    A pause the server named is a floor, but calls it refused together would
    otherwise all resend in the same instant and meet the same refusal.
    """
    return pause * random.uniform(1, 1 + _DATA_TOKEN_JITTER)


def _drain(response, deadline: float) -> None:
    """Read a refused reply's small body, so its connection goes back to the pool.

    httpx closes a connection whose reply was left unread, so every resend after
    a 401, 429 or gateway error, and the call after one that ended in an
    envelope, would open a new one: in production a TLS handshake through the
    edge, just when the service is failing or limiting. Bounded so it never costs
    the call: a body over ``_DATA_TOKEN_DRAIN_MAX_BYTES`` is left unread; each
    read waits at most ``_DATA_TOKEN_DRAIN_S`` and the loop stops that long in,
    so a trickling body costs at most twice that, and a drain starts only with
    that much budget left. An abandoned drain closes the connection, as before.
    """
    if response.is_stream_consumed or response.is_closed:
        return
    declared = response.headers.get("content-length")
    if declared is not None and not (
        declared.isdigit() and int(declared) <= _DATA_TOKEN_DRAIN_MAX_BYTES
    ):
        return
    start = time.monotonic()
    if deadline - start < 2 * _DATA_TOKEN_DRAIN_S:
        return
    # httpcore takes the read timeout from the request when the body read
    # begins, so lowering it now bounds this body's reads and nothing else.
    timeouts = response.request.extensions.get("timeout")
    if isinstance(timeouts, dict):
        response.request.extensions["timeout"] = {
            **timeouts,
            "read": _DATA_TOKEN_DRAIN_S,
        }
    seen = 0
    try:
        for chunk in response.iter_raw():
            seen += len(chunk)
            if (
                seen > _DATA_TOKEN_DRAIN_MAX_BYTES
                or time.monotonic() - start > _DATA_TOKEN_DRAIN_S
            ):
                return
    except httpx.HTTPError:
        return


@contextlib.contextmanager
def _post(client, cfg, url: str, body: dict, headers: dict, *, deadline: float):
    """POST one MCP message, under the data-token failure policy when it applies.

    Only a data-token server is ever resent: it serves read-only data, so a
    resend cannot repeat an effect. Any other server's request goes out exactly
    once, because a tools/call that reached it may already have acted. A 401
    gets one resend with the token read from the file again, the cache dropped
    even when the file looks unchanged: the host may have replaced the token
    while this request was in flight.

    ``deadline`` is the exchange's whole budget, the caller's reply read
    included, so every resend, pause and per-send timeout is cut to fit it.
    """
    if not cfg.data_token:
        with client.stream("POST", url, json=body, headers=headers) as response:
            yield response
        return
    auth_reread = False
    rate_retries = 0
    transient = 0
    while True:
        # Restamped per send: the file may have rotated since the caller
        # resolved its headers, and the cached read costs one stat.
        headers = {**headers, **_bearer_headers()}
        remaining = max(deadline - time.monotonic(), 1.0)
        timeout = httpx.Timeout(
            remaining, connect=min(_DATA_TOKEN_CONNECT_TIMEOUT_S, remaining)
        )
        with contextlib.ExitStack() as stack:
            try:
                response = stack.enter_context(
                    client.stream(
                        "POST", url, json=body, headers=headers, timeout=timeout
                    )
                )
            except _DATA_TOKEN_TRANSIENT_ERRORS as exc:
                pause = _transient_pause(transient, deadline)
                if pause is None:
                    raise _DataTokenError(
                        "upstream_error",
                        f"the data service is unreachable ({type(exc).__name__})",
                    ) from exc
                transient += 1
                response = None
            if response is not None:
                status = response.status_code
                if status not in _DATA_TOKEN_REFUSALS:
                    try:
                        yield response
                    finally:
                        if not 200 <= status < 300:
                            # The caller raises on it, so the call ends in an
                            # envelope; drained for the next call's sake.
                            _drain(response, deadline)
                    return
                # Before the verdict, so its budget checks count the drain.
                _drain(response, deadline)
                if status == 401:
                    pause = 0.0
                    if auth_reread or _resend_pause(deadline, pause) is None:
                        raise _DataTokenError(
                            "auth_failed",
                            "the data service refused this computer's data token;"
                            " a fresh token is delivered automatically, so retry"
                            " later",
                            **_auth_challenge(response),
                        )
                    auth_reread = True
                    _drop_data_token()
                elif status == 403:
                    raise _DataTokenError(
                        "auth_failed",
                        "this computer's data token does not grant this data",
                        **_auth_challenge(response),
                    )
                elif status == 429:
                    asked = _retry_after_s(response)
                    wait = _DATA_TOKEN_RATE_PAUSE_S if asked is None else asked
                    pause = _stretched(wait)
                    if (
                        rate_retries >= _DATA_TOKEN_RATE_RETRIES
                        or wait > _DATA_TOKEN_MAX_WAIT_S
                        or _resend_pause(deadline, pause) is None
                    ):
                        context = {}
                        if asked is not None:
                            context["retry_after_seconds"] = math.ceil(asked)
                        raise _DataTokenError(
                            "rate_limited",
                            # The service counts per user, so every computer
                            # of the account shares this limit.
                            "the data service is rate limiting this account",
                            **context,
                        )
                    rate_retries += 1
                else:
                    pause = _transient_pause(
                        transient, deadline, _retry_after_s(response)
                    )
                    if pause is None:
                        raise _DataTokenError(
                            "upstream_error",
                            f"the data service is unavailable (HTTP {status})",
                            status=status,
                        )
                    transient += 1
        time.sleep(pause)


def _failure_name(exc: Exception) -> str:
    """What an envelope's detail names a transport or reply failure by."""
    return exc.reason if isinstance(exc, _ReplyError) else type(exc).__name__


def _envelope_reply(envelope: dict) -> dict:
    """A tools/call reply whose value is ``envelope``.

    Returned as a value, the shape the market-data tools give their own
    failures, so agent code branches on ``error`` either way; ``isError`` keeps
    it out of provenance.
    """
    return {
        "jsonrpc": "2.0",
        "id": None,
        "result": {
            "content": [{"type": "text", "text": json.dumps(envelope)}],
            "structuredContent": envelope,
            "isError": True,
        },
    }


# A data-token server's last failed handshake, as (finished at, envelope).
_handshake_failures: dict[str, tuple[float, dict]] = {}


def _ensure_http_server(server_name: str, discovery: bool = False) -> dict:
    """Negotiate (once per interpreter) and return the server's proto state.

    Under the server's lock: the daemon runs calls on threads, and two first
    calls racing here would both initialize and one would overwrite the
    other's negotiated session. A data-token handshake retries for seconds while
    the service is down, so a call that waited on the lock while one failed
    takes that failure instead of running the whole cycle again; a call that
    starts after it tries afresh.
    """
    started = time.monotonic()
    with _get_server_lock(server_name):
        failed = _handshake_failures.get(server_name)
        if failed is not None and failed[0] > started:
            context = dict(failed[1])
            raise _DataTokenError(
                context.pop("error"), context.pop("detail"), **context
            )
        try:
            proto = _negotiate_http_server(server_name, discovery)
        except _DataTokenError as exc:
            _handshake_failures[server_name] = (time.monotonic(), exc.envelope)
            raise
        _handshake_failures.pop(server_name, None)
        return proto


def _negotiate_http_server(server_name: str, discovery: bool) -> dict:
    """HTTP is stateless per POST, so a failed discover probe needs no restart:
    the legacy initialize simply goes out as a fresh request, on a deadline of
    its own so a probe that hung cannot condemn it.
    """
    proto = _PROTO.get(server_name)
    if proto is not None:
        return proto

    cfg = _server_cfg(server_name)
    if not cfg.url and not cfg.relay_bound:
        msg = f"Remote MCP server {server_name} has no URL configured"
        raise ValueError(msg)

    url, _headers = _resolve_http(cfg, discovery=discovery)

    version = _MODERN_VERSIONS[0]
    probe_note = ""
    try:
        with _client_for(cfg, _HTTP_EXCHANGE_BUDGET) as client:
            outer = time.monotonic() + _HTTP_EXCHANGE_BUDGET
            probe = _modern_request("server/discover", {}, version)
            probe_headers = _mcp_headers(
                "server/discover",
                "",
                {"mode": "modern", "version": version, "session_id": None},
                _headers,
            )
            reply = None
            try:
                with _post(
                    client, cfg, url, probe, probe_headers, deadline=outer
                ) as response:
                    if response.status_code < 400:
                        reply = _parse_http_reply(
                            response,
                            probe["id"],
                            server_name,
                            # Mirrors the stdio probe budget: a silent or
                            # drip-feeding server costs one bounded probe, never
                            # the whole handshake.
                            _phase_deadline(outer, cap=_PROBE_TIMEOUT),
                        )
            except _DataTokenError:
                # Already retried under its own policy; the legacy initialize
                # would only meet the same refusal.
                raise
            except (httpx.HTTPError, RuntimeError, ValueError) as probe_exc:
                if "stream_deadline" in str(probe_exc):
                    # Name the phase that actually stalled, or the fallback
                    # below gets blamed for the probe's failure.
                    probe_note = (
                        " (the server/discover probe stalled first"
                        " [discover_probe_timeout])"
                    )
                reply = None
            if isinstance(reply, dict) and "result" in reply:
                supported = (reply["result"] or {}).get("supportedVersions") or []
                mutual = [v for v in _MODERN_VERSIONS if v in supported]
                if mutual:
                    proto = {
                        "mode": "modern",
                        "version": mutual[0],
                        "session_id": None,
                        "server_info": _server_identity(
                            reply["result"] or {}, modern=True
                        ),
                    }
                    _PROTO[server_name] = proto
                    return proto

            init = _legacy_init_request()
            relay_auth_retried = False
            while True:
                # Fresh per-attempt clock: the probe above (and a relay-auth
                # retry below) already spent part of the outer budget, and an
                # initialize born expired is refused before its first chunk.
                init_deadline = _phase_deadline(outer, floor=_HTTP_PHASE_FLOOR)
                init_headers = {"Accept": "application/json, text/event-stream"}
                init_headers.update(_headers)
                with _post(
                    client, cfg, url, init, init_headers, deadline=init_deadline
                ) as response:
                    if (
                        response.headers.get("x-relay-error") == "relay_auth"
                        and not relay_auth_retried
                    ):
                        # Every execute_code runs in a fresh interpreter with an
                        # empty _PROTO, so the handshake — not the tool call — is
                        # where a concurrent host re-mint is usually raced. Re-read
                        # the credential file and retry once, as tools/call does.
                        relay_auth_retried = True
                        url, _headers = _resolve_http(cfg, discovery=discovery)
                        continue
                    _msg = _relay_error(response, server_name)
                    if _msg:
                        raise RuntimeError(_msg)
                    response.raise_for_status()
                    session_id = response.headers.get("mcp-session-id")
                    reply = _parse_http_reply(
                        response, init["id"], server_name, init_deadline
                    )
                break
            if "error" in reply:
                msg = f"MCP HTTP initialization failed: {reply['error']}"
                raise RuntimeError(msg)
            adopted = (reply.get("result") or {}).get(
                "protocolVersion"
            ) or _LEGACY_OFFER
            proto = {
                "mode": "legacy",
                "version": adopted,
                "session_id": session_id,
                "server_info": _server_identity(
                    reply.get("result") or {}, modern=False
                ),
            }
            notif_headers = _mcp_headers(
                "notifications/initialized", "", proto, _headers
            )
            # Streamed and never read: the reply is discarded either way, and
            # buffering it would hand an unbounded body to the interpreter.
            with _post(
                client,
                cfg,
                url,
                {"jsonrpc": "2.0", "method": "notifications/initialized"},
                notif_headers,
                deadline=_phase_deadline(outer, floor=_HTTP_PHASE_FLOOR),
            ):
                pass
        _PROTO[server_name] = proto
        return proto

    except _DataTokenError:
        raise
    except Exception as e:  # noqa: BLE001 - Re-raising as RuntimeError with context
        if cfg.data_token and isinstance(e, (httpx.HTTPError, _ReplyError)):
            raise _DataTokenError(
                "upstream_error",
                f"the data service failed the handshake ({_failure_name(e)})",
            ) from e
        msg = f"Failed to initialize remote MCP server {server_name}: {e}{probe_note}"
        # No tools/call goes out before the session opens.
        raise _NotSent(msg) from e


def _call_mcp_tool_http(
    server_name: str, tool_name: str, arguments: dict[str, Any]
) -> Any:
    """Call an MCP tool via streamable HTTP transport."""
    try:
        result = _http_exchange(server_name, tool_name, arguments)
        return _settle_reply(result, server_name, tool_name, arguments)

    except Exception as e:  # noqa: BLE001 - Top-level error handler for MCP tool call
        # A refusal's text says all there is; nothing ran to dump.
        if not isinstance(e, _NotSent):
            _log_call_failure(
                "_call_mcp_tool_http", e, server_name, tool_name, arguments
            )
        raise


def _http_exchange(server_name: str, tool_name: str, arguments: dict[str, Any]) -> dict:
    """One tools/call over streamable HTTP, with its bounded recoveries.

    A data-token server's failure comes back as an error-envelope reply rather
    than an exception: through the daemon an exception after the ack reads as
    "the call may have run", which is noise for read-only data, and the agent's
    code already branches on the envelope. A reply the server did give, a
    JSON-RPC error included, is returned and settled as any server's is.
    """
    if not _server_cfg(server_name).data_token:
        return _http_tools_call(server_name, tool_name, arguments)
    try:
        return _http_tools_call(server_name, tool_name, arguments)
    except _DataTokenError as exc:
        return _envelope_reply(exc.envelope)
    except (httpx.HTTPError, _ReplyError) as exc:
        envelope = {
            "error": "upstream_error",
            "detail": f"the data service call failed ({_failure_name(exc)})",
        }
        if isinstance(exc, httpx.HTTPStatusError):
            envelope["status"] = exc.response.status_code
        return _envelope_reply(envelope)


def _http_tools_call(
    server_name: str, tool_name: str, arguments: dict[str, Any]
) -> dict:
    """``_http_tools_send``, with a refusal named after the call it stopped."""
    try:
        return _http_tools_send(server_name, tool_name, arguments)
    except _NotSent as exc:
        if exc.call is not None:
            raise
        raise _NotSent(exc.why, f"{server_name}.{tool_name}") from exc


def _http_tools_send(
    server_name: str, tool_name: str, arguments: dict[str, Any]
) -> dict:
    # Negotiate once per interpreter, then speak the agreed era
    proto = _ensure_http_server(server_name)

    cfg = _server_cfg(server_name)
    url, _headers = _resolve_http(cfg)

    params = {"name": tool_name, "arguments": arguments}

    def _build(p: dict) -> dict:
        return (
            _modern_request("tools/call", params, p["version"])
            if p["mode"] == "modern"
            else _legacy_request("tools/call", params)
        )

    request = _build(proto)
    headers = _mcp_headers("tools/call", tool_name, proto, _headers)

    # Each attempt streams the reply under a size cap + a deadline of its
    # own: the budget sits strictly above the egress relay's wall clock for
    # this server so relay budget errors stay typed, and the deadline bounds a
    # direct server that drips bytes forever (httpx's read timeout can't).
    # It is re-armed per send because the session-expiry path spends a whole
    # re-negotiation first: a retry inheriting the first attempt's clock
    # would fall back under the relay's wall and turn a typed relay error
    # into a local timeout. The two recovery paths (relay credential
    # re-mint and legacy session expiry) each fire at most once, so the
    # loop is bounded to three sends.
    with _client_for(cfg, cfg.call_budget) as client:
        relay_auth_retried = False
        session_reinited = False
        while True:
            deadline = time.monotonic() + cfg.call_budget
            with _post(
                client, cfg, url, request, headers, deadline=deadline
            ) as response:
                relay_code = response.headers.get("x-relay-error")
                if relay_code:
                    if relay_code == "relay_auth" and not relay_auth_retried:
                        # The credential file may have been re-minted between
                        # our read and this call. Re-read it and retry once.
                        relay_auth_retried = True
                        url, _headers = _resolve_http(cfg)
                        headers = _mcp_headers("tools/call", tool_name, proto, _headers)
                        continue
                    # A relay rejection also invalidates the negotiated
                    # vendor session (e.g. reconnect mints a new grant).
                    _PROTO.pop(server_name, None)
                    _msg = _relay_error(response, server_name)
                    if relay_code in _RELAY_REFUSED_BEFORE_SEND:
                        raise _NotSent(_msg)
                    raise RuntimeError(_msg)
                if (
                    response.status_code == 404
                    and proto.get("mode") == "legacy"
                    and proto.get("session_id")
                    and not session_reinited
                ):
                    # 2025-11-25 session expiry: the server dropped our
                    # session id. Reinitialize once and retry with the fresh
                    # session.
                    session_reinited = True
                    _PROTO.pop(server_name, None)
                    proto = _ensure_http_server(server_name)
                    request = _build(proto)
                    headers = _mcp_headers("tools/call", tool_name, proto, _headers)
                    continue
                response.raise_for_status()
                result = _parse_http_reply(
                    response, request["id"], server_name, deadline
                )
                break

    return result


# ---------------------------------------------------------------------------
# Workspace view + supervisor client.
# ---------------------------------------------------------------------------

# Relative to ``_INTERNAL_ROOT``. The daemon's own artifacts; nothing outside
# the supervisor addresses them, so they are not layout ClassVars.
_SUPERVISOR_SOCKET_REL = "system/mcp-supervisor.sock"
# For a root too long for a socket's address (``supervisor.protocol``).
_SUPERVISOR_SUN_PATH_MAX = 103
_SUPERVISOR_SHORT_SOCKET_DIR = ".langalpha/s"
_SUPERVISOR_LOG_REL = "system/mcp-supervisor.log"
_SUPERVISOR_PACKAGE = "supervisor"
_SUPERVISOR_PROTOCOL_VERSION = 1
_SUPERVISOR_CONNECT_TIMEOUT = 3.0
_SUPERVISOR_START_TIMEOUT = 10.0
# Wall clock per frame, not per call: the daemon sends a heartbeat while a call
# is outstanding, so a slow tool re-arms this and only a silent daemon trips it.
_SUPERVISOR_FRAME_TIMEOUT = 45.0
_SUPERVISOR_ERR_FATAL = ("not_enabled", "unknown_server", "config_mismatch")
_SUPERVISOR_ERR_RETRYABLE = (
    "draining",
    "queue_timeout",
    "server_busy",
    "stale_daemon",
)
_SUPERVISOR_RETRY_ATTEMPTS = 4
_SUPERVISOR_RETRY_BACKOFF_S = 0.05

_supervisor_start_lock = threading.Lock()
# Set once per interpreter when the daemon is unreachable and unstartable, so a
# computer without one pays the probe once rather than per call.
_supervisor_unavailable = False


def _internal_join(*parts: str) -> str:
    return "/".join((_INTERNAL_ROOT, *(p.strip("/") for p in parts if p)))


def _workspace_view() -> dict | None:
    """The calling workspace's ``mcp_client_config.json``, or None.

    Found from the ``tools`` package the wrappers were imported from, because
    that names the exact overlay this call came through: several workspaces
    share a computer and only one of them is this turn's. ``sys.path`` and the
    cwd are the fallbacks for a caller that imported no wrapper.

    A missing configuration blocks tool calls until attachment repairs it.
    """
    if "view" in _WORKSPACE_VIEW_CACHE:
        return _WORKSPACE_VIEW_CACHE["view"]
    pkg_name = _WS_LAYOUT["TOOLS_DIR"].rsplit("/", 1)[-1]
    basename = _WS_LAYOUT["MCP_CLIENT_CONFIG_FILE"].rsplit("/", 1)[-1]
    candidates = []
    tools_pkg = sys.modules.get(pkg_name)
    for entry in list(getattr(tools_pkg, "__path__", None) or ()):
        candidates.append(entry + "/" + basename)
    for entry in list(sys.path):
        if entry:
            candidates.append(entry + "/" + pkg_name + "/" + basename)
    for base in (os.getcwd(), _WORK_DIR):
        candidates.append(base + "/" + _WS_LAYOUT["MCP_CLIENT_CONFIG_FILE"])
    # A server of a later release sets this name, and one of this release or an
    # earlier one PTC_WORKSPACE_CONFIG.
    configured = os.environ.get("LANGALPHA_WORKSPACE_CONFIG") or os.environ.get(
        "PTC_WORKSPACE_CONFIG"
    )
    if configured:
        # Never fall through to a root owner's config when this project's is missing.
        candidates = [configured]
    view = None
    for path in candidates:
        try:
            with open(path, encoding="utf-8") as fh:
                loaded = json.load(fh)
        except (OSError, ValueError):
            continue
        if isinstance(loaded, dict) and isinstance(loaded.get("servers"), dict):
            view = dict(loaded)
            view["path"] = path
            break
    if view is not None:
        _WORKSPACE_VIEW_CACHE["view"] = view
    return view


def _require_enabled(server_name: str) -> None:
    """Refuse a server this workspace has not enabled, by name.

    The overlay already withholds the wrapper module, so this is what a caller
    reaching ``_call_mcp_tool`` directly hits. Explicit refusal rather than a
    silent pass: a workspace that quietly reached a sibling's connector would
    be indistinguishable from one that had it enabled all along.

    ``LANGALPHA_ALLOWED_SERVERS`` or ``PTC_ALLOWED_SERVERS``, when set, narrows
    that further for a subagent the user limited. A sibling agent shares these
    wrappers, so the limit is checked here at call time, never by withholding a
    module.
    """
    view = _workspace_view()
    if view is None:
        raise RuntimeError(
            "Workspace MCP configuration is unavailable. Retry the turn to rebuild it."
        )
    servers = view.get("servers")
    if isinstance(servers, dict) and server_name not in servers:
        msg = f"MCP server '{server_name}' is not enabled for this workspace"
        raise RuntimeError(msg)
    allowed = os.environ.get("LANGALPHA_ALLOWED_SERVERS")
    if allowed is None:
        # What a server of this release or an earlier one sets; a server of a
        # later release sets this name. Set but empty still allows nothing, so
        # absent is told apart from empty.
        allowed = os.environ.get("PTC_ALLOWED_SERVERS")
    if allowed is not None and server_name not in allowed.split(","):
        msg = (
            f"MCP server '{server_name}' is not available to this subagent; "
            "say so in your result so the main agent can do this step."
        )
        raise RuntimeError(msg)


# -- the surface the supervisor daemon drives -------------------------------


def raw_tool_reply(
    server_name: str,
    tool_name: str,
    arguments: dict[str, Any],
    *,
    timeout: float = _CALL_TIMEOUT,
    call_id: str | None = None,
) -> dict:
    """One tools/call, returning the JSON-RPC reply unsettled.

    The daemon's entry point. Unwrapping and tracing stay in the execution's
    own interpreter, so the per-execution result-body budget cannot become a
    daemon-lifetime counter and ``MCP_TRACE_FILE`` keeps naming the execution
    that made the call.
    """
    _call_context.call_id = call_id or ""
    cfg = _server_cfg(server_name)
    if cfg.transport == "sse":
        raise RuntimeError(_legacy_sse_refusal(server_name))
    if cfg.transport == "http":
        return _http_exchange(server_name, tool_name, arguments)
    return _stdio_reply(server_name, tool_name, arguments, timeout=timeout)


def call_limit(server_name: str) -> int | None:
    """Calls the server may be sent at once, or None when nothing limits them."""
    cfg = _server_cfg(server_name)
    return cfg.concurrent_calls if cfg.transport == "stdio" else None


def running_servers() -> list[str]:
    """Servers this process is holding: a live stdio process or a live session."""
    live = {
        name for name, proc in list(_server_processes.items()) if proc.poll() is None
    }
    return sorted(live | set(_PROTO))


def drop_server(server_name: str) -> None:
    """Forget a server so the next call re-spawns and re-negotiates it."""
    with _get_server_lock(server_name):
        proc = _server_processes.pop(server_name, None)
        _PROTO.pop(server_name, None)
        if proc is not None:
            _kill_server(server_name, proc)


def secret_fingerprint() -> list:
    """Comparable stamp of the on-disk secret material.

    A stdio server's credentials are baked into its environment at spawn, so a
    rotation reaches it only by respawning; the daemon watches this to know
    when holding a process has become the wrong thing to do. The market-data
    token file is not watched on its own: its reader picks up a new token
    itself, and the server writes one every half hour, which would respawn
    every trusted server each time. A server whose config names it still
    depends on it. The certificates count as every held server's: it read them
    as it started too.
    """
    stamps = []
    paths = {_VAULT_SECRETS_FILE, _EGRESS_RELAY_FILE, *_trusted_by_all()}
    for name in _SERVER_CONFIGS:
        dependencies = server_secret_dependencies(name)
        if dependencies:
            paths.update(dependencies)
    for path in sorted(paths):
        try:
            st = os.stat(path)
            stamps.append([path, st.st_mtime_ns, st.st_size])
        except OSError:
            stamps.append([path, 0, -1])
    return stamps


def _trusted_by_all() -> set[str]:
    return {_ca_file()} - {""}


def server_secret_dependencies(server_name: str) -> list[str] | None:
    """Credential files a held server depends on, or None when unknowable."""
    cfg = _server_cfg(server_name)
    if cfg.data_token:
        # It re-reads the token file per request and holds no process or
        # environment, so a rotation never calls for dropping it.
        return []
    if cfg.credential_files:
        return sorted({str(path) for path in cfg.credential_files if path} | _trusted_by_all())
    if not cfg.untrusted:
        # Trusted servers inherit the whole sandbox environment, including
        # file pointers not preserved in their generated entry.
        return None
    dependencies = _trusted_by_all()
    if cfg.relay_bound:
        dependencies.add(_EGRESS_RELAY_FILE)
    values = [*cfg.args, *cfg.env.values(), cfg.url, *cfg.headers.values()]
    if any(_VAULT_REF_RE.search(str(value)) for value in values):
        dependencies.add(_VAULT_SECRETS_FILE)
    for path in (_VAULT_SECRETS_FILE, _MCP_TOKENS_FILE, _EGRESS_RELAY_FILE):
        if any(path in str(value) for value in values):
            dependencies.add(path)
    file_hint = _re.compile(r"(?:CREDENTIAL|SECRET|TOKEN|KEY|FILE|PATH)", _re.I)
    for name, value in cfg.env.items():
        value = str(value)
        if file_hint.search(name) and os.path.isabs(value):
            dependencies.add(value)
    previous = ""
    for raw in cfg.args:
        argument = str(raw)
        if "=" in argument:
            flag, value = argument.split("=", 1)
            if file_hint.search(flag) and os.path.isabs(value):
                dependencies.add(value)
        elif file_hint.search(previous) and os.path.isabs(argument):
            dependencies.add(argument)
        previous = argument
    return sorted(dependencies)


# -- dialing the daemon ------------------------------------------------------


def _supervisor_socket_path() -> str:
    """``supervisor.protocol.socket_path`` for this computer: the daemon
    binds where that says, and a wrapper never imports the daemon's package.
    Built from the root as the daemon strips it: a configured root ending in
    a slash would otherwise run one byte longer and pick the other path."""
    root = _WORK_DIR.rstrip("/") or "/"
    path = f"{root}/{_LAYOUT['INTERNAL_DIR']}/{_SUPERVISOR_SOCKET_REL}"
    if len(os.fsencode(path)) <= _SUPERVISOR_SUN_PATH_MAX:
        return path
    digest = hashlib.sha256(os.fsencode(root)).hexdigest()[:16]
    home = os.path.expanduser("~").rstrip("/")
    return f"{home}/{_SUPERVISOR_SHORT_SOCKET_DIR}/{digest}.sock"


def _supervisor_connect(path: str):
    import socket as _socket

    sock = _socket.socket(_socket.AF_UNIX, _socket.SOCK_STREAM)
    sock.settimeout(_SUPERVISOR_CONNECT_TIMEOUT)
    sock.connect(path)
    return sock


def _start_supervisor(path: str) -> bool:
    """Start the daemon and wait for it to listen. False when it cannot run.

    The client starts it as well as the host so a daemon that died mid-turn is
    replaced by the next call rather than by the next asset sync. Two racing
    executions are safe: the daemon takes an exclusive lock before binding and
    the loser exits without touching the socket.
    """
    src_root = _WORK_DIR + "/" + _LAYOUT["INTERNAL_SRC_DIR"]
    if not os.path.exists(src_root + "/" + _SUPERVISOR_PACKAGE + "/daemon.py"):
        return False
    with _supervisor_start_lock:
        if _socket_alive(path):
            return True
        # LANGALPHA_TURN_CWD is dropped with the trace file, the job's outbox
        # and the subagent's server limit: each names this one caller, and the daemon outlives it
        # serving every workspace on the computer, so inheriting any would pin
        # it to whichever turn happened to start it. Each under both its
        # names: a server of a later release sets the LANGALPHA_ one.
        # (_shared.PREVIOUS_ENV_NAMES; this file ships into the sandbox and
        # cannot import it.)
        _CALLER_ONLY_ENV = (
            "MCP_TRACE_FILE",
            "LANGALPHA_TURN_CWD",
            "PTC_TURN_CWD",
            "LANGALPHA_WORKSPACE_CONFIG",
            "PTC_WORKSPACE_CONFIG",
            "LANGALPHA_ALLOWED_SERVERS",
            "PTC_ALLOWED_SERVERS",
            "LANGALPHA_OUTBOX_FILE",
            "LANGALPHA_PROGRESS_FILE",
            "PTC_CHART_FILE",
            "LANGALPHA_TOOL_RESULTS_DIR",
        )
        env = {k: v for k, v in os.environ.items() if k not in _CALLER_ONLY_ENV}
        existing = env.get("PYTHONPATH") or ""
        env["PYTHONPATH"] = src_root + (":" + existing if existing else "")
        log_path = _internal_join(_SUPERVISOR_LOG_REL)
        try:
            os.makedirs(os.path.dirname(log_path), exist_ok=True)
            log = open(log_path, "ab")  # noqa: SIM115 - handed to the child
        except OSError:
            return False
        try:
            subprocess.Popen(
                [sys.executable or "python3", "-m", _SUPERVISOR_PACKAGE, _WORK_DIR],
                env=env,
                cwd=src_root,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
                start_new_session=True,
            )
        except OSError:
            log.close()
            return False
        log.close()
        deadline = time.monotonic() + _SUPERVISOR_START_TIMEOUT
        while time.monotonic() < deadline:
            if _socket_alive(path):
                return True
            time.sleep(0.05)
    return False


def _socket_alive(path: str) -> bool:
    if not os.path.exists(path):
        return False
    try:
        sock = _supervisor_connect(path)
    except OSError:
        return False
    sock.close()
    return True


class _SupervisorBroke(Exception):
    """The exchange failed before a terminal frame.

    ``acked`` is the whole point: the daemon sends its ack once it has decided
    to dispatch, so a failure after one means the tool may already have run.
    Re-sending that is a second call, and for an order placement a second
    order.
    """

    def __init__(self, cause: object, *, acked: bool):
        super().__init__(str(cause))
        self.acked = acked


def _supervisor_exchange(path: str, request: dict) -> tuple[str, dict]:
    """Send one request and read frames until the terminal one.

    Returns ``(type, frame)``. Heartbeats only re-arm the read clock, which is
    what keeps a 120 s tool call distinguishable from a wedged daemon.
    """
    acked = False
    sock = None
    try:
        sock = _supervisor_connect(path)
        sock.settimeout(_SUPERVISOR_FRAME_TIMEOUT)
        sock.sendall((json.dumps(request) + "\n").encode("utf-8"))
        reader = sock.makefile("rb")
        while True:
            line = reader.readline()
            if not line:
                msg = "supervisor closed the connection"
                raise OSError(msg)
            frame = json.loads(line.decode("utf-8"))
            kind = frame.get("type")
            if kind == "ack":
                acked = True
                continue
            if kind in ("reply", "result", "error"):
                return kind, frame
    except (OSError, ValueError) as exc:
        raise _SupervisorBroke(exc, acked=acked) from exc
    finally:
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass


def _supervisor_reply(
    server_name: str, tool_name: str, arguments: dict[str, Any]
) -> dict | None:
    """The daemon's JSON-RPC reply, or None to fall back in-process.

    Pre-ack capacity refusals can fall back safely because nothing ran.
    Workspace denials and acknowledged failures must still raise.
    """
    global _supervisor_unavailable
    if _supervisor_unavailable or os.environ.get("MCP_SUPERVISOR") == "off":
        return None
    path = _supervisor_socket_path()
    view = _workspace_view() or {}
    request = {
        "v": _SUPERVISOR_PROTOCOL_VERSION,
        "id": 0,
        "op": "call",
        "server": server_name,
        "tool": tool_name,
        "args": arguments,
        "call_id": _current_call_id(),
        "workspace_id": str(view.get("workspace_id") or ""),
        "config_path": str(view.get("path") or ""),
        "config_version": int(view.get("computer_config_version") or 0),
    }
    transport_failures = 0
    for attempt in range(_SUPERVISOR_RETRY_ATTEMPTS):
        if not _socket_alive(path) and not _start_supervisor(path):
            _supervisor_unavailable = True
            return None
        # A fresh id per attempt, so a retry can never land on the in-flight
        # entry of the attempt it is replacing.
        request["id"] = _next_supervisor_id()
        try:
            kind, frame = _supervisor_exchange(path, request)
        except _SupervisorBroke as exc:
            if exc.acked:
                # It had taken the call. Neither a resend nor the in-process
                # fallback can tell whether the tool ran, and both would run
                # it again, so this surfaces as a failed call instead.
                msg = (
                    f"MCP supervisor accepted {server_name}.{tool_name} and then "
                    f"failed ({exc}); not retried, the call may have run"
                )
                raise RuntimeError(msg) from exc
            transport_failures += 1
            if transport_failures < 2:
                continue
            print(  # noqa: T201
                f"MCP supervisor unreachable ({exc}); calling in process",
                file=sys.stderr,
            )
            return None
        if kind == "reply":
            return frame.get("reply") or {}
        if kind == "error":
            code = str(frame.get("code") or "")
            message = str(frame.get("message") or "supervisor refused the call")
            if code in _SUPERVISOR_ERR_FATAL:
                raise RuntimeError(message)
            if code == "transport":
                if frame.get("reason") == "not_sent":
                    # The daemon's text already names the call.
                    raise _NotSent(message)
                if frame.get("reason") == "reply_too_large":
                    raise _ReplyError(
                        f"MCP reply exceeded {_REPLY_MAX_BYTES} bytes. The call may have run.",
                        "reply_too_large",
                    )
                # Sent only after the ack, for a backend that raised mid-call.
                # The tool may have run, so this is the same shape as an acked
                # broken socket: a failed call, not a fallback.
                msg = (
                    f"MCP supervisor accepted {server_name}.{tool_name} and the "
                    f"call failed ({message}); not retried, the call may have run"
                )
                raise RuntimeError(msg)
            if code in _SUPERVISOR_ERR_RETRYABLE:
                if attempt + 1 < _SUPERVISOR_RETRY_ATTEMPTS:
                    delay = (
                        0.1 * (2**attempt)
                        if code == "draining"
                        else _SUPERVISOR_RETRY_BACKOFF_S * (attempt + 1)
                    )
                    time.sleep(delay)
                    continue
                if code in ("draining", "server_busy", "queue_timeout"):
                    print(  # noqa: T201
                        f"MCP supervisor could not dispatch server {server_name} "
                        f"[{code}]; calling in process",
                        file=sys.stderr,
                    )
                    return None
                raise RuntimeError(
                    f"MCP supervisor could not dispatch server {server_name} "
                    f"after {_SUPERVISOR_RETRY_ATTEMPTS} attempts "
                    f"[{code}]: {message}"
                )
            print(f"MCP supervisor error ({code}): {message}", file=sys.stderr)  # noqa: T201
            return None
        return None
    raise RuntimeError(
        f"MCP supervisor could not dispatch server {server_name} after "
        f"{_SUPERVISOR_RETRY_ATTEMPTS} attempts"
    )


# ---------------------------------------------------------------------------
# Dispatch, discovery + CLI.
# ---------------------------------------------------------------------------


def _legacy_sse_refusal(server_name: str) -> str:
    """The single refusal text for legacy ``sse``, shared by calls and discovery.

    The old client POSTed plain JSON-RPC, which never satisfied a real
    legacy-SSE server's GET->endpoint-event->POST flow, so refusing breaks
    nothing that worked — but both lanes must refuse together, or the connector
    discovers "ok" at save time and dies on every call mid-turn.
    """
    return (
        f"MCP server {server_name} uses legacy transport 'sse', which this "
        "client does not support; change the server's transport to 'http' "
        "(streamable HTTP)."
    )


def _call_mcp_tool(server_name: str, tool_name: str, arguments: dict[str, Any]) -> Any:
    """Call an MCP tool, through the computer's supervisor when one is up.

    The daemon holds server processes across executions and across the
    workspaces sharing the computer, so only the first call after an idle
    window pays a handshake. It returns the reply unsettled and this side
    unwraps and traces it, which keeps the per-execution trace budget in the
    execution that owns it.

    Falling back in process when no daemon answers is deliberate: the daemon is
    a latency property, and degrading to the old per-execution spawn is
    strictly better than losing every MCP call to a socket that failed to bind.
    """
    transport = _server_cfg(server_name).transport
    _require_enabled(server_name)

    if transport == "sse":
        raise RuntimeError(_legacy_sse_refusal(server_name))

    reply = _supervisor_reply(server_name, tool_name, arguments)
    if reply is not None:
        try:
            return _settle_reply(reply, server_name, tool_name, arguments)
        except Exception as e:  # noqa: BLE001 - mirror the transports' dump
            _log_call_failure(
                "_call_mcp_tool_supervisor", e, server_name, tool_name, arguments
            )
            raise

    # Tracing happens in the transport via _finalize_mcp_result, where the raw
    # envelope (incl. the MCP isError flag) is still visible — so failed calls
    # and error payloads are returned to the agent but never recorded as sources.
    if transport == "http":
        return _call_mcp_tool_http(server_name, tool_name, arguments)
    return _call_mcp_tool_stdio(server_name, tool_name, arguments)


def cleanup_mcp_servers():
    """Terminate every MCP server process this interpreter owns.

    The supervisor's shutdown path: in a daemon this reaps the whole
    computer's server set, and in a one-shot interpreter it reaps whatever the
    in-process fallback spawned.
    """
    for server_name, proc in list(_server_processes.items()):
        _signal_group(proc, signal.SIGTERM)
        try:
            proc.wait(timeout=5)
        except (OSError, subprocess.SubprocessError) as e:
            # TimeoutExpired is a SubprocessError, not a TimeoutError; a server
            # that ignores SIGTERM must not leave the rest of the set running.
            print(f"Error cleaning up MCP server {server_name}: {e}", file=sys.stderr)  # noqa: T201
        # A launcher can exit on SIGTERM and leave what it started, so the
        # group gets SIGKILL either way.
        _signal_group(proc, signal.SIGKILL)
    _server_processes.clear()
    _PROTO.clear()


def _shape_schema(schema):
    """Send only the type and first-level field names used by compact_data_shape."""
    props = schema.get("properties") if isinstance(schema, dict) else None
    data = props.get("data") if isinstance(props, dict) else None
    if not isinstance(data, dict):
        return None
    variants = data.get("anyOf", [data])
    if not isinstance(variants, list) or not 1 <= len(variants) <= 2:
        return None
    projected = []
    for variant in variants:
        if not isinstance(variant, dict):
            return None
        kind = variant.get("type")
        if kind == "array":
            projected.append({"type": kind})
        elif kind == "object":
            fields = variant.get("properties", {})
            if not isinstance(fields, dict) or len(fields) > 8 or any(len(k) > 40 for k in fields):
                return None
            projected.append({"type": kind, "properties": dict.fromkeys(fields)})
        else:
            return None
    return {"properties": {"data": {"anyOf": projected}}}


def discover(server_name: str) -> dict:
    """List a server's tools without requiring the vault (file-IPC caller writes JSON).

    Returns {"server", "status", "error", "tools": [{name, description,
    input_schema, meta, output_schema?, read_only_hint?}], "server_info"}. Failures are captured in
    ``status``/``error``.
    """
    cfg = _SERVER_CONFIGS.get(server_name)
    if cfg is None:
        return {
            "server": server_name,
            "status": "error",
            "error": "unknown server",
            "tools": [],
        }
    try:
        if cfg.transport == "sse":
            # Refuse here too, so the connector saves as status=error with an
            # actionable reason instead of discovering "ok" over a POST the
            # call path will reject on every turn.
            raise RuntimeError(_legacy_sse_refusal(server_name))
        if cfg.transport == "http":
            raw = _discover_http(server_name)
        else:
            raw = _discover_stdio(server_name)
    except Exception as e:  # noqa: BLE001 - discovery must never crash the driver
        return {"server": server_name, "status": "error", "error": str(e), "tools": []}
    tools = []
    for t in raw or []:
        if not isinstance(t, dict):
            continue
        entry = {
            "name": t.get("name", ""),
            "description": t.get("description", "") or "",
            "input_schema": t.get("inputSchema") or t.get("input_schema") or {},
            "meta": t.get("_meta"),
        }
        output = t.get("outputSchema") or t.get("output_schema")
        if projection := _shape_schema(output):
            entry["output_schema"] = projection
        hints = t.get("annotations")
        if (
            isinstance(hints, dict)
            and hints.get("readOnlyHint") is True
            and hints.get("destructiveHint") in (None, False)
        ):
            entry["read_only_hint"] = True
        tools.append(entry)
    return {
        "server": server_name,
        "status": "ok",
        "error": "",
        "tools": tools,
        # Read from the published proto rather than re-handshaking: the
        # negotiation above already has it and this runs once per interpreter.
        "server_info": (_PROTO.get(server_name) or {}).get("server_info"),
    }


# Mirrors mcp_schema's: how many pages one tool list may take.
_LIST_MAX_PAGES = 100


def _list_all_tools(server_name: str, proto: dict, exchange: Any) -> list:
    """Every page of a server's ``tools/list``. ``exchange(request, deadline)``
    sends one request and returns its reply.

    The same rules as ``mcp_schema.list_all_tools``, on the raw replies: one
    deadline and one size cap cover the whole list, and a list past a cap, a
    page that is not one or a cursor that comes round again raises, unless it
    is the first page coming again, which is the end.
    """
    deadline = time.monotonic() + _HTTP_EXCHANGE_BUDGET
    tools: list = []
    last: list = []
    seen: set = set()
    size = 0
    params: dict = {}
    for _ in range(_LIST_MAX_PAGES):
        if proto["mode"] == "modern":
            req = _modern_request("tools/list", params, proto["version"])
        else:
            req = _legacy_request("tools/list", params)
        reply = exchange(req, deadline)
        if "error" in reply:
            raise RuntimeError(f"tools/list error: {reply['error']}")
        result = reply.get("result")
        page = result.get("tools") if isinstance(result, dict) else None
        cursor = result.get("nextCursor") if isinstance(result, dict) else None
        if not isinstance(page, list) or not isinstance(cursor, str | None):
            raise RuntimeError(
                f"MCP server {server_name}: malformed tools/list reply"
            )
        if seen == {cursor} and page == last:
            return tools
        size += len(json.dumps(result, ensure_ascii=False).encode("utf-8", "surrogatepass"))
        if size > _REPLY_MAX_BYTES:
            raise RuntimeError(
                f"MCP server {server_name}: tool list exceeds {_REPLY_MAX_BYTES} bytes"
            )
        if cursor in seen:
            raise RuntimeError(
                f"MCP server {server_name}: tool list never ends, its cursor came round again"
            )
        tools.extend(page)
        # An empty string is a cursor like any other; only its absence ends a list.
        if cursor is None:
            return tools
        last = page
        seen.add(cursor)
        params = {"cursor": cursor}
    raise RuntimeError(
        f"MCP server {server_name}: tool list exceeds {_LIST_MAX_PAGES} pages"
    )


def _discover_stdio(server_name: str) -> list:
    """Negotiate with the stdio server in discovery mode and list its tools."""
    proc, proto = _ensure_stdio_server(server_name, discovery=True)

    def _exchange(req: dict, deadline: float) -> dict:
        _send_message(server_name, proc, req)
        return _read_reply(
            server_name, proc, req["id"], max(0.0, deadline - time.monotonic())
        )

    return _list_all_tools(server_name, proto, _exchange)


def _discover_http(server_name: str) -> list:
    """Negotiate with the http server in discovery mode and list its tools."""
    proto = _ensure_http_server(server_name, discovery=True)
    cfg = _server_cfg(server_name)
    url, headers = _resolve_http(cfg, discovery=True)
    hdrs = _mcp_headers("tools/list", "", proto, headers)
    with _client_for(cfg, _HTTP_EXCHANGE_BUDGET) as client:

        def _exchange(req: dict, deadline: float) -> dict:
            if not cfg.data_token:
                # Every page waits only as long as the list has left; a
                # data-token send is cut in _post, its client being shared.
                client.timeout = max(deadline - time.monotonic(), 1.0)
            with _post(client, cfg, url, req, hdrs, deadline=deadline) as response:
                # A relay rejection here would otherwise surface as a bare 502
                # against the relay URL; decode it like the handshake path does.
                _msg = _relay_error(response, server_name)
                if _msg:
                    raise RuntimeError(_msg)
                response.raise_for_status()
                return _parse_http_reply(response, req["id"], server_name, deadline)

        return _list_all_tools(server_name, proto, _exchange)


def _cli_main() -> None:
    """CLI dispatch: ``mcp_client.py discover <server_name> <output_path>``.

    Invoked from the generated epilogue, never from a module-level guard here:
    this file's source precedes ``_apply_config_dict`` in the composed client,
    so a guard at this point would dispatch against the placeholder config and
    every probe would report "unknown server".
    """
    if len(sys.argv) >= 4 and sys.argv[1] == "discover":
        _server, _out = sys.argv[2], sys.argv[3]
        _result = discover(_server)
        with open(_out, "w") as _f:
            json.dump(_result, _f)
        sys.exit(0)
    print(  # noqa: T201
        "usage: mcp_client.py discover <server_name> <output_path>",
        file=sys.stderr,
    )
    sys.exit(2)
