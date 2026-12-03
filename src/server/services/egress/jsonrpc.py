"""Canonical JSON-RPC reserialization for the egress relay.

The relay's tool policy (Part 2) is enforced on the request body, so the body
we forward must be exactly the body we inspected: parse strictly, reject every
shape a smuggling attempt could hide in (batches, duplicate keys, non-object
frames), and re-serialize compactly. The vendor never sees the client's raw
bytes.
"""

from __future__ import annotations

import copy
import json
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from typing import Any

__all__ = [
    "CLIENT_INFO_META",
    "JsonRpcRejected",
    "CanonicalRequest",
    "canonicalize_request",
    "editable_frame",
    "is_tool_error",
    "reframed",
    "tool_result",
    "with_client",
]

MAX_BODY_BYTES = 256 * 1024


class JsonRpcRejected(ValueError):
    """The request body failed strict JSON-RPC canonicalization."""


@dataclass(frozen=True)
class CanonicalRequest:
    body: bytes
    method: str
    tool_name: str | None  # params.name when method == "tools/call"
    is_notification: bool
    # params.arguments when method == "tools/call". Kept because the order
    # gate hashes them: the frame the relay forwards has to be the frame the
    # approval was signed for, and only the parsed body can say that.
    arguments: dict | None = None
    # The object ``body`` was serialised from, so a rewrite works on what was
    # inspected rather than on a second parse. Never changed in place: a
    # rewrite edits a copy (``editable_frame``) and makes a new request of it
    # (``reframed``).
    frame: dict[str, Any] | None = field(default=None, repr=False, compare=False)


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    obj: dict[str, object] = {}
    for key, value in pairs:
        if key in obj:
            raise JsonRpcRejected(f"duplicate key {key!r} in JSON-RPC body")
        obj[key] = value
    return obj


def canonicalize_request(
    raw: bytes,
    *,
    max_bytes: int = MAX_BODY_BYTES,
) -> CanonicalRequest:
    """Parse ``raw`` strictly and return the canonical bytes to forward."""
    if len(raw) > max_bytes:
        raise JsonRpcRejected(f"JSON-RPC body exceeds {max_bytes} bytes")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise JsonRpcRejected("JSON-RPC body is not valid UTF-8") from exc
    try:
        parsed = json.loads(text, object_pairs_hook=_reject_duplicate_keys)
    except JsonRpcRejected:
        raise
    except json.JSONDecodeError as exc:
        raise JsonRpcRejected(f"JSON-RPC body is not valid JSON: {exc.msg}") from exc

    if isinstance(parsed, list):
        raise JsonRpcRejected("JSON-RPC batch requests are not allowed")
    if not isinstance(parsed, dict):
        raise JsonRpcRejected("JSON-RPC body must be a single object")
    if parsed.get("jsonrpc") != "2.0":
        raise JsonRpcRejected('JSON-RPC body must declare "jsonrpc": "2.0"')

    method = parsed.get("method")
    if not isinstance(method, str) or not method:
        raise JsonRpcRejected("JSON-RPC body must carry a string method")

    tool_name: str | None = None
    arguments: dict | None = None
    if method == "tools/call":
        params = parsed.get("params")
        if not isinstance(params, dict):
            raise JsonRpcRejected("tools/call requires an object params")
        name = params.get("name")
        if not isinstance(name, str) or not name:
            raise JsonRpcRejected("tools/call requires a string params.name")
        tool_name = name
        raw_arguments = params.get("arguments")
        arguments = raw_arguments if isinstance(raw_arguments, dict) else None

    return CanonicalRequest(
        body=_serialised(parsed),
        method=method,
        tool_name=tool_name,
        is_notification="id" not in parsed,
        arguments=arguments,
        frame=parsed,
    )


def _serialised(frame: dict[str, Any]) -> bytes:
    return json.dumps(frame, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def editable_frame(canonical: CanonicalRequest) -> dict[str, Any]:
    """A copy of the parsed frame behind ``canonical``, to rewrite and hand
    to ``reframed``."""
    if canonical.frame is None:
        raise ValueError("a frame is rewritten only from canonicalize_request's parse")
    return copy.deepcopy(canonical.frame)


def reframed(canonical: CanonicalRequest, frame: dict[str, Any]) -> CanonicalRequest:
    """``canonical`` as the rewritten ``frame``, serialised as the parse was,
    so everything read from the request after this (the arguments, the
    body every reader and the vendor get) is the rewrite. The method and
    tool name are not a rewrite's to change."""
    params = frame.get("params")
    arguments = (
        params.get("arguments")
        if canonical.method == "tools/call" and isinstance(params, dict)
        else None
    )
    return replace(
        canonical,
        body=_serialised(frame),
        arguments=arguments if isinstance(arguments, dict) else None,
        frame=frame,
    )


#: Where a 2026-07-28 request's ``_meta`` names the client, on any method.
CLIENT_INFO_META = "io.modelcontextprotocol/clientInfo"


def _client_slots(frame: dict[str, Any]) -> list[tuple[dict[str, Any], str]]:
    """Every place ``frame`` gives its client, whatever it holds there:
    ``initialize``'s ``clientInfo`` and a request's ``_meta`` entry."""
    params = frame.get("params")
    if not isinstance(params, dict):
        return []
    slots = [(params, "clientInfo")] if "clientInfo" in params else []
    meta = params.get("_meta")
    if isinstance(meta, dict) and CLIENT_INFO_META in meta:
        slots.append((meta, CLIENT_INFO_META))
    return slots


def with_client(
    canonical: CanonicalRequest, client: Callable[[Any], dict[str, Any]]
) -> CanonicalRequest:
    """``canonical`` with each client info its frame gives replaced whole by
    ``client(given)``, so nothing the computer wrote there (a url, icons, a
    description, an odd shape) goes on; the very same request when the frame
    gives none."""
    if not _client_slots(canonical.frame or {}):
        return canonical
    frame = editable_frame(canonical)
    for holder, key in _client_slots(frame):
        holder[key] = client(holder[key])
    return reframed(canonical, frame)


def _reply_result(body: bytes) -> Any:
    """The last ``result`` in a reply, SSE-framed or not; None without one."""
    text = body.decode("utf-8", errors="replace")
    frames = [line[5:].strip() for line in text.splitlines() if line.startswith("data:")]
    for raw in reversed(frames or [text]):
        try:
            message = json.loads(raw)
        except ValueError:
            continue
        if isinstance(message, dict) and "result" in message:
            return message["result"]
    return None


def is_tool_error(body: bytes) -> bool:
    """Whether a ``tools/call`` reply is the tool reporting it failed."""
    result = _reply_result(body)
    return isinstance(result, dict) and bool(result.get("isError"))


def tool_result(body: bytes) -> dict | None:
    """The tool's structured result from a ``tools/call`` reply, SSE-framed
    or not; None for a JSON-RPC error or a tool error."""
    result = _reply_result(body)
    if not isinstance(result, dict) or result.get("isError"):
        return None
    structured = result.get("structuredContent")
    if isinstance(structured, dict):
        return structured
    for block in result.get("content") or []:
        if isinstance(block, dict) and block.get("type") == "text":
            try:
                parsed = json.loads(block.get("text") or "")
            except ValueError:
                continue
            if isinstance(parsed, dict):
                return parsed
    return None
