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
import re
import unicodedata
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from typing import Any

__all__ = [
    "CLIENT_INFO_META",
    "JsonRpcRejected",
    "CanonicalRequest",
    "answers",
    "asks_for_input",
    "canonicalize_request",
    "colliding_keys",
    "editable_frame",
    "fold_key",
    "is_response",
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
    # None for a response: the client answering a request the server made of
    # it (``_canonical_response``), which runs nothing.
    method: str | None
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
    _refuse_respellings(parsed, _FRAME_KEYS)

    if is_response(parsed):
        return _canonical_response(parsed)
    method = parsed.get("method")
    if not isinstance(method, str) or not method:
        raise JsonRpcRejected("JSON-RPC body must carry a string method")

    tool_name: str | None = None
    arguments: dict | None = None
    if method == "tools/call":
        params = parsed.get("params")
        if not isinstance(params, dict):
            raise JsonRpcRejected("tools/call requires an object params")
        _refuse_respellings(params, _CALL_KEYS)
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


_FRAME_KEYS = frozenset({"jsonrpc", "id", "method", "params", "result", "error"})
_RESPONSE_KEYS = frozenset({"jsonrpc", "id", "result", "error"})
_CALL_KEYS = frozenset({"name", "arguments", "_meta"})


def _refuse_respellings(obj: dict[str, Any], keys: frozenset[str]) -> None:
    """Refuse a key spelled as one of ``keys`` in another case.

    The checks here read the exact key, while a vendor whose parser matches
    keys case-insensitively (Go's ``encoding/json``) reads ``Method`` or
    ``Name`` as the field itself: a frame the relay judged as one thing
    would run as another.
    """
    for key in obj:
        if key not in keys and key.casefold() in keys:
            raise JsonRpcRejected(f"JSON-RPC key {key!r} respells a reserved one")


_KEY_SEPARATORS = re.compile(r"[\s_\-.]+")


def fold_key(key: str) -> str:
    """An argument key reduced to what spellings a lenient parser treats as
    one field have in common: width, case, and separators go, so
    ``limit_price``, ``LimitPrice`` and ``limit-price`` are one key."""
    return _KEY_SEPARATORS.sub("", unicodedata.normalize("NFKC", key).casefold())


def colliding_keys(value: Any) -> tuple[str, str] | None:
    """Two keys of one object anywhere in ``value`` that fold to one
    (``fold_key``), sorted, or None when no object has such a pair.

    The relay forwards a frame with its keys as written and a check reads the
    exact key, so keys that fold to one are refused: a call runs on the value
    that was judged.
    """
    stack = [value]
    while stack:
        node = stack.pop()
        if isinstance(node, dict):
            seen: dict[str, str] = {}
            for key in sorted(node):
                folded = fold_key(str(key))
                if folded in seen:
                    return seen[folded], key
                seen[folded] = key
            stack.extend(node.values())
        elif isinstance(node, list):
            stack.extend(node)
    return None


def _canonical_response(parsed: dict[str, Any]) -> CanonicalRequest:
    """The client answering a request the server made of it mid-call.

    A server on a session-era revision (2025-11-25 and earlier) asks its
    questions as requests on the call's own stream, elicitation the one a
    brokerage sends to confirm an order, and the client posts its answer as a
    response frame. That frame runs nothing on the server: it has no method,
    so every check keyed on one (the tool policy, the order gate, a
    built-in's method list) passes it by or refuses it as it would any method
    it does not name.
    """
    if extra := sorted(set(parsed) - _RESPONSE_KEYS):
        raise JsonRpcRejected(f"a JSON-RPC response carries no {extra[0]!r}")
    request_id = parsed.get("id")
    if isinstance(request_id, bool) or not isinstance(request_id, (str, int)):
        raise JsonRpcRejected("a JSON-RPC response must carry a string or number id")
    if ("result" in parsed) == ("error" in parsed):
        raise JsonRpcRejected("a JSON-RPC response carries exactly one of result and error")
    return CanonicalRequest(
        body=_serialised(parsed),
        method=None,
        tool_name=None,
        is_notification=False,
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


def is_response(message: Any) -> bool:
    """Whether a JSON-RPC message answers a request (a result or an error)
    rather than making one."""
    return (
        isinstance(message, dict)
        and "method" not in message
        and ("result" in message or "error" in message)
    )


_SSE_LINE_END = re.compile(r"\r\n|\r|\n")


def _messages(body: bytes) -> list[Any]:
    """Each JSON message a reply carries, in order: every SSE event's, its
    ``data:`` lines joined as an SSE reader joins them, or the body's own
    when it has none."""
    text = body.decode("utf-8", errors="replace")
    payloads: list[str] = []
    data: list[str] = []
    framed = False
    for line in _SSE_LINE_END.split(text):
        if line == "":
            if data:
                payloads.append("\n".join(data))
            data = []
        elif line.startswith("data:"):
            framed = True
            data.append(line[5:].removeprefix(" "))
    if data:
        payloads.append("\n".join(data))
    messages = []
    for raw in payloads if framed else [text]:
        try:
            messages.append(json.loads(raw))
        except ValueError:
            continue
    return messages


def answers(body: bytes) -> bool:
    """Whether a reply, or one SSE event of it, holds an answer to a request."""
    return any(is_response(message) for message in _messages(body))


def _reply_result(body: bytes) -> Any:
    """The last ``result`` in a reply, SSE-framed or not; None without one."""
    for message in reversed(_messages(body)):
        if isinstance(message, dict) and "result" in message:
            return message["result"]
    return None


def asks_for_input(body: bytes, request_id: Any) -> bool:
    """Whether a reply answers the request ``request_id`` by asking the client
    for input before the tool runs (a 2026-07-28 ``input_required`` result).

    Such a reply ran nothing: the server runs the tool only when the same
    call comes again carrying the answers and the reply's ``requestState``.
    Matched on the id, type included, so no other message on the stream can
    stand in for the call's own answer.
    """
    for message in reversed(_messages(body)):
        if not is_response(message):
            continue
        answer_id = message.get("id")
        if type(answer_id) is not type(request_id) or answer_id != request_id:
            continue
        result = message.get("result")
        return isinstance(result, dict) and result.get("resultType") == "input_required"
    return False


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
