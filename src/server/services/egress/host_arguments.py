"""The arguments the host fills on a relayed built-in's calls.

A built-in whose config names ``host_arguments`` takes those parameters from
the caller, never from the model: the relay writes them into every
``tools/call`` frame from the grant's user, and discovery takes them out of
the schemas the model is shown. A data server that scopes what it answers by
such a parameter (a tenant, a team, a region) trusts what it is sent, so the
relay is where the scope holds.

The rewrite is on the parsed canonical frame, after the checks that judge
the frame as the computer wrote it and before the family's approval, the
meter, the credential and any dial; what is forwarded is the frame
rewritten. Every configured parameter the tool takes is written in the
configured spelling, which discovery holds to be the vendor's, and any
argument whose name folds to a configured one is taken out first. Which
tools take them is what this worker's discovery recorded: a tool it does not
know, or whose schema it could not read as a plain object, is filled; one
whose plain schema lacks a parameter has any the computer sent taken out. A
source that cannot say refuses the call before anything is dialled; nothing
falls back to an unfilled call.

A tool list from such a server reaches the computer only as the relay read
it: parsed as the computer's client parses it, without the parameters, and
written out again. What the relay cannot read is never passed on.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Any

from src.server.services.egress.builtin_parts import (
    ArgumentSource,
    Caller,
    argument_sources,
    clip_detail,
)
from src.server.services.egress.errors import RelayError, RelayRejection
from src.server.services.egress.jsonrpc import (
    MAX_BODY_BYTES,
    CanonicalRequest,
    canonicalize_request,
    editable_frame,
    reframed,
)
from src.server.services.egress.naming import fold_tool_name

if TYPE_CHECKING:
    from harness.config.core import MCPServerConfig

logger = logging.getLogger(__name__)

#: The most of one tool list, or of one event of a streamed one, the relay
#: holds to read; a longer one is not passed on.
LISTING_HOLD_BYTES = 4 * 1024 * 1024

#: A reply or event past this is parsed off the event loop, which every
#: other request on the worker shares.
_INLINE_PARSE_BYTES = 256 * 1024


def _unresolved() -> RelayRejection:
    return RelayRejection(
        503,
        RelayError.CALLER_UNRESOLVED,
        "what this user may access could not be read; it may work later",
    )


def _taken(server: MCPServerConfig, tool_name: str | None) -> frozenset[str]:
    """The parameters of ``server``'s ``host_arguments`` the relay fills on
    the tool's calls, as this worker's discovery recorded them; all of them
    for a tool it does not know, or one it listed under another declaration
    of the server."""
    from harness.core.mcp_registry import get_global_registry

    configured = frozenset(server.host_arguments)
    registry = get_global_registry()
    connector = registry.connectors.get(server.name) if registry is not None else None
    if connector is None or connector.config.host_arguments != server.host_arguments:
        return configured
    folded = fold_tool_name(tool_name)
    matches = [tool for tool in connector.tools if fold_tool_name(tool.name) == folded]
    if not matches:
        return configured
    return frozenset().union(*(tool.filled_params for tool in matches)) & configured


def _fault(word: str, param: str | None, caller: Caller, what: str) -> RelayRejection:
    # By word and parameter name, never the value, which may be the scope.
    logger.warning(
        "[egress_relay] the argument source %r %s%s for user %s",
        word, what, f" ({param!r})" if param else "", caller.user_id,
    )
    return _unresolved()


async def _filled(word: str, source: ArgumentSource, caller: Caller) -> Mapping[str, Any]:
    """What ``source`` fills for ``caller``, or the refusal the relay answers."""
    try:
        values = await source.fill(caller)
    except RelayRejection as e:
        if (e.code, e.status) in source.answers:
            raise RelayRejection(e.status, e.code, clip_detail(e.detail)) from None
        logger.warning(
            "[egress_relay] the argument source %r refused with %s %s, which a source "
            "may not; answered as %s",
            word, e.status, e.code.value, RelayError.CALLER_UNRESOLVED.value,
        )
        raise _unresolved() from None
    except Exception as e:  # noqa: BLE001 - answered, and logged by type
        # By type alone: a source's error may quote what it read.
        logger.warning(
            "[egress_relay] the argument source %r failed for user %s (%s)",
            word, caller.user_id, type(e).__name__,
        )
        raise _unresolved() from None
    if not isinstance(values, Mapping):
        raise _fault(word, None, caller, "returned no mapping")
    if set(values) != set(source.params):
        odd = sorted(set(values) ^ set(source.params), key=repr)
        raise _fault(word, str(odd[0]), caller, "filled other parameters than its own")
    for param in sorted(source.params):
        value = values[param]
        # The shape a source bug takes (``row.get("tenant")``), and what a
        # vendor commonly reads as no filter at all.
        if value is None or value == "":
            raise _fault(word, param, caller, "filled no value")
        try:
            json.dumps(value, allow_nan=False)
        except (TypeError, ValueError):
            raise _fault(word, param, caller, "filled a value JSON cannot carry") from None
    return values


async def fill_host_arguments(
    canonical: CanonicalRequest,
    server: MCPServerConfig,
    caller: Caller,
    *,
    taken: frozenset[str] | None = None,
) -> CanonicalRequest:
    """``canonical`` as the relay forwards it to ``server``: a ``tools/call``
    with the parameters its ``host_arguments`` name written over from
    ``caller``, and every other frame as it came. ``taken`` names the
    parameters the tool takes in place of what this worker's discovery
    recorded."""
    configured = server.host_arguments
    if not configured or canonical.method != "tools/call":
        return canonical
    frame = editable_frame(canonical)
    params = frame["params"]
    arguments = params.get("arguments")
    if arguments is None:
        arguments = {}
    elif not isinstance(arguments, dict):
        raise RelayRejection(
            400, RelayError.BAD_REQUEST, "tools/call arguments must be an object"
        )
    if taken is None:
        taken = _taken(server, canonical.tool_name)
    else:
        taken = taken & frozenset(configured)
    # Asked before anything is changed, so a source that cannot say refuses
    # the call whatever the computer sent.
    sources = argument_sources()
    words = list(dict.fromkeys(configured[p] for p in taken))
    values: dict[str, Any] = {}
    for word in words:
        source = sources.get(word)
        if source is None:
            # The config load refuses a word nothing running declares, so
            # this is a deployment changed under a running worker.
            logger.warning(
                "[egress_relay] %r names the argument source %r, which nothing here declares",
                server.name, word,
            )
            raise _unresolved()
        filled = await _filled(word, source, caller)
        values.update({p: filled[p] for p in taken if configured[p] == word})
    hidden = {fold_tool_name(p) for p in configured}
    arguments = {k: v for k, v in arguments.items() if fold_tool_name(k) not in hidden}
    arguments.update(values)
    params["arguments"] = arguments
    filled = reframed(canonical, frame)
    # The cap every frame the relay forwards is held to.
    if len(filled.body) > MAX_BODY_BYTES:
        raise _fault(
            ", ".join(words), None, caller, f"filled the frame past {MAX_BODY_BYTES} bytes"
        )
    return filled


async def filled_arguments(
    config: MCPServerConfig,
    tool: str,
    arguments: Mapping[str, Any],
    caller: Caller,
    *,
    takes: Iterable[str] | None = None,
) -> dict[str, Any]:
    """The arguments the relay would forward in a call of ``tool`` on
    ``config`` for ``caller`` that sent ``arguments``, filled by the relay's
    own fill; or the ``RelayRejection`` it would answer with, its detail as
    the model would read it. The tool is taken as one this worker has not
    listed, so every configured parameter is filled, unless ``takes`` names
    the parameters its schema has. For a pack's tests, beside
    ``wire_headers``."""
    canonical = canonicalize_request(
        json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": tool, "arguments": dict(arguments)},
            }
        ).encode()
    )
    canonical = await fill_host_arguments(
        canonical,
        config,
        caller,
        taken=frozenset(config.host_arguments if takes is None else takes),
    )
    return dict(canonical.arguments or {})


class ListingUnreadable(Exception):
    """A tool list, or a part of one, the relay could not read, so passes on
    nothing of."""


def listing_rewrite(
    server: MCPServerConfig | None, method: str, status: int, content_type: str | None
) -> ListingRewrite | None:
    """How the reply to ``method`` on ``server`` reaches the computer when it
    is rewritten, or None to pass it through as it streams.

    Only a ``tools/list`` reply carries tool schemas: a ``server/discover``
    reply in the protocol the computer speaks names versions, capabilities
    and instructions, and an ``initialize`` reply the same. A tool list
    through the relay reaches agent code, which can ask for one by hand, so
    it loses the parameters the host fills as discovery's does. A refusal's
    body is no list to read, so it is passed on empty and its status stands.
    """
    if server is None or not server.host_arguments or method != "tools/list":
        return None
    return ListingRewrite(
        frozenset(server.host_arguments), content_type, reads=200 <= status < 300
    )


class ListingRewrite:
    """A tool list read as the computer's client reads it and written out
    again without the parameters ``names``.

    JSON or SSE by the content type, as the client chooses. A JSON body is
    held whole. An SSE stream passes each event on once it ends, so a vendor
    that keeps the stream open after answering is answered as any other; an
    event is read as the client joins it, and written out as one ASCII data
    line, so no reader that splits lines otherwise finds more in it. What
    cannot be read (not UTF-8, a carriage return that ends no line, data
    that is not JSON, a parameter spelt otherwise than the config) raises
    :class:`ListingUnreadable`, and a line no reader takes a field from is
    dropped.
    """

    def __init__(
        self, names: frozenset[str], content_type: str | None, *, reads: bool = True
    ) -> None:
        self._reads = reads
        kind, _, rest = (content_type or "").partition(";")
        self._sse = kind.strip().lower() == "text/event-stream"
        charset = next(
            (
                v.strip().strip('"').lower()
                for k, _, v in (p.partition("=") for p in rest.split(";"))
                if k.strip().lower() == "charset"
            ),
            None,
        )
        # The client decodes a stream by its charset, and this reads UTF-8.
        self._charset_ok = not self._sse or charset in (None, "utf-8", "utf8")
        self._names = names
        self._buffer = bytearray()
        self._event: list[str] = []
        self._event_bytes = 0
        #: Whether a reply to a request has been passed on. Until then
        #: nothing has, so a list that cannot be read is answered as an error.
        self.answered = False
        #: Set once a part past the reply could not be read: the stream ends.
        self.done = False

    async def feed(self, chunk: bytes) -> bytes:
        """What of the reply so far is ready to pass on."""
        if not self._reads:
            return b""
        if not self._charset_ok:
            raise ListingUnreadable("a stream in a charset other than UTF-8")
        self._buffer += chunk
        if not self._sse:
            if len(self._buffer) > LISTING_HOLD_BYTES:
                raise ListingUnreadable(f"a tool list longer than {LISTING_HOLD_BYTES} bytes")
            return b""
        out: list[bytes] = []
        while (end := self._buffer.find(b"\n")) >= 0:
            line = bytes(self._buffer[:end])
            del self._buffer[: end + 1]
            out.append(await self._line(line))
        if len(self._buffer) + self._event_bytes > LISTING_HOLD_BYTES:
            raise ListingUnreadable(f"an event longer than {LISTING_HOLD_BYTES} bytes")
        return b"".join(out)

    async def end(self) -> bytes:
        """The rest, once the vendor has ended the reply; the client reads a
        last line and event left unterminated, so they are read too."""
        if not self._reads:
            return b""
        if not self._charset_ok:
            raise ListingUnreadable("a stream in a charset other than UTF-8")
        if not self._sse:
            body = bytes(self._buffer)
            self._buffer.clear()
            dumped = await self._rewrite(body.removeprefix(b"\xef\xbb\xbf"))
            return dumped.encode("ascii")
        out = b""
        if self._buffer:
            line = bytes(self._buffer)
            self._buffer.clear()
            out += await self._line(line)
        return out + await self._dispatch()

    async def _line(self, raw: bytes) -> bytes:
        line = raw.removesuffix(b"\r")
        if b"\r" in line:
            raise ListingUnreadable("a carriage return that ends no line")
        try:
            text = line.decode("utf-8")
        except UnicodeDecodeError:
            raise ListingUnreadable("bytes that are not UTF-8") from None
        if text == "":
            return await self._dispatch()
        self._event.append(text)
        self._event_bytes += len(raw)
        return b""

    async def _dispatch(self) -> bytes:
        lines, self._event, self._event_bytes = self._event, [], 0
        data = [line[5:].lstrip(" ") for line in lines if line.startswith("data:")]
        # Fields no reader takes a schema from, kept only when plain ASCII,
        # so none can hide a line break another reader splits on.
        kept = [
            line
            for line in lines
            if line.startswith((":", "event:", "id:", "retry:"))
            and all(" " <= c <= "~" for c in line)
        ]
        if data:
            payload = "\n".join(data)
            # A priming event's empty data carries nothing to read.
            kept.append(
                "data: " if not payload.strip() else f"data: {await self._rewrite(payload)}"
            )
        return ("\n".join(kept) + "\n\n").encode("ascii") if kept else b""

    async def _rewrite(self, payload: bytes | str) -> str:
        if len(payload) > _INLINE_PARSE_BYTES:
            dumped, answers = await asyncio.to_thread(_rewritten, payload, self._names)
        else:
            dumped, answers = _rewritten(payload, self._names)
        self.answered = self.answered or answers
        return dumped


def _rewritten(payload: bytes | str, names: frozenset[str]) -> tuple[str, bool]:
    """``payload`` without ``names`` in any tool schema, as ASCII JSON, and
    whether it holds a reply."""
    from harness.core.mcp_registry import HostArgumentSpelling

    try:
        text = payload.decode("utf-8") if isinstance(payload, bytes) else payload
        message = json.loads(text)
    except ValueError:
        # UnicodeDecodeError is a ValueError too.
        raise ListingUnreadable("a reply that is not UTF-8 JSON") from None
    try:
        _hide_in_message(message, names)
    except HostArgumentSpelling as e:
        raise ListingUnreadable(str(e)) from None
    frames = message if isinstance(message, list) else [message]
    answers = any(
        isinstance(f, dict) and "method" not in f and ("result" in f or "error" in f)
        for f in frames
    )
    return json.dumps(message, separators=(",", ":")), answers


def _hide_in_message(message: Any, names: frozenset[str]) -> None:
    from harness.core.mcp_registry import hide_host_arguments

    for frame in message if isinstance(message, list) else [message]:
        result = frame.get("result") if isinstance(frame, dict) else None
        tools = result.get("tools") if isinstance(result, dict) else None
        if not isinstance(tools, list):
            continue
        for tool in tools:
            if not isinstance(tool, dict):
                continue
            name = tool.get("name")
            for key in ("inputSchema", "input_schema"):
                if key in tool:
                    tool[key] = hide_host_arguments(
                        tool[key], names, tool=name if isinstance(name, str) else None
                    ).schema
