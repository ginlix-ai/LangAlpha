"""Directly bound MCP tools: JSON tool calls from the model, through the relay.

The sandbox path hands the model a Python wrapper per MCP tool and lets it
compose them in ``ExecuteCode``. The direct path binds the tool itself, with
its vendor schema (folded only where a provider refuses it, ``_flat_root``),
so a call is one typed tool call the middleware sees and the UI can render. Both paths reach the vendor through the same
egress grant and the same relay route: the host dials its own relay on
loopback with a relay JWT, so policy, token attach and audit are one code
path however the call arrived.

The relay sessions are opened inside the run, not the request. The graph is
driven by the run manager's task and outlives the request's generator when
the client drops, and the transport's session lives in the task that entered
it, so the sessions are entered and closed by ``drive`` around the run
stream itself. Between them the client is held open, so each call reuses
one session instead of paying a handshake through the relay.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import warnings
from collections.abc import AsyncIterator, Collection
from contextlib import AsyncExitStack, aclosing, asynccontextmanager
from dataclasses import dataclass, field, replace
from hashlib import sha1
from typing import TYPE_CHECKING, Any, Mapping

from langchain_core.tools import BaseTool

from harness.agent.middleware.direct_mcp import (
    METADATA_KEY,
    execution_token,
    vendor_questions,
)
from src.config.env import EGRESS_RELAY_SECRET, SERVER_LOOPBACK_URL
from src.observability.langsmith_run import TOOL_PROVIDER
from src.server.services import connector_families
from src.server.services.egress.naming import folded_contains
from src.server.services.egress.execution_token import EXECUTION_HEADER
from src.server.services.egress.relay_jwt import (
    CALLER_HOST,
    identity_claim,
    mint_relay_jwt,
)
from src.server.services.egress.standing import connection_standing
from src.server.services.mcp_app_meta import app_call, apps_extension, connector_key
from src.server.services.mcp_tool_split import DirectServerTools, DirectTool
from src.server.services.tool_binding import (
    app_tools,
    inputs_from_row,
    order_payload,
    order_policy,
    resolve_plan,
)

if TYPE_CHECKING:
    from fastmcp.client.elicitation import ElicitResult
    from mcp_types import ElicitRequestParams

    from harness.core.session import Session
    from src.server.services.computer_manager._types import WorkspaceToolView

logger = logging.getLogger(__name__)

_NAME_SAFE = re.compile(r"[^A-Za-z0-9_-]")
# The strictest provider limit on a tool name.
_MAX_TOOL_NAME = 64


def direct_tool_name(server: str, tool: str) -> str:
    """``mcp__<server>__<tool>``: distinct per server so two vendors' ``account_*``
    tools cannot collide, and prefixed so the frontend can route on it.

    The plain form is kept only while it is unambiguous. A segment the provider
    would reject, a server name carrying the ``__`` separator, or an overflow of
    the limit each fall back to a digest of the *pair*, because two tools bound
    under one name are not merely mislabelled: the tools node keeps whichever
    came last, and ``DirectMcpPolicyMiddleware`` then gates the call against the
    other tool's connection.

    Over the limit it is the *server* that gives way, never the tool: a long
    server name would otherwise eat the whole budget and leave ``read_order``
    and ``cancel_order`` the same name. Only a tool long enough to overrun on
    its own is trimmed, and the digest sits ahead of the cut so identity
    survives it.
    """
    safe_server = _NAME_SAFE.sub("_", server).replace("__", "_")
    safe_tool = _NAME_SAFE.sub("_", tool)
    plain = f"mcp__{safe_server}__{safe_tool}"
    if plain == f"mcp__{server}__{tool}" and len(plain) <= _MAX_TOOL_NAME:
        return plain
    digest = sha1(f"{server}\x00{tool}".encode()).hexdigest()[:8]
    tail = f"_{digest}__{safe_tool}"
    keep = _MAX_TOOL_NAME - len("mcp__") - len(tail)
    if keep >= 1:
        return f"mcp__{safe_server[:keep]}{tail}"
    return f"mcp__{safe_server[:1]}_{digest}__{safe_tool}"[:_MAX_TOOL_NAME]


# A turn's whole direct budget, across every server it binds. The per-server
# discovery caps sit at 128 tools and 400,000 schema characters, but those
# size the cached JSON and the sandbox wrapper module; nothing there bounds
# what a provider is asked to accept in one request. These do. The agent
# already carries roughly 25 to 40 tools of its own, so 64 direct ones keep a
# turn near a hundred definitions, and 120,000 characters of schema is about
# thirty thousand tokens, which is a large but survivable slice of context.
MAX_DIRECT_TOOLS = 64
MAX_DIRECT_SCHEMA_CHARS = 120_000

# The Anthropic API refuses a tool whose input schema combines at the root,
# and langchain-anthropic drops one before the request, on every route that
# speaks its format (DeepSeek, Kimi and MiniMax as well as Claude).
_ROOT_COMBINATORS = ("anyOf", "oneOf", "allOf")
# Deeper than real schemas nest. A vendor's chain of refs could otherwise
# exhaust the stack in the budget check, which no one tool's failure guards.
_MAX_FOLD_DEPTH = 32


@dataclass
class _Budget:
    """What a turn has left to spend on direct tool definitions."""

    tools: int = 0
    chars: int = 0

    def take(self, tool: DirectTool) -> bool:
        if self.tools >= MAX_DIRECT_TOOLS:
            return False
        # Charged as sent: folding a root combination can copy a referenced
        # definition beside the one it came from. A schema that cannot be
        # folded could not be bound either, so it spends nothing.
        try:
            sent = {**tool.schema, "input_schema": _sent_input_schema(tool.schema)}
        except Exception:
            logger.warning("[DIRECT_MCP] %r: unreadable input schema", tool.name, exc_info=True)
            return False
        size = len(json.dumps(sent, ensure_ascii=False, default=str))
        if self.chars + size > MAX_DIRECT_SCHEMA_CHARS:
            return False
        self.tools += 1
        self.chars += size
        return True


def admit_within_budget(
    by_server: Mapping[str, Any],
) -> tuple[dict[str, list[DirectTool]], list[tuple[str, DirectTool]]]:
    """Split each server's tools into the ones a turn can afford, and the rest.

    Order tools are seated first, at every server, because losing one to a
    quote tool the user also bound direct is not a smaller toolset but a
    brokerage whose reads work and whose orders are gone. Everything else is
    taken one per server in rotation rather than server by server, so a broker
    publishing eighty tools cannot spend the whole budget before a second
    connection is reached at all: every server keeps a usable share, and a user
    who wants more of one narrows the others on the Plugins page.
    """
    queues = {name: list(entry.tools or ()) for name, entry in by_server.items()}
    admitted: dict[str, list[DirectTool]] = {name: [] for name in queues}
    dropped: list[tuple[str, DirectTool]] = []
    budget = _Budget()

    for name in queues:
        rest: list[DirectTool] = []
        for tool in queues[name]:
            if tool.resolved.order is None:
                rest.append(tool)
            elif budget.take(tool):
                admitted[name].append(tool)
            else:
                dropped.append((name, tool))
        queues[name] = rest

    while any(queues.values()):
        for name, queue in queues.items():
            if not queue:
                continue
            tool = queue.pop(0)
            if budget.take(tool):
                admitted[name].append(tool)
            else:
                dropped.append((name, tool))
    return admitted, dropped


def relay_http_client(*, refusals: list[str] | None = None, **kwargs: Any) -> Any:
    """The MCP client's HTTP client, carrying the order grant when there is one.

    The grant is per call and the session is per turn, so it cannot be a header
    on the transport: it is read from a contextvar at send time. The MCP client
    runs each POST inside the context of whoever sent the message, which is
    what makes a value set around one ``await`` visible to the task that dials.

    Built by the SDK's own factory: a bare ``AsyncClient`` would drop the read
    timeout to five seconds and cut every slow vendor call.

    ``refusals`` collects the relay's own refusal codes (``X-Relay-Error``),
    which the MCP client's errors do not carry.
    """
    from mcp.shared._httpx_utils import create_mcp_http_client

    async def attach_grant(request: Any) -> None:
        token = execution_token.get()
        if token:
            request.headers[EXECUTION_HEADER] = token

    # The transport passes ``follow_redirects``, which is not one of the
    # factory's parameters; the SDK decides redirects itself.
    kwargs.pop("follow_redirects", None)
    client = create_mcp_http_client(**{k: v for k, v in kwargs.items() if v is not None})
    client.event_hooks.setdefault("request", []).append(attach_grant)
    if refusals is not None:

        async def note_refusal(response: Any) -> None:
            if code := response.headers.get("x-relay-error"):
                refusals.append(code)

        client.event_hooks.setdefault("response", []).append(note_refusal)
    return client


async def answer_vendor_elicitation(
    message: str, response_type: object, params: ElicitRequestParams, context: object
) -> ElicitResult:
    """Answer a vendor's question mid-call by the rule of the guard that let
    the call through, and decline it where no guard set one.

    A call nobody is there to answer for is answered only by a rule the
    product area wrote for its own vendors (``VendorQuestions.answer``), such
    as a brokerage confirming an order its gate already approved. Every
    answer is recorded on the call's record, so the guard can settle a call
    whose vendor was told no as one that ran nothing.
    """
    from fastmcp.client.elicitation import ElicitResult
    from mcp_types import ElicitRequestFormParams

    asked = vendor_questions.get()
    schema = (
        params.requested_schema if isinstance(params, ElicitRequestFormParams) else None
    )
    content = asked.answer(message, schema) if asked is not None else None
    if asked is not None and content is not None:
        asked.confirmed.append(message)
        logger.info("[DIRECT_MCP] answered a vendor's question mid-call: %r", message)
        return ElicitResult(action="accept", content=content)
    if asked is not None:
        asked.declined.append(message)
    logger.warning(
        "[DIRECT_MCP] declined a vendor's question mid-call (%s): %r",
        "no rule answers it" if asked is not None else "no guard holds the call",
        message,
    )
    return ElicitResult(action="decline")


def _relay_transport(
    url: str,
    headers: dict[str, str],
    check_results: bool = True,
    refusals: list[str] | None = None,
) -> Any:
    """fastmcp's HTTP transport, reading a streamed reply up to the relay's own
    cap. The SDK's default ends the session at 1 MiB, which a connector's page
    or a large result passes, and fastmcp has no setting for it."""
    from fastmcp.client.transports import StreamableHttpTransport
    from fastmcp.client.transports.base import TransportOptions
    from mcp.client.streamable_http import streamable_http_client

    from src.server.services.egress.relay import MAX_RESPONSE_BYTES

    class RelayTransport(StreamableHttpTransport):
        @asynccontextmanager
        async def connect_session(
            self, *, transport_options: Any = None, **session_kwargs: Any
        ) -> AsyncIterator[Any]:
            options = transport_options or TransportOptions()
            async with (
                relay_http_client(headers=dict(self.headers), refusals=refusals) as http_client,
                streamable_http_client(
                    self.url,
                    http_client=http_client,
                    max_sse_event_size=MAX_RESPONSE_BYTES,
                ) as (reads, writes),
                options.session_class(
                    reads, writes, validate_tool_results=check_results, **session_kwargs
                ) as session,
            ):
                yield session

    return RelayTransport(url=url, headers=headers)


def relay_mcp_client(
    grant_id: str,
    *,
    token: str,
    check_results: bool = True,
    refusals: list[str] | None = None,
) -> Any:
    """One MCP client dialling the host's own relay on loopback for one grant.

    The only construction of it, because everything that makes a host-side call
    a host-side call is here: the loopback address, the grant in the path, the
    relay JWT, and the HTTP client that attaches an execution grant when the
    caller holds one. A second copy would be a second answer to "does this call
    carry the order token".

    ``check_results`` holds a result to the tool's output schema, which a new
    session lists the server's tools for once the call has run. A caller that
    opens one per call leaves it off, or a call that worked is reported failed
    when that listing fails. ``refusals`` is ``relay_http_client``'s.
    """
    from fastmcp import Client

    return Client(
        _relay_transport(
            f"{SERVER_LOOPBACK_URL}/v1/egress/{grant_id}",
            {"Authorization": f"Bearer {token}"},
            check_results,
            refusals,
        ),
        # Declared, not only answered: a vendor that confirms its own orders
        # refuses the call outright from a client that cannot be asked.
        elicitation_handler=answer_vendor_elicitation,
        extensions=[apps_extension()],
    )


# How long a turn waits for one relay session before giving up on opening it
# ahead of time. Opening early only buys the first call's handshake, so a
# session that is not ready quickly is worth less than the delay it adds in
# front of the first token. A server that times out here is treated exactly
# like one that refused to open: warned about, left closed, and reopened per
# call by the tools that need it.
SESSION_OPEN_TIMEOUT_S = 5.0


@dataclass
class DirectMCPBinding:
    """The tools bound for one turn, the clients behind them, and the policy.

    ``check`` is the port ``DirectMcpPolicyMiddleware`` calls per tool call. It
    reads the server's own row again rather than the set bound at turn start:
    consent withdrawn on the Plugins page mid-turn, a connection that went to
    ``needs_reauth``, a row or its plugin switched off, a tool moved back to
    the sandbox, or an order gate switched on (on the row, or by the user
    lowering their trading permission), refuses the next call instead of the
    next turn.
    """

    user_id: str | None = None
    workspace_id: str | None = None
    tools: list[BaseTool] = field(default_factory=list)
    #: Each server's tools that have a page, whether or not the turn's budget
    #: seated them: part of what decided the path of the ones it did.
    apps: dict[str, frozenset[str]] = field(default_factory=dict)
    _clients: list[tuple[str, Any]] = field(default_factory=list)

    def ask_every_order(self) -> None:
        """Put every order of this turn to the user first, whatever their
        settings or plans: for a turn that starts long after it was asked for,
        or that a teammate's words set off."""
        for tool in self.tools:
            stamp = (tool.metadata or {}).get(METADATA_KEY)
            if stamp and stamp.get("order") is not None:
                stamp["approval"] = True
                stamp["preapproval"] = False

    def add_server(self, name: str, client: Any) -> None:
        self._clients.append((name, client))

    async def check(
        self, server: str, tool: str, approval: bool = False
    ) -> str | None:
        standing = await connection_standing(
            self.user_id, server, tool, workspace_id=self.workspace_id
        )
        if isinstance(standing, str):
            return standing
        # Resolved the way the binder resolved it, so a tool the user moved
        # back to the sandbox mid-turn stops being callable here. The relay's
        # own direct-only gate cannot catch this one: it refuses a sandbox
        # caller reaching a direct tool, and this call arrives as the host.
        inputs = inputs_from_row(standing.row, self.apps.get(server, frozenset()))
        plan = resolve_plan(standing.vendor, standing.granted, inputs)
        if not folded_contains(plan.direct, tool):
            return (
                f"{tool} is no longer bound directly; "
                "send this again to reach it from the sandbox"
            )
        # The interrupt is wired from the stamp made at turn start, so a switch
        # to asking about orders would otherwise not reach a tool already bound:
        # the call would run ungated for the rest of the turn. Refusing sends
        # the user back through a turn whose tools carry the current answer.
        if not approval and self._now_needs_approval(tool, standing.vendor, standing.row):
            return (
                f"{tool} now needs your approval on every call; "
                "send this again so it can ask you first"
            )
        return None

    def _now_needs_approval(
        self, tool: str, vendor: str | None, row: Mapping[str, Any] | None
    ) -> bool:
        """Whether the row gates this tool right now, not at turn start.

        The governed tools answer first because they answer alone: a tool no
        family governs is gated by nothing a row can say, so the row's
        switches are read only for one it does.
        """
        if connector_families.governed_action(vendor, tool) is None:
            return False
        policy = order_policy(
            vendor, tool, order_approval=inputs_from_row(row).order_approval
        )
        return policy is not None and policy.approval

    async def drive(self, stream: AsyncIterator[Any]) -> AsyncIterator[Any]:
        """Run ``stream`` with every relay session open around it.

        A server whose session cannot be opened is left closed with a warning
        rather than failing the turn: its tools then open a session per call,
        or fail per call with the same reason, and the rest of the toolset is
        unaffected.
        """
        async with AsyncExitStack() as stack:

            async def _open(server: str, client: Any) -> None:
                try:
                    await asyncio.wait_for(
                        stack.enter_async_context(client), SESSION_OPEN_TIMEOUT_S
                    )
                except TimeoutError:
                    logger.warning(
                        "[DIRECT_MCP] %r: relay session did not open within %ss; "
                        "its tools will open one per call",
                        server,
                        SESSION_OPEN_TIMEOUT_S,
                    )
                except Exception as e:
                    logger.warning(
                        "[DIRECT_MCP] %r: relay session failed to open: %s", server, e
                    )

            # Concurrently, because these handshakes stand between the user and
            # the first token: opened in sequence, one slow server delays every
            # server behind it and the waits add up across the whole set, so a
            # turn that would never call those tools still looks hung.
            await asyncio.gather(*(_open(s, c) for s, c in self._clients))
            # Closed inside the sessions, so a tool cancelled by the close
            # still finds its session open while it unwinds.
            async with aclosing(stream):
                async for event in stream:
                    yield event


def _flat_root(schema: Mapping[str, Any]) -> dict[str, Any]:
    """``schema`` with a root ``anyOf``/``oneOf``/``allOf`` folded into one
    object: every branch's properties, required where every branch of a
    choice requires them or any part of an ``allOf`` does.

    The vendor still checks a call against its own schema, so the looser one
    costs at most a refused call. A dropped tool would leave a brokerage whose
    reads answer and whose orders are quietly not there.
    """
    if not any(key in schema for key in _ROOT_COMBINATORS):
        return dict(schema)
    return _folded(schema, schema, {}, 0)


def _sent_input_schema(schema: Mapping[str, Any]) -> dict[str, Any]:
    return _flat_root(schema.get("input_schema") or {"type": "object"})


def _declared_parameters(schema: Mapping[str, Any]) -> list[str]:
    """The top-level parameters a tool's input schema declares, a root
    ``$ref`` (``{"$ref": "#/$defs/order"}``) followed to the object it names."""
    sent = _sent_input_schema(schema)
    root = _branch(sent, sent, {}, 0)
    properties = root.get("properties") if isinstance(root, Mapping) else None
    return sorted(properties) if isinstance(properties, Mapping) else []


def _folded(
    root: Mapping[str, Any], node: Mapping[str, Any], folded: dict[str, Any], depth: int
) -> dict[str, Any]:
    flat = {key: value for key, value in node.items() if key not in _ROOT_COMBINATORS}
    properties = dict(flat.get("properties") or {})
    required = list(flat.get("required") or ())
    needed: set[str] = set()
    for key in _ROOT_COMBINATORS:
        branches = [_branch(root, b, folded, depth + 1) for b in node.get(key) or ()]
        branches = [b for b in branches if isinstance(b, Mapping)]
        offered: dict[str, list[Any]] = {}
        for branch in branches:
            for name, sub in (branch.get("properties") or {}).items():
                subs = offered.setdefault(name, [])
                if sub not in subs:
                    subs.append(sub)
        for name, subs in offered.items():
            # A choice holds one branch, so each definition it gives stays on
            # offer; every part of an allOf holds, so any one alone is looser.
            one = subs[0] if key == "allOf" or len(subs) == 1 else {"anyOf": subs}
            properties.setdefault(name, one)
        sets = [set(branch.get("required") or ()) for branch in branches]
        if key == "allOf":
            needed.update(*sets)
        elif sets:
            needed |= set.intersection(*sets)
    required += sorted(needed - set(required))
    flat.update(type="object", properties=properties)
    if required:
        flat["required"] = required
    else:
        flat.pop("required", None)
    return flat


def _branch(root: Mapping[str, Any], item: Any, folded: dict[str, Any], depth: int) -> Any:
    """``item`` as the object it stands for: a ref into ``root`` followed, its
    sibling keys kept over the target's, and a combination of its own folded in.

    ``folded`` holds each ref's result, so a definition reached from many
    branches is folded once and one met again inside itself stays a bare ref:
    the work follows the vendor's schema, not every path through it.
    """
    if not isinstance(item, Mapping) or depth > _MAX_FOLD_DEPTH:
        return item
    ref = item.get("$ref")
    if isinstance(ref, str) and ref.startswith("#"):
        if ref not in folded:
            folded[ref] = None
            target = _pointer(root, ref)
            folded[ref] = _branch(root, target, folded, depth + 1) if isinstance(target, Mapping) else None
        if folded[ref] is not None:
            item = {**folded[ref], **{k: v for k, v in item.items() if k != "$ref"}}
    if any(key in item for key in _ROOT_COMBINATORS):
        return _folded(root, item, folded, depth)
    return item


def _pointer(root: Mapping[str, Any], ref: str) -> Any:
    """What a local ref (``#/$defs/order``) names in ``root``, or None."""
    target: Any = root
    for part in ref[1:].split("/")[1:]:
        part = part.replace("~1", "/").replace("~0", "~")
        if isinstance(target, Mapping):
            target = target.get(part)
        elif isinstance(target, list) and part.isdigit() and int(part) < len(target):
            target = target[int(part)]
        else:
            return None
    return target


async def _within_family_rules(
    user_id: str, by_server: Mapping[str, DirectServerTools]
) -> Mapping[str, DirectServerTools]:
    """The servers' tools less those a connector family's policy rule
    withholds from the user.

    Per turn rather than in the view: the view is frozen across turns, and a
    policy set after it was built must still keep these tools unbound. The
    policy is read only when a rule could withhold some tool here.
    """
    covered = {
        (entry.vendor, tool.name): family
        for entry in by_server.values()
        for tool in entry.tools
        if (family := connector_families.withheld_by(entry.vendor, tool.name)) is not None
    }
    if not covered:
        return by_server
    from src.server.services.policy import withheld_text
    from src.server.services.account import policy_for

    policy = await policy_for(user_id)
    withheld = {
        family.name: family
        for family in covered.values()
        if withheld_text(policy, family.policy_rule) is not None
    }
    if not withheld:
        return by_server
    for name in sorted(withheld):
        logger.info(
            "[DIRECT_MCP] %s tools withheld by the %s rule for user %s",
            name, withheld[name].policy_rule, user_id,
        )
    return {
        name: replace(
            entry,
            tools=tuple(
                t
                for t in entry.tools
                if (family := covered.get((entry.vendor, t.name))) is None
                or family.name not in withheld
            ),
        )
        for name, entry in by_server.items()
    }


def _keep_call_for_page(
    lc_tool: Any, client: Any, name: str, uri: str, connector: str
) -> None:
    """Have ``lc_tool`` keep each call beside its result, for the page to draw.

    LangChain's own body returns the result as the model reads it, and what
    the transcript has of the call is what the model wrote, which the argument
    parser and the size limits have since changed.
    """
    from langchain.mcp.tools import _convert_call_tool_result

    async def call(**arguments: Any) -> tuple[Any, dict[str, Any]]:
        async with client:
            result = await client.call_tool(name, arguments, raise_on_error=False)
        content, artifact = _convert_call_tool_result(result)
        shown = app_call(uri, connector, arguments, result)
        if shown is None:
            logger.info("[DIRECT_MCP] %r: call too large to show in its page", name)
            return content, artifact
        return content, {**(artifact or {}), **shown}

    lc_tool.coroutine = call


async def prepare_direct_mcp_tools(
    *,
    user_id: str | None,
    workspace_id: str,
    sandbox_id: str | None = None,
    computer_id: str | None = None,
    grants: Mapping[str, str],
    by_server: Mapping[str, DirectServerTools],
) -> DirectMCPBinding:
    """Build the tools for one turn; nothing is dialled until ``drive``."""
    binding = DirectMCPBinding(user_id=user_id, workspace_id=workspace_id)
    if not by_server or not grants or not EGRESS_RELAY_SECRET or not user_id:
        return binding
    by_server = await _within_family_rules(user_id, by_server)

    from mcp.types import Tool

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        from langchain.mcp import as_langchain_tool

    minted = mint_relay_jwt(
        EGRESS_RELAY_SECRET,
        user_id=user_id,
        workspace_id=workspace_id,
        sandbox_id=sandbox_id,
        computer_id=computer_id,
        caller=CALLER_HOST,
    )

    # Only a granted server can be reached, so only a granted server may spend
    # the budget: one that lost its grant would otherwise displace tools from a
    # healthy connection and then be skipped anyway, leaving the capacity spent
    # on nothing.
    grantable = {name: entry for name, entry in by_server.items() if grants.get(name)}
    affordable, dropped = admit_within_budget(grantable)
    if dropped:
        logger.warning(
            "[DIRECT_MCP] over the turn budget of %d tools / %d schema chars: "
            "dropped %d tool(s): %s",
            MAX_DIRECT_TOOLS,
            MAX_DIRECT_SCHEMA_CHARS,
            len(dropped),
            ", ".join(f"{s}/{t.name}" for s, t in dropped[:20]),
        )
    # An order tool that could not be seated even with priority means the whole
    # server stays unbound: a brokerage whose reads answer and whose orders
    # quietly are not there reads as working, and the model would compose an
    # order out of the tools that remain.
    starved: dict[str, list[str]] = {}
    for server, tool in dropped:
        if tool.resolved.order is not None:
            starved.setdefault(server, []).append(tool.name)
    for server, order_tools in starved.items():
        logger.warning(
            "[DIRECT_MCP] %r: order tools over budget (%s); none of its tools "
            "are bound directly this turn",
            server,
            ", ".join(sorted(order_tools)),
        )
        affordable[server] = []

    for server, entry in by_server.items():
        grant_id = grants.get(server)
        affordable_tools = affordable.get(server) or ()
        if not grant_id or not affordable_tools:
            continue
        client = relay_mcp_client(grant_id, token=minted.token)
        binding.apps[server] = app_tools(direct.schema for direct in entry.tools)
        bound = 0
        for direct in affordable_tools:
            schema = direct.schema
            try:
                tool = Tool(
                    name=schema["name"],
                    description=schema.get("description"),
                    input_schema=_sent_input_schema(schema),
                )
                # No I/O for a client that is not entered: the session opens
                # in ``drive``.
                lc_tool = await as_langchain_tool(tool, client)
            except Exception as e:
                logger.warning(
                    "[DIRECT_MCP] %r/%r: could not bind: %s",
                    server,
                    schema.get("name"),
                    e,
                )
                continue
            if uri := schema.get("app_uri"):
                _keep_call_for_page(lc_tool, client, tool.name, uri, connector_key(entry.url))
            lc_tool.name = direct_tool_name(server, tool.name)
            # Everything but the vendor comes off the resolution the plan
            # already made, so the composite, the relay and this stamp cannot
            # disagree about what a call is or which calls stop.
            lc_tool.metadata = {
                **(lc_tool.metadata or {}),
                METADATA_KEY: {
                    "server": server,
                    "tool": tool.name,
                    # The brokerage whose rules this call is judged by, from
                    # the address the grant was issued for. The server name is
                    # the user's to choose, so it says nothing about a vendor.
                    "vendor": entry.vendor,
                    # What this call does to an order, or null when it does
                    # nothing to one. Read by the surface that renders the
                    # call and by whatever governs it.
                    "order": order_payload(direct.resolved.order),
                    # A `both` tool keeps its sandbox wrapper, so the prompt
                    # must not tell the model this one is call-only.
                    "sandboxed": direct.sandboxed,
                    "approval": direct.resolved.approval,
                    # An order tool's declared parameters, which its ledger
                    # holds a call to before the card shows it: a key the
                    # schema does not name is one no card can show.
                    **(
                        {
                            "parameters": _declared_parameters(schema),
                            # Asks, unless something the user approved ahead
                            # covers the call.
                            "preapproval": direct.resolved.order.preapproval,
                        }
                        if direct.resolved.order is not None
                        else {}
                    ),
                },
                # What its trace runs are filed under. A server the user added
                # is named by the user, and the digest posts to a shared
                # channel, so it is filed as a kind rather than by that label.
                TOOL_PROVIDER: entry.vendor or "custom_mcp",
            }
            binding.tools.append(lc_tool)
            bound += 1
        if bound:
            binding.add_server(server, client)
            logger.info(
                "[DIRECT_MCP] %r: bound %d tool(s) through grant %s",
                server,
                bound,
                grant_id,
            )
    return binding


async def direct_tools_for_turn(
    session: "Session",
    *,
    user_id: str | None,
    workspace_id: str,
    view: "WorkspaceToolView | None" = None,
    servers: Collection[str] | None = None,
) -> DirectMCPBinding:
    """A turn's direct toolset, bound but not opened (the run opens it,
    ``drive``), of ``servers`` alone where the turn reaches only those
    (``harness.agent.subagents.ceiling.turn_reach``).

    A binder that fails costs the turn its direct tools and not the turn: the
    rest of the toolset is still reachable through the sandbox.
    """
    try:
        return await bind_direct_mcp_tools(
            session, user_id=user_id, workspace_id=workspace_id, view=view, servers=servers
        )
    except Exception:
        logger.warning("[DIRECT_MCP] binding failed; running without", exc_info=True)
        return DirectMCPBinding(user_id=user_id)


async def bind_direct_mcp_tools(
    session: "Session",
    *,
    user_id: str | None,
    workspace_id: str,
    view: "WorkspaceToolView | None" = None,
    servers: Collection[str] | None = None,
) -> DirectMCPBinding:
    """The agent turn's shape: the split and the grants come from the project's frozen
    view when the caller holds one. ``servers`` is the turn's reach, None for
    every server: a server outside it is left out before the budget is
    shared, so it neither spends the budget nor gets a client.

    The project comes from the caller, never from the session: one session
    serves every project on its machine, so its own labels name whichever
    project built it and a turn on any sibling would mint a token claiming
    that one. The same goes for the split: the session's copy is whichever
    sibling resolved last, so a turn reads the view frozen for its project.
    """
    by_server = view.direct_mcp_tools if view is not None else session.direct_mcp_tools
    if servers is not None:
        by_server = {name: entry for name, entry in by_server.items() if name in servers}
    egress = view.egress_binding if view is not None else session.egress_binding
    if not by_server or egress is None:
        return DirectMCPBinding(user_id=user_id)
    return await prepare_direct_mcp_tools(
        user_id=user_id,
        workspace_id=workspace_id,
        # Absent, not "": the host path runs for a session whose sandbox is not
        # provisioned, and the validator refuses an empty identity claim.
        sandbox_id=identity_claim(getattr(session.sandbox, "sandbox_id", None)),
        computer_id=identity_claim(getattr(session, "computer_id", None)),
        grants=egress.grants,
        by_server=by_server,
    )
