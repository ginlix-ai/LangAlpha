"""Tool argument parsing middleware.

Bridges two LLM-side serialization quirks before tool args hit Pydantic:

1. JSON-encoded string → Python object, for tool args declared as list/dict
   (some providers return ``'["a","b"]'`` where the schema wants ``["a","b"]``).
2. Python object → JSON-encoded string, for tool args declared as string-typed
   JSON payloads (Write/Edit on ``.json`` files in particular). Models often
   pass the parsed dict directly, which would otherwise trip a Pydantic
   ``string_type`` error before our backend ever runs.

A connector's tool says which of its arguments are text (``text_args``), so a
JSON document it takes as text reaches it as one.
"""
import json
import logging
from collections.abc import Mapping
from typing import Any

from langchain.agents.middleware import AgentMiddleware

logger = logging.getLogger(__name__)


# Tool args that must reach the handler as strings. Without this, an LLM that
# stringifies the payload would have it JSON-decoded back into a dict here, and
# an LLM that passes a dict would be rejected by Pydantic — exactly the two
# failure modes this middleware exists to prevent.
_STRING_VALUED_ARGS: dict[str, frozenset[str]] = {
    "Write": frozenset({"content"}),
    "Edit": frozenset({"old_string", "new_string"}),
}


def _is_text(schema: Any) -> bool:
    """Whether the property takes text and no structure."""
    if not isinstance(schema, Mapping):
        return False
    options = schema.get("anyOf") or schema.get("oneOf") or [schema]
    kinds: set[str] = set()
    for option in options:
        kind = option.get("type") if isinstance(option, Mapping) else None
        kinds.update(kind if isinstance(kind, list) else [str(kind)])
    return "string" in kinds and kinds <= {"string", "null"}


def text_args(tool: Any) -> frozenset[str]:
    """The arguments a tool bound from a plain JSON schema declares as text.

    Our own tools carry a Pydantic model instead and keep the table above.
    """
    schema = getattr(tool, "args_schema", None)
    properties = schema.get("properties") if isinstance(schema, Mapping) else None
    if not isinstance(properties, Mapping):
        return frozenset()
    return frozenset(name for name, prop in properties.items() if _is_text(prop))


def parse_tool_args(
    args, tool_name: str | None = None, text: frozenset[str] = frozenset()
):
    """Coerce a tool-call args dict to match the tool's Pydantic schema.

    Canonical for the live middleware, checkpoint replay, and the order ledger,
    which has to hash the same form the relay will see: string-valued JSON args
    (Write/Edit payloads, and ``text``, what ``text_args`` read off the tool)
    are JSON-encoded, and JSON-looking strings on other args are decoded.
    Non-dict input passes through unchanged. Idempotent, so a caller that
    parses early does not stop the middleware parsing again.
    """
    if not isinstance(args, dict):
        return args

    string_args = _STRING_VALUED_ARGS.get(tool_name or "", frozenset()) | text

    parsed_args = {}
    for key, value in args.items():
        if key in string_args:
            # Field is string-typed: coerce dict/list to JSON; leave any
            # string alone (it IS the payload — do not JSON-decode it).
            if isinstance(value, (dict, list)):
                parsed_args[key] = json.dumps(value, ensure_ascii=False)
                logger.debug(
                    "Encoded %s arg %r from %s to JSON string",
                    tool_name, key, type(value).__name__,
                )
            else:
                parsed_args[key] = value
            continue

        if isinstance(value, str) and (
            (value.startswith("[") and value.endswith("]"))
            or (value.startswith("{") and value.endswith("}"))
        ):
            try:
                parsed_args[key] = json.loads(value)
                logger.debug(
                    "Parsed JSON string argument %r: %s... -> %s",
                    key, value[:50], type(parsed_args[key]).__name__,
                )
            except json.JSONDecodeError:
                parsed_args[key] = value
        else:
            parsed_args[key] = value

    return parsed_args


class ToolArgumentParsingMiddleware(AgentMiddleware):
    """Reconcile LLM arg serialization with each tool's Pydantic schema.

    See module docstring for the two failure modes this handles.
    """

    def _parse_args(self, args, tool_name: str | None = None, tool: Any = None):
        return parse_tool_args(args, tool_name, text_args(tool))

    def _parsed(self, request):
        """The request with parsed args, the model's own tool call left as sent.

        The call dict is the one in the assistant message: writing into it
        would have later requests of this run send the parsed args while the
        checkpoint keeps the raw ones, so the next run's requests would differ
        from those its earlier thinking was produced behind.
        """
        tool_call = request.tool_call
        if "args" not in tool_call:
            return request
        args = self._parse_args(
            tool_call["args"], tool_name=tool_call.get("name"), tool=request.tool
        )
        return request.override(tool_call={**tool_call, "args": args})

    def wrap_tool_call(self, request, handler):
        return handler(self._parsed(request))

    async def awrap_tool_call(self, request, handler):
        return await handler(self._parsed(request))
