"""Choose documentation examples without calling tools or fetching remote schemas."""

import json
from collections.abc import Callable, Iterator
from typing import Any

from jsonschema import Draft202012Validator
from jsonschema.validators import validator_for
from referencing import Registry

from .mcp_sanitize import DEFAULT_TOOL_TEXT_MAX_LEN, wrapper_name
from .mcp_schema import MCPToolInfo

# Workspace sync runs on the host. Bound work per tool and leave out calls
# that require resolving references or running vendor-supplied regexes.
_MAX_SCHEMA_CHARS = 32_768
_MAX_CHOICES = 8
# A rule can apply to every entry in a collection. Charge the product
# of encoded lengths before validation, across all attempts for one call.
_MAX_VALIDATION_WORK = 262_144

# Tracking evaluated fields or items can revisit the same subschemas many
# times even when both the input and the schema are small.
_UNSUPPORTED_KEYWORDS = frozenset(
    {
        "$ref",
        "$dynamicRef",
        "$recursiveRef",
        "patternProperties",
        "unevaluatedProperties",
        "unevaluatedItems",
    }
)


def _safe_schema(node: Any, depth: int = 0) -> bool:
    if depth > 24:
        return False
    if isinstance(node, dict):
        if (
            not _UNSUPPORTED_KEYWORDS.isdisjoint(node)
            or isinstance(node.get("pattern"), str)
            or node.get("uniqueItems") is True
        ):
            return False
        return all(_safe_schema(child, depth + 1) for child in node.values())
    if isinstance(node, list):
        return all(_safe_schema(child, depth + 1) for child in node)
    return True


def _examples(schema: dict) -> list:
    values = schema.get("examples")
    return values[:_MAX_CHOICES] if isinstance(values, list) else []


def _candidates(
    schema: dict, parameters: dict[str, dict], valid: Callable[[dict, Any], bool]
) -> Iterator[dict]:
    for example in _examples(schema):
        if isinstance(example, dict) and example.keys() <= parameters.keys():
            yield example

    # Only synthesize required arguments. Optional examples can change the
    # meaning of a call, so they belong in a complete example above.
    args = {}
    for name, info in parameters.items():
        if not info["required"]:
            continue
        prop = schema["properties"][name]
        choices = _examples(prop)
        if "default" in prop:
            choices.append(prop["default"])
        choices.extend((info["enum"] or [])[:_MAX_CHOICES])
        for value in choices:
            if valid(prop, value):
                args[name] = value
                break
        else:
            return
    yield args


def example_inputs(schema: dict, parameters: dict[str, dict]) -> Iterator[dict]:
    """Yield complete examples that map to valid requests through the wrapper."""
    try:
        schema_size = len(json.dumps(schema, allow_nan=False))
        if schema_size > _MAX_SCHEMA_CHARS or not _safe_schema(schema):
            return
        # The MCP default is 2020-12. A declared dialect can give a
        # keyword different semantics, so never guess an unknown one.
        dialect = validator_for(schema, default=None) if "$schema" in schema else Draft202012Validator
        if dialect is None:
            return
        validator = dialect(schema, registry=Registry())
        remaining = _MAX_VALIDATION_WORK

        def valid(rule: dict, value: Any) -> bool:
            nonlocal remaining
            size = schema_size if rule is schema else len(json.dumps(rule))
            remaining -= size * len(json.dumps(value))
            if remaining < 0:
                raise ValueError("Example validation budget exceeded")
            check = validator if rule is schema else validator.evolve(schema=rule)
            return check.is_valid(value)

        for args in _candidates(schema, parameters, valid):
            # The wrapper sends optional defaults and drops optional None.
            # Check that exact request, including cross-field constraints.
            wire = {}
            for name, info in parameters.items():
                if info["required"] and name not in args:
                    break
                value = args.get(name, info["default"])
                if value is not None or info["required"]:
                    wire[name] = value
            else:
                if args.keys() <= wire.keys() and valid(schema, wire):
                    yield args
    except Exception:
        # A malformed vendor schema must not prevent the other tools syncing.
        return


def example_call(tool: MCPToolInfo, *, show_enum_default: bool = False) -> str | None:
    """Render a validated call with the same Python names as the wrapper."""
    if getattr(tool, "read_only_hint", False) is not True:
        return None
    bindings = [
        (wire, py, info)
        for wire, py, info in tool.wrapper_parameters()
        if py is not None and wire not in tool.filled_params
    ]
    params = {wire: info for wire, _, info in bindings}
    for args in example_inputs(tool.input_schema, params):
        # The wrapper sends these defaults even when omitted. Show one choice
        # in the shared example without changing the validated request.
        if show_enum_default:
            for key, info in params.items():
                default = info["default"]
                if key not in args and default is not None and default in (info["enum"] or []):
                    args = {**args, key: default}
                    break
        values = [f"{py}={args[wire]!r}" for wire, py, _ in bindings if wire in args]
        call = f"{wrapper_name(tool.name)}({', '.join(values)})"
        # The example must fit both renderers without truncation or a fence breakout.
        if len(call) + call.count("\\") > DEFAULT_TOOL_TEXT_MAX_LEN:
            continue
        if not any(fence in call for fence in ('"""', "'''", "```")):
            return call
    return None
