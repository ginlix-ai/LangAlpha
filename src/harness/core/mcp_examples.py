"""Choose documentation examples without calling tools or fetching remote schemas."""

import json
from collections.abc import Iterator
from typing import Any

from jsonschema import Draft202012Validator
from jsonschema.protocols import Validator
from jsonschema.validators import validator_for
from referencing import Registry

# Workspace sync runs on the host. Bound work per tool and leave out calls
# that require resolving references or running vendor-supplied regexes.
_MAX_SCHEMA_CHARS = 32_768
_MAX_CHOICES = 8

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
    schema: dict, parameters: dict[str, dict], validator: Validator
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
        field = validator.evolve(schema=prop)
        for value in choices:
            if field.is_valid(value):
                args[name] = value
                break
        else:
            return
    yield args


def example_inputs(schema: dict, parameters: dict[str, dict]) -> Iterator[dict]:
    """Yield complete examples that map to valid requests through the wrapper."""
    try:
        if len(json.dumps(schema, allow_nan=False)) > _MAX_SCHEMA_CHARS or not _safe_schema(schema):
            return
        # The MCP default is 2020-12. A declared dialect can give a
        # keyword different semantics, so never guess an unknown one.
        dialect = validator_for(schema, default=None) if "$schema" in schema else Draft202012Validator
        if dialect is None:
            return
        validator = dialect(schema, registry=Registry())
        for args in _candidates(schema, parameters, validator):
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
                if args.keys() <= wire.keys() and validator.is_valid(wire):
                    yield args
    except Exception:
        # A malformed vendor schema must not prevent the other tools syncing.
        return
