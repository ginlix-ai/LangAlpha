"""Bounded summaries of the nested wire keys in a computer tool's input schema."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from itertools import chain
from typing import Any, NamedTuple

# The same tool can reference a recursive definition from many arguments.
# Bound traversal even when nothing is printed, and output even for tiny schemas.
_MAX_NODES = 256
_MAX_ARGUMENT_NODES = 64
_MAX_REQUIRED = 64
_MAX_DEPTH = 8
_MAX_FIELDS = 12
_MAX_ATOM = 64
_MAX_SHAPE = 512
_MAX_TOOL = 1024
SHAPE_LABEL = "Shape (? = optional): "
_LINE_OVERHEAD = len(f"            {SHAPE_LABEL}\n")
_TYPES = ("object", "array", "string", "integer", "number", "boolean", "null")


_ALTERNATIVES = ("$ref", "oneOf", "anyOf", "allOf")
_NESTED = ("properties", "required", "items", *_ALTERNATIVES)
_ANNOTATIONS = {"title", "description", "examples", "default", "deprecated"}
_SCALAR_LIMITS = (
    "pattern",
    "minLength",
    "maxLength",
    "minimum",
    "maximum",
    "exclusiveMinimum",
    "exclusiveMaximum",
    "multipleOf",
)
_OPAQUE = (
    "not",
    "if",
    "patternProperties",
    "prefixItems",
    "dependencies",
    "dependentSchemas",
    "dependentRequired",
)


def _literal(value: Any) -> str:
    if isinstance(value, str) and len(value) <= _MAX_ATOM:
        # Quote runs must survive the Python and Markdown sanitizers identically.
        return (
            repr(value)
            .replace("`", r"\x60")
            .replace('"""', r"\x22\x22\x22")
            .replace("'''", r"\x27\x27\x27")
        )
    if value is None or isinstance(value, (bool, float)):
        return repr(value)
    if isinstance(value, int) and value.bit_length() <= 128:
        return repr(value)
    return "..."


def _join(parts: Iterable[str], separator: str, limit: int) -> str:
    """Cut between fields or alternatives so a partial value never looks valid."""
    result = ""
    for i, part in enumerate(parts):
        prefix = result + separator if result else ""
        if i >= _MAX_FIELDS or len(prefix) + len(part) > limit - len(separator) - 3:
            return prefix + "..."
        result = prefix + part
    return result


def _definition(schema: dict, ref: str) -> Any:
    # Only single local definition names, never arbitrary paths or external URLs.
    if len(ref) <= 256:
        prefix, _, key = ref.rpartition("/")
        if prefix in ("#/$defs", "#/definitions"):
            definitions = schema.get(prefix[2:])
            if isinstance(definitions, dict):
                return definitions.get(key.replace("~1", "/").replace("~0", "~"))
    return None


def _scalar_type(value: str | bool | int | float | None) -> str:
    # JSON distinguishes booleans from numbers and treats 1.0 as an integer.
    if value is None:
        return "null"
    if isinstance(value, str):
        return "string"
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int) or value.is_integer():
        return "integer"
    return "number"


def _narrow_types(kind: Any, allowed: tuple[str, ...]) -> tuple[str, ...] | None:
    """Return None for malformed types and an empty tuple for a disjoint branch."""
    kinds = kind if isinstance(kind, list) else [kind]
    if not kinds or len(kinds) > len(_TYPES) or any(k not in _TYPES for k in kinds):
        return None
    result = []
    for name in kinds:
        if name in allowed:
            result.append(name)
        elif (name == "number" and "integer" in allowed) or (
            name == "integer" and "number" in allowed
        ):
            result.append("integer")
    return tuple(dict.fromkeys(result))


def _shared_choices(rules: list[dict], types: tuple[str, ...] = _TYPES) -> dict | None:
    """Intersect bounded scalar choices and types in schema order."""
    common = None
    for rule in rules:
        if any(k in rule for k in _SCALAR_LIMITS):
            return None
        if "type" in rule:
            types = _narrow_types(rule["type"], types)
            if not types:
                return None
        for keyword in ("const", "enum"):
            if keyword not in rule:
                continue
            values = [rule["const"]] if keyword == "const" else rule["enum"]
            if not isinstance(values, list) or len(values) > _MAX_FIELDS:
                return None
            # Only bounded, printable scalars can become keys.
            if any(_literal(v) == "..." for v in values):
                return None
            choices = {(_scalar_type(v), v): v for v in values}
            if common is None:
                common = choices
            else:
                common = {k: v for k, v in common.items() if k in choices}
    if "number" in types:
        types = (*types, "integer")
    kept = [v for (kind, _), v in (common or {}).items() if kind in types]
    return {"enum": kept} if kept else None


class _Layer(NamedTuple):
    properties: dict
    additional: Any

    def rule(self, key: str) -> Any:
        return self.properties.get(key, self.additional)


class _Fields(NamedTuple):
    """Constraints on the same value across a union or local reference."""

    # Keep the maps separate. Walking just the displayed keys avoids copying
    # unbounded property dictionaries or losing constraints in a shallow merge.
    layers: tuple[_Layer, ...]
    required: list[str]
    selector: dict
    kinds: tuple[str, ...] = ()
    items: tuple[Any, ...] = ()

    def keys(self) -> Iterable[str]:
        def priority(key: str) -> int:
            if key in self.selector:
                return 0
            rank = 2
            for layer in self.layers:
                spec = layer.rule(key)
                if not isinstance(spec, dict):
                    continue
                if "const" in spec:
                    return 0
                if "enum" in spec:
                    rank = 1
            return rank

        # A closed layer admits only its own keys, even across a reference.
        closed = [p.properties for p in self.layers if p.additional is False]
        maps = [min(closed, key=len)] if closed else [p.properties for p in self.layers]
        seen = set()
        for key in chain(sorted(self.required, key=priority), *maps):
            if key not in seen:
                seen.add(key)
                yield key

    def forbids(self, key: str) -> bool:
        return any(layer.rule(key) is False for layer in self.layers)

    def child(self, key: str) -> tuple[Any, _Fields | None]:
        rules = [r for layer in self.layers if (r := layer.rule(key)) is not True]
        rule, inherited = self.intersect(rules)
        if (
            key in self.selector
            and inherited is None
            and isinstance(rule, dict)
            and not ("enum" in rule or "const" in rule)
        ):
            rule = self.selector[key]
        return rule, inherited

    @staticmethod
    def intersect(rules: list[Any]) -> tuple[Any, _Fields | None]:
        """A branch can narrow a shared property or array item, never widen it."""
        if len(rules) > 1:
            # A branch that only annotates a field adds no constraint.
            rules = [
                r
                for r in rules
                if not (isinstance(r, dict) and r.keys() <= _ANNOTATIONS)
            ]
        if len(rules) < 2:
            rule = rules[0] if rules else {}
        else:
            # Resolve only simple overlaps. Do not guess at an intersection.
            if any(
                not isinstance(r, dict) or any(k in r for k in _OPAQUE) for r in rules
            ):
                return None, None
            if any(k in r for r in rules for k in _ALTERNATIVES):
                return None, None
            if any("const" in r or "enum" in r for r in rules):
                return _shared_choices(rules), None
            typed = [r for r in rules if "type" in r]
            if len(typed) > 1 and any(
                not isinstance(r["type"], str) or r["type"] != typed[0]["type"]
                for r in typed
            ):
                return None, None
            inherited = _Fields((), [], {})
            for r in rules:
                inherited = _fields(r, inherited)
                if inherited is None:
                    return None, None
            rule = {"type": typed[0]["type"]} if typed else {}
            if inherited.layers or inherited.required or inherited.items:
                return rule, inherited
        return rule, None


def _fields(node: dict, common: _Fields | None) -> _Fields | None:
    props, required = node.get("properties", {}), node.get("required", [])
    if not isinstance(props, dict) or not isinstance(required, list):
        return None
    if len(required) > _MAX_REQUIRED or not all(
        isinstance(k, str) and len(k) <= _MAX_ATOM for k in required
    ):
        return None
    additional = node.get("additionalProperties", True)
    layers = (_Layer(props, additional),) if props or additional is not True else ()
    items = (node["items"],) if "items" in node else ()
    if common is None:
        return _Fields(layers, required, {}, items=items)
    if len(common.required) + len(required) > _MAX_REQUIRED:
        return None
    return _Fields(
        common.layers + layers,
        common.required + required,
        common.selector,
        items=common.items + items,
    )


def _mapped_selector(discriminator: Any, ref: str) -> dict:
    """Some servers give the tag only in the discriminator's reference map."""
    if not isinstance(discriminator, dict):
        return {}
    name, mapping = discriminator.get("propertyName"), discriminator.get("mapping")
    if not isinstance(name, str) or len(name) > _MAX_ATOM:
        return {}
    if not isinstance(mapping, dict) or len(mapping) > _MAX_FIELDS:
        return {}
    tags = [tag for tag, target in mapping.items() if target == ref]
    return {name: {"enum": tags}} if tags else {}


@dataclass
class _NullMatches:
    """Count implicit matches for oneOf without inventing a new null choice."""

    count: int = 0
    explicit: bool = False
    unknown: bool = False

    def add(self, *, explicit: bool) -> None:
        self.count += 1
        self.explicit |= explicit

    def accepted(self, exclusive: bool) -> bool | None:
        if exclusive and self.count > 1:
            return False
        if self.unknown and (exclusive or not self.count):
            return None
        return self.count > 0


def _opaque(nulls: _NullMatches | None) -> str:
    if nulls is not None:
        nulls.unknown = True
    return "..."


class _Shape:
    """Only object and array edges count toward depth. Every visit costs work."""

    def __init__(self, schema: dict, nodes: int):
        self.limit = min(nodes, _MAX_ARGUMENT_NODES)
        self.schema = schema
        self.visits = 0
        self.has_fields = False

    def render(
        self,
        node: Any,
        room: int,
        depth: int = 0,
        shared: _Fields | None = None,
        nulls: _NullMatches | None = None,
    ) -> str:
        if depth > _MAX_DEPTH or self.visits >= self.limit or room < 8:
            return _opaque(nulls)
        self.visits += 1
        if node is True:
            node = {}
        if node is False:
            return ""
        if not isinstance(node, dict):
            return _opaque(nulls)
        kinds = shared.kinds if shared else ()
        if "type" in node:
            kinds = _narrow_types(node["type"], kinds or _TYPES)
            if kinds is None:
                return _opaque(nulls)
            if not kinds:
                return ""  # Impossible branch. It still consumed a visit.
        if kinds and "null" not in kinds:
            nulls = None
        if any(k in node for k in _OPAQUE):
            return _opaque(nulls)
        choices = [k for k in _ALTERNATIVES if k in node]
        if "const" in node or "enum" in node:
            if choices:
                return _opaque(nulls)
            if nulls is None and not kinds and node.keys() <= _ANNOTATIONS | {"enum"}:
                # A plain enum can be shown incrementally, even if very wide.
                values = node["enum"]
                if isinstance(values, list) and values:
                    return _join(map(_literal, values), " | ", room)
                return "..."
            narrowed = _shared_choices([node], kinds or _TYPES)
            if narrowed is None:
                return _opaque(nulls)
            values = narrowed["enum"]
            if nulls is not None and any(value is None for value in values):
                nulls.add(explicit=True)
                values = [value for value in values if value is not None]
            return _join(map(_literal, values), " | ", room)

        fields = _fields(node, shared)
        if fields is None or len(choices) > 1:
            return _opaque(nulls)
        if choices:
            return self._alternatives(
                node, choices[0], fields._replace(kinds=kinds), room, depth, nulls
            )

        has_keys = bool(fields.required) or any(p.properties for p in fields.layers)

        def typed(kind: str) -> str:
            if kind == "object" and has_keys:
                if any(fields.forbids(k) for k in fields.required):
                    return "..."
                self.has_fields = True
                entries = self._entries(fields, room, depth)
                return "{" + _join(entries, ", ", room - 2) + "}"
            if kind == "array" and fields.items:
                rule, inherited = fields.intersect(list(fields.items))
                item = self.render(rule, room - 2, depth + 1, inherited)
                return f"[{item or '...'}]"
            return kind

        if not kinds:
            # properties, required and items alone don't reject null.
            if nulls is not None:
                nulls.add(explicit=False)
            if has_keys:
                return typed("object")
            if fields.items:
                return typed("array")
            return "any" if not node else "..."
        if nulls is not None and "null" in kinds:
            nulls.add(explicit=True)
            kinds = tuple(k for k in kinds if k != "null")
        if len(kinds) == 1:
            return typed(kinds[0])
        return _join(map(typed, kinds), " | ", room)

    def _alternatives(
        self,
        node: dict,
        key: str,
        fields: _Fields,
        room: int,
        depth: int,
        nulls: _NullMatches | None,
    ) -> str:
        if key == "$ref":
            ref = node[key]
            target = _definition(self.schema, ref) if isinstance(ref, str) else None
            return self.render(target, room, depth, fields, nulls)

        variants = node[key]
        if not isinstance(variants, list) or not variants:
            return _opaque(nulls)
        if key == "allOf" and len(variants) > 1:
            return _opaque(nulls)

        # Reserve space for later selectors before expanding optional details.
        share = room if len(variants) == 1 else max(80, room // len(variants) - 6)

        # Finish the bounded count before _join can truncate the display.
        # A nested union contributes at most one match to its parent.
        matches = _NullMatches()
        parts = []
        for variant in variants:
            if self.visits >= self.limit:
                parts.append(_opaque(matches))
                break
            context = fields
            if isinstance(variant, dict) and isinstance(variant.get("$ref"), str):
                selector = _mapped_selector(node.get("discriminator"), variant["$ref"])
                if selector:
                    context = fields._replace(selector=selector)
            if detail := self.render(variant, share, depth, context, matches):
                parts.append(detail)

        accepted = matches.accepted(key == "oneOf")
        if accepted is None and nulls is not None:
            nulls.unknown = True
        elif accepted:
            if nulls is not None:
                nulls.add(explicit=matches.explicit)
            elif matches.explicit:
                parts.append("null")
        return _join(parts, " | ", room)

    def _entries(self, fields: _Fields, room: int, depth: int) -> Iterable[str]:
        for i, key in enumerate(fields.keys()):
            # Limit candidates, including keys another layer excludes.
            if i >= _MAX_FIELDS:
                yield "..."
                return
            if not isinstance(key, str) or len(key) > _MAX_ATOM:
                yield "..."
                continue
            if fields.forbids(key):
                continue
            label = key if key.isidentifier() else _literal(key)
            prefix = label + (": " if key in fields.required else "?: ")
            child, inherited = fields.child(key)
            detail = self.render(
                child, room - len(prefix) - len("{, ...}"), depth + 1, inherited
            )
            yield prefix + (detail or "...")


def parameter_shapes(
    schema: dict, parameters: Iterable[tuple[str, bool]]
) -> dict[str, str]:
    """Spend one documentation budget in signature order, required inputs first."""
    result = {}
    budget, nodes = _MAX_TOOL, _MAX_NODES
    for name, required in parameters:
        room = min(_MAX_SHAPE, budget - _LINE_OVERHEAD)
        if room < 64 or nodes <= 0:
            break
        prop = schema["properties"][name]
        if not isinstance(prop, dict) or not any(k in prop for k in _NESTED):
            continue
        renderer = _Shape(schema, nodes)
        # Optional top-level None never reaches the wire. Nested values do.
        omitted = None if required else _NullMatches()
        shape = renderer.render(prop, room, nulls=omitted)
        nodes -= renderer.visits
        if renderer.has_fields and shape and shape != "..." and len(shape) <= room:
            if omitted is not None and omitted.explicit:
                note = " (None omits this argument)"
                if len(shape) + len(note) <= room:
                    shape += note
            result[name] = shape
            budget -= _LINE_OVERHEAD + len(shape)
    return result
