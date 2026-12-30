"""Translation of an MCP server's advertised schemas into wrapper facts.

Read-only, over a client the caller connected: the registry, codegen and the
prompt formatter all read a server's schema through this one module, so they
cannot drift into disagreeing about what a tool's parameters or return type
are.
"""

import re
import unicodedata
from collections.abc import Iterable, Iterator
from inspect import cleandoc
from textwrap import dedent
from typing import Any, NamedTuple

from .mcp_sanitize import compact_data_shape, sanitize_tool_name, wrapper_name


def client_identity(client: object) -> dict[str, Any] | None:
    """The handshake card a connected client is holding, as the wire spelled it.

    Never raises, and that is the whole point. This is decoration on paths
    whose real job is tools: a card the SDK keeps somewhere else, or a server
    that stamps nonsense, must not fail a connection or turn a good discovery
    into an error row. The spec says the field is display-only; this makes the
    code agree.

    Dumped by alias so a server discovered in the sandbox and one connected
    here hand the UI the same spelling.
    """
    try:
        info = getattr(client, "server_info", None)
        if info is None:
            return None
        return info.model_dump(mode="json", by_alias=True, exclude_none=True)
    except Exception:  # noqa: BLE001 — a business card is never worth a failure
        return None


# What one server's whole tool list may weigh, over every page: each reply has
# its own cap, which pages would otherwise multiply.
LIST_MAX_BYTES = 8 * 1_048_576
_LIST_MAX_PAGES = 100


async def list_all_tools(client: Any) -> list[Any]:
    """Every page of ``client``'s ``tools/list``; the SDK reads only one.

    Raises past a cap or on a cursor that comes round again, so a list nobody
    finished reading never replaces a good one. Its first page coming again is
    the end instead: a server that ignores cursors sends its one page forever.
    Always asks the server: the SDK would answer a retry from its cache.
    """
    tools: dict[str, Any] = {}
    seen: set[str] = set()
    last: list[Any] = []
    cursor: str | None = None
    size = 0
    for _ in range(_LIST_MAX_PAGES):
        page = await client.list_tools(cursor=cursor, cache_mode="refresh")
        if seen == {page.next_cursor} and page.tools == last:
            return list(tools.values())
        size += len(page.model_dump_json().encode())
        if size > LIST_MAX_BYTES:
            raise RuntimeError(f"tool list exceeds {LIST_MAX_BYTES} bytes")
        for tool in page.tools:
            tools.setdefault(tool.name, tool)
        cursor = page.next_cursor
        # An empty string is a cursor like any other; only its absence ends a list.
        if cursor is None:
            return list(tools.values())
        if cursor in seen:
            raise RuntimeError("tool list never ends: its cursor came round again")
        last = page.tools
        seen.add(cursor)
    raise RuntimeError(f"tool list exceeds {_LIST_MAX_PAGES} pages")


class ResolvedType(NamedTuple):
    type: str
    nullable: bool
    enum: list[Any] | None
    items_type: str | None


def resolve_schema_type(prop: dict[str, Any]) -> ResolvedType:
    """Resolve a property schema to a base JSON type + the facts wrappers need.

    Handles the two shapes real servers actually emit for optionality —
    pydantic's ``anyOf [T, null]`` and the ``type: [T, "null"]`` list form —
    so a nullable string surfaces as ``string`` + nullable instead of
    degrading to ``any``. Anything more exotic still falls back to ``any``.
    """
    t = prop.get("type")
    node = prop
    nullable = False
    if t is None:
        variants = prop.get("anyOf") or prop.get("oneOf")
        if isinstance(variants, list):
            typed = [
                v for v in variants
                if isinstance(v, dict) and v.get("type") != "null"
            ]
            nullable = len(typed) != len(variants)
            if len(typed) == 1:
                node = typed[0]
                t = node.get("type")
    if isinstance(t, list):
        non_null = [x for x in t if x != "null"]
        nullable = nullable or len(non_null) != len(t)
        t = non_null[0] if len(non_null) == 1 else None
    if not isinstance(t, str):
        t = "any"
    enum = prop.get("enum", node.get("enum"))
    if not (isinstance(enum, list) and enum):
        enum = None
    items_type = None
    if t == "array":
        items = node.get("items")
        if isinstance(items, dict) and isinstance(items.get("type"), str):
            items_type = items["type"]
    return ResolvedType(t, nullable, enum, items_type)


_RETURN_TYPE_NAMES = {
    "dict": "dict",
    "dictionary": "dict",
    "list": "list",
    "array": "list",
    "str": "str",
    "string": "str",
    "int": "int",
    "integer": "int",
    "float": "float",
    "number": "float",
    "bool": "bool",
    "boolean": "bool",
}


_RETURNS_HEADER = re.compile(r"^returns?:[ \t]*", re.I | re.M)
_ARGS_HEADER = re.compile(r"^args?:[ \t]*", re.I | re.M)


def _split_returns(description: str | None) -> tuple[str, str]:
    """An indented parameter can itself be called 'returns'."""
    if not isinstance(description, str) or not description:
        return "", ""
    description = description.replace("\r\n", "\n").replace("\r", "\n")
    text = dedent(description) if description[0].isspace() else description
    match = _RETURNS_HEADER.search(text)
    if not match and not _ARGS_HEADER.search(text):
        # Raw Python docstrings can have a flush summary and an indented
        # body. Only clean these when no heading is already at column zero:
        # cleandoc on an Args-only block would promote its first parameter.
        text = cleandoc(text)
        match = _RETURNS_HEADER.search(text)
        if not match:
            # Allow "Read. Returns: dict" without splitting "the endpoint returns: ...".
            summary = text.partition("\n")[0]
            match = re.search(r"(?i)(?<=[.!?])[ \t]+returns?:[ \t]*", summary)
    if not match:
        return text, ""
    return text[: match.start()], text[match.end() :]


def _type_hint(returns: str) -> str:
    # Only known constants may reach the generated Python annotation.
    text = returns.lstrip()
    if re.match(r"list(?:\s*\[\s*dict\b|\s+of\s+(?:dict|record))", text, re.I):
        return "list[dict]"
    token = re.match(r"\w+", text)
    return _RETURN_TYPE_NAMES.get(token[0].lower(), "Any") if token else "Any"


def extract_return_type(description: str | None) -> str:
    """Prompt formatting needs only the hint, without merging every argument."""
    _, returns = _split_returns(description)
    return _type_hint(returns)


class ToolDescription(NamedTuple):
    summary: str
    args: dict[str, str]
    returns: str

    @property
    def return_type(self) -> str:
        return _type_hint(self.returns)


def _merge_guidance(schema: str, prose: str) -> str:
    """Keep the more specific wording when the two sources overlap."""
    if schema in prose:
        return prose
    if prose in schema:
        return schema
    return f"{schema} {prose}"


def parse_tool_description(
    description: str | None,
    *,
    parameters: dict[str, str] | None = None,
    filled_params: frozenset[str] = frozenset(),
    max_intro: int | None = None,
) -> ToolDescription:
    """Merge the author's parameter guidance with the server's schema."""
    intro, result = _split_returns(description)
    returns = cleandoc(result).strip()

    # A third-party description gets one budget before we move its Args
    # into the individual fields. Keep the return contract independent.
    if max_intro is not None and len(intro) > max_intro:
        intro = intro[:max_intro] + "…(truncated)"
    summary, *args = _ARGS_HEADER.split(intro, maxsplit=1)
    descriptions = dict(parameters or {})
    if not args:
        return ToolDescription(summary.strip(), descriptions, returns)

    # A following section at column zero must not prevent dedenting
    # the argument block or turn its heading into an argument.
    body = args[0].strip("\n")
    tail = ""
    if body[:1].isspace() and (heading := re.search(r"(?m)^\S", body)):
        body, tail = body[:heading.start()], body[heading.start():]
    body = dedent(body)
    fields = re.split(r"(?m)^([\w.-]+)(?:[ \t]*\([^:\n]+\))?:[ \t]*", body)
    prose = [summary.strip(), fields[0].strip()]
    for name, text in zip(fields[1::2], fields[2::2], strict=True):
        if name in filled_params:
            continue
        if parameters is not None and name not in parameters:
            prose.append(f"{name}: {text}".strip())
            continue
        descriptions[name] = _merge_guidance(descriptions.get(name, ""), text.strip())
    prose.append(tail.strip())
    return ToolDescription("\n\n".join(filter(None, prose)), descriptions, returns)


def fold_name(name: str | None) -> str:
    """A name reduced to what two spellings of it share: width, case and
    edge whitespace go. The one fold every name match uses, the relay's
    included, so two places cannot disagree about which names are one."""
    return unicodedata.normalize("NFKC", name or "").strip().casefold()


class HostArgumentSpelling(ValueError):
    """A tool spells a host-filled parameter otherwise than the config does.

    The relay writes the configured spelling and takes every other spelling
    of it out of a call, so the vendor would read its own spelling as absent
    and answer unscoped. Refused rather than guessed, so the operator writes
    the vendor's spelling.
    """


class HostArgumentView(NamedTuple):
    #: The schema without the host-filled parameters it lists plainly.
    schema: Any
    #: The host-filled parameters the relay fills on this tool's calls.
    filled: frozenset[str]
    #: Of those, the ones the schema still shows by name, reachable only
    #: through a root reference or combinator this does not rewrite.
    shown: frozenset[str]


#: Root keywords that can admit a top-level argument ``properties`` does not
#: list, so a schema carrying one says nothing certain about what it takes.
_OPEN_KEYWORDS = ("$ref", "allOf", "anyOf", "oneOf", "patternProperties", "if")


def _branches(schema: dict[str, Any]) -> list[dict[str, Any]]:
    """The object schemas a root reference or combinator points at, one
    level deep and local references only: enough to find a parameter that
    is shown there, never a full resolver."""
    def _local(ref: Any) -> Any:
        if not (isinstance(ref, str) and ref.startswith("#/")):
            return None
        node: Any = schema
        for part in ref[2:].split("/"):
            node = node.get(part) if isinstance(node, dict) else None
        return node

    found: list[Any] = [_local(schema.get("$ref"))]
    for key in ("allOf", "anyOf", "oneOf"):
        for node in schema.get(key) if isinstance(schema.get(key), list) else ():
            found.append(node)
            if isinstance(node, dict):
                found.append(_local(node.get("$ref")))
    return [node for node in found if isinstance(node, dict)]


def hide_host_arguments(
    input_schema: Any, names: Iterable[str], *, tool: str | None = None
) -> HostArgumentView:
    """``input_schema`` without the top-level parameters ``names`` fills,
    and which of ``names`` the relay fills on the tool's calls.

    A parameter the model can see is one it will try to set, so they leave
    the schema before any wrapper, doc or summary is made from it. A copy,
    so the schema the server sent stays as it was. Matched by the vendor's
    exact spelling: one that only folds to a configured name raises
    :class:`HostArgumentSpelling`, naming ``tool``.

    A tool is taken not to take a parameter only when its schema is a plain
    object whose ``properties`` lack it, with nothing at the root that could
    admit it otherwise (``_OPEN_KEYWORDS``, ``additionalProperties`` other
    than false). Any other schema is filled, since a wrong "takes none"
    would send the call unscoped.
    """
    configured = list(dict.fromkeys(names))
    if not configured:
        return HostArgumentView(input_schema, frozenset(), frozenset())
    if not isinstance(input_schema, dict):
        return HostArgumentView(input_schema, frozenset(configured), frozenset())
    exact = set(configured)
    wanted = {fold_name(name): name for name in configured}

    def _spelled(properties: Any) -> set[str]:
        if not isinstance(properties, dict):
            return set()
        for key in properties:
            name = wanted.get(fold_name(key)) if isinstance(key, str) else None
            if name is not None and key != name:
                raise HostArgumentSpelling(
                    f"tool {tool!r} names the parameter {key!r}, which host_arguments "
                    f"spells {name!r}: write {key!r} in host_arguments"
                )
        return {key for key in properties if key in exact}

    properties = input_schema.get("properties")
    dropped = _spelled(properties)
    open_root = any(k in input_schema for k in _OPEN_KEYWORDS) or input_schema.get(
        "additionalProperties", False
    ) is not False
    plain = (
        input_schema.get("type") == "object" and isinstance(properties, dict) and not open_root
    )
    shown: set[str] = set()
    if open_root:
        for branch in _branches(input_schema):
            shown |= _spelled(branch.get("properties"))
    filled = frozenset(dropped if plain else configured)
    if not dropped:
        return HostArgumentView(input_schema, filled, frozenset(shown))
    schema = {
        **input_schema,
        "properties": {k: v for k, v in properties.items() if k not in dropped},
    }
    # A complete example may name the hidden field and give it a value.
    # Leave examples on the visible properties available to the generator.
    schema.pop("examples", None)
    required = input_schema.get("required")
    if isinstance(required, list):
        kept = [r for r in required if r not in dropped]
        if kept:
            schema["required"] = kept
        else:
            schema.pop("required", None)
    return HostArgumentView(schema, filled, frozenset(shown))


_JSON_TO_PY = {
    "string": "str",
    "number": "float",
    "integer": "int",
    "boolean": "bool",
    "array": "list",
    "object": "dict",
    "null": "None",
}

# Enums render as Literal[...] only while they stay readable as a signature;
# a hostile or bloated enum falls back to the base type (values still appear,
# capped, in the docstring).
_MAX_LITERAL_VALUES = 8
_MAX_LITERAL_CHARS = 200


def base_annotation(info: dict[str, Any], *, max_values: int = _MAX_LITERAL_VALUES) -> str:
    """The Python type before adding optionality, shared by wrappers and prompts."""
    enum = info.get("enum")
    if (
        enum
        and len(enum) <= max_values
        and all(isinstance(v, (str, int, bool)) for v in enum)
    ):
        literal = "Literal[{}]".format(", ".join(repr(v) for v in enum))
        if len(literal) <= _MAX_LITERAL_CHARS:
            return literal
    json_type = info.get("type")
    if json_type == "array":
        item = _JSON_TO_PY.get(info.get("items_type") or "")
        return f"list[{item}]" if item else "list"
    if not isinstance(json_type, str):
        return "Any"
    return _JSON_TO_PY.get(json_type, "Any")


def wrapper_parameters(parameters: dict[str, dict[str, Any]]) -> Iterator[tuple[str, str | None, dict[str, Any]]]:
    """Resolve name collisions in schema order, then emit Python signature order."""
    optional = []
    seen: set[str] = set()
    for wire, info in parameters.items():
        py = sanitize_tool_name(wire)
        if py is not None:
            while py in seen:
                py += "_"
            seen.add(py)
        if info.get("required"):
            yield wire, py, info
        else:
            optional.append((wire, py, info))
    yield from optional


def prompt_parameters(parameters: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Use the visible Python names for both parameters and their selectors."""
    entries = list(wrapper_parameters(parameters))
    names = {wire: py for wire, py, _ in entries if py is not None}
    result = {}
    for _, py, info in entries:
        if py is None:
            continue
        by = info.get("x-enum-by")
        if isinstance(by, dict):
            by = {names[k]: v for k, v in by.items() if k in names}
            info = {**info, "x-enum-by": by}
        result[py] = info
    return result


class MCPToolInfo:
    """Snapshot of a single tool's schema as reported by its MCP server."""

    def __init__(
        self,
        name: str,
        description: str,
        input_schema: dict[str, Any],
        server_name: str,
        filled_params: frozenset[str] = frozenset(),
        *,
        read_only_hint: bool = False,
        output_schema: dict[str, Any] | None = None,
        data_shape: str = "",
    ) -> None:
        self.name = name
        self.description = description
        self.input_schema = input_schema
        self.output_schema = output_schema
        self.data_shape = compact_data_shape(output_schema) if output_schema else data_shape
        self.server_name = server_name
        #: The parameters of the server's ``host_arguments`` the relay fills
        #: on this tool's calls (``hide_host_arguments``); any other it takes
        #: out of a call.
        self.filled_params = filled_params
        self.read_only_hint = read_only_hint

    def get_parameters(self) -> dict[str, Any]:
        """Return ``{param_name: {type, description, required, default, ...}}``.

        Beyond the historical keys, each entry carries ``has_default`` (a
        stored ``default: null`` is not the same as no default), ``nullable``,
        ``enum`` and ``items_type`` — resolved by :func:`resolve_schema_type`
        so wrappers and docs can show real types and allowed values.

        Total by construction: a schema is whatever a server (or a cache
        written by an older one) says it is, and this runs inside workspace
        asset sync — one ``"properties": []`` must degrade to "no parameters",
        never raise and wedge every other server's sync.
        """
        params: dict[str, Any] = {}

        schema = self.input_schema if isinstance(self.input_schema, dict) else {}
        properties = schema.get("properties")
        if not isinstance(properties, dict):
            return params

        required_raw = schema.get("required")
        required_params = required_raw if isinstance(required_raw, list) else []

        for param_name, param_info in properties.items():
            if not isinstance(param_info, dict):
                param_info = {}
            resolved = resolve_schema_type(param_info)
            params[param_name] = {
                "type": resolved.type,
                "description": param_info.get("description", ""),
                "required": param_name in required_params,
                "default": param_info.get("default"),
                "has_default": "default" in param_info,
                "nullable": resolved.nullable,
                "enum": resolved.enum,
                "items_type": resolved.items_type,
            }
            for key in ("examples", "x-enum-by"):
                if key in param_info:
                    params[param_name][key] = param_info[key]

        return params

    def wrapper_parameters(self) -> Iterator[tuple[str, str | None, dict[str, Any]]]:
        yield from wrapper_parameters(self.get_parameters())

    def to_dict(self) -> dict[str, Any]:
        schema = self.input_schema if isinstance(self.input_schema, dict) else {}
        note = schema.get("x-compact-note")
        return {
            **({"data_shape": self.data_shape} if self.data_shape else {}),
            **({"compact_note": note} if isinstance(note, str) and note else {}),
            "name": wrapper_name(self.name),
            "description": self.description,
            "parameters": prompt_parameters(self.get_parameters()),
            "server_name": self.server_name,
            "return_type": extract_return_type(self.description),
        }
