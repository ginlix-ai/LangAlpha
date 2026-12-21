"""Tool Function Generator - MCP tool schemas to sandbox wrapper modules.

The sandbox MCP client itself is NOT generated: it ships verbatim from
``sandbox/mcp_client_runtime.py`` (a static, lintable, directly-testable
module). ``generate_mcp_client_code`` composes that source with a JSON
config epilogue carrying all per-workspace variance; this module otherwise
generates only the per-server wrapper functions and their docs.
"""

import hashlib
import json
import posixpath
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from textwrap import indent
from typing import Any

import structlog

from harness.agent.provenance.types import RESULT_BODY_MAX_BYTES
from harness.config.core import DATA_TOKEN_AUTH, MCPServerConfig

from .mcp_examples import example_inputs
from .mcp_input_shape import SHAPE_LABEL, parameter_shapes
from .mcp_sanitize import (
    DEFAULT_TOOL_TEXT_MAX_LEN,
    discovery_should_use_secrets,
    is_untrusted_server,
    sanitize_tool_markdown,
    wrapper_name,
    sanitize_tool_set,
    sanitize_tool_text,
)
from .mcp_schema import base_annotation, MCPToolInfo, ToolDescription, parse_tool_description
from .paths import DEFAULT_SANDBOX_ROOT, SandboxLayout, WorkspaceLayout

logger = structlog.get_logger(__name__)


_RUNTIME_FILE = Path(__file__).parent / "sandbox" / "mcp_client_runtime.py"


@lru_cache(maxsize=1)
def client_runtime_source() -> str:
    """The static sandbox client runtime, uploaded verbatim (plus epilogue)."""
    return _RUNTIME_FILE.read_text(encoding="utf-8")


# Version of the uploaded mcp_client.py + generated wrapper modules. The
# manifest hashes generation *inputs* (MCP server files, tool schemas, user
# config) — not this package's source — so a pure client/codegen change is
# otherwise invisible to sync_sandbox_assets and never reaches a reused
# sandbox. Folding this value into the tool_modules version forces the
# regenerated client onto every workspace on its next sync (see
# sandbox/assets.py:_compute_sandbox_manifest).
#
# The hash suffix tracks mcp_client_runtime.py AND a deterministic sample of
# this module's wrapper/doc emission (see MCP_CLIENT_CODEGEN_VERSION at the
# bottom of this file), so neither a runtime edit nor an emission change needs
# a manual bump. The major marks deliberate architecture shifts only.
# "4": MCP 2026-07-28 client. "5": client extracted to the static runtime
# module; per-workspace config moved to a JSON epilogue.
_WRAPPER_CODEGEN_MAJOR = "5"

# Aggregate per-execution ceiling on result_body bytes emitted BY THE SANDBOX
# CLIENT, shipped to it via the config epilogue. This keeps a cooperative run's
# trace small (per call still capped at RESULT_BODY_MAX_BYTES; this bounds
# their sum to ~4 MiB). It is NOT a host-memory security bound: MCP_TRACE_FILE
# is visible to agent code, which can append to the JSONL directly and bypass
# this counter. The hard host-side bound on what a job's trace read takes
# lives in sandbox/jobs/protocol.py (``_TRACE_READ_MAX``: the read sizes the
# file and skips one far past any legit trace).
RESULT_BODY_TRACE_BUDGET_BYTES = 4 * 1024 * 1024


@dataclass(frozen=True)
class _ParamBinding:
    """One parameter's two names plus its resolved schema facts.

    ``wire`` is the schema key — the only name the server accepts. ``py`` is
    the wrapper-signature identifier the agent types. They differ exactly when
    sanitization renamed a keyword/illegal name (``type`` -> ``type_``); the
    arg dict must always emit ``wire``, everything agent-facing shows ``py``.
    """

    wire: str
    py: str
    info: dict[str, Any]


_MAX_DOC_ENUM_VALUES = 12


# Only shipped schemas can opt into keyword migration. Keep the actual
# signature explicit so Python still checks positional and required arguments.
_ALIAS_HELPER = """from functools import wraps as _wraps


def _aliases(names):
    def decorate(fn):
        @_wraps(fn)
        def call(*args, **kwargs):
            for old, new in names.items():
                if old in kwargs:
                    if new in kwargs:
                        raise TypeError(f"Pass only {new}, not both {old} and {new}.")
                    kwargs[new] = kwargs.pop(old)
            return fn(*args, **kwargs)
        return call
    return decorate


"""


class ToolFunctionGenerator:
    """Generates Python function code from MCP tool schemas."""

    def generate_tool_module(
        self,
        server_name: str,
        tools: list[MCPToolInfo],
        *,
        untrusted: bool = False,
    ) -> str:
        """Generate a complete Python module for a server's tools.

        Args:
            server_name: Name of the MCP server
            tools: List of tools from this server
            untrusted: True for user-configured servers (any non-builtin
                source): tool names are validated/de-collided and descriptions
                sanitized. Trusted builtins keep their text verbatim.

        Returns:
            Complete Python module code as string
        """
        logger.debug(
            "Generating tool module",
            server=server_name,
            tool_count=len(tools),
        )

        code = f'''"""
Auto-generated tool functions for MCP server: {server_name}

This module provides Python functions that call tools on the {server_name} MCP server.
Functions are automatically generated from the MCP tool schemas.
"""

from typing import Any, Literal  # noqa: F401 - Literal used only by enum params
import json

# Import MCP client
try:
    from mcp_client import _call_mcp_tool
except ImportError:
    # Fallback for when mcp_client is not available
    def _call_mcp_tool(server_name: str, tool_name: str, arguments: dict[str, Any]) -> Any:
        raise NotImplementedError(
            "MCP client not initialized. "
            "This module must be used within the sandbox with mcp_client.py installed."
        )


'''
        # For untrusted servers, validate + de-collide tool names so one
        # hostile/duplicate name can't break the module. The overlay already
        # selected the last callable descriptor for each built-in wrapper.
        if untrusted:
            sanitized = sanitize_tool_set(tools)
            if sanitized.skipped:
                logger.warning(
                    "Skipped invalid tools for untrusted MCP server",
                    server=server_name,
                    skipped=sanitized.skipped,
                )
            tools = sanitized.kept

        if not untrusted and any(
            isinstance(t.input_schema, dict) and t.input_schema.get("x-argument-aliases")
            for t in tools
        ):
            code += _ALIAS_HELPER

        # Generate functions for each tool
        functions: list[str] = []
        wrappers: dict[str, None] = {}
        for tool in tools:
            function_code = self._generate_function(tool, server_name, untrusted)
            if not function_code:
                continue  # unshippable schema — see _bind_params
            functions.append(function_code + "\n\n")
            wrappers[wrapper_name(tool.name)] = None

        return code + self._missing_name_hook(server_name, tuple(wrappers)) + "".join(functions)

    @staticmethod
    def _missing_name_hook(server_name: str, wrappers: tuple[str, ...]) -> str:
        """The module ``__getattr__`` that answers an import of a name it lacks.

        The model imports a tool it was given directly as if it were a function
        here, and Python's ``cannot import name`` says nothing of the fix.
        Python 3.7+ sends ``from m import y`` and ``m.y`` through this hook.
        The docs path is read from the module's own location, which is the
        workspace's tools folder the agent imported from.

        A wrapper is a module global named by a vendor, so the hook reads no
        global a wrapper could replace: the wrapper names are a literal, the
        exceptions come from ``builtins``, and dunders (``__name__``,
        ``__file__``) are reserved by ``sanitize_tool_name``.

        ``ImportError``, because ``from m import y`` reports only that with its
        own text, and never ``ModuleNotFoundError``, which the auto-install
        reads as a package. So ``hasattr`` and ``getattr(m, name, default)``
        raise on a missing public name instead of answering, since they catch
        only ``AttributeError``: accepted, as agent code imports wrappers and
        does not probe them. Private and dunder names keep ``AttributeError``.
        """
        server = repr(server_name)
        docs_subdir = repr(
            posixpath.relpath(SandboxLayout.TOOLS_DOCS_DIR, WorkspaceLayout.TOOLS_DIR)
        )
        return f'''def __getattr__(name: str) -> Any:
    import builtins

    if name.startswith("_"):
        raise builtins.AttributeError(f"module {{__name__!r}} has no attribute {{name!r}}")
    import difflib
    import os

    server = {server}
    docs = os.path.join(os.path.dirname(os.path.abspath(__file__)), {docs_subdir}, server, "")
    wrappers = {wrappers!r}
    match = difflib.get_close_matches(name, wrappers, n=1)
    hint = f" Did you mean '{{match[0]}}'?" if match else ""
    raise builtins.ImportError(
        f"tools.{{server}} has no {{name}}. If it is one of your tools, call it as "
        f"a tool; this server's functions are documented in {{docs}}.{{hint}}"
    )


'''

    def _generate_function(
        self,
        tool: MCPToolInfo,
        server_name: str,
        untrusted: bool = False,
    ) -> str:
        """Generate Python function for a single tool.

        Args:
            tool: Tool information from MCP server
            server_name: Name of the MCP server this tool belongs to
            untrusted: sanitize names/text for user-configured servers;
                trusted builtin output is unchanged

        Returns:
            Python function code, or "" when the tool cannot ship at all
        """
        # Generate function signature
        func_name = wrapper_name(tool.name)
        bindings = self._bind_params(tool, server_name)
        if bindings is None:
            return ""
        param_str = self._render_signature_params(bindings)

        # Generate docstring
        docs = self._doc_sections(tool, bindings, untrusted)
        docstring = self._generate_docstring(tool, bindings, docs, untrusted)

        # Generate function body: the arg-dict KEY is always the WIRE name —
        # the server rejects a sanitized rename like ``type_``. For untrusted
        # servers the key is emitted via repr (the name is untrusted text);
        # builtins keep the historical double-quoted literal. Required and
        # optional params part ways on None: an optional param's None means
        # "not provided" and its key is dropped, while a required param is
        # sent unconditionally — its None is an explicit JSON null, and
        # omitting the key would fail the server's required-field check.
        def _entries(bs: list[_ParamBinding]) -> str:
            if untrusted:
                return "\n".join(f"        {b.wire!r}: {b.py}," for b in bs)
            return "\n".join(f'        "{b.wire}": {b.py},' for b in bs)

        required = [b for b in bindings if b.info["required"]]
        optional = [b for b in bindings if not b.info["required"]]

        # Never overwrite an optional input named "arguments" before
        # reading it. Leave the public signature intact.
        local = "arguments"
        names = {b.py for b in bindings}
        while local in names:
            local += "_"

        # Untrusted tool names are hostile-capable text — emit server/tool via
        # repr so a hostile name can't escape the string literal and inject
        # code. Builtins keep the historical double-quoted literal.
        if untrusted:
            call_line = (
                f"    return _call_mcp_tool({server_name!r}, {tool.name!r}, {local})"
            )
        else:
            call_line = (
                f'    return _call_mcp_tool("{server_name}", "{tool.name}", {local})'
            )

        if required:
            body = f"    {local} = {{\n" + _entries(required) + "\n    }\n"
        else:
            body = f"    {local} = {{}}\n"
        if optional:
            body += (
                "\n"
                "    # Optional params: None means \"not provided\" — drop the key.\n"
                "    # (Required params above are always sent; their None is a JSON null.)\n"
                "    optional = {\n" + _entries(optional) + "\n    }\n"
                f"    {local}.update({{k: v for k, v in optional.items() if v is not None}})\n"
            )

        decorator = ""
        if not untrusted and isinstance(tool.input_schema, dict):
            aliases = tool.input_schema.get("x-argument-aliases")
            if isinstance(aliases, dict) and aliases:
                names = {b.wire: b.py for b in bindings}
                mapping = {old: names[new] for old, new in aliases.items() if isinstance(new, str) and new in names}
                if mapping:
                    decorator = f"@_aliases({mapping!r})\n"
            for b in bindings:
                if b.wire == tool.input_schema.get("x-legacy-csv"):
                    body += (
                        f"    if isinstance({b.py}, str):\n"
                        f"        {local}[{b.wire!r}] = [v.strip() for v in {b.py}.split(',') if v.strip()]\n"
                    )

        return f'''{decorator}def {func_name}({param_str}) -> {docs.return_type}:
    """{docstring}
    """
{body}
{call_line}'''

    def _bind_params(
        self, tool: MCPToolInfo, server_name: str
    ) -> list[_ParamBinding] | None:
        """Resolve each schema param to a (wire, py) name pair, schema order.

        Names are sanitized for EVERY server: a Python name must be a legal
        non-keyword identifier or the module is a SyntaxError, and the
        sanitizer is the identity on names that already are. Trust gates
        untrusted *text* (descriptions, enum values), never identifiers.

        Two params can sanitize to one identifier (``type`` and ``type_`` both
        -> ``type_``); the loser is renamed, not dropped, because the wire key
        it sends is unaffected and dropping a REQUIRED param ships a wrapper
        that can never satisfy the server. Returns ``None`` when a required
        param has no salvageable identifier at all — then the tool itself must
        not ship.
        """
        bindings: list[_ParamBinding] = []
        for wire, py, info in tool.wrapper_parameters():
            if py is None:
                if info["required"]:
                    logger.warning(
                        "Dropped MCP tool: required param has no valid Python name",
                        server=server_name,
                        tool=tool.name,
                        param=wire,
                    )
                    return None
                logger.warning(
                    "Skipped invalid MCP tool param",
                    server=server_name,
                    tool=tool.name,
                    param=wire,
                )
                continue
            if not isinstance(info.get("description"), str):
                info["description"] = ""
            bindings.append(_ParamBinding(wire, py, info))
        return bindings

    def _render_signature_params(self, bindings: list[_ParamBinding]) -> str:
        """Render the wrapper parameter list, required params first."""
        rendered = []
        for b in bindings:
            annotation = self._annotation(b.info)
            if b.info["required"]:
                rendered.append(f"{b.py}: {annotation}")
            elif b.info.get("has_default") and b.info.get("default") is not None:
                rendered.append(f"{b.py}: {annotation} = {b.info['default']!r}")
            else:
                if not annotation.endswith("| None"):
                    annotation = f"{annotation} | None"
                rendered.append(f"{b.py}: {annotation} = None")
        return ", ".join(rendered)

    def _annotation(self, info: dict[str, Any]) -> str:
        """Python type annotation for a resolved param schema.

        Enums become ``Literal[...]`` (repr'd values — safe literals by
        construction) while they stay small enough to read as a signature;
        arrays pick up their item type; ``nullable`` appends ``| None``.
        """
        annotation = self._base_annotation(info)
        if info.get("nullable") and annotation != "Any" and not annotation.endswith("| None"):
            annotation = f"{annotation} | None"
        return annotation

    def _base_annotation(self, info: dict[str, Any]) -> str:
        return base_annotation(info)

    @staticmethod
    def _doc_sections(
        tool: MCPToolInfo, bindings: list[_ParamBinding], untrusted: bool
    ) -> ToolDescription:
        return parse_tool_description(
            tool.description,
            parameters={b.wire: b.info["description"] for b in bindings},
            filled_params=tool.filled_params,
            max_intro=DEFAULT_TOOL_TEXT_MAX_LEN if untrusted else None,
        )

    def _generate_docstring(
        self,
        tool: MCPToolInfo,
        bindings: list[_ParamBinding],
        docs: ToolDescription,
        untrusted: bool,
    ) -> str:
        def _escape(text: str) -> str:
            # Untrusted text is fully sanitized — triple-quote breakouts,
            # control chars, length cap. Builtins keep a lighter escape
            # (sanitization could truncate legitimate long builtin docstrings)
            # but still neutralize the ``\"\"\"`` delimiter: trust labels
            # servers, not strings, and a mislabeled server must not get a
            # docstring breakout for free.
            if untrusted:
                return sanitize_tool_text(text)
            return text.replace("\\", "\\\\").replace('"""', '\\"\\"\\"')

        lines = []

        # Add description
        if docs.summary:
            lines.append(_escape(docs.summary))
            lines.append("")

        # Add parameters
        if bindings:
            lines.append("Args:")
            shapes = parameter_shapes(
                tool.input_schema, ((b.wire, b.info["required"]) for b in bindings)
            )
            for b in bindings:
                escaped_desc = _escape(docs.args[b.wire])
                # The schema `type` field is untrusted text like the
                # description — escape it (and coerce non-str values) so it
                # can't terminate the docstring.
                param_type = _escape(str(b.info["type"]))
                required = " (required)" if b.info["required"] else ""
                suffix = _escape(self._facts_suffix(b.info))
                detail = (escaped_desc + suffix).strip()
                label = f"    {b.py} ({param_type}){required}"
                lines.append(label + (f": {detail}" if detail else ""))
                if shape := shapes.get(b.wire):
                    lines.append(f"        {SHAPE_LABEL}{_escape(shape)}")
            lines.append("")

        lines.append("Returns:")
        lines.append(indent(_escape(docs.returns or "Tool execution result"), "    "))

        example_call = self._render_example_call(tool, bindings)
        if example_call:
            lines.extend(["", "Example:", f"    result = {_escape(example_call)}"])

        return indent("\n".join(lines), "    ").lstrip()

    def _facts_suffix(self, info: dict[str, Any]) -> str:
        """Schema facts worth surfacing beside a param description.

        Allowed values and real defaults are what agents otherwise guess at
        (and guess wrong — enum-typed params fail with opaque server errors).
        """
        parts = []
        enum = info.get("enum")
        if enum:
            shown = ", ".join(repr(v) for v in enum[:_MAX_DOC_ENUM_VALUES])
            if len(enum) > _MAX_DOC_ENUM_VALUES:
                shown += ", ..."
            parts.append(f"[allowed: {shown}]")
        default = info.get("default")
        if info.get("has_default") and default is not None:
            if not enum or default in enum:
                parts.append(f"[default: {default!r}]")
            elif not info["required"]:
                parts.append("[default outside allowed values, pass an explicit value]")
        return (" " + " ".join(parts)) if parts else ""

    def _render_example_call(
        self, tool: MCPToolInfo, bindings: list[_ParamBinding]
    ) -> str | None:
        """Only show an executable example for an explicitly read-only tool."""
        if getattr(tool, "read_only_hint", False) is not True:
            return None
        params = {b.wire: b.info for b in bindings if b.wire not in tool.filled_params}
        for args in example_inputs(tool.input_schema, params):
            values = [f"{b.py}={args[b.wire]!r}" for b in bindings if b.wire in args]
            call = f"{wrapper_name(tool.name)}({', '.join(values)})"
            # The example must fit both renderers without truncation or a fence breakout.
            if len(call) + call.count("\\") > DEFAULT_TOOL_TEXT_MAX_LEN:
                continue
            if not any(fence in call for fence in ('"""', "'''", "```")):
                return call
        return None

    def generate_tool_documentation(
        self, tool: MCPToolInfo, *, untrusted: bool = False
    ) -> str:
        """Generate markdown documentation for a tool.

        Args:
            tool: Tool information
            untrusted: sanitize description text for user-configured servers;
                trusted builtin output is unchanged

        Returns:
            Markdown documentation string
        """
        func_name = wrapper_name(tool.name)
        # Same bindings as the generated wrapper: the documented signature is
        # the exact callable — sanitized names included. Docs that show the
        # wire name (`type`) for a wrapper whose param is `type_` send the
        # agent straight into a TypeError.
        bindings = self._bind_params(tool, tool.server_name)
        if bindings is None:
            # The wrapper module drops this tool, so the docs must not advertise
            # it as callable. No schema text is echoed — the reason is structural.
            return (
                f"# {func_name} (unavailable)\n\n"
                "This tool is not callable from the sandbox: a required "
                "parameter of its schema has no valid Python name.\n"
            )
        docs = self._doc_sections(tool, bindings, untrusted)
        description = docs.summary
        returns = docs.returns or "Tool execution result"
        if untrusted:
            description = sanitize_tool_markdown(description)
            returns = sanitize_tool_markdown(returns)

        signature = f"{func_name}({self._render_signature_params(bindings)})"
        if untrusted:
            # The rendered signature embeds repr'd schema values (enum
            # literals, defaults) — untrusted text like every other field on
            # this page. Identity for honest schemas, so parity with the
            # wrapper signature holds except under active hostility.
            signature = sanitize_tool_markdown(signature)

        # Build documentation
        doc = f"# {signature}\n\n"

        if description:
            doc += f"{description}\n\n"

        doc += "## Parameters\n\n"
        if bindings:
            shapes = parameter_shapes(
                tool.input_schema, ((b.wire, b.info["required"]) for b in bindings)
            )
            for b in bindings:
                required_marker = (
                    "**Required**" if b.info["required"] else "Optional"
                )
                param_type = str(b.info["type"])
                param_desc = docs.args[b.wire]
                facts = self._facts_suffix(b.info)
                if untrusted:
                    param_type = sanitize_tool_markdown(param_type)
                    param_desc = sanitize_tool_markdown(param_desc)
                    facts = sanitize_tool_markdown(facts)
                doc += f"- `{b.py}` ({param_type}) - {required_marker}{facts}\n"
                if param_desc:
                    doc += f"  {param_desc}\n"
                if shape := shapes.get(b.wire):
                    if untrusted:
                        shape = sanitize_tool_markdown(shape)
                    doc += f"  {SHAPE_LABEL}`{shape}`\n"
                doc += "\n"
        else:
            doc += "No parameters\n\n"

        doc += f"## Returns\n\n{returns}\n\n"

        example_call = self._render_example_call(tool, bindings)
        doc += "## Example\n\n" if example_call else "## Import\n\n"
        doc += "```python\n"
        doc += f"from tools.{tool.server_name} import {func_name}\n"
        if example_call:
            # The values are already Python literals. Docstring escaping
            # would change their values when copied from Markdown.
            doc += f"\nresult = {example_call}\n"
            doc += "print(result)  # noqa: T201\n"
        doc += "```\n"

        return doc

    def generate_client_config(
        self,
        server_configs: list[MCPServerConfig],
        working_dir: str = DEFAULT_SANDBOX_ROOT,
        *,
        fold_union: bool = True,
    ) -> dict[str, Any]:
        """Build the per-workspace config dict the client runtime consumes.

        Builtin servers embed only env key NAMES — never values (the sandbox
        already has the resolved values in os.environ, injected at creation
        time). Untrusted servers embed their full env/header mappings, whose
        values are either non-secret literals or ``${vault:NAME}`` placeholders
        resolved in-sandbox against the vault file only. Relay-bound servers
        (an OAuth connection, an organization connector, or a built-in whose
        key the host holds per user) are only marked so: the runtime dials the egress relay and reads the
        grant id from the sandbox's credential file, so the vendor URL, the
        grant and every token stay host-side.

        Trust ships as the ``untrusted`` bool computed here — never as a raw
        ``source`` tag the runtime would have to re-interpret.

        ``fold_union`` off composes a client that sees exactly these entries,
        which is what a discovery probe of an edited server needs.
        """
        layout = SandboxLayout(working_dir)
        servers: dict[str, dict[str, Any]] = {}
        for server in server_configs:
            untrusted = is_untrusted_server(server)
            entry: dict[str, Any]
            if server.relay_bound:
                entry = {
                    "transport": "http",
                    "untrusted": untrusted,
                    "relay_bound": True,
                }
                # The client waits on the relay's limit for this server, not
                # the fixed one, so a long call is not cut at the computer.
                if server.timeout_seconds is not None:
                    entry["relay_timeout"] = server.timeout_seconds
            else:
                entry = self._client_entry(server, untrusted, layout)
            # Only trusted config may make the client keep replies on disk.
            if server.save_results and not untrusted:
                entry["save_results"] = True
            servers[server.name] = entry

        return {
            "working_dir": working_dir,
            # The runtime runs inside the sandbox and cannot import the host's
            # SandboxLayout, so it travels here as data instead of being
            # transcribed by hand on the far side.
            "layout": layout.as_constants(),
            # This workspace's own servers. The client folds in the rest of
            # the computer's union from the ledger at import, because that
            # merge runs under a lock in the sandbox, after this is composed.
            "servers": servers,
            "fold_union": bool(fold_union),
            "result_body_max_bytes": RESULT_BODY_MAX_BYTES,
            "result_body_trace_budget_bytes": RESULT_BODY_TRACE_BUDGET_BYTES,
        }

    def _client_entry(
        self, server: MCPServerConfig, untrusted: bool, layout: SandboxLayout
    ) -> dict[str, Any]:
        """One non-relay server's entry, by transport."""
        if server.transport in ("sse", "http"):
            entry: dict[str, Any] = {
                "transport": server.transport,
                "untrusted": untrusted,
                "url": server.url or "",
            }
            if untrusted:
                entry["headers"] = dict(server.headers or {})
                entry["discovery_uses_secrets"] = discovery_should_use_secrets(server)
            elif server.auth == DATA_TOKEN_AUTH:
                # A built-in's headers are host credentials for discovery and
                # never ship; the client brings the sandbox's own token instead.
                entry["auth"] = server.auth
            return entry

        # Stdio transport. `uv run python mcp_servers/<file>.py` paths are
        # rewritten to the sandbox's copy of the server file.
        command = server.command
        args = [str(a) for a in server.args]
        if (
            command == "uv"
            and len(args) >= 3
            and args[0] == "run"
            and args[1] == "python"
        ):
            filename = Path(args[2]).name
            args = ["run", "python", f"{layout.mcp_servers}/{filename}"]
            logger.debug(
                "Transformed MCP server command for sandbox",
                server=server.name,
                original_args=server.args,
                sandbox_args=args,
            )
        entry = {
            "transport": "stdio",
            "untrusted": untrusted,
            "command": command,
            "args": args,
        }
        if untrusted:
            entry["env"] = dict(server.env or {})
            entry["discovery_uses_secrets"] = discovery_should_use_secrets(server)
        else:
            entry["env_keys"] = list(server.env.keys()) if server.env else []
        return entry

    def generate_workspace_tool_config(
        self,
        workspace_id: str,
        dir_name: str,
        server_names: list[str],
    ) -> dict[str, Any]:
        """The ``mcp_client_config.json`` for one workspace's tool overlay.

        The workspace's *selection*, not its credentials: the union client
        already carries every server's config, and this says which of them this
        folder's wrappers were built for. A server absent here has no symlink
        and no docs either, so the three views never disagree.

        ``computer_config_version`` is added by the in-sandbox reconcile, which
        is where the union's version is decided; it is the value a caller
        carries to tell a superseded supervisor to stand down.
        """
        return {
            "schema_version": 1,
            "workspace_id": workspace_id,
            "dir_name": dir_name,
            "servers": {name: {"enabled": True} for name in sorted(server_names)},
        }

    def generate_mcp_client_code(
        self,
        server_configs: list[MCPServerConfig],
        working_dir: str = DEFAULT_SANDBOX_ROOT,
        **config_options: Any,
    ) -> str:
        """Compose the uploadable mcp_client.py: static runtime + config epilogue.

        The double json.dumps makes the embedded config injection-safe by
        construction: the inner call serializes the config, the outer one turns
        that JSON text into a valid Python string literal with all quoting and
        control characters escaped — hostile server names can never terminate
        the literal. The CLI dispatch lives in the epilogue too, after the
        config apply — the runtime source must never self-dispatch, or CLI-mode
        discovery would run against the placeholder config.
        """
        return self.compose_mcp_client_code(
            self.generate_client_config(
                server_configs, working_dir=working_dir, **config_options
            )
        )

    def compose_mcp_client_code(self, config: dict[str, Any]) -> str:
        """Compose the uploadable client from an already-built config dict.

        The computer's union is assembled from several workspaces' configs, so
        the merge happens before this point and the composer takes the result
        rather than a server list.
        """
        config_json = json.dumps(config, sort_keys=True)
        return (
            client_runtime_source()
            + "\n\n# --- Per-workspace configuration (generated epilogue). ---\n"
            + f"_apply_config_dict(json.loads({json.dumps(config_json)}))\n"
            + '\nif __name__ == "__main__":\n    _cli_main()\n'
        )


# Covers every emission shape that matters to deployed sandboxes: a renamed
# soft-keyword param (wire-key mapping), a hard-keyword param, an enum, a
# typed array, a nullable anyOf, and a default.
_EMISSION_PROBE_TOOL = MCPToolInfo(
    name="probe_tool",
    read_only_hint=True,
    description=(
        "Emission probe.\n\nArgs:\n    type: Choose a mode.\n"
        "    class: Category.\n\nReturns:\n    dict: probe result"
    ),
    input_schema={
        "type": "object",
        "properties": {
            "type": {"type": "string", "enum": ["market", "limit"], "examples": ["limit"]},
            "class": {"type": "string", "default": "basic"},
            "tags": {"type": "array", "items": {"type": "string"}},
            "note": {
                "anyOf": [{"type": "string"}, {"type": "null"}],
                "default": "hi",
            },
        },
        "required": ["type", "class"],
        "x-argument-aliases": {"categories": "tags"},
        "x-legacy-csv": "tags",
    },
    server_name="probe",
)

# Second probe: the knobs the first can't reach — numeric/boolean/object
# arguments without examples, an enum past the doc cap, a boolean default, a
# multiline Returns section, and hostile quoting/control chars that must be
# neutralized on BOTH trust branches. Hash-relevant only; never uploaded.
_EMISSION_PROBE_TOOL_2 = MCPToolInfo(
    name="probe_tool_2",
    description=(
        'Second probe with a breakout attempt: """ and a backslash \\.\n'
        "\n"
        "Returns:\n"
        "    list[dict]: first line of a multiline return\n"
        '    second line with \\ and """ and \'\'\' inside'
    ),
    input_schema={
        "type": "object",
        "properties": {
            "count": {
                "type": "integer",
                "description": "Count.\x07 Ends with \\ and ''' fence",
            },
            "ratio": {"type": "number"},
            "flag": {"type": "boolean", "default": False},
            "payload": {"type": "object"},
            "mode": {
                "type": "string",
                "enum": [f"m{i}" for i in range(_MAX_DOC_ENUM_VALUES + 2)],
            },
        },
        "required": ["count", "ratio", "payload"],
    },
    server_name="probe",
)

# Third probe axis: the config/epilogue emission. One server per config
# branch: builtin uv-stdio (path rewrite + env_keys), builtin http on the
# sandbox's data token (auth kept, headers dropped), untrusted user http
# (headers + secret-mode hint), OAuth and organization relay-bound, and an
# operator's relayed built-in with its own time limit that keeps its replies.
# Hash-relevant only; never uploaded.
_EMISSION_PROBE_SERVERS = [
    MCPServerConfig(
        name="probe_builtin",
        transport="stdio",
        command="uv",
        args=["run", "python", "mcp_servers/probe_server.py"],
        env={"PROBE_API_KEY": "${PROBE_API_KEY}"},
    ),
    MCPServerConfig(
        name="probe_data",
        transport="http",
        url="https://probe.example/data",
        auth="data_token",
        headers={"X-Probe-Discovery": "host-only"},
    ),
    MCPServerConfig(
        name="probe_user",
        transport="http",
        url="https://probe.example/mcp",
        headers={"Authorization": "${vault:PROBE_TOKEN}"},
        source="user",
    ),
    MCPServerConfig(
        name="probe_oauth",
        transport="http",
        url="https://probe.example/oauth",
        source="user",
        oauth_connection_id="probe-conn",
    ),
    MCPServerConfig(
        name="probe_org",
        transport="http",
        url="https://probe.example/org",
        source="org",
        org_connector_id="probe-org",
        org_revision="1",
    ),
    MCPServerConfig(
        name="probe_relayed",
        transport="http",
        url="https://probe.example/relayed",
        relay=True,
        headers={"Authorization": "Bearer ${PROBE_RELAYED_TOKEN}"},
        timeout_seconds=180,
        save_results=True,
    ),
]


def _emission_probe_text() -> str:
    """Deterministic sample of this module's wrapper/doc/config emission.

    Folded into ``MCP_CLIENT_CODEGEN_VERSION`` so an emission change reaches
    warm sandboxes automatically — without this, only runtime-file edits would
    invalidate their cached wrapper modules. The epilogue slice covers
    ``generate_client_config`` and the epilogue template: trust flags, path
    rewrites and relay binding are computed at generation time, so a
    logic-only change there would otherwise never move the hash. Pinned by the
    committed golden in ``tests/unit/core/emission_probe_golden.txt`` so
    emission drift is a visible diff, never a silent hash move.
    """
    gen = ToolFunctionGenerator()
    probes = [_EMISSION_PROBE_TOOL, _EMISSION_PROBE_TOOL_2]
    return (
        gen.generate_tool_module("probe", probes)
        + gen.generate_tool_module("probe", probes, untrusted=True)
        + "".join(
            gen.generate_tool_documentation(tool, untrusted=untrusted)
            for tool in probes
            for untrusted in (False, True)
        )
        + gen.generate_mcp_client_code(
            _EMISSION_PROBE_SERVERS, working_dir="/probe"
        )[len(client_runtime_source()) :]
        + json.dumps(
            gen.generate_workspace_tool_config(
                "probe-workspace",
                "probe-dir",
                ["probe_builtin", "probe_oauth"],
            ),
            sort_keys=True,
        )
        + "\n"
    )


MCP_CLIENT_CODEGEN_VERSION = "{}.{}".format(
    _WRAPPER_CODEGEN_MAJOR,
    hashlib.sha256(
        (client_runtime_source() + _emission_probe_text()).encode("utf-8")
    ).hexdigest()[:12],
)
