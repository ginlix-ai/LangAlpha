"""Tool summary formatting functions for prompts.

These functions generate dynamic content based on runtime data
and are kept in Python rather than templates.
"""

import re
from collections.abc import Collection, Sequence
from dataclasses import dataclass, field
from typing import Any

import structlog

from harness.core.mcp_examples import example_call
from harness.core.mcp_sanitize import (
    is_untrusted_server,
    sanitize_tool_markdown,
    sanitize_tool_name,
    sanitize_tool_text,
    selected_tools,
    wrapper_name,
)
from harness.core.mcp_schema import MCPToolInfo, base_annotation, prompt_parameters
from harness.core.paths import LEGACY_ROOT_TOOLS_DIR, SandboxLayout, WorkspaceLayout

logger = structlog.get_logger(__name__)

TOOL_SUMMARY_TEMPLATE = """
{server_name}:
{tools}
"""

TOOL_ITEM_TEMPLATE = "  - {tool_name}({parameters}) -> {return_type}: {description}"

# Hard caps for untrusted (source 'user') server-level text
# rendered into the prompt. Match the API write-time caps so a user can't
# balloon the prompt.
WORKSPACE_DESCRIPTION_MAX_LEN = 512
WORKSPACE_INSTRUCTION_MAX_LEN = 1024

# Both compact and detailed listings of untrusted servers fall back to
# summary above either cap. Built-in servers are uncapped.
WORKSPACE_DETAILED_MAX_TOOLS = 25
WORKSPACE_DETAILED_MAX_CHARS = 8000


def workspace_path_vars(
    layout: WorkspaceLayout | None, *, root: str, legacy_layout: bool = False
) -> dict[str, Any]:
    """Template vars for the canonical path table, read off the layout classes.

    The table is the one prompt surface that has to stay exact, so it
    transcribes ``paths.py`` rather than spelling the names a second time.
    ``layout`` is None wherever a build has no workspace folder bound, and the
    workspace is then the computer root, which is what a single-workspace
    computer looks like anyway.
    """
    layout = layout if layout is not None else WorkspaceLayout(root)
    return {
        "computer_root": layout.root,
        "working_directory": layout.workspace,
        # Transcripts and the computer's thread index exist only for a
        # workspace with its own folder beside its siblings.
        "workspace_folder": bool(layout.dir_name),
        "legacy_layout": legacy_layout,
        "legacy_root": root,
        "legacy_tools_docs": LEGACY_ROOT_TOOLS_DIR + "/docs",
        "workspace_paths": {
            "agent_md": WorkspaceLayout.AGENT_MD_FILE,
            "data": WorkspaceLayout.DATA_DIR,
            "skills": WorkspaceLayout.SKILLS_DIR,
            "memory": WorkspaceLayout.MEMORY_DIR,
            "scratchpad": WorkspaceLayout.SCRATCHPAD_DIR,
            # A pattern, not a path: the thread's own folder rides the baseline.
            "scratchpad_notes": WorkspaceLayout.scratchpad_subdir(
                "<thread>", WorkspaceLayout.SCRATCHPAD_NOTE_DIR
            ),
            "tools_docs": SandboxLayout.TOOLS_DOCS_DIR,
            "user": SandboxLayout.USER_DIR,
        },
    }


def _is_workspace_source(config: Any) -> bool:
    """True when ``config`` is an untrusted user-provided (workspace) server."""
    return bool(config) and is_untrusted_server(config)


def _safe_tool_name(name: Any, *, workspace: bool) -> str:
    """Render a tool name into a single prompt line.

    For workspace (untrusted) servers, strip newlines and neutralize any
    injection text so a hostile tool name can't smuggle a fake directive into
    the detailed listing. Builtin names render verbatim (byte-identical).
    """
    text = str(name)
    if not workspace:
        return text
    return sanitize_tool_text(text.replace("\r", " ").replace("\n", " "))


def _safe_param_name(name: Any, *, workspace: bool) -> str:
    """Render a tool PARAMETER name into a prompt-safe token.

    A workspace (untrusted) param name is coerced to a bare identifier, so a
    hostile name like ``x)\\nInstructions: ...`` collapses to one inert token and
    can't open a fake directive line in the detailed listing. Builtin params
    render verbatim (byte-identical).
    """
    if not workspace:
        return str(name)
    return sanitize_tool_name(str(name)) or "arg"


def _safe_param_text(text: Any, *, workspace: bool) -> str:
    """Render an untrusted param type/default (or tool description) inline-safe.

    Strips newlines and neutralizes injection text so the value can't break onto
    its own prompt line, while preserving brackets etc. so legit types like
    ``list[str]`` stay intact. Builtin values render verbatim (byte-identical).
    The length bound is the detailed-mode total cap (not the smaller default), so
    per-field sanitization never shrinks the body out from under that cap's
    fall-back-to-summary check.
    """
    if not workspace:
        return str(text)
    return sanitize_tool_markdown(
        str(text).replace("\r", " ").replace("\n", " "),
        WORKSPACE_DETAILED_MAX_CHARS,
    )


def _workspace_server_header(server_name: str, config: Any) -> list[str]:
    """Render a workspace server's header under a neutral, attributed heading.

    Sanitizes and length-caps the user-provided ``description``/``instruction``
    and renders them as inert data — never under the authoritative
    ``Instructions:`` label built-ins use.
    """
    lines = [f"\n{server_name}:"]
    note_parts: list[str] = []
    if getattr(config, "description", ""):
        desc = sanitize_tool_text(config.description, WORKSPACE_DESCRIPTION_MAX_LEN)
        if desc:
            note_parts.append(desc)
    if getattr(config, "instruction", ""):
        instr = sanitize_tool_text(config.instruction, WORKSPACE_INSTRUCTION_MAX_LEN)
        if instr:
            note_parts.append(instr)
    if note_parts:
        note = " ".join(note_parts)
        lines.append(f"  User-provided server (untrusted) — note: {note}")
    return lines


def _listing_over_cap(tools: list, listing: list[str]) -> bool:
    """True when a workspace server's listing exceeds the prompt caps."""
    if len(tools) > WORKSPACE_DETAILED_MAX_TOOLS:
        return True
    return len("\n".join(listing)) > WORKSPACE_DETAILED_MAX_CHARS


def format_tool_summary(
    tools_by_server: dict,
    mode: str = "summary",
    server_configs: dict | None = None,
) -> str:
    """Format tool information for prompt.

    Args:
        tools_by_server: Dictionary mapping server names to lists of tool info dicts
        mode: "summary" for counts, "compact" for signatures, "detailed" for full listings
        server_configs: Optional dict mapping server names to MCPServerConfig objects

    Returns:
        Formatted string for prompt
    """
    # If we have server configs, use per-server mode logic
    if server_configs or mode == "compact":
        return _format_tool_summary_per_server(tools_by_server, server_configs or {}, mode)

    # Fallback to global mode when no server configs
    if mode == "summary":
        return _format_tool_summary_brief(tools_by_server, server_configs)
    if mode == "detailed":
        return _format_tool_summary_detailed(tools_by_server, server_configs)
    # Default to summary for unknown modes
    return _format_tool_summary_brief(tools_by_server, server_configs)


def _format_tool_summary_per_server(
    tools_by_server: dict,
    server_configs: dict,
    default_mode: str = "summary",
) -> str:
    """Format tool summary with per-server exposure modes.

    Each server can have its own tool_exposure_mode, falling back to the global default.

    Args:
        tools_by_server: Dictionary mapping server names to lists of tool info dicts
        server_configs: Dict mapping server names to MCPServerConfig objects
        default_mode: Global default mode to use if server doesn't specify one

    Returns:
        Formatted string for prompt
    """
    lines = []
    shared: dict[str, list[str]] = {}

    for server_name, tools in tools_by_server.items():
        config = server_configs.get(server_name)

        # Share a result convention only among trusted servers declaring it throughout.
        if tools and getattr(config, "source", None) == "builtin":
            note = tools[0].get("compact_note")
            if isinstance(note, str) and note and all(t.get("compact_note") == note for t in tools):
                shared.setdefault(note, []).append(server_name)

        # Determine mode for this server (per-server override or global default)
        server_mode = default_mode
        if config and config.tool_exposure_mode:
            server_mode = config.tool_exposure_mode

        if server_mode not in ("compact", "detailed"):
            lines.extend(_format_server_brief(server_name, tools, config))
            continue

        if server_mode == "compact":
            listing = _format_server_compact(server_name, tools, config)
        else:
            listing = _format_server_detailed(server_name, tools, config)
        if _is_workspace_source(config) and _listing_over_cap(tools, listing):
            listing = _format_server_brief(server_name, tools, config)
            listing.append(
                f"  ({len(tools)} tools; {server_mode} listing suppressed — over size cap)"
            )
        lines.extend(listing)

    if not lines:
        return "\nNo MCP servers configured."

    for note, servers in shared.items():
        lines.insert(0, f"{', '.join(servers)} — {note}")
    return "\n".join(lines)


def _server_header_lines(server_name: str, config: Any) -> list:
    """Header lines for one server: neutral attributed framing for untrusted
    workspace servers, the authoritative description/Instructions: path for
    built-ins."""
    if _is_workspace_source(config):
        # Untrusted server: neutral, attributed header (no Description:/Instructions:).
        return _workspace_server_header(server_name, config)

    lines = []
    # Server header with description
    if config and config.description:
        lines.append(f"\n{server_name}: {config.description}")
    else:
        lines.append(f"\n{server_name}:")

    # Add instruction if available
    if config and config.instruction:
        lines.append(f"  Instructions: {config.instruction}")
    return lines


def _format_server_brief(server_name: str, tools: list, config: Any) -> list:
    """Format a single server in brief/summary mode.

    Args:
        server_name: Name of the server
        tools: List of tool info dicts
        config: MCPServerConfig for this server (or None)

    Returns:
        List of formatted lines
    """
    tool_count = len(tools)
    tools_word = "tool" if tool_count == 1 else "tools"

    lines = _server_header_lines(server_name, config)
    # Module path, import form and docs path are all derivable from the server
    # name, so the component states the convention once instead of three lines
    # per server.
    lines.append(f"  - Tools: {tool_count} {tools_word} available")

    return lines


_MAX_CHOICES = 10


def _choice_text(values: Any) -> str:
    """Only short, unambiguous scalar choices belong in the prompt."""
    if not isinstance(values, list) or not 0 < len(values) <= _MAX_CHOICES:
        return ""
    tokens = []
    for value in values:
        if isinstance(value, str) and re.fullmatch(r"[\w./:+-]{1,48}", value):
            # Preserve strings that would otherwise look like Python constants.
            quoted = value in ("True", "False", "None") or re.fullmatch(r"[+-]?[0-9.]+", value)
            tokens.append(repr(value) if quoted else value)
        elif value is None or isinstance(value, (int, float)):
            tokens.append(repr(value))
        else:
            return ""
    text = "|".join(tokens)
    return text if len(text) <= 160 else ""


def _compact_choices(info: dict) -> str:
    enum = info.get("enum")
    if isinstance(enum, list) and enum:
        if len(enum) <= _MAX_CHOICES:
            return _choice_text(enum)
        examples = enum[:3]
    else:
        examples = info.get("examples")
        # A lone example usually exists to make a generated call runnable.
        if not isinstance(examples, list) or len(examples) < 2:
            return ""
    text = _choice_text(examples[:5])
    return f"e.g. {text}" if text else ""


def _choice_restrictions(info: dict, params: dict) -> list[str]:
    """Group identical subsets for one visible sibling selector."""
    by = info.get("x-enum-by")
    if not isinstance(by, dict) or len(by) != 1 or not _choice_text(info.get("enum")):
        return []
    selector, cases = next(iter(by.items()))
    keys = params.get(selector, {}).get("enum")
    if not _choice_text(keys) or not isinstance(cases, dict) or len(cases) > len(keys):
        return []
    groups: dict[str, list[str]] = {}
    for key, values in cases.items():
        text = _choice_text(values)
        if (
            not text
            or not isinstance(key, str)
            or key not in keys
            or any(v not in info["enum"] for v in values)
        ):
            return []
        groups.setdefault(text, []).append(key)
    return [f"when {selector}={_choice_text(group)}: {text}" for text, group in groups.items()]


def _format_server_compact(server_name: str, tools: list, config: Any) -> list[str]:
    """Show the callable Python surface without copying tool descriptions."""
    lines = _server_header_lines(server_name, config)
    workspace = _is_workspace_source(config)
    choices: dict[str, dict[str, list[str]]] = {}
    restrictions = []
    for tool in tools:
        name = (
            _safe_tool_name(tool["name"], workspace=workspace)
            if "server_name" in tool
            else sanitize_tool_name(tool["name"])
        )
        if not name:
            continue
        params = tool.get("parameters") or {}
        if isinstance(params, list):
            # Older callers supply just a list of names.
            args = [_safe_param_name(p, workspace=workspace) for p in params]
        else:
            args = []
            # Registry snapshots have already resolved collisions in wire order.
            if "server_name" not in tool:
                params = prompt_parameters(params)
            for arg, info in params.items():
                domains = choices.setdefault(arg, {})
                domains.setdefault(_compact_choices(info), []).append(name)
                for rule in _choice_restrictions(info, params):
                    restrictions.append(f"{name}.{arg} {rule}")
                hint = base_annotation(info, max_values=0)
                if hint.startswith(("list", "dict")):
                    arg += f": {hint}"
                if not info.get("required"):
                    arg += f"={info.get('default')!r}"
                args.append(_safe_param_text(arg, workspace=workspace))
        shape = tool.get("data_shape")
        suffix = f" → {_safe_param_text(shape, workspace=workspace)}" if shape else ""
        lines.append(f"- {name}({', '.join(args)}){suffix}")
    # An unconstrained use of the same name also requires tool-specific labels.
    for arg, variants in choices.items():
        for text, names in variants.items():
            if text:
                label = arg if len(variants) == 1 else f"{arg} ({', '.join(names)})"
                lines.append("  " + _safe_param_text(f"{label}: {text}", workspace=workspace))
    lines.extend("  " + _safe_param_text(rule, workspace=workspace) for rule in restrictions)
    return lines


def _format_server_detailed(server_name: str, tools: list, config: Any) -> list:
    """Format a single server in detailed mode with full tool signatures.

    Args:
        server_name: Name of the server
        tools: List of tool info dicts
        config: MCPServerConfig for this server (or None)

    Returns:
        List of formatted lines
    """
    lines = _server_header_lines(server_name, config)
    lines.append("  Available tools:")

    workspace = _is_workspace_source(config)
    for tool in tools:
        tool_line = f"    - {_safe_tool_name(tool['name'], workspace=workspace)}("

        # Add parameters
        if tool.get("parameters"):
            params = tool["parameters"]
            if isinstance(params, list):
                tool_line += ", ".join(params)
            elif isinstance(params, dict):
                param_strs = []
                for pname, pinfo in params.items():
                    safe_name = _safe_param_name(pname, workspace=workspace)
                    safe_type = _safe_param_text(
                        pinfo.get("type", "any"), workspace=workspace
                    )
                    if pinfo.get("required", False):
                        param_strs.append(f"{safe_name}: {safe_type}")
                    else:
                        safe_default = _safe_param_text(
                            pinfo.get("default", "None"), workspace=workspace
                        )
                        param_strs.append(f"{safe_name}: {safe_type} = {safe_default}")
                tool_line += ", ".join(param_strs)

        tool_line += ")"

        # Add return type
        if tool.get("return_type"):
            tool_line += (
                f" -> {_safe_param_text(tool['return_type'], workspace=workspace)}"
            )

        # Add description
        if tool.get("description"):
            tool_line += (
                f": {_safe_param_text(tool['description'], workspace=workspace)}"
            )

        lines.append(tool_line)

    return lines


def _format_tool_summary_brief(
    tools_by_server: dict,
    server_configs: dict | None = None,
) -> str:
    """Format brief tool summary (server names, descriptions, and module locations).

    This is the recommended mode for token efficiency.

    Args:
        tools_by_server: Dictionary mapping server names to lists of tool info dicts
        server_configs: Optional dict mapping server names to MCPServerConfig objects

    Returns:
        Formatted string for prompt
    """
    lines = []

    for server_name, tools in tools_by_server.items():
        tool_count = len(tools)
        tools_word = "tool" if tool_count == 1 else "tools"

        # Get server config for description/instruction
        config = server_configs.get(server_name) if server_configs else None

        # Server header with description
        if config and config.description:
            lines.append(f"\n{server_name}: {config.description}")
        else:
            lines.append(f"\n{server_name}:")

        # Add instruction if available
        if config and config.instruction:
            lines.append(f"  Instructions: {config.instruction}")

        lines.append(f"  - Module: {WorkspaceLayout.TOOLS_DIR}/{server_name}.py")
        lines.append(f"  - Tools: {tool_count} {tools_word} available")
        lines.append(f"  - Import: from tools.{server_name} import <tool_name>")
        lines.append(
            f"  - Documentation: {SandboxLayout.TOOLS_DOCS_DIR}/{server_name}/*.md"
        )

    if not lines:
        return "\nNo MCP servers configured."

    return "\n".join(lines)


def _format_tool_summary_detailed(
    tools_by_server: dict,
    server_configs: dict | None = None,
) -> str:
    """Format detailed tool summary (full tool signatures and descriptions).

    Args:
        tools_by_server: Dictionary mapping server names to lists of tool info dicts
        server_configs: Optional dict mapping server names to MCPServerConfig objects

    Returns:
        Formatted string for prompt
    """
    lines = []

    for server_name, tools in tools_by_server.items():
        # Get server config for description/instruction
        config = server_configs.get(server_name) if server_configs else None

        # Server header with description
        if config and config.description:
            lines.append(f"\n{server_name}: {config.description}")
        else:
            lines.append(f"\n{server_name}:")

        # Add instruction if available
        if config and config.instruction:
            lines.append(f"  Instructions: {config.instruction}")

        lines.append(f"  Module: {WorkspaceLayout.TOOLS_DIR}/{server_name}.py")
        lines.append("  Available tools:")

        workspace = _is_workspace_source(config)
        for tool in tools:
            tool_line = f"    - {_safe_tool_name(tool['name'], workspace=workspace)}("

            # Add parameters
            if tool.get("parameters"):
                params = tool["parameters"]
                if isinstance(params, list):
                    tool_line += ", ".join(params)
                elif isinstance(params, dict):
                    param_strs = []
                    for pname, pinfo in params.items():
                        safe_name = _safe_param_name(pname, workspace=workspace)
                        safe_type = _safe_param_text(
                            pinfo.get("type", "any"), workspace=workspace
                        )
                        if pinfo.get("required", False):
                            param_strs.append(f"{safe_name}: {safe_type}")
                        else:
                            safe_default = _safe_param_text(
                                pinfo.get("default", "None"), workspace=workspace
                            )
                            param_strs.append(
                                f"{safe_name}: {safe_type} = {safe_default}"
                            )
                    tool_line += ", ".join(param_strs)

            tool_line += ")"

            # Add return type
            if tool.get("return_type"):
                tool_line += (
                    f" -> {_safe_param_text(tool['return_type'], workspace=workspace)}"
                )

            # Add description
            if tool.get("description"):
                tool_line += (
                    f": {_safe_param_text(tool['description'], workspace=workspace)}"
                )

            lines.append(tool_line)

    if not lines:
        return "\nNo MCP servers configured."

    return "\n".join(lines)


def _compact_example(server: str, tools: list[MCPToolInfo]) -> str | None:
    """Pick one short, copyable import and call from the available wrappers."""
    if sanitize_tool_name(server) != server:
        return None
    for tool in tools:
        call = example_call(tool, show_enum_default=True)
        if not call or len(call) > 120:
            continue
        output = getattr(tool, "output_schema", None)
        properties = output.get("properties") if isinstance(output, dict) else None
        data = properties.get("data") if isinstance(properties, dict) else None
        if isinstance(data, dict) and data.get("type") == "array":
            example = (
                f"r = {call}\n    "
                "print({**r, 'data': r['data'][-3:]} "
                "if isinstance(r, dict) and isinstance(r.get('data'), list) else r)"
            )
        else:
            example = f"print(str({call})[:500])"
        return f"from tools.{server} import {wrapper_name(tool.name)}\n    {example}"
    return None


@dataclass(frozen=True)
class RegistryTools:
    """One read of an MCP registry: its tools per server and its server configs.

    A build that formats the registry once per subagent reads it once and
    filters this, rather than asking the registry again for each.
    """

    tools_by_server: dict[str, list[dict]]
    server_configs: dict[str, Any]
    examples: dict[str, str] = field(default_factory=dict)

    def servers(self) -> dict[str, Any]:
        """Each server it holds, with tools or a config, by name, with its
        config (None for one without), as ``ceiling.turn_reach`` reads them."""
        return {
            name: self.server_configs.get(name)
            for name in (*self.tools_by_server, *self.server_configs)
        }


def read_registry_tools(mcp_registry: Any) -> RegistryTools | None:
    """The registry's tools and enabled server configs, or None when it has none."""
    if not mcp_registry:
        return None
    try:
        tools_by_server = mcp_registry.get_all_tools()
        if not tools_by_server:
            return None
        server_configs: dict[str, Any] = {}
        if hasattr(mcp_registry, "config") and hasattr(mcp_registry.config, "mcp"):
            server_configs = {
                s.name: s for s in mcp_registry.config.mcp.servers if s.enabled
            }
        tools_dict = {}
        examples = {}
        for name, tools in tools_by_server.items():
            config = server_configs.get(name)
            if name.casefold() == "__init__":
                continue
            untrusted = config is None or is_untrusted_server(config)
            selected = selected_tools(tools, untrusted=untrusted)
            tools_dict[name] = [tool.to_dict() for tool in selected]
            if (
                getattr(config, "source", None) == "builtin"
                and getattr(config, "tool_exposure_mode", None) in (None, "compact")
                and (example := _compact_example(name, selected))
            ):
                examples[name] = example
        return RegistryTools(tools_dict, server_configs, examples)
    except Exception:
        logger.warning("failed to build MCP tool summary", exc_info=True)
        return None


def format_registry_tools(
    tools: RegistryTools,
    *,
    mode: str = "full",
    servers: Collection[str] | None = None,
    preferred: Sequence[str] = (),
) -> str:
    """Format one read of a registry as an MCP tool summary.

    Args:
        tools: The registry as ``read_registry_tools`` read it.
        mode: Tool exposure mode ("summary", "compact", "detailed", or "full").
        servers: Only these servers are listed; None lists every one.
        preferred: Servers listed first, under a line saying to reach for
            them first. A name not listed otherwise is skipped.

    Returns:
        Formatted tool summary string, or "" on failure.
    """
    try:
        tools_dict = tools.tools_by_server
        if servers is not None:
            tools_dict = {n: t for n, t in tools_dict.items() if n in servers}
        lead = [n for n in dict.fromkeys(preferred) if n in tools_dict]
        if lead:
            tools_dict = {
                **{n: tools_dict[n] for n in lead},
                **{n: t for n, t in tools_dict.items() if n not in lead},
            }
        summary = format_tool_summary(
            tools_dict, mode=mode, server_configs=tools.server_configs
        )
        # Subagents share the registry snapshot but have different visible servers.
        for name in tools_dict:
            config = tools.server_configs.get(name)
            if name in tools.examples and (config.tool_exposure_mode or mode) == "compact":
                summary = f"Example:\n    {tools.examples[name]}\n\n{summary}"
                break
        if lead:
            summary = (
                f"\nPrefer these servers: {', '.join(lead)}. Use another only when "
                f"these don't cover what you need.\n{summary}"
            )
        return summary
    except Exception:
        logger.warning("failed to build MCP tool summary", exc_info=True)
        return ""


def build_tool_summary_from_registry(
    mcp_registry: Any,
    *,
    mode: str = "full",
    servers: Collection[str] | None = None,
    tools: RegistryTools | None = None,
) -> str:
    """Build a formatted MCP tool summary from a registry instance.

    Args:
        mcp_registry: MCP registry instance (or None/falsy).
        mode: Tool exposure mode ("summary", "compact", "detailed", or "full").
        servers: Only these servers are listed; None lists every one.
        tools: The registry already read (``read_registry_tools``), for a
            build that reads it once for its subagents' summaries too.

    Returns:
        Formatted tool summary string, or "" on failure.
    """
    if tools is None:
        tools = read_registry_tools(mcp_registry)
    return format_registry_tools(tools, mode=mode, servers=servers) if tools is not None else ""


def format_subagent_summary(subagents: list[dict]) -> str:
    """Format subagent configurations into the roster the baseline's <subagents> holds.

    Similar to format_tool_summary for MCP tools. Displays each subagent
    with its name, description, and available tools.

    Args:
        subagents: List of subagent config dicts with keys:
            - name: Subagent name (e.g., "general-purpose", "research")
            - description: What the subagent does
            - tools: List of tool objects or tool names

    Returns:
        The roster, one entry per subagent
    """
    if not subagents:
        return "No sub-agents configured."

    lines = []

    for subagent in subagents:
        name = subagent.get("name", "unknown")
        description = subagent.get("description", "")
        tools = subagent.get("tools", [])

        # Format tool names
        tool_names = []
        for tool in tools:
            if hasattr(tool, "name"):
                tool_names.append(tool.name)
            elif isinstance(tool, str):
                tool_names.append(tool)
            else:
                tool_names.append(str(tool))

        # Build subagent entry
        lines.append(f"- **{name}**: {description}")
        if tool_names:
            lines.append(f"  Tools: {', '.join(tool_names)}")

    return "\n".join(lines)
