"""The computer's wrapper union and one workspace's overlay on it.

Two tiers. ``_internal/tools/`` holds one wrapper module and one doc tree per
server any workspace on this computer enabled, plus the composed client at
``_internal/src/mcp_client.py``; the agent can reach none of it.
``<ws>/.agents/tools/`` is the tier it does reach: a ``tools`` package of
relative symlinks to the wrappers this workspace enabled, its docs, and the
``mcp_client_config.json`` naming that set. A disabled server has no symlink,
no doc and no config entry, so nothing the agent can read claims a capability
the workspace does not have.

The remote reconcile in ``_tool_reconcile.py`` holds the union lock while it
merges workspace claims and stamps the local config with the merged version.
Without that lock, two workspaces syncing together can lose one another's
claims or leave a removed server active.
"""

from __future__ import annotations

import hashlib
import json
import posixpath
from copy import copy
from typing import TYPE_CHECKING, Any

import structlog

from ..mcp_composite import builtin_registry_of
from ..mcp_sanitize import (
    is_untrusted_server,
    selected_tools,
    wrapper_name,
)
from ..paths import SandboxLayout, WorkspaceLayout
from ..project_context import ProjectContext
from ._shared import _hash_dict
from ._tool_reconcile import owner_hints, shared_hints
from .asset_batch import install_tool_batch

if TYPE_CHECKING:
    from ._tool_reconcile import OverlayArgs
    from .sandbox import Sandbox

logger = structlog.get_logger(__name__)

# Bump when descriptor selection changes outside the client emission probe.
OVERLAY_SELECTION_VERSION = "7"

#: Body of the tool package's ``__init__.py``, at both tiers.
_TOOLS_INIT_BODY = '"""Tool wrappers for the MCP servers this workspace enabled."""\n'
#: Names inside a workspace's tool package that are not server wrappers.
_WS_DOCS_DIRNAME = SandboxLayout.TOOLS_DOCS_DIR.rsplit("/", 1)[-1]
_WS_CONFIG_BASENAME = WorkspaceLayout.MCP_CLIENT_CONFIG_FILE.rsplit("/", 1)[-1]


class ToolOverlayError(Exception):
    """The in-sandbox reconcile failed; the next sync must reconcile again."""


def _relative_link_target(link_path: str, target_path: str) -> str:
    """``target_path`` as ``link_path`` should spell it.

    Relative, never absolute: the mirror stores a link's target verbatim, so an
    absolute target only survives a restore into a differently-rooted computer
    by luck. Computed rather than hardcoded because a workspace that owns the
    whole root sits one level nearer ``_internal`` than a folder does.
    """
    return posixpath.relpath(target_path, posixpath.dirname(link_path))


def doc_name(tool_name: str, untrusted: bool) -> str:
    """The filename a tool's documentation is written under.

    Shared by the writer and by the sweep that removes what the writer no longer
    produces. Two derivations of one name is exactly how a doc for a tool the
    agent may not call survives a pass meant to delete it.

    Untrusted names could carry ``..`` or ``/`` and traverse out of the docs
    directory, so their docs use the wrapper identifier. Builtins retain the
    original MCP name of the selected descriptor.
    """
    if untrusted:
        return wrapper_name(tool_name)
    return tool_name


def union_ledger_holds(ledger: dict, claim: str) -> bool:
    """Whether a workspace already has a view of the computer's union.

    The claim is the only per-workspace fact on the computer; the asset
    manifest carries none, which is why a workspace joining a computer whose
    union is already current needs this to know it still owes itself an
    overlay.
    """
    claims = ledger.get("claims") or {}
    return any(
        isinstance(holders, list) and claim in holders for holders in claims.values()
    )


async def read_union_ledger(
    sandbox: "Sandbox", layout: SandboxLayout, *, strict: bool = False
) -> dict:
    """The union ledger, or an empty one.

    Only a missing ledger can be initialized by reconciliation. An SSH
    publication must distinguish a missing file from a failed download
    because it uses the result to detect a superseding writer.
    """
    try:
        raw = await sandbox.adownload_file_bytes(layout.union_ledger)
    except FileNotFoundError:
        return {}
    except Exception:
        if strict:
            raise
        return {}
    if raw is None:
        return {}
    try:
        if strict and isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        parsed = json.loads(raw)
        if not isinstance(parsed, dict):
            raise ValueError("Invalid tool ledger")
        return parsed
    except (TypeError, ValueError):
        if strict:
            raise
        return {}


async def overlay_claim_missing(sandbox: "Sandbox", project: ProjectContext) -> bool:
    """Check the installed config, including projects with no enabled servers."""
    workspace = WorkspaceLayout(sandbox._work_dir, project.dir_name)
    try:
        raw = await sandbox.adownload_file_bytes(workspace.mcp_client_config)
        view = json.loads(raw) if raw else None
    except (OSError, UnicodeDecodeError, ValueError):
        return True
    return not (
        isinstance(view, dict)
        and view.get("workspace_id") == project.workspace_id
        and isinstance(view.get("servers"), dict)
    )


def overlay_link_plan(
    layout: SandboxLayout,
    workspace: WorkspaceLayout,
    server_names: list[str],
) -> list[tuple[str, str]]:
    """``(link, relative target)`` for one workspace's wrappers and docs."""
    plan: list[tuple[str, str]] = []
    docs_dir = workspace.tools_docs
    for name in server_names:
        link = f"{workspace.tools}/{name}.py"
        plan.append((link, _relative_link_target(link, f"{layout.tools}/{name}.py")))
        if docs_dir is None:
            continue
        doc_link = f"{docs_dir}/{name}"
        plan.append(
            (doc_link, _relative_link_target(doc_link, f"{layout.tools_docs}/{name}"))
        )
    return plan


async def install_tool_modules(
    sandbox: "Sandbox",
    *,
    project: ProjectContext,
    mcp_registry: Any,
    tool_version: str | None = None,
    union_ledger: dict | None = None,
) -> None:
    """Publish this workspace's wrappers and reconcile the computer's union.

    ``mcp_registry`` is the workspace's own, handed in by its sync: the
    sandbox's is the session's, which a sibling's connector install reassigns.

    Normal sync already read the ledger. One batch uploads the generated files,
    then one in-sandbox pass that merges the claim ledger, prunes what lost its
    last claim, and relinks the overlay, all under the union's flock.
    """
    layout = SandboxLayout(sandbox._work_dir)
    workspace = layout.for_workspace(project.dir_name)
    if union_ledger is None:
        union_ledger = await read_union_ledger(
            sandbox, layout, strict=sandbox.asset_installer.requires_tool_project
        )

    # Trust is computed ONCE here, per server, and passed across the codegen
    # boundary as a bool -- codegen never re-derives it from the raw source
    # string (that duplication is how user-level servers once slipped through
    # the workspace-only gates).
    untrusted_by_name = {
        s.name: is_untrusted_server(s) for s in sandbox.config.mcp.servers
    }

    assert mcp_registry is not None
    assert sandbox.runtime is not None
    tools_by_server = mcp_registry.get_all_tools()
    # The union and each workspace own their package initializer. Neither
    # a wrapper nor a link may replace it, including on a case-folding mount.
    if any(name.casefold() == "__init__" for name in tools_by_server):
        logger.warning("Skipping MCP wrapper with reserved server name __init__")
        tools_by_server = {
            name: tools for name, tools in tools_by_server.items()
            if name.casefold() != "__init__"
        }
    server_names = sorted(tools_by_server)

    uploads: list[tuple[bytes, str]] = []

    # The client ships with this workspace's own server entries as a floor and
    # folds in the union at import, reading the ledger the reconcile writes.
    # Embedding the merged set here instead would mean composing the client
    # against a ledger read before the lock was taken.
    enabled_servers = [
        server for server in sandbox.config.mcp.servers
        if server.enabled and server.name.casefold() != "__init__"
    ]
    my_config = sandbox.tool_generator.generate_client_config(
        enabled_servers, working_dir=sandbox._work_dir
    )
    my_entries = {
        name: entry
        for name, entry in (my_config.get("servers") or {}).items()
        if name in tools_by_server
    }
    # A built-in server this worker never reached (failed, or awaiting a
    # credential) is missing from its registry, not from the workspace, and a
    # worker that did reach it may have installed it; the reconcile leaves
    # whatever the sandbox holds for it.
    builtins = builtin_registry_of(mcp_registry)
    unreached = {
        **(getattr(builtins, "failed_builtin_remote", None) or {}),
        **(getattr(builtins, "awaiting_credential", None) or {}),
    }
    held = sorted(
        s.name for s in enabled_servers if s.name in unreached and s.name not in tools_by_server
    )
    uploads.append(
        (
            sandbox.tool_generator.compose_mcp_client_code(my_config).encode("utf-8"),
            f"{layout.internal_src}/mcp_client.py",
        )
    )

    expected_docs: dict[str, list[str]] = {}
    server_digests: dict[str, str] = {}
    read_only_hints: dict[str, list[str]] = {}
    rendered_hints: dict[str, list[str]] = {}
    claims = union_ledger.get("claims", {})
    for server_name, tools in tools_by_server.items():
        start = len(uploads)
        # Fail closed: a server present in the registry but missing from the
        # trust map (config drift mid-sync) is treated as untrusted -- a wrong
        # guess here costs sanitization, not a docstring breakout.
        untrusted = untrusted_by_name.get(server_name, True)
        selected = selected_tools(tools, untrusted=untrusted)
        names_with_hint = sorted(t.name for t in selected if t.read_only_hint is True)
        read_only_hints[server_name] = names_with_hint
        by_owner = owner_hints(
            union_ledger, server_name, claims.get(server_name, ()), project.claim, read_only_hints
        )
        shared = shared_hints(by_owner)
        rendered_hints[server_name] = sorted(shared)
        if len(shared) != len(names_with_hint):
            # Never change the source registry. The next sync needs the
            # original hints even if this publication omits an example.
            tools = [copy(tool) for tool in tools]
            for tool in tools:
                if tool.name not in shared:
                    tool.read_only_hint = False
            selected = selected_tools(tools, untrusted=untrusted)
        uploads.append(
            (
                sandbox.tool_generator.generate_tool_module(
                    server_name, tools if untrusted else selected, untrusted=untrusted
                ).encode("utf-8"),
                f"{layout.tools}/{server_name}.py",
            )
        )
        names: list[str] = []
        # Use the same winner as the wrapper when names share an identifier.
        for tool in selected:
            name = f"{doc_name(tool.name, untrusted)}.md"
            names.append(name)
            uploads.append(
                (
                    sandbox.tool_generator.generate_tool_documentation(
                        tool, untrusted=untrusted
                    ).encode("utf-8"),
                    f"{layout.tools_docs}/{server_name}/{name}",
                )
            )
        expected_docs[server_name] = names
        # Hash the shared wrapper and docs, excluding workspace-specific files.
        server_digests[server_name] = _hash_dict(
            {path: hashlib.sha256(data).hexdigest() for data, path in uploads[start:]}
        )

    # ``__init__.py`` for the union directory. Nothing imports it by that name
    # any more (the wrappers reach the client as a top-level ``mcp_client``),
    # but a sandbox whose overlay has not been built yet still resolves
    # ``tools.<server>`` here, and that is the whole bridge for a warm reuse.
    uploads.append((_TOOLS_INIT_BODY.encode("utf-8"), layout.tools_init))
    uploads.append((_TOOLS_INIT_BODY.encode("utf-8"), f"{workspace.tools}/__init__.py"))

    args: OverlayArgs = {
        "ledger": layout.union_ledger,
        "lock": layout.union_lock,
        "claim": project.claim,
        "toolVersion": tool_version,
        "expectedPublication": (union_ledger or {}).get("publications", {}).get(
            project.dir_name or ""
        ),
        "root": layout.root,
        "dirName": project.dir_name or "",
        "servers": my_entries,
        "held": held,
        "unionTools": layout.tools,
        "unionDocs": layout.tools_docs,
        "wsTools": workspace.tools,
        "wsDocs": workspace.tools_docs,
        "wsKeep": sorted(
            {f"{name}.py" for name in server_names}
            | {"__init__.py", _WS_DOCS_DIRNAME, _WS_CONFIG_BASENAME}
        ),
        "wsDocsKeep": server_names,
        "wsConfigPath": workspace.mcp_client_config,
        "wsConfig": sandbox.tool_generator.generate_workspace_tool_config(
            project.workspace_id, project.dir_name or "", server_names
        ),
        "expectedDocs": expected_docs,
        "serverDigests": server_digests,
        "readOnlyHints": read_only_hints,
        "renderedHints": rendered_hints,
        "links": [
            list(pair) for pair in overlay_link_plan(layout, workspace, server_names)
        ],
        "legacyClient": f"{layout.tools}/mcp_client.py",
    }
    result = await install_tool_batch(sandbox, uploads, args)
    stdout = (getattr(result, "stdout", "") or "").strip()
    try:
        payload = json.loads(stdout.splitlines()[-1]) if stdout else {}
    except (json.JSONDecodeError, IndexError):
        raise ToolOverlayError(
            f"unparsable tool-overlay output: {stdout[:500]!r}"
        ) from None
    if result.exit_code != 0 or payload.get("status") != "ok":
        raise ToolOverlayError(
            payload.get("error") or f"Tool installation failed (exit {result.exit_code})"
        )

    logger.info(
        "Tool modules installed",
        servers=len(tools_by_server),
        tools=sum(len(t) for t in tools_by_server.values()),
        union_servers=len(payload.get("unionServers") or ()),
        union_version=payload.get("unionVersion"),
        config_version=payload.get("configVersion"),
        orphaned=payload.get("orphaned") or [],
        workspace_dir=project.dir_name or "<root>",
    )
