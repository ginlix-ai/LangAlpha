"""Bundled Agent Plugins, read as the built-in MCP server set.

Every directory under ``plugins/``, and under a pack's own ``plugins/``
folder in any pack root (``src.config.pack_roots``), is an Agent Plugins 1.0.0
package: a portable ``mcp.json`` naming the servers, and a ``plugin.json``
whose ``extensions["ai.langalpha"]`` block carries what the format has nowhere
to put. ``mcp.json`` is closed at every level — the document, each server, and
each transport variant all set ``additionalProperties: false`` — so a
server's description, its usage instruction, its tool exposure mode and the
credentials it expects cannot be declared there. ``extensions`` is the one
extension point the format defines, and it is where ours go. Strip that block
and what is left is a package any Agent Plugins host can read, which is the
reason to keep it out of ``mcp.json`` rather than bend the document.

A bundle ships inside the image, so ``${VAR}`` in its args, env, url or
headers expands from the process environment the same way it did when these
servers were declared in YAML. Nothing here reads an uploaded plugin: those
arrive as untrusted input, resolve credentials from the vault instead, and
never touch this module.
"""

from __future__ import annotations

import functools
import json
import logging
from collections.abc import Collection, Mapping, Set
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal, NamedTuple

from pydantic import BaseModel, Field

from harness.config.core import (
    CONFIG_WORD,
    DATA_TOKEN_AUTH,
    MCPAudience,
    MCPServerConfig,
    RelayTimeout,
    ToolExposureMode,
    VaultBlueprint,
    host_arguments_refusal,
    identity_headers_refusal,
)
from harness.config.file_utils import substitute_env_vars

logger = logging.getLogger(__name__)

NAMESPACE = "ai.langalpha"

# src/harness/config/plugins.py → repo root
BUNDLES_DIR = Path(__file__).resolve().parents[3] / "plugins"

# mcp.json's transport names, mapped onto ours. Legacy ``sse`` keeps its name;
# the sandbox client refuses it, which is the outcome we want for a bundle
# that declares it.
_TRANSPORTS = {"stdio": "stdio", "streamable-http": "http", "sse": "sse"}


class ServerMeta(BaseModel):
    """What a package says about one of its servers, beyond mcp.json's reach.

    Keyed by the ``mcp.json`` entry key rather than the installed server name,
    the same way ``secrets[].bind`` names its target.
    """

    description: str = ""
    instruction: str = ""
    tool_exposure_mode: ToolExposureMode | None = None
    # Read from a bundle only. An uploaded plugin declares the credentials it
    # expects through the namespace's ``secrets[]``, which also says where
    # each one binds; the request model refuses this key on a user server.
    vault_blueprints: list[VaultBlueprint] = Field(default_factory=list)
    # The mark this server wears when it is a different brand from its
    # package's, as a site or the https address of the image itself.
    icon: str | None = None
    # Bundles only, like ``vault_blueprints``: see MCPServerConfig.
    auth: str | None = None
    relay: bool = False
    tools: list[str] | None = None
    readiness: Literal["required", "optional"] = "required"
    timeout_seconds: RelayTimeout | None = None
    host_arguments: dict[str, str] = Field(default_factory=dict)
    audience: MCPAudience | None = None
    identity_headers: dict[str, str] = Field(default_factory=dict)
    save_results: bool = False
    listed_together: bool = False
    concurrent_calls: int = Field(default=1, ge=1, le=16)
    # Bundles only: the tool word whose switch takes the server off a turn
    # with the word's tools (``server_tool_words``).
    tool_word: str | None = None

    model_config = {"extra": "forbid"}


def _read_json(path: Path) -> tuple[dict[str, Any] | None, bool]:
    """The JSON object at ``path``, and whether reading it went as it should.

    Absence is silent and fine: a bundle that ships only skills has no
    ``mcp.json``, and a warning per startup for the ordinary case teaches the
    reader to ignore the one that means something. A file that is there and
    unusable is a different answer, and the two have to be told apart --
    collapsing both to an empty document says "this bundle declares nothing",
    which is indistinguishable from the truth and is how a bundle a user
    switched off quietly came back on.
    """
    try:
        loaded = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None, True
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as e:
        # UnicodeDecodeError is a ValueError, not an OSError, so it needs
        # naming: bundles are read while composing config, and a package with
        # one mis-encoded byte would otherwise abort startup rather than be
        # skipped like any other manifest that does not read.
        logger.warning("bundled plugin: unreadable %s: %s", path, e)
        return None, False
    if not isinstance(loaded, dict):
        logger.warning("bundled plugin: %s is not an object", path)
        return None, False
    return loaded, True


def bundle_folders() -> list[Path]:
    """The folders bundles sit in: ``plugins/``, then the ``plugins/`` folder
    of each pack that has one, root by root and pack by pack.

    The roots come from ``src.config``, not from the packs, so the harness
    finds a pack's bundles without importing the pack."""
    from src.config import pack_roots

    folders = [BUNDLES_DIR]
    for root in pack_roots.pack_roots():
        folders.extend(
            plugins
            for pack in sorted(root.glob("*/pack.py"))
            if (plugins := pack.parent / "plugins").is_dir()
        )
    return folders


class BundleError(RuntimeError):
    """Two bundle folders hold a bundle of one name."""


def _bundle_dirs() -> list[Path]:
    """Bundle directories, name-ordered. The one place that decides what counts.

    A missing ``plugins/`` is a loud nothing rather than a quiet one: the
    built-in servers are declared there and nowhere else, so a build that
    forgot to ship them starts clean and answers every question with no
    tools. A bundle is known by its directory's name, so a name in two
    folders stops the load rather than leave which one runs to the order of
    the roots.
    """
    if not BUNDLES_DIR.is_dir():
        logger.warning(
            "no bundled plugins: %s is not a directory, so nothing ships the "
            "built-in MCP servers", BUNDLES_DIR,
        )
    found: dict[str, Path] = {}
    for folder in bundle_folders():
        if not folder.is_dir():
            continue
        try:
            entries = sorted(folder.iterdir())
        except OSError as e:
            # The folder itself, not one bundle: this runs while composing
            # config, so an unreadable folder here would abort startup rather
            # than degrade to the same loud nothing a missing one gets.
            logger.error(
                "no bundled plugins from %s: it cannot be read (%s)", folder, e,
            )
            continue
        for path in entries:
            if not path.is_dir() or path.name.startswith((".", "_")):
                continue
            if (first := found.get(path.name)) is not None:
                from src.config.pack_roots import shown

                raise BundleError(
                    f"the plugin bundle {path.name!r} is in two folders: "
                    f"{shown(first)} and {shown(path)}"
                )
            found[path.name] = path
    return [found[name] for name in sorted(found)]


def _namespace_block(manifest: dict[str, Any]) -> dict[str, Any]:
    """The ``ai.langalpha`` block of a manifest, or an empty one."""
    extensions = manifest.get("extensions")
    if not isinstance(extensions, dict):
        return {}
    block = extensions.get(NAMESPACE)
    return block if isinstance(block, dict) else {}


@dataclass(frozen=True)
class Bundle:
    """One package on disk, parsed once for whoever asks.

    Three surfaces read this directory -- the MCP server set, the Plugins page
    and the icon route -- and each wants a different slice of the same two
    files. Handing them a record rather than a path is what keeps the parsing
    in one place instead of once per reader.
    """

    name: str
    path: Path
    manifest: dict[str, Any]
    #: The ``ai.langalpha`` block, empty when the package declares none.
    namespace: dict[str, Any]
    #: ``mcp.json``'s ``mcpServers``, empty for a bundle that ships only skills.
    servers: dict[str, Any]
    #: False when a manifest was there and could not be used, so the fields
    #: above are what we managed to read rather than what the package declares.
    #: Anything subtracting a bundle's components has to check this: an
    #: incomplete answer and "owns nothing" look the same to the caller.
    readable: bool = True

    @property
    def package(self) -> str | None:
        """The name the manifest gives, which a pack and the API know the
        bundle by; None when it gives none. Not the folder's, so moving the
        files never detaches a user's disable from the package it names."""
        name = self.manifest.get("name")
        return name if isinstance(name, str) and name else None

    @property
    def pack(self) -> str | None:
        """The pack whose own ``plugins/`` folder holds the bundle, by the
        name of its folder, which is the pack's and its agent part's; None
        for a bundle under ``plugins/``."""
        folder = self.path.parent
        return None if folder == BUNDLES_DIR else folder.parent.name


def _off(on_disk: list[Bundle]) -> list[Bundle]:
    """The bundles of ``on_disk`` the packs this process does not run would
    ship: those an absent agent part names, and those in the own folder of a
    pack no installed part is named after.

    The process's packs, never a turn's scope of them: a computer is given
    these bundles' servers and skills, and every turn on it shares them
    (``harness.agent.parts.process_parts``)."""
    # Lazy: the agent package imports this module while it loads.
    from harness.agent.parts import process_parts

    installed, absent = process_parts()
    named = {name for part in absent if part.bundles is not None for name in part.bundles()}
    running = {part.name for part in installed}
    return [
        bundle
        for bundle in on_disk
        if bundle.package in named or (bundle.pack is not None and bundle.pack not in running)
    ]


def bundles() -> list[Bundle]:
    """The bundles this deployment loads, name-ordered: every one on disk
    but those an absent pack ships. Raises ``BundleError`` as
    ``bundles_on_disk`` does, and nothing else.

    Every reader of servers, skills and listings comes through here, so an
    absent pack's bundle reaches none of them.
    """
    on_disk = bundles_on_disk()
    off = {id(bundle) for bundle in _off(on_disk)}
    return [bundle for bundle in on_disk if id(bundle) not in off]


def bundles_on_disk() -> list[Bundle]:
    """Every bundle under ``plugins/`` and the packs' own folders,
    name-ordered, whichever pack ships it. Raises ``BundleError`` where two
    folders hold a bundle of one name, and nothing else.

    What a name stays reserved against, so a pack turned on later cannot
    collide with something a user made meanwhile.

    Re-read on each call rather than memoized. The cost is a handful of small
    files, and the alternative is module-level state that a request path
    consults, which this server does not keep. What it buys is that the
    Plugins page shows an edited manifest immediately; the MCP server set
    still does not move, because its caller composes it once at startup.
    """
    out: list[Bundle] = []
    for path in _bundle_dirs():
        manifest, manifest_ok = _read_json(path / "plugin.json")
        manifest = manifest or {}
        declared, servers_ok = _read_json(path / "mcp.json")
        entries = (declared or {}).get("mcpServers")
        out.append(
            Bundle(
                name=path.name,
                path=path,
                manifest=manifest,
                namespace=_namespace_block(manifest),
                servers=entries if isinstance(entries, dict) else {},
                readable=manifest_ok and servers_ok,
            )
        )
    return out


def _expand(value: Any) -> Any:
    if isinstance(value, str):
        return substitute_env_vars(value)
    if isinstance(value, list):
        return [_expand(v) for v in value]
    if isinstance(value, dict):
        return {k: _expand(v) for k, v in value.items()}
    return value


def _server_metas(
    block: dict[str, Any], bundle: str, log: logging.Logger = logger
) -> dict[str, ServerMeta | None]:
    """Each declared server's meta, None for one whose block does not validate.

    None rather than a blank meta: the block can carry the server's ``auth``
    and its ``tools`` allowlist, and a server read without them would run as a
    plain built-in exposing every tool its vendor lists, on a credential it
    was never meant to have.
    """
    declared = block.get("servers")
    if not isinstance(declared, dict):
        return {}
    metas: dict[str, ServerMeta | None] = {}
    for key, payload in declared.items():
        try:
            if isinstance(payload, dict) and "audience" in payload and payload["audience"] is None:
                # Written as null it would offer the server to everyone,
                # where the bundle meant to narrow it.
                raise ValueError("audience is null; list users or roles, or leave the key out")
            metas[key] = ServerMeta(**payload)
        except (TypeError, ValueError) as e:
            log.warning(
                "bundled plugin %s: server %r has an unusable meta block, so it "
                "is not loaded: %s",
                bundle, key, e,
            )
            metas[key] = None
    return metas


def _server(
    key: str, entry: dict[str, Any], meta: ServerMeta
) -> MCPServerConfig | None:
    transport = _TRANSPORTS.get(entry.get("type") or "stdio")
    if transport is None:
        return None
    common = {
        "name": key,
        "transport": transport,
        "description": meta.description,
        "instruction": meta.instruction,
        "tool_exposure_mode": meta.tool_exposure_mode,
        "vault_blueprints": list(meta.vault_blueprints),
        "tools": meta.tools,
        "auth": meta.auth,
        "relay": meta.relay,
        "readiness": meta.readiness,
        "timeout_seconds": meta.timeout_seconds,
        "host_arguments": dict(meta.host_arguments),
        "audience": meta.audience,
        "identity_headers": dict(meta.identity_headers),
        "save_results": meta.save_results,
        "listed_together": meta.listed_together,
        "concurrent_calls": meta.concurrent_calls,
    }
    if transport == "stdio":
        return MCPServerConfig(
            **common,
            command=_expand(entry.get("command")),
            args=_expand(list(entry.get("args") or [])),
            env=_expand(dict(entry.get("env") or {})),
        )
    # Headers keep their ``${VAR}``: they are expanded where they are sent
    # (``header_env``). Run through config load's substitution all the same,
    # for what it refuses: a variable a release renamed, which stops the boot
    # as it does anywhere else in config.
    headers = dict(entry.get("headers") or {})
    _expand(headers)
    return MCPServerConfig(**common, url=_expand(entry.get("url")), headers=headers)


def _staged_entrypoint(server: MCPServerConfig) -> str | None:
    """The file name this server's entry point takes in a sandbox, if any.

    Staging is one flat ``mcp_servers/`` directory and the launch args are
    rewritten to the bare name, so this string -- not the path the bundle
    wrote -- is what picks the file that actually runs.
    """
    if server.transport != "stdio" or server.command != "uv":
        return None
    args = [str(a) for a in server.args or ()]
    if len(args) < 3 or args[0] != "run" or args[1] != "python":
        return None
    return Path(args[2]).name


class ServerOwner(NamedTuple):
    """The bundle whose declaration of a server was read in, by its package
    name, and the tool word that declaration names."""

    package: str | None
    tool_word: str | None


class BundledServers(NamedTuple):
    """The servers the loaded bundles declare, the names of those left out
    because no credential this process can attach stands behind their
    ``auth`` word, and the bundle each server read in is from: a name two
    bundles declare is the declaration read in, not the last one written."""

    servers: list[MCPServerConfig]
    unserved: frozenset[str]
    owners: Mapping[str, ServerOwner] = MappingProxyType({})


@functools.cache
def _say_no_host() -> None:
    # Once per process: the cause is the process, not one bundle.
    logger.warning(
        "no application is installed in this process, so no credential kind "
        "can be attached; bundled servers that name one are left out"
    )


def _unserved(
    bundle: str, key: str, server: MCPServerConfig, log: logging.Logger = logger
) -> bool:
    """Whether a word ``server`` names (its ``auth``, its ``host_arguments``,
    its audience's ``role_source``, its ``identity_headers``' values) leaves
    it out here, said at the level its cause deserves: a pack that does not
    run is expected, a process with no application is said once, and a word
    nothing declares, a source filling other parameters than the server
    names, or a caller value under a header its kind sets, is a fault."""
    from harness.agent.host import host

    named = [
        *(
            [("auth", server.auth)]
            if server.auth is not None and server.auth != DATA_TOKEN_AUTH
            else []
        ),
        *(("host_arguments", word) for word in dict.fromkeys(server.host_arguments.values())),
        *(
            [("audience", server.audience.role_source)]
            if server.audience is not None and server.audience.role_source is not None
            else []
        ),
        *(("identity_headers", word) for word in dict.fromkeys(server.identity_headers.values())),
    ]
    if not named:
        return False
    words = host().mcp_words
    if words is None:
        if log is logger:
            _say_no_host()
        return True
    for field, word in named:
        refusal = words.refusal(field, word)
        if refusal is None:
            continue
        if words.declared_by_absent(field, word):
            log.info("bundled plugin %s: server %r is left out: %s", bundle, key, refusal)
        else:
            log.error("bundled plugin %s: server %r is not loaded: %s", bundle, key, refusal)
        return True
    # The audience's one check, its word, was asked above; what is left is
    # what a word asks of the server beside it.
    refusal = host_arguments_refusal(server.host_arguments) or identity_headers_refusal(server)
    if refusal is not None:
        log.error("bundled plugin %s: server %r is not loaded: %s", bundle, key, refusal)
        return True
    return False


def _tool_words() -> tuple[frozenset[str], frozenset[str] | None]:
    """The tool words the agent and the process's installed parts define,
    and those only its absent parts define: None where the process has no
    part installed or absent, as an agent built alone, which cannot tell a
    pack's word from a mistake."""
    # Lazy: the agent package imports this module while it loads.
    from harness.agent.parts import process_parts
    from harness.agent.subagents.tool_sets import tool_words_of

    installed, absent = process_parts()
    on = tool_words_of(installed)
    if not installed and not absent:
        return on, None
    return on, frozenset(
        word for part in absent if part.tool_words is not None for word in part.tool_words()
    ) - on


def _word_unknown(bundle: str, key: str, word: str, log: logging.Logger = logger) -> bool:
    """Whether the tool word a server names leaves it out: one neither the
    agent nor a pack on disk defines is a fault, said as one. A word only a
    pack that does not run defines is ignored, and the server loads."""
    on, absent = _tool_words()
    if absent is None or word in on or word in absent:
        return False
    log.error(
        "bundled plugin %s: server %r names the tool word %r, which neither the "
        "agent nor any pack defines, so it is not loaded",
        bundle, key, word,
    )
    return True


def server_tool_words() -> Mapping[str, str]:
    """Each bundled server that names a tool word (``tool_word`` in its
    block) the agent or a running part defines, with that word: a turn whose
    ceiling switches the word off reaches none of them, through code, a
    subagent or a direct tool (``harness.agent.subagents.ceiling.turn_reach``).
    A word only a pack that does not run defines is ignored. The word is the
    one the declaration read in names (``BundledServers.owners``)."""
    from harness.agent.parts import process_parts

    on, _ = _tool_words()
    return MappingProxyType({
        name: owner.tool_word
        for name, owner in _accepted(*process_parts()).items()
        if owner.tool_word is not None and owner.tool_word in on
    })


#: What a second read of the bundles logs to: the read at config load has
#: said everything there is to say about them.
_QUIET = logging.getLogger(f"{__name__}.again")
_QUIET.addHandler(logging.NullHandler())
_QUIET.propagate = False


@functools.lru_cache(maxsize=8)
def _accepted(installed: tuple[Any, ...], absent: tuple[Any, ...]) -> Mapping[str, ServerOwner]:
    # Keyed on the parts, which decide what ``bundles`` reads and which words
    # there are: every build asks, so the bundles are read once per set.
    return _read_bundled_servers(_QUIET).owners


def bundled_mcp_servers() -> list[MCPServerConfig]:
    """Every server the bundles declare, in bundle then declaration order."""
    return read_bundled_servers().servers


def read_bundled_servers() -> BundledServers:
    """The servers the bundles declare, in bundle then declaration order,
    the ones left out for their ``auth`` word, and the bundle each is from.

    A bundle whose manifests are unreadable is skipped with a log line
    rather than taking the process down at startup; only two bundles of one
    name stop it (``BundleError``).
    """
    return _read_bundled_servers(logger)


def _read_bundled_servers(log: logging.Logger) -> BundledServers:
    servers: list[MCPServerConfig] = []
    unserved: set[str] = set()
    staged: dict[str, str] = {}
    claimed_names: dict[str, str] = {}
    owners: dict[str, ServerOwner] = {}
    for bundle in bundles():
        metas = _server_metas(bundle.namespace, bundle.name, log)
        for key, entry in bundle.servers.items():
            if not isinstance(key, str) or not isinstance(entry, dict):
                continue
            meta = metas.get(key, ServerMeta())
            if meta is None:
                continue
            if meta.tool_word is not None and _word_unknown(bundle.name, key, meta.tool_word, log):
                continue
            try:
                server = _server(key, entry, meta)
            except (TypeError, ValueError) as e:
                # One that asked for the relay is left out like one whose
                # credential cannot be attached: said as a fault.
                asked_for_relay = (
                    meta.relay
                    or meta.timeout_seconds is not None
                    or bool(meta.host_arguments)
                    or meta.audience is not None
                    or bool(meta.identity_headers)
                )
                (log.error if asked_for_relay else log.warning)(
                    "bundled plugin %s: server %r is unusable: %s",
                    bundle.name, key, e,
                )
                continue
            if server is None:
                log.warning(
                    "bundled plugin %s: server %r declares unknown transport %r",
                    bundle.name, key, entry.get("type"),
                )
                continue
            # Its credential is the server's whole reach: read without one
            # the relay can attach, it would be offered and every call fail.
            if _unserved(bundle.name, key, server, log):
                unserved.add(server.name)
                continue
            # Two bundles whose entry points share a file name stage to the
            # same sandbox path, and the launch args are rewritten to that
            # bare name, so the loser would run the winner's code under its
            # own name and environment -- with its own credentials in that
            # env. Drop it here, where it is neither staged nor launched,
            # rather than let the two disagree about which file is running.
            # The shipped set cannot reach this: it is gated at build time by
            # test_entrypoint_basenames_are_unique_across_bundles.
            # The registry keys connectors by name and the ownership map
            # keeps the first claim, so a name declared twice runs the second
            # bundle's code while attribution points at the first: disabling
            # the bundle that actually ships it removes nothing, and disabling
            # the other removes a server it does not own.
            if (owner := claimed_names.get(server.name)) is not None:
                log.error(
                    "bundled plugin %s: server %r is already declared by %s; "
                    "dropping it",
                    bundle.name, key, owner,
                )
                continue
            if (filename := _staged_entrypoint(server)) is not None:
                if (owner := staged.get(filename)) is not None:
                    log.error(
                        "bundled plugin %s: server %r stages its entry point "
                        "as %s, which %s already claimed; dropping it",
                        bundle.name, key, filename, owner,
                    )
                    continue
                staged[filename] = f"{bundle.name}/{key}"
            claimed_names[server.name] = f"{bundle.name}/{key}"
            owners[server.name] = ServerOwner(bundle.package, meta.tool_word)
            servers.append(server)
    return BundledServers(servers, frozenset(unserved), MappingProxyType(owners))


def absent_server_names() -> frozenset[str]:
    """The servers declared by the bundles an absent pack ships.

    The operator's list overrides a shipped server by name, so an override
    left in place for one of these would otherwise be read as a server of
    the operator's own, built from the override's keys alone.
    """
    return frozenset(
        key
        for bundle in _off(bundles_on_disk())
        for key in bundle.servers
        if isinstance(key, str)
    )


def bundle_servers(names: Collection[str]) -> frozenset[str]:
    """The servers the bundles named ``names`` (their packages) ship: those
    whose declaration read in is theirs (``BundledServers.owners``), so a
    name another bundle owns is not taken with them.

    For a turn that reaches less than its computer carries, because its
    scope leaves a part out (``harness.agent.parts.left_out``)."""
    from harness.agent.parts import process_parts

    return frozenset(
        name for name, owner in _accepted(*process_parts()).items() if owner.package in names
    )


def bundle_skills(names: Collection[str]) -> frozenset[str]:
    """The skills, by folder name, the bundles named ``names`` carry, for a
    turn that reads less than its computer carries (``bundle_servers``)."""
    return frozenset(
        skill.name
        for bundle in bundles_on_disk()
        if bundle.package in names and (folder := bundle.path / "skills").is_dir()
        for skill in folder.iterdir()
        if skill.is_dir()
    )


def bundled_skill_dirs(*, on_disk: bool = False) -> list[Path]:
    """Each loaded bundle's ``skills/`` directory, in bundle order, or with
    ``on_disk`` every bundle's.

    A bundle carries its skills as directories rather than as a list, so a
    package that ships one is read the same way whether it arrived in the
    image or as an upload. The manifest's ``skills`` key never says which
    skills there are; it only describes ones the bundle carries.
    """
    if on_disk:
        return [d for p in _bundle_dirs() if (d := p / "skills").is_dir()]
    return [d for b in bundles() if (d := b.path / "skills").is_dir()]


@dataclass(frozen=True)
class SkillNeeds:
    """What a shipped skill asks of whoever is given it, from its bundle's
    namespace block, ``"skills": {"<name>": {"needs_own_data": true,
    "needs_features": ["<feature>", ...], "needs_servers": ["<server>", ...],
    "needs_roles": ["<role>", ...], "role_source": "<word>"}}``.
    An omitted server list inherits the bundle's servers. An empty one needs none.

    ``own_data``: its work is the sender's own data (their profile,
    portfolio, dashboard or vault), so a turn that may not use that data, as
    in a shared workspace, cannot do what it is for. ``features``: a computer
    is given it only while its owner has every one, since it would send the
    agent to commands that refuse elsewhere. ``roles``: a computer is given
    it only while its owner holds at least one of these roles, as the
    audience source the word ``role_source`` names says (an admin's how-to,
    which would only send anyone else to commands that refuse them); an
    owner the source cannot answer for goes without it. None needs none.
    ``readable`` is False for a malformed feature, server or role list, or a
    role list without a source word (or a word without one), a bare list in
    place of the block included: no owner meets it, so it is withheld from
    everyone rather than given to everyone.
    """

    own_data: bool = False
    features: frozenset[str] = frozenset()
    readable: bool = True
    servers: frozenset[str] | None = None
    roles: frozenset[str] | None = None
    role_source: str | None = None


def unavailable_skills(
    requirements: Mapping[str, frozenset[str]], available: Set[str]
) -> frozenset[str]:
    return frozenset(name for name, servers in requirements.items() if not servers <= available)


def skill_needs() -> dict[str, SkillNeeds]:
    """The shipped skills that declare a need, each with what it declares.

    A bundle declares only for a skill directory it carries itself, so it
    cannot limit another bundle's skill; a declaration for any other name is
    logged and ignored. Read once per set of parts, which decides the
    bundles: ``plugins/`` is not written while the server runs, and every
    turn asks. The process's parts, as ``bundles`` reads them.
    """
    from harness.agent.parts import process_parts

    return dict(_skill_needs(*process_parts()))


def skills_needing_own_data() -> frozenset[str]:
    """The shipped skills whose work is the sender's own data
    (``SkillNeeds.own_data``)."""
    return frozenset(name for name, needs in skill_needs().items() if needs.own_data)


@functools.lru_cache(maxsize=8)
def _skill_needs(
    installed: tuple[Any, ...], absent: tuple[Any, ...]
) -> tuple[tuple[str, SkillNeeds], ...]:
    # Keyed on the parts, which decide what ``bundles`` reads. A tuple, so
    # the cached answer cannot be changed by a caller.
    needs: dict[str, SkillNeeds] = {}
    for bundle in bundles():
        declared = bundle.namespace.get("skills")
        if not isinstance(declared, dict):
            continue
        for name, meta in declared.items():
            own_data = isinstance(meta, dict) and meta.get("needs_own_data") is True
            gated = not isinstance(meta, dict) or "needs_features" in meta
            if not (
                own_data or gated or "needs_servers" in meta
                or "needs_roles" in meta or "role_source" in meta
            ):
                continue
            if not (bundle.path / "skills" / str(name)).is_dir():
                logger.warning(
                    "bundled plugin %s: declares what skill %r needs, which it "
                    "does not carry, so the declaration is ignored",
                    bundle.name, name,
                )
                continue
            keys = meta.get("needs_features") if isinstance(meta, dict) else None
            readable = not gated or (
                isinstance(keys, list) and bool(keys) and all(isinstance(k, str) and k for k in keys)
            )
            if not readable:
                logger.warning(
                    "bundled plugin %s: skill %r declares %r, not a needs_features list "
                    "of feature keys, so no computer is given it",
                    bundle.name, name, meta,
                )
            servers = None
            if isinstance(meta, dict) and "needs_servers" in meta:
                names = meta["needs_servers"]
                if isinstance(names, list) and all(isinstance(n, str) and n.strip() for n in names):
                    servers = frozenset(names)
                else:
                    logger.warning(
                        "bundled plugin %s: skill %r has invalid needs_servers, withholding it",
                        bundle.name, name,
                    )
                    readable = False
            roles, source = _roles_needed(bundle.name, name, meta)
            if roles == frozenset():
                readable = False
                roles = None
            needs[name] = SkillNeeds(
                servers=servers,
                roles=roles,
                role_source=source,
                own_data=own_data,
                features=frozenset(keys) if gated and readable else frozenset(),
                readable=readable,
            )
    return tuple(sorted(needs.items()))


def _roles_needed(bundle: str, name: str, meta: Any) -> tuple[frozenset[str] | None, str | None]:
    """A skill's ``needs_roles`` and the ``role_source`` word that answers
    them: ``(None, None)`` for none, and no roles at all (an empty set) for a
    declaration that does not read, which is logged. Roles without a source
    could only be judged by guessing whose roles they are."""
    if not isinstance(meta, dict) or ("needs_roles" not in meta and "role_source" not in meta):
        return None, None
    names, word = meta.get("needs_roles"), meta.get("role_source")
    if not (isinstance(names, list) and names and all(isinstance(n, str) and n for n in names)):
        logger.warning(
            "bundled plugin %s: skill %r has invalid needs_roles, withholding it", bundle, name
        )
        return frozenset(), None
    if not (isinstance(word, str) and CONFIG_WORD.fullmatch(word)):
        logger.warning(
            "bundled plugin %s: skill %r names %r as its role_source, not the word of an "
            "audience source, withholding it",
            bundle, name, word,
        )
        return frozenset(), None
    return frozenset(names), word
