"""Packs: the product areas a deployment is built with.

A pack is one product area: its code in one folder here, or in a folder of
another root ``config.yaml``'s ``pack_roots`` names, and any plugin bundles it
ships under ``plugins/`` or its own folder's ``plugins/``. Its ``pack.py``
names what the area adds, and the code that assembles the system asks the
loaded packs for it rather than naming a product area itself. Which packs run
is the ``packs`` list in ``config.yaml``.

The server's own domains say what they add to the server with the same
``Pack`` and ``ServerPart``, each in a module of ``src/server/builtin/``, and
the server asks those parts and the packs' alike, so a feature's
``ServerPart`` is written the same in either place.

A pack's description is fixed for the life of the process and the same on
every worker. It is configuration, never something a request reads to learn
what is running.
"""

from __future__ import annotations

import importlib
import re
from collections.abc import Awaitable, Callable, Iterable, Mapping
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, NamedTuple

from src.config import pack_roots as roots
from src.config.core import get_infrastructure_config

if TYPE_CHECKING:
    from fastapi import APIRouter

    from harness.agent.parts import AgentPart
    from src.server.database.home_fold import PackFold
    from src.server.database.runs.alerts import OutboxAlert
    from src.server.handlers.chat.pack_context import ChatTurnContext
    from src.server.services.artifacts.anchors import AnchorRenderer
    from src.server.services.commands.outbox import CommandOutboxTaker
    from src.server.services.connector_families import ConnectorFamily
    from src.server.services.egress.builtin_parts import (
        ArgumentSource,
        AudienceSource,
        CallerValue,
        CredentialKind,
    )
    from src.server.services.mcp_config import ResolvedMCP
    from src.server.services.pending_work import PendingWork
    from src.server.services.user_data_parts import UserData
    from src.tools.wakeups.kinds import WakeupKind


#: The version of what a pack may rely on (``src/packs/CONTRACT.txt``), raised
#: by a change that removes or alters a line of that catalog.
CONTRACT_VERSION = 9


class PackError(RuntimeError):
    """A pack named in ``config.yaml`` cannot be loaded as written."""


_STORED_NAME = re.compile(r"[a-z][a-z0-9_]*")


def _is_pack_name(name: str) -> bool:
    """Whether ``name`` can name a pack.

    The web build selects packs by the same rule, so a name loads on both
    sides or on neither; ``base`` is the owner the web's merge errors give
    the app's own entries, ``runtime`` names the server's own agent part,
    and ``general`` and ``all`` name the agent profiles a bot runs with that
    are not one pack's (``src.server.services.agent_profiles``).
    """
    return bool(_STORED_NAME.fullmatch(name)) and name not in (
        "base", "runtime", "general", "all"
    )


def stored_name_problem(name: str, width: int) -> str | None:
    """Why a kind a pack declares cannot be stored, or None.

    A kind is spliced into SQL and written to a column of ``width``
    characters, whose check constraint, for a wakeup kind and a trigger type,
    admits only a lower-case identifier, so one that breaks either stops the
    start rather than the first write. The words follow the kind's name in
    the caller's message.
    """
    if not _STORED_NAME.fullmatch(name):
        return "which is not an identifier in lower case"
    if len(name) > width:
        return f"which is longer than the {width} characters its column holds"
    return None


# A part is built by keyword alone, so a field added to one moves no other
# and a pack written before it still builds.
@dataclass(frozen=True, kw_only=True)
class HttpPart:
    """The routes a part serves.

    ``routers`` are included in the order given, a pack's after the server's
    own parts', so a pack's route never answers a request one of those
    matches.
    ``gzip_exempt_prefixes`` are path prefixes whose responses GZip leaves as
    they are.
    """

    routers: tuple[APIRouter, ...] = ()
    gzip_exempt_prefixes: tuple[str, ...] = ()


@dataclass(frozen=True)
class TurnIds:
    """The ids that name one turn, from which a pack makes its turn inputs."""

    user_id: str | None
    workspace_id: str
    thread_id: str
    run_id: str
    turn_index: int
    #: The workspace whose folder the turn works in, where that is not its
    #: own: Home's stand-in.
    runs_in: str | None = None


@dataclass(frozen=True, kw_only=True)
class ServerPart:
    """What a pack, or one of the server's own domains, adds to the server
    process. The fields below say a pack; one of the server's own parts may
    set any of them but ``turn_inputs``, ``auth_providers`` and ``tables``, and the server reads
    its parts first, in ``src.server.builtin.BUILTIN`` order. Where no two
    packs may declare one name, a pack and one of the server's parts may not
    either.

    Every field holds functions or names, so reading one imports nothing:
    the drain can ask for ``turn_starters`` without the pack's routes being
    built.

    ``http`` returns the part's routes; the server calls it once, where it
    includes every part's, its own parts' first.

    ``boot_checks`` run before the server opens anything, and one that raises
    stops the boot. ``outbox_executors`` are the pack's
    ``register_outbox_executors`` functions, called before the outbox drainer
    starts; a job whose kind no executor claims fails each attempt until it
    is dead.

    ``services`` is the part's background work, each a context manager that
    starts it on entry and stops it on exit, entered in the order given. The
    server's own parts' are entered with the server's other background work
    and exited in reverse with it. A pack's are entered once the server's own
    run; at shutdown the server first drains its turns, then exits the packs'
    in reverse, then stops its own, so a pack's service may rely on any of
    the server's but the loops that start turns.

    ``turn_starters`` names each loop of the pack's that can start a turn,
    with the function that stops it. A server draining for a restart stops
    them with its own, so no turn starts on a process about to exit; the
    drain can come before shutdown, so a service that starts turns is named
    here as well as stopped by its own exit.

    ``turn_inputs`` makes what the pack's agent part needs for one turn that
    only the server can make, from the turn's ids. The value is handed to the
    agent part of the same name as it is, which alone knows what it is; None
    means there is nothing to hand over for that turn. A pack's agent part
    carries the pack's name, so the value reaches it. Only a pack's is asked:
    the server reads its own agent part's with the build's other inputs
    (``AgentInputs.read``), for a call between turns as for a turn.

    ``wakeup_kinds`` and ``automation_triggers`` name the kinds of wakeup and
    the automation trigger types the pack's services fire, so a kind is
    offered only where something will fire it. No two packs on disk declare
    one name, whether or not they run.

    ``wakeup_handlers`` returns a handler for each of the pack's wakeup
    kinds, by name (``src.tools.wakeups.kinds``): how the generic code sweeps,
    lists and cancels that kind's rows. Like ``connector_families`` it is
    called for a pack on disk that does not run, whose rows still list and
    cancel, so the function imports nothing but the handlers' types. A pack
    with wakeup kinds gives one for each of them and no other.

    ``connector_families`` returns the families of connector the pack
    governs, each known by the hosts its members answer at
    (``src.server.services.connector_families``). The server also calls it
    for a pack on disk it does not run, only to recognise that pack's hosts
    and refuse them, so the function imports nothing but what names the
    hosts. No two packs on disk declare one family name.

    ``credential_kinds`` returns the credential kinds the pack defines, by
    the word an operator's MCP server names in its ``auth``
    (``src.server.services.egress.builtin_parts``): the credential the egress
    relay attaches for the caller to every call to such a server. A server
    in the operator's config whose ``auth`` names a word no running part
    declares stops the config load, and one an absent pack declares is
    refused as that pack's. Like ``connector_families`` it is called for a
    pack on disk that does not run, only to recognise its words, so the
    function imports nothing but the kinds' definitions, and a kind's own
    functions import its readers where they run. No two parts on disk
    declare one word, none declares ``data_token``, the computer's own data
    token, no kind sets a header the relay keeps for itself, ``refused``
    and ``invalidate`` come together or not at all, and none that is not
    ``per_person`` sets them. What each of a kind's functions is asked and
    may answer is on ``CredentialKind``.

    ``argument_sources`` returns the argument sources the pack defines, by
    the word an operator's MCP server names for a parameter in its
    ``host_arguments``: what the egress relay writes into that parameter of
    every call, for the caller, while discovery hides it from every schema
    the model reads. It is read like ``credential_kinds``, from packs on disk
    that do not run too, with the same rules for a word; a source names the
    parameters it fills, and a server naming it names exactly those. What
    ``fill`` is asked and may answer is on ``ArgumentSource``.

    ``audience_sources`` returns the audience sources the pack defines, by
    the word an operator's MCP server names as its ``audience``'s
    ``role_source``: which roles a user holds, so the server is offered only
    to holders of the roles the audience lists (and the users it lists by
    id), and the egress relay refuses everyone else's calls to it. It is read
    like ``credential_kinds``, from packs on disk that do not run too, with
    the same rules for a word. What ``roles`` is asked and may answer, how
    often, and what a pack writing roles owes, is on ``AudienceSource``.

    ``caller_values`` returns the caller values the pack defines, by the word
    an operator's MCP server names for a header in its ``identity_headers``:
    what the egress relay sends under that header with every request, for
    the caller, over every other header, so a vendor can tell who each call
    is for. The server's own MCP part declares ``user_id``. It is read like
    ``credential_kinds``, from packs on disk that do not run too, with the
    same rules for a word. What ``value`` is asked and may answer, and what
    a failed read does, is on ``CallerValue``.

    ``outbox_alerts`` returns the pack's alerts in the hook outbox, by hook
    type (``src.server.database.runs.alerts``): the notices its watchers owe
    a thread, which a live turn takes in and an executor that cannot wake the
    thread holds for its next turn rather than dead-lettering. It is called
    for a pack on disk that does not run too, whose jobs keep an alert's
    lifecycle but are never made due or offered, so the function imports
    nothing a turn's offer needs. No pack declares a base hook type, and no
    two packs on disk one type.

    ``pending_work`` returns what the pack keeps waiting on something the
    server can take away (a thread, the turns a fork cuts, a connection), and
    is told when it goes, in the transaction that takes it
    (``src.server.services.pending_work``).

    ``turn_profile`` reads what the pack adds to the turn's user profile off
    the workspace's resolved MCP state, None for nothing. It is read with the
    resolve rather than at each turn, so the keys move only when a setting
    does; no two running packs may give one key.

    ``private_artifact_keys`` name the keys a pack stamps on a tool's
    artifact that are its owner's alone. A shared thread drops them, and a
    call whose artifact carries one is shown with no arguments and no answer
    (``src.server.services.share_redaction``). Every pack on disk counts,
    whether or not it runs, since its stamps stay in the threads it ran in;
    no two packs on disk declare one key.

    ``private_tools`` name the pack's tools whose every call is its owner's
    alone. A shared thread shows one with no arguments and no answer from its
    name, so a call lost before its answer carried a private key stays private
    too. Every pack on disk counts, as with the keys.

    ``settings_changed`` is told the names of the settings a save in the
    setup step changed, in the worker applying it, before the config is
    rebuilt from them, so the pack can drop what it built with the old
    values.

    ``automation_text`` words what an automation of a trigger type the pack
    declares waits on, for the save's report in place of its next run:
    called with the type and the stored trigger config, it returns the text,
    ``""`` for nothing to say, or None to leave the type to the server. Only
    the part that declares a type is asked about it.

    ``automation_saved`` returns the trigger config to store for one a user or
    the agent wrote, and ``automation_shown`` the one to show for one stored,
    so a part can keep beside a value what tells how to read it. Both are
    called with the type and the config, which may be malformed, and answer
    for a pack on disk that does not run too, since its automations still list.

    ``thread_cache_keys`` names the cache keys the pack keeps for one
    thread, which the server deletes with its own once the thread's delete
    has committed, so a thread id made again never finds them.

    ``command_outbox`` returns, by kind, what takes the records of that kind
    a handed-off command's job left in its outbox, which the command's
    finalize stores with its end (``src.server.services.commands.outbox``).
    The outbox is split by kind as the agent part's ``job_outbox`` splits a
    call's, and a taker given several kinds is staged once with all of them.
    A kind two packs on disk take is refused, whether or not they run. The
    command's row keeps one list of entries for its caption, drawn as chart
    layers, so only the staging of chartkit's chart-layer kind may give
    entries; another's are dropped, and its report says so.

    ``comment_anchors`` returns how the pack words a comment's anchor of
    each kind it owns, by kind (``src.server.services.artifacts.anchors``).
    It is called for a pack on disk that does not run too, since its
    comments keep their anchors, so the function imports nothing but the
    renderers. No pack words a base kind, and no two packs on disk one kind.

    ``chat_context`` reads what the pack adds to a chat turn from its request
    (``src.server.handlers.chat.pack_context``): the query row's metadata, a
    reminder on the user's message, and the environment of the turn's
    sandbox jobs; None for nothing. It raises where the request carries
    something of the pack's that does not hold. ``chat_context_keys`` names
    every metadata key and environment name it may add, and a key it adds
    without naming is dropped; no two packs on disk name one key.

    ``user_data`` answers for what the pack keeps of a user
    (``src.server.services.user_data_parts``): whether they keep anything
    yet, which completes onboarding, and the pack's section of the Chief of
    Staff's ``<activity>`` block.

    ``profile_files`` names the files the pack adds to the user's profile
    folder (``.agents/user/profile/``), which its ``user_data`` serves
    (``UserData.profile_files``). The names are plain, so a pack on disk that
    does not run still owns its own: the folder refuses them as that pack's
    rather than as names nothing declares
    (``src.server.services.profile_files``). No pack adds a base file, and no
    two packs on disk one name.

    ``mcp_row_fields`` reads what the pack adds to each of a user's MCP
    catalog rows, on the catalog read's own cursor
    (``src.server.database.mcp_servers``): one read per catalog read, whose
    keys every row of it carries. It shares the read's transaction where the
    reader holds one; a reader on autocommit runs it as a statement of its
    own, after the rows. No two running packs may give one key, nor a key
    the row already has.

    ``home_fold`` returns what the pack's tables do when a former Home folds
    into Home (``src.server.database.home_fold``): what runs before anything
    moves, the statements that move its rows, and the tables it leaves on the
    retired row. A running pack's runs in the fold's transaction; every pack
    on disk is asked for the tables it accounts for, since its tables are in
    the schema whether or not it runs.

    ``auth_providers`` names the sign-in provider the pack records on the
    accounts it writes (``users.auth_provider``, through
    ``src.server.pack_api.users``), as a pack that signs people in by a
    route of its own does when that route, not the sign-in server, holds
    the person's real address. Such an account keeps the email the pack
    gave it: the sign-in sync, which otherwise gives an account the signed
    token's address, leaves it alone, and only the pack changes it. The
    pack writes only an address it has verified, since members are found by
    it, and writes the account before it hands out a session, since a
    sign-in that finds no row writes one under the token's provider instead.
    Each name is the pack's own name, an underscore, and at least one more
    lower-case letter, digit or underscore (``<pack>_<word>``), 50
    characters at most, which keeps a pack out of every name that does not
    start with its own, and with them out of accounts it did not write; the
    server also refuses the name it records on a shared workspace's holder
    rows. A pack named so that a name the sign-in server issues takes that
    form is the operator's to avoid. Every pack on disk counts,
    whether or not it runs, since the name is in its rows: an account keeps
    its address while its pack is left out of ``packs``. Removing the pack
    from disk hands its accounts back to their sign-in: from the next one,
    each takes the token's address. No two packs on disk declare one name,
    and the server's own parts declare none.

    ``tables`` names the tables the pack's own migration chain owns, in its
    folder's ``migrations/versions``, which ``python -m src.packs.migrate``
    applies after the base's (``src/packs/MIGRATIONS.md``). A pack with a
    revision there names its tables and one without names none; no two packs
    on disk name one table. One of the server's own parts names none: its
    tables are the base chain's.
    """

    http: Callable[[], HttpPart] | None = None
    boot_checks: tuple[Callable[[], None], ...] = ()
    outbox_executors: tuple[Callable[[], None], ...] = ()
    services: tuple[Callable[[], AbstractAsyncContextManager[None]], ...] = ()
    turn_starters: tuple[tuple[str, Callable[[], Awaitable[None]]], ...] = ()
    turn_inputs: Callable[[TurnIds], Any] | None = None
    wakeup_kinds: tuple[str, ...] = ()
    wakeup_handlers: Callable[[], Mapping[str, WakeupKind]] | None = None
    automation_triggers: tuple[str, ...] = ()
    connector_families: Callable[[], tuple[ConnectorFamily, ...]] | None = None
    credential_kinds: Callable[[], Mapping[str, CredentialKind]] | None = None
    argument_sources: Callable[[], Mapping[str, ArgumentSource]] | None = None
    audience_sources: Callable[[], Mapping[str, AudienceSource]] | None = None
    caller_values: Callable[[], Mapping[str, CallerValue]] | None = None
    outbox_alerts: Callable[[], Mapping[str, OutboxAlert]] | None = None
    pending_work: Callable[[], PendingWork] | None = None
    turn_profile: Callable[[ResolvedMCP], Mapping[str, Any] | None] | None = None
    private_artifact_keys: tuple[str, ...] = ()
    private_tools: tuple[str, ...] = ()
    settings_changed: Callable[[frozenset[str]], Awaitable[None]] | None = None
    automation_text: Callable[[str, Any], str | None] | None = None
    automation_saved: Callable[[str, Any], Any] | None = None
    automation_shown: Callable[[str, Any], Any] | None = None
    thread_cache_keys: Callable[[str], tuple[str, ...]] | None = None
    command_outbox: Callable[[], Mapping[str, CommandOutboxTaker]] | None = None
    comment_anchors: Callable[[], Mapping[str, AnchorRenderer]] | None = None
    chat_context: Callable[[Any], ChatTurnContext | None] | None = None
    chat_context_keys: tuple[str, ...] = ()
    user_data: Callable[[], UserData] | None = None
    profile_files: tuple[str, ...] = ()
    mcp_row_fields: Callable[[Any, str], Awaitable[Mapping[str, Any]]] | None = None
    home_fold: Callable[[], PackFold] | None = None
    auth_providers: tuple[str, ...] = ()
    tables: tuple[str, ...] = ()


@dataclass(frozen=True, kw_only=True)
class Pack:
    """One product area, named after its folder in a pack root, or one of
    the server's own domains, named ``server.<module>`` after its module in
    ``src/server/builtin``: a pack's name has no dot, so the two never meet.

    A pack's parts hold functions and no code of the area itself, so loading
    one imports none of what it adds, and code with no server beside it can
    still read the pack list.
    """

    name: str
    server: ServerPart | None = None
    agent: AgentPart | None = None


def _load_pack(name: str, folder: Path) -> Pack:
    where = f"{roots.shown(folder)}/pack.py"
    pack = getattr(importlib.import_module(f"{__name__}.{name}.pack"), "PACK", None)
    if not isinstance(pack, Pack):
        raise PackError(f"{where} has no PACK that is a src.packs.Pack")
    if pack.name != name:
        raise PackError(f"{where} names its pack {pack.name!r}")
    # The server hands a pack's turn inputs to the agent part by the pack's
    # name, so a part named otherwise would be handed nothing.
    if pack.agent is not None and pack.agent.name != name:
        raise PackError(
            f"{where} names its agent part {pack.agent.name!r}; "
            f"a pack's agent part carries the pack's name"
        )
    # A pack's own bundles load only beside its agent part, which names them.
    if pack.agent is None and (folder / "plugins").is_dir():
        raise PackError(
            f"{roots.shown(folder)}/plugins holds the pack's bundles, and "
            f"{where} has no agent part to ship them"
        )
    _refuse_tables_without_chain(pack, folder, where)
    _refuse_foreign_providers(pack, where)
    return pack


#: The width of ``users.auth_provider``, where a provider name is stored.
_PROVIDER_WIDTH = 50


def _refuse_foreign_providers(pack: Pack, where: str) -> None:
    """A provider a pack declares is ``<pack>_<word>``: it keeps or writes
    the address of every account recorded under it, so a pack stays out of
    every name that does not start with its own (the server refuses its
    holder rows' name beside this, ``src.server.builtin.check_clashes``)."""
    if pack.server is None:
        return
    names = pack.server.auth_providers
    if not isinstance(names, tuple) or not all(isinstance(name, str) for name in names):
        raise PackError(
            f"{where} declares the sign-in providers {names!r}; ServerPart.auth_providers "
            f"is a tuple of names"
        )
    own = f"{pack.name}_"
    for name in names:
        problem = stored_name_problem(name, _PROVIDER_WIDTH)
        if problem is None and (not name.startswith(own) or name == own):
            problem = f"which is not {own}<word>, a name of the pack's own"
        if problem is not None:
            raise PackError(f"{where} declares the sign-in provider {name!r}, {problem}")


def _refuse_tables_without_chain(pack: Pack, folder: Path, where: str) -> None:
    """A pack's tables and its migration chain come together: tables with no
    chain are never created, and a chain with no tables named escapes the
    checks that hold it to its own tables."""
    from src.packs.migrate import revision_files

    tables = pack.server.tables if pack.server is not None else ()
    versions = folder / "migrations" / "versions"
    has_chain = bool(revision_files(versions))
    if has_chain and not tables:
        raise PackError(
            f"{roots.shown(versions)} holds the pack's migrations, and {where} "
            f"names no tables they own (ServerPart.tables)"
        )
    if tables and not has_chain:
        raise PackError(
            f"{where} names the tables {', '.join(tables)}, and the pack has no "
            f"revision in {roots.shown(versions)} to create them"
        )
    for table in tables:
        if not _STORED_NAME.fullmatch(table) or tables.count(table) > 1:
            raise PackError(
                f"{where} names the table {table!r}, which is not a distinct "
                f"identifier in lower case"
            )


def _folders() -> dict[str, Path]:
    """Each pack's folder, by name, across the roots in order."""
    found: dict[str, Path] = {}
    for root in roots.pack_roots():
        if not root.is_dir():
            raise PackError(
                f"config.yaml's pack_roots names {roots.shown(root)}, which is not a folder"
            )
        for path in sorted(root.glob("*/pack.py")):
            name = path.parent.name
            if not _is_pack_name(name):
                continue
            # Both would be imported as src.packs.<name>, so which one ran
            # would depend on the order of the roots.
            if name in found:
                raise PackError(
                    f"the pack {name!r} is in two roots: {roots.shown(found[name])} "
                    f"and {roots.shown(path.parent)}"
                )
            found[name] = path.parent
    return found


@cache
def available_packs() -> Mapping[str, Pack]:
    """Every pack on disk, by name: each folder with a ``pack.py`` under
    ``src/packs`` or another pack root, whether or not this deployment runs
    it.

    A pack under another root is imported as ``src.packs.<name>`` all the
    same, so its code and the server name it one way wherever it sits: the
    roots join this package's search path before any pack loads.
    """
    folders = _folders()
    for root in roots.pack_roots():
        if str(root) not in __path__ and root != Path(__file__).resolve().parent:
            __path__.append(str(root))
    return MappingProxyType(
        {name: _load_pack(name, folders[name]) for name in sorted(folders)}
    )


def get_packs() -> tuple[str, ...]:
    """The product areas this deployment runs, as pack folder names:
    ``config.yaml``'s ``packs`` list, read here rather than by the config
    model, which knows nothing of packs."""
    return packs_listed(get_infrastructure_config().model_extra or {})


def packs_listed(config: Mapping[str, Any]) -> tuple[str, ...]:
    """The ``packs`` list of a config mapping. Finance where it names none,
    so a config.yaml written before the key runs as it did."""
    named = config.get("packs", ["finance"])
    if not isinstance(named, list) or not all(isinstance(name, str) for name in named):
        raise PackError(f"config.yaml's packs is a list of pack names, not {named!r}")
    return tuple(named)


@cache
def load_packs() -> tuple[Pack, ...]:
    """The packs this deployment runs, in the order ``config.yaml`` lists them.

    Read once: a list edited while the process runs takes effect at restart,
    since what the packs added is already wired in.
    """
    names = get_packs()
    for name in names:
        if not _is_pack_name(name):
            raise PackError(
                f"config.yaml lists the pack {name!r}; a pack is named after "
                f"its folder in a pack root, in lower-case letters, digits and "
                f"underscores, starting with a letter, and is not 'base', 'runtime', "
                f"'general' or 'all'"
            )
        if names.count(name) > 1:
            raise PackError(f"config.yaml lists the pack {name!r} twice")
    on_disk = available_packs()
    for name in names:
        if name not in on_disk:
            raise PackError(
                f"config.yaml lists the pack {name!r}, and there is no "
                + " or ".join(
                    f"{roots.shown(root)}/{name}/pack.py" for root in roots.pack_roots()
                )
            )
    loaded = tuple(on_disk[name] for name in names)
    refuse_clashes(lambda field: _declared(field, loaded))
    return loaded


#: The fields whose every value one part alone may declare, with the words a
#: refusal names a value by. A kind's rows are fired by the one part that
#: declares it, so two declaring it would fire each row twice. An artifact
#: key is one part's stamp, so two declaring it would each read the other's
#: stamps as their own. A chat context key would carry whichever part wrote
#: it last. A table is created and changed by one chain alone. An account's
#: provider says which part keeps its address. Packs that do not run count
#: too, so turning one on never decides who owns a name.
_ONE_OWNER: tuple[tuple[str, str], ...] = (
    ("wakeup_kinds", "wakeup kind"),
    ("automation_triggers", "automation trigger type"),
    ("private_artifact_keys", "private artifact key"),
    ("chat_context_keys", "chat context key"),
    ("auth_providers", "sign-in provider"),
    ("tables", "table"),
)


def refuse_clashes(declared_as: Callable[[str], Declared]) -> None:
    """Refuses a name two parts declare, over what ``declared_as`` says each
    field is set to."""
    for field, what in _ONE_OWNER:
        owner: dict[str, str] = {}
        for name, values in declared_as(field).all:
            for value in values:
                if value in owner:
                    raise PackError(
                        f"{owner_words(owner[value], name)} both declare the {what} {value!r}"
                    )
                owner[value] = name


def owner_words(*names: str) -> str:
    """How a message names the parts ``names``: ``the pack 'x'``, ``the packs
    'x' and 'y'``, or ``the part 'server.x'`` for one of the server's own,
    whose names alone have a dot (``Pack``)."""
    kinds = {"part" if "." in name else "pack" for name in names}
    if len(kinds) > 1:
        return " and ".join(owner_words(name) for name in names)
    plural = "s" if len(names) > 1 else ""
    return f"the {kinds.pop()}{plural} " + " and ".join(repr(name) for name in names)


class Declared(NamedTuple):
    """One ``ServerPart`` field as the server's own parts and the packs on
    disk set it, each value with its part's name: in ``running`` the
    server's own parts' in their order, then the running packs' in the order
    ``config.yaml`` lists them; in ``absent`` the other packs' by name. A
    part that leaves the field unset, None or empty, is left out."""

    running: tuple[tuple[str, Any], ...]
    absent: tuple[tuple[str, Any], ...]

    @property
    def all(self) -> tuple[tuple[str, Any], ...]:
        return (*self.running, *self.absent)


def _set_by(packs: Iterable[Pack], field: str) -> tuple[tuple[str, Any], ...]:
    return tuple(
        (pack.name, value)
        for pack in packs
        if pack.server is not None
        and (value := getattr(pack.server, field)) is not None
        and value != ()
    )


def _builtin() -> tuple[Pack, ...]:
    """The server's own parts, read only where a field is asked of the parts,
    so loading or reading a pack imports none of the server."""
    from src.server.builtin import BUILTIN

    return BUILTIN


def _declared(field: str, loaded: tuple[Pack, ...]) -> Declared:
    running = {pack.name for pack in loaded}
    return Declared(
        running=_set_by(loaded, field),
        absent=_set_by(
            (pack for name, pack in available_packs().items() if name not in running),
            field,
        ),
    )


def declared(field: str) -> Declared:
    """What the server's own parts, the running packs and the packs on disk
    that do not run set ``field`` of their ``ServerPart`` to.

    A name a pack that does not run declares is still that pack's: the
    server refuses it rather than treat it as one nothing declares.
    """
    packs = _declared(field, load_packs())
    return Declared(running=(*_set_by(_builtin(), field), *packs.running), absent=packs.absent)


def agent_parts() -> tuple[AgentPart, ...]:
    """What the loaded packs add to an agent, in pack order.

    A process that builds agents installs these where it starts
    (``harness.agent.parts.install``); one that does not builds the agent
    with no product area in it.
    """
    return tuple(pack.agent for pack in load_packs() if pack.agent is not None)


def absent_agent_parts() -> tuple[AgentPart, ...]:
    """What the packs on disk this deployment does not run would add to an
    agent, which a process installs beside its own parts so the agent can
    tell a name one of them defines from a name nothing defines
    (``harness.agent.parts.install``)."""
    running = {pack.name for pack in load_packs()}
    return tuple(
        pack.agent
        for name, pack in available_packs().items()
        if name not in running and pack.agent is not None
    )


def wakeup_kinds() -> tuple[str, ...]:
    """The kinds of wakeup the server's own parts and the loaded packs fire,
    in part order."""
    return tuple(kind for _, kinds in declared("wakeup_kinds").running for kind in kinds)


def automation_triggers() -> tuple[str, ...]:
    """The automation trigger types the server's own parts and the loaded
    packs fire, in part order."""
    return tuple(
        kind for _, kinds in declared("automation_triggers").running for kind in kinds
    )


def private_artifact_keys() -> frozenset[str]:
    """The artifact keys a share drops: every pack's on disk, running or
    not, since a pack turned off leaves its stamps in the threads it ran in."""
    return frozenset(
        key for _, keys in declared("private_artifact_keys").all for key in keys
    )


def private_tools() -> frozenset[str]:
    """The tools a share shows by name alone, every pack's on disk, as
    ``private_artifact_keys`` are."""
    return frozenset(name for _, names in declared("private_tools").all for name in names)


def pack_tables() -> Mapping[str, tuple[str, ...]]:
    """The tables each pack's migration chain owns, by pack: every pack on
    disk, running or not, since a pack's chain runs whether or not it does.
    The server's own parts own none (``src.server.builtin.check_clashes``)."""
    return MappingProxyType(dict(_declared("tables", load_packs()).all))


async def settings_changed(changed: frozenset[str]) -> None:
    """Tells the server's own parts and the running packs, in part order, the
    settings a save changed."""
    for _, tell in declared("settings_changed").running:
        await tell(changed)


def automation_text(trigger_type: str, trigger_config: Any) -> str | None:
    """What an automation of ``trigger_type`` waits on, in the words of the
    server's own part or the running pack that declares the type; None when
    none does or it leaves the type to the server."""
    for pack in (*_builtin(), *load_packs()):
        if pack.server is None or trigger_type not in pack.server.automation_triggers:
            continue
        word = pack.server.automation_text
        return None if word is None else word(trigger_type, trigger_config)
    return None


def _trigger_part(trigger_type: str | None) -> ServerPart | None:
    """The server's own part, or that of the pack on disk, running or not,
    which declares the trigger type."""
    for pack in (*_builtin(), *available_packs().values()):
        if pack.server is not None and trigger_type in pack.server.automation_triggers:
            return pack.server
    return None


def automation_saved(trigger_type: str, trigger_config: Any) -> Any:
    """The trigger config to store for one just written."""
    part = _trigger_part(trigger_type)
    if part is None or part.automation_saved is None:
        return trigger_config
    return part.automation_saved(trigger_type, trigger_config)


def automation_shown(trigger_type: str | None, trigger_config: Any) -> Any:
    """A stored trigger config as its part shows it."""
    part = _trigger_part(trigger_type)
    if part is None or part.automation_shown is None:
        return trigger_config
    return part.automation_shown(trigger_type, trigger_config)


def thread_cache_keys(thread_id: str) -> tuple[str, ...]:
    """The cache keys the server's own parts and the running packs keep for
    the thread, in part order."""
    return tuple(
        key for _, keys_of in declared("thread_cache_keys").running for key in keys_of(thread_id)
    )


def turn_inputs(ids: TurnIds) -> dict[str, Any]:
    """What the loaded packs make for the turn ``ids`` names, by pack name:
    the agent build's ``part_inputs``."""
    inputs: dict[str, Any] = {}
    for pack in load_packs():
        if pack.server is None or pack.server.turn_inputs is None:
            continue
        value = pack.server.turn_inputs(ids)
        if value is not None:
            inputs[pack.name] = value
    return inputs
