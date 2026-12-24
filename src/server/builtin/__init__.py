"""The server's own domains, each declaring what it adds to the server as a
pack does (``src.packs.ServerPart``), in a module of its own.

A domain's module is where its routers, outbox executors, background
services and turn starters are named, and the server asks these parts and
the packs' alike. Reading one imports nothing it names: every field holds
functions that import when called. Each part is named ``server.<module>``,
which no pack's name can be, so a domain added here never takes a name a
pack already has.
"""

from __future__ import annotations

import src.packs as packs
from src.packs import Pack, ServerPart
from src.server.builtin import (
    artifacts,
    attachments,
    automations,
    bots,
    browser,
    claude_code,
    cli,
    commands,
    computers,
    drive,
    files,
    health,
    mcp,
    memory,
    models,
    org,
    plugins,
    report_back,
    runs,
    search,
    setup,
    shared_workspaces,
    shares,
    skills,
    threads,
    users,
    wakeups,
    workflows,
    workspaces,
)

#: The server's own parts in boot order: their routers are included, their
#: services entered and their turn starters stopped in this order, and their
#: services exited in reverse. The domains with services come first, ordered
#: by them: the stream sweep, then the wake listener, so every service
#: started after the listener stops before it and nothing still publishes
#: into it once it has gone. ``runs`` precedes ``automations``, so a drain stops the outbox
#: drainer before the scheduler. The rest follow in no order a request can
#: tell, since none of their routes matches a request another part's route
#: answers.
BUILTIN: tuple[Pack, ...] = (
    runs.PACK,
    report_back.PACK,
    health.PACK,
    mcp.PACK,
    cli.PACK,
    computers.PACK,
    files.PACK,
    attachments.PACK,
    commands.PACK,
    search.PACK,
    workspaces.PACK,
    setup.PACK,
    threads.PACK,
    browser.PACK,
    artifacts.PACK,
    users.PACK,
    claude_code.PACK,
    models.PACK,
    automations.PACK,
    org.PACK,
    drive.PACK,
    shared_workspaces.PACK,
    shares.PACK,
    skills.PACK,
    memory.PACK,
    bots.PACK,
    workflows.PACK,
    plugins.PACK,
    wakeups.PACK,
)


def server_parts() -> tuple[ServerPart, ...]:
    """What the server's own domains add to the server, in ``BUILTIN`` order."""
    return tuple(part.server for part in BUILTIN if part.server is not None)


def check_clashes() -> None:
    """Refuses a name two parts declare, the server's own or the packs' on
    disk, as ``src.packs.load_packs`` refuses one two packs declare. Called
    wherever a process puts its parts together, so a clash stops it before
    anything runs; it only reads what the parts declare, so a second call
    costs little and finds what the first did.

    One of these parts naming ``tables`` is refused too: its tables are the
    base chain's, and only a pack's are held to a chain of their own. So is
    one naming ``auth_providers``: a provider is a pack's, named after it.
    A pack's provider that is the one the base records on a shared
    workspace's holder rows is refused, since the pack's writes would reach
    those rows; the pack-name rule alone lets a pack named ``shared``
    declare it.
    The credential kinds, argument sources, audience sources and caller
    values are read here as well, so a word two parts declare stops the
    process before its MCP config names one, and so are the command outbox
    kinds the running packs take."""
    from src.server.database.shared_workspaces import HOLDER_AUTH_PROVIDER
    from src.server.services.commands import outbox
    from src.server.services.egress import builtin_parts

    for part in BUILTIN:
        if part.server is not None and part.server.tables:
            raise packs.PackError(
                f"the part {part.name!r} names the tables {', '.join(part.server.tables)}; "
                f"the server's own tables are the base migration chain's, and "
                f"ServerPart.tables is a pack's"
            )
        if part.server is not None and part.server.auth_providers:
            raise packs.PackError(
                f"the part {part.name!r} declares sign-in providers; "
                f"ServerPart.auth_providers is a pack's, each name <pack>_<word>"
            )
    packs.refuse_clashes(packs.declared)
    for owner, names in packs.declared("auth_providers").all:
        if HOLDER_AUTH_PROVIDER in names:
            raise packs.PackError(
                f"{packs.owner_words(owner)} declares the sign-in provider "
                f"{HOLDER_AUTH_PROVIDER!r}, which the base records on a shared "
                f"workspace's holder rows"
            )
    builtin_parts.registry()
    builtin_parts.source_registry()
    builtin_parts.audience_registry()
    builtin_parts.value_registry()
    outbox.kind_takers()
