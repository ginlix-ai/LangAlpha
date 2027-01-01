"""What the server offers a pack.

A pack imports the server through these modules and no other path, so the
server can move or split the code behind a name and change only the seam's
import line, never a pack. Each module is one thing a pack does (keep its
rows, serve its routes, add a wakeup kind) and re-exports the server's own
names for it. The modules are small because the server calls some of a
pack's functions for a pack that does not run, and those must import little
beyond the types they name.

A name belongs here only if a pack with nothing to do with markets could
want it. Code a product area still keeps in the base, and names shaped by
one product area, stay off it: putting them here would make them contract.
``tests/unit/test_layer_boundaries.py`` counts every other import a pack
makes of the base, so the count can only fall, and holds a pack outside
``src`` to this surface alone.

The server itself never imports this package; it is for packs.
"""

#: The server's surface for packs, as module names. Strings, so reading the
#: list imports nothing.
PUBLIC_MODULES: tuple[str, ...] = (
    "src.server.pack_api.activity",  # writing the pack's lines of the activity block
    "src.server.pack_api.alerts",  # the alerts a pack's watchers leave in the outbox
    "src.server.pack_api.anchors",  # wording a comment's anchor of the pack's own kind
    "src.server.pack_api.cache",  # the shared cache
    "src.server.pack_api.chat",  # what a pack adds to a chat turn from its request
    "src.server.pack_api.clock",  # times said on a user's clock
    "src.server.pack_api.commands",  # taking what a handed-off command left in its outbox
    "src.server.pack_api.connectors",  # a family of connector the pack governs
    "src.server.pack_api.db",  # connections, locks and safe parameters
    "src.server.pack_api.feed",  # the pack's own events on a user's feed
    "src.server.pack_api.files",  # copies of a user's files the pack keeps beside its rows
    "src.server.pack_api.home_fold",  # the pack's tables when a former Home folds into Home
    "src.server.pack_api.http",  # what a pack's routes depend on
    "src.server.pack_api.mcp",  # a workspace's resolved MCP state
    "src.server.pack_api.mcp_catalog",  # a user's MCP catalog rows
    "src.server.pack_api.migrations",  # the migration runner's lock, for a pack's own command
    "src.server.pack_api.outbox_jobs",  # the pack's own jobs on the hook outbox
    "src.server.pack_api.pending_work",  # work the pack keeps waiting on something removable
    "src.server.pack_api.relay",  # refusing a governed call at the egress relay, credential kinds
    "src.server.pack_api.runtime",  # the handles one server process shares: the store, one-shot model calls
    "src.server.pack_api.user_data",  # what the pack keeps of a user, and its profile files
    "src.server.pack_api.users",  # the account of a person the pack signs in by a route of its own
    "src.server.pack_api.wakeup_firing",  # firing a wakeup and the notice it leaves
    "src.server.pack_api.wakeup_kinds",  # the handler a pack gives for each wakeup kind
    "src.server.pack_api.wakeup_listing",  # listing and cancelling a thread's wakeups
    "src.server.pack_api.wakeup_rows",  # reading and selecting rows of the wakeups table
    "src.server.pack_api.wakeup_setting",  # arming a wakeup a turn sets
    "src.server.pack_api.web",  # the web search and fetch tools
)

#: Modules outside this package that are part of the contract as they stand.
ALSO_PUBLIC: tuple[str, ...] = (
    "src.packs",  # the pack contract itself: Pack, ServerPart, HttpPart, TurnIds
    "src.config.features",  # how a pack declares the features it gates
)
