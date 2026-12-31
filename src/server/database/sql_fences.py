"""Status fences, the computers column list, and the derivations that must match them.

Nothing here imports the project, so an operator script can hold exactly the
predicates the app writes without reaching ``src.config``, whose ``load_dotenv()``
would retarget a mutating job at whatever ``.env`` is on disk.
"""

from __future__ import annotations

import hashlib
from typing import NewType

# Share the bind fence across entry points. A whitelist could reject future
# transitional states and make losing binders destroy valid provisions.
FENCE_BINDABLE = "status NOT IN ('deleted', 'stopping', 'stopped')"

# Tombstones retain provider_ref; prevent a racing reaper from reviving a billed machine.
FENCE_NOT_DELETED = "status <> 'deleted'"

# How many starts in a row have failed on the computer row ``c``, as its kept
# failure counts them (``update_computer_status``): 0 with none kept, 1 for
# one kept without a count, as a failure held by a writer that starts nothing.
START_FAILURES_SQL = (
    "(CASE WHEN c.start_failure IS NULL THEN 0"
    " WHEN jsonb_typeof(c.start_failure->'failures') = 'number'"
    " THEN LEAST(GREATEST((c.start_failure->>'failures')::numeric, 1), 10000)::int"
    " ELSE 1 END)"
)

# The id a start claim stamps on the computer's row
# (``try_claim_computer_for_start``), which only the start that took it holds.
StartClaim = NewType("StartClaim", str)


def start_claim_fence(alias: str = "") -> str:
    """Whether the row is still the 'starting' of the start holding
    ``%(start_claim)s``. Every write a start makes on its own claim matches on
    this, so a start the stuck-start reaper took over cannot move, renew or
    bind into the start that claimed the row after it."""
    c = f"{alias}." if alias else ""
    return f"{c}status = 'starting' AND {c}start_claim_id = %(start_claim)s::uuid"


# A user's Home has no computer until its first start or turn, and then takes
# its computer's status like any workspace on it. Until then a machine-scoped
# write must not reach it and overwrite the 'unbound' marker.
FENCE_LIVE_WORKSPACE = "status NOT IN ('deleted', 'unbound')"


def _takes_workspaces(c: str) -> str:
    return (
        f"({c}is_primary OR NOT COALESCE({c}config, '{{}}'::jsonb)"
        " @> '{\"retire_when_empty\": true}'::jsonb)"
    )


# A computer whose retirement is being decided takes no workspace: the decision
# reads it empty, and its tombstone would take a newcomer down with it. The
# marker goes on before that read and the row lock orders the two, so a
# workspace either lands first and is counted, or meets the marker here. A
# primary is never retired, so the marker a workspace delete writes on one
# before reading the flag refuses nothing.
FENCE_TAKES_WORKSPACES = _takes_workspaces("")


def takes_a_workspace_sql(alias: str = "") -> str:
    """Whether computer row ``alias`` can take a workspace now: live, not
    failed, not being retired (``FENCE_TAKES_WORKSPACES``), and past its
    first build, before which it has no sandbox to hold a folder."""
    c = f"{alias}." if alias else ""
    return (
        f"({c}{FENCE_NOT_DELETED} AND {_takes_workspaces(c)} AND {c}status <> 'error'"
        f" AND ({c}provider_ref IS NOT NULL OR {c}status NOT IN ('creating', 'starting')))"
    )


# A listing of the user's workspaces leaves Home out by its id, since bound it
# reads its computer's status, and leaves out by status an unbound former Home
# at another id, which an account merge leaves until the fold. The caller binds
# ``home_id``.
EXCLUDE_HOME = "status <> 'unbound' AND workspace_id <> %(home_id)s"

# The worker running a spec change stamps heartbeat_at on its record every
# SPEC_CHANGE_HEARTBEAT_SECONDS. A record still in progress with no stamp for
# SPEC_CHANGE_STALE_SECONDS has lost its worker (a crash never runs the
# settle), so readers report it interrupted and a new request may take the
# row over. The window is a few missed heartbeats, not the length of a change:
# a multi-GB backup and restore runs for as long as it needs while its worker
# keeps reporting in.
SPEC_CHANGE_HEARTBEAT_SECONDS = 30
SPEC_CHANGE_STALE_SECONDS = 3 * 60


def spec_change_stale(qualifier: str = "") -> str:
    """Whether the row's spec change is in progress past the stale window.

    Evaluated on the database clock so the API's reading and the claim's
    takeover decision can never disagree about which side of it a row is on.
    A record written before heartbeats existed is aged from its start.
    """
    col = f"{qualifier}spec_change"
    return (
        f"COALESCE({col}->>'state' = 'in_progress'"
        f" AND COALESCE({col}->>'heartbeat_at', {col}->>'started_at')::timestamptz"
        f" < NOW() - make_interval(secs => {SPEC_CHANGE_STALE_SECONDS}), FALSE)"
    )


# A workspace being moved to another computer starts no turn until the move is
# done. The runner stamps heartbeat_at every MOVE_HEARTBEAT_SECONDS; one gone
# quiet for MOVE_STALE_SECONDS lost its worker. Before its folder was set
# aside nothing had changed, so a stale move stops fencing at once; from then
# on it fences until recovery finishes it, since the folder is not where the
# row says.
MOVE_ACTIVE_PHASES = ("preparing", "backing_up", "staged", "committed")
MOVE_EARLY_PHASES = ("preparing", "backing_up")
MOVE_SET_ASIDE_PHASES = ("staged", "committed")
MOVE_HEARTBEAT_SECONDS = 30
MOVE_STALE_SECONDS = 3 * 60


def move_stale(qualifier: str = "") -> str:
    """Whether a move row's runner has missed the stale window, on the database clock."""
    return (
        f"{qualifier}heartbeat_at"
        f" < NOW() - make_interval(secs => {MOVE_STALE_SECONDS})"
    )


def own_move_fences(workspace_column: str) -> str:
    """Whether the workspace that ``workspace_column`` names is itself mid-move."""
    active = ", ".join(f"'{p}'" for p in MOVE_ACTIVE_PHASES)
    early = ", ".join(f"'{p}'" for p in MOVE_EARLY_PHASES)
    return (
        "EXISTS (SELECT 1 FROM workspace_moves m"
        f" WHERE m.workspace_id = {workspace_column}"
        f" AND m.phase IN ({active})"
        f" AND NOT (m.phase IN ({early}) AND {move_stale('m.')}))"
    )


# A computer being moved whole (``computer_moves``) holds every workspace on it
# while its files are read. Not while its owner reads the report, nor once the
# computer is on its new provider and starting, where a message waits as for
# any start. A runner gone quiet holds nothing: until the switch nothing has
# changed, and a workspace that left on its own move has that move's fence.
COMPUTER_MOVE_ACTIVE_PHASES = ("backing_up", "ready", "moving", "starting")
COMPUTER_MOVE_FENCING_PHASES = ("backing_up", "moving")


def computer_move_fences(workspace_column: str) -> str:
    """Whether the whole computer that the workspace is on is being moved, with
    its files being read."""
    fencing = ", ".join(f"'{p}'" for p in COMPUTER_MOVE_FENCING_PHASES)
    return (
        "EXISTS (SELECT 1 FROM computer_moves cm"
        " JOIN workspaces held ON held.computer_id = cm.source_computer_id"
        f" WHERE held.workspace_id = {workspace_column}"
        f" AND cm.phase IN ({fencing}) AND NOT {move_stale('cm.')})"
    )


def workspace_move_fences(workspace_column: str) -> str:
    """Whether a move of the workspace that ``workspace_column`` names, or of
    the whole computer it is on, keeps work away from it."""
    return f"({own_move_fences(workspace_column)} OR {computer_move_fences(workspace_column)})"


_COMPUTER_COLUMNS = (
    "computer_id", "user_id", "kind", "provider_ref", "name", "is_primary",
    "status", "resource_tier", "is_always_on", "platform_secret_version",
    "mcp_config_version", "root_dir", "layout_version", "origin_workspace_id",
    "provider_config", "artifacts", "last_activity_at", "attended_at", "warmed_at",
    "stopped_at",
    "created_at", "updated_at", "config", "disk_total_bytes", "disk_used_bytes",
    "disk_free_bytes", "disk_measured_at", "disk_sandbox_ref", "spec_change",
    "files_backup", "start_failure", "toolset_version",
)


def computer_cols(alias: str = "", *, named: str = "") -> str:
    """The computers select list, optionally qualified for a join.

    Ends with the derived ``spec_change_stale``, so every reader of a row gets
    staleness from the same clock without asking for it. ``named`` prefixes
    each output name, for a row read beside another table's columns of the
    same names.
    """
    prefix = f"{alias}." if alias else ""
    cols = ", ".join(
        f"{prefix}{col}" + (f" AS {named}{col}" if named else "")
        for col in _COMPUTER_COLUMNS
    )
    return f"{cols}, {spec_change_stale(prefix)} AS {named}spec_change_stale"


# One column list keeps every dict_row result shape consistent.
COMPUTER_COLS = computer_cols()


def readiness_col(computers: str = "computers") -> str:
    """The owner's ``other_preference.computer_readiness`` as ``readiness``, for
    every read the idle rule judges (``services/idle_policy.py``). Not in
    ``COMPUTER_COLS``, which the writes return from rows of their own.
    ``computers`` is the table, or its alias in the query."""
    return (
        "(SELECT p.other_preference ->> 'computer_readiness' FROM user_preferences p"
        f" WHERE p.user_id = {computers}.user_id) AS readiness"
    )


def activity_stamp(alias: str = "", *, now: str = "NOW()") -> tuple[str, str]:
    """The SET list and WHERE clause that count a use of a computer.

    Both read ``%(use)s``, a ``ComputerUse``: every use moves
    ``last_activity_at``, a person's ``attended_at`` too, a warm start's
    ``warmed_at``. Each stamp has its own 60 seconds, so a person's turn just
    after an automation's is still recorded as theirs.
    """
    c = f"{alias}." if alias else ""
    stale = f"{now} - INTERVAL '60 seconds'"
    own = {"attended_at": "%(use)s = 'person'", "warmed_at": "%(use)s = 'warm'"}
    return (
        f"last_activity_at = {now}, "
        + ", ".join(f"{at} = CASE WHEN {is_it} THEN {now} ELSE {c}{at} END" for at, is_it in own.items()),
        f"({c}last_activity_at IS NULL OR {c}last_activity_at < {stale}"
        + "".join(f" OR ({is_it} AND ({c}{at} IS NULL OR {c}{at} < {stale}))" for at, is_it in own.items())
        + ")",
    )


def advisory_key(domain: str, *parts: str) -> int:
    """sha256("domain|part|part")[:8] as a signed bigint for pg advisory locks."""
    digest = hashlib.sha256("|".join((domain, *parts)).encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


# The one shadow tail: which projects the machine write reached, for pub/sub.
SHADOWED_IDS = (
    "COALESCE((SELECT array_agg(workspace_id) FROM shadow), ARRAY[]::uuid[])"
    " AS shadowed_workspace_ids"
)


def shadowed_write(
    *,
    authority: str,
    computer_set: str,
    workspace_set: str,
    computer_returning: str,
    workspace_returning: str,
    select: str,
    computer_fence: str = FENCE_NOT_DELETED,
    workspace_fence: str = FENCE_LIVE_WORKSPACE,
    computer_guard: str = "",
    workspace_guard: str = "",
    fan_out: bool = False,
    now: str = "NOW()",
) -> str:
    """Build the one statement shape that writes a computer and its workspace shadows.

    comp always updates first and shadow always reads comp's output, through a
    join even where no column is wanted, because that dependency is what forces
    both writers to take the row locks in the same order. Guards are whole
    ``AND ...`` clauses; fences are the module's predicates, applied under the
    alias so PostgreSQL rechecks them inside the UPDATE.

    Only the computer's ``updated_at`` is stamped. A workspace's orders the
    gallery, and a machine write reaching every folder on the computer would
    give them all one timestamp; a caller recording the workspace's own use
    stamps it in ``workspace_set``.
    """
    comp_fence = f"\n                  AND c.{computer_fence}" if computer_fence else ""
    ws_fence = f"\n                  AND w.{workspace_fence}" if workspace_fence else ""

    if authority == "computer":
        return f"""
            WITH comp AS (
                UPDATE computers c
                SET {computer_set},
                    updated_at = {now}
                WHERE c.computer_id = %(computer_id)s{comp_fence}{computer_guard}
                RETURNING {computer_returning}
            ),
            shadow AS (
                UPDATE workspaces w
                SET {workspace_set}
                FROM comp
                WHERE w.computer_id = comp.computer_id{ws_fence}{workspace_guard}
                RETURNING {workspace_returning}
            )
            {select}
        """
    if authority == "workspace":
        scope = "w.workspace_id = %(workspace_id)s"
        join = ""
        if fan_out:
            # A machine transition reaches every project on it, so no sibling can
            # go on reporting the machine's old status.
            scope = f"{scope}\n                        OR w.computer_id = comp.mirrored_computer_id"
            join = "\n                LEFT JOIN comp ON TRUE"
        return f"""
            WITH comp AS (
                UPDATE computers c
                SET {computer_set},
                    updated_at = {now}
                FROM workspaces w
                WHERE w.workspace_id = %(workspace_id)s
                  AND c.computer_id = w.computer_id{ws_fence}{comp_fence}{computer_guard}
                RETURNING {computer_returning}
            ),
            shadow AS (
                UPDATE workspaces w
                SET {workspace_set}
                FROM (SELECT count(*) AS mirrored FROM comp) m{join}
                WHERE (
                        {scope}
                      ){ws_fence}{workspace_guard}
                RETURNING {workspace_returning}
            )
            {select}
        """
    raise ValueError(f"Unknown shadowed_write authority: {authority!r}")
