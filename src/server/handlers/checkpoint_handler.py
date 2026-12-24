"""
Checkpoint Handler — Business logic for checkpoint history and thread turn operations.

Provides endpoints for:
- Listing turn-boundary checkpoints (for edit/regenerate/retry)
- Naming the turn an edit/regenerate replaces, from the checkpoint it forks at
- Retrying failed/interrupted threads from the appropriate checkpoint
"""

import logging
from typing import NamedTuple

from fastapi import HTTPException

from src.server.database.conversation import threads_read
from src.server.services.forks.model import BorrowedTurn, Borrowing
from src.server.services.history.branch import (
    branch_turns,
    borrowing_of,
    stale_fork_detail,
)
from src.server.utils.checkpoint_helpers import (
    FORK_ROOT_CHECKPOINT_ID,
    build_checkpoint_config,
    get_checkpointer,
    turn_base_checkpoint_id,
    waiting_interrupt_ids,
)
from src.server.utils.pg_sanitize import normalize_uuid
from src.server.models.chat import ChatRequest
from src.server.models.workflow import (
    ThreadTurnsResponse,
)

logger = logging.getLogger(__name__)


async def get_thread_turns(
    thread_id: str,
    branch_tip_checkpoint_id: str | None = None,
    *,
    borrow: Borrowing | None = None,
) -> ThreadTurnsResponse:
    """Turn boundaries on the thread's current branch, for edit/regenerate.

    Edit/regenerate fork the checkpoint graph, so only ancestors of the branch
    tip count (tip: ``branch_tip_checkpoint_id`` when on the graph, else the
    newest checkpoint). Each turn is named by its persisted ``turn_index``
    (``pair_turns``), the number its rows and replayed bubbles carry; a turn
    with no persisted turn to name is left out. Turns past the last boundary
    share one last entry at the tip, or at the empty fork root on a thread
    with no checkpoint, which is also where the first turn's edit forks.
    ``borrow`` is the thread's standing as a snapshot fork, read with the tip
    (``borrowing_of``).
    """
    listing = await branch_turns(thread_id, branch_tip_checkpoint_id, borrow=borrow)
    return ThreadTurnsResponse(
        thread_id=thread_id,
        turns=listing.turns,
        retry_checkpoint_id=listing.tip_id,
    )


class ForkPoint(NamedTuple):
    """The turn a fork replaces, the branch tip it was read off, and the
    newest run's ``run_seq`` read with that tip. ``unstarted`` marks a turn
    that never reached the graph, whose input no checkpoint holds."""

    turn_index: int
    branch_tip: str | None
    run_horizon: int | None = None
    unstarted: bool = False


async def resolve_fork_turn(
    thread_id: str,
    checkpoint_id: str,
    *,
    regenerate: bool,
    requested: int | None = None,
) -> ForkPoint:
    """The turn an edit or regenerate at ``checkpoint_id`` replaces.

    The fork deletes rows from this turn onward, so the turn is read off the
    current branch by the checkpoint it forks at (an edit at the parent of the
    turn's input checkpoint, a regenerate at its ``regenerate_checkpoint_id``),
    not taken from the client's count. An edit keeps the client's
    ``requested`` turn only when nothing but turns that never checkpointed lie
    between it and the forked one, so rewriting a failed message works and no
    kept turn is deleted. A checkpoint that forks no turn of the current
    branch is refused: the client read a branch that has since been replaced.

    The answer holds only while the branch does, and this runs outside the
    transaction that admits the fork, so the tip it read travels with it, and
    the run horizon read with it: START refuses the fork once a run started
    after this read or the fork's checkpoint left the thread's branch.
    """
    branch = await threads_read.get_thread_branch_read(thread_id)
    branch_tip, horizon = branch.checkpoint_id, branch.run_horizon
    listing = await branch_turns(thread_id, branch_tip, borrow=borrowing_of(branch))
    turns = listing.turns
    if (
        regenerate
        and listing.unstarted is not None
        and requested == listing.unstarted.turn_index
    ):
        # A last turn whose graph wrote no more than its input checkpoint ends
        # on it, so the unstarted turn after it forks from the same tip; the
        # client's turn decides between the two.
        turns = [listing.unstarted, *turns]
    kept: int | None = None
    for turn in turns:
        forks_at = (
            turn.regenerate_checkpoint_id if regenerate else turn.edit_checkpoint_id
        )
        if forks_at == checkpoint_id:
            unstarted = turn is listing.unstarted
            if (
                not regenerate
                and requested is not None
                and (kept is None or requested > kept)
                and requested <= turn.turn_index
            ):
                return ForkPoint(requested, branch_tip, horizon, unstarted)
            return ForkPoint(turn.turn_index, branch_tip, horizon, unstarted)
        kept = turn.turn_index if kept is None else max(kept, turn.turn_index)
    raise HTTPException(status_code=409, detail=stale_fork_detail())


async def first_turn_dropped(thread_id: str, checkpoint_id: str) -> int | None:
    """The first turn a run from ``checkpoint_id`` leaves off the thread's
    branch, or None when the run only adds to it (the branch's tip, or a
    newer checkpoint built on it, as a failed run leaves).

    On the branch, the turn whose span holds the checkpoint is replaced and
    every later one with it. Off the branch, or with no branch read, the
    turns it drops are not known, so every turn counts (0).
    """
    from src.server.utils.checkpoint_helpers import checkpoint_on_branch

    branch = await threads_read.get_thread_branch_read(thread_id)
    tip, borrow = branch.checkpoint_id, borrowing_of(branch)
    if tip is None:
        return 0
    if checkpoint_id == tip or await checkpoint_on_branch(thread_id, tip, checkpoint_id):
        return None
    on_branch = await checkpoint_on_branch(thread_id, checkpoint_id, tip)
    if borrow is not None and (
        checkpoint_id == FORK_ROOT_CHECKPOINT_ID
        or (not on_branch and not await _holds(thread_id, checkpoint_id))
    ):
        # A snapshot fork's state is the checkpoint it holds: one it does not
        # hold loads as empty state, which would drop the borrowed turns too.
        # One it holds off the branch is a view of its own turns gone stale.
        raise BorrowedTurn()
    if not on_branch:
        return 0
    dropped = borrow.turn_base if borrow is not None else 0
    # Checkpoint ids are uuid6, ordered by time, the fork root first.
    for turn in (await branch_turns(thread_id, tip, borrow=borrow)).turns:
        start = turn.edit_checkpoint_id
        if start is not None and start <= checkpoint_id:
            dropped = max(dropped, turn.turn_index)
    return dropped


async def _holds(thread_id: str, checkpoint_id: str) -> bool:
    config = build_checkpoint_config(thread_id, checkpoint_id)
    return await get_checkpointer().aget_tuple(config) is not None


async def first_turn_replaced(thread_id: str, request: ChatRequest) -> int | None:
    """The first turn ``request`` leaves off the thread's branch, or None
    when it only adds to it. An answer to a paused turn names the checkpoint
    it resumes, which replaces nothing."""
    if request.fork_from_turn is not None:
        return int(request.fork_from_turn)
    if request.checkpoint_id and not request.hitl_response:
        return await first_turn_dropped(thread_id, str(request.checkpoint_id))
    return None


def _is_run(run: dict | None, run_id: str) -> bool:
    expected = normalize_uuid(run_id)
    return (
        run is not None
        and expected is not None
        and normalize_uuid(run["conversation_response_id"]) == expected
    )


async def settle_fork_request(thread_id: str, request: ChatRequest) -> ChatRequest:
    """The fork ``request`` with its turn read off the current branch and the
    branch read START holds it to.

    A regenerate of a turn that never reached the graph has no input on the
    branch to replay, so it runs as the edit that sends the turn's stored
    message again.
    """
    fork = await resolve_fork_turn(
        thread_id,
        request.checkpoint_id,
        regenerate=not request.messages,
        requested=request.fork_from_turn,
    )
    if fork.turn_index != request.fork_from_turn:
        logger.warning(
            f"[CHAT] fork turn {request.fork_from_turn} from the client "
            f"is turn {fork.turn_index} on the branch thread_id={thread_id}"
        )
    unstarted_regenerate = fork.unstarted and not request.messages
    latest = None
    if request.expected_latest_run_id is not None or unstarted_regenerate:
        from src.server.database.runs.lifecycle import get_latest_attempt

        latest = await get_latest_attempt(thread_id)
    # The branch was read as it is now, a turn this client never saw on it
    # included, so only the client's own last run tells a fork made from a
    # stale view apart.
    if request.expected_latest_run_id is not None and not _is_run(
        latest, request.expected_latest_run_id
    ):
        raise HTTPException(status_code=409, detail=stale_fork_detail())
    if unstarted_regenerate:
        from src.server.handlers.chat.admission_gate import admission_conflict_detail
        from src.server.services.runs.pending_input import (
            unstarted_regenerate_request,
        )

        # An open run is the unstarted turn still starting: refused as any
        # fork into a running turn is.
        if latest is not None and latest["status"] == "in_progress":
            raise HTTPException(
                status_code=409, detail=admission_conflict_detail("running")
            )
        request = await unstarted_regenerate_request(
            thread_id, request, fork.turn_index, latest
        )
    return request.model_copy(
        update={
            "fork_from_turn": fork.turn_index,
            "fork_branch_tip": fork.branch_tip,
            "fork_run_horizon": fork.run_horizon,
        }
    )


async def get_retry_checkpoint(thread_id: str, checkpoint_id: str | None = None) -> str:
    """
    Determine the appropriate checkpoint ID for retrying a failed/interrupted thread.

    If checkpoint_id is provided, validates it exists and returns it.
    Otherwise, auto-detects the latest checkpoint of the thread's branch
    (``turn_base_checkpoint_id``). The empty fork root is never one: it holds
    no input to replay, and a first message's edit that failed before its
    graph took it reruns from its ``pending_input`` stamp, so one left without
    a stamp has nothing a retry can run.

    Args:
        thread_id: Thread identifier
        checkpoint_id: Optional explicit checkpoint ID

    Returns:
        The checkpoint ID to retry from

    Raises:
        HTTPException: If no checkpoint is found, or 409 ``not_retryable`` at
            the empty fork root
    """
    checkpointer = get_checkpointer()

    if checkpoint_id:
        # Validate the provided checkpoint exists
        config = build_checkpoint_config(thread_id, checkpoint_id)
        cp_tuple = await checkpointer.aget_tuple(config)
        if not cp_tuple:
            raise HTTPException(
                status_code=404,
                detail=f"Checkpoint {checkpoint_id} not found for thread {thread_id}",
            )
        replay = checkpoint_id
    else:
        replay = await turn_base_checkpoint_id(checkpointer, thread_id)
        if replay is None:
            config = build_checkpoint_config(thread_id)
            cp_tuple = await checkpointer.aget_tuple(config)
            if not cp_tuple:
                raise HTTPException(
                    status_code=404,
                    detail=f"No checkpoints found for thread {thread_id}",
                )
            replay = cp_tuple.config["configurable"]["checkpoint_id"]

    if replay == FORK_ROOT_CHECKPOINT_ID:
        from src.server.services.runs.pending_input import _message_gone

        raise _message_gone()
    return replay


async def settle_resume_request(thread_id: str, request: ChatRequest) -> ChatRequest:
    """The HITL answer ``request``, refused unless it resumes the pause the
    thread would resume next, else stamped with the run horizon START holds it
    to.

    A resume that names no checkpoint loads the newest, and after a fork
    whose run failed before its first step that is the replaced branch's
    pause, which no reader shows any more (``turn_base_checkpoint_id``). One
    that names its checkpoint must name that newest one. LangGraph resumes a
    named checkpoint wherever it sits, so an older pause would resume a card a
    later run already went past, putting its call through (an order
    included), and one under a flush or a compaction would run its step's
    finished calls again and drop what was written on top. A fork admitted
    after this check is caught at START, which refuses the answer if a run
    started after the horizon; read first, so no fork can fall between the
    check and the horizon.

    An answer to a card no longer waiting is refused the same way: a report's
    turn set it aside, or the user's own message went past it, and resumed
    it would run nothing. The client reloads the chat, which shows the card
    settled.
    """
    branch = await threads_read.get_thread_branch_read(thread_id)
    checkpointer = get_checkpointer()
    stale = await turn_base_checkpoint_id(checkpointer, thread_id) is not None
    if not stale and request.checkpoint_id:
        newest = await checkpointer.aget_tuple(build_checkpoint_config(thread_id))
        stale = (
            newest is None
            or newest.config["configurable"]["checkpoint_id"] != request.checkpoint_id
        )
    if not stale:
        waiting = await waiting_interrupt_ids(checkpointer, thread_id, None)
        stale = not set(request.hitl_response or ()) <= waiting
    if stale:
        raise HTTPException(status_code=409, detail=stale_fork_detail())
    return request.model_copy(update={"resume_run_horizon": branch.run_horizon})
