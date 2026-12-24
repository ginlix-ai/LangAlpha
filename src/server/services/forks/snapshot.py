"""Resolving a cut to the checkpoint a fork starts from and the turns it keeps.

Turns are read off the source's current branch by the same walk edit and
regenerate use (``history.branch.branch_turns``), so a fork names turns by
the ``turn_index`` the chat shows. The pointer and the run horizon are read in
one snapshot; the copy refuses itself if a run rewrote a kept turn after it.

A source that is itself a snapshot fork holds no state before its own first
turn, so a cut there is refused: the chat that made those turns is where a
fork of them starts.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from harness.agent.steps import complete_step_end

from src.server.database import thread_fork
from src.server.database.conversation import threads_read
from src.server.services.forks.model import (
    FORK_BORROWED,
    BeforeTurn,
    Borrowing,
    Cut,
    ForkKind,
    ForkLineage,
    ForkRefused,
    LatestStep,
    ThroughTurn,
    stale_refusal,
)
from src.server.services.forks.start import ThreadStart
from src.server.services.history.branch import branch_turns
from src.server.utils.checkpoint_helpers import FORK_ROOT_CHECKPOINT_ID


@dataclass(frozen=True)
class Snapshot:
    source_thread_id: str
    #: The checkpoint the fork starts from, or None when it keeps no history.
    checkpoint_id: Optional[str]
    #: The persisted turns the fork keeps, ascending.
    turn_indexes: list[int]
    #: The newest turn the fork reads, which a run started after the
    #: snapshot must not have rewritten: the cut turn for both cuts, since a
    #: ``BeforeTurn`` cut hands its message on as ``prefill``.
    read_through: int
    #: The newest ``run_seq`` read with the branch.
    run_horizon: int
    #: The thread's pointer as read, when the cut was taken from the branch's
    #: tip: a turn ending after that read moves the tip under the cut, which
    #: the copy checks for (``service._plan``). None when the cut is a
    #: checkpoint a later turn already built on, which no ending moves.
    tip_read: Optional[str]
    #: A ``BeforeTurn`` cut's message.
    prefill: Optional[str]
    #: The source's standing when it is a snapshot fork, whose borrowed
    #: turns the fork borrows too.
    source_borrow: Optional[Borrowing] = None
    private_context: bool = False
    context_sources: tuple[str, ...] = ()
    file_turns: tuple[int, ...] = ()


async def take_snapshot(source_thread_id: str, cut: Cut, kind: ForkKind) -> Snapshot:
    if not isinstance(cut, kind.cuts):
        raise ForkRefused(400, "unsupported_cut", "This kind of copy can't start there.")
    branch = await threads_read.get_thread_branch_read(source_thread_id)
    if isinstance(cut, LatestStep):
        return await _latest_step(source_thread_id, branch)
    source = ForkLineage.parse(branch.fork)
    source_borrow = source.borrow if source else None
    # Before the turns: a snapshot fork's branch lists only its own, so a
    # borrowed cut would read as stale there.
    if source_borrow is not None:
        source_borrow.require_own(cut.turn_index, FORK_BORROWED)
    listing = await branch_turns(source_thread_id, branch.checkpoint_id, borrow=source_borrow)
    turns = listing.turns
    # A turn that never checkpointed has no entry of its own: the next entry
    # stands for it, as for an edit, and forks from the same state.
    at = next((i for i, t in enumerate(turns) if t.turn_index >= cut.turn_index), None)
    newest, message = await thread_fork.ledger_view(source_thread_id, cut.turn_index)
    if at is None or cut.turn_index not in newest:
        raise stale_refusal()
    turn = turns[at]
    stands_in = turn.turn_index != cut.turn_index
    persisted = sorted(newest)

    if isinstance(cut, ThroughTurn):
        if newest.get(cut.turn_index) == "in_progress":
            raise ForkRefused(
                409, "turn_running", "This reply is still being written. Try again once it's done."
            )
        ends_at = cut.turn_index
        from_tip = at + 1 >= len(turns)
        if stands_in:
            # Nothing of the turn reached the graph: it ends where it began.
            from_tip = listing.unstarted is turn
            checkpoint_id = turn.edit_checkpoint_id
        elif not from_tip:
            # None when the next turn answers this one's question to the user.
            checkpoint_id = turns[at + 1].edit_checkpoint_id
        elif listing.unstarted is turn:
            checkpoint_id = turn.edit_checkpoint_id
        else:
            checkpoint_id = listing.tip_id
        kept = [t for t in persisted if t <= cut.turn_index]
        prefill = None
    else:
        assert isinstance(cut, BeforeTurn)
        ends_at = max((t for t in persisted if t < cut.turn_index), default=None)
        from_tip = listing.unstarted is turn
        checkpoint_id = turn.edit_checkpoint_id
        kept = [t for t in persisted if t < cut.turn_index]
        prefill = message
    # A cut never sits at a pause: what answers it (a question, an order's
    # approval, credits) belongs to the turn that paused, in its own thread.
    if checkpoint_id is None or newest.get(ends_at) == "interrupted":
        raise ForkRefused(
            409,
            "turn_waiting",
            "This reply is waiting for an answer, so it can't be copied yet."
            if isinstance(cut, ThroughTurn)
            else "This message answers a question, so it can't start a new chat.",
        )

    if checkpoint_id == FORK_ROOT_CHECKPOINT_ID:
        checkpoint_id = None
    retained = set(kept)
    return Snapshot(
        source_thread_id=source_thread_id,
        checkpoint_id=checkpoint_id,
        turn_indexes=kept if checkpoint_id else [],
        file_turns=tuple(
            t.turn_index for t in turns if t is not listing.unstarted and t.turn_index in retained
        ),
        read_through=cut.turn_index,
        run_horizon=branch.run_horizon,
        tip_read=branch.checkpoint_id if from_tip else None,
        prefill=prefill,
        source_borrow=source_borrow,
        private_context=bool(source and (source.kind == "side_chat" or source.private_context)),
        context_sources=ThreadStart.of(source).history_sources,
    )


async def _latest_step(thread_id: str, branch: threads_read.ThreadBranchRead) -> Snapshot:
    """A side chat borrows context only. Its visible turns start with the aside.

    The branch pointer advances at finalize. During a turn look up its own
    steps by run ID, never the newest checkpoint of a possibly replaced branch.
    """
    from src.server.database.runs.lifecycle import get_latest_attempt
    from src.server.services.history.reader import CheckpointHistoryReader

    if isinstance(branch.fork, dict) and branch.fork.get("kind") == "side_chat":
        raise ForkRefused(400, "nested_side_chat", "Open a side chat from the main conversation.")
    latest = await get_latest_attempt(thread_id)
    if (latest["run_seq"] if latest else 0) != branch.run_horizon:
        raise stale_refusal()
    tip = branch.checkpoint_id
    checkpoint_id = tip
    if latest and latest["status"] in ("in_progress", "interrupted", "cancelled", "error"):
        reader = CheckpointHistoryReader.get_instance()
        state = None
        if latest["status"] in ("in_progress", "interrupted"):
            state = await reader.aget_run_state(thread_id, str(latest["conversation_response_id"]))
        # Before the new run checkpoints, its predecessor may have been
        # cancelled with an unanswered batch at the committed tip.
        if state is None and tip:
            state = await reader.aget_state(thread_id, tip)
        checkpoint_id = None
        # A provider cannot take a new user message between a tool call
        # and its results. Keep the latest complete step before that batch.
        while state is not None:
            if complete_step_end(state.values.get("messages") or []) != 0:
                checkpoint_id = state.config["configurable"]["checkpoint_id"]
                break
            if not state.parent_config:
                break
            previous = state.parent_config["configurable"]["checkpoint_id"]
            state = await reader.aget_state(thread_id, previous)
    if checkpoint_id == FORK_ROOT_CHECKPOINT_ID:
        checkpoint_id = None
    return Snapshot(
        source_thread_id=thread_id,
        checkpoint_id=checkpoint_id,
        turn_indexes=[],
        read_through=latest["turn_index"] if latest else 0,
        run_horizon=branch.run_horizon,
        tip_read=tip,
        context_sources=ThreadStart.parse(branch.fork).history_sources,
        prefill=None,
    )
