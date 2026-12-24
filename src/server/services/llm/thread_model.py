"""A thread's own model, and the account default a thread without one follows.

Each thread runs the model a client last named for it
(``conversation_threads.llm_model``); NULL follows the account default for the
thread's mode. The send route reads it, never ``resolve_llm_config``:
automations call the run generators directly with their own model (null means
the account default), so keeping the read at the route keeps it off their turns
without a flag the resolver would have to trust.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, TypeVar

from fastapi import HTTPException

from src.llms.reasoning import PERSISTENT
from src.server.database.conversation import thread_settings, threads_read
from src.server.database.runs.persistent_lineage import InheritedSpan, Run, newest_run, runs_in

from . import logger, user_models
from .availability import model_resolves, raise_model_unavailable
from .config import _SLOT_MODEL_MAP, saved_default_model, system_default_models

if TYPE_CHECKING:
    from harness.config import AgentConfig
    from src.server.services.forks.model import ForkLineage

#: Values of ``model_preference.default_model_scope``: what a change of the
#: account default does to existing threads.
DEFAULT_MODEL_SCOPES = frozenset({"ask", "new_threads", "existing_threads"})

#: The preference keys an account default is read from.
DEFAULT_MODEL_KEYS = (
    *(pref_key for _field, pref_key in _SLOT_MODEL_MAP.values()),
    "background_follows",
)


async def turn_model(
    user_id: str,
    thread_id: str,
    *,
    named: str | None,
    held: str | None,
    clear_dead: bool = True,
) -> str | None:
    """The model this turn runs: the one it names, else the one the thread
    holds; None runs the account default.

    A dead held model is cleared rather than refused, so the turn runs the
    default instead of every turn on the thread failing until someone picks
    another. A dead named model is returned for the resolver to refuse as
    ``model_removed`` (its test agrees with ``model_resolves``); when the thread
    holds it too, it is cleared with that refusal, so the client's refetch
    shows the default rather than resending it. A clear that loses to a pick
    saved since the send read the thread runs the pick, as the send's own
    write would yield to it.

    A read of what the next turn would run passes ``clear_dead=False``: it
    gets the same answer and leaves the clearing to that turn.
    """
    if named and named != held:
        return named  # nothing of the thread's at stake; the resolver judges it
    model = named or held
    if not model:
        return None
    prefs = await user_models.get_model_preference(user_id)
    if model_resolves(prefs, model):
        return model
    if not clear_dead:
        return named
    if await thread_settings.clear_thread_llm_model(thread_id, model):
        logger.info(
            f"[CHAT] Cleared thread {thread_id}'s model {model!r}: no longer available"
        )
    elif not named:
        meta = await threads_read.get_thread_auth_meta(thread_id)
        current = meta.get("llm_model") if meta else None
        if current and model_resolves(prefs, current):
            return current
    return named


#: Refusals of a model the catalog still lists but this user cannot run right
#: now: an account to reconnect, a key to add, a plan that does not cover it,
#: a policy that does not allow it, a base URL the server will not dial.
#: ``model_removed`` is here too, in case
#: the availability check and the resolver ever disagree about a model
#: ``turn_model`` kept.
_UNSERVABLE_REFUSALS = frozenset({
    "oauth_required",
    "oauth_reauth_required",
    "oauth_plan_unsupported",
    "oauth_plan_no_api_access",
    "model_not_on_plan",
    "byok_key_required",
    "model_unavailable",
    "model_removed",
    "base_url_blocked",
    "policy_denied",
})


def _runs_default_instead(exc: HTTPException, *, named: str | None, model: str | None) -> bool:
    """Whether a turn refused on the thread's own model may run the account default.

    Only a turn that named no model, which ran the thread's model because the
    thread holds it, not because anyone asked. The thread keeps its model, so
    turns return to it once the account does.
    """
    if named or not model or exc.status_code != 400:
        return False
    return isinstance(exc.detail, dict) and exc.detail.get("type") in _UNSERVABLE_REFUSALS


_Config = TypeVar("_Config")


async def resolve_turn_config(
    user_id: str,
    thread_id: str,
    *,
    named: str | None,
    held: str | None,
    fall_back: bool,
    resolve: Callable[[str | None], Awaitable[_Config]],
    clear_dead: bool = True,
) -> _Config:
    """Resolve what a turn on this thread runs: ``turn_model``'s choice, or,
    with ``fall_back``, the account default when the thread's own model cannot
    run right now and the turn named none.

    ``fall_back`` is for turns a refusal would drop, with nobody at a client to
    reconnect the account or add the key; a person gets the refusal, which says
    what to fix. A send and a manual compaction both come through here, so a
    summary runs on the model and credential the thread's turns do. ``resolve``
    maps a model name (None for the account default) to the caller's config,
    and ``clear_dead`` is ``turn_model``'s.
    """
    model = await turn_model(user_id, thread_id, named=named, held=held, clear_dead=clear_dead)
    try:
        return await resolve(model)
    except HTTPException as exc:
        if not (fall_back and _runs_default_instead(exc, named=named, model=model)):
            raise
        logger.info(
            f"[CHAT] Thread {thread_id}'s model {model!r} cannot run "
            f"({exc.detail.get('type')}); this turn runs the account default"
        )
        return await resolve(None)



async def refuse_late_hosted_persistent(
    thread_id: str, config: "AgentConfig | None", *, fall_back: bool = False
) -> int | None:
    """Refuse persistent reasoning on a hosted route once the thread has run
    any other way: the provider refuses that request on every shape
    (``persistent_lineage``), and a 409 here says why before a turn starts.

    A turn nobody waits on (``fall_back``: a report-back, a hand-off, a
    channel message) would be dropped by a refusal, so it runs at the steady
    level instead: the thread's history already rules persistent out, so the
    turn closes nothing that was open.

    Returns, for a hosted persistent turn the history allows, the newest run
    it was judged on. Its START passes it as ``run_horizon``, so a turn that
    started in between, on another worker, refuses this one there.
    """
    from src.llms.llm import LLM
    from src.llms.model_identity import client_effort

    if config is None:
        # An automation's turn resolves its own model later, on a level its
        # settings hold, which persistent never is.
        return None
    client = config.llm_client
    name = config.llm.name if config.llm else None
    if not name or client is None or (client.metadata or {}).get("reasoning_effort") != PERSISTENT:
        return None
    if LLM.get_model_config().get_persistent_mode(name) != "hosted":
        return None
    # Read first: a run that lands after it is past the horizon either way.
    horizon = await newest_run(thread_id)
    ran = await runs_in([InheritedSpan(thread_id)], own=thread_id) | await inherited_runs(thread_id)
    if all(run == (name, PERSISTENT) for run in ran):
        return horizon
    steady = config.steady_llm_client
    if fall_back and steady is not None:
        config.llm_client = steady
        config.steady_llm_client = None
        if isinstance(config.runs_on, dict):
            config.runs_on = {**config.runs_on, "effort": client_effort(steady)}
        logger.info(f"[persistent] thread {thread_id}: service turn runs at the steady level")
        return None
    raise HTTPException(
        status_code=409,
        detail={
            "code": "persistent_needs_new_thread",
            "message": "Persistent mode on this model can only start a new "
            "thread. Start a new thread to use it.",
        },
    )


async def inherited_runs(thread_id: str, seen: set[str] | None = None) -> frozenset[Run]:
    """What the turns a fork or side chat inherited ran, as kept when it was
    made (``ForkLineage.inherited_runs``), or read now for one made before.
    ``seen`` holds the threads a read of a chain has already visited."""
    from src.server.services.forks.model import ForkLineage

    lineage = ForkLineage.of(await threads_read.get_thread_metadata(thread_id))
    if lineage is None:
        return frozenset()
    if lineage.inherited_runs is not None:
        return frozenset(lineage.inherited_runs)
    seen = seen if seen is not None else set()
    seen.add(thread_id)
    return await runs_inherited_by(lineage, seen)


async def runs_inherited_by(lineage: "ForkLineage", seen: set[str] | None = None) -> frozenset[Run]:
    """What the turns ``lineage`` holds in its input ran, read from its
    sources now, which a fork keeps from its making on.

    A snapshot fork names each thread it shows turns from, with the turns and
    the newest run it read. A side chat shows none of its parent's turns but
    holds them all, up to the parent's latest when it opened, and so does a
    fork made by copying. A thread it came from that is itself a side chat or
    a fork adds what it inherited. Summaries carried from elsewhere are text
    the model reads, not output it wrote, and the provider's rule is about
    output.
    """
    from src.server.services.forks.model import SIDE_CHAT

    if lineage.checkpoint_id is None:
        return frozenset()
    seen = seen if seen is not None else set()
    borrow = lineage.borrow
    ancestors = borrow.ancestors if borrow else ()
    spans = [
        InheritedSpan(a.thread_id, a.first_turn, a.through_turn, a.run_horizon)
        for a in ancestors
    ]
    if borrow is None or lineage.kind == SIDE_CHAT.name:
        spans.append(InheritedSpan(lineage.thread_id, through_turn=lineage.turn_index))
    ran = await runs_in(spans)
    for source in dict.fromkeys([lineage.thread_id, *(a.thread_id for a in ancestors)]):
        if source not in seen:
            seen.add(source)
            ran |= await inherited_runs(source, seen)
    return ran


async def require_selectable_model(user_id: str, name: str) -> None:
    """Refuse a name that resolves to no model before a thread keeps it, so
    the failure lands on the pick rather than on every later turn.

    Credentials are left to the turn: a lapsed connection comes back, a model
    missing from the catalog does not.
    """
    pref = await user_models.get_model_preference(user_id)
    if not model_resolves(pref, name):
        raise_model_unavailable(name)


def effective_default_model(model_pref: dict) -> str | None:
    """The model a thread following the account default runs.

    The composer's rule and the one a turn runs on (``select_model``), so
    "threads still on the old default" means what the user saw on them.
    """
    return (
        saved_default_model(model_pref, "primary")
        or system_default_models().get("default_model")
        or None
    )


async def carry_default_change(
    user_id: str, *, before: dict, after: dict, apply_to: str | None, conn=None
) -> int:
    """Carry a changed account default onto existing threads when asked to;
    returns how many threads moved.

    ``before`` and ``after`` are the model preferences either side of the
    write, and ``conn`` its transaction, so the threads move with it or not at
    all. ``apply_to`` is the write's one-shot answer; without one the saved
    ``default_model_scope`` decides, which is how a writer that cannot ask (a
    channel command, the setup wizard) honours the user's setting. Only
    ``existing_threads`` moves anything: ``ask`` with no one to ask means new
    threads only.
    """
    scope = apply_to or after.get("default_model_scope")
    if scope != "existing_threads":
        return 0
    old, new = effective_default_model(before), effective_default_model(after)
    # With no old default no thread can be on it. A thread moved onto a
    # Claude Code row opens its next turn on the brief its model writes then
    # (``brief_for_turn``).
    if not old or old == new:
        return 0
    moved = await thread_settings.reassign_thread_llm_models(user_id, old, new, conn=conn)
    logger.info(
        f"[PREFS] Moved {moved} thread(s) to the new default for user={user_id}: "
        f"{old} -> {new}"
    )
    return moved


async def next_turn_runs_claude_code(user_id: str, workspace_id: str | None, held: str | None) -> bool:
    """Whether the thread's next turn, naming no model, runs on Claude Code:
    on the thread's own model, ``held``, while it still resolves (``turn_model``),
    else on the account default (``effective_default_model``), which the
    Chief of Staff runs only where ``chief_of_staff_default_runs`` lets it,
    as ``resolve_llm_config`` does, and on the deployment's Default
    otherwise. Never while the user's Claude Code models are off
    (``rows_on``): a held one is refused at the send, and a brief written
    for it would be paid for and never read."""
    from src.llms.claude_code import is_claude_code_model
    from src.server.database.home_workspace import is_home_id
    from src.server.services.claude_code.flow import rows_on
    from src.server.services.llm.claude_code import chief_of_staff_default_runs

    prefs = await user_models.get_model_preference(user_id)
    if held and model_resolves(prefs, held):
        return is_claude_code_model(held) and await rows_on(user_id)
    if not is_claude_code_model(effective_default_model(prefs)) or not await rows_on(user_id):
        return False
    return not is_home_id(user_id, workspace_id) or await chief_of_staff_default_runs(user_id, workspace_id) is not None
