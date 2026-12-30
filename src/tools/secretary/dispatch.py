"""Starting a question as a background turn of a workspace's own agent.

The Chief of Staff's ``delegate_to_analyst`` hands work over through
``dispatch``. The turn starts over the chat endpoint in the background, and a
report-back slot taken before the request goes out is kept or rolled back by
what the reply proves about whether the run started.
"""

import asyncio
import json
import logging
import os
import uuid
from typing import NamedTuple

from langchain_core.messages import ToolMessage
from langchain_core.runnables import RunnableConfig
from langgraph.types import Command

from harness.config.agent import RunModel

from src.tools.secretary._commands import (
    HANDOFF_INTERRUPT_TYPE,
    decline_handoff_command,
    error_command,
    hitl_confirm,
    success_command,
)

logger = logging.getLogger(__name__)


_DISPATCH_CONFIRM_GRACE_S = 6.0
_DISPATCH_CONFIRM_POLL_S = 0.5

_THREAD_BUSY = (
    "That thread is still working on an earlier message, so this was not "
    "sent. Tell the user it is busy: they can wait for that turn and ask "
    "again or stop it, or you can start a new thread with workspace_id."
)
_THREAD_BUSY_MODEL = (
    "That thread is mid-turn, and a model or effort applies only from the "
    "start of a turn, so this was not sent. Wait for the turn to end and hand "
    "it off again, or start a new thread with workspace_id."
)
_REFUSED = "The analyst's thread refused this hand-off: {message}"


async def _confirm_dispatch_admission(
    thread_id: str, expected_gen: str | None
) -> bool:
    """Probe the durable run ledger after an ambiguous dispatch exchange.

    The dispatched branch commits the run's in_progress row — its metadata
    stamped with the POST's dispatch generation — BEFORE replying (v4 2.4c
    eager START), and every rejection path exits without a row. POSITIVE-
    ONLY oracle: True means an attempt row provably belongs to THIS
    dispatch — an exact generation match when the dispatch carries one, or
    any attempt when it doesn't (callers pass ``expected_gen=None`` only
    for a thread id minted by this very call, so nobody else can have run
    on it). False settles NOTHING: a foreign row may predate our own
    admission (so it keeps polling to the deadline, never returns early),
    and no finite absence proves a delivered, still-processing request
    won't admit later. The caller must treat False as unproven and retain.
    """
    from src.server.database.runs import lifecycle as tl_db

    loop = asyncio.get_running_loop()
    deadline = loop.time() + _DISPATCH_CONFIRM_GRACE_S
    while True:
        try:
            row = await tl_db.get_latest_attempt(thread_id)
        except Exception:
            row = None
        if row is not None:
            if expected_gen is None:
                return True
            metadata = row.get("metadata") or {}
            # A hand-off steered into a running turn is admitted on that run.
            if expected_gen == metadata.get("origin_dispatch_gen") or (
                expected_gen in (metadata.get("dispatch_gens") or [])
            ):
                return True
        if loop.time() >= deadline:
            return False
        await asyncio.sleep(_DISPATCH_CONFIRM_POLL_S)


def _unknown_dispatch_command(
    error: str,
    thread_id: str,
    workspace_id: str | None,
    tool_call_id: str,
    handed_to: dict | None = None,
) -> Command:
    """Ambiguous dispatch outcome: the reservation is retained and the run may
    already be live on ``thread_id`` — surface that id so the model reads the
    thread before re-dispatching (a blind retry would occupy a second
    cap slot and can produce a duplicate report-back). ``handed_to`` is what
    a pre-approved hand-off's card is drawn from."""
    return Command(
        update={
            "messages": [
                ToolMessage(
                    content=json.dumps(
                        {
                            "success": False,
                            "error": error,
                            "outcome": "unknown_retained",
                            **(handed_to or {}),
                            "thread_id": thread_id,
                            "workspace_id": workspace_id,
                            "note": (
                                "Dispatch outcome unknown — the analysis may "
                                "already be running on this thread. Read it "
                                "with `la threads output <thread_id>` before "
                                "handing it off again."
                            ),
                        }
                    ),
                    tool_call_id=tool_call_id,
                ),
            ],
        }
    )


class _RunsAt(NamedTuple):
    """The model a dispatched turn resolved to and the level it sends, None
    for a model with no levels, as the endpoint's reply names them.
    ``card`` is the turn's model as a subagent run's card names it, for the
    view."""

    model: str | None
    effort: str | None
    card: RunModel | None

    @classmethod
    def of_reply(cls, body: dict) -> "_RunsAt | None":
        # A turn the endpoint started names its level. A retransmit adopting
        # a run already started, and a body lost after its 200, name none,
        # and then nothing is known.
        if "reasoning_effort" not in body:
            return None
        card = body.get("runs_on")
        return cls(
            body.get("llm_model"),
            body.get("reasoning_effort"),
            card if isinstance(card, dict) else None,
        )


def _effort_result(asked: str, runs_at: _RunsAt | None) -> dict:
    """The effort for the result: the level the turn runs at, with a note
    where that is not the one ``asked``. Where the reply was lost only the
    level asked is known, and it is named as that, since the model may lack
    it."""
    from src.llms.model_identity import model_label
    from src.llms.reasoning import effort_shortfall

    if runs_at is None:
        return {"effort_asked": asked}
    note = effort_shortfall(model_label(runs_at.model) or "its model", asked, runs_at.effort)
    return {
        **({"effort": runs_at.effort} if runs_at.effort else {}),
        **({"effort_note": note} if note else {}),
    }


async def _unreachable_computer(workspace_id: str) -> str | None:
    """The workspace's computer, named for the agent, while it is a machine
    of the user's own that can't be reached, else None. A read that fails is
    None: the hand-off then fails, if at all, where it always did."""
    from src.server.services.ssh_tunnel_reach import computer_away

    try:
        computer = await computer_away(workspace_id)
    except Exception as e:
        logger.warning(f"Could not read the computer of workspace {workspace_id}: {e}")
        return None
    if computer is None:
        return None
    name = computer.get("name")
    return f'computer "{name}"' if name else "a computer of the user's own"


#: What a hand-off's result says of a placeholder handle.
PLACEHOLDER_NOTE = (
    "a placeholder: this thread's handle changes once it has a title, and "
    "thread_id stays the same. `la threads show <handle>` gives the thread_id "
    "of any handle."
)


async def _handle(thread_id: str, *, new: bool) -> str | None:
    """The thread's handle for the result, a new thread's once its title
    call has written it (``thread_handles.HANDLE_WAIT_S`` at most, then a
    placeholder that keeps resolving after the words replace it). None where
    the read failed: the hand-off has started either way."""
    from src.server.services import thread_handles

    loop = asyncio.get_running_loop()
    started = loop.time()
    try:
        handle = await thread_handles.handle_now(
            thread_id, wait=thread_handles.HANDLE_WAIT_S if new else 0.0
        )
    except Exception:
        logger.warning(f"Could not read the handle of hand-off thread {thread_id}", exc_info=True)
        return None
    logger.info(
        f"[HANDOFF_DISPATCH] thread {thread_id} has handle {handle} "
        f"after {loop.time() - started:.2f}s"
    )
    return handle


async def _owned_workspace(workspace_id: str, user_id: str) -> dict | None:
    """The workspace row when ``user_id`` owns it, else None.

    Ownership-scoped so the hand-off card can't surface another user's
    workspace name. A read that fails is None as well: a continuation only
    loses the name on its card, and a new thread is refused as not found.
    """
    from src.server.database.workspace import get_workspace

    try:
        ws = await get_workspace(workspace_id)
    except Exception as e:
        logger.warning(f"Failed to read workspace {workspace_id}: {e}")
        return None
    return ws if ws and str(ws.get("user_id")) == user_id else None


async def dispatch(
    question: str,
    config: RunnableConfig,
    workspace_id: str | None,
    thread_id: str | None,
    report_back: bool,
    tool_call_id: str,
    preapproved: bool = False,
    model: str | None = None,
    effort: str | None = None,
) -> Command:
    """Start ``question`` as a background turn of a workspace's own agent.

    The workspace is ``thread_id``'s when continuing one, else ``workspace_id``;
    the caller refuses a call naming neither. The dispatcher's own workspace is
    refused: a turn there is the dispatcher again, not the agent of the
    workspace it meant. A ``preapproved`` hand-off, one the user approved in
    advance, starts without asking. The analyst's thread keeps any named
    model and effort. The server refuses a model the user cannot run, and
    the result says which level ran if the model lacks the requested effort.
    """
    import aiohttp

    model = (model or "").strip() or None

    configurable = config.get("configurable", {})
    user_id = configurable.get("user_id")
    if not user_id:
        return error_command("user_id not found in config", tool_call_id)

    # With auth enabled, the endpoint rejects an unauthenticated background
    # dispatch (403); abort before any side effect (HITL prompt, cap
    # reservation) so the user gets the specific error instead.
    from src.config.settings import background_dispatch_requires_token

    if background_dispatch_requires_token():
        logger.error(
            "Hand-off dispatch aborted: INTERNAL_SERVICE_TOKEN is not set, so the "
            "background dispatch cannot be authenticated. Set it on the "
            "backend service to enable dispatch."
        )
        return error_command("internal_service_token_missing", tool_call_id)

    from src.server.database.home_workspace import is_reserved_row
    from src.server.utils.pg_sanitize import normalize_uuid

    is_continuation = thread_id is not None
    thread_settings = None

    if is_continuation:
        from src.server.database.conversation.threads_read import get_thread_auth_meta
        from src.server.models.bot import conversation_bot_id

        # Normalize once so the owner check and every downstream bind use the
        # same canonical UUID (get_thread_auth_meta also normalizes
        # internally). A handle resolves to its thread's id.
        normalized_id = normalize_uuid(thread_id)
        from src.server.services import thread_handles

        # A handle resolves across the shared workspaces the user reaches;
        # one on a thread not theirs reads as one that names nothing.
        not_owned = "thread not found or not owned by user"
        if normalized_id is None:
            not_owned = thread_handles.unknown(thread_id)
            found = await thread_handles.resolve(user_id, thread_id)
            if found is None:
                return error_command(not_owned, tool_call_id)
            normalized_id = found.thread_id
        thread_id = normalized_id

        # Ownership lives on workspaces.user_id (conversation_threads has no
        # user_id column), so it is read through the JOIN, which in the same
        # read names the thread's workspace and whether it is a bot's own.
        try:
            thread = await get_thread_auth_meta(thread_id)
        except Exception as e:
            logger.error(f"Failed to verify thread ownership: {e}")
            return error_command("thread not found", tool_call_id)
        if thread is None or thread["user_id"] != user_id:
            return error_command(not_owned, tool_call_id)
        if conversation_bot_id(thread) is not None:
            # A bot's own conversation is the bot's to continue.
            return error_command(
                "That thread is a bot's own conversation, which takes no "
                "hand-offs: start a new thread instead, with workspace_id in "
                "place of thread_id.",
                tool_call_id,
            )
        workspace_id = str(thread["workspace_id"])
        # A preview for the picker only. Omitted choices still follow the
        # destination at admission, even if it changed since the card opened.
        thread_settings = {
            "model": thread.get("llm_model"),
            "effort": thread.get("reasoning_effort"),
        }
    else:
        # Canonical, as the owner check reads it, so no other spelling of
        # the dispatcher's own id gets past the check below. One that is
        # no UUID matches no row, which the owner check refuses.
        workspace_id = normalize_uuid(workspace_id) or workspace_id
    workspace = await _owned_workspace(workspace_id, user_id)
    workspace_name = workspace.get("name") if workspace else None

    # Any Home row or its stand-in, not only the dispatcher's: a turn there is
    # never a workspace's analyst.
    if (
        workspace_id == normalize_uuid(configurable.get("workspace_id"))
        or is_reserved_row(workspace)
    ):
        return error_command(
            "That is the workspace you are working in: do it here, or "
            "dispatch to another workspace.",
            tool_call_id,
        )
    # Refused before the card, so the user is never asked to approve a
    # hand-off that cannot run. A continuation's workspace is its thread's,
    # which the owner check above already proved.
    if workspace is None and not is_continuation:
        return error_command("workspace not found", tool_call_id)
    if workspace is not None and (away := await _unreachable_computer(workspace_id)):
        # Its files are on that computer, so its analyst cannot run anywhere
        # else; refused before the card, so nothing is approved and dropped.
        return error_command(
            "Nothing was handed off: "
            + (f'workspace "{workspace_name}"' if workspace_name else "that workspace")
            + f" is on {away}, which can't be reached right now (it may be asleep "
            "or offline), and its analyst works only there. Tell the user; a "
            "hand-off in a later turn goes through once it is back.",
            tool_call_id,
        )

    inherit = []
    if not preapproved:
        approved, response = hitl_confirm(
            HANDOFF_INTERRUPT_TYPE,
            {
                "workspace_id": workspace_id,
                "workspace_name": workspace_name,
                "thread_id": thread_id,
                "thread_settings": thread_settings,
                "question": question,
                "report_back": report_back,
                "model": model,
                "effort": effort,
                "tool_call_id": tool_call_id,
            },
        )

        if not approved:
            return decline_handoff_command(response, tool_call_id)

        # Omitted choices keep the proposal. Clearing a named model lets
        # the analyst's thread resolve its own, just like an unnamed call.
        overrides = (response.get("decisions") or [{}])[0].get("overrides")
        if isinstance(overrides, dict):
            if isinstance(overrides.get("report_back"), bool):
                report_back = overrides["report_back"]
            if isinstance(overrides.get("model"), str):
                if model and not overrides["model"].strip():
                    inherit.append("model")
                model = overrides["model"].strip() or None
            if isinstance(overrides.get("effort"), str):
                if effort and not overrides["effort"]:
                    inherit.append("effort")
                effort = overrides["effort"] or None

    # A hand-off approved in advance has no card but the one its result
    # draws, so a failure from here on still says where it was going. A new
    # thread's id is left out: no thread has it unless the run starts.
    handed_to: dict = {}
    if preapproved:
        handed_to = {
            "preapproved": True,
            "workspace_id": workspace_id,
            "workspace_name": workspace_name,
        }
        if model:
            handed_to["model"] = model
        if effort:
            handed_to["effort"] = effort
        if is_continuation:
            handed_to["thread_id"] = thread_id

    if not is_continuation:
        thread_id = str(uuid.uuid4())

    # reserve() takes a cap slot + records the analyst's origin, rolling back on any
    # non-committed exit; a no-op when dispatcher_thread_id is None (report_back off).
    # ``slot.wired`` (not the request flag) is echoed as report_back so we never
    # promise a report-back the completion gate would drop. The origin also
    # records where this turn came from, which the report-back turn is told.
    from src.server.services.report_back.handoff import requested_from
    from src.server.contracts.handoff_keys import ORIGIN_THREAD_META
    from src.server.services.report_back.handoff.reserve import reserve

    dispatcher_thread_id = configurable.get("thread_id") if report_back else None
    dispatcher_workspace_id = configurable.get("workspace_id")

    # Dispatch via internal HTTP call.
    # X-Dispatch: background tells the endpoint to run the analyst's turn in a
    # background asyncio task and return JSON immediately, avoiding the
    # generator-cancelled-on-client-disconnect race.
    from src.config.env import SERVER_LOOPBACK_URL
    service_token = os.environ.get("INTERNAL_SERVICE_TOKEN", "")

    async with reserve(
        dispatcher_thread_id,
        thread_id,
        workspace_id,
        dispatcher_workspace_id,
        user_id,
        requested_from=requested_from.of_turn(configurable, question),
    ) as slot:
        # Cap rejection or a fail-closed origin write — abort (reserve rolls back).
        if slot.error is not None:
            return error_command(slot.error, tool_call_id, **handed_to)
        # ``rejected``: a definitive non-scheduling proof was observed — a
        # cancellation landing while the response and session close must then
        # NOT commit. ``ambiguous_error``: delivery unproven either way;
        # settled by the admission-marker reconciliation below the try.
        rejected = False
        ambiguous_error: str | None = None
        run_id: str | None = None
        steered = False
        steer_id: str | None = None
        runs_at: _RunsAt | None = None
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(
                    f"{SERVER_LOOPBACK_URL}/api/v1/threads/{thread_id}/messages",
                    json={
                        "messages": [{"role": "user", "content": question}],
                        "workspace_id": workspace_id,
                        # Durable provenance on the thread row. Unconditional —
                        # unlike ORIGIN_THREAD_META below, which is a
                        # report-back wiring token, not an initiator record.
                        "origin": {
                            "type": "agent",
                            "id": configurable.get("thread_id"),
                            "agent": "chief_of_staff",
                        },
                        # Ordering hint for finalize hooks: only a WIRED
                        # report-back binds the run to this thread's
                        # serialization chain.
                        ORIGIN_THREAD_META: (
                            dispatcher_thread_id if slot.wired else None
                        ),
                        # Incarnation token minted by reserve(): fences this
                        # dispatch's terminal teardowns to its own generation.
                        "origin_dispatch_gen": (
                            slot.dispatch_gen if slot.wired else None
                        ),
                        # Omitted picks keep following the thread or account.
                        **({"llm_model": model} if model else {}),
                        **({"reasoning_effort": effort} if effort else {}),
                    },
                    headers={
                        "X-Service-Token": service_token,
                        "X-User-Id": user_id,
                        "X-Dispatch": "background",
                    },
                    timeout=aiohttp.ClientTimeout(connect=10, sock_read=30),
                    allow_redirects=False,
                ) as resp:
                    if resp.status >= 400:
                        # An error status proves the endpoint exited before
                        # scheduling the run (every raise path precedes its
                        # create_task).
                        rejected = True
                        # A refusal's own words tell the Chief of Staff what
                        # the user can do about it (add a token, pick another
                        # model), which a bare failure never does; a 5xx is
                        # the server failing, not the thread refusing.
                        refusal = None
                        if resp.status < 500:
                            try:
                                refusal = await resp.json()
                            except (aiohttp.ClientError, ValueError, TimeoutError):
                                refusal = None
                        detail = refusal.get("detail") if isinstance(refusal, dict) else None
                        detail = detail if isinstance(detail, dict) else {}
                        if resp.status == 409 and detail.get("code") != "computer_away":
                            # A running turn takes the hand-off as a steer, so
                            # a 409 means one it cannot ride: stopping,
                            # compacting, or reporting to another Home thread.
                            # Say so, or the model reports a failure and
                            # retries into the same 409. One naming a model
                            # rides only a turn running on it.
                            return error_command(
                                _THREAD_BUSY_MODEL if model or effort else _THREAD_BUSY,
                                tool_call_id,
                                **handed_to,
                            )
                        message = detail.get("message")
                        return error_command(
                            _REFUSED.format(message=message) if isinstance(message, str) and message
                            else "dispatch_failed",
                            tool_call_id,
                            **handed_to,
                        )
                    if resp.status != 200:
                        # Not the endpoint's reply (it answers exactly 200;
                        # redirects are disabled): some other hop spoke —
                        # whether the handler ran is settled below.
                        ambiguous_error = "dispatch_failed"
                    else:
                        # The endpoint's exact success status IS the
                        # scheduling proof (it replies only after its
                        # create_task) — commit BEFORE touching the body, so
                        # a lost/truncated body can't roll back a reservation
                        # whose run is already live (the run's report-back
                        # would find no origin and be dropped).
                        slot.commit()
                        try:
                            body = await resp.json()
                        except (aiohttp.ClientError, ValueError, TimeoutError):
                            logger.warning(
                                "Hand-off dispatch response body lost after "
                                "success status 200; treating as dispatched"
                            )
                            body = {"status": "dispatched"}
                        if not isinstance(body, dict) or body.get("status") not in (
                            "dispatched",
                            "steered",
                        ):
                            # A 200 carrying a contradictory body: the status
                            # proof stands (never roll back), but don't claim
                            # success — reconcile below.
                            ambiguous_error = "dispatch_failed"
                        else:
                            run_id = body.get("run_id")
                            steered = body.get("status") == "steered"
                            steer_id = body.get("steer_id") if steered else None
                            runs_at = _RunsAt.of_reply(body)
        except asyncio.CancelledError:
            # Cancellation mid-exchange (the dispatching turn cancelled, worker
            # shutdown) is as ambiguous as a lost response: the endpoint may
            # already have scheduled the run, so commit before propagating —
            # UNLESS the outcome was already definitively rejected and the
            # cancel merely landed as the response and session closed.
            if not rejected:
                slot.commit()
            raise
        except (aiohttp.ClientConnectorError, aiohttp.InvalidURL) as e:
            # The request provably never reached the endpoint, so rolling the
            # reservation back is safe.
            logger.error(f"Hand-off dispatch connection failed: {e}")
            return error_command("dispatch_failed", tool_call_id, **handed_to)
        except (aiohttp.ClientError, ValueError) as e:
            logger.error(f"Hand-off dispatch HTTP error: {e}")
            ambiguous_error = "dispatch_failed"
        except TimeoutError:
            logger.error("Hand-off dispatch timed out")
            ambiguous_error = "dispatch_timeout"

        if ambiguous_error is not None:
            # Settle the unknown against the endpoint's admission marker,
            # scoped to THIS dispatch's generation (the endpoint stamps the
            # POST's origin_dispatch_gen into the marker and refuses to
            # schedule if the write fails). The oracle is POSITIVE-ONLY:
            # confirmation upgrades to plain success; anything less retains
            # the reservation as unknown (TTL-bounded, orphan-reaped once
            # the origin lapses). Reconciliation NEVER rolls back — the only
            # sound rollback receipts are a definitive HTTP status (the
            # >=400 branch) or a provably-undelivered connection, both
            # handled above. In particular a continuation must not roll back
            # on a foreign/absent marker: our own admission may stamp
            # moments later, and destroying the provisional origin then
            # orphans a LIVE run's report-back (the retained-but-409'd
            # alternative merely wedges one cap slot until the origin TTL).
            if slot.wired:
                expected_gen = slot.dispatch_gen
            elif not is_continuation:
                # Unwired fresh pair: the thread id was minted by this call,
                # so ANY marker on it can only be our own admission.
                expected_gen = None
            else:
                # Unwired continuation: no identity to match — a marker
                # proves only that SOME run held the thread. Unprovable;
                # retain without probing.
                slot.commit()
                return _unknown_dispatch_command(
                    ambiguous_error, thread_id, workspace_id, tool_call_id, handed_to
                )
            try:
                confirmed = await _confirm_dispatch_admission(
                    thread_id, expected_gen
                )
            except asyncio.CancelledError:
                # Cancelled mid-probe: still unknown — retain.
                slot.commit()
                raise
            slot.commit()
            if not confirmed:
                return _unknown_dispatch_command(
                    ambiguous_error, thread_id, workspace_id, tool_call_id, handed_to
                )
            # The lost reply was a real acceptance of THIS request, of which
            # nothing more is known.
            run_id, steered, steer_id, runs_at = None, False, None, None
        else:
            slot.commit()

    # The handle is read once the reservation is let go, so the wait for a new
    # thread's handle holds no lock. The card for a pre-approved hand-off is
    # drawn from this result, since no approval request carried the
    # workspace's name.
    result = {
        "success": True,
        "workspace_id": workspace_id,
        "workspace_name": workspace_name,
        "thread_id": thread_id,
        "status": "steered" if steered else "dispatched",
        "report_back": slot.wired,
    }
    # The handle the agent calls the thread by, beside the id the app reads.
    from src.server.services import thread_handles

    handle = await _handle(thread_id, new=not is_continuation)
    if handle:
        result["handle"] = handle
    if model:
        result["model"] = model
    if effort:
        result.update(_effort_result(effort, runs_at))
    # An absent field alone would leave the caller with its own proposal.
    if inherit:
        result["user_chose_to_inherit"] = inherit
    if steered:
        result["note"] = (
            "The analyst is mid-turn: it takes this in before its next "
            "step, or as its next turn if that one ends first."
        )
    if run_id:
        # What a later stop names, so it ends this hand-off and never a turn
        # started in the thread since. Absent when the body was lost; the
        # stop then takes whatever the thread runs.
        result["run_id"] = run_id
    if preapproved:
        result["preapproved"] = True
    if handle and thread_handles.is_placeholder(handle):
        # Said here, where it happens: a later report-back shows the thread by
        # the words that replaced this handle.
        result["handle_note"] = PLACEHOLDER_NOTE
    # The steer's row names the run that takes the hand-off in if ``run_id``
    # ends before reading it, and ``runs_on`` the model and level the turn it
    # started runs on. The view reads them from the artifact, which the model
    # never sees.
    artifact: dict = {}
    if steer_id:
        artifact["steer_id"] = steer_id
    if runs_at and runs_at.card:
        artifact["runs_on"] = runs_at.card
    return success_command(result, tool_call_id, artifact=artifact or None)
