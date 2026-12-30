"""What a turn takes over from the turn before it: the report-back pair of an
interrupted summary, the automation run and the group chat call a resumed or
retried turn answers, and the automation firing of a turn a restart stopped
and whether anyone was watching it, and the speed of a run whose work it
carries on.

Each is a pure function of the attempts the turn may continue, read once at
its start (``prior_attempt``). A read failure fails the turn start: a turn
started without what it carries would leave a pair held until its origin
expires, or send as if it had no run.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Optional

from src.llms.preferences import RunUse
from src.server.contracts.handoff_keys import report_back_meta, report_back_thread_of
from src.server.contracts.status import (
    is_computer_lost_stop,
    is_restart_interrupted,
    restart_resume_expired,
)
from src.server.contracts.turn_kinds import (
    RUN_SPEED_META,
    WAKE_QUERY_TYPES,
    is_notification_type,
    run_unwatched,
)
from src.server.database.runs.hook_jobs import MENTION_RUN_META


@dataclass(frozen=True)
class PriorAttempt:
    """The thread's latest attempt, and the run a retry names (None for a
    turn that retries nothing)."""

    latest: Optional[Dict[str, Any]]
    retried: Optional[Dict[str, Any]]


async def prior_attempt(request, thread_id: str) -> PriorAttempt:
    from src.server.database.runs import lifecycle as tl_db

    retry_of = getattr(request, "retry_of_run_id", None)
    return PriorAttempt(
        latest=await tl_db.get_latest_attempt(thread_id),
        retried=await tl_db.get_run(retry_of) if retry_of else None,
    )


def carried_pair(request, prior: PriorAttempt) -> dict:
    """START metadata naming the pair this turn releases for the summary before it.

    A summary that ends interrupted (an approval card, a question) is waiting on
    the user and releases nothing, and the turn that answers it is a public
    request stripped of the pair. So whichever turn follows on the thread, a
    resume or a message past the interrupt, stamps the summary's pair: it
    releases it when it ends and carries it on when it is interrupted too. The
    dispatch generation travels with it, so the release spares a pair
    dispatched again since. A summary a restart stopped is carried on the same
    way, by the turn that resumes it. A summary names its own pair and takes
    none.
    """
    if getattr(request, "report_back_analyst_thread_id", None):
        return {}
    prev = prior.latest
    if prev is None or not (
        prev.get("status") == "interrupted" or is_restart_interrupted(prev)
    ):
        return {}
    meta = prev.get("metadata") or {}
    analyst_thread_id = report_back_thread_of(meta)
    if not analyst_thread_id:
        return {}
    # Under both spellings, as every run's metadata holds it (``report_back_meta``).
    return {
        **report_back_meta(analyst_thread_id),
        "origin_dispatch_gen": meta.get("origin_dispatch_gen"),
    }


def _continued(request, prior: PriorAttempt) -> Optional[Dict[str, Any]]:
    """The attempt this turn continues, whose request is not the server's
    own and names none of what that attempt carried: the failed or stopped
    run a retry names, the interrupted turn an answer resumes, or, for the
    server's own turn, the turn a restart stopped. None for any other turn:
    a message past the interrupt, an edit or a regenerate is a new turn."""
    if getattr(request, "retry_of_run_id", None):
        prev = prior.retried
        continues = prev is not None and (
            prev.get("status") == "error" or is_restart_interrupted(prev)
        )
    elif getattr(request, "hitl_response", None):
        prev = prior.latest
        continues = prev is not None and prev.get("status") == "interrupted"
    elif getattr(request, "query_type", None) == "system":
        prev = prior.latest
        continues = is_restart_interrupted(prev)
    else:
        return None
    return prev if continues else None


def carried_run(request, prior: PriorAttempt) -> Optional[str]:
    """The run this turn continues, whose group chat calls are this turn's
    from its start (``thread_posts.take_over_calls``), by the same rule its
    stamp is carried by (:func:`carried_mention`)."""
    prev = answers_on(request, prior)
    return str(prev["conversation_response_id"]) if prev else None


def answers_on(request, prior: PriorAttempt) -> Optional[Dict[str, Any]]:
    """The attempt this turn continues (``_continued``) and answers the group
    chat calls of. Past the time its resume may come in, the
    server's own turn is another matter's."""
    prev = _continued(request, prior)
    if (
        prev is not None
        and getattr(request, "query_type", None) == "system"
        and is_restart_interrupted(prev)
        and restart_resume_expired(prev)
    ):
        return None
    return prev


def carried_delivery(request, prior: PriorAttempt) -> dict | None:
    """The config naming the automation run a resumed or retried turn sends for.

    A turn that sends for a run the messaging service holds (the run's own,
    or the report-back of a hand-off from it) has the run in its config, and
    its run row keeps the stamp (``automation_delivery.turn_metadata``), with
    the earlier runs a report-back of several runs' hand-offs names. The
    turn that continues it (``_continued``) takes the run from it. A start
    the service didn't take named no run for the turn to send for. A run a
    restart stopped takes its firing over too (``carried_firing``).
    """
    from src.server.services import automation_delivery

    prev = _continued(request, prior)
    if prev is None:
        return None
    meta = prev.get("metadata") or {}
    run = automation_delivery.read_stamp(meta.get(automation_delivery.DELIVERY_KEY))
    if run is None or not run.held:
        return None
    earlier = automation_delivery.read_stamps(meta.get(automation_delivery.EARLIER_KEY))
    return automation_delivery.turn_configurable(run, earlier)


def carried_mention(request, prior: PriorAttempt) -> dict:
    """START metadata naming the group chat call the turn this one continues
    (``answers_on``) answers, which its fallback is then owed for, with the
    mark of what else that turn took in."""
    prev = answers_on(request, prior)
    stamp = (prev.get("metadata") or {}).get(MENTION_RUN_META) if prev else None
    return {MENTION_RUN_META: stamp} if stamp else {}


def carried_wait(request, prior: PriorAttempt) -> Optional[Dict[str, Any]]:
    """The stopped attempt this turn continues, whose wait for its computer
    goes on in this one (``computer_wait.ComputerWait.begin``), or whose wait
    ran out and whose message is sent again, as old as it is."""
    sent_again = prior.retried if getattr(request, "retry_of_run_id", None) else None
    if is_computer_lost_stop(sent_again):
        return sent_again
    return _continued(request, prior)


def carried_firing(request, prior: PriorAttempt) -> dict:
    """START metadata naming the automation firing of a turn a restart
    stopped, which settled nothing, for the turn that takes it over: its
    retry, or the server's own next turn, the resume or one that took the
    resume's place. The firing settles by this turn's ending instead, as by
    its own run's, and sends what ``carried_delivery`` stamps. A user's
    message past the stop is a turn of their own."""
    if getattr(request, "retry_of_run_id", None):
        prev = prior.retried
    elif getattr(request, "query_type", None) == "system":
        prev = prior.latest
    else:
        return {}
    if not is_restart_interrupted(prev):
        return {}
    meta = prev.get("metadata") or {}
    if not (meta.get("automation_execution_id") and meta.get("automation_id")):
        return {}
    return {key: meta[key] for key in ("automation_execution_id", "automation_id")}


async def turn_speed(
    request, thread: Optional[Dict[str, Any]], thread_id: str, *, resent: bool = False
) -> tuple[Optional[str], RunUse]:
    """The speed a turn asks for, None for its chat's, and what the turn is
    for, whose own setting can stand in front of it (``RunUse``).

    A speed the request names is the turn's. One it does not is that of the
    thread's latest run, on a turn the server posts to go on with it:

    - the resume of a run a restart stopped, or its input sent again
      (``resent``), which is that same run, so no setting stands in front;
    - a report posted right after an automation's run, on what it left going;
    - on a thread an automation started, any such turn until a person writes
      there. In a person's own chat a wake is the chat's.

    A group chat's call is its caller's, whatever ran before it. Asked before
    the turn starts, so it reads the latest run itself.
    """
    query_type = getattr(request, "query_type", None)
    use: RunUse = "wakeup" if query_type in WAKE_QUERY_TYPES else "chat"
    if named := getattr(request, "speed", None):
        return named, "chat"
    report = getattr(request, "report_source", None)
    posted = is_notification_type(query_type) and getattr(report, "kind", None) != "mention"
    if not (posted or resent):
        return None, use
    from src.server.database.conversation.senders import person_wrote
    from src.server.database.runs import lifecycle as tl_db

    latest = await tl_db.get_latest_attempt(thread_id)
    meta = (latest or {}).get("metadata") or {}
    ran = meta.get(RUN_SPEED_META)
    if ran is None:
        return None, use
    if (
        (resent or query_type == "system")
        and is_restart_interrupted(latest)
        and not restart_resume_expired(latest)
    ):
        return ran, "chat"
    if posted and (
        (query_type == "system" and meta.get("automation_id"))
        or ((thread or {}).get("started_by") == "automation" and not await person_wrote(thread_id))
    ):
        return ran, use
    return None, use


def carried_unwatched(request, prior: PriorAttempt) -> Optional[bool]:
    """Whether nobody watched the turn a restart stopped, as recorded on its
    run, for the server's own turn that resumes it; None for any other turn,
    and for a stopped run admitted before the record, which are judged by
    their own request (``is_unwatched_turn``), as every resume was then.

    A stopped turn holds its thread for its resume as long as one may come
    (``holds_notifications``), so the server's own turn on it meanwhile is
    that resume. A person's own turn cut short stays theirs, and one nobody
    watched stays unwatched.
    """
    if getattr(request, "query_type", None) != "system":
        return None
    prev = prior.latest
    if not is_restart_interrupted(prev) or restart_resume_expired(prev):
        return None
    return run_unwatched(prev)


#: Run metadata: when a persistent turn's clock started (epoch seconds), kept
#: across the turns that resume it after a restart.
PERSISTENT_SINCE_META = "persistent_since"


def carried_persistent_since(request, prior: PriorAttempt) -> Optional[float]:
    """When the persistent turn a restart stopped started its clock, for the
    turn that takes it over (its retry, or the server's resume); None for any
    other turn. A restart is the server's doing, so it must not hand the
    work a fresh day."""
    if getattr(request, "retry_of_run_id", None):
        prev = prior.retried
    elif getattr(request, "query_type", None) == "system":
        prev = prior.latest
    else:
        return None
    if not is_restart_interrupted(prev):
        return None
    since = (prev.get("metadata") or {}).get(PERSISTENT_SINCE_META)
    return float(since) if isinstance(since, (int, float)) else None
