"""Phantom-fence resolution: settling a pair whose watch a never-admitted
generation fenced.

A teardown fenced by a newer dispatch generation leaves the pair to that
generation's lifecycle. One that never got admitted (a lost-409 hand-off)
has no run to drain the pair, so the fenced clear asks
``resolve_orphaned_watch`` to judge it: admitted on the ledger or as a
pre-START intent on the origin, it is left alone; otherwise the memberships
it owns fall and the generation is receipted, so a late admission of it is
refused (``reserve.admit_dispatch_gen``). The receipt set and this resolution are
the only writes to the reservation keys made outside ``reserve``.
"""

from __future__ import annotations

import json
import logging

from src.server.contracts.handoff_keys import (
    ORIGIN_TTL,
    RB_DONE_MAX,
    RB_DONE_TTL,
    decode,
    origin_key,
    rb_done_key,
    rb_resolved_key,
    rb_run_key,
    user_pending_key,
    watch_key,
)

# Same hard-coded logger name request_prep uses — existing log routing keys off it.
logger = logging.getLogger("src.server.handlers.chat_handler")

# How long a resolved-phantom receipt blocks its generation's admission.
# Aligned with _TEARDOWN_TOMBSTONE_TTL: any HTTP admission still in flight
# for a generation that old is dead many times over.
RESOLVED_RECEIPT_TTL = 3600

# Atomic phantom-fence resolution — decide + resolve + receipt in ONE script.
# A separate probe-then-resolve pair races both a newer reservation replacing
# the origin AND the fencer's own late admission; each hazard is closed here:
#   - the origin must still carry EXACTLY the generation that fenced the
#     caller (ARGV[2]) — a moved origin belongs to a newer reservation's
#     lifecycle and is left alone;
#   - the origin's per-contender ``pending_runs`` entries (written by the
#     admission gate, living as long as the origin) are the PRE-START
#     INTENT check: any surviving entry is a same-gen admission mid-priming
#     or running — never phantom. The redundant first-stamp
#     (``admitted_gen``) is honored too, but ``pending_runs`` is the
#     authority — the stamp holder's retract unstamps while siblings remain
#     pending. The DURABLE admission record (a ledger row carrying the
#     generation) is checked by the caller before this script runs; the
#     intent covers only the pre-START window where no row exists yet;
#   - the phantom's generation goes into the resolved-receipt SET FIRST —
#     the endpoint's admission-marker write atomically refuses receipted
#     generations, so resolution vs late admission is a race exactly one
#     side can win;
#   - then the pair's client-facing state resolves, scoped to what the
#     phantom actually OWNS: a membership falls only if this reservation
#     created it (``owns_watch``/``owns_user``) or if the fenced clear's
#     generation is one of the phantom's recorded teardown lineages —
#     ``prev_gen`` (directly displaced; the canonical lost-409 phantom
#     inherits the failing predecessor's pair state, and resolving it IS
#     that predecessor's blocked teardown) or ``owner_gen`` (the carried
#     nearest ancestor certain to produce a clear — everything displaced
#     between it and this phantom was an unadmitted non-owning phantom
#     with no pending delivery, so acting for the owner erases nothing
#     anyone still needs). Pair state
#     inherited past an INTERMEDIATE lineage is left intact — a completed
#     predecessor with a still-queued report-back needs its membership to
#     deliver, and no rollback ever re-adds memberships. The run pointer
#     follows the same authorization: a SURROGATE resolution IS the dying
#     job's whole-pair teardown, which deletes the pointer regardless of
#     generation (mirroring the gated teardown) — memberships must never
#     fall while a pointer nobody can discover survives them; a
#     non-surrogate resolution spares foreign generations' pointers. A
#     drained run id lands on the drained-run discovery list IN THE SAME
#     SCRIPT — a wrapper-side record after the pointer DEL would be lost
#     forever on a crash between the two (the retry finds the pointer
#     already gone).
#     The origin is spared — only a gen-authorized teardown destroys it.
# KEYS: 1=origin 2=watch set|'' 3=user set|''
#       4=run pointer|'' 5=resolved-receipt set 6=drained-run list|''
# ARGV: 1=analyst_thread_id 2=fencer gen 3=receipt ttl 4=done max 5=done ttl
#       6=the fenced clear's own generation ('' = unknown)
# Returns {1, ptr_json|'', watch_removed, user_removed} on resolve;
# {0, reason} on suppress.
ORPHAN_RESOLVE_LUA = """
local o = redis.call('get', KEYS[1])
if not o then return {0, 'origin_gone'} end
local ok, origin = pcall(cjson.decode, o)
if not ok or type(origin) ~= 'table' then return {0, 'origin_unreadable'} end
if origin['dispatch_gen'] ~= ARGV[2] then return {0, 'origin_moved'} end
if origin['admitted_gen'] == ARGV[2] then return {0, 'admitted'} end
if type(origin['pending_runs']) == 'table'
   and next(origin['pending_runs']) ~= nil then
  return {0, 'admitted'}
end
local surrogate = (ARGV[6] ~= ''
  and (origin['prev_gen'] == ARGV[6] or origin['owner_gen'] == ARGV[6]))
redis.call('sadd', KEYS[5], ARGV[2])
redis.call('expire', KEYS[5], tonumber(ARGV[3]))
local watch_removed = 0
local user_removed = 0
if KEYS[2] ~= '' and (origin['owns_watch'] == true or surrogate) then
  watch_removed = redis.call('srem', KEYS[2], ARGV[1])
end
if KEYS[3] ~= '' and (origin['owns_user'] == true or surrogate) then
  user_removed = redis.call('srem', KEYS[3], ARGV[1])
end
local ptr = ''
if KEYS[4] ~= '' then
  local p = redis.call('get', KEYS[4])
  if p then
    local pok, pt = pcall(cjson.decode, p)
    if not surrogate and pok and type(pt) == 'table'
       and type(pt['dispatch_gen']) == 'string'
       and pt['dispatch_gen'] ~= ARGV[2] then
      ptr = ''
    else
      redis.call('del', KEYS[4])
      ptr = p
      if pok and type(pt) == 'table' and type(pt['run_id']) == 'string'
         and KEYS[6] ~= '' then
        redis.call('lrem', KEYS[6], 0, pt['run_id'])
        redis.call('lpush', KEYS[6], pt['run_id'])
        redis.call('ltrim', KEYS[6], 0, tonumber(ARGV[4]) - 1)
        redis.call('expire', KEYS[6], tonumber(ARGV[5]))
      end
    end
  end
end
return {1, ptr, watch_removed, user_removed}
"""


async def resolve_orphaned_watch(
    cache,
    analyst_thread_id: str,
    dispatcher_thread_id: str | None,
    user_id: str | None,
    *,
    fencer_gen: str,
    job_gen: str | None = None,
) -> tuple[bool, str | None]:
    """Durably resolve a pair whose teardown was fenced by a never-admitted
    reservation (lost-409 continuation): the memberships the phantom owns —
    or inherited DIRECTLY from the fenced clear's own dying lineage
    (``job_gen``) — fall, so ``pending_report_back`` flips and the cap slot
    releases; the drained summary run lands on the drained-run list (in the same
    script as the pointer delete, so a wrapper crash can't lose the
    discovery record); and the phantom generation is receipted so its late
    admission is refused. Pair state inherited from an INTERMEDIATE lineage
    is left intact (its delivery may still be queued), and the origin is
    deliberately spared. Admission is judged three ways: the ledger row
    carrying this generation (the durable record, checked first — fails
    CLOSED on a DB error, never resolving on a guess), the origin's
    per-contender ``pending_runs`` intent entries (checked atomically in
    the script, covering every same-gen admission's pre-START window —
    surviving its siblings' retracts), and a post-resolve ledger
    revalidation that restores the dropped memberships if a START raced
    the script (the pre-probe's negatives are not stable through the Redis
    mutation). Idempotent; does not swallow Redis errors (the drainer
    nacks and retries). Returns ``(resolved, drained_run_id)``.
    """
    from src.server.database.runs import lifecycle as tl_db

    try:
        admitted = await _admitted(analyst_thread_id, fencer_gen)
        # A live run on the analyst's thread (any lineage) suppresses too: its
        # own hooks settle the pair, and a surrogate resolution could drop
        # a membership that live delivery still needs (round-13 P0, ledger
        # translation of the old live-marker check).
        live = (
            False if admitted
            else await tl_db.get_active_run(analyst_thread_id) is not None
        )
    except Exception:
        logger.warning(
            f"[HANDOFF_REPORT_BACK] Ledger probe for phantom-fence resolution of "
            f"{analyst_thread_id} (gen {fencer_gen}) failed; suppressing",
            exc_info=True,
        )
        return False, None
    if admitted or live:
        logger.info(
            f"[HANDOFF_REPORT_BACK] Phantom-fence resolution for "
            f"{analyst_thread_id} (gen {fencer_gen}) suppressed: "
            f"{'admitted' if admitted else 'live run'}"
        )
        return False, None

    res = await cache.client.eval(
        ORPHAN_RESOLVE_LUA,
        6,
        origin_key(analyst_thread_id),
        watch_key(dispatcher_thread_id) if dispatcher_thread_id else "",
        user_pending_key(user_id) if user_id else "",
        rb_run_key(dispatcher_thread_id, analyst_thread_id)
        if dispatcher_thread_id
        else "",
        rb_resolved_key(analyst_thread_id),
        rb_done_key(dispatcher_thread_id) if dispatcher_thread_id else "",
        analyst_thread_id,
        fencer_gen,
        RESOLVED_RECEIPT_TTL,
        RB_DONE_MAX,
        RB_DONE_TTL,
        job_gen or "",
    )
    if not (isinstance(res, (list, tuple)) and res and int(res[0])):
        reason = (
            decode(res[1])
            if isinstance(res, (list, tuple)) and len(res) > 1
            else "?"
        )
        logger.info(
            f"[HANDOFF_REPORT_BACK] Phantom-fence resolution for "
            f"{analyst_thread_id} (gen {fencer_gen}) suppressed: {reason}"
        )
        return False, None

    # Post-resolve revalidation: the pre-probe's negatives (no row, no live
    # run) are point-in-time reads that are not stable through the Redis
    # mutation — a START committing in the gap (a same-gen admission, or an
    # ordinary continuation that never touches the gate) needs the
    # memberships this script just dropped. Pair-consuming outbox jobs are
    # serialized per Chief of Staff thread by ordering key, so restoring them before
    # this job completes closes the race; a run cannot reach its own
    # terminal hook inside this gap.
    if await _compensate_if_started(
        cache, analyst_thread_id, dispatcher_thread_id, user_id, fencer_gen, res
    ):
        return False, None
    run_id = None
    ptr_raw = res[1] if len(res) > 1 else None
    if ptr_raw:
        try:
            ptr = json.loads(decode(ptr_raw))
            if isinstance(ptr, dict):
                run_id = ptr.get("run_id")
        except (TypeError, ValueError):
            run_id = None
    return True, run_id


async def _admitted(analyst_thread_id: str, dispatch_gen: str) -> bool:
    """Whether ``dispatch_gen`` is admitted on a ledger row of the analyst's
    thread: at START, or as work steered into a run. Raises on a failed
    read, which the resolver takes as admitted."""
    from src.server.database.runs import lifecycle as tl_db

    return await tl_db.thread_has_dispatch_gen(analyst_thread_id, dispatch_gen)


async def _compensate_if_started(
    cache,
    analyst_thread_id: str,
    dispatcher_thread_id: str | None,
    user_id: str | None,
    fencer_gen: str,
    res,
) -> bool:
    """Detect a START that raced the resolve script
    and restore exactly the memberships it removed. Returns True when
    compensation ran (the caller must treat the resolution as suppressed).
    A failed read restores too, as the pre-script probe suppresses on one:
    a watch kept for nothing waits out the origin TTL, while one dropped
    under a live reader loses its report-back. A failed restore is the
    logged double-fault residual."""
    from src.server.database.runs import lifecycle as tl_db

    try:
        admitted_now = await _admitted(analyst_thread_id, fencer_gen)
        live_now = (
            True if admitted_now
            else await tl_db.get_active_run(analyst_thread_id) is not None
        )
    except Exception:
        logger.warning(
            f"[HANDOFF_REPORT_BACK] Post-resolve ledger revalidation failed for "
            f"{analyst_thread_id} (gen {fencer_gen}); restoring as if admitted",
            exc_info=True,
        )
        admitted_now = True
        live_now = True
    if not (admitted_now or live_now):
        return False

    watch_removed = len(res) > 2 and bool(int(res[2]))
    user_removed = len(res) > 3 and bool(int(res[3]))
    try:
        pipe = cache.client.pipeline()
        if watch_removed and dispatcher_thread_id:
            pipe.sadd(watch_key(dispatcher_thread_id), analyst_thread_id)
            pipe.expire(watch_key(dispatcher_thread_id), ORIGIN_TTL)
        if user_removed and user_id:
            pipe.sadd(user_pending_key(user_id), analyst_thread_id)
            pipe.expire(user_pending_key(user_id), ORIGIN_TTL)
        if admitted_now:
            # The racer was this very generation: un-receipt it so its
            # retransmits aren't refused while its run lives.
            pipe.srem(rb_resolved_key(analyst_thread_id), fencer_gen)
        await pipe.execute()
    except Exception:
        logger.critical(
            f"[HANDOFF_REPORT_BACK] Membership restore after raced resolution "
            f"failed for {analyst_thread_id} (gen {fencer_gen}); report-back for "
            f"the racing run may be lost",
            exc_info=True,
        )
        return True
    logger.warning(
        f"[HANDOFF_REPORT_BACK] Phantom-fence resolution for {analyst_thread_id} "
        f"(gen {fencer_gen}) raced a START; memberships restored "
        f"(watch={watch_removed}, user={user_removed}, "
        f"same_gen={admitted_now})"
    )
    return True
