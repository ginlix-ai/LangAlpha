"""Report-back dispatch reservation: caps, origin lineage, admission gate.

``reserve()`` is the atomic authority for taking a dispatch slot (cap check +
watch/user membership + origin write in one Lua script) and rolling it back;
``admit_dispatch_gen``/``retract_dispatch_gen`` fence the pre-START window;
the reapers drop members whose origin is gone. All mutation of the
reservation key namespace lives here, but for the phantom-fence resolution
(``phantoms``), which settles a pair a never-admitted generation fenced.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
import uuid
from typing import Literal

from src.server.services.report_back.handoff import pointer
from src.server.services.report_back.handoff import requested_from as RF
from src.server.contracts.handoff_keys import (
    ANALYST_THREAD_FIELD,
    ANALYST_WORKSPACE_FIELD,
    EARLIER_ANALYST_THREAD_FIELD,
    EARLIER_ANALYST_WORKSPACE_FIELD,
    ORIGIN_KIND,
    ORIGIN_THREAD_FIELD,
    ORIGIN_WORKSPACE_FIELD,
    ORIGIN_TTL,
    decode,
    origin_key,
    rb_resolved_key,
    rb_run_key,
    teardown_tombstone_key,
    user_pending_key,
    watch_key,
)

# Same hard-coded logger name request_prep uses — existing log routing keys off it.
logger = logging.getLogger("src.server.handlers.chat_handler")


# Caps on concurrent report-back dispatches (cost/DoS guardrail), enforced as an
# atomic reserve-before-dispatch. Known accepted gap: report_back=False
# dispatches skip reserve() entirely and count against neither cap (bounded only
# by per-dispatch HITL approval).
MAX_DISPATCH_PER_THREAD = 5
MAX_DISPATCH_PER_USER = 10

# The whole reservation (cross-thread check, cap check, membership add, origin
# write) is ONE Lua script, so Redis itself serializes rival dispatches —
# across processes, unlike the asyncio lock this replaces. A phased
# reservation left a window where a concurrent teardown deleted the
# membership between the cap phase and the origin write, wiring a dispatch
# whose completion could never deliver.
# The stored origin gains script-injected lineage fields the orphan
# resolver scopes its destruction by: ``owns_watch``/``owns_user`` (did THIS
# reservation create the membership, or inherit pair state a predecessor's
# pending delivery may still depend on), ``prev_gen`` (the immediately
# displaced generation — it may have been mid-admission and can still
# terminate and send its clear), and ``owner_gen`` (the nearest displaced
# ancestor CERTAIN to be able to produce a teardown: admitted, membership
# creator, or a pre-lineage legacy blob; displacing an unadmitted
# non-owning phantom carries ITS owner_gen through, because a phantom that
# never admits never terminates — without the carry, chained retained
# phantoms would strand the pair to the TTL). A phantom holding either gen
# may act as that lineage's surrogate teardown; one that displaced
# somebody ELSE may not touch the pair. ``prev_origin`` keeps the displaced
# origin itself (one level: its own ``prev_origin`` dropped), so a
# reservation whose reply was lost can still be rolled back.
# KEYS: 1=watch set 2=user pending set 3=origin
# ARGV: 1=analyst_thread_id 2=dispatcher_thread_id 3=max_thread 4=max_user 5=ttl
#       6=origin_json
# Returns {status, added_watch, added_user, prev_origin_json_or_''}.
# ORIGIN_THREAD_FIELD below is substituted with the origin record's field.
RESERVE_LUA = """
local prev = redis.call('get', KEYS[3])
local prev_gen = nil
local owner_gen = nil
if prev then
  local ok, t = pcall(cjson.decode, prev)
  if ok and type(t) == 'table' then
    if t[ORIGIN_THREAD_FIELD] and t[ORIGIN_THREAD_FIELD] ~= ARGV[2] then
      return {'cross', 0, 0, ''}
    end
    if type(t['dispatch_gen']) == 'string' then
      prev_gen = t['dispatch_gen']
      if t['admitted_gen'] == t['dispatch_gen']
         or t['owns_watch'] == true or t['owns_user'] == true
         or t['owns_watch'] == nil then
        owner_gen = t['dispatch_gen']
      elseif type(t['owner_gen']) == 'string' then
        owner_gen = t['owner_gen']
      end
    end
  end
end
local in_watch = redis.call('sismember', KEYS[1], ARGV[1])
local in_user = redis.call('sismember', KEYS[2], ARGV[1])
if in_watch == 0 and redis.call('scard', KEYS[1]) >= tonumber(ARGV[3]) then
  return {'cap_thread', 0, 0, ''}
end
if in_user == 0 and redis.call('scard', KEYS[2]) >= tonumber(ARGV[4]) then
  return {'cap_user', 0, 0, ''}
end
if in_watch == 0 then redis.call('sadd', KEYS[1], ARGV[1]) end
redis.call('expire', KEYS[1], ARGV[5])
if in_user == 0 then redis.call('sadd', KEYS[2], ARGV[1]) end
redis.call('expire', KEYS[2], ARGV[5])
local og = cjson.decode(ARGV[6])
if prev then
  local pok, pt = pcall(cjson.decode, prev)
  if pok and type(pt) == 'table' then
    pt['prev_origin'] = nil
    og['prev_origin'] = cjson.encode(pt)
  else
    og['prev_origin'] = prev
  end
end
og['owns_watch'] = (in_watch == 0)
og['owns_user'] = (in_user == 0)
if prev_gen then og['prev_gen'] = prev_gen end
if owner_gen then og['owner_gen'] = owner_gen end
redis.call('set', KEYS[3], cjson.encode(og), 'EX', ARGV[5])
return {'ok', 1 - in_watch, 1 - in_user, prev or ''}
""".replace("ORIGIN_THREAD_FIELD", f"'{ORIGIN_THREAD_FIELD}'")

# Reservation rollback, CAS'd on OUR minted generation as one script: it
# reverses the origin (restore the stashed previous incarnation, else
# delete) and removes only the memberships THIS reservation added — but
# only while our generation is still the current one. A later dispatch
# that re-wrote the origin, or a teardown that already consumed our
# incarnation, makes this a no-op; in particular the membership SREM must
# never fire after a rival refresh (it would strand the rival's live
# report-back). A restore first consults the teardown tombstone SET (each
# fenced clear records its identity — a scalar was overwritable by a
# second stale clear, losing the one that mattered): a GENERATED
# predecessor is dead iff a clear presenting exactly ITS gen was fenced; a
# LEGACY (gen-less) predecessor is dead if ANY clear was fenced, since
# every teardown is authorized against a gen-less origin. Restoring either
# would resurrect state whose only clear already ran — complete the clear
# instead (whole pair), returning {2, <consumed run pointer or ''>} so the
# caller can record the drained run id the skipped clear never got to.
# KEYS: 1=watch set 2=user pending set 3=origin 4=tombstone set
#       5=run pointer ('' = no dispatcher)
# ARGV: 1=analyst_thread_id 2=minted_gen 3=prev_origin_json ('' = delete)
#       4=added_watch '1'/'0' 5=added_user '1'/'0' 6=ttl
ROLLBACK_RESERVE_LUA = """
local cur = redis.call('get', KEYS[3])
if not cur then return 0 end
local ok, t = pcall(cjson.decode, cur)
if not (ok and type(t) == 'table' and t['dispatch_gen'] == ARGV[2]) then
  return 0
end
if ARGV[3] ~= '' then
  local pok, pt = pcall(cjson.decode, ARGV[3])
  local dead
  if pok and type(pt) == 'table' and type(pt['dispatch_gen']) == 'string' then
    dead = redis.call('sismember', KEYS[4], pt['dispatch_gen']) == 1
  else
    dead = redis.call('scard', KEYS[4]) > 0
  end
  if dead then
    local ptr = ''
    if KEYS[5] ~= '' then
      local pv = redis.call('get', KEYS[5])
      if pv then ptr = pv end
      redis.call('del', KEYS[5])
    end
    redis.call('del', KEYS[3])
    redis.call('del', KEYS[4])
    redis.call('srem', KEYS[1], ARGV[1])
    redis.call('srem', KEYS[2], ARGV[1])
    return {2, ptr}
  end
  redis.call('set', KEYS[3], ARGV[3], 'EX', ARGV[6])
else
  redis.call('del', KEYS[3])
end
if ARGV[4] == '1' then redis.call('srem', KEYS[1], ARGV[1]) end
if ARGV[5] == '1' then redis.call('srem', KEYS[2], ARGV[1]) end
return 1
"""

# Orphan-membership reap: SREM a member iff its origin key no longer
# exists, atomically per member (a rival reserve SADDs the member and SETs
# the origin in one script, so exists-then-srem here can never remove a
# freshly reserved member). Needed because the watch/user SETs are shared
# keys whose TTL every reserve refreshes — a member stranded by a lost
# reserve reply (fail-closed, no rollback) would otherwise outlive its
# origin's TTL indefinitely under active use, permanently eating cap slots.
# KEYS: 1=set 2..n+1=the members' origin keys  ARGV: 1..n=members
REAP_ORPHANS_LUA = """
local removed = 0
for i, member in ipairs(ARGV) do
  if redis.call('exists', KEYS[i + 1]) == 0 then
    removed = removed + redis.call('srem', KEYS[1], member)
  end
end
return removed
"""

# ---------------------------------------------------------------------------
# ACQUIRE: reserve a dispatch slot under the caps + record the analyst's origin
# ---------------------------------------------------------------------------


# A reservation's requests (``RF.KEY``) rewritten while its generation is
# still the pair's; a newer reservation or a teardown makes it a no-op.
# KEYS: 1=origin  ARGV: 1=dispatch_gen 2=requests_json ('' = none)
SET_REQUESTS_LUA = """
local cur = redis.call('get', KEYS[1])
if not cur then return 0 end
local ok, t = pcall(cjson.decode, cur)
if not (ok and type(t) == 'table' and t['dispatch_gen'] == ARGV[1]) then
  return 0
end
if ARGV[2] == '' then t[REQUESTS_FIELD] = nil else t[REQUESTS_FIELD] = cjson.decode(ARGV[2]) end
redis.call('set', KEYS[1], cjson.encode(t), 'KEEPTTL')
return 1
""".replace("REQUESTS_FIELD", f"'{RF.KEY}'")


def _cap_error_thread() -> str:
    return (
        f"too many concurrent analyses on this thread "
        f"(max {MAX_DISPATCH_PER_THREAD}); this one was not started. You will be "
        f"notified when one finishes; dispatch it again then"
    )


def _cap_error_user() -> str:
    return (
        f"too many concurrent analyses running "
        f"(max {MAX_DISPATCH_PER_USER}); try again after one finishes"
    )


# Phantom-refusal admission gate + pre-START intent stamp, ONE script: the
# orphan resolver receipts a generation it resolved as never-admitted — if
# that generation's own HTTP admission then landed, it would run with its
# watch state already erased and its report-back silently dropped. Receipt
# check and stamp are one Redis-side step, so resolution vs late admission
# is a race exactly one side can win.
# The pre-START intent is PER CONTENDER: every admission of the generation
# records its run in ``pending_runs`` on the exact-gen origin blob (KEEPTTL —
# the identity's lifetime), and the resolver defers while ANY entry survives.
# A single first-stamp-wins token is not enough — the Redis first stamper is
# not necessarily the Postgres START winner, so its priming-failure retract
# must not strip the only protection from a same-gen sibling still heading
# to START. The ``admitted_gen``/``admitted_run`` first-stamp is still
# written because ``RESERVE_LUA`` derives displaced-owner lineage from it;
# as a resolver suppressant it is redundant with ``pending_runs`` and NOT
# sufficient alone (the holder's retract unstamps while siblings remain
# pending) — no resolver may ever read only the stamp. The durable
# admission record is the ledger row's
# ``origin_dispatch_gen`` metadata, which ``resolve_orphaned_watch`` checks
# caller-side. A moved/absent origin skips the intent (that lifecycle isn't
# ours to write) but still admits: the run then executes as an ordinary
# turn whose report-back finds the pair settled.
# KEYS: 1=resolved-receipt set 2=origin key
# ARGV: 1=this dispatch generation 2=this admission's run_id
ADMISSION_GATE_LUA = """
if redis.call('sismember', KEYS[1], ARGV[1]) == 1 then return 0 end
local o = redis.call('get', KEYS[2])
if o then
  local ok, origin = pcall(cjson.decode, o)
  if ok and type(origin) == 'table' and origin['dispatch_gen'] == ARGV[1] then
    if origin['admitted_gen'] ~= ARGV[1] then
      origin['admitted_gen'] = ARGV[1]
      origin['admitted_run'] = ARGV[2]
    end
    if type(origin['pending_runs']) ~= 'table' then
      origin['pending_runs'] = {}
    end
    origin['pending_runs'][ARGV[2]] = true
    redis.call('set', KEYS[2], cjson.encode(origin), 'KEEPTTL')
  end
end
return 1
"""

# Intent release after a priming failure: removes ONLY this admission's own
# ``pending_runs`` entry (per-contender — a failing same-gen retransmit can
# never strip a live sibling's protection), plus the legacy stamp iff this
# run holds it (exact CAS). Without the release the resolver would read the
# failed gen as pending until the origin TTL and the phantom never settles.
# KEYS: 1=origin key  ARGV: 1=generation 2=run_id
ADMISSION_RETRACT_LUA = """
local o = redis.call('get', KEYS[1])
if not o then return 0 end
local ok, origin = pcall(cjson.decode, o)
if not ok or type(origin) ~= 'table' then return 0 end
if origin['dispatch_gen'] ~= ARGV[1] then return 0 end
local dirty = false
if origin['admitted_gen'] == ARGV[1] and origin['admitted_run'] == ARGV[2] then
  origin['admitted_gen'] = nil
  origin['admitted_run'] = nil
  dirty = true
end
if type(origin['pending_runs']) == 'table'
   and origin['pending_runs'][ARGV[2]] then
  origin['pending_runs'][ARGV[2]] = nil
  dirty = true
end
if not dirty then return 0 end
redis.call('set', KEYS[1], cjson.encode(origin), 'KEEPTTL')
return 1
"""


async def admit_dispatch_gen(
    analyst_thread_id: str, dispatch_gen: str, run_id: str
) -> bool:
    """Phantom-refusal gate for a dispatched analyst admission, pre-START.

    Refuses a generation the orphan resolver already receipted (its watch
    state is gone — admitting would run a turn whose report-back silently
    drops) and stamps pre-START intent on the origin. Fails CLOSED: an
    unverifiable gate refuses, the caller 503s, and the dispatcher's
    lost-reply probe re-drives it.
    """
    from src.utils.cache.redis_cache import get_cache_client

    cache = get_cache_client()
    if not (cache.enabled and cache.client):
        return False
    try:
        res = await cache.client.eval(
            ADMISSION_GATE_LUA,
            2,
            rb_resolved_key(analyst_thread_id),
            origin_key(analyst_thread_id),
            dispatch_gen,
            run_id,
        )
        return bool(int(res))
    except Exception:
        logger.warning(
            f"[HANDOFF_REPORT_BACK] Admission gate failed for {analyst_thread_id} "
            f"(gen {dispatch_gen}); refusing (retriable)",
            exc_info=True,
        )
        return False


async def retract_dispatch_gen(
    analyst_thread_id: str, dispatch_gen: str, run_id: str
) -> None:
    """Release the pre-START intent stamp after a priming failure.

    Best-effort: a lingering stamp degrades to an origin-TTL-bounded
    'admitted' read (pair waits out the TTL), never to destroying live
    state. Must NOT run on a retransmit-adopt — the adopted run IS this
    generation admitted.
    """
    from src.utils.cache.redis_cache import get_cache_client

    cache = get_cache_client()
    if not (cache.enabled and cache.client):
        return
    try:
        await cache.client.eval(
            ADMISSION_RETRACT_LUA,
            1,
            origin_key(analyst_thread_id),
            dispatch_gen,
            run_id,
        )
    except Exception:
        logger.warning(
            f"[HANDOFF_REPORT_BACK] Intent-stamp retract failed for "
            f"{analyst_thread_id} (gen {dispatch_gen}); stamp decays at origin TTL",
            exc_info=True,
        )



async def reap_listed_orphans(cache, set_key: str, members: list[str]) -> int:
    """SREM the given members from ``set_key`` iff their origin is absent AT
    SCRIPT TIME — the per-member EXISTS inside the Lua is the guard, so a
    reserve landing after the caller's stale read is never touched."""
    if not members:
        return 0
    return int(
        await cache.client.eval(
            REAP_ORPHANS_LUA,
            1 + len(members),
            set_key,
            *[origin_key(m) for m in members],
            *members,
        )
    )


async def _reap_orphan_members(
    cache, dispatcher_thread_id: str | None, user_id: str | None
) -> int:
    """SREM watch/user members whose origin key no longer exists.

    Ran under cap pressure and from the status read, so the common path costs
    nothing: a member without an origin is definitionally dead state —
    origins outlive every legitimate lifecycle stage and fall only at
    teardown or TTL — left behind by a lost reserve reply or a clear that
    couldn't resolve the user. Returns how many members were removed.
    """
    removed = 0
    set_keys = []
    if dispatcher_thread_id:
        set_keys.append(watch_key(dispatcher_thread_id))
    if user_id:
        set_keys.append(user_pending_key(user_id))
    for set_key in set_keys:
        members = [decode(m) for m in (await cache.client.smembers(set_key)) or []]
        removed += await reap_listed_orphans(cache, set_key, members)
    if removed:
        logger.info(
            f"[HANDOFF_REPORT_BACK] Reaped {removed} orphaned dispatch member(s) "
            f"for thread={dispatcher_thread_id} user={user_id}"
        )
    return removed


# In-process serialization of same-pair reservation lifecycles (reserve →
# dispatch → commit/rollback). Without it, two overlapping cycles for ONE
# analyst pair can interleave so the later one's rollback restores the earlier
# incarnation's origin AFTER that incarnation itself already failed —
# resurrecting a reservation no run backs (the gen CAS protects against a
# rollback harming a LIVE rival, but cannot know whether the stashed
# predecessor later rolled back). Same-pair overlap is rare (a duplicate
# dispatch tool call, or a live analyst turn taking in a watched message,
# ``agent_message.watch_for_hold``, while its sender dispatches to that
# analyst), so serializing whole lifecycles is cheap. Cross-process overlap
# remains the documented accepted residual (last-writer-wins), reviewed and
# left standing when 2.4 distributed the rest: the gen CAS keeps a rollback
# from harming a live rival, and a resurrected unbacked reservation (a hold
# that won no message, restored by the dispatch's own rollback after it
# displaced the hold) holds its watch and cap slot until the origin TTL.
_pair_locks: dict[str, tuple[asyncio.Lock, int]] = {}


@contextlib.asynccontextmanager
async def _pair_lock(analyst_thread_id: str):
    lock, refs = _pair_locks.get(analyst_thread_id) or (asyncio.Lock(), 0)
    _pair_locks[analyst_thread_id] = (lock, refs + 1)
    try:
        async with lock:
            yield
    finally:
        held, remaining = _pair_locks[analyst_thread_id]
        if remaining <= 1:
            del _pair_locks[analyst_thread_id]
        else:
            _pair_locks[analyst_thread_id] = (held, remaining - 1)


class _DispatchSlot:
    """Typed outcome of ``reserve()``.

    ``error`` (an over-cap message or ``"dispatch_failed"``) tells the caller to
    abort, and ``cap`` names the cap (``"thread"`` or ``"user"``) when one
    refused it; ``wired`` is True only when watch-set membership is durably in place
    (the completion-time gate can then deliver a report-back). ``commit()`` keeps
    the reservation on the success path; any non-commit exit rolls it back.
    """

    def __init__(self) -> None:
        self.error: str | None = None
        self.cap: Literal["thread", "user"] | None = None
        #: Why a reservation that asked for a watch has none, without an
        #: error: another thread's watch holds the analyst's (``cross``), or
        #: report-backs are off here, with no Redis (``off``).
        self.unwired: Literal["cross", "off"] | None = None
        self.wired: bool = False
        self.dispatch_gen: str | None = None
        self._committed = False
        self._reserved = False
        self._prev_origin_raw: str | None = None
        self._added: dict = {"watch": False, "user": False}
        self._cache = None
        self._dispatcher_thread_id: str | None = None
        self._analyst_thread_id: str | None = None
        self._user_id: str | None = None
        #: The requests found waiting on the pair's report, which this
        #: reservation's own followed; None when it recorded none.
        self._requests_waiting: list[dict] | None = None

    def commit(self) -> None:
        """Mark the dispatch as durably started so the reservation is kept."""
        self._committed = True

    async def record_requests(self, requests: list[dict]) -> None:
        """Record ``requests`` as this reservation's own, in place of those
        it was made with, while its generation is the pair's: for a live
        turn's hold that won fewer messages than it reserved for, whose
        report recalls only those it took in. A failure keeps what was
        recorded."""
        if not (self._reserved and self.dispatch_gen and self._requests_waiting is not None):
            return
        kept = RF.joined(self._requests_waiting, requests)
        try:
            await self._cache.client.eval(
                SET_REQUESTS_LUA,
                1,
                origin_key(self._analyst_thread_id),
                self.dispatch_gen,
                json.dumps(kept) if kept else "",
            )
        except Exception:
            logger.warning(
                f"[HANDOFF_REPORT_BACK] Recording the requests of {self.dispatch_gen} on "
                f"{self._analyst_thread_id} failed; it keeps those it was reserved with",
                exc_info=True,
            )

    async def _undo_lost_reply(self, dispatch_gen: str) -> None:
        """Roll back a reservation whose script reply was lost (an error or
        a cancel after the EVAL went out): the script may have run, and the
        origin it wrote carries what a rollback needs (``prev_origin`` and
        the ``owns_*`` flags), so the gen-CAS'd rollback runs from there.
        Nothing when the origin is not ours: the script never ran, or a
        rival has replaced it since."""
        self._committed = True
        try:
            origin = await self._cache.get_strict(origin_key(self._analyst_thread_id))
            if not (isinstance(origin, dict) and origin.get("dispatch_gen") == dispatch_gen):
                return
            self._reserved, self.dispatch_gen = True, dispatch_gen
            self._prev_origin_raw = origin.get("prev_origin") or None
            self._added = {
                "watch": origin.get("owns_watch") is True,
                "user": origin.get("owns_user") is True,
            }
            await self._rollback()
        except Exception:
            logger.warning(
                f"[HANDOFF_REPORT_BACK] Undoing reservation {dispatch_gen} on "
                f"{self._analyst_thread_id} after a lost reply failed; it decays at "
                f"the origin TTL",
                exc_info=True,
            )

    async def _rollback(self) -> None:
        # One gen-CAS'd script: origin reversed (previous incarnation
        # restored, else deleted) and only OUR added memberships removed,
        # all only while our generation is still current. A rival refresh
        # or an already-run teardown makes the whole thing a no-op — a
        # non-atomic SREM here would strand a rival's live report-back.
        # A tombstone-completed clear ({2, ptr}) hands back the summary-run
        # pointer the fenced teardown never got to record — record it, or a
        # client that missed the wake loses its only discovery path.
        if not (self._reserved and self.dispatch_gen and self._cache is not None):
            return
        try:
            res = await self._cache.client.eval(
                ROLLBACK_RESERVE_LUA,
                5,
                watch_key(self._dispatcher_thread_id),
                user_pending_key(self._user_id),
                origin_key(self._analyst_thread_id),
                teardown_tombstone_key(self._analyst_thread_id),
                rb_run_key(self._dispatcher_thread_id, self._analyst_thread_id)
                if self._dispatcher_thread_id
                else "",
                self._analyst_thread_id,
                self.dispatch_gen,
                self._prev_origin_raw or "",
                "1" if self._added.get("watch") else "0",
                "1" if self._added.get("user") else "0",
                ORIGIN_TTL,
            )
            if (
                isinstance(res, (list, tuple))
                and res
                and int(res[0]) == 2
                and self._dispatcher_thread_id
            ):
                ptr_raw = decode(res[1]) if len(res) > 1 else ""
                run_id = None
                if ptr_raw:
                    try:
                        ptr = json.loads(ptr_raw)
                        if isinstance(ptr, dict):
                            run_id = ptr.get("run_id")
                    except (TypeError, ValueError):
                        run_id = None
                if run_id:
                    await pointer.record_drained_run(
                        self._cache, self._dispatcher_thread_id, run_id
                    )
        except Exception:
            pass


async def _requests_waiting(
    cache, dispatcher_thread_id: str, analyst_thread_id: str
) -> list[dict]:
    """The requests still waiting on the pair's report, which this dispatch's
    own follow.

    A continuation dispatched before the last result was reported folds that
    report into its own: the older job finds a newer run on the thread and
    stands down. Its requests are kept unless a report for the origin's
    generation already claimed the run pointer. Read here, outside the
    script: a Chief of Staff thread runs one turn at a time across workers,
    and that turn's dispatches take ``_pair_lock`` one after another. A live
    analyst turn taking in that thread's watched message reserves the same
    pair from the analyst's own worker (``agent_message.watch_for_hold``),
    so it can overlap a dispatch there; the later script's list then wins,
    and the pair keeps the residual ``_pair_locks`` describes. A failed read
    keeps none, so only this dispatch's request is recorded.
    """
    previous = None
    reported = False
    try:
        previous = await cache.get_strict(origin_key(analyst_thread_id))
        if isinstance(previous, dict):
            claim = await cache.get_strict(
                rb_run_key(dispatcher_thread_id, analyst_thread_id)
            )
            reported = isinstance(claim, dict) and claim.get("dispatch_gen") in (
                None,
                previous.get("dispatch_gen"),
            )
    except Exception:
        logger.debug(
            f"[HANDOFF_REPORT_BACK] Could not read the requests waiting on "
            f"{analyst_thread_id}; recording this dispatch's alone",
            exc_info=True,
        )
        previous = None
    return RF.waiting(
        previous if isinstance(previous, dict) else None,
        dispatcher_thread_id=dispatcher_thread_id,
        reported=reported,
    )


WatchPrecheck = Literal["free", "cross", "cap_thread", "cap_user", "off"]


async def precheck(
    dispatcher_thread_id: str, analyst_thread_id: str, user_id: str
) -> WatchPrecheck:
    """What ``reserve`` would answer for this pair now, taking nothing: for
    a sender told at once whether a report-back it asks for can be set up
    when its message is taken in, later. ``off`` without Redis or on a
    failed read. Over a cap, members whose origin is gone are reaped first,
    as ``reserve`` does."""
    from src.utils.cache.redis_cache import get_cache_client

    cache = get_cache_client()
    if not (cache.enabled and cache.client):
        return "off"
    try:
        origin = await cache.get_strict(origin_key(analyst_thread_id))
        holder = origin.get(ORIGIN_THREAD_FIELD) if isinstance(origin, dict) else None
        if holder not in (None, dispatcher_thread_id):
            return "cross"
        for attempt in range(2):
            full = await _full_cap(cache, dispatcher_thread_id, analyst_thread_id, user_id)
            if full is None or attempt == 1:
                return full or "free"
            if not await _reap_orphan_members(cache, dispatcher_thread_id, user_id):
                return full
    except Exception:
        logger.warning(
            f"[HANDOFF_REPORT_BACK] Precheck for {analyst_thread_id} failed",
            exc_info=True,
        )
        return "off"
    return "free"


async def _full_cap(cache, dispatcher_thread_id, analyst_thread_id, user_id):
    """The cap a new member of the pair would go over, as ``RESERVE_LUA``
    counts: None when there is room, or the analyst is a member already.
    Read in one transaction, as the script reads them: a reserve landing
    between a membership and a count would read as a full set the analyst
    is not in."""
    caps = (
        (watch_key(dispatcher_thread_id), MAX_DISPATCH_PER_THREAD, "cap_thread"),
        (user_pending_key(user_id), MAX_DISPATCH_PER_USER, "cap_user"),
    )
    pipe = cache.client.pipeline(transaction=True)
    for key, _, _ in caps:
        pipe.sismember(key, analyst_thread_id)
        pipe.scard(key)
    read = await pipe.execute()
    for (_, limit, cap), member, size in zip(caps, read[::2], read[1::2]):
        if not member and size >= limit:
            return cap
    return None


@contextlib.asynccontextmanager
async def reserve(
    dispatcher_thread_id: str | None,
    analyst_thread_id: str,
    analyst_workspace_id: str | None,
    dispatcher_workspace_id: str,
    user_id: str,
    *,
    requested_from: dict | list[dict] | None = None,
):
    """Reserve a report-back dispatch slot + record the analyst's origin, as a CM.

    The symmetric partner of ``clear_handoff_report_back``: yields a typed
    ``_DispatchSlot`` and rolls the reservation back on any non-committed
    exit. ``dispatcher_thread_id`` is None for a non-report-back dispatch — a
    no-op slot (nothing reserved/wired) so the dispatch still POSTs. The
    whole reservation (cross-thread check, caps, memberships, origin +
    minted generation) is ONE Redis script — there is no window where a
    concurrent teardown or rival dispatch can observe it half-applied.
    Redis off by config: proceeds unwired (no report-back system at all).
    Script failure, or a cancel while its reply is out: the script's effects
    are unknown, so the origin is read back and the reservation rolled back
    only if it carries our generation (``_DispatchSlot._undo_lost_reply``;
    the script keeps the previous origin on the new one for that), never
    blind; a failure is then ``slot.error = "dispatch_failed"`` and a cancel
    goes on. An undo that cannot run leaves a TTL-bounded leak (an over-cap
    reserve reaps orphaned members once and retries). The whole lifecycle — script
    through the caller's dispatch and commit/rollback — holds an in-process
    per-pair lock so overlapping same-pair cycles can't interleave their
    rollbacks (see ``_pair_lock``).

    ``requested_from`` is where the dispatching turn came from
    (``requested_from.of_turn``), or a list of those for a live turn taking
    in several messages at once. The origin keeps it with the requests still
    waiting on this pair's report, so the report-back turn can say where its
    work was asked for.
    """
    from src.utils.cache.redis_cache import get_cache_client

    slot = _DispatchSlot()
    slot._dispatcher_thread_id = dispatcher_thread_id
    slot._analyst_thread_id = analyst_thread_id
    slot._user_id = user_id

    # Non-report-back dispatch: nothing to reserve or wire.
    if not dispatcher_thread_id:
        yield slot
        return
    cache = get_cache_client()
    if not (cache.enabled and cache.client):
        slot.unwired = "off"
        yield slot
        return
    slot._cache = cache

    async with _pair_lock(analyst_thread_id):
        try:
            # Record origin BEFORE the caller's POST so a watch member's origin
            # exists by the time the analyst's completion can enqueue a report-back.
            # Every reservation cycle mints a NEW dispatch generation: the token
            # rides the dispatch POST into START metadata, and every terminal
            # teardown compares it against the live origin — a stale clear from a
            # PREVIOUS incarnation can then never destroy this one's watch state.
            dispatch_gen = str(uuid.uuid4())
            origin_payload = {
                "origin": ORIGIN_KIND,
                ORIGIN_THREAD_FIELD: dispatcher_thread_id,
                ORIGIN_WORKSPACE_FIELD: dispatcher_workspace_id,
                # Under both spellings: the build before this one reads the
                # earlier one (``EARLIER_ANALYST_THREAD_FIELD``).
                ANALYST_THREAD_FIELD: analyst_thread_id,
                EARLIER_ANALYST_THREAD_FIELD: analyst_thread_id,
                ANALYST_WORKSPACE_FIELD: analyst_workspace_id,
                EARLIER_ANALYST_WORKSPACE_FIELD: analyst_workspace_id,
                "report_back": True,
                "user_id": user_id,
                "dispatch_gen": dispatch_gen,
                # When this dispatch was reserved, which tells the request
                # that handed the work off from a later one.
                "reserved_at": time.time(),
            }
            if requested_from is not None:
                slot._requests_waiting = await _requests_waiting(
                    cache, dispatcher_thread_id, analyst_thread_id
                )
                origin_payload[RF.KEY] = RF.joined(slot._requests_waiting, requested_from)
            status = None
            for attempt in range(2):
                try:
                    res = await cache.client.eval(
                        RESERVE_LUA,
                        3,
                        watch_key(dispatcher_thread_id),
                        user_pending_key(user_id),
                        origin_key(analyst_thread_id),
                        analyst_thread_id,
                        dispatcher_thread_id,
                        MAX_DISPATCH_PER_THREAD,
                        MAX_DISPATCH_PER_USER,
                        ORIGIN_TTL,
                        json.dumps(origin_payload),
                    )
                except BaseException as e:
                    # The reply is lost, but the script may have run: undo it
                    # by our generation, shielded so a cancel cannot cut the
                    # undo short, then carry the cancel on.
                    await asyncio.shield(slot._undo_lost_reply(dispatch_gen))
                    if not isinstance(e, Exception):
                        raise
                    logger.warning(f"[HANDOFF_REPORT_BACK] Failed to reserve dispatch slot: {e}")
                    slot.error = "dispatch_failed"
                    yield slot
                    return
                status = decode(res[0])
                if status not in ("cap_thread", "cap_user") or attempt == 1:
                    break
                # Over cap: reap members stranded without an origin (lost
                # reserve replies etc. — nothing else removes them, and every
                # reserve refreshes the shared SET's TTL) and retry once.
                try:
                    if not await _reap_orphan_members(cache, dispatcher_thread_id, user_id):
                        break
                except Exception:
                    break
            if status == "cap_thread":
                slot.error, slot.cap = _cap_error_thread(), "thread"
                yield slot
                return
            if status == "cap_user":
                slot.error, slot.cap = _cap_error_user(), "user"
                yield slot
                return
            if status == "cross":
                # A different thread already owns this analyst's origin: we
                # can't wire a second one. Nothing was touched; proceed unwired.
                slot.unwired = "cross"
                yield slot
                return
            slot._added = {"watch": bool(res[1]), "user": bool(res[2])}
            slot._prev_origin_raw = decode(res[3]) or None
            slot._reserved = True
            slot.wired = True
            slot.dispatch_gen = dispatch_gen
            yield slot
        finally:
            # Single rollback path: any uncommitted exit (cap-clear, provably
            # undelivered POST) releases the reservation — still under the
            # pair lock, so a queued same-pair reserve observes the settled
            # outcome, never our in-between state. Ambiguous dispatch outcomes
            # (lost body/transport, cancellation mid-exchange) commit first
            # and never reach the rollback.
            if not slot._committed:
                await slot._rollback()
