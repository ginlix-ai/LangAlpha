"""Claude Code on the user's own computers: the setup token kept on each
machine, and what the backend knows of it.

An own computer (the SSH provider's, a Mac reached through Remote control
included) runs the CLI itself, signed in with the token LangAlpha keeps on
that machine. With none there, the token the user saved in Settings is
relayed where it signs in their turns (``hosted.saved_token_runs``): on a
self-hosted server, and on the platform while the user stores it there. It
is handed to the CLI by fd and never written to the machine.

A token passes through the backend once, from a sign-in or a paste: it is
staged on the machine over its SSH connection's stdin, beside the computer's
own token file, checked there, and renamed over that file only once Claude
serves it; a staged token that does not serve is removed and the token in use
never touched. It is never stored, logged or cached here. What is kept, in Redis under the computer id, is the machine's answer:
whether a token is there, whether Claude served it, and the account and
expiry a sign-in gave it. A status read never wakes or dials a computer
that is asleep or out of reach: it answers with what the machine last said.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass, fields, replace
from datetime import datetime, timezone
from functools import partial
from typing import TYPE_CHECKING, Any, Literal

from harness.core.sandbox.providers._ssh_transport import TRANSPORT_ERRORS, Link, Machine
from harness.core.sandbox.providers.ssh import MUSL_UNSUPPORTED
from harness.core.sandbox.providers.ssh_errors import connect_failure
from harness.core.sandbox.runtime import SandboxTransientError
from src.config.product import get_product
from src.llms.claude_code import ClaudeTurnFailed
from src.server.services.oauth_signin import OAuthRefusal
from src.server.database import claude_code_plan
from src.server.database.claude_code_plan import computer_credential, plan_credential
from src.server.database.computer import get_computer, get_computer_roster, set_computer_setting
from src.server.models.claude_code import ClaudeCodeComputer, ClaudeCodeComputers, ComputerState, Source, State
from src.server.models.computer import ComputerStatus as Lifecycle
from src.server.services.ssh_computers import is_own_computer, machine_id
from src.server.services.ssh_tunnel_reach import tunnel_of
from src.server.services.ssh_computer_info import ssh_info, tunnels_for
from src.utils.cache.redis_cache import get_cache_client

from .checks import CHECK_CLEANUP_S, CHECK_S, CHECKED, SHORT_TTL_S, Held, check_would_bill, in_background, run_check, ttl
from .check_now import CHECK_UNAVAILABLE, PLAN_WRITTEN_S, computer_unreached, held_check, limit_held, not_checkable, unreached, unsaved
from .flow import MACHINE_IO_S, POLICY_BLOCKED, busy, changing, require, rows_on
from .hosted import CLIS_KEY, automatic_clis, chosen_clis, own_clis, saved_token_runs
from .plan import CheckReports, CredentialPlan, UserPlan, plan_views
from .saved import refusal_stamp, refuse, stored_row, token_hash, token_state, usable
from .setup_token import MINT_S, ExchangeTarget, PendingSignIn

if TYPE_CHECKING:
    from harness.agent.claude_code.launcher import Credential
    from harness.agent.claude_code.plan import PlanLog
    from harness.agent.claude_code.ssh_launcher import SSHLauncher

logger = logging.getLogger(__name__)

#: How long a computer's last answer is shown while it cannot be reached.
KEPT_TTL_S = 30 * 24 * 3600
#: How long removing a computer waits for a check or save of its token to end.
REMOVAL_WAIT_S = 30
#: Check now on a machine: dialing it, reading its token file's
#: state, then one check there.
STATUS_CHECK_S = 2 * MACHINE_IO_S + CHECK_S + CHECK_CLEANUP_S
#: A status read on a machine: dialing it, then
#: reading its token file's state.
LOOK_S = 2 * MACHINE_IO_S

#: Why Check now is refused on a computer whose turns sign in with the relayed saved token.
_RELAYS = "This computer signs in with your setup token, so check that."
#: Why a sign-in or a paste is refused, and a turn is refused, on a computer with no perl.
NEEDS_PERL = "Claude Code needs perl on this computer. Install perl, then try again."

#: What a machine's token is, as the backend last found it: a check's answer,
#: or ``none`` (no token there), ``invalid`` (a file there the machine
#: refuses to read: a symlink, another owner, a mode others can read, no text)
#: ``policy`` (an organization's managed Claude Code settings are there,
#: so Claude Code does not run there), ``no_perl`` (no perl there, which a
#: turn starts the CLI with, so no token can be used there, not even a
#: relayed one) or ``unsupported`` (the machine runs musl, which no build of
#: the CLI runs on).
FileState = Literal["works", "refused", "unknown", "none", "invalid", "policy", "no_perl", "unsupported"]
#: The answers of a machine no token can run Claude Code on, and the state each reads as.
_UNRUNNABLE: dict[str, ComputerState] = {
    "policy": "policy_blocked", "no_perl": "needs_perl", "unsupported": "computer_unsupported",
}
#: The answers naming no token file there, unless ``present`` says one is (``_UNRUNNABLE``).
_NO_FILE: tuple[FileState, ...] = ("none", "policy", "no_perl", "unsupported")
#: How a sign-in or a paste is refused where the launcher found Claude Code
#: cannot run, by its ``ClaudeTurnFailed`` kind: the message, with ``{product}``
#: for the product's name, and whether trying again can help.
_NOT_RUNNABLE: dict[str, tuple[str, bool]] = {
    "policy_blocked": (POLICY_BLOCKED, False), "needs_perl": (NEEDS_PERL, True),
    "computer_unsupported": (MUSL_UNSUPPORTED, False),
}


def answer_key(computer_id: str) -> str:
    return f"claude_code:computer:{computer_id}"


def unreached_key(computer_id: str) -> str:
    """Set briefly when a check could not reach the machine, so reads do not dial it again at once."""
    return f"claude_code:computer:{computer_id}:unreached"


def change_lock(computer_id: str) -> str:
    """One change or check of a computer's token at a time, a status read's check included."""
    return f"claude_code:computer_change:{computer_id}"


@dataclass(frozen=True)
class MachineAnswer:
    """A machine's token as last found, never the token itself."""

    file: FileState
    email: str | None = None
    #: ISO 8601. For a pasted token, the latest it can expire.
    expires_at: str | None = None
    checked_at: float = 0.0
    #: Whether a token file of the computer's was there, which ``_UNRUNNABLE`` answers alone do not say.
    present: bool = False
    #: The tokens' folder as the machine spelled it, ``~`` for the login's
    #: home; None where it never said, as in an answer kept before it did.
    folder: str | None = None
    #: Reading a token file refreshes its presence but cannot overrule a turn's verdict.
    inspected_at: float = 0.0

    @property
    def relays(self) -> bool:
        """Whether a turn there would sign in with a relayed token: the
        machine has none of its own a turn would use, and Claude Code can
        run there, with the perl it would be relayed through."""
        return self.file not in CHECKED and self.file not in _UNRUNNABLE

    @property
    def names_file(self) -> bool:
        """Whether a token file of the computer's was there, one the machine refuses to read included."""
        return self.file not in _NO_FILE or self.present

    @property
    def fresh(self) -> bool:
        return time.time() < max(self.checked_at, self.inspected_at) + ttl(self.file)

    @property
    def expired(self) -> bool:
        """Whether the token is past the expiry a sign-in gave it, by which Claude refuses it now."""
        return self.expires_at is not None and datetime.fromisoformat(self.expires_at) <= datetime.now(timezone.utc)

    @property
    def meta(self) -> dict[str, str | None]:
        """What a sign-in told about the token, which the machine does not keep."""
        return {"email": self.email, "expires_at": self.expires_at}


_ANSWER_FIELDS = frozenset(f.name for f in fields(MachineAnswer))


def carried(last: MachineAnswer | None, file: FileState, **found: Any) -> MachineAnswer:
    """An answer of ``file`` and what else the machine said (``found``),
    keeping what the last one knew that the machine does not say again: the
    account and expiry a sign-in gave."""
    if last is None:
        return MachineAnswer(file, **found)
    return replace(last, file=file, **found)


def computer_state(answer: MachineAnswer, relayed: State | None) -> ComputerState:
    """Where Claude Code stands on a computer by its last answer, the one
    reading Settings shows and admission refuses by. ``relayed`` is how the
    token relayed to a machine with none of its own reads, None where none
    is (read only where the answer ``relays``). One where Claude Code
    cannot run (``_UNRUNNABLE``) reads as that whatever its token, since no
    token can fix it, a token left there included. A token file the machine
    refuses reads as ``rejected``, so Settings offers to remove it."""
    if answer.file in _UNRUNNABLE:
        return _UNRUNNABLE[answer.file]
    if answer.file in CHECKED:
        return CHECKED[answer.file]
    if relayed is not None:
        return relayed
    return "rejected" if answer.names_file else "no_token"


async def read_answer(computer_id: str) -> MachineAnswer | None:
    """The computer's last answer, fresh or not. A field no longer known
    here is left out, so an answer kept by an earlier build still reads."""
    raw = await get_cache_client().get(answer_key(computer_id))
    if not isinstance(raw, dict):
        return None
    try:
        return MachineAnswer(**{k: v for k, v in raw.items() if k in _ANSWER_FIELDS})
    except TypeError:
        return None


#: Keeps the answer ARGV[1], or with an empty one drops the kept one, unless
#: the answer kept was checked after ARGV[3]; 1 when it wrote.
_UNLESS_NEWER_LUA = """
local kept = redis.call('get', KEYS[1])
if kept then
  local ok, t = pcall(cjson.decode, kept)
  if ok and type(t) == 'table' and tonumber(t.checked_at) and tonumber(t.checked_at) > tonumber(ARGV[3]) then
    return 0
  end
end
if ARGV[1] == '' then
  redis.call('del', KEYS[1])
else
  redis.call('set', KEYS[1], ARGV[1], 'EX', ARGV[2])
end
return 1
"""


async def keep_answer(computer_id: str, answer: MachineAnswer) -> MachineAnswer:
    """Keep ``answer`` as found now: fresh for its own TTL, shown for ``KEPT_TTL_S``."""
    answer = replace(answer, checked_at=time.time())
    await get_cache_client().set(answer_key(computer_id), asdict(answer), ttl=KEPT_TTL_S)
    return answer


async def forget_answer(computer_id: str) -> None:
    """Drop the computer's answer, so the next read asks the machine again."""
    await get_cache_client().delete(answer_key(computer_id))


async def keep_unless_newer(
    computer_id: str, answer: MachineAnswer | None, since: float, *, inspection: bool = False,
) -> None:
    """Keep ``answer`` as found now, or with None drop the kept one, unless an
    answer was kept after ``since``, in one step with that check: a read then a
    write would let an earlier turn's word land over an answer kept between them."""
    cache = get_cache_client()
    if not (cache.enabled and cache.client):
        return
    if answer is not None:
        answer = replace(answer, inspected_at=time.time()) if inspection else replace(answer, checked_at=time.time())
    value = json.dumps(asdict(answer)) if answer is not None else ""
    try:
        await cache.client.eval(_UNLESS_NEWER_LUA, 1, answer_key(computer_id), value, KEPT_TTL_S, repr(since))
    except Exception as e:  # noqa: BLE001 - as a plain keep, a write Redis refuses only leaves the last answer
        logger.warning(f"[claude_code] could not keep computer_id={computer_id}'s answer: {type(e).__name__}")


class ComputerToken:
    """What a turn on an own computer signs in with, as the backend sees it.

    As the run's ``TokenStore``, ``read`` hands the CLI the user's saved
    token when the machine asks for it, unless Claude is known to refuse it,
    remembering only its hash, and ``refused`` hears that Claude refused it;
    ``announced`` hears whether the machine had a token file of the
    computer's, and ``file_refused`` that Claude refused that file,
    so Settings and admission say so from then on, as ``blocked`` hears that
    an organization's policy is installed there, ``no_perl`` that the
    machine has no perl and ``unsupported`` that it runs musl. None of
    them overrides an answer kept after the turn was built: a token placed
    since is newer than anything this turn found.
    """

    def __init__(self, user_id: str, computer_id: str) -> None:
        self.user_id = user_id
        self.computer_id = computer_id
        self.built_at = time.time()
        self._relayed: tuple[str, datetime] | None = None

    async def _last(self) -> tuple[bool, MachineAnswer | None]:
        """Whether this turn may still change the kept answer, and that answer:
        not once one was kept after the turn was built."""
        last = await read_answer(self.computer_id)
        return last is None or last.checked_at <= self.built_at, last

    async def read(self) -> Credential | None:
        from harness.agent.claude_code.launcher import Credential

        row = await stored_row(self.user_id) if await saved_token_runs(self.user_id) else None
        if row is None or not await usable(row):
            self._relayed = None
            return None
        self._relayed = refusal_stamp(row)
        return Credential(row["access_token"])

    async def announced(self, source: Literal["file", "relay", "none"]) -> None:
        """Keep that the machine had no token file a turn could use when it
        found none, so admission refuses the turns after it that would fail
        unless a saved token is relayed to them. A file the machine refuses
        announces the same, so an answer naming one stays."""
        if source == "file":
            return
        current, last = await self._last()
        if current and (last is None or last.file != "invalid"):
            folder = last.folder if last else None
            await keep_unless_newer(self.computer_id, MachineAnswer("none", folder=folder), self.built_at)

    async def refused(self) -> None:
        if self._relayed is not None:
            await refuse(self.user_id, *self._relayed)
        raise ClaudeTurnFailed("token_refused", "Claude refused the saved setup token relayed to the computer")

    async def file_refused(self) -> None:
        current, last = await self._last()
        if current:
            await keep_unless_newer(self.computer_id, carried(last, "refused"), self.built_at)

    async def blocked(self, present: bool) -> None:
        await self._unrunnable("policy", present)

    async def no_perl(self, present: bool) -> None:
        await self._unrunnable("no_perl", present)

    async def unsupported(self, present: bool) -> None:
        await self._unrunnable("unsupported", present)

    async def _unrunnable(self, file: FileState, present: bool) -> None:
        """The launcher found the machine is one no token can run Claude Code
        on (``_UNRUNNABLE``), so Settings and admission say so until it is
        checked again, and whether a token file is there (``present``), so
        Settings still offers to remove one."""
        current, last = await self._last()
        if current:
            await keep_unless_newer(self.computer_id, carried(last, file, present=present), self.built_at)


async def machine_of(computer: Mapping[str, Any]) -> Machine[Link]:
    """The computer's machine, dialed without starting the computer. Raises when it cannot be reached."""
    from src.server.services.workspace_manager import WorkspaceManager

    return await WorkspaceManager.get_instance().machine_link(dict(computer))


def check_launcher(machine: Machine[Link], user_id: str, token_file: str, *, plan: PlanLog | None = None) -> SSHLauncher:
    """A launcher signed in with the token file ``token_file`` names only, the
    computer's or a staged one, as a check of that token needs, and one that
    never installs the CLI nor waits long for a CLI slot: a check must end
    inside its hold. What it reports of the plan behind the token goes to
    ``plan``: the computer's own token's row, or for a staged one, its
    reports kept until it is placed (``CheckReports``)."""
    from harness.agent.claude_code.ssh_launcher import START_TIMEOUT_S, SSHLauncher

    return SSHLauncher(
        machine, identity=user_id, token_file=token_file, install=False, slot_wait_s=START_TIMEOUT_S, plan=plan,
        dial_wait_s=0,
    )


async def check_machine(
    machine: Machine[Link], user_id: str, computer_id: str, last: MachineAnswer | None, *, verify: bool = False,
    answered: Callable[[], None] = lambda: None, skipped: Callable[[], None] = lambda: None, plan: UserPlan | None = None,
) -> MachineAnswer:
    """Inspect the token file. Only Check now opts into a Claude turn.

    Keep the account and expiry learned at sign-in. A successful explicit
    check past that expiry means a new token has since been placed there.
    Only a request Claude answered spends the hold. Skip a request that
    would cost usage credits the user chose not to spend.
    """
    from harness.agent.claude_code.machine_token import machine_state, token_name

    state = await machine_state(await machine.link(), computer_id)
    found = {"present": state.present, "folder": state.folder}
    if state.file != "file":
        return MachineAnswer(state.file, **found)
    if not verify:
        # Finding a file neither validates it nor clears a refusal from a turn.
        verdict = last.file if last is not None and last.file in CHECKED else "unknown"
        return carried(last, verdict, **found)
    if await check_would_bill(user_id, computer_credential(computer_id)):
        skipped()
        return carried(last, last.file if last is not None and last.file in ("works", "refused") else "works", **found)
    plan = plan or UserPlan(user_id, computer_id)
    try:
        works = await run_check(check_launcher(machine, user_id, token_name(computer_id), plan=plan))
        answered()
        await plan.written()
    except Exception as e:
        logger.info(f"[claude_code] token check could not tell on the machine: {type(e).__name__}")
        return carried(last, "unknown", **found)
    answer = carried(last, "works" if works else "refused", **found)
    return replace(answer, expires_at=None) if works and answer.expired else answer


def _unreached(e: BaseException) -> bool:
    """Whether a failure means the machine was not reached: the dial or the
    connection failed, or it did not answer in time. A machine that answered
    with an error was reached."""
    return connect_failure(e) is not None or isinstance(e, (TimeoutError, SandboxTransientError, *TRANSPORT_ERRORS))


async def check_then_keep(
    user_id: str, computer_id: str, last: MachineAnswer | None, held: Held, *, verify: bool = False,
    answered: Callable[[], None] = lambda: None, skipped: Callable[[], None] = lambda: None, plan: UserPlan | None = None,
) -> MachineAnswer | None:
    """Check the computer's token and keep what was found, unless the hold
    lapsed or a newer answer was kept meanwhile; what was found, or None
    where the machine was not reached."""
    # The roster a listing reads holds no provider_ref, which dialing needs.
    computer = await get_computer(computer_id)
    if computer is None:
        return None
    started = time.time()
    try:
        async with asyncio.timeout(MACHINE_IO_S):
            machine = await machine_of(computer)
        answer = await check_machine(
            machine, user_id, computer_id, last, verify=verify, answered=answered, skipped=skipped, plan=plan,
        )
    except Exception as e:
        if _unreached(e):
            logger.info(f"[claude_code] computer_id={computer_id} not reached for its token check: {type(e).__name__}")
            await get_cache_client().set(unreached_key(computer_id), True, ttl=SHORT_TTL_S)
            return None
        # By its type alone: what the machine said may hold anything.
        logger.warning(f"[claude_code] computer_id={computer_id} could not say how its token stands: {type(e).__name__}")
        answer = last if not verify and last is not None and last.file == "refused" else carried(last, "unknown")
    if await held():
        # A file inspection can be queued behind a turn's refusal. Its result
        # can only replace the answer the listing actually read.
        since = started if verify else (last.checked_at if last else 0)
        # Seeing a file, even on a cold cache, cannot establish that a new
        # token was saved since an ongoing turn began. Keep its version.
        await keep_unless_newer(computer_id, answer, since, inspection=not verify and answer.file in CHECKED)
    return answer


def _kind(computer: Mapping[str, Any]) -> Literal["ssh", "helper"]:
    """``helper`` for a Mac reached through Remote control, else ``ssh``."""
    info = ssh_info(dict(computer))
    return "helper" if info is not None and info.helper else "ssh"


def _awake(computer: Mapping[str, Any], tunnels: dict[str, dict[str, Any]] | None) -> bool:
    """Whether a check may dial the computer: it is running, and a machine
    that connects out through a tunnel has it up."""
    if computer.get("status") != Lifecycle.RUNNING:
        return False
    info = ssh_info(dict(computer), tunnels)
    return info is not None and (info.tunnel_connected is True if tunnel_of(dict(computer)) else True)


#: The states of a computer whose own token a turn there signs in with.
_OWN_TOKEN_WORKS = frozenset({"signed_in", "unverified"})

#: The states of an own computer a turn's CLI runs on: running, stopped (as
#: the idle sweep leaves it), or on its way to either, which a run waits out
#: and then starts it from (``launchers._PickedComputer``).
RUNS_CLI = frozenset({Lifecycle.RUNNING, Lifecycle.STOPPED, Lifecycle.STARTING, Lifecycle.STOPPING})


def _reachable(computer: Mapping[str, Any], tunnels: dict[str, dict[str, Any]] | None) -> bool:
    """Whether a turn's CLI may run on the own computer now: its machine is
    up as far as the server can tell without dialing (a connected tunnel for
    one that connects out, any machine the server dials itself), in any state
    a run starts it from (``RUNS_CLI``), so only a machine out of reach
    reads as offline, never one this server stopped or is starting."""
    if computer.get("status") not in RUNS_CLI:
        return False
    info = ssh_info(dict(computer), tunnels)
    return info is not None and (info.tunnel_connected is True if tunnel_of(dict(computer)) else True)


async def relay_machine(
    computer: dict, tunnels: dict[str, dict[str, Any]] | None,
) -> Machine[Link] | None:
    """Use an online machine even after the idle sweep. Skip computers
    with a separate login, an invalid file or a managed policy."""
    if not _reachable(computer, tunnels):
        return None
    async with asyncio.timeout(MACHINE_IO_S):
        machine = await machine_of(computer)
        async with relay_allowed(await machine.link(), str(computer["computer_id"])) as allowed:
            return machine if allowed else None


@asynccontextmanager
async def relay_allowed(link: Link, computer_id: str) -> AsyncIterator[bool]:
    """Skip signed-in computers before installing. Check again after the
    install and keep the file from being replaced during exchange and use."""
    from harness.agent.claude_code.machine_token import machine_state

    budget = MACHINE_IO_S + MINT_S + CHECK_S + CHECK_CLEANUP_S
    async with changing(change_lock(computer_id), hold_s=budget):
        async with asyncio.timeout(MACHINE_IO_S):
            state = await machine_state(link, computer_id)
        yield state.file == "none"


async def pick_cli_computer(user_id: str, *, conn=None) -> tuple[dict | None, str | None]:
    """The own computer that runs the CLI of the user's turns in workspaces on
    cloud computers: of their own computers, those last found signed in with
    a token of their own, or only where none is, those with no answer kept
    (never checked, or the answer lapsed), in the roster's order
    (``get_computer_roster``), the first that is online now (``_reachable``,
    and no recent dial found it out of reach), so successive turns keep to one
    computer while it stays so. A computer never checked may have no token
    there, so one signed in but offline is named rather than passed over for
    it. One whose answer says its token does not work is never picked, and
    one whose token is past its expiry only where no other is found, so its
    turn is refused for the token (``require_computer_signed_in``) rather
    than for a computer to sign in. Else
    None, with the name of the first so found, offline, where any was. Never
    dials a machine."""
    own = [c for c in await get_computer_roster(user_id, conn=conn) if is_own_computer(c)]
    ids = [str(c["computer_id"]) for c in own]
    cache = get_cache_client()
    answers, unreached = await asyncio.gather(
        asyncio.gather(*(read_answer(i) for i in ids)), asyncio.gather(*(cache.get(unreached_key(i)) for i in ids)),
    )
    works = [(c, a) for c, a in zip(own, answers) if a is not None and computer_state(a, None) in _OWN_TOKEN_WORKS]
    signed_in = [c for c, a in works if not a.expired]
    unknown = [c for c, a in zip(own, answers) if a is None]
    expired = [c for c, a in works if a.expired]
    found = signed_in or unknown or expired
    if not found:
        return None, None
    tunnels = await tunnels_for(user_id, found, conn=conn)
    out_of_reach = {i for i, u in zip(ids, unreached) if u}
    for computer in found:
        if _reachable(computer, tunnels) and str(computer["computer_id"]) not in out_of_reach:
            return computer, None
    return None, found[0]["name"]


def _entry(
    computer: Mapping[str, Any], state: ComputerState, source: Source | None = None, *, own_file: bool = False,
    invalid_file: bool = False, **meta: str | None,
) -> ClaudeCodeComputer:
    """The computer's entry, saying, where its token is the one shown, what a sign-in told of it (``meta``)."""
    return ClaudeCodeComputer(
        computer_id=str(computer["computer_id"]), name=computer.get("name") or "", kind=_kind(computer),
        state=state, source=source, own_file=own_file or source == "machine", invalid_file=invalid_file,
        clis=own_clis(computer),
        clis_automatic=automatic_clis(computer), clis_chosen=chosen_clis(computer) is not None, **meta,
    )


async def _relayed(user_id: str) -> dict | None:
    """The saved token's row, for a machine with none of its own that would sign in with it, where it is relayed."""
    return await stored_row(user_id) if await saved_token_runs(user_id) else None


async def _from_answer(
    computer: Mapping[str, Any], answer: MachineAnswer, saved: dict | None,
) -> ClaudeCodeComputer:
    """The entry an answer reads as (``computer_state``). A machine with no
    usable token of its own signs in with the saved token where that is
    relayed, and reads as it does, still naming a file there it refuses, so
    that can be removed. One where Claude Code cannot run names a token
    there only so it can be removed."""
    relayed = await token_state(saved) if saved and answer.relays else None
    state = computer_state(answer, relayed)
    if relayed is not None:
        return _entry(computer, state, "saved", own_file=answer.names_file, invalid_file=answer.file == "invalid")
    if not answer.names_file:
        return _entry(computer, state)
    meta = answer.meta if answer.file in CHECKED else {}
    return _entry(computer, state, "machine", invalid_file=answer.file == "invalid", **meta)


async def _status(
    user_id: str, computer: Mapping[str, Any], tunnels: dict[str, dict[str, Any]] | None, saved: dict | None,
    *, mark_offline: bool = False,
) -> ClaudeCodeComputer:
    """Only a running, reachable machine can refresh its file state.
    While one worker inspects it locally, reads return checking. Otherwise
    keep the last answer unless the caller needs to mark it offline."""
    computer_id = str(computer["computer_id"])
    if mark_offline and not (_reachable(computer, tunnels) and not await get_cache_client().get(unreached_key(computer_id))):
        return _entry(computer, "offline")
    answer = await read_answer(computer_id)
    if answer is not None and answer.fresh:
        return await _from_answer(computer, answer, saved)
    if _awake(computer, tunnels) and not await get_cache_client().get(unreached_key(computer_id)):
        started = await in_background(
            change_lock(computer_id), LOOK_S, partial(check_then_keep, user_id, computer_id, answer),
        )
        return _entry(computer, "unverified" if started is None else "checking")
    if answer is not None:
        return await _from_answer(computer, answer, saved)
    return _entry(computer, "offline")


async def _off(
    user_id: str, computer: Mapping[str, Any], tunnels: dict[str, dict[str, Any]] | None, *, mark_offline: bool = False,
) -> ClaudeCodeComputer:
    """A computer while Claude Code is off for the user, naming the token it
    last held, which Settings still offers to remove. With no answer kept
    (it lapsed, or Redis lost it) and the computer awake, one worker looks
    in the background for a token file there, never running a check, so a
    token left on the machine is named from the next read on. With
    ``mark_offline``, one no turn could start or reach (``_reachable``), or
    that a recent dial could not reach, reads ``offline``."""
    computer_id = str(computer["computer_id"])
    answer = await read_answer(computer_id)
    unreached = await get_cache_client().get(unreached_key(computer_id))
    reachable = _reachable(computer, tunnels) and not unreached
    if answer is None and _awake(computer, tunnels) and not unreached:
        await in_background(
            change_lock(computer_id), LOOK_S, partial(check_then_keep, user_id, computer_id, None),
        )
    source = "machine" if answer is not None and answer.names_file else None
    return _entry(computer, "off" if reachable or not mark_offline else "offline", source)


async def list_computers(user_id: str, *, mark_offline: bool = False) -> ClaudeCodeComputers:
    """Every own computer of the user's and where Claude Code stands on it;
    ``mark_offline`` tells one out of reach (``_off``, ``_status``)."""
    computers = [c for c in await get_computer_roster(user_id) if is_own_computer(c)]
    if not await rows_on(user_id):
        tunnels = await tunnels_for(user_id, computers)
        entries = await asyncio.gather(*(_off(user_id, c, tunnels, mark_offline=mark_offline) for c in computers))
        return ClaudeCodeComputers(computers=list(entries))
    tunnels, saved, plans = await asyncio.gather(tunnels_for(user_id, computers), _relayed(user_id), plan_views(user_id))
    entries = await asyncio.gather(*(_status(user_id, c, tunnels, saved, mark_offline=mark_offline) for c in computers))
    return ClaudeCodeComputers(computers=[_with_plan(e, plans) for e in entries])


def _with_plan(entry: ClaudeCodeComputer, plans: Mapping[str, CredentialPlan]) -> ClaudeCodeComputer:
    """The entry with the plan behind the token a turn there signs in with,
    and its Check now's hold: the relayed saved token's, else the computer's own."""
    key = plan_credential(entry.source, entry.computer_id) if entry.source else None
    found = plans.get(key) if key else None
    return entry.model_copy(update=found._asdict()) if found else entry


async def set_clis(user_id: str, computer_id: str, clis: int | None) -> ClaudeCodeComputer:
    """Set how many Claude Code CLIs the user's own computer runs at once,
    from its next CLI on, or with None go back to what its memory allows,
    and return its entry as it then stands."""
    await MachineHome.of(user_id, computer_id)
    if await set_computer_setting(computer_id, user_id, CLIS_KEY, clis):
        for entry in (await list_computers(user_id)).computers:
            if entry.computer_id == computer_id:
                return entry
    raise OAuthRefusal(404, "computer_not_found", "Computer not found")


async def check_now(user_id: str, computer_id: str) -> None:
    """Check now on the computer's own token, on the computer (``check_now``),
    under its change hold, so it never runs beside a check or change of the
    token there, and on the answer kept as it stands then. One whose turns
    sign in with the relayed saved token is that token's to check; one
    asleep, or a dial just found out of reach, is refused before its hold
    is taken, and so is one that would be billed to usage credits
    (``check_would_bill``). Only an answer whether Claude serves the token
    spent a request."""
    require(await rows_on(user_id))
    await MachineHome.of(user_id, computer_id)
    async with changing(change_lock(computer_id), hold_s=STATUS_CHECK_S, unavailable=CHECK_UNAVAILABLE) as held:
        last = await read_answer(computer_id)
        if last is not None and last.relays:
            raise not_checkable(_RELAYS)
        computer = await get_computer(computer_id)
        if computer is None or not _awake(computer, await tunnels_for(user_id, [computer])) \
                or await get_cache_client().get(unreached_key(computer_id)):
            raise computer_unreached()
        if await check_would_bill(user_id, computer_credential(computer_id)):
            raise limit_held()
        async with held_check(user_id, computer_credential(computer_id)) as spend:
            plan, skips, spent = UserPlan(user_id, computer_id), [], []

            def answered() -> None:
                spend()
                spent.append(True)

            try:
                async with asyncio.timeout(STATUS_CHECK_S):
                    answer = await check_then_keep(
                        user_id, computer_id, last, held, verify=True, answered=answered, skipped=lambda: skips.append(True), plan=plan,
                    )
            except TimeoutError:
                raise (unsaved() if spent else unreached()) from None
            if skips:
                raise limit_held()
            if answer is None:
                raise computer_unreached()
            if answer.file == "unknown":
                raise unreached()
            if answer.file not in ("works", "refused"):
                raise not_checkable(_RELAYS if answer.relays else "Add a setup token that works first.")
            if not await plan.written(PLAN_WRITTEN_S):
                raise unsaved()


async def remove_for_removed_computer(link: Link, computer_id: str) -> bool:
    """Take a removed computer's token, and any staged for it, off its machine;
    whether one was there.

    Under the computer's change lock, waited for up to ``REMOVAL_WAIT_S``, so
    a check or save in flight ends first. One that outlasts the wait does not
    stop the removal: a save re-reads the computer before putting its token in
    place, and a token staged since is swept by the next write there.
    """
    from harness.agent.claude_code.machine_token import remove_machine_token

    async with changing(change_lock(computer_id), hold_s=MACHINE_IO_S, wait_s=REMOVAL_WAIT_S, required=False):
        try:
            async with asyncio.timeout(MACHINE_IO_S):
                return await remove_machine_token(link, computer_id)
        finally:
            await forget_answer(computer_id)


class MachineHome:
    """A computer's machine, as the flow changes its token: staged beside the
    computer's token file, checked there, and renamed over it only once
    Claude serves it."""

    #: Staging, then renaming in or removing the staged file, and both when a rename fails.
    place_s = 3 * MACHINE_IO_S
    #: Removing the token, then reading how the machine stands.
    remove_s = 2 * MACHINE_IO_S

    def __init__(self, user_id: str, computer: dict[str, Any]) -> None:
        self.user_id = user_id
        self.computer = computer
        self.computer_id = str(computer["computer_id"])
        self.lock = change_lock(self.computer_id)
        self.sign_in = PendingSignIn(f"claude_code:sign_in:{user_id}:{self.computer_id}")
        self.who = f"user_id={user_id} computer_id={self.computer_id}"
        self._machine: Machine[Link] | None = None
        #: The tokens' folder the token was put in, as the machine named it, which ``keep`` records.
        self._folder: str | None = None
        #: What the check of the token being placed reported of its plan.
        self.checked = CheckReports()

    def warm(self) -> None:
        """Nothing: the computer installs its CLI as ``ready`` reaches it."""

    @classmethod
    async def of(cls, user_id: str, computer_id: str) -> MachineHome:
        computer = await get_computer(computer_id)
        if computer is None or str(computer.get("user_id")) != user_id or not is_own_computer(computer):
            raise OAuthRefusal(404, "computer_not_found", "Computer not found")
        return cls(user_id, computer)

    @property
    def machine(self) -> Machine[Link]:
        if self._machine is None:
            raise RuntimeError("ready the home before changing its token")
        return self._machine

    @asynccontextmanager
    async def ready(self, *, install: bool = True) -> AsyncIterator[ExchangeTarget | None]:
        """The machine reached, and with ``install`` readied as a turn's
        launcher readies it: refused where Claude Code cannot run there, and
        the CLI the check runs installed.

        Done before the hold is taken: a first install downloads the CLI,
        which the hold need not cover, and the installer keeps concurrent
        installs apart on the machine itself.
        """
        try:
            async with asyncio.timeout(MACHINE_IO_S):
                self._machine = await machine_of(self.computer)
        except Exception as e:
            failure = connect_failure(e)
            raise OAuthRefusal(
                503, "computer_unreachable",
                failure.for_owner if failure else "This computer could not be reached. Check that it is on, then try again.",
                retryable=True,
            ) from None
        if not install:
            yield None
            return
        from harness.agent.claude_code.machine_token import token_name
        from harness.agent.claude_code.ssh_launcher import SSHLauncher

        token = ComputerToken(self.user_id, self.computer_id)
        launcher = SSHLauncher(
            self._machine, identity=self.user_id, token_file=token_name(self.computer_id),
            on_blocked=token.blocked, on_no_perl=token.no_perl, on_unsupported=token.unsupported, dial_wait_s=0,
        )
        try:
            link = await launcher.ready()
        except Exception as e:
            if isinstance(e, ClaudeTurnFailed) and e.kind in _NOT_RUNNABLE:
                words, retryable = _NOT_RUNNABLE[e.kind]
                message = words.format(product=get_product().name)
                raise OAuthRefusal(400, e.kind, message, retryable=retryable) from None
            logger.warning(f"[claude_code] Claude Code could not be readied on computer_id={self.computer_id}: {type(e).__name__}")
            raise OAuthRefusal(
                503, "cli_unavailable", "Claude Code could not be set up on this computer. Try again.", retryable=True,
            ) from None

        yield ExchangeTarget(link, machine_id(self.computer), self.computer_id)

    @asynccontextmanager
    async def placed(self, token: str, *, held: Held, retryable: bool) -> AsyncIterator[SSHLauncher]:
        """Stage the token beside the computer's and yield a launcher on the
        staged file. Once the check passes, it is renamed over the computer's
        file; on anything else the staged file goes and the token in use stays."""
        from harness.agent.claude_code.machine_token import promote_machine_token, stage_machine_token

        if not await held():
            raise busy()
        try:
            async with asyncio.timeout(MACHINE_IO_S):
                staged = await stage_machine_token(await self.machine.link(), self.computer_id, token)
        except Exception as e:
            logger.warning(f"[claude_code] token write failed on computer_id={self.computer_id}: {type(e).__name__}")
            raise self._write_failed(retryable) from None
        promoted = False
        try:
            yield check_launcher(self.machine, self.user_id, staged, plan=self.checked)
            if not await held():
                raise busy()
            if await get_computer(self.computer_id) is None:
                # Removed meanwhile: its token is not put back on the machine.
                raise OAuthRefusal(404, "computer_not_found", "Computer not found")
            try:
                async with asyncio.timeout(MACHINE_IO_S):
                    self._folder = await promote_machine_token(await self.machine.link(), self.computer_id, staged)
            except Exception as e:
                logger.warning(f"[claude_code] token rename failed on computer_id={self.computer_id}: {type(e).__name__}")
                await forget_answer(self.computer_id)
                raise self._write_failed(retryable) from None
            promoted = True
        finally:
            if not promoted:
                await asyncio.shield(self._discard(staged))

    @staticmethod
    def _write_failed(retryable: bool) -> OAuthRefusal:
        return OAuthRefusal(
            502, "write_failed", f"{get_product().name} could not save the token on this computer. Try again.",
            retryable=retryable,
        )

    async def _discard(self, staged: str) -> None:
        """Remove a staged token: always safe, since nothing else uses it.
        One left behind is swept by the next write there."""
        from harness.agent.claude_code.machine_token import discard_staged_token

        try:
            async with asyncio.timeout(MACHINE_IO_S):
                await discard_staged_token(await self.machine.link(), staged)
        except Exception as e:
            logger.warning(f"[claude_code] could not remove a staged token on computer_id={self.computer_id}: {type(e).__name__}")

    async def keep(
        self, token: str, *, held: Held, email: str | None, expires_at: datetime, token_uuid: str,
    ) -> ClaudeCodeComputer:
        if not await held():
            # Another change may have run since: whatever it did, the machine says.
            await forget_answer(self.computer_id)
            raise busy()
        answer = await keep_answer(
            self.computer_id,
            MachineAnswer("works", email, expires_at.isoformat(), folder=self._folder),
        )
        # The token placed may be another Claude account's.
        await claude_code_plan.forget_plan(self.user_id, computer_credential(self.computer_id), token_digest=token_hash(token))
        await self.checked.keep(UserPlan(self.user_id, self.computer_id))
        logger.info(f"[claude_code] setup token placed on computer_id={self.computer_id} for user_id={self.user_id}")
        # The same token placed again keeps its plan and its Check now's hold.
        plans = await plan_views(self.user_id, [computer_credential(self.computer_id)])
        return _with_plan(_entry(self.computer, "signed_in", "machine", **answer.meta), plans)

    async def current(self) -> ClaudeCodeComputer:
        answer = await read_answer(self.computer_id)
        if answer is None:
            return _entry(self.computer, "checking")
        entry, plans = await asyncio.gather(
            _from_answer(self.computer, answer, await _relayed(self.user_id)), plan_views(self.user_id),
        )
        return _with_plan(entry, plans)

    async def remove(self, *, held: Held) -> None:
        """Remove the token, then keep what the machine says now: its
        organization's policy may have changed since it was last read. A
        hold that lapsed may have let another change in, so then the next
        read asks the machine instead. The token's plan row is forgotten
        last, so a failed write still leaves the answer matching the
        machine."""
        from harness.agent.claude_code.machine_token import machine_state, remove_machine_token

        try:
            async with asyncio.timeout(MACHINE_IO_S):
                removed = await remove_machine_token(await self.machine.link(), self.computer_id)
        except Exception as e:
            logger.warning(f"[claude_code] token removal failed on computer_id={self.computer_id}: {type(e).__name__}")
            await forget_answer(self.computer_id)
            raise OAuthRefusal(
                502, "remove_failed", f"{get_product().name} could not remove the token from this computer. Try again.",
                retryable=True,
            ) from None
        try:
            async with asyncio.timeout(MACHINE_IO_S):
                state = await machine_state(await self.machine.link(), self.computer_id)
        except Exception as e:
            logger.info(f"[claude_code] computer_id={self.computer_id} could not say how it stands after a removal: {type(e).__name__}")
            state = None
        if state is None or state.file == "file" or not await held():
            # The next read asks the machine.
            await forget_answer(self.computer_id)
        else:
            await keep_answer(
                self.computer_id, MachineAnswer(state.file, present=state.present, folder=state.folder),
            )
        await claude_code_plan.forget_plan(self.user_id, computer_credential(self.computer_id))
        logger.info(f"[claude_code] setup token removed={removed} on computer_id={self.computer_id} for user_id={self.user_id}")
