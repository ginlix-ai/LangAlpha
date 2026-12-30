"""Keep a computer working when its Python runtime cannot be updated.

A split Linux install builds beside the runtime the computer uses and names
the new one last, so a failed one leaves the old in place. While that still
passes what every start checks, the start goes on with it, as a computer
that stays running through a deploy does. The owner is told why, and the same
recipe is tried again a day later. A new recipe or a repair is tried at once.

``runtime.held`` in the computer's folder is all that remembers it: the recipe
on its first line, the repair request it tried, if any, on its second, and its
file's date is the last try's. An install clears it. The request itself stays
where it is until a reinstall meets it, so no failure can lose one.
"""

from __future__ import annotations

import shlex
from typing import TYPE_CHECKING, Awaitable, Callable

import structlog

from src.config.ssh_release import RuntimeBundle
from . import _ssh_bootstrap as bootstrap
from ._ssh_packages import runtime_probe
from ._ssh_shortfall import InstallShort, Shortfall, redacted
from ._ssh_transport import FramedResult, Link
from .ssh_errors import SSHConnectError
from ..runtime import SandboxTransientError

if TYPE_CHECKING:
    from .ssh_runtime import SSHRuntime

logger = structlog.get_logger(__name__)

# Both registered once per worker by the server, and called with a computer's
# owner and its id: what holds its update, None for nothing, is told to the
# first, and the second says whether this start makes a switch the owner asked for.
RuntimeNoticer = Callable[[str, str, "Shortfall | None"], Awaitable[None]]
SwitchReader = Callable[[str, str], Awaitable[bool]]
_noticer: RuntimeNoticer | None = None
_switch_reader: SwitchReader | None = None


def set_runtime_noticer(noticer: RuntimeNoticer | None, switching: SwitchReader | None = None) -> None:
    global _noticer, _switch_reader
    _noticer, _switch_reader = noticer, switching


async def switching(runtime: SSHRuntime) -> bool:
    """Whether this start makes a switch the owner asked for. Where that can't
    be read it counts as one, which fails with the install's own reason."""
    if _switch_reader is None:
        return False
    try:
        return await _switch_reader(runtime._target.key_owner, runtime.id)
    except Exception as e:  # noqa: BLE001 - the install's failure is the one to report
        logger.warning(
            "Could not read whether the runtime is being switched",
            sandbox_id=runtime.id,
            error=str(e) or type(e).__name__,
        )
        return True


async def tell_owner(runtime: SSHRuntime, shortfall: Shortfall | None) -> None:
    if _noticer is None:
        return
    try:
        await _noticer(runtime._target.key_owner, runtime.id, shortfall)
    except Exception as e:  # noqa: BLE001 - what the owner is shown, never worth a start
        logger.warning(
            "Could not record what the owner is told of the runtime",
            sandbox_id=runtime.id,
            error=str(e) or type(e).__name__,
        )


# Reads computer $D's hold: *w* the recipe that waits, nothing once a day is
# over, *u* the repair request it tried, *q* the one there is.
HELD_SH = f"""w=; u=; {{ {{ read -r w; read -r u; }} < "$D/{bootstrap.HELD_RECORD}"; }} 2>/dev/null || :
[ -n "$(find "$D/{bootstrap.HELD_RECORD}" -mmin -1440 -print 2>/dev/null)" ] || w=
q=; {{ read -r q < "$D/{bootstrap.REPAIR_REQUEST}"; }} 2>/dev/null || :
repair_due() {{ [ -f "$D/{bootstrap.REPAIR_REQUEST}" ] && {{ [ -z "$w" ] || [ "$q" != "$u" ]; }}; }}
"""

# Whether $r, the runtime a computer names, was ever finished. Its browser may
# still be owed.
_FINISHED = f"""{{ [ -s "$r/{bootstrap.STAMP_FILE}" ] ||
  grep -q '^pending_browser=.' "$r/{bootstrap.STAMP_FILE}.layers" 2>/dev/null; }}"""


def held_check(computer: str, plan: RuntimeBundle) -> str:
    """For ``stamp_check_script``, which has set *h*, *s* and ``healthy``:
    prints ``repair`` and the request once one is due, and ``held`` while
    *plan* waits."""
    return f"""D="$HOME/{bootstrap.COMPUTERS}/"{shlex.quote(computer)}; r="$HOME/{bootstrap.RUNTIMES}/$h"
{HELD_SH}# On its recipe, only a repair can wait. Any other hold is of a release rolled
# back, or was written by a worker that had lost the start to one that installed.
if {{ [ ! -f "$D/{bootstrap.REPAIR_REQUEST}" ] || [ "$w" != {plan.fingerprint} ]; }} &&
   grep -qsxF -e {plan.fingerprint} -e pending_browser={plan.fingerprint} "$r/{bootstrap.STAMP_FILE}" "$r/{bootstrap.STAMP_FILE}.layers"; then
  rm -f "$D/{bootstrap.HELD_RECORD}"; w=
fi
if repair_due; then echo "repair $q"; exit 0; fi
if [ -n "$h" ] && [ "$w" = {plan.fingerprint} ] && {_FINISHED} && healthy "$r"; then echo held; exit 0; fi
"""


def keep_script(computer: str, plan: RuntimeBundle, repair: str = "") -> str:
    """Prints ``yes`` once the computer waits on the runtime it has. *repair*
    is the request this install tried, not one that came meanwhile."""
    # A repair that left the runtime alone still has the platform's own files
    # to put back, which is the second half of one (``REPAIR_ASSETS``).
    # A disk too full for the record only brings the next try forward.
    # No lock: another computer's install may hold it for as long as one takes.
    # A named runtime is never collected, and ``held_check`` drops a hold that
    # an install has overtaken.
    # An ordinary start's checks: one module broken in a runtime that started
    # yesterday is no reason to stop the computer today.
    options = (plan.groups or frozenset()) - bootstrap.MINIMAL_GROUPS
    return f"""umask 077
L="$HOME/{bootstrap.STATE_DIR}"; D="$HOME/{bootstrap.COMPUTERS}/"{shlex.quote(computer)}; t={shlex.quote(repair)}
{runtime_probe(minimal=bool(plan.groups), options=options, thorough=False)}
r=; {{ read -r r < "$D/{bootstrap.RUNTIME_RECORD}"; }} 2>/dev/null || :
case "$r" in {bootstrap.NO_RUNTIME}) exit 0 ;; esac
r="$L/runtime/$r"
{_FINISHED} && healthy "$r" || exit 0
put() {{ {{ echo "$2" > "$1.$$"; }} 2>/dev/null && mv -f "$1.$$" "$1" || rm -f "$1.$$"; }}
{HELD_SH}put "$D/{bootstrap.HELD_RECORD}" "{plan.fingerprint}
${{t:-$u}}"
if [ -n "$t" ]; then put "$D/{bootstrap.REPAIR_ASSETS}" "$t"; fi
echo yes
"""


async def _keep(
    runtime: SSHRuntime, link: Link, plan: RuntimeBundle, repair: str, shortfall: Shortfall, output: str
) -> bool:
    """Leave the computer on the runtime it has, if that still works.

    Never for a switch under way: that fails, and the server goes
    back to the choice before it, where one kept would count as made."""
    if await switching(runtime):
        return False
    out = await runtime._run_transfer(link, keep_script(runtime.id, plan, repair), timeout=120)
    kept = out.strip() == "yes"
    logger.warning(
        "Kept the SSH computer on its former runtime" if kept
        else "The SSH computer has no working runtime to stay on",
        sandbox_id=runtime.id,
        kind=shortfall.kind,
        packages=shortfall.packages,
        reason=shortfall.reason,
        failed_in=bootstrap.last_phase(output),
        detail=bootstrap.failure_tail(redacted(output))[-500:] if shortfall.kind == "other" else "",
    )
    if kept:
        await tell_owner(runtime, shortfall)
    return kept


async def install_or_keep(
    runtime: SSHRuntime,
    link: Link,
    plan: RuntimeBundle,
    install: Awaitable[FramedResult | None],
    *,
    repair: str = "",
) -> FramedResult | None:
    """A start's *install* of *plan*, for the request *repair* if one was due.
    When it fails and the runtime the computer has still works, None, so the
    start goes on with that one.

    Raises:
        SSHConnectError: ``runtime_unavailable``, no runtime works, with what
            the owner can do about it.
    """
    try:
        result = await install
    except RuntimeError as e:
        # Nothing was tried on a machine that went away.
        if isinstance(e, SandboxTransientError) or (
            isinstance(e, SSHConnectError) and e.code != "runtime_unavailable"
        ):
            raise
        if await _keep(runtime, link, plan, repair, Shortfall.of(e), str(e)):
            return None
        raise
    if result is None or (result.exit_code == 0 and not result.timed_out):
        await tell_owner(runtime, None)
        return result
    # 75 is another install still running, and no status a lost channel.
    if not result.timed_out and result.exit_code in (None, 75):
        return result
    output = result.stdout.decode(errors="replace")
    shortfall = Shortfall.read(output)
    if await _keep(runtime, link, plan, repair, shortfall, output):
        return None
    if shortfall.kind != "other":
        raise InstallShort(shortfall)
    return result
