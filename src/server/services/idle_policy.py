"""How long a computer stays up once nothing runs on it, for every reader that
follows the idle sweep: the sweep's own window, the command watcher's
after-turn hour, a handed-off command's result, and the data-token sweep's
activity writes.

Three things decide it: how long since a person used it, since a warm start no
message followed, and since unattended work, an automation's or a wakeup's. The
likelier someone is to come back, the longer the stay. The owner's profile
(``Readiness``) sets all three, and its seconds are the deployment's
(``IdleStopConfig``)."""

from datetime import datetime, timedelta, timezone
from typing import Any, Mapping, Optional

from harness.config.core import DaytonaV2Config, E2BConfig, IdleStays, SandboxConfig
from harness.core.sandbox.providers import SELF_STOPPING_KINDS, is_machine_kind

from src.server.contracts.computer_use import ComputerUse
from src.server.contracts.turn_kinds import BACKGROUND_ORIGINS
from src.server.services.computer_usage.causes import current_cause

#: The causes that are not a person's use. A report's turn is not among them:
#: people answer it about as often as a reply.
_USES: dict[str, ComputerUse] = {
    **dict.fromkeys(BACKGROUND_ORIGINS, "unattended"),
    "platform_secret": "unattended",
    "warm": "warm",
}


def use_of(cause: Optional[str]) -> ComputerUse:
    """What a use of a computer for ``cause`` counts as; a person's unless named."""
    return _USES.get(cause or "", "person")


def use_now() -> ComputerUse:
    """What the running work's cause (``computer_cause``) says its use counts
    as, else ``use_of`` it. Work nothing named counts as a person's, the longest
    stay."""
    cause = current_cause()
    if cause is None:
        return use_of(None)
    return cause.use or use_of(cause.name)


#: How far ahead of a provider's own stop the sweep runs, so the server backs up
#: and records the stop rather than finding it done.
_PROVIDER_STOP_LEAD_S = 600


def longest_stay(kind: str, settings: Any) -> int:
    """The most seconds a computer of ``kind`` can be left up unused: its
    provider's ``auto_stop_interval``, less a lead where the provider stops the
    sandbox on its own at that interval; never under five minutes."""
    own_stop = settings.auto_stop_interval
    if kind not in SELF_STOPPING_KINDS:
        return max(own_stop, 300)
    if isinstance(settings, E2BConfig):
        # Its plan caps every timeout it is asked for.
        own_stop = min(own_stop, settings.max_timeout)
    elif isinstance(settings, DaytonaV2Config):
        # A run's limit is renewed by use once half of it is spent, so the last
        # use may leave only that half.
        own_stop = min(own_stop, settings.max_timeout // 2)
    return max(own_stop - _PROVIDER_STOP_LEAD_S, 300)


def stays_offered(sandbox: SandboxConfig) -> Optional[dict[str, IdleStays]]:
    """What each profile comes to on the deployment's own provider, for the
    setting that picks one; None where no computer here is ever stopped."""
    kind = next((k for k in sandbox.creatable_providers() if not is_machine_kind(k)), None)
    if kind is None:
        return None
    longest = longest_stay(kind, sandbox.settings_for(kind))
    return {name: stays.capped(longest) for name, stays in sandbox.idle_stop}


def idle_stop_at(computer: Mapping[str, Any], stays: IdleStays) -> Optional[datetime]:
    """When ``computer`` has waited long enough, on its stamps: the latest of
    the ends its uses each earn it. A computer nothing has stamped has been idle
    since its row last changed; None for a row with no stamp at all."""

    def after(stamp: Optional[datetime], seconds: int) -> Optional[datetime]:
        if stamp is None:
            return None
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=timezone.utc)
        return stamp + timedelta(seconds=seconds)

    ends = [
        after(computer.get("attended_at"), stays.inactive),
        after(computer.get("warmed_at"), stays.warm),
        after(computer.get("last_activity_at"), stays.unattended),
    ]
    known = [end for end in ends if end is not None]
    return max(known) if known else after(computer.get("updated_at"), stays.inactive)


def spared_by_idle_sweep(computer: Mapping[str, Any]) -> bool:
    """Whether the idle sweep never stops ``computer``: an always-on one, or a
    whole machine (``MACHINE_KINDS``). Nothing there stops a command an hour after
    its turn either.

    Raises:
        ValueError: It is not always-on and no provider knows its kind; each
            caller decides what such a computer gets.
    """
    return bool(computer.get("is_always_on")) or is_machine_kind(computer["kind"])
