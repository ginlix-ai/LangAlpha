"""How an SSH machine failed to connect, without the SSH client library.

The server classifies these failures for every provider's errors, so this
module imports nothing that loads asyncssh.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Literal

ConnectErrorCode = Literal[
    "auth_failed",
    # A login refused by an sshd that predates the key line's options.
    "key_line_refused",
    # A login refused by an sshd that takes no key of our key's type.
    "key_type_refused",
    "unreachable",
    "refused",
    "timeout",
    "not_connected",
    "paired_elsewhere",
    "gateway_unreachable",
    "host_key_mismatch",
    "host_key_invalid",
    "unsupported",
    "private_address",
    "root_dir",
    "runtime_unavailable",
    # The machine was reached, and Python could not be set up on it.
    "install_failed",
]
# The codes of a machine that did not answer, as against one that answered and
# refused. ``not_connected`` is a tunneled machine with no tunnel up, and
# ``gateway_unreachable`` the tunnel gateway itself not answering. ``refused``
# is a tunneled machine whose own end turned the connection away (its SSH
# server off), which answered.
UNANSWERED_CODES: frozenset[ConnectErrorCode] = frozenset(
    {"unreachable", "timeout", "not_connected", "gateway_unreachable"}
)
# The codes of a machine that answered and could not be set up to run work:
# a setup file it could not be given, or an install that failed.
SETUP_CODES: frozenset[ConnectErrorCode] = frozenset(
    {"runtime_unavailable", "install_failed"}
)
# Of the unanswered, the ones whose sentence already says what to do: a tunnel that is
# down on the machine's side, or on the service's, which is not the owner's
# machine failing to answer.
_SELF_EXPLAINED_CODES: frozenset[ConnectErrorCode] = frozenset(
    {"not_connected", "gateway_unreachable"}
)
CHECK_MACHINE = (
    "Check that the machine is on and accepts SSH connections, then try again."
)


class TunnelAwayReason(StrEnum):
    """Why a tunneled machine's tunnel is down, as stored on its tunnel,
    shown to its owner and carried in the gateway's refusal of a dial."""

    # What its helper announced before it closed.
    ASLEEP = "asleep"
    SHUT_DOWN = "shut_down"
    STOPPED = "stopped"
    UPDATING = "updating"
    REMOVED = "removed"
    # What its signed failure report showed: the gateway unreachable, or
    # another failure.
    BLOCKED = "blocked"
    FAILING = "failing"
    # It has said nothing for a while.
    SILENT = "silent"


@dataclass(frozen=True)
class TunnelAway:
    """Why a tunneled machine's tunnel is down, and since when, for the
    sentence a dial to it gets. ``helper`` says whether a helper runs there,
    so its owner is pointed at the right thing to check."""

    reason: TunnelAwayReason
    since: datetime | None = None
    helper: bool = False


# -- The tunnel gateway's refusals of a worker's dial --------------------------
# The gateway answers these and a worker words them (``_ssh_connect``), so
# they sit here, where both reach them.

# The reason the gateway gives for a machine with no tunnel open to it, and
# the start of it when it also says why (``not_connected_reason``).
GATEWAY_NOT_CONNECTED = "not connected"
# The last word of that reason when a helper runs on the machine. A gateway
# from before it never sends it, so a worker reads its absence as no helper.
GATEWAY_HELPER_MARK = "helper"
# The reason it gives instead when a newer pairing of the machine, perhaps for
# another account, superseded the tunnel.
GATEWAY_PAIRED_ELSEWHERE = "paired elsewhere"
# And for one connected that did not answer the dial in time.
GATEWAY_NO_ANSWER = "no answer"
# And for one with no tunnel open while the gateway is too new to tell a
# machine that is away from one still connecting back to it: the gateway's
# own restart, not the machine's absence.
GATEWAY_STARTING = "starting"


def not_connected_reason(away: TunnelAway | None) -> str:
    """The gateway's refusal of a dial to a tunnel that is down, saying why
    when it knows: ``GATEWAY_NOT_CONNECTED``, then the reason and when it
    began in Unix seconds, or ``-``, then ``GATEWAY_HELPER_MARK`` when a
    helper runs there."""
    if away is None:
        return GATEWAY_NOT_CONNECTED
    since = str(int(away.since.timestamp())) if away.since else "-"
    mark = f" {GATEWAY_HELPER_MARK}" if away.helper else ""
    return f"{GATEWAY_NOT_CONNECTED} {away.reason} {since}{mark}"


class SSHConnectError(RuntimeError):
    """The machine could not be reached, refused us, or cannot host a computer.

    ``code`` is what a client words its copy from; ``str(exc)`` is a sentence
    the machine's owner can act on, so unlike other provider text it may be
    shown to them. ``computer_id`` names the computer, where the raiser knows
    it, for its ``computer_unreachable`` frame. ``server_version`` is the
    identification string the machine's SSH server sent, when the handshake
    got that far: it tells which key line the server could have taken.
    ``away`` is why a tunneled machine's tunnel is down, where that is known.
    """

    def __init__(
        self,
        code: ConnectErrorCode,
        message: str,
        *,
        computer_id: str | None = None,
        server_version: str = "",
        away: TunnelAway | None = None,
    ) -> None:
        self.code: ConnectErrorCode = code
        self.away = away
        self.computer_id = computer_id
        self.server_version = server_version
        super().__init__(message)

    @property
    def answered(self) -> bool:
        """The machine answered and refused, which is its owner's to fix; one
        that did not answer may on retry."""
        return self.code not in UNANSWERED_CODES

    @property
    def machine_silent(self) -> bool:
        """The machine itself did not answer: asleep, offline or its tunnel
        down. Not the tunnel gateway failing, which is the service's outage,
        retried as one, and nothing the machine's owner can fix."""
        return not self.answered and self.code != "gateway_unreachable"

    @property
    def for_owner(self) -> str:
        """The sentence for the owner, with what to check when it is their
        machine that did not answer."""
        if self.answered or self.code in _SELF_EXPLAINED_CODES:
            return str(self)
        return f"{self} {CHECK_MACHINE}"


class SSHMachineBusy(SSHConnectError):
    """A tunneled machine its tunnel still lists that did not answer a dial in
    time.

    It went to sleep since its tunnel's keepalives last answered, or its
    answer queued behind what it is sending or crawled over a slow link. The
    code stays ``timeout``, which clients word as a machine not answering,
    and the sentence names both causes rather than asking whether it is on.
    """

    def __init__(self, message: str) -> None:
        super().__init__("timeout", message)

    @property
    def for_owner(self) -> str:
        return str(self)


# A computer's id on its machine, as its folder's mark holds it. Only an id
# of this shape is ever named back to the machine as a path.
MACHINE_ID_PATTERN = r"^[0-9a-f]{32}$"


class SSHFolderMarked(SSHConnectError):
    """The folder is the root of a computer whose own files are still on the machine.

    ``owner`` is that computer's id, from the folder's mark. A create that
    names it as ``take_over`` clears that computer from the machine, as its
    removal would have, and takes the folder. ``unfinished`` says that
    computer's setup never finished, so nothing has run there; None where the
    refusal did not look.
    """

    code_name = "folder_marked"

    def __init__(
        self, message: str, owner: str, *, unfinished: bool | None = None
    ) -> None:
        super().__init__("root_dir", message)
        self.owner = owner
        self.unfinished = unfinished

    def detail(self) -> dict[str, str]:
        """The refusal as an API detail, whose ``owner`` a retry takes over."""
        return {"code": self.code_name, "message": str(self), "owner": self.owner}


def connect_failure(exc: BaseException) -> SSHConnectError | None:
    """The :class:`SSHConnectError` behind *exc*, however it was wrapped.

    Follows the chain Python prints: an explicit cause, else the implicit
    context unless ``raise ... from None`` suppressed it.
    """
    seen: BaseException | None = exc
    for _ in range(32):
        if seen is None:
            return None
        if isinstance(seen, SSHConnectError):
            return seen
        seen = seen.__cause__ or (
            None if seen.__suppress_context__ else seen.__context__
        )
    return None


def unreachable_computer_id(exc: BaseException) -> str | None:
    """The computer a failure names as the one that did not answer, when a
    raise on its way up recorded it (an :class:`SSHConnectError`'s
    ``computer_id``, or the turn's stop's ``unreachable_computer_id``), else
    None: the caller then knows it as the turn's own."""
    seen: BaseException | None = exc
    for _ in range(32):
        if seen is None:
            return None
        computer_id = (
            seen.computer_id
            if isinstance(seen, SSHConnectError)
            else getattr(seen, "unreachable_computer_id", None)
        )
        if isinstance(computer_id, str) and computer_id:
            return computer_id
        seen = seen.__cause__ or (None if seen.__suppress_context__ else seen.__context__)
    return None
