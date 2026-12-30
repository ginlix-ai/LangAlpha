"""How much a machine may have on its way to the gateway at once.

Everything a machine sends shares one connection, in order: a file being read
sits ahead of the answer to a keepalive or a channel open. With a fixed
window per channel a slow uplink holds a minute of file, and whoever waits on
an answer gives the machine up as gone while it is busy. Each connection gets a budget instead, about
``_QUEUE_S`` of what its uplink was just seen to carry, split between the
relays that are sending on it.
"""

from __future__ import annotations

import asyncio

import asyncssh

# The longest an answer should wait behind what the machine is sending: well
# inside a worker's wait for a channel open (GATEWAY_CHANNEL_OPEN_TIMEOUT_S).
_QUEUE_S = 3.0
# What a connection starts with.
_START_BUDGET = 64 * 1024
_MAX_BUDGET = 8 * 1024 * 1024
# A channel's least is one full packet, and so is a budget's; its most is
# asyncssh's own default.
MIN_WINDOW = 32 * 1024
_MAX_WINDOW = 2 * 1024 * 1024
# A channel that brought this much in a round is sending. asyncssh tops a
# window up once half of it is used, so one that brought less has no need of
# more than the least.
_SENDING = MIN_WINDOW // 2


class Uplink:
    """One machine connection's budget.

    Sized by rounds. One ends once a budget's worth has arrived, or at the
    first data past ``_QUEUE_S``: a quick one doubles the budget, and a slow
    one cuts it to what fits ``_QUEUE_S`` at the rate just seen. A machine
    that has sent nothing for that long starts over, as its link
    may have changed since; doubling is back at full size within a few round
    trips.

    Every channel opens at ``MIN_WINDOW``, and only those sending in this
    round or the last share the budget. Most relays are pooled connections
    with nothing to say, and a share kept for them would hold a lone read to
    a fraction of a fast link.
    """

    def __init__(self) -> None:
        self._budget = _START_BUDGET
        self._sending: set[asyncssh.SSHTCPChannel] = set()
        # The round so far: when it began, and what each channel brought.
        self._since = 0.0
        self._arrived = 0
        self._brought: dict[asyncssh.SSHTCPChannel, int] = {}
        # When anything last arrived, and the timer that finds the machine
        # idle: running from the first data after a quiet spell.
        self._last = 0.0
        self._idle_check: asyncio.TimerHandle | None = None

    def received(self, channel: asyncssh.SSHTCPChannel, size: int) -> None:
        loop = asyncio.get_running_loop()
        now = self._last = loop.time()
        if self._idle_check is None:
            self._since = now
            self._idle_check = loop.call_later(_QUEUE_S, self._check_idle)
        self._arrived += size
        brought = self._brought[channel] = self._brought.get(channel, 0) + size
        took = now - self._since
        if self._arrived >= self._budget or took > _QUEUE_S:
            self._end_round(took)
        elif brought >= _SENDING and channel not in self._sending:
            self._sending.add(channel)
            self._share()

    def closed(self, channel: asyncssh.SSHTCPChannel) -> None:
        self._brought.pop(channel, None)
        if channel in self._sending:
            self._sending.discard(channel)
            self._share()

    def _check_idle(self) -> None:
        """Start over once nothing has arrived for ``_QUEUE_S``. Done as the
        machine goes quiet, not as it speaks again: asyncssh tops a window up
        before it hands the data over."""
        loop = asyncio.get_running_loop()
        left = self._last + _QUEUE_S - loop.time()
        if left > 0:
            self._idle_check = loop.call_later(left, self._check_idle)
            return
        self._idle_check = None
        self._budget = _START_BUDGET
        self._next_round(set())

    def _end_round(self, took: float) -> None:
        budget = self._budget
        if took < _QUEUE_S / 2:
            budget *= 2
        elif took > _QUEUE_S:
            budget = int(self._arrived * _QUEUE_S / took)
        self._budget = min(_MAX_BUDGET, max(MIN_WINDOW, budget))
        self._since += took
        self._next_round({c for c, b in self._brought.items() if b >= _SENDING})

    def _next_round(self, sending: set[asyncssh.SSHTCPChannel]) -> None:
        for channel in self._sending:
            channel._init_recv_window = MIN_WINDOW
        self._sending = sending
        self._arrived, self._brought = 0, {}
        self._share()

    def _share(self) -> None:
        share = self._budget // max(1, len(self._sending))
        window = min(_MAX_WINDOW, max(MIN_WINDOW, share))
        for channel in self._sending:
            # asyncssh tops a channel's window back up to this as data is
            # taken, and has no public way to change it once open. Lowering it
            # takes nothing back: the machine is granted no more until what it
            # holds is under half the new size.
            channel._init_recv_window = window
