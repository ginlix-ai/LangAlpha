"""How much a machine may queue on its uplink: sized to what the link was seen
to carry, and shared by what is being read from it."""

from __future__ import annotations

from collections.abc import Callable

import pytest

from src.server.ssh_gateway import uplink
from src.server.ssh_gateway.uplink import MIN_WINDOW, Uplink

KB = 1024


class _Channel:
    _init_recv_window = MIN_WINDOW


class _Link:
    """An uplink on an event loop's clock of its own."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.now = 0.0
        self._due: list[tuple[float, Callable[[], None]]] = []
        monkeypatch.setattr(uplink.asyncio, "get_running_loop", lambda: self)
        self.uplink = Uplink()

    def time(self) -> float:
        return self.now

    def call_later(self, delay: float, call: Callable[[], None]) -> object:
        self._due.append((self.now + delay, call))
        return object()

    def wait(self, seconds: float) -> None:
        until = self.now + seconds
        while due := [d for d in self._due if d[0] <= until]:
            first = min(due, key=lambda d: d[0])
            self._due.remove(first)
            self.now = first[0]
            first[1]()
        self.now = until

    def carry(self, rate: int, seconds: float, *channels: _Channel) -> None:
        """``rate`` bytes a second, from each channel in turn."""
        packet = 4 * KB
        for i in range(int(rate * seconds / packet)):
            self.wait(packet / rate)
            self.uplink.received(channels[i % len(channels)], packet)


@pytest.fixture
def link(monkeypatch: pytest.MonkeyPatch) -> _Link:
    return _Link(monkeypatch)


@pytest.mark.parametrize("rate", [40 * KB, 120 * KB, 1000 * KB])
@pytest.mark.parametrize("readers", [1, 3])
def test_a_link_queues_no_more_than_a_few_seconds_of_what_it_carries(
    link, rate, readers
):
    channels = [_Channel() for _ in range(readers)]
    link.carry(rate, 60, *channels)
    queued = sum(c._init_recv_window for c in channels)
    assert queued / rate <= uplink._QUEUE_S


def test_a_very_slow_link_queues_no_more_than_one_packet_a_channel(link):
    channel = _Channel()
    link.carry(4 * KB, 60, channel)
    assert channel._init_recv_window == MIN_WINDOW


def test_a_fast_link_reaches_the_full_window_within_a_second(link):
    channel = _Channel()
    link.carry(20_000 * KB, 1, channel)
    assert channel._init_recv_window == uplink._MAX_WINDOW


def test_a_fast_link_that_turns_slow_is_cut_back_within_seconds(link):
    channel = _Channel()
    link.carry(20_000 * KB, 5, channel)
    link.carry(40 * KB, 3 * uplink._QUEUE_S, channel)
    assert channel._init_recv_window / (40 * KB) <= uplink._QUEUE_S


def test_a_lone_read_has_the_link_to_itself_beside_connections_with_little_to_say(link):
    reader, quiet = _Channel(), [_Channel() for _ in range(10)]
    for _ in range(40):
        link.carry(4000 * KB, 0.1, reader)
        for channel in quiet:
            link.uplink.received(channel, 100)
    assert reader._init_recv_window == uplink._MAX_WINDOW
    assert {c._init_recv_window for c in quiet} == {MIN_WINDOW}


@pytest.mark.parametrize("ends", ["closes", "goes quiet"])
def test_a_read_that_ends_gives_its_share_back(link, ends):
    staying, ending = _Channel(), _Channel()
    link.carry(400 * KB, 30, staying, ending)
    shared = staying._init_recv_window
    if ends == "closes":
        link.uplink.closed(ending)
    link.carry(400 * KB, 10, staying)
    assert staying._init_recv_window > 1.5 * shared
    if ends == "goes quiet":
        assert ending._init_recv_window == MIN_WINDOW


@pytest.mark.parametrize("idle", [2 * uplink._QUEUE_S, 600])
def test_a_machine_that_went_quiet_starts_over_before_it_speaks_again(link, idle):
    """Its link may have changed meanwhile, and what it last brought, most of
    a round here, says nothing of the link it speaks on now."""
    before, after = _Channel(), _Channel()
    link.carry(20_000 * KB, 5, before)
    link.wait(idle)
    assert before._init_recv_window == MIN_WINDOW

    link.uplink.closed(before)
    for _ in range(20):
        link.carry(40 * KB, 0.5, after)
        assert after._init_recv_window / (40 * KB) <= uplink._QUEUE_S + 1
