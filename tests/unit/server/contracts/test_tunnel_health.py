"""A tunneled machine's health: what each thing its helper says leaves
stored, and how the stored row reads to its owner, silence included."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from src.server.contracts import tunnel_health as health
from src.server.contracts.tunnel_health import Stored
from src.server.models.computer_ssh import ComputerSSHHealth, HelperReport

NOW = datetime(2026, 12, 8, 14, 0, tzinfo=timezone.utc)
TUNNEL = "7c9e6679-7425-40de-944b-e07fc1f90ae7"
HELLO = {
    "type": "hello",
    "version": "0.2.0",
    "os": "linux",
    "arch": "x86_64",
    "wsl": True,
    "boot_id": "b",
    "last_run": "clean",
    "last_run_detail": None,
    "uptime_s": 3,
    "slept_s": None,
}
STATE = {"type": "state", "attempts": 7, "last_error": "timed out", "transport": "2022"}
NOTHING = Stored(None, {}, None)


def _report(**body):
    """A report's body as the route hands it on: validated, then as JSON."""
    return HelperReport(**body).model_dump(mode="json")


def _row(**fields):
    """A tunnel row as ``ssh_tunnels`` selects it: settled, down for an hour."""
    return {
        "tunnel_id": TUNNEL,
        "state": "down",
        "live": False,
        "created_at": NOW - timedelta(days=2),
        "connected_at": NOW - timedelta(hours=2),
        "disconnected_at": NOW - timedelta(hours=1),
        "seen_at": NOW - timedelta(hours=1),
        **fields,
    }


class TestWhatIsStored:
    def test_a_hello_and_its_state_make_one_connected_health(self):
        stored = health.fold(NOTHING, [HELLO, STATE], NOW)

        assert (stored.health, stored.since) == ("connected", NOW)
        assert stored.detail == {
            "last_run": "clean",
            "last_run_detail": None,
            "wsl": True,
            "arch": "x86_64",
            "transport": "2022",
            "attempts": 7,
            "last_error": "timed out",
        }
        assert (stored.helper_version, stored.helper_os) == ("0.2.0", "linux")

    def test_a_state_keeps_the_hellos_since_and_a_hello_starts_it_again(self):
        then = NOW - timedelta(minutes=5)
        stored = health.fold(NOTHING, [HELLO], then)

        assert health.fold(stored, [STATE], NOW).since == then
        assert health.fold(stored, [HELLO], NOW).since == NOW

    def test_one_unclean_run_counts_once_however_often_it_reconnects(self):
        """Every hello of a run names how the run before it ended, so its
        reconnects say unclean again; they are the one run, by its start."""
        unclean = {**HELLO, "last_run": "unclean", "last_run_detail": "panicked"}
        stored = NOTHING
        for minutes in range(12):
            at = NOW + timedelta(minutes=minutes)
            stored = health.fold(stored, [{**unclean, "uptime_s": 60 * minutes + 3}], at)

        assert stored.unclean == (NOW - timedelta(seconds=3),)
        assert stored.detail["last_run_detail"] == "panicked"

    def test_a_crash_loop_counts_each_crash(self):
        """A service restarts a crashed helper after about five seconds."""
        unclean = {**HELLO, "last_run": "unclean", "uptime_s": 0}
        stored = NOTHING
        for restart in range(4):
            stored = health.fold(stored, [unclean], NOW + timedelta(seconds=6 * restart))

        assert len(stored.unclean) == 4

    def test_a_hello_written_late_still_lands_on_its_runs_start(self):
        """The gateway says when it heard a hello, and its write can land well
        past the gap that tells runs apart on a busy restart."""
        unclean = {**HELLO, "last_run": "unclean", "uptime_s": 3}
        stored = health.fold(NOTHING, [{**unclean, "heard_at": NOW}], NOW)
        heard = NOW + timedelta(seconds=30)
        reconnect = {**unclean, "uptime_s": 33, "heard_at": heard}
        stored = health.fold(stored, [reconnect], NOW + timedelta(minutes=1))

        assert stored.unclean == (NOW - timedelta(seconds=3),)

    def test_one_hello_written_twice_counts_its_run_once(self):
        """A login's word is written again whenever dials come back to it or
        a connect cleared the row, its hello as heard the first time."""
        unclean = {**HELLO, "last_run": "unclean", "uptime_s": 3, "heard_at": NOW}
        stored = health.spoken(NOTHING, [unclean], NOW)
        stored = health.spoken(stored, [unclean], NOW + timedelta(minutes=1))

        assert stored.unclean == (NOW - timedelta(seconds=3),)

    def test_a_logins_word_leaves_nothing_of_another_logins(self):
        """Dials came back to an older login, which never said its state: the
        newer login's state is not the machine's."""
        newer = health.spoken(NOTHING, [HELLO, STATE], NOW)
        older_hello = {**HELLO, "arch": "aarch64", "wsl": False}

        stored = health.spoken(newer, [older_hello], NOW + timedelta(minutes=1))

        assert stored.health == "connected"
        assert stored.detail == {
            "last_run": "clean",
            "last_run_detail": None,
            "wsl": False,
            "arch": "aarch64",
        }

    def test_a_logins_own_next_word_keeps_when_it_connected(self):
        """A new state from the same login is no new connection; another
        login's word is, connected from when it was written."""
        first = health.spoken(NOTHING, [HELLO], NOW)
        later = NOW + timedelta(minutes=5)

        same = health.spoken(first, [HELLO, STATE], later, continues=True)
        other = health.spoken(first, [HELLO, STATE], later)

        assert same.since == NOW
        assert other.since == later

    def test_a_field_of_another_type_or_too_long_is_not_kept_as_sent(self):
        """A helper is another program: what its owner's computer list reads
        back must have the type the API says, and a bounded length."""
        odd_hello = {**HELLO, "wsl": {"a": 1}, "arch": 7, "last_run_detail": "x" * 9000}
        odd_state = {**STATE, "attempts": "7", "last_error": ["no"], "transport": True}
        stored = health.fold(NOTHING, [odd_hello, odd_state], NOW)

        assert stored.detail["wsl"] is None and stored.detail["arch"] is None
        assert len(stored.detail["last_run_detail"]) == 500
        assert stored.detail["attempts"] is None and stored.detail["last_error"] is None
        assert stored.detail["transport"] is None
        row = _row(live=True, state="live", health="connected", health_since=NOW)
        row["health_detail"] = stored.detail
        ComputerSSHHealth.model_validate(health.read(row, NOW), from_attributes=True)

    @pytest.mark.parametrize("uptime", [1e300, float("inf"), float("nan"), 10**400])
    def test_an_uptime_no_run_could_have_still_folds(self, uptime):
        """One helper's number too large for a timedelta must not fail the
        batch it was written in."""
        unclean = {**HELLO, "last_run": "unclean", "uptime_s": uptime}

        stored = health.fold(NOTHING, [unclean], NOW)

        assert stored.health == "connected"

    def test_each_unclean_run_is_kept_a_day_ten_at_most(self):
        unclean = {**HELLO, "last_run": "unclean"}
        stored = NOTHING
        for minutes in range(12):
            stored = health.fold(stored, [unclean], NOW + timedelta(minutes=minutes))

        assert len(stored.unclean) == 10
        connected = {
            "tunnel_id": TUNNEL,
            "live": True,
            "health": "connected",
            "unclean_runs": list(stored.unclean),
        }
        assert health.read(connected, NOW + timedelta(minutes=12)).crashes_24h == 10
        assert health.read(connected, NOW + timedelta(days=2)).crashes_24h == 0

    def test_only_a_hello_touches_the_crash_history(self):
        stored = health.fold(NOTHING, [{**HELLO, "last_run": "unclean"}], NOW)
        report = _report(checks=[{"name": "tcp_gateway", "ok": False}])

        later = NOW + timedelta(minutes=1)
        assert health.fold(stored, [STATE, {"type": "sleeping"}], later).unclean == stored.unclean
        assert health.from_report(stored, report, later).unclean == stored.unclean

    @pytest.mark.parametrize(
        "message,reason",
        [
            ({"type": "sleeping", "cause": "system sleep"}, "asleep"),
            ({"type": "stopping", "cause": "shutdown"}, "shut_down"),
            ({"type": "stopping", "cause": "stopped"}, "stopped"),
            ({"type": "stopping", "cause": "update"}, "updating"),
            ({"type": "stopping", "cause": "uninstall"}, "removed"),
        ],
    )
    def test_a_farewell_says_why(self, message, reason):
        stored = health.fold(NOTHING, [HELLO, message], NOW)

        assert stored.health == reason
        assert stored.detail == {"cause": message["cause"]}
        assert health.announced(message) == reason

    def test_what_the_gateway_does_not_know_leaves_it_as_it_was(self):
        stored = health.fold(NOTHING, [HELLO], NOW)

        assert health.fold(
            stored,
            [{"type": "stopping", "cause": "restart"}, {"type": "future"}],
            NOW,
        ) == stored
        assert health.announced({"type": "stopping", "cause": "restart"}) is None

    @pytest.mark.parametrize(
        "failed,reason",
        [("tcp_gateway", "blocked"), ("dns_gateway", "blocked"), ("https_api", "failing")],
    )
    def test_a_report_is_blocked_when_the_gateway_is_unreachable(self, failed, reason):
        checks = [
            {"name": name, "ok": name != failed, "failure": None}
            for name in ("dns_gateway", "tcp_gateway", "https_api")
        ]
        report = _report(version="0.2.0", os="linux", checks=checks)
        stored = health.from_report(NOTHING, report, NOW)

        assert stored.health == reason
        assert stored.detail["checks"] == checks
        assert stored.helper_version == "0.2.0"

    @pytest.mark.parametrize(
        "name,failure,reason",
        [
            ("tcp_gateway", "timed_out", "blocked"),
            ("tcp_gateway", "refused", "blocked"),
            ("tcp_gateway", "reset", "blocked"),
            ("wss_gateway", "reset", "failing"),
            ("wss_gateway", "timed_out", "failing"),
        ],
    )
    def test_gateway_handshake_failures_are_not_network_blocks(
        self, name, failure, reason
    ):
        checks = [{"name": name, "ok": False, "failure": failure}]
        stored = health.from_report(NOTHING, _report(checks=checks), NOW)

        assert stored.health == reason
        assert stored.detail["checks"] == checks

    @pytest.mark.parametrize(
        "wss,reason",
        [
            ("timed_out", "blocked"),
            ("dns", "blocked"),
            ("refused", "blocked"),
            ("reset", "failing"),
            ("stalled", "failing"),
            ("http_403", "failing"),
            ("tls", "failing"),
        ],
    )
    def test_a_blocked_port_is_a_block_only_while_nothing_answered_over_443(
        self, wss, reason
    ):
        checks = [
            {"name": "dns_gateway", "ok": True, "failure": None},
            {"name": "tcp_gateway", "ok": False, "failure": "timed_out"},
            {"name": "wss_gateway", "ok": False, "failure": wss},
        ]
        stored = health.from_report(NOTHING, _report(checks=checks), NOW)

        assert stored.health == reason
        assert stored.detail["checks"] == checks


class TestHowItReads:
    def test_connected_only_while_the_tunnel_is_live(self):
        stored = {"health": "connected", "health_since": NOW, "health_detail": {}}

        assert health.read(_row(live=True, state="live", **stored), NOW).reason == "connected"
        # A live tunnel whose helper said nothing of itself is not known.
        assert health.read(_row(live=True, state="live"), NOW) is None

    def test_an_announced_reason_stands_while_down(self):
        since = NOW - timedelta(hours=3)
        reading = health.read(
            _row(health="asleep", health_since=since, health_detail={"cause": "system sleep"}),
            NOW,
        )

        assert (reading.reason, reading.since) == ("asleep", since)
        assert reading.detail == {"cause": "system sleep"}

    def test_a_connected_machine_down_a_while_with_no_word_is_silent(self):
        lost = NOW - timedelta(minutes=16)
        row = _row(health="connected", disconnected_at=lost, seen_at=lost)

        reading = health.read(row, NOW)
        assert (reading.reason, reading.since) == ("silent", lost)
        # Not yet: down under fifteen minutes.
        assert health.read(row, lost + timedelta(minutes=14)) is None

    def test_a_machine_with_no_helper_goes_silent_too(self):
        assert health.read(_row(), NOW).reason == "silent"

    def test_a_gateway_that_lapsed_without_a_disconnect_dates_silence_from_its_last_beat(self):
        seen = NOW - timedelta(minutes=20)
        row = _row(connected_at=NOW - timedelta(hours=1), disconnected_at=None, seen_at=seen)

        assert health.read(row, NOW).since == seen

    def test_a_recent_report_or_a_settling_gateway_keeps_it_from_reading_silent(self):
        assert health.read(_row(reported_at=NOW - timedelta(minutes=5)), NOW) is None
        assert health.read(_row(state="unsettled"), NOW) is None

    @pytest.mark.parametrize("reported", ["blocked", "failing"])
    def test_a_reported_failure_with_no_report_since_reads_silent(self, reported):
        """The helper reports every ten minutes while failing, so fifteen
        without one is the machine gone, not still blocked."""
        last = NOW - timedelta(minutes=16)
        row = _row(
            health=reported,
            health_since=NOW - timedelta(hours=1),
            reported_at=last,
            disconnected_at=NOW - timedelta(hours=1),
        )

        reading = health.read(row, NOW)
        assert (reading.reason, reading.since) == ("silent", last)
        assert health.read(row, last + timedelta(minutes=14)).reason == reported
        assert health.read({**row, "state": "unsettled"}, NOW).reason == reported

    def test_an_update_reads_updating_until_it_runs_long(self):
        row = _row(
            health="updating",
            health_since=NOW - timedelta(minutes=2),
            disconnected_at=NOW - timedelta(minutes=2),
        )

        assert health.read(row, NOW).reason == "updating"
        # An update is back in seconds; five minutes on, it did not come back.
        assert health.read(row, NOW + timedelta(minutes=2)).reason == "updating"
        assert health.read(row, NOW + timedelta(minutes=4)).reason == "silent"

    def test_a_tunnel_paired_elsewhere_or_gone_has_none(self):
        assert health.read(_row(state="paired_elsewhere", health="asleep"), NOW) is None
        assert health.read({"state": "down"}, NOW) is None
        assert health.read(None, NOW) is None

    def test_a_reading_is_what_the_api_carries(self):
        from src.server.models.computer_ssh import ComputerSSHHealth

        unclean = [NOW - timedelta(hours=h) for h in (1, 2, 3, 4, 30)]
        row = _row(
            live=True,
            state="live",
            health="connected",
            health_since=NOW,
            health_detail={"last_run": "unclean", "attempts": 2, "recent_unclean": []},
            unclean_runs=unclean,
            helper_version="0.2.0",
        )

        shown = ComputerSSHHealth.model_validate(health.read(row, NOW), from_attributes=True)
        assert shown.model_dump(exclude_none=True) == {
            "reason": "connected",
            "since": NOW,
            "detail": {"last_run": "unclean", "attempts": 2},
            "helper_version": "0.2.0",
            "crashes_24h": 4,
            "drops_24h": 0,
            "slow": False,
        }

    def test_drops_count_for_a_day_and_a_late_answer_for_minutes(self):
        row = _row(
            live=True,
            state="live",
            health="connected",
            health_since=NOW,
            drops=[NOW - timedelta(hours=h) for h in (1, 23, 25)],
            slow_at=NOW - timedelta(minutes=5),
        )

        reading = health.read(row, NOW)
        assert (reading.drops_24h, reading.slow) == (2, True)
        assert not health.read(row, NOW + timedelta(minutes=15)).slow


class TestAHelperTooOldToSpeak:
    """A helper from before the control channel holds its tunnel but never
    says hello, so the owner is asked to update the app on that machine."""

    def _live(self, up_for: timedelta, **fields):
        return _row(live=True, state="live", connected_at=NOW - up_for, **fields)

    def test_up_a_minute_with_no_hello_is_outdated(self):
        assert health.outdated(self._live(timedelta(seconds=61)), NOW)

    def test_the_first_seconds_before_a_hello_are_not(self):
        assert not health.outdated(self._live(timedelta(seconds=30)), NOW)

    def test_a_hello_on_this_connection_is_not(self):
        row = self._live(timedelta(minutes=5), health="connected", health_since=NOW - timedelta(minutes=5))
        assert not health.outdated(row, NOW)

    def test_a_hello_only_on_an_earlier_connection_is(self):
        # A newer helper said hello once; the one now connected never has.
        row = self._live(timedelta(minutes=5), health="connected", health_since=NOW - timedelta(hours=3))
        assert health.outdated(row, NOW)

    def test_a_tunnel_down_is_not_judged(self):
        assert not health.outdated(_row(), NOW)
        assert not health.outdated(None, NOW)


class TestHowADialIsRefused:
    """The gateway's answer to a dial to a tunnel with no connection open,
    its precedence held in one place."""

    _ASLEEP = {"health": "asleep", "health_since": NOW - timedelta(hours=1)}
    _SAID = int((NOW - timedelta(hours=1)).timestamp())

    @pytest.mark.parametrize(
        "row,refusal",
        [
            (None, "not connected"),
            ({"state": "paired_elsewhere", **_ASLEEP}, "paired elsewhere"),
            ({"state": "unsettled"}, "starting"),
            # Said before it went, which no connect has cleared since.
            ({"state": "unsettled", **_ASLEEP}, f"not connected asleep {_SAID}"),
            ({"state": "down", "disconnected_at": NOW - timedelta(minutes=1)}, "not connected"),
            ({"state": "down", **_ASLEEP}, f"not connected asleep {_SAID}"),
            # Its helper's word that it is updating does not outlast a restart.
            (
                {"state": "unsettled", "health": "updating", "health_since": NOW},
                "starting",
            ),
        ],
        ids=[
            "gone",
            "superseded",
            "gateway-settling",
            "asleep-gateway-settling",
            "down",
            "asleep",
            "updating-gateway-settling",
        ],
    )
    def test_its_reason(self, row, refusal):
        assert health.dial_refusal(row and _row(**row), NOW) == refusal

    def test_a_silent_machine_is_told_so_by_its_last_live(self):
        row = _row(disconnected_at=NOW - timedelta(hours=1))
        lost = int((NOW - timedelta(hours=1)).timestamp())

        assert health.dial_refusal(row, NOW) == f"not connected silent {lost}"

    def test_a_helpers_tunnel_says_a_helper_runs_there(self):
        row = _row(state="down", helper_version="0.2.0", **self._ASLEEP)

        assert health.dial_refusal(row, NOW) == f"not connected asleep {self._SAID} helper"


class TestWhyATunnelIsAway:
    def test_a_helpers_tunnel_is_pointed_at_its_helper(self):
        row = _row(helper_version="0.2.0")

        away = health.away(row, NOW)
        assert away is not None and (away.reason, away.helper) == ("silent", True)
        assert health.away(_row(), NOW).helper is False

    def test_a_connected_tunnel_is_not_away(self):
        row = _row(
            live=True,
            state="live",
            health="connected",
            health_since=NOW,
            disconnected_at=None,
        )

        assert health.read(row, NOW).reason == "connected"
        assert health.away(row, NOW) is None
