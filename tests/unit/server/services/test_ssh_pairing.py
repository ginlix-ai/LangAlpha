import asyncio
import json
import shutil
import subprocess
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from harness.config.core import SSHConfig
from harness.core.sandbox.providers.ssh import SSHProbe
from harness.core.sandbox.providers.ssh_errors import SSHConnectError
from src.server.models.computer import (
    ComputerSSHPairingReport,
    ComputerSSHTunnelRequest,
)
from src.server.services.ssh_dial_budget import SSHDialBudgetExceeded
from src.server.services import ssh_computers
from src.server.services.egress import reachability
from src.server.services.ssh_pairing import dial, flow, state
from src.server.services.ssh_tunnels import GatewayAddress
from tests.unit.server.services.ssh_pairing_fakes import (
    _FAKE_CURL,
    _Redis,
    _store,
    _KEY,
    _OTHER_KEY,
    _SECOND_KEY,
    _SETTINGS,
    _TUNNEL,
    _TUNNEL_NAME,
    _pairing,
)


def _machine(username="ubuntu", **fields):
    return state.ReportedMachine(
        username=username, host_keys=[_KEY], ports=[22], **fields
    )


def _report(**fields):
    return ComputerSSHPairingReport(**fields)


def _found(**overrides):
    fields = {
        "host_key": _KEY,
        "fingerprint": "SHA256:x",
        "os": "Linux",
        "arch": "x86_64",
        "distro": "ubuntu",
        "home": "/home/dev",
        "shell": "/bin/bash",
        "is_root": False,
        "has_sudo": False,
        "disk_free_bytes": None,
        "supported": True,
        "hostname": "box",
    }
    return SSHProbe(**{**fields, **overrides})


def test_a_report_keeps_what_can_be_dialed_and_drops_the_rest():
    machine = dial.parse_report(
        _report(
            user="ubuntu",
            hostname="box\x1b[2J",
            host_keys=f"{_KEY} root@box\nnot a key\n{_KEY}",
            ports="2222 x 70000 2222",
            addresses="198.51.100.7 0.0.0.0 ::ffff:203.0.113.10 nonsense",
        ),
        ["203.0.113.10"],
    )

    assert machine.host_keys == [_KEY]
    assert machine.ports == [2222]
    assert machine.hostname == "box[2J"
    # Where it reported from first: the address a VPS most often answers on.
    assert machine.addresses == ["203.0.113.10", "198.51.100.7"]


def test_a_report_naming_no_port_is_tried_on_22():
    assert dial.parse_report(_report(user="ubuntu"), []).ports == [22]


@pytest.mark.parametrize("user", ["", "a b", "-oProxyCommand=x"])
def test_a_report_naming_no_usable_account_is_refused(user):
    with pytest.raises(ValueError):
        dial.parse_report(_report(user=user), [])


@pytest.mark.asyncio
async def test_an_address_still_silent_after_the_wait_is_dropped(monkeypatch):
    cancelled = []
    monkeypatch.setattr(dial, "_PREFER_WAIT_S", 0.05)

    async def probe(private_key, *, host, **_):
        if host == "slow":
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                cancelled.append(host)
                raise
        if host == "dead":
            raise SSHConnectError("unreachable", "no answer")
        return host

    monkeypatch.setattr(dial, "probe", probe)

    reached, missed = await dial.first_reachable(
        "k",
        _machine(),
        [
            dial.Candidate("slow", 22),
            dial.Candidate("dead", 22),
            dial.Candidate("good", 22),
        ],
        settings=_SETTINGS,
    )

    assert (reached.host, reached.found) == ("good", "good")
    assert [(m.host, m.failure.code) for m in missed] == [("dead", "unreachable")]
    assert cancelled == ["slow"]


@pytest.mark.asyncio
async def test_where_the_report_came_from_wins_over_a_bridge_that_answers_sooner(
    monkeypatch,
):
    async def probe(private_key, *, host, **_):
        await asyncio.sleep({"203.0.113.10": 0.05, "172.17.0.1": 0.0}[host])
        return host

    monkeypatch.setattr(dial, "probe", probe)

    reached, _ = await dial.first_reachable(
        "k",
        _machine(),
        [dial.Candidate("203.0.113.10", 22), dial.Candidate("172.17.0.1", 22)],
        settings=_SETTINGS,
    )

    assert reached.host == "203.0.113.10"


@pytest.mark.asyncio
async def test_a_tunnel_just_handed_out_is_waited_for(monkeypatch):
    monkeypatch.setattr(dial, "_TUNNEL_RETRY_S", 0.01)
    tries = []

    async def probe(private_key, *, tunnel_id, **_):
        tries.append(tunnel_id)
        if len(tries) < 3:
            raise SSHConnectError("not_connected", "no tunnel yet")
        return "found"

    monkeypatch.setattr(dial, "probe", probe)
    tunneled = [dial.Candidate("box", 22, _TUNNEL)]

    reached, _ = await dial.first_reachable(
        "k", _machine(), tunneled, settings=_SETTINGS, wait_s=1.0
    )
    assert reached.tunnel_id == _TUNNEL and len(tries) == 3

    tries.clear()
    reached, missed = await dial.first_reachable(
        "k", _machine(), tunneled, settings=_SETTINGS
    )
    assert reached is None and len(tries) == 1
    assert missed[0].failure.code == "not_connected"


@pytest.mark.asyncio
async def test_a_tunnel_is_waited_for_through_a_gateway_restart(monkeypatch):
    """A restarting gateway answers unreachable, then starting (worded the
    same), until its machines are back: a pairing made then waits it out."""
    monkeypatch.setattr(dial, "_TUNNEL_RETRY_S", 0.01)
    answers = ["gateway_unreachable", "gateway_unreachable", "not_connected"]

    async def probe(private_key, *, tunnel_id, **_):
        if answers:
            raise SSHConnectError(answers.pop(0), "not yet")
        return "found"

    monkeypatch.setattr(dial, "probe", probe)

    reached, _ = await dial.first_reachable(
        "k",
        _machine(),
        [dial.Candidate("box", 22, _TUNNEL)],
        settings=_SETTINGS,
        wait_s=1.0,
    )

    assert reached is not None and not answers


def _missed(*codes):
    return [
        dial.Missed(f"198.51.100.{i}", 22, SSHConnectError(c, c))
        for i, c in enumerate(codes)
    ]


@pytest.mark.parametrize(
    "codes,expected",
    [
        # A refused key on the machine itself says more than any silent address.
        (("unreachable", "auth_failed", "host_key_mismatch"), "auth_failed"),
        (("host_key_mismatch",), "host_key_mismatch"),
        (("host_key_mismatch", "timeout"), "unreachable"),
        (("timeout", "timeout"), "timeout"),
        (("private_address",), "private_address"),
        # The refusal that says which line the machine's sshd does take wins.
        (("auth_failed", "key_line_refused", "timeout"), "key_line_refused"),
        # An sshd that answered too old to agree on algorithms beats silence
        # and something else answering.
        (("timeout", "unsupported", "host_key_mismatch"), "unsupported"),
        (("unsupported", "auth_failed"), "auth_failed"),
    ],
)
def test_the_diagnosis_names_the_most_telling_failure(codes, expected):
    missed = _missed(*codes)
    machine = _machine(own_addresses=[m.host for m in missed])

    error = dial.diagnosis(machine, missed, tunneled=False)

    assert error.code == expected


@pytest.mark.parametrize("code", ["key_line_refused", "unsupported"])
@pytest.mark.parametrize("tunneled", [False, True])
def test_a_refusal_that_says_what_to_do_keeps_its_sentence(code, tunneled):
    """Its sentence holds what the generic ones cannot: the line the
    machine's sshd takes, or the algorithms an old sshd lacks."""
    failure = SSHConnectError(code, f"the {code} sentence")
    missed = [dial.Missed("198.51.100.1", 22, failure)]
    machine = _machine(own_addresses=["198.51.100.1"])

    error = dial.diagnosis(machine, missed, tunneled=tunneled)

    assert (error.code, error.message) == (code, f"the {code} sentence")


def test_an_old_sshd_at_an_address_the_machine_does_not_name_is_something_else():
    """A router's old sshd at the public address is not the machine's to
    update: the owner is told something else answered, and may enter the
    address that reaches the machine."""
    missed = _missed("unsupported")

    error = dial.diagnosis(_machine(), missed, tunneled=False)

    assert error.code == "host_key_mismatch"
    assert "Something other than this machine answered" in error.message


@pytest.mark.parametrize(
    "code,tunnels",
    [
        ("auth_failed", False),
        ("key_line_refused", False),
        # What answered may be a router's old sshd, which a tunnel gets past.
        ("unsupported", True),
        ("timeout", True),
    ],
)
def test_only_a_refused_key_keeps_the_machine_from_a_tunnel(
    monkeypatch, code, tunnels
):
    monkeypatch.setattr(dial, "tunnels_enabled", lambda: True)

    assert dial.may_tunnel(_machine(can_tunnel=True), _missed(code)) is tunnels


def test_a_refused_root_login_says_how_to_allow_it():
    error = dial.diagnosis(_machine("root"), _missed("auth_failed"), tunneled=False)

    assert "PermitRootLogin" in error.message


@pytest.fixture
def redis(monkeypatch):
    fake = _Redis()
    monkeypatch.setattr(state, "_redis", lambda: fake)
    return fake


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "said,shown",
    [
        (
            "Could not make a key\nfor the tunnel.\x1b[2J",
            "Could not make a key for the tunnel.[2J",
        ),
        ("", "The command stopped on the machine before it finished. Run it again."),
    ],
)
async def test_a_script_that_stopped_fails_its_pairing_with_what_it_said(
    redis, said, shown
):
    machine = state.ReportedMachine(username="dev", hostname="box")
    tunneling = state.PairingResult(status="tunneling")
    await _store(
        machine=machine.model_dump_json(),
        **{state._result_field(""): tunneling.model_dump_json()},
    )

    status, message = await flow.report(
        "abc", _report(failed=said), sources=[], settings=_SETTINGS
    )

    assert (status, message) == (200, shown)
    view = (await state.load("abc")).view()
    assert view.status == "failed"
    assert view.error.model_dump() == {"code": "script_failed", "message": shown}
    assert view.machine.username == "dev"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stopping,fails",
    [("run-1", False), ("run-2", True), ("", True)],
    ids=["earlier-run", "followed-run", "unnamed"],
)
async def test_only_the_run_a_pairing_follows_can_stop_it(redis, stopping, fails):
    """The command run again, then the first terminal stopped, as by a
    Ctrl-C: the second run still sets up its tunnel. A script that does not
    name its run is taken at its word, as before runs were named."""
    machine = state.ReportedMachine(username="dev", hostname="box", run="run-2")
    tunneling = state.PairingResult(status="tunneling")
    await _store(
        machine=machine.model_dump_json(),
        **{state._result_field(""): tunneling.model_dump_json()},
    )

    status, message = await flow.report(
        "abc", _report(failed="Stopped.", run=stopping), sources=[], settings=_SETTINGS
    )

    assert (status, message) == (200, "Stopped.")
    pairing = await state.load("abc")
    assert pairing.view().status == ("failed" if fails else "tunneling")
    if not fails:
        assert (await flow._ask_to_connect_out(pairing))[0] == 202


@pytest.mark.asyncio
async def test_a_refused_report_fails_its_pairing_for_the_dialog(redis):
    """The script stops on the 422 without telling the server, as it does on any."""
    await _store()

    status, message = await flow.report(
        "abc", _report(user="dev@corp.example", hostname="box"), sources=[],
        settings=_SETTINGS,
    )

    assert status == 422
    view = (await state.load("abc")).view()
    assert (view.status, view.error.message) == ("failed", message)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "computer_status,working,refused",
    [
        ("stopped", False, None),
        ("stopped", True, "This computer has work running. Try again once it ends."),
        ("running", False, None),
        ("running", True, "This computer has work running. Try again once it ends."),
        ("starting", False, "This computer is starting or stopping. Try again in a moment."),
        ("stopping", False, "This computer is starting or stopping. Try again in a moment."),
    ],
)
async def test_a_bound_report_is_refused_once_its_computer_started(
    redis, monkeypatch, computer_status, working, refused
):
    """Starting or stopping meanwhile (another tab, a turn): pairing the
    machine again would drop the tunnel the computer is reached through, and
    the reconnect naming the new one would be refused. Refused before the
    machine takes the new key and tunnel, which it does only on an answer. A
    running one is not, as its reconnect stops it first, unless work runs
    there, which refuses that stop. Nor is a stopped one still working, as its
    connection leaves it."""
    pairing = _pairing()
    minted = {
        "user_id": pairing.user_id,
        "base": pairing.base,
        "expires_at": pairing.expires_at.isoformat(),
        "computer_id": "c-1",
    }
    await state._write(pairing, {"pairing": json.dumps(minted)})
    computer = {
        "computer_id": "c-1",
        "user_id": pairing.user_id,
        "kind": "ssh",
        "status": computer_status,
        "config": {},
    }
    monkeypatch.setattr(flow, "get_computer", AsyncMock(return_value=computer))
    executor = MagicMock()
    executor.has_active_tasks_for_computer = AsyncMock(return_value=working)
    monkeypatch.setattr(flow.LocalRunExecutor, "get_instance", lambda: executor)

    status, message = await flow.report(
        "abc", _report(user="dev@corp.example", hostname="box"), sources=[],
        settings=_SETTINGS,
    )

    if refused:
        assert (status, message) == (409, refused)
        view = (await state.load("abc")).view()
        assert (view.status, view.error.message) == ("failed", message)
    else:
        # Past the check, to the report's own refusal of that login.
        assert status == 422


@pytest.mark.asyncio
async def test_a_report_through_a_tunnel_being_taken_off_waits_for_it(
    redis, monkeypatch
):
    """Dialing through it would race the uninstall that is about to remove it."""
    monkeypatch.setattr(flow, "tunnels_enabled", lambda: True)
    monkeypatch.setattr(flow, "renew_tunnel", AsyncMock(return_value=False))
    await _store()

    status, message = await flow.report(
        "abc", _report(**_CHECKED_IN, tunnel_id=_TUNNEL), sources=[],
        settings=_SETTINGS,
    )

    assert (status, message) == (409, flow._TAKING_OFF)
    assert (await state.load("abc")).view().status == "failed"


@pytest.mark.asyncio
async def test_a_script_that_stopped_during_the_dial_is_not_sent_to_set_up_a_tunnel(
    redis,
):
    pairing = await _store(stopped="This command was stopped.")

    status, message = await flow._ask_to_connect_out(pairing)

    assert (status, message) == (409, "This command was stopped.")
    assert (await state.load("abc")).result is None


def _dial_meanwhile(monkeypatch, meanwhile, found=None):
    """A report's dial during which *meanwhile* runs, as another request would."""
    monkeypatch.setattr(flow, "client_key", AsyncMock(return_value="k"))
    monkeypatch.setattr(ssh_computers, "get_computers_for_user", AsyncMock(return_value=[]))

    async def probe(private_key, **_):
        await meanwhile()
        if found is None:
            raise SSHConnectError("unreachable", "no answer")
        return found

    monkeypatch.setattr(dial, "probe", probe)


_CHECKED_IN = {
    "user": "dev",
    "hostname": "box",
    "addresses": "203.0.113.10",
    "host_keys": _KEY,
}
# The documentation addresses the machine reports are not public ones.
_ANYWHERE = SSHConfig(allow_private_addresses=True)
# What a check-in of ``_CHECKED_IN`` binds the pairing to.
_BOUND = {"bound_user": "dev", state._bound_keys_field("dev"): json.dumps([_KEY])}


@pytest.mark.asyncio
async def test_a_stop_sent_during_the_dial_stands_over_its_failure(redis, monkeypatch):
    """The dial's result is written after the stop, and must not undo it."""

    async def stopped():
        await flow.report(
            "abc", _report(failed="Stopped."), sources=[], settings=_SETTINGS
        )

    _dial_meanwhile(monkeypatch, stopped)
    await _store()

    await flow.report("abc", _report(**_CHECKED_IN), sources=[], settings=_ANYWHERE)

    view = (await state.load("abc")).view()
    assert (view.status, view.error.code) == ("failed", "script_failed")
    assert view.machine.username == "dev"


@pytest.mark.asyncio
async def test_a_machine_reached_stands_over_a_stop_sent_meanwhile(redis, monkeypatch):
    """It is still there to add, as when the stop comes after the dial."""

    async def stopped():
        await flow.report(
            "abc", _report(failed="Stopped."), sources=[], settings=_SETTINGS
        )

    _dial_meanwhile(monkeypatch, stopped, found=_found())
    await _store()

    status, _ = await flow.report(
        "abc", _report(**_CHECKED_IN), sources=[], settings=_ANYWHERE
    )

    assert status == 200
    assert (await state.load("abc")).view().status == "ready"


@pytest.mark.asyncio
async def test_an_earlier_runs_dial_does_not_undo_a_later_runs_result(
    redis, monkeypatch
):
    """The command run again during the first run's dial: the first settles last."""
    dials = 0

    async def probe(private_key, **_):
        nonlocal dials
        dials += 1
        if dials == 1:
            await flow.report(
                "abc", _report(**_CHECKED_IN), sources=[], settings=_ANYWHERE
            )
            raise SSHConnectError("unreachable", "no answer")
        return _found()

    monkeypatch.setattr(flow, "client_key", AsyncMock(return_value="k"))
    monkeypatch.setattr(ssh_computers, "get_computers_for_user", AsyncMock(return_value=[]))
    monkeypatch.setattr(dial, "probe", probe)
    await _store()

    status, _ = await flow.report(
        "abc", _report(**_CHECKED_IN), sources=[], settings=_ANYWHERE
    )

    assert status == 422
    assert (await state.load("abc")).view().status == "ready"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "other,refused",
    [
        ({"user": "intruder"}, (409, flow._named(flow._ANOTHER_LOGIN))),
        # The bound account's name, on a machine that is not the one bound.
        ({"host_keys": _SECOND_KEY}, (409, flow._named(flow._ANOTHER_LOGIN))),
        # No run of the bound login reports an account SSH cannot log in as.
        (
            {"user": "-oProxyCommand=x"},
            (422, "'-oProxyCommand=x' is not an account name SSH can log in as."),
        ),
    ],
)
async def test_a_report_from_another_login_leaves_the_bound_run_standing(
    redis, other, refused
):
    """The token is a credential others may see, as in another account's
    process list or on a shared screen: their run must neither stand in for
    the machine being added nor fail it."""
    machine = state.ReportedMachine(username="dev", host_keys=[_KEY])
    tunneling = state.PairingResult(status="tunneling")
    await _store(
        machine=machine.model_dump_json(),
        attempt="a1",
        **{state._result_field("a1"): tunneling.model_dump_json()},
        **_BOUND,
    )

    answer = await flow.report(
        "abc", _report(**{**_CHECKED_IN, **other}), sources=[], settings=_ANYWHERE
    )

    assert answer == refused
    after = await state.load("abc")
    assert (after.attempt, after.view().status) == ("a1", "tunneling")


@pytest.mark.asyncio
async def test_a_later_run_is_dialed_with_the_bound_host_keys_alone(redis, monkeypatch):
    """A key named beside a bound one, as a machine elsewhere would name its own."""
    pinned = []

    async def probe(private_key, *, host_key, **_):
        pinned.append(host_key)
        return _found()

    monkeypatch.setattr(flow, "client_key", AsyncMock(return_value="k"))
    monkeypatch.setattr(ssh_computers, "get_computers_for_user", AsyncMock(return_value=[]))
    monkeypatch.setattr(dial, "probe", probe)
    await _store()

    for host_keys in (_KEY, f"{_SECOND_KEY}\n{_KEY}"):
        await flow.report(
            "abc",
            _report(**{**_CHECKED_IN, "host_keys": host_keys}),
            sources=[],
            settings=_ANYWHERE,
        )

    assert pinned == [_KEY, _KEY]


@pytest.mark.asyncio
async def test_a_machine_naming_no_host_keys_is_not_dialed(redis, monkeypatch):
    """Whatever answered at its address would be taken for the machine."""
    probe = AsyncMock()
    monkeypatch.setattr(dial, "probe", probe)
    await _store()

    status, _ = await flow.report(
        "abc",
        _report(**{**_CHECKED_IN, "host_keys": ""}),
        sources=[],
        settings=_ANYWHERE,
    )

    assert status == 422
    probe.assert_not_awaited()
    view = (await state.load("abc")).view()
    assert (view.status, view.error.code) == ("failed", "no_host_key")
    assert view.machine.username == "dev"


@pytest.mark.asyncio
async def test_a_report_naming_another_accounts_tunnel_is_refused_not_taken_over(
    redis, monkeypatch
):
    """One login paired from two accounts: a tunnel of this one's in its place
    would leave the other's computers on the machine unreachable."""
    monkeypatch.setattr(flow, "tunnels_enabled", lambda: True)
    monkeypatch.setattr(flow, "renew_tunnel", AsyncMock(return_value=None))
    monkeypatch.setattr(flow, "get_tunnel", AsyncMock(return_value={}))
    monkeypatch.setattr(
        flow, "deployment_tunnel_name", AsyncMock(return_value=_TUNNEL_NAME)
    )
    await _store()

    status, message = await flow.report(
        "abc",
        _report(**_CHECKED_IN, tunnel_id=_TUNNEL),
        sources=[],
        settings=_SETTINGS,
    )

    assert status == 409
    # This deployment's tunnel, the one the machine reported.
    assert f"sh ~/.langalpha/{_TUNNEL_NAME}/uninstall.sh," in message
    view = (await state.load("abc")).view()
    assert (view.status, view.error.message) == ("failed", message)


@pytest.mark.parametrize(
    "host",
    [
        "https://example.org",
        "a.b/extra",
        "name:443",
        "x..org",
        "-x.org",
        "127.0.0.1",
        "api.123",
        "host\ngateway_wss=1",
        "a" * 64 + ".org",
    ],
)
def test_invalid_websocket_host_leaves_direct_ssh_only(monkeypatch, host):
    monkeypatch.setenv("SSH_GATEWAY_WSS", "1")
    monkeypatch.setenv("SSH_GATEWAY_WSS_HOST", host)
    assert flow.ssh_gateway_wss_offer() is None


@pytest.mark.asyncio
@pytest.mark.parametrize("advertise", [False, True])
@pytest.mark.parametrize("edge", ["", "api.example.org"])
async def test_a_tunnel_is_handed_out_for_one_key_per_attempt(
    redis, monkeypatch, advertise, edge
):
    """Else a token someone else saw mints a tunnel per key they make up."""
    monkeypatch.setattr(flow, "tunnels_enabled", lambda: True)
    monkeypatch.setattr(
        flow, "gateway_public_address", lambda: GatewayAddress("gw.example.com", 2022)
    )
    monkeypatch.setattr(
        flow, "gateway_host_key", AsyncMock(return_value=(f"{_KEY} gw", ""))
    )
    upsert = AsyncMock(return_value={"tunnel_id": _TUNNEL})
    monkeypatch.setattr(flow, "upsert_tunnel", upsert)
    tunneling = state.PairingResult(status="tunneling")
    await _store(
        attempt="a1", **{state._result_field("a1"): tunneling.model_dump_json()}
    )

    def ask(key):
        form = ComputerSSHTunnelRequest(public_key=f"{key} tunnel", hostname="box")
        return flow.issue_tunnel("abc", form)

    monkeypatch.setenv("SSH_GATEWAY_WSS", "1" if advertise else "0")
    monkeypatch.setenv("SSH_GATEWAY_WSS_HOST", edge)
    offer = f"gateway_wss_host={edge}" if edge else "gateway_wss=1"
    first = await ask(_KEY)
    assert [
        line for line in first[1].splitlines() if line.startswith("gateway_wss")
    ] == ([offer] if advertise else [])
    assert "gateway_host=gw.example.com" in first[1].splitlines()

    assert first[0] == 200 and f"tunnel_id={_TUNNEL}" in first[1]
    # Asked again, as by a retried request: the same tunnel.
    assert await ask(_KEY) == first
    assert await ask(_SECOND_KEY) == (409, flow._ANOTHER_TUNNEL_KEY)
    assert upsert.await_count == 2

    # A retry can reuse the ID and receive a different offer during rollout.
    monkeypatch.setenv("SSH_GATEWAY_WSS", "0" if advertise else "1")
    second = await ask(_KEY)
    assert (offer in second[1].splitlines()) != advertise
    monkeypatch.setattr(dial, "gateway_public_address", flow.gateway_public_address)
    pairing = await state.load("abc")
    # Confirm the first offer, regardless of which worker handed out the second.
    report = _report(
        user="ubuntu",
        tunnel_only="1",
        tunnel_id=_TUNNEL,
        gateway_wss="1" if advertise else "",
    )
    result = await flow._settle(
        pairing,
        dial.parse_report(report, []),
        None,
        _missed("not_connected"),
        tunnel_id=_TUNNEL,
    )
    assert ("443" in result.error.message) == advertise


@pytest.mark.asyncio
async def test_the_owners_retry_stands_over_a_script_that_stopped(redis, monkeypatch):
    async def nothing():
        pass

    _dial_meanwhile(monkeypatch, nothing)
    machine = state.ReportedMachine(username="dev", hostname="box", host_keys=[_KEY])
    await _store(machine=machine.model_dump_json(), stopped="Stopped.", **_BOUND)

    view = await flow.connect(
        "u", "abc", host="203.0.113.10", port=2222, settings=_SETTINGS
    )

    assert (view.status, view.error.code) == ("failed", "unreachable")
    assert (await state.load("abc")).view() == view


@pytest.mark.asyncio
async def test_a_pairing_that_lapsed_during_the_dial_says_so_not_connected(
    redis, monkeypatch
):
    """Its terminal would otherwise send the owner back to a pairing that is gone."""

    async def lapsed():
        await asyncio.sleep(0.3)
        redis.hashes.clear()  # as Redis expires it

    _dial_meanwhile(monkeypatch, lapsed, found=_found())
    await _store(expires_in=0.2)

    answer = await flow.report(
        "abc", _report(**_CHECKED_IN), sources=[], settings=_ANYWHERE
    )

    assert answer == (404, state.expired())
    # The result's write made the key anew, already expired.
    assert redis.hashes == {}


@pytest.mark.asyncio
async def test_a_tunneled_machines_folder_skips_one_its_tunnel_already_has(
    redis, monkeypatch
):
    """By tunnel as the create's own check goes: the machine's host key alone
    may have changed since the first computer was made on it."""

    async def nothing():
        pass

    sibling = {
        "kind": "ssh",
        "name": "first",
        "root_dir": "/home/dev/langalpha",
        "provider_config": {"host": "box", "host_key": _OTHER_KEY, "tunnel": _TUNNEL},
    }
    _dial_meanwhile(monkeypatch, nothing, found=_found())
    monkeypatch.setattr(
        ssh_computers, "get_computers_for_user", AsyncMock(return_value=[sibling])
    )
    monkeypatch.setattr(flow, "tunnels_enabled", lambda: True)
    monkeypatch.setattr(flow, "renew_tunnel", AsyncMock(return_value=True))
    monkeypatch.setattr(flow, "set_tunnel_login", AsyncMock())
    await _store(tunnel_id=_TUNNEL)

    status, _ = await flow.report(
        "abc",
        _report(**_CHECKED_IN, tunnel_id=_TUNNEL),
        sources=[],
        settings=_SETTINGS,
    )

    assert status == 200
    view = (await state.load("abc")).view()
    assert view.target.tunnel_id == _TUNNEL
    assert view.probe.suggested_root_dir == "/home/dev/langalpha-2"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "base,enabled,offered",
    [
        ("https://example.com", True, True),
        ("https://example.com:8000/app-v1", True, True),
        ("https://user@example.com", True, False),
        ("https://example.com/path%20prefix", True, False),
        ("http://LOCALHOST", True, False),
        ("http://127.0.0.1:8000", True, True),
        ("http://[::1]:8000", True, True),
        ("http://example.com", True, False),
        ("https://example.com", False, False),
    ],
)
async def test_package_pairing_needs_gateway_but_no_download(
    monkeypatch, redis, base, enabled, offered
):
    from src.server.services.ssh_pairing import linux_helper

    monkeypatch.setattr(state, "ensure_client_key", AsyncMock())
    monkeypatch.setattr(state, "pairing_base", lambda _: base)
    monkeypatch.setattr(linux_helper, "tunnels_enabled", lambda: enabled)
    monkeypatch.setattr(linux_helper, "available", lambda: False)
    pairing = await state.create_pairing("u", request_base=base)
    assert bool(pairing.linux_helper_pairing_code) is offered
    stored = await state.load(pairing.token)
    assert stored.package_code == pairing.linux_helper_pairing_code
    assert pairing.linux_helper_command is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "shell", [s for s in ("sh", "dash", "bash", "zsh") if shutil.which(s)]
)
async def test_the_command_hands_curl_its_url_on_stdin(
    tmp_path, monkeypatch, redis, shell
):
    """The token stays off every process's arguments, which any account can
    list, as the script's own requests keep it."""
    monkeypatch.setattr(state, "ensure_client_key", AsyncMock())
    monkeypatch.setattr(
        reachability, "effective_relay_base_url", lambda kind: "https://example.com"
    )
    pairing = await state.create_pairing("u", request_base="https://example.com")

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "curl").write_text(f"#!/bin/sh\n{_FAKE_CURL}echo echo ran\n")
    (bin_dir / "curl").chmod(0o755)
    run = subprocess.run(
        [shell, "-c", pairing.command],
        env={"HOME": str(tmp_path), "PATH": f"{bin_dir}:/usr/bin:/bin"},
        capture_output=True,
        text=True,
    )

    assert run.returncode == 0, run.stderr
    assert run.stdout == "ran\n"
    assert pairing.token not in (tmp_path / "curl-args").read_text()
    config = (tmp_path / "curl-config").read_text()
    assert config == f'url = "{pairing.script_url}"\n'


@pytest.fixture
def dial_budget(monkeypatch):
    """The budget replaced by a recorder, and the dial by a counter."""
    spent: list[int] = []
    dialed: list[str] = []
    refuse: list[bool] = []

    async def spend(user_id, attempts, *, settings):
        spent.append(attempts)
        if refuse:
            raise SSHDialBudgetExceeded(120)

    monkeypatch.setattr(flow, "spend_dials", spend)
    monkeypatch.setattr(flow, "client_key", AsyncMock(return_value="k"))
    monkeypatch.setattr(ssh_computers, "get_computers_for_user", AsyncMock(return_value=[]))

    async def probe(private_key, *, host, **_):
        dialed.append(host)
        raise SSHConnectError("unreachable", "no answer")

    monkeypatch.setattr(dial, "probe", probe)
    return SimpleNamespace(spent=spent, dialed=dialed, refuse=refuse)


@pytest.mark.asyncio
async def test_a_report_spends_one_dial_per_address_and_port(redis, dial_budget):
    await _store()
    form = {**_CHECKED_IN, "addresses": "203.0.113.10 203.0.113.11", "ports": "22 2222"}

    await flow.report("abc", _report(**form), sources=[], settings=_ANYWHERE)

    assert dial_budget.spent == [4]
    assert len(dial_budget.dialed) == 4


@pytest.mark.asyncio
async def test_a_report_past_the_budget_dials_nothing_and_fails_its_pairing(
    redis, dial_budget
):
    await _store()
    dial_budget.refuse.append(True)

    status, message = await flow.report(
        "abc", _report(**_CHECKED_IN), sources=[], settings=_ANYWHERE
    )

    assert status == 429
    assert "too many SSH connections" in message
    assert dial_budget.dialed == []
    # The dialog shows why instead of waiting on a machine that checked in.
    view = (await state.load("abc")).view()
    assert view.status == "failed"


@pytest.mark.asyncio
async def test_a_tunnel_candidate_costs_nothing(redis, dial_budget, monkeypatch):
    monkeypatch.setattr(flow, "tunnels_enabled", lambda: True)
    monkeypatch.setattr(flow, "renew_tunnel", AsyncMock(return_value=True))
    await _store()

    await flow.report(
        "abc",
        _report(**_CHECKED_IN, can_tunnel="1", tunnel_id=_TUNNEL),
        sources=[],
        settings=_ANYWHERE,
    )

    assert dial_budget.spent == [0]


@pytest.mark.asyncio
async def test_connect_by_address_spends_one_dial(redis, dial_budget):
    await _store(**_BOUND, machine=_machine("dev").model_dump_json())

    await flow.connect(
        _pairing().user_id, "abc", host="203.0.113.10", port=22, settings=_ANYWHERE
    )

    assert dial_budget.spent == [1]


@pytest.mark.asyncio
async def test_a_machine_with_no_ssh_server_is_sent_to_tunnel_undialed(
    redis, dial_budget, monkeypatch
):
    monkeypatch.setattr(flow, "tunnels_enabled", lambda: True)
    monkeypatch.setattr(dial, "tunnels_enabled", lambda: True)
    await _store()

    status, _ = await flow.report(
        "abc",
        _report(**_CHECKED_IN, tunnel_only="1"),
        sources=[],
        settings=_ANYWHERE,
    )

    assert status == 202
    assert dial_budget.spent == [0]
    assert dial_budget.dialed == []


@pytest.mark.asyncio
async def test_a_machine_with_no_ssh_server_is_refused_where_tunnels_are_off(
    redis, dial_budget, monkeypatch
):
    monkeypatch.setattr(flow, "tunnels_enabled", lambda: False)
    await _store()

    status, message = await flow.report(
        "abc",
        _report(**_CHECKED_IN, tunnel_only="1"),
        sources=[],
        settings=_ANYWHERE,
    )

    assert (status, message) == (422, flow._NO_TUNNEL)
    assert dial_budget.dialed == []
    assert (await state.load("abc")).view().status == "failed"


@pytest.mark.asyncio
async def test_a_pairing_skips_a_folder_a_computer_of_another_account_marked(
    redis, monkeypatch
):
    """Two accounts, or two servers, pairing one Mac: the first's computer
    marked ~/langalpha, which no row of the second's names."""

    async def nothing():
        pass

    marked = {"/home/dev/langalpha": "dd44d9d0ddb144d6b135d767eaecc5b7"}
    _dial_meanwhile(monkeypatch, nothing, found=_found(root_marks=marked))
    monkeypatch.setattr(flow, "set_tunnel_login", AsyncMock())
    await _store()

    status, _ = await flow.report("abc", _report(**_CHECKED_IN), sources=[], settings=_ANYWHERE)

    assert status == 200
    view = (await state.load("abc")).view()
    assert view.probe.suggested_root_dir == "/home/dev/langalpha-2"


@pytest.mark.asyncio
async def test_a_pairing_for_a_computer_suggests_that_computers_folder(
    redis, monkeypatch
):
    """Its own mark is on that folder, which reads to a new computer as
    another's, so the next numbered folder would be the wrong suggestion."""
    computer = {
        "computer_id": "c-1",
        "user_id": "u",
        "kind": "ssh",
        "root_dir": "/home/dev/langalpha",
        "provider_config": {"host": "box", "host_key": _KEY},
    }
    monkeypatch.setattr(flow, "get_computer", AsyncMock(return_value=computer))
    monkeypatch.setattr(ssh_computers, "get_computers_for_user", AsyncMock(return_value=[computer]))
    pairing = await _store()
    pairing = pairing.model_copy(update={"computer_id": "c-1"})
    reached = dial.Reached(host="203.0.113.10", port=22, tunnel_id=None, found=_found())

    result = await flow._settle(pairing, _machine(), reached, [], tunnel_id=None)

    assert result.probe.suggested_root_dir == "/home/dev/langalpha"

    unbound = pairing.model_copy(update={"computer_id": None})
    result = await flow._settle(unbound, _machine(), reached, [], tunnel_id=None)
    assert result.probe.suggested_root_dir == "/home/dev/langalpha-2"


@pytest.mark.asyncio
async def test_a_bound_pairing_keeps_its_computer_across_workers(redis, monkeypatch):
    monkeypatch.setattr(state, "ensure_client_key", AsyncMock())
    monkeypatch.setattr(reachability, "effective_relay_base_url", lambda kind: "https://example.com")

    minted = await state.create_pairing(
        "u", request_base="https://example.com", computer_id="c-1"
    )

    assert (await state.load(minted.token)).computer_id == "c-1"


@pytest.mark.parametrize(
    "address",
    [
        "169.254.169.254",  # link-local, where most clouds' metadata answers
        "fd00:ec2::254",  # AWS's IPv6 metadata service, not link-local
        "100.100.100.200",  # Alibaba's metadata service
        "64:ff9b::a9fe:a9fe",  # link-local through NAT64
        "fe80::1",
        "224.0.0.1",
    ],
)
def test_an_address_the_connect_never_dials_is_no_candidate(address):
    machine = _machine(addresses=[address, "203.0.113.10"])
    tried = dial.candidates(machine, settings=_ANYWHERE, tunnel_id=None)
    assert [c.host for c in tried] == ["203.0.113.10"]


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", ["not_connected", "gateway_unreachable"])
async def test_an_older_tunnel_not_answered_for_is_set_up_again(
    redis, monkeypatch, answer
):
    """A run of the command again on a machine whose tunnel is not up here,
    as while the gateway restarts, sets the tunnel up again and waits on it."""
    monkeypatch.setattr(flow, "client_key", AsyncMock(return_value="k"))
    monkeypatch.setattr(flow, "tunnels_enabled", lambda: True)
    monkeypatch.setattr(dial, "tunnels_enabled", lambda: True)
    monkeypatch.setattr(flow, "renew_tunnel", AsyncMock(return_value=True))

    async def probe(private_key, **_):
        raise SSHConnectError(answer, "not answered")

    monkeypatch.setattr(dial, "probe", probe)
    await _store()

    status, _ = await flow.report(
        "abc",
        _report(**_CHECKED_IN, tunnel_id=_TUNNEL, can_tunnel="1"),
        sources=[],
        settings=_ANYWHERE,
    )

    assert status == 202


@pytest.mark.asyncio
async def test_a_failed_pairing_logs_why_and_by_which_path(redis, monkeypatch, caplog):
    """The reason otherwise lapses with the pairing in Redis. The line names
    no account or machine."""

    async def nothing():
        pass

    _dial_meanwhile(monkeypatch, nothing)
    await _store()
    caplog.set_level("INFO", logger=state.logger.name)

    status, _ = await flow.report(
        "abc", _report(**_CHECKED_IN), sources=[], settings=_ANYWHERE
    )

    assert status == 422
    failed = [r.getMessage() for r in caplog.records if "pairing failed" in r.getMessage()]
    assert failed == [
        "SSH pairing failed: reason=unreachable path=direct pairing=abc tunnel=-"
    ]


@pytest.mark.asyncio
async def test_a_pairing_refused_or_stopped_logs_once_as_its_owner_sees_it(redis, caplog):
    """Every refusal stops the pairing, which its owner sees as the script's
    failure, so it is logged there, once."""
    pairing = await _store()
    caplog.set_level("INFO", logger=state.logger.name)

    assert await state.stop(pairing, "The machine's account cannot log in.")

    failed = [r.getMessage() for r in caplog.records if "pairing failed" in r.getMessage()]
    assert failed == [
        "SSH pairing failed: reason=script_failed path=direct pairing=abc tunnel=-"
    ]


@pytest.mark.parametrize(
    "fields,tunnel_id,path",
    [
        ({"tunnel_only": True}, _TUNNEL, "helper"),
        ({}, _TUNNEL, "script_tunnel"),
        ({}, None, "direct"),
    ],
)
def test_a_pairing_is_reached_by_helper_tunnel_or_dial(fields, tunnel_id, path, caplog):
    pairing = _pairing().model_copy(
        update={"machine": _machine(**fields), "tunnel_id": tunnel_id}
    )
    caplog.set_level("INFO", logger=state.logger.name)

    state._log_failed(pairing, "unreachable")

    assert f" path={path} " in caplog.records[-1].getMessage()


@pytest.mark.parametrize("enabled,helper", [(True, True), (False, True), (True, False)])
def test_pairing_explains_only_available_gateway_routes(monkeypatch, enabled, helper):
    monkeypatch.setattr(
        dial, "gateway_public_address", lambda: GatewayAddress("gw.example.org", 2022)
    )
    issue = dial.diagnosis(
        _machine(tunnel_only=helper, gateway_wss=enabled),
        _missed("not_connected"),
        tunneled=True,
    )
    assert "2022" in issue.message
    assert ("443" in issue.message) == (enabled and helper)
