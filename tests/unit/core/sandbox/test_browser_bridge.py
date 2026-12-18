"""The bridge is what stands in for the Origin check it removes, so what it lets
through is the contract; the wrapper and the gate decide what reaches the engine."""

from __future__ import annotations

import contextlib
import dataclasses
import fcntl
import io
import ipaddress
import itertools
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from typing import get_args

import pytest

from harness.core.sandbox._shared import _internal_package_files, _internal_package_uploads
from harness.core.sandbox.browser_runtime import (
    care,
    choices,
    daemon,
    desktop_host,
    devtools,
    fit,
    gate,
    hold,
    host,
    install,
    launch,
    machine,
    protocol,
    proxy,
    quality,
    relay,
    screen,
    signin,
    system,
    tabs,
    video,
    window,
    wrapper,
)
from harness.core.sandbox.browser_runtime.devtools import DevToolsError
from harness.core.sandbox.browser_runtime.host import Host
from harness.core.sandbox.browser_runtime.launch import Launch
from harness.core.sandbox.browser_runtime.relay import read_upgrade
from harness.core.sandbox.providers import provider_class
from harness.core.sandbox.providers._image_recipe import Copy, Run, image_recipe
from harness.core.sandbox.toolset_runtime import converge as toolset_converge
from harness.core.sandbox.toolset_runtime import units as toolset_units

_ROOT = Path(__file__).resolve().parents[4]
_DOCKERFILE = (_ROOT / "Dockerfile.sandbox").read_text()
_SANDBOX_SRC = _ROOT / "src"

TOKEN = "s3cret-token"


@pytest.fixture(autouse=True)
def _state_root(tmp_path_factory, monkeypatch):
    """The machine's state lives beside the package it ships in, which under
    test is the checkout's ``src``: a test that took a lock without pointing
    it elsewhere left ``src/harness/core/.browser/`` behind."""
    monkeypatch.setattr(protocol, "_STATE_ROOT", tmp_path_factory.mktemp("browser-state"))


def _head(target: str = f"/b/{TOKEN}?pacing=ack&maxFps=10", *extra: str) -> bytes:
    lines = [
        f"GET {target} HTTP/1.1",
        "Host: 9224-abc.preview.example.com",
        "Connection: Upgrade",
        "Upgrade: websocket",
        "Sec-WebSocket-Key: abc==",
        "Sec-WebSocket-Version: 13",
        *extra,
    ]
    return ("\r\n".join(lines) + "\r\n\r\n").encode()


def _stream_head(head: bytes) -> bytes:
    """What the bridge sends the engine's stream for *head*."""
    upgrade, refusal = read_upgrade(head, TOKEN)
    assert upgrade is not None and not upgrade.video, refusal
    return upgrade.stream_head()


def test_the_upgrade_loses_its_token_and_keeps_the_stream_settings():
    upgrade = _stream_head(_head())
    assert upgrade.split(b"\r\n")[0] == b"GET /?pacing=ack&maxFps=10 HTTP/1.1"
    assert TOKEN.encode() not in upgrade


def test_only_what_an_upgrade_needs_goes_on():
    upgrade = _stream_head(
        _head(
            f"/b/{TOKEN}",
            "Origin: https://app.example.com",
            "Cookie: session=1",
            "E2B-Traffic-Access-Token: provider-credential",
        )
    )
    lowered = upgrade.lower()
    assert b"origin" not in lowered
    assert b"cookie" not in lowered
    assert b"provider-credential" not in lowered
    assert b"sec-websocket-key: abc==" in lowered


@pytest.mark.parametrize(
    "target",
    [
        "/",
        "/b/",
        "/b/wrong",
        f"/b/{TOKEN.upper()}",
        f"/b/{TOKEN}x",
        f"/x/{TOKEN}",
        f"/?token={TOKEN}",
    ],
)
def test_nothing_but_the_token_opens_it(target: str):
    assert read_upgrade(_head(target), TOKEN) == (None, b"403 Forbidden")


def test_the_token_without_an_upgrade_is_refused():
    head = f"GET /b/{TOKEN} HTTP/1.1\r\nHost: x\r\n\r\n".encode()
    assert read_upgrade(head, TOKEN) == (None, b"426 Upgrade Required")


@pytest.mark.parametrize(
    "head", [b"", b"GET\r\n\r\n", f"POST /b/{TOKEN} HTTP/1.1\r\n\r\n".encode(), b"GET / HTTP/1.1"]
)
def test_anything_else_is_a_bad_request(head: bytes):
    assert read_upgrade(head, TOKEN) == (None, b"400 Bad Request")


@pytest.fixture(autouse=True)
def _no_desktop_app(monkeypatch):
    """No helper names a desktop app, whatever the machine running the tests
    has set, unless a test stands one in (``desktop``)."""
    monkeypatch.delenv(host.HELPER_DIR_ENV, raising=False)
    monkeypatch.delenv(host.DESKTOP_APP_ENV, raising=False)


@pytest.fixture(autouse=True)
def _managed_policy(tmp_path_factory, monkeypatch):
    """The managed policy a cloud computer's image carries, without which its
    host is not ready; beside the test's own folder, which some read whole."""
    policy = tmp_path_factory.mktemp("policy") / "langalpha.json"
    policy.write_text("{}")
    monkeypatch.setattr(host, "CHROME_POLICY_FILE", str(policy))


def test_a_cloud_host_is_ready_only_with_the_managed_policy(tmp_path, monkeypatch):
    engine_file = tmp_path / "agent-browser"
    engine_file.write_text("#!/bin/sh\n")
    engine_file.chmod(0o755)
    cloud = Host(engine=str(engine_file), chrome=_chrome_stub(tmp_path))
    assert cloud.ready()

    monkeypatch.setattr(host, "CHROME_POLICY_FILE", str(tmp_path / "missing.json"))

    assert not cloud.ready()
    # A person's own machine runs their own Chrome, which this policy is not for.
    assert dataclasses.replace(cloud, own=True).ready()


def _chrome_stub(folder: Path) -> str:
    """A Chrome to stand beside the engine, which a host is ready only with."""
    chrome = folder / "chrome"
    chrome.write_text("#!/bin/sh\n")
    chrome.chmod(0o755)
    return str(chrome)


def _use_host(monkeypatch, **recorded) -> Host:
    """Stand *recorded* in for what ``install`` would have recorded."""
    chosen = Host(**recorded)
    monkeypatch.setattr(host, "current", lambda: chosen)
    return chosen


def _read_proc(monkeypatch, root: Path) -> None:
    """Read processes from *root* as from Linux's ``/proc``, on any machine."""
    monkeypatch.setattr(system, "_PROC", root)
    monkeypatch.setattr(system, "processes", lambda wanted=None: system._linux_processes())


class _Ran(Exception):
    """Stands in for exec, which would replace the test process."""


_STANDARD = Launch("", "standard")
#: The real ones, where a fixture or test stands others in for them.
_REAL_CHECK = gate.check


def _admits(launched: Launch, release=lambda: None):
    """A gate that admits every command on *launched*."""
    return lambda use, user_agent, **_: (launched, release)


#: The largest page a launch is given, before the fixture below sets it aside.
_PAGE_MAX = gate._page_max


@pytest.fixture(autouse=True)
def _launches_compared_by_their_choices(monkeypatch):
    """A browser's largest page is pinned by its own tests (``_PAGE_MAX``);
    everywhere else a launch is the choices it was started with."""
    monkeypatch.setattr(gate, "_page_max", lambda h, scale: (0, 0))


def _check(use: str, user_agent: str = "") -> Launch:
    """The launch the gate settles, its admission let go at once, as a command
    that becomes the engine's lets it go."""
    launched, release = gate.check(use, user_agent)
    release()
    return launched


def _choose(**chosen: object) -> None:
    """Hold *chosen* as the server's last save, sign-ins off unless it says."""
    choices.keep(protocol.Choices(**{"signins": False, **chosen}))
_REAL_ENGINE_GONE = care.Look.engine_gone
_REAL_CURRENT = launch.current


@pytest.fixture
def engine(tmp_path, monkeypatch):
    """What ``wrapper.main`` would exec: the argv and environment, or nothing."""
    binary = tmp_path / "engine"
    binary.write_text("#!/bin/sh\n")
    binary.chmod(0o755)
    _use_host(monkeypatch, engine=str(binary), chrome=_chrome_stub(tmp_path))
    monkeypatch.setattr(wrapper.os, "getuid", lambda: 1000)
    monkeypatch.setattr(wrapper, "_OOM_SCORE", tmp_path / "oom_score_adj")
    monkeypatch.setattr(gate, "check", _admits(_STANDARD))
    monkeypatch.setattr(launch, "current", lambda: None)
    ran: dict = {}

    def execute(path, argv, env):
        ran.update(path=path, argv=argv, env=env)
        raise _Ran

    monkeypatch.setattr(wrapper.os, "execve", execute)
    monkeypatch.setattr(wrapper.os, "execvpe", execute)
    return ran


def _run(*args: str) -> int | None:
    try:
        return wrapper.main(list(args))
    except _Ran:
        return None
    except SystemExit as e:
        return e.code


def _use(*args: str) -> str:
    return wrapper.use(wrapper.expand(wrapper.parse(args)))


@pytest.mark.parametrize(
    "args",
    [
        ("state", "load", "x"),
        ("auth", "login"),
        ("connect", "9222"),
        ("open", "https://example.com", "--profile", "Default"),
        ("--state", "x.json", "open", "https://example.com"),
        ("--cdp", "9222", "open", "https://example.com"),
        ("-p", "browserbase", "open", "https://example.com"),
        ("--session=work", "snapshot"),
    ],
)
def test_the_wrapper_refuses_what_would_log_the_browser_in(engine, capsys, args):
    assert _run(*args) == protocol.REFUSED
    assert "logged out" in capsys.readouterr().err
    assert engine == {}


@pytest.mark.parametrize(
    "flag",
    [
        "--args", "--proxy=http://x", "--headed", "--executable-path",
        # The daemon's own settings: one that differs stops the daemon and its browser.
        "--idle-timeout=0", "--action-policy=p.json", "--confirm-actions=close", "--debug",
        "--no-auto-dialog",
    ],
)
def test_the_wrapper_refuses_a_launch_option_that_would_lose_the_pages(engine, capsys, flag):
    assert _run(flag, "get", "url") == protocol.REFUSED
    assert capsys.readouterr().err == protocol.RESTART_MESSAGE.format(flag.partition("=")[0]) + "\n"
    assert engine == {}


def test_a_bare_flag_with_a_value_is_not_the_flag(engine):
    assert _run("--headed=1", "get", "url") is None


def test_help_runs_whatever_the_browser_s_state(engine, monkeypatch):
    """It starts no browser, so memory or a person's hold has nothing to refuse."""

    def refuse(use, user_agent, **_):
        raise gate.Refused(protocol.MEMORY_MESSAGE)

    monkeypatch.setattr(gate, "check", refuse)
    assert _run("--help") is None
    assert engine["argv"] == [host.current().engine, "--help"]
    assert _run("snapshot") == protocol.GATE_REFUSED


@pytest.mark.parametrize(
    ("setting_up", "own", "said"),
    [
        (True, True, protocol.SETTING_UP_MESSAGE),
        (False, True, protocol.NO_CHROME_MESSAGE),
        (False, False, protocol.NOT_INSTALLED_MESSAGE),
    ],
    ids=["being set up", "own machine with no Chrome", "neither"],
)
def test_a_computer_with_no_browser_to_run_says_why(engine, monkeypatch, capsys, setting_up, own, said):
    """What the agent tells the person, who acts on it in the Browser tab."""
    engine_bin = host.current().engine
    if own:
        _use_host(monkeypatch, own=True, engine=engine_bin, chrome="/nowhere/chrome")
    else:
        _use_host(monkeypatch, engine="/nowhere/agent-browser")
    monkeypatch.setattr(wrapper, "installing", lambda: setting_up)
    assert _run("get", "url") == protocol.NOT_INSTALLED
    assert capsys.readouterr().err == said + "\n"
    assert engine == {}


@pytest.mark.parametrize(
    "args,use",
    [
        (("snapshot", "-i"), "look"),
        (("--json", "get", "text", "@e1"), "look"),
        (("tab", "list"), "look"),
        (("tab",), "look"),
        (("network", "requests"), "look"),
        (("--help",), "none"),
        (("--version",), "none"),
        (("click", "--help"), "none"),
        (("batch", "close", "-h"), "none"),
        (("click", "@e1"), "act"),
        (("open", "https://example.com"), "act"),
        (("tab", "new"), "grow"),
        (("click", "@e1", "--new-tab"), "grow"),
        (("batch", "click --new-tab @e1"), "grow"),
        (("--user-agent", "Name a@example.com", "snapshot", "-i"), "look"),
        (("network", "route", "x"), "act"),
        # Script can open a tab, as the engine itself suggests for one it tracks.
        (("eval", "window.open('https://example.com')"), "grow"),
        (("addinitscript", "x.js"), "grow"),
        (("close",), "close"),
        (("--json", "tab", "--json", "new"), "grow"),
        # Closing and going on opens another browser.
        (("batch", "close", "open https://example.com"), "reopen"),
        (("batch", "close", "snapshot"), "reopen"),
        (("batch", "click @e1", "close"), "closes"),
        (("batch", "close", "quit"), "close"),
        (("batch", "close"), "close"),
        # What runs before a close may first open the browser it closes.
        (("batch", "snapshot", "close"), "closes"),
        (("batch", "tab new", "close"), "closes"),
        # The launch options the wrapper always sets make the engine launch
        # ahead of any command, so even a read of an address opens the browser.
        (("read", "https://example.com"), "look"),
    ],
)
def test_the_wrapper_sorts_what_only_reads_from_what_acts(args: tuple[str, ...], use: str):
    assert _use(*args) == use


def test_the_user_agent_asked_for_is_the_last_one_given():
    asked = wrapper.parse(["open", "--user-agent=One", "--user-agent", "Two", "x"])
    assert (wrapper.use([asked]), wrapper.asked_user_agent(asked, "Env")) == ("act", "Two")
    assert wrapper.asked_user_agent(wrapper.parse(["open", "x"]), "Env") == "Env"


@pytest.mark.parametrize(
    "args",
    [
        ("--allow-unknown", "click", "@e1"),
        ("--json", "click", "@e1"),
        ("", "click", "@e1"),
        ("--headed=1", "click", "@e1"),
        ("--allow-unknown", "batch", "click @e1"),
        ("batch", "snapshot", "batch 'click @e1'"),
        ("--download-path=/tmp", "click", "@e1"),
    ],
)
def test_an_option_before_the_command_never_hides_an_act(args: tuple[str, ...]):
    """The engine reads the first word that is not an option as the command, so
    one unknown here moves nothing: a click past it is still a click."""
    assert _use(*args) == "act"


@pytest.mark.parametrize(
    ("args", "use"),
    [
        (("--allow-unknown", "snapshot"), "act"),
        (("--allow-unknown", "--json", "snapshot"), "act"),
        (("--download-path=/tmp", "snapshot"), "look"),
        (("--json", "true", "snapshot"), "look"),
        (("--allow-unknown",), "look"),
        (("wait", "--fn=window.done"),"grow"),
        (("wait", "-f", "window.done"),"grow"),
        (("batch", "wait --max-output --fn 'document.body.click(),true'"),"grow"),
        (("batch", "wait --max-output -f 'document.body.click(),true'"),"grow"),
        (("wait", "#ready"), "look"),
    ],
)
def test_an_option_no_one_here_knows_makes_a_read_an_act(args: tuple[str, ...], use: str):
    """It could make the engine read another word as the command."""
    assert _use(*args) == use


def test_a_command_line_is_read_once_into_one_shape():
    read = wrapper.parse(["--json", "--user-agent=UA", "tab", "--session", "s", "new", "x"])
    assert read == wrapper.Invocation(
        name="tab",
        sub="new",
        args=("new", "x"),
        options=(("--json", None), ("--user-agent", "UA"), ("--session", "s")),
        given=("--json", "--user-agent=UA", "tab", "--session", "s", "new", "x"),
    )
    assert [each.name for each in wrapper.expand(wrapper.parse(["batch", "snapshot", "batch 'tab new'"]))] == [
        "batch",
        "snapshot",
        "batch",
        "tab",
    ]
    # In the order the engine runs them, a nested batch's commands first.
    assert [each.name for each in wrapper.expand(wrapper.parse(["batch", "batch 'tab new'", "snapshot"]))] == [
        "batch",
        "batch",
        "tab",
        "snapshot",
    ]


@pytest.mark.parametrize(
    ("args", "named"),
    [
        (("--allow-unknown", "state", "load", "x"), "state"),
        (("--allow-unknown", "batch", "state load x"), "state"),
        (("batch", "snapshot", "batch 'state load x'"), "state"),
        (("-p=browserbase", "open", "https://example.com"), "-p"),
        (("cookies", "--allow-unknown", "set", "a", "b"), "cookies set"),
    ],
)
def test_a_login_past_an_unknown_option_or_inside_a_batch_is_refused(engine, capsys, args, named):
    assert _run(*args) == protocol.REFUSED
    assert capsys.readouterr().err == protocol.LOGGED_OUT_MESSAGE.format(named) + "\n"
    assert engine == {}


@pytest.mark.parametrize(
    ("args", "named"),
    [
        (("open",), "open"),
        (("--json", "open"), "open"),
        (("batch", "open", "open https://example.com"), "open"),
        (("goto",), "goto"),
        (("navigate",), "navigate"),
    ],
)
def test_an_open_with_no_address_is_refused_as_a_restart(engine, capsys, args, named):
    """With no address the engine launches the browser again over the open one,
    which loses its pages. ``goto`` and ``navigate`` are its names for ``open``."""
    assert _run(*args) == protocol.REFUSED
    assert capsys.readouterr().err == protocol.RESTART_MESSAGE.format(f"`{named}` without an address") + "\n"
    assert engine == {}


@pytest.mark.parametrize(
    ("args", "opens"),
    [
        (("open", "https://example.com"), True),
        (("goto", "example.com"), True),
        (("batch", "navigate https://example.com", "snapshot"), True),
        (("batch", "snapshot", "open https://example.com"), False),
        # A nested batch runs before the commands given after it.
        (("batch", "batch 'get url'", "open https://example.com"), False),
        (("batch", "batch 'open https://example.com'", "get url"), True),
        (("click", "@e1"), False),
    ],
)
def test_a_command_opens_its_own_page_only_when_it_goes_to_an_address_first(args, opens):
    assert wrapper.opens_page(wrapper.expand(wrapper.parse(args))) is opens


def test_a_click_past_an_unknown_option_is_refused_while_the_person_holds_the_page(state, engine, monkeypatch, capsys):
    monkeypatch.setattr(gate, "check", _REAL_CHECK)
    hold.control("a", "take")
    assert _run("--allow-unknown", "click", "@e1") == protocol.GATE_REFUSED
    assert capsys.readouterr().err == protocol.HELD_MESSAGE + "\n"
    assert engine == {}


def test_a_command_runs_on_the_host_recorded_while_it_waited_for_admission(engine, tmp_path, monkeypatch):
    """A setup holds the same admission while it records another engine or
    ports, so what the command read before waiting is not what it runs on."""
    upgraded = tmp_path / "engine-new"
    upgraded.write_text("#!/bin/sh\n")
    upgraded.chmod(0o755)
    newer = Host(engine=str(upgraded), chrome=_chrome_stub(tmp_path), proxy_port=40123)

    def admitted_after_a_setup(use, user_agent, **_):
        monkeypatch.setattr(host, "current", lambda: newer)
        return _STANDARD, lambda: None

    monkeypatch.setattr(gate, "check", admitted_after_a_setup)
    assert _run("get", "url") is None
    assert engine["argv"] == [str(upgraded), "get", "url"]
    assert engine["env"]["AGENT_BROWSER_PROXY"] == newer.proxy_url


def test_the_wrapper_runs_a_command_with_the_user_agent_the_gate_holds(engine, monkeypatch):
    monkeypatch.setattr(gate, "check", _admits(Launch("Held a@example.com", "standard")))
    monkeypatch.setenv("AGENT_BROWSER_PROFILE", "Default")
    assert _run("get", "url") is None
    assert engine["argv"] == [host.current().engine, "get", "url"]
    assert engine["env"]["AGENT_BROWSER_USER_AGENT"] == "Held a@example.com"
    assert engine["env"]["AGENT_BROWSER_STREAM_PORT"] == str(protocol.STREAM_PORT)
    assert "AGENT_BROWSER_PROFILE" not in engine["env"]


@pytest.mark.parametrize(
    "name",
    [
        "AGENT_BROWSER_DEBUG", "AGENT_BROWSER_ACTION_POLICY", "AGENT_BROWSER_CONFIRM_ACTIONS",
        "AGENT_BROWSER_DEFAULT_TIMEOUT", "AGENT_BROWSER_NO_AUTO_DIALOG",
    ],
)
def test_a_daemon_setting_from_the_environment_never_reaches_the_engine(engine, monkeypatch, name):
    """Each is part of the daemon's fingerprint, so a value that differs from the
    running daemon's restarts it, and the browser with it, even on a read."""
    monkeypatch.setenv(name, "1")
    assert _run("get", "url") is None
    assert name not in engine["env"]


@pytest.mark.parametrize(
    ("args", "named"),
    [
        (("cookies",), "`cookies`"),
        (("cookies", "get"), "`cookies`"),
        (("cookies", "list"), "`cookies`"),
        (("--json", "cookies"), "`cookies`"),
        # The engine takes the word after `cookies` as the operation and reads
        # any it does not know, a flag included.
        (("cookies", "--all", "clear"), "`cookies`"),
        (("cookies", "--user-agent=x", "clear"), "`cookies`"),
        (("storage", "local"), "`storage` read"),
        (("storage", "local", "access_token"), "`storage` read"),
        (("storage", "session", "get", "token"), "`storage` read"),
        (("network", "har", "start"), "`network har`"),
        (("get", "cdp-url"), "`get cdp-url`"),
        (("batch", "open https://example.com", "cookies"), "`cookies`"),
    ],
)
def test_what_would_print_kept_sign_ins_is_refused(engine, monkeypatch, capsys, args, named):
    """What the agent's commands print reaches the model, and is kept with the thread."""
    monkeypatch.setattr(signin, "kept", lambda: True)
    assert _run(*args) == protocol.REFUSED
    assert capsys.readouterr().err == protocol.SIGNINS_MESSAGE.format(named) + "\n"
    assert engine == {}


@pytest.mark.parametrize(
    "args",
    [("cookies", "clear"), ("storage", "local", "set", "k", "v"), ("storage", "local", "clear"), ("get", "url")],
)
def test_clearing_or_setting_what_a_page_keeps_prints_nothing_and_runs(engine, monkeypatch, args):
    monkeypatch.setattr(signin, "kept", lambda: True)
    assert _run(*args) is None
    assert engine["argv"][1:] == list(args)


def test_a_browser_that_keeps_no_sign_ins_reads_its_cookies(engine, monkeypatch):
    monkeypatch.setattr(signin, "kept", lambda: False)
    assert _run("cookies") is None


@pytest.mark.parametrize(
    ("launched", "chosen"), [(True, [False, False]), (False, [False, True])], ids=["settled kept", "chosen since"]
)
def test_the_sign_in_refusal_follows_the_settled_launch_and_the_choice(engine, monkeypatch, capsys, launched, chosen):
    """The gate settles on a browser kept or not after the wrapper has read its
    arguments, and a choice saved meanwhile keeps the next browser's sign-ins."""
    released = []
    monkeypatch.setattr(gate, "check", _admits(Launch("", "standard", kept=launched), lambda: released.append(True)))
    choices = iter(chosen)
    monkeypatch.setattr(signin, "kept", lambda: next(choices))
    assert _run("cookies") == protocol.REFUSED
    assert capsys.readouterr().err == protocol.SIGNINS_MESSAGE.format("`cookies`") + "\n"
    assert (engine, released) == ({}, [True])


@pytest.mark.parametrize(("open_kept", "chosen"), [(True, False), (False, True)], ids=["open kept", "chosen"])
def test_a_read_refused_where_it_reads_changes_nothing_the_gate_records(engine, monkeypatch, capsys, open_kept, chosen):
    """Refused before the gate, so a batch that would also close the browser or
    set a user agent leaves the launch the next command finds as it was."""
    monkeypatch.setattr(launch, "current", lambda: Launch("", "standard", kept=True) if open_kept else None)
    monkeypatch.setattr(signin, "kept", lambda: chosen)
    monkeypatch.setattr(gate, "check", lambda use, user_agent, **_: pytest.fail("the gate ran"))
    assert _run("batch", "close", "cookies") == protocol.REFUSED
    assert capsys.readouterr().err == protocol.SIGNINS_MESSAGE.format("`cookies`") + "\n"
    assert engine == {}


def test_the_headers_that_carry_sign_ins_are_hidden_and_nothing_else():
    printed = json.dumps(
        {
            "data": {
                "requests": [
                    {
                        "url": "https://example.com/api",
                        "headers": {"Authorization": "Bearer t", "Cookie": "sid=1", "Accept": "*/*"},
                        "responseHeaders": {"set-cookie": "sid=2", "content-type": "text/html"},
                    }
                ],
                "har": [{"name": "Proxy-Authorization", "value": "Basic x"}, {"name": "Accept", "value": "*/*"}],
                "title": "株価",
            }
        }
    )
    hidden = json.loads(wrapper.hide_signins(printed))["data"]
    [request] = hidden["requests"]
    assert request["headers"] == {"Authorization": "[hidden]", "Cookie": "[hidden]", "Accept": "*/*"}
    assert request["responseHeaders"] == {"set-cookie": "[hidden]", "content-type": "text/html"}
    assert hidden["har"] == [{"name": "Proxy-Authorization", "value": "[hidden]"}, {"name": "Accept", "value": "*/*"}]
    assert "株価" in wrapper.hide_signins(printed)


def test_a_sign_in_header_is_hidden_whatever_its_value_holds():
    """A response's cookies come as a list of each when there are several."""
    printed = json.dumps({"responseHeaders": {"Set-Cookie": ["a=1", "b=2"], "Vary": ["Accept"]}})
    assert json.loads(wrapper.hide_signins(printed)) == {
        "responseHeaders": {"Set-Cookie": "[hidden]", "Vary": ["Accept"]}
    }


def test_a_batch_s_lines_are_each_hidden_and_text_passes_as_printed():
    printed = 'GET https://example.com\n{"headers": {"cookie": "sid=1"}}\n'
    assert wrapper.hide_signins(printed) == 'GET https://example.com\n{"headers": {"cookie": "[hidden]"}}\n'


def test_the_network_commands_of_a_kept_browser_run_beside_the_wrapper_with_sign_ins_hidden(
    engine, monkeypatch, capsys
):
    """It reads what the engine prints, so it does not become the engine, and
    lets the next command in once the engine's has started."""
    monkeypatch.setattr(signin, "kept", lambda: True)
    released = []
    monkeypatch.setattr(gate, "check", _admits(_STANDARD, lambda: released.append(True)))

    class Engine:
        returncode = 0

        def __init__(self, argv, env, stdout):
            self.argv = argv
            assert released == []

        def communicate(self):
            assert released == [True]
            return json.dumps({"headers": {"Cookie": "sid=1"}}).encode(), None

    monkeypatch.setattr(wrapper.subprocess, "Popen", Engine)
    assert _run("--json", "network", "requests") == 0
    assert json.loads(capsys.readouterr().out) == {"headers": {"Cookie": "[hidden]"}}
    assert engine == {}


def test_the_wrapper_passes_on_a_refusal_and_runs_nothing(engine, monkeypatch, capsys):
    def refuse(use, user_agent, **_):
        raise gate.Refused(protocol.HELD_MESSAGE)

    monkeypatch.setattr(gate, "check", refuse)
    assert _run("click", "@e1") == protocol.GATE_REFUSED
    assert capsys.readouterr().err == protocol.HELD_MESSAGE + "\n"
    assert engine == {}


def test_a_gate_that_fails_otherwise_costs_the_view_not_the_command(engine, monkeypatch):
    def broken(use, user_agent, **_):
        raise OSError("no state directory")

    monkeypatch.setattr(gate, "check", broken)
    monkeypatch.setenv("AGENT_BROWSER_USER_AGENT", "Asked a@example.com")
    assert _run("click", "@e1") is None
    assert "AGENT_BROWSER_USER_AGENT" not in engine["env"]


@pytest.mark.parametrize(
    ("uid", "can_drop", "dropped"),
    [(0, True, True), (0, False, False), (1000, True, False)],
    ids=["root", "root that cannot drop it", "not root"],
)
def test_the_wrapper_keeps_chrome_from_raising_its_threads_when_run_as_root(
    engine, monkeypatch, uid, can_drop, dropped
):
    monkeypatch.setattr(wrapper.os, "getuid", lambda: uid)
    monkeypatch.setattr(wrapper, "_can_drop_nice", lambda: can_drop)
    assert _run("get", "url") is None
    expected = [host.current().engine, "get", "url"]
    if dropped:
        expected = ["setpriv", "--bounding-set=-sys_nice", "--inh-caps=-sys_nice", *expected]
    assert engine["argv"] == expected


def test_the_uploaded_wrapper_runs_the_uploaded_runtime(tmp_path):
    """The wrapper on PATH finds the runtime from its own place, so lay both out
    as the upload does and run them under the machine's isolated Python."""
    src = tmp_path / "_internal" / "src"
    for local, rel, mode in _internal_package_uploads(_SANDBOX_SRC, provider_class("docker")):
        target = src / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(local if isinstance(local, bytes) else local.read_bytes())
        if mode is not None:
            target.chmod(mode)
    shipped = src / "la" / "bin" / "agent-browser"
    result = subprocess.run(
        ["sh", str(shipped), "auth", "login"], capture_output=True, text=True, timeout=10
    )
    assert (result.returncode, result.stderr) == (
        protocol.REFUSED,
        protocol.LOGGED_OUT_MESSAGE.format("auth") + "\n",
    )
    result = subprocess.run(
        ["python3", "-I", str(src / protocol.PACKAGE_NAME), "control", "view-1", "release"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert json.loads(result.stdout) == {"held": False}


def _listening(up: bool):
    return lambda port, wait_s=0.0: up


@pytest.fixture
def state(tmp_path, monkeypatch):
    """The runtime's state directory, with no browser, bridge or proxy up. The
    engine's daemon counts as running, so what a test sets for the browser stands
    until it says the engine is gone."""
    monkeypatch.setattr(protocol, "_STATE_ROOT", tmp_path)
    directory = tmp_path / protocol.STATE_DIR
    directory.mkdir()
    # The machine's limits, none set until a test writes them.
    monkeypatch.setattr(system, "_CGROUP", tmp_path)
    monkeypatch.setattr(system, "_MEMINFO", tmp_path / "no-meminfo")
    monkeypatch.setattr(quality.os, "cpu_count", lambda: 1)
    # No virtual screen, whatever the machine running the tests has installed.
    monkeypatch.setattr(window.shutil, "which", lambda name: None)
    monkeypatch.setattr(screen, "which", lambda name: None)
    monkeypatch.setattr(relay, "ensure", lambda wait_s=0.0: True)
    monkeypatch.setattr(relay, "screen_ready", lambda: True)
    monkeypatch.setattr(proxy, "ensure", lambda: True)
    monkeypatch.setattr(care.Look, "engine_gone", lambda self: False)
    monkeypatch.setattr(daemon, "listening", _listening(False))
    monkeypatch.setattr(care, "_GONE_S", 0)
    # No process of the host's: the gate ends a browserless daemon it finds.
    _read_proc(monkeypatch, tmp_path / "no-proc")
    # No video wheel to fetch for this Python, wherever the tests run.
    monkeypatch.setattr(install, "video_wheel", lambda: None)
    return directory


def test_reading_runs_and_acting_is_refused_while_the_person_holds_the_page(state):
    assert hold.control("a", "take") is True
    assert _check("look") == _STANDARD
    with pytest.raises(gate.Refused, match=re.escape(protocol.HELD_MESSAGE)):
        _check("act")


@pytest.mark.parametrize("failing", ["proxy", "bridge"])
def test_a_start_that_cannot_spawn_still_leaves_the_hold_to_decide(state, monkeypatch, failing):
    """Short of memory a fork fails, which is when the person's hold matters most."""

    def no_fork(*_args, **_kwargs):
        raise OSError(12, "Cannot allocate memory")

    monkeypatch.setattr(proxy if failing == "proxy" else relay, "ensure", no_fork)
    monkeypatch.setattr(daemon, "listening", _listening(True))
    hold.control("a", "take")
    assert _check("look") == _STANDARD
    with pytest.raises(gate.Refused, match=re.escape(protocol.HELD_MESSAGE)):
        _check("act")


def test_a_hold_that_stopped_renewing_lapses_by_itself(state, monkeypatch):
    hold.control("a", "take")
    later = time.time() + hold.CONTROL_LEASE_S + 1
    monkeypatch.setattr(hold.time, "time", lambda: later)
    assert hold.held() is False
    assert hold.control("a", "renew") is False


def test_acting_after_a_hold_is_refused_once_until_the_page_is_read(state):
    assert _check("act") == _STANDARD
    hold.control("a", "take")
    hold.control("a", "release")
    with pytest.raises(gate.Refused, match=re.escape(protocol.CHANGED_MESSAGE)):
        _check("act")
    assert _check("act") == _STANDARD

    hold.control("a", "take")
    hold.control("a", "release")
    assert _check("look") == _STANDARD
    assert _check("act") == _STANDARD


def test_a_read_during_a_hold_does_not_clear_the_refusal_after_it(state):
    hold.control("a", "take")
    assert _check("look") == _STANDARD
    hold.control("a", "release")
    with pytest.raises(gate.Refused, match=re.escape(protocol.CHANGED_MESSAGE)):
        _check("act")


def test_renewing_a_hold_is_not_a_new_hold(state):
    hold.control("a", "take")
    before = hold._read().epoch
    hold.control("a", "take")
    assert hold._read().epoch == before


def test_a_take_landing_while_the_agent_reads_is_not_marked_seen(state):
    """The read and its note of what the agent saw happen under the hold's lock,
    so a take cannot land between them and go unnoticed."""
    lock = protocol.state_file(hold._LOCK)
    with open(lock, "a") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        reader = threading.Thread(target=hold.refusal, args=("look",))
        reader.start()
        time.sleep(0.2)
        assert reader.is_alive()
        # The person's take, landing while the agent's read waits for the lock.
        protocol.write_state(
            hold._FILE, json.dumps({"leases": {"a": time.time() + 60}, "epoch": 1, "seen": 0})
        )
    reader.join(5)
    hold.control("a", "release")
    with pytest.raises(gate.Refused, match=re.escape(protocol.CHANGED_MESSAGE)):
        _check("act")


def test_the_hold_is_one_document_written_whole(state):
    hold.control("a", "take")
    stored = json.loads(protocol.state_file(hold._FILE).read_text())
    assert set(stored) == {"leases", "epoch", "seen"}
    assert (stored["epoch"], stored["seen"], list(stored["leases"])) == (1, 0, ["a"])
    assert sorted(path.name for path in state.iterdir()) == [hold._FILE, hold._LOCK]
    assert protocol.state_file(hold._FILE).stat().st_mode & 0o777 == 0o600
    hold.forget()
    assert hold._read() == hold.Hold()


def test_a_user_agent_holds_until_the_browser_closes(state, monkeypatch):
    up = [False]
    monkeypatch.setattr(daemon, "listening", lambda port, wait_s=0.0: up[0])
    one = Launch("One a@example.com", "standard")
    assert _check("act", "One a@example.com") == one
    up[0] = True
    assert _check("look") == one
    assert _check("act", "One a@example.com") == one

    with pytest.raises(gate.Refused, match=re.escape(protocol.USER_AGENT_MESSAGE)):
        _check("look", "Two a@example.com")
    assert _check("close") == dataclasses.replace(one, closing=True)
    # A close that never finished: the browser is up on what it was launched with.
    assert _check("look") == one
    assert _check("close") == dataclasses.replace(one, closing=True)
    with pytest.raises(gate.Refused):
        _check("look", "Two a@example.com")
    up[0] = False
    assert _check("act", "Two a@example.com") == Launch("Two a@example.com", "standard")


def test_a_user_agent_set_on_a_running_browser_is_refused(state, monkeypatch):
    monkeypatch.setattr(daemon, "listening", _listening(True))
    with pytest.raises(gate.Refused, match=re.escape(protocol.USER_AGENT_MESSAGE)):
        _check("act", "Late a@example.com")


@pytest.mark.parametrize(
    ("engine", "stream_up", "kept"),
    [
        ("daemon", True, True),
        ("daemon", False, True),
        ("command", False, True),
        (None, False, False),
    ],
    ids=["browser up", "browser starting", "command starting it", "browser closed"],
)
def test_what_belongs_to_a_browser_lasts_while_the_engine_runs(
    state, monkeypatch, engine, stream_up, kept
):
    """The bridge is no witness: it outlives a browser that closed on its idle
    timeout by its grace, and here it is up throughout."""
    hold.control("a", "take")
    launch.write(Launch("Kept a@example.com", "light"))
    daemons = [system.Process(pid=7, ppid=1, uid=0, argv=[])] if engine == "daemon" else []

    def gone(pid, sig):
        raise ProcessLookupError(pid)

    # A daemon that runs no Chrome the reading shows, whose end finds it gone.
    monkeypatch.setattr(care.os, "kill", gone)
    monkeypatch.setattr(care.Look, "engine_gone", _REAL_ENGINE_GONE)
    monkeypatch.setattr(care.Look, "daemons", lambda self: daemons)
    monkeypatch.setattr(care.Look, "busy", lambda self: engine == "command")
    monkeypatch.setattr(daemon, "listening", _listening(stream_up))
    _check("look")
    assert hold.held() is kept
    assert (launch.current().user_agent == "Kept a@example.com") is kept


def test_a_restarted_computer_keeps_nothing_of_the_last_browser(state, monkeypatch):
    """Its state files are left and every process is gone."""
    hold.control("a", "take")
    launch.write(Launch("Before the restart", "light"))
    monkeypatch.setattr(care.Look, "engine_gone", lambda self: True)
    assert _check("act") == _STANDARD
    assert hold.held() is False


@pytest.mark.parametrize(
    ("use", "up", "refused"),
    [
        ("grow", True, True),
        ("act", False, True),
        ("act", True, False),
        ("look", False, True),
        ("look", True, False),
        ("close", False, False),
        ("reopen", True, True),
        ("reopen", False, True),
        ("closes", False, True),
        ("closes", True, False),
    ],
)
def test_more_browser_is_refused_when_memory_is_short(state, monkeypatch, use, up, refused):
    (state / "memory.max").write_text("1000\n")
    (state / "memory.stat").write_text("anon 590\nshmem 20\nfile 300\n")
    monkeypatch.setattr(system, "_CGROUP", state)
    monkeypatch.setattr(daemon, "listening", _listening(up))
    if refused:
        with pytest.raises(gate.Refused, match=re.escape(protocol.MEMORY_MESSAGE)):
            _check(use)
    else:
        assert dataclasses.replace(_check(use), closing=False) == _STANDARD


def test_a_batch_that_ends_closed_runs_on_its_browser_and_ends_the_user_agent(state, monkeypatch):
    """What runs before its close works on the page as it is, so the launch stays,
    since a changed one restarts the browser; the user agent ends with the
    browser, and stays if the close never ran. What runs first acts on the page,
    so a person's hold refuses it."""
    up = [True]
    monkeypatch.setattr(daemon, "listening", lambda port, wait_s=0.0: up[0])
    launch.write(Launch("Old", "light"))
    assert _check("closes") == Launch("Old", "light", closing=True)
    assert launch.current() == Launch("Old", "light", closing=True)
    # The batch stopped before its close: the browser and what it runs with stay.
    assert _check("look") == Launch("Old", "light")
    assert _check("closes") == Launch("Old", "light", closing=True)
    up[0] = False
    assert _check("act").user_agent == ""
    up[0] = True
    hold.control("a", "take")
    with pytest.raises(gate.Refused, match=re.escape(protocol.HELD_MESSAGE)):
        _check("closes")


def test_a_batch_that_closes_and_goes_on_starts_its_browser_afresh(state, monkeypatch):
    """Its close ends the browser and the launch on record with it, so the user
    agent and quality are this command's, as for any browser that starts."""
    monkeypatch.setattr(daemon, "listening", _listening(True))
    launch.write(Launch("Old", "light"))
    assert _check("reopen", "New") == Launch("New", "standard")
    assert _check("reopen") == Launch("", "standard")


def test_a_browser_ended_while_tending_is_one_this_command_must_open(state, monkeypatch):
    """Its Chrome had died, so tending ended its daemon and
    stream: acting now opens a browser, which memory must have room for."""
    (state / "memory.max").write_text("1000\n")
    (state / "memory.stat").write_text("anon 590\nshmem 20\nfile 300\n")
    monkeypatch.setattr(system, "_CGROUP", state)
    stream = {"up": True}
    monkeypatch.setattr(daemon, "listening", lambda port, wait_s=0.0: stream["up"])
    monkeypatch.setattr(care.Look, "tend", lambda self, up: stream.update(up=False) or self)
    with pytest.raises(gate.Refused, match=re.escape(protocol.MEMORY_MESSAGE)):
        _check("act")


@pytest.mark.parametrize("cgroup", ["max\n", None], ids=["no limit", "no controller"])
@pytest.mark.parametrize(("anon", "full"), [(500, False), (590, True)])
def test_a_machine_with_no_limit_of_its_own_is_measured_against_all_its_memory(
    state, monkeypatch, tmp_path, cgroup, anon, full
):
    if cgroup:
        (state / "memory.max").write_text(cgroup)
    meminfo = tmp_path / "meminfo"
    meminfo.write_text(
        f"MemTotal:  1000 kB\nMemAvailable:  300 kB\nAnonPages:  {anon} kB\nShmem:  20 kB\nHugePages_Total:  0\n"
    )
    monkeypatch.setattr(system, "_CGROUP", state)
    monkeypatch.setattr(system, "_MEMINFO", meminfo)
    assert care.memory_full() is full


@pytest.mark.parametrize(("rss", "full"), [(500, False), (590, True)])
def test_a_cgroup_v1_limit_is_the_computer_s_share(state, monkeypatch, rss, full):
    (state / "memory").mkdir()
    (state / "memory" / "memory.limit_in_bytes").write_text("1000\n")
    (state / "memory" / "memory.stat").write_text(f"rss 1\nshmem 1\ntotal_rss {rss}\ntotal_shmem 20\ntotal_cache 300\n")
    monkeypatch.setattr(system, "_CGROUP", state)
    assert care.memory_full() is full


def test_a_cgroup_v1_with_no_limit_is_measured_against_all_memory(state, monkeypatch, tmp_path):
    (state / "memory").mkdir()
    (state / "memory" / "memory.limit_in_bytes").write_text("9223372036854771712\n")
    (state / "memory" / "memory.stat").write_text("total_rss 590\ntotal_shmem 20\n")
    meminfo = tmp_path / "meminfo"
    meminfo.write_text("MemTotal:  1000 kB\nAnonPages:  590 kB\nShmem:  20 kB\n")
    monkeypatch.setattr(system, "_CGROUP", state)
    monkeypatch.setattr(system, "_MEMINFO", meminfo)
    assert care.memory_full() is True


def test_a_machine_that_says_neither_is_never_full(state, monkeypatch, tmp_path):
    (state / "memory.max").write_text("max\n")
    monkeypatch.setattr(system, "_CGROUP", state)
    monkeypatch.setattr(system, "_MEMINFO", tmp_path / "absent")
    assert care.memory_full() is False


#: How the engine starts each Chrome: by its name for it, through the runtime's
#: proxy, on a throwaway profile.
_OUR_PROXY = f"--proxy-server=http://127.0.0.1:{protocol.PROXY_PORT}"
_ENGINE_CHROME = [protocol.CHROME_BIN, _OUR_PROXY, f"--user-data-dir=/tmp/{protocol.ENGINE_PROFILE_PREFIX}x"]


def _fake_proc(
    root: Path, pid: int, ppid: int, argv: list[str], exe: str = "/bin/sh", cwd: str = "/", run_state: str = "S"
) -> Path:
    """A process entry as ``care`` reads one: its stat, command line, exe and cwd."""
    entry = root / str(pid)
    entry.mkdir(parents=True)
    (entry / "stat").write_text(f"{pid} (a name) with spaces) {run_state} {ppid} 1 1 0")
    (entry / "cmdline").write_bytes("\0".join(argv).encode() + b"\0")
    (entry / "exe").symlink_to(exe)
    (entry / "cwd").symlink_to(cwd)
    (entry / "oom_score_adj").write_text("0")
    return entry


def test_one_reading_of_the_processes_carries_each_parent_owner_and_command(tmp_path, monkeypatch):
    _read_proc(monkeypatch, tmp_path)
    _fake_proc(tmp_path, 7, 3, ["python3", "-I", "x"])
    (tmp_path / "self").mkdir()
    assert care.look().processes == (system.Process(7, 3, os.getuid(), ["python3", "-I", "x", ""], "/bin/sh"),)


def test_a_process_that_has_ended_is_not_one_of_the_machine_s(tmp_path, monkeypatch):
    """Its files are closed; only its parent has yet to collect it, which on a
    machine with no init to do so is never."""
    _read_proc(monkeypatch, tmp_path)
    _fake_proc(tmp_path, 7, 3, ["python3"])
    _fake_proc(tmp_path, 8, 3, [], run_state="Z")
    assert [p.pid for p in care.look().processes] == [7]


def test_only_a_browser_whose_daemon_died_is_reaped(tmp_path, monkeypatch):
    monkeypatch.setattr(protocol, "_STATE_ROOT", tmp_path)
    monkeypatch.setattr(care, "_GONE_S", 0)
    profile = tmp_path / f"{protocol.ENGINE_PROFILE_PREFIX}1"
    profile.mkdir()
    processes = tmp_path / "processes"
    _read_proc(monkeypatch, processes)
    _fake_proc(processes, 1, 0, ["/sbin/init"], exe="/sbin/init")
    _fake_proc(processes, 2, 1, [protocol.ENGINE_BIN], exe=protocol.ENGINE_BIN)
    _fake_proc(processes, 10, 1, [protocol.CHROME_BIN, _OUR_PROXY, f"--user-data-dir={profile}"])
    _fake_proc(processes, 20, 2, _ENGINE_CHROME)
    killed = []
    monkeypatch.setattr(care.os, "kill", lambda pid, sig: killed.append(pid))
    care.tend(False)
    assert killed == [10]
    assert not profile.exists()


def test_another_engine_s_browser_on_the_machine_is_never_reaped(tmp_path, monkeypatch):
    """A second computer on the same machine, or the person's own engine, names
    its throwaway profiles the same; its daemon is not ours, but its browser is
    not ours to end either."""
    monkeypatch.setattr(protocol, "_STATE_ROOT", tmp_path)
    profile = tmp_path / f"{protocol.ENGINE_PROFILE_PREFIX}1"
    profile.mkdir()
    processes = tmp_path / "processes"
    _read_proc(monkeypatch, processes)
    _fake_proc(processes, 1, 0, ["/sbin/init"], exe="/sbin/init")
    _fake_proc(processes, 3, 1, ["/elsewhere/agent-browser"], exe="/elsewhere/agent-browser")
    other = [protocol.CHROME_BIN, "--proxy-server=http://127.0.0.1:1", f"--user-data-dir={profile}"]
    _fake_proc(processes, 30, 3, other)
    killed = []
    monkeypatch.setattr(care.os, "kill", lambda pid, sig: killed.append(pid))
    care.tend(False)
    assert killed == []
    assert profile.exists()


def test_a_reaped_browser_takes_its_hold_and_launch_along(state, tmp_path, monkeypatch):
    """The next browser starts neither held nor on the dead one's user agent,
    though the bridge, still up, keeps the gate from forgetting them itself."""
    processes = tmp_path / "processes"
    _read_proc(monkeypatch, processes)
    _fake_proc(processes, 1, 0, ["/sbin/init"], exe="/sbin/init")
    _fake_proc(processes, 10, 1, _ENGINE_CHROME)
    monkeypatch.setattr(care.os, "kill", lambda pid, sig: shutil.rmtree(processes / str(pid)))
    hold.control("a", "take")
    launch.write(Launch("Old", "light"))
    care.tend(False)
    assert not (processes / "10").exists()
    assert (hold.held(), launch.current()) == (False, None)
    assert _check("act") == _STANDARD


def test_the_bridge_reaps_nothing_while_a_command_is_admitted(state, tmp_path, monkeypatch):
    """What the command records may be for the browser it is about to start;
    its own gate reaps, under the lock, before it records anything."""
    processes = tmp_path / "processes"
    _read_proc(monkeypatch, processes)
    _fake_proc(processes, 1, 0, ["/sbin/init"], exe="/sbin/init")
    _fake_proc(processes, 10, 1, _ENGINE_CHROME)
    killed = []
    monkeypatch.setattr(care.os, "kill", lambda pid, sig: killed.append(pid))
    launch.write(Launch("New", "light"))
    with open(state / care.ADMISSION_LOCK, "a") as admitting:
        fcntl.flock(admitting, fcntl.LOCK_EX)
        care.tend(False)
    assert (killed, launch.current()) == ([], Launch("New", "light"))


def test_a_chrome_the_agent_started_on_its_own_profile_is_never_reaped(tmp_path, monkeypatch):
    """Started from the same path, its launcher gone, but on a profile the
    engine did not make: neither it nor its profile is the runtime's."""
    monkeypatch.setattr(protocol, "_STATE_ROOT", tmp_path)
    profile = tmp_path / "my-profile"
    profile.mkdir()
    processes = tmp_path / "processes"
    _read_proc(monkeypatch, processes)
    _fake_proc(processes, 1, 0, ["/sbin/init"], exe="/sbin/init")
    _fake_proc(processes, 10, 1, [protocol.CHROME_BIN, f"--user-data-dir={profile}"])
    _fake_proc(processes, 11, 1, [protocol.CHROME_BIN])
    killed = []
    monkeypatch.setattr(care.os, "kill", lambda pid, sig: killed.append(pid))
    care.tend(False)
    assert killed == []
    assert profile.exists()


def test_only_a_browser_its_daemon_runs_is_up(tmp_path, monkeypatch):
    """A Chrome whose daemon died answers no command, so a start must run one,
    whose gate reaps it, rather than wait on a stream that never comes."""
    _read_proc(monkeypatch, tmp_path)
    _fake_proc(tmp_path, 1, 0, ["/sbin/init"], exe="/sbin/init")
    _fake_proc(tmp_path, 10, 1, _ENGINE_CHROME)
    assert care.look().browser_up() is False
    _fake_proc(tmp_path, 2, 1, [protocol.ENGINE_BIN], exe=protocol.ENGINE_BIN)
    _fake_proc(tmp_path, 20, 2, _ENGINE_CHROME)
    assert care.look().browser_up() is True


def test_a_daemon_whose_chrome_died_is_ended_with_its_hold_and_launch(state, monkeypatch):
    """The OOM killer can take Chrome and leave the daemon's stream on the last
    frame; the closed browser's hold would then refuse the start that brings one back."""
    processes = state / "processes"
    _read_proc(monkeypatch, processes)
    monkeypatch.setattr(daemon, "listening", _listening(False))
    killed = []

    def kill(pid, sig):
        killed.append(pid)
        shutil.rmtree(processes / str(pid))

    monkeypatch.setattr(care.os, "kill", kill)
    _fake_proc(processes, 1, 0, ["/sbin/init"], exe="/sbin/init")
    _fake_proc(processes, 2, 1, [protocol.ENGINE_BIN], exe=protocol.ENGINE_BIN)
    hold.control("view-1", "take")
    launch.write(Launch("", "standard"))
    assert care.look().end_browserless().daemons() == []
    assert killed == [2]
    assert hold.refusal("act") is None
    assert launch.current() is None


def test_a_daemon_with_its_chrome_or_one_still_starting_is_left(state, monkeypatch):
    processes = state / "processes"
    _read_proc(monkeypatch, processes)
    killed = []
    monkeypatch.setattr(care.os, "kill", lambda pid, sig: killed.append(pid))
    _fake_proc(processes, 2, 1, [protocol.ENGINE_BIN], exe=protocol.ENGINE_BIN)
    _fake_proc(processes, 20, 2, _ENGINE_CHROME)
    care.look().end_browserless()
    assert killed == []
    shutil.rmtree(processes / "20")
    # A command that may be launching the daemon's Chrome; the caller's own does not count.
    _fake_proc(processes, 3, 1, [protocol.ENGINE_BIN, "open", "x"], exe=protocol.ENGINE_BIN)
    care.look().end_browserless()
    assert killed == []
    shutil.rmtree(processes / "3")
    runtime = str(Path(care.__file__).resolve().parent)
    me = os.getpid()
    _fake_proc(processes, me, 1, ["python3", "-I", runtime, "agent-browser", "open", "x"], exe="/usr/bin/python3")
    monkeypatch.setattr(daemon, "listening", _listening(False))
    care.look().end_browserless()
    assert killed == [2]


def test_commands_arriving_together_end_a_browserless_daemon_one_at_a_time(state, monkeypatch):
    """Each would see the other as a command that may be launching Chrome and
    leave the dead browser's stream up; the one admitted ends it, and the next
    waits for the gate."""
    processes = state / "processes"
    _read_proc(monkeypatch, processes)
    killed = []
    monkeypatch.setattr(care.os, "kill", lambda pid, sig: killed.append(pid))
    _fake_proc(processes, 2, 1, [protocol.ENGINE_BIN], exe=protocol.ENGINE_BIN)
    runtime = str(Path(care.__file__).resolve().parent)
    _fake_proc(processes, 7, 1, ["python3", "-I", runtime, "agent-browser", "open", "x"], exe="/usr/bin/python3")
    care.look().end_browserless()
    assert killed == []
    with care.admitted() as seen:
        seen.end_browserless()
    assert killed == [2]
    _, release = gate.check("act")
    with open(state / "admitting.lock") as waiting, pytest.raises(BlockingIOError):
        fcntl.flock(waiting, fcntl.LOCK_EX | fcntl.LOCK_NB)
    release()
    with open(state / "admitting.lock") as waiting:
        fcntl.flock(waiting, fcntl.LOCK_EX | fcntl.LOCK_NB)


def test_ending_processes_returns_the_reading_without_them(state, monkeypatch):
    """Each check after it sees the machine as the end left it, not as read."""
    processes = state / "processes"
    _read_proc(monkeypatch, processes)
    monkeypatch.setattr(care.os, "kill", lambda pid, sig: None)
    _fake_proc(processes, 1, 0, ["/sbin/init"], exe="/sbin/init")
    _fake_proc(processes, 2, 1, [protocol.ENGINE_BIN], exe=protocol.ENGINE_BIN)
    _fake_proc(processes, 20, 2, _ENGINE_CHROME)
    _fake_proc(processes, 21, 20, ["/chrome/renderer"])
    seen = care.look()
    # A daemon takes the Chrome it runs, and that its own processes.
    left = seen.close(seen.daemons())
    assert (sorted(p.pid for p in seen.processes), [p.pid for p in left.processes]) == ([1, 2, 20, 21], [1])
    assert left.close([]) is left


def test_the_bridge_tick_leaves_a_command_being_admitted_to_its_gate(state, monkeypatch):
    """A command recording a new launch meanwhile would lose it to a browser
    the tick ends."""
    monkeypatch.setattr(care.Look, "tend", lambda self, up: pytest.fail("tended under a command's admission"))
    admitted = care.admit()
    try:
        care.tend(True)
        care.tend(False)
    finally:
        admitted.release()


def test_the_bridge_tick_that_cannot_take_the_gate_tends_nothing(state, monkeypatch):
    """It cannot tell whether a command holds it, so it leaves this tick."""

    def unopenable(name, *, wait=True):
        raise OSError(24, "Too many open files")

    monkeypatch.setattr(care, "locked", unopenable)
    monkeypatch.setattr(care.Look, "tend", lambda self, up: pytest.fail("tended without the gate's lock"))
    care.tend(True)
    care.tend(False)


def test_the_whole_browser_goes_first_and_nothing_beside_it(tmp_path, tmp_path_factory, monkeypatch):
    # The tick's lock file, kept apart from the process table it reads.
    monkeypatch.setattr(protocol, "_STATE_ROOT", tmp_path_factory.mktemp("state"))
    _read_proc(monkeypatch, tmp_path)
    _fake_proc(tmp_path, 2, 1, [protocol.ENGINE_BIN], exe=protocol.ENGINE_BIN)
    _fake_proc(tmp_path, 10, 2, _ENGINE_CHROME)
    _fake_proc(tmp_path, 11, 10, ["/chrome/renderer", "--type=renderer"])
    _fake_proc(tmp_path, 12, 11, ["/chrome/renderer-child"])
    _fake_proc(tmp_path, 30, 1, ["python3", "analysis.py"])
    care.tend(True)
    scores = {int(entry.name): (entry / "oom_score_adj").read_text() for entry in tmp_path.iterdir()}
    assert scores == {2: "0", 10: "1000", 11: "1000", 12: "1000", 30: "0"}


@pytest.fixture
def engine_runs(state, monkeypatch):
    """The engine commands ``navigate`` runs, on an open browser launched at retina."""
    monkeypatch.setattr(daemon, "listening", _listening(True))
    monkeypatch.setattr(care.Look, "browser_up", lambda self: True)
    launch.write(Launch("", "retina"))
    runs: list[tuple[list[str], dict[str, str]]] = []

    def run(argv, **kwargs):
        runs.append((argv, kwargs["env"]))
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr(machine.subprocess, "run", run)
    return runs


@pytest.fixture
def closing(engine_runs, monkeypatch):
    """``engine_runs`` on a browser that ends at the engine's ``close``."""
    up = [True]
    monkeypatch.setattr(care.Look, "browser_up", lambda self: up[0])
    inner = machine.subprocess.run

    def run(argv, **kwargs):
        if argv[1:] == ["close"]:
            up[0] = False
        return inner(argv, **kwargs)

    monkeypatch.setattr(machine.subprocess, "run", run)
    return engine_runs


@pytest.mark.parametrize("holder", [None, "a"], ids=["nobody-holds", "the-viewer-holds"])
def test_a_person_closes_the_browser_and_what_lasted_with_it_goes(closing, holder):
    if holder:
        hold.control(holder, "take")
    launch.write(Launch("", "retina", agent_sized=True))
    assert machine.close("a") == {"done": True}
    assert [argv for argv, _ in closing] == [[protocol.ENGINE_BIN, "close"]]
    # The next browser starts unheld, at no size the agent set, on its own launch.
    assert not hold.held()
    assert launch.current() is None


def test_the_agent_s_next_command_is_told_a_person_closed_the_browser(closing, capsys, monkeypatch):
    assert machine.close("a") == {"done": True}
    _check("look")
    assert protocol.PERSON_CLOSED_MESSAGE in capsys.readouterr().err
    # Once.
    _check("look")
    assert protocol.PERSON_CLOSED_MESSAGE not in capsys.readouterr().err


def test_a_close_is_not_told_to_the_person_s_own_open(closing, capsys, monkeypatch):
    machine.close("a")
    monkeypatch.setenv(protocol.FOR_PERSON_ENV, "1")
    _check("look")
    monkeypatch.delenv(protocol.FOR_PERSON_ENV)
    _check("look")
    assert capsys.readouterr().err.count(protocol.PERSON_CLOSED_MESSAGE) == 1


def test_a_close_long_before_the_agent_s_next_command_is_not_told(closing, capsys, monkeypatch):
    machine.close("a")
    later = time.time() + launch.IDLE_CLOSE_S + 1
    monkeypatch.setattr(gate.time, "time", lambda: later)
    _check("look")
    assert protocol.PERSON_CLOSED_MESSAGE not in capsys.readouterr().err


@pytest.mark.parametrize("viewer_holds", [False, True], ids=["the-viewer-does-not", "the-viewer-holds-too"])
def test_a_browser_someone_else_holds_stays_open(closing, viewer_holds):
    hold.control("b", "take")
    if viewer_holds:
        hold.control("a", "take")
    assert machine.close("a") == {"done": False, "reason": "held"}
    assert closing == []
    assert hold.holds("b")


def test_a_close_waits_for_the_agent_s_command_still_running(closing, monkeypatch):
    looks = []
    monkeypatch.setattr(care.Look, "busy", lambda self: looks.append(1) or len(looks) < 3)
    monkeypatch.setattr(machine.time, "sleep", lambda s: None)
    assert machine.close("a") == {"done": True}
    # Closed once the command ended, not under it.
    assert len(looks) == 3
    assert [argv for argv, _ in closing] == [[protocol.ENGINE_BIN, "close"]]


def test_a_close_waits_only_a_while_for_a_command_that_goes_on(closing, monkeypatch):
    monkeypatch.setattr(care.Look, "busy", lambda self: True)
    monkeypatch.setattr(machine.time, "sleep", lambda s: None)
    clock = iter(range(0, 1000, 4))
    monkeypatch.setattr(machine.time, "monotonic", lambda: next(clock))
    assert machine.close("a") == {"done": True}
    assert [argv for argv, _ in closing] == [[protocol.ENGINE_BIN, "close"]]


def test_a_browser_already_closed_is_closed(closing, monkeypatch, capsys):
    monkeypatch.setattr(care.Look, "browser_up", lambda self: False)
    assert machine.close("a") == {"done": True}
    assert closing == []
    # Nothing the person did closed it, so the agent is told nothing.
    _check("look")
    assert protocol.PERSON_CLOSED_MESSAGE not in capsys.readouterr().err


@pytest.mark.parametrize("daemon_ends", [False, True], ids=["under-its-daemon", "outliving-its-daemon"])
def test_a_browser_that_does_not_end_is_said_to_be_open(state, tmp_path, monkeypatch, daemon_ends):
    """One that outlives its daemon is run by no engine, which says nothing of
    whether it is gone."""
    processes = tmp_path / "processes"
    _read_proc(monkeypatch, processes)
    _fake_proc(processes, 2, 1, [protocol.ENGINE_BIN], exe=protocol.ENGINE_BIN)
    _fake_proc(processes, 20, 2, _ENGINE_CHROME)

    def kill(pid, sig):
        # The daemon goes, and Chrome, stuck in the kernel, is handed to init.
        if daemon_ends and pid == 2:
            shutil.rmtree(processes / "2")
            (processes / "20" / "stat").write_text("20 (chrome) S 1 1 1 0")

    monkeypatch.setattr(care.os, "kill", kill)
    monkeypatch.setattr(machine.subprocess, "run", lambda argv, **kwargs: subprocess.CompletedProcess(argv, 0))
    hold.control("a", "take")
    launch.write(Launch("", "retina"))
    assert machine.close("a") == {"done": False, "reason": "failed"}
    # What lasts as long as it does stays with it.
    assert launch.current() == Launch("", "retina")
    assert hold.holds("a")


def test_only_the_holder_takes_the_page_anywhere(engine_runs):
    assert machine.navigate("a", "open", "example.com") == {"done": False, "reason": "not_held"}
    hold.control("b", "take")
    assert machine.navigate("a", "back") == {"done": False, "reason": "not_held"}
    assert engine_runs == []
    hold.control("a", "take")
    assert machine.navigate("a", "open", "example.com") == {"done": True}
    assert engine_runs[-1][0] == [protocol.ENGINE_BIN, "open", "https://example.com"]


@pytest.mark.parametrize("action", ["back", "forward", "reload"])
def test_moving_in_place_is_judged_by_where_the_page_is_after(engine_runs, monkeypatch, action):
    hold.control("a", "take")
    runs: list[list[str]] = []

    def run(argv, **_):
        runs.append(argv[1:])
        # The engine's script in the page fails as the page leaves under it.
        return subprocess.CompletedProcess(argv, 1 if argv[1] == action else 0)

    monkeypatch.setattr(machine.subprocess, "run", run)
    assert machine.navigate("a", action) == {"done": True}
    assert runs == [[action], ["get", "url"]]


def test_navigating_runs_with_the_open_browser_s_launch_so_nothing_restarts(engine_runs):
    launch.write(Launch("ua/1\n", "retina"))
    hold.control("a", "take")
    machine.navigate("a", "forward")
    argv, env = engine_runs[0]
    assert argv == [protocol.ENGINE_BIN, "forward"]
    assert env["AGENT_BROWSER_USER_AGENT"] == "ua/1"
    assert env["AGENT_BROWSER_PROXY"] == f"http://127.0.0.1:{protocol.PROXY_PORT}"
    assert "--force-device-scale-factor=2" in env["AGENT_BROWSER_ARGS"]


def test_the_person_s_navigation_and_the_agent_s_command_run_with_one_launch(state, engine, monkeypatch):
    """The engine restarts the browser on any launch option that differs, so a
    navigation for the person must repeat exactly what the agent's commands ran."""
    monkeypatch.setattr(gate, "check", _REAL_CHECK)
    monkeypatch.setattr(launch, "current", _REAL_CURRENT)
    monkeypatch.setattr(quality.os, "cpu_count", lambda: 8)
    assert _run("--user-agent", "Agent a@example.com", "open", "https://example.com") is None
    monkeypatch.setattr(daemon, "listening", _listening(True))
    monkeypatch.setattr(care.Look, "browser_up", lambda self: True)
    # A choice made while the browser is open reaches the next one, not this one.
    _choose(quality="light")
    assert _run("snapshot") is None
    agent_env = engine["env"]
    hold.control("a", "take")
    runs = []

    def run(argv, **kwargs):
        runs.append(kwargs["env"])
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr(machine.subprocess, "run", run)
    assert machine.navigate("a", "reload") == {"done": True}
    assert runs == [agent_env, agent_env]
    assert agent_env["AGENT_BROWSER_USER_AGENT"] == "Agent a@example.com"
    assert agent_env["AGENT_BROWSER_STREAM_MAX_WIDTH"] == str(protocol.STREAM_QUALITIES["retina"].width)


@pytest.mark.parametrize("ended", ["done", "timed out"])
def test_a_page_the_person_moved_is_news_to_the_agent_after_the_hand_back(engine_runs, monkeypatch, ended):
    """A navigation the engine finishes after the hand-back changes the page
    under what the agent read since, so its next action is refused once."""
    hold.control("a", "take")

    def run(argv, **kwargs):
        # While the engine is still taking the page there, the person hands it
        # back and the agent reads the page as it is so far.
        hold.control("a", "release")
        assert hold.refusal("look") is None
        if ended == "timed out":
            raise subprocess.TimeoutExpired(argv, 1)
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr(machine.subprocess, "run", run)
    machine.navigate("a", "open", "example.com")
    assert hold.refusal("act") == protocol.CHANGED_MESSAGE
    assert hold.refusal("act") is None


def test_a_browser_with_no_launch_on_record_is_not_navigated(engine_runs):
    launch.forget()
    hold.control("a", "take")
    assert machine.navigate("a", "back") == {"done": False, "reason": "failed"}
    assert engine_runs == []


def test_navigating_opens_no_browser_and_no_page_but_a_web_page(engine_runs, monkeypatch):
    hold.control("a", "take")
    assert machine.navigate("a", "open", "file:///etc/passwd") == {"done": False, "reason": "bad_address"}
    monkeypatch.setattr(daemon, "listening", _listening(False))
    assert machine.navigate("a", "open", "example.com") == {"done": False, "reason": "not_running"}
    assert engine_runs == []


def test_a_stream_whose_chrome_died_is_not_navigated(engine_runs, monkeypatch):
    """The engine's daemon outlives a Chrome the OOM killer took, and the next
    command it runs launches another, outside the wrapper's memory check."""
    hold.control("a", "take")
    monkeypatch.setattr(care.Look, "browser_up", lambda self: False)
    assert machine.navigate("a", "reload") == {"done": False, "reason": "not_running"}
    assert engine_runs == []


def test_the_agent_s_action_waits_for_a_navigation_handed_back_mid_way(engine_runs, monkeypatch):
    """Handing the page back while it is still on its way frees the agent, whose
    action would land on a page still loading; it waits, then learns it moved."""
    hold.control("a", "take")
    started, finish = threading.Event(), threading.Event()

    def run(argv, **_):
        started.set()
        finish.wait(5)
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr(machine.subprocess, "run", run)
    navigation = threading.Thread(target=machine.navigate, args=("a", "open", "example.com"))
    navigation.start()
    judged: list[str | None] = []
    agent = threading.Thread(target=lambda: judged.append(hold.refusal("act")))
    try:
        assert started.wait(5)
        hold.control("a", "release")
        agent.start()
        agent.join(0.3)
        assert agent.is_alive() and judged == []
        assert hold.refusal("look") is None
    finally:
        # Neither thread may outlive the state directory this test made.
        finish.set()
        navigation.join(5)
        if agent.is_alive():
            agent.join(5)
    assert judged == [protocol.CHANGED_MESSAGE]


def test_a_navigation_queued_behind_another_goes_nowhere_once_its_hold_ended(engine_runs, monkeypatch):
    """It waited on another viewer's navigation, and its own viewer handed the
    page back meanwhile."""
    hold.control("a", "take")
    hold.control("b", "take")
    started, finish = threading.Event(), threading.Event()

    def run(argv, **kwargs):
        if not started.is_set():
            started.set()
            finish.wait(5)
        engine_runs.append((argv, kwargs["env"]))
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr(machine.subprocess, "run", run)
    first = threading.Thread(target=machine.navigate, args=("b", "open", "example.com"))
    first.start()
    answers: list[dict[str, object]] = []
    queued = threading.Thread(target=lambda: answers.append(machine.navigate("a", "reload")))
    try:
        assert started.wait(5)
        queued.start()
        time.sleep(0.2)
        hold.control("a", "release")
    finally:
        finish.set()
        first.join(5)
        queued.join(5)
    assert answers == [{"done": False, "reason": "not_held"}]
    assert [argv[1:] for argv, _ in engine_runs] == [["open", "https://example.com"]]


def test_a_navigation_queued_behind_another_goes_nowhere_once_the_browser_ended(engine_runs, monkeypatch):
    """Its Chrome went while it waited, and the engine would open another."""
    hold.control("a", "take")
    hold.control("b", "take")
    started, finish = threading.Event(), threading.Event()
    up = [True]
    monkeypatch.setattr(care.Look, "browser_up", lambda self: up[0])

    def run(argv, **kwargs):
        if not started.is_set():
            started.set()
            finish.wait(5)
        engine_runs.append((argv, kwargs["env"]))
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr(machine.subprocess, "run", run)
    first = threading.Thread(target=machine.navigate, args=("b", "open", "example.com"))
    first.start()
    answers: list[dict[str, object]] = []
    queued = threading.Thread(target=lambda: answers.append(machine.navigate("a", "reload")))
    try:
        assert started.wait(5)
        queued.start()
        time.sleep(0.2)
        up[0] = False
    finally:
        finish.set()
        first.join(5)
        queued.join(5)
    assert answers == [{"done": False, "reason": "not_running"}]
    assert [argv[1:] for argv, _ in engine_runs] == [["open", "https://example.com"]]


def test_every_command_finds_the_one_daemon_whatever_folder_it_asks_for(monkeypatch):
    """Another folder holds another daemon, whose Chrome the gate, the hold and
    the viewer never see."""
    env = _STANDARD.engine_env({"AGENT_BROWSER_SOCKET_DIR": "/tmp/other", "HOME": "/tmp/elsewhere"}, Host())
    assert env["AGENT_BROWSER_SOCKET_DIR"] == os.path.join(
        launch.pwd.getpwuid(os.getuid()).pw_dir, ".agent-browser"
    )
    monkeypatch.setattr(launch.os, "getuid", lambda: 2**31 - 7)
    assert _STANDARD.engine_env({}, Host())["AGENT_BROWSER_SOCKET_DIR"].endswith("/agent-browser")


def test_a_page_the_engine_could_not_reach_is_a_failure_and_a_slow_one_is_not(engine_runs, monkeypatch):
    hold.control("a", "take")
    monkeypatch.setattr(machine.subprocess, "run", lambda argv, **_: subprocess.CompletedProcess(argv, 1))
    assert machine.navigate("a", "open", "example.com") == {"done": False, "reason": "failed"}

    def slow(argv, **_):
        raise subprocess.TimeoutExpired(argv, 30)

    monkeypatch.setattr(machine.subprocess, "run", slow)
    assert machine.navigate("a", "open", "example.com") == {"done": True}


@pytest.mark.parametrize("first_s", [12.0, 30.0], ids=["time-left", "none-left"])
def test_a_navigation_s_commands_share_one_wait(engine_runs, monkeypatch, first_s):
    """A close waits for the lock they run under, inside the server's wait."""
    hold.control("a", "take")
    clock = [0.0]
    monkeypatch.setattr(machine.time, "monotonic", lambda: clock[0])
    waits: list[tuple[list[str], float]] = []

    def run(argv, **kwargs):
        waits.append((argv[1:], kwargs["timeout"]))
        clock[0] += first_s
        return subprocess.CompletedProcess(argv, 0, stdout="https://example.com/")

    monkeypatch.setattr(machine.subprocess, "run", run)
    assert machine.navigate("a", "reload") == {"done": True}
    expected = [(["reload"], machine._NAVIGATE_WAIT_S)]
    if first_s < machine._NAVIGATE_WAIT_S:
        expected.append((["get", "url"], machine._NAVIGATE_WAIT_S - first_s))
    assert waits == expected


def test_starting_leaves_a_browser_already_up_on_its_page(state, monkeypatch):
    monkeypatch.setattr(host.os, "access", lambda *_: True)
    monkeypatch.setattr(daemon, "listening", _listening(True))
    monkeypatch.setattr(care.Look, "browser_up", lambda self: True)
    (state / protocol.TOKEN_FILE).write_text("tok")
    spawned = []
    monkeypatch.setattr(daemon.subprocess, "Popen", lambda *a, **k: spawned.append(a))
    assert machine.start(0) == protocol.Status(installed=True, running=True, token="tok")
    assert spawned == []


def test_a_stream_whose_chrome_is_gone_is_not_up_and_a_start_brings_one_back(state, monkeypatch):
    """The engine's daemon keeps its stream listening after the OOM killer takes
    Chrome, and the next command it runs launches another."""
    monkeypatch.setattr(host.os, "access", lambda *_: True)
    monkeypatch.setattr(daemon, "listening", _listening(True))
    monkeypatch.setattr(care.Look, "browser_up", lambda self: False)
    monkeypatch.setattr(care.Look, "busy", lambda self: False)
    monkeypatch.setattr(care, "memory_full", lambda: False)
    (state / protocol.TOKEN_FILE).write_text("tok")
    spawned = []
    monkeypatch.setattr(daemon.subprocess, "Popen", lambda argv, **k: spawned.append(argv[3:]))
    assert machine.status(0) == protocol.Status(installed=True)
    assert machine.start(0) == protocol.Status(installed=True)
    assert spawned == [["agent-browser", *machine._ENGINE_START_ARGS]]


def test_an_open_with_memory_short_tries_nothing_and_says_so(state, monkeypatch):
    """The wrapper would refuse the open, and a viewer waiting out the start for a
    browser that never comes would learn nothing."""
    monkeypatch.setattr(host.os, "access", lambda *_: True)
    monkeypatch.setattr(care.Look, "busy", lambda self: False)
    monkeypatch.setattr(care, "memory_full", lambda: True)
    spawned = []
    monkeypatch.setattr(daemon.subprocess, "Popen", lambda *a, **k: spawned.append(a))
    status = machine.start(30)
    assert status == protocol.Status(installed=True, low_memory=True)
    assert protocol.Status.read(status.to_wire()) == status
    assert spawned == []


def _legacy_bridge(monkeypatch):
    monkeypatch.setattr(gate, "sys", SimpleNamespace(platform="linux", stderr=sys.stderr))
    monkeypatch.setattr(care.Look, "legacy_bridges", lambda self: [object()])
    monkeypatch.setattr(daemon, "detach", lambda *a, **kw: pytest.fail("unexpected detached replacement"))


def test_reads_leave_a_live_legacy_bridge_in_place_before_and_during_a_hold(state, monkeypatch):
    _legacy_bridge(monkeypatch)
    monkeypatch.setattr(daemon, "listening", _listening(True))
    launch.write(_STANDARD)
    assert _check("look") == _STANDARD
    assert hold.control("a", "take")
    assert _check("look") == _STANDARD
    with pytest.raises(gate.Refused, match=re.escape(protocol.HELD_MESSAGE)):
        _check("act")


def test_a_quiet_headless_browser_cannot_create_a_screen_its_bridge_cannot_reap(state, monkeypatch):
    _legacy_bridge(monkeypatch)
    monkeypatch.setattr(window, "on_own_screen", lambda: True)
    monkeypatch.setattr(care.Look, "browser_up", lambda self: True)
    monkeypatch.setattr(care, "memory_full", lambda: False)
    monkeypatch.setattr(screen, "ensure", lambda *args: pytest.fail("created an incompatible screen"))
    seen = care.look()
    assert gate._move_browser(seen, _STANDARD, "look", gate.MOVE_AFTER_S + 1) == (seen, gate._Moved())


@pytest.mark.parametrize("size, display", [(4096, ":7"), (1, "")])
def test_reopen_with_a_legacy_bridge_can_only_reuse_a_screen(state, monkeypatch, size, display):
    _legacy_bridge(monkeypatch)
    monkeypatch.setattr(daemon, "listening", _listening(True))
    monkeypatch.setattr(window, "on_own_screen", lambda: True)
    monkeypatch.setattr(screen, "current", lambda: screen.Screen(":7", 123, size, size))
    monkeypatch.setattr(screen, "ensure", lambda *args: pytest.fail("created an incompatible screen"))
    launch.write(_STANDARD)
    assert _check("reopen").display == display


@pytest.mark.parametrize("failed", [True, False])
def test_an_idle_bridge_reaps_before_retirement_even_if_the_new_bridge_fails(state, monkeypatch, failed):
    _legacy_bridge(monkeypatch)
    events = []
    monkeypatch.setattr(care.Look, "engine_gone", lambda self: True)
    monkeypatch.setattr(window, "on_own_screen", lambda: True)
    monkeypatch.setattr(screen, "end", lambda: events.append("cleanup"))
    monkeypatch.setattr(care.Look, "retire_legacy_bridge", lambda self: events.append("retire"))
    monkeypatch.setattr(screen, "ensure", lambda *args: events.append("screen") or ":8")

    def start():
        events.append("start")
        if failed:
            raise OSError("startup state unavailable")

    monkeypatch.setattr(relay, "start_after_legacy", start)
    assert _check("look").display == ("" if failed else ":8")
    assert events == ["cleanup", "retire", "start"] + ([] if failed else ["screen"])


def test_a_token_alone_cannot_authorize_a_screen_on_handoff_or_retry(state, monkeypatch):
    _legacy_bridge(monkeypatch)
    monkeypatch.setattr(care.Look, "engine_gone", lambda self: True)
    monkeypatch.setattr(care.Look, "retire_legacy_bridge", lambda self: None)
    monkeypatch.setattr(window, "on_own_screen", lambda: True)
    monkeypatch.setattr(relay, "start_after_legacy", lambda: protocol.write_state(protocol.TOKEN_FILE, TOKEN))
    monkeypatch.setattr(relay, "screen_ready", lambda: False)
    monkeypatch.setattr(screen, "ensure", lambda *args: pytest.fail("no cleanup owner"))
    assert not _check("look").display
    monkeypatch.setattr(care.Look, "legacy_bridges", lambda self: [])
    assert not _check("look").display


def test_only_the_running_bridge_can_claim_a_screen(tmp_path, monkeypatch):
    monkeypatch.setattr(protocol, "_STATE_ROOT", tmp_path)
    monkeypatch.setattr(daemon, "bind", lambda *args: object())
    monkeypatch.setattr(daemon, "_WATCH_INTERVAL_S", 0)
    monkeypatch.setattr(daemon, "listening", lambda port: False)
    monkeypatch.setattr(relay.tabs, "start", lambda: None)
    monkeypatch.setattr(install, "start_video", lambda: None)
    monkeypatch.setattr(video, "encoder_installed", lambda: False)

    async def start(*args, **kwargs):
        assert protocol.state_file(protocol.TOKEN_FILE).read_text()
        assert not relay.screen_ready(0)
        return contextlib.nullcontext()

    def tick(up):
        assert relay.screen_ready(0)
        raise RuntimeError("interrupted")

    monkeypatch.setattr(daemon.asyncio, "start_server", start)
    monkeypatch.setattr(care, "tend", tick)
    with pytest.raises(RuntimeError, match="interrupted"):
        relay.serve()
    assert not relay.screen_ready(0)


def test_a_late_successor_can_only_bind_the_port(state, monkeypatch):
    monkeypatch.setattr(care.Look, "retire_legacy_bridge", lambda self: pytest.fail("retired live bridge"))
    monkeypatch.setattr(machine, "_release_on_screen", lambda display: pytest.fail("interrupted a drag"))
    launch.write(Launch("", "standard", screen=True, display=":7"))
    monkeypatch.setattr(relay, "serve", lambda replacing: 0 if replacing else 1)
    assert machine.main(["serve", "--per-screen-auth", "--wait-for-port"]) == 0


def test_only_a_legacy_bridge_of_this_runtime_is_retired(monkeypatch):
    package = str(Path(care.__file__).resolve().parent)

    def service(pid, *args, root=package):
        # Linux cmdline has a trailing NUL.
        return system.Process(pid, 1, os.getuid(), ["python", "-I", root, *args, ""])

    seen = care.Look(Host(), (
        service(1, "serve"),
        service(2, "serve", "--per-screen-auth"),
        service(3, "proxy"),
        service(4, "serve", root="/another/browser_runtime"),
    ), frozenset())
    stopped = []
    monkeypatch.setattr(care.os, "kill", lambda pid, sig: stopped.append(pid))
    monkeypatch.setattr(care, "_any_left", lambda processes: False)
    monkeypatch.setattr(care, "forget_browser", lambda: pytest.fail("forgot live browser"))
    seen.retire_legacy_bridge()
    assert stopped == [1]


def test_asking_for_the_status_starts_the_bridge_once_and_waits_for_it(tmp_path, monkeypatch):
    """Each start truncates the bridge's log, so a wait spawns once and then watches."""
    monkeypatch.setattr(protocol, "_STATE_ROOT", tmp_path)
    looks = []

    def stream_only(port, wait_s=0.0):
        looks.append((port, wait_s))
        return port == protocol.STREAM_PORT

    monkeypatch.setattr(daemon, "listening", stream_only)
    monkeypatch.setattr(care.Look, "browser_up", lambda self: True)
    spawned = []
    monkeypatch.setattr(daemon.subprocess, "Popen", lambda argv, **k: spawned.append(argv[3:]))
    assert machine.status(0).running is False
    assert spawned == [["serve", "--per-screen-auth"]]
    assert looks == [
        (protocol.STREAM_PORT, 0),
        (protocol.BRIDGE_PORT, 0.0),
        (protocol.BRIDGE_PORT, pytest.approx(machine._BRIDGE_UP_S, abs=0.1)),
    ]
    assert (tmp_path / protocol.STATE_DIR / "bridge.log").exists()


def test_a_daemon_up_already_is_left_alone_and_one_down_is_waited_for(tmp_path, monkeypatch):
    monkeypatch.setattr(protocol, "_STATE_ROOT", tmp_path)
    spawned = []
    monkeypatch.setattr(daemon.subprocess, "Popen", lambda argv, **k: spawned.append(argv[3:]))
    monkeypatch.setattr(daemon, "listening", lambda port, wait_s=0.0: True)
    assert daemon.ensure("proxy", protocol.PROXY_PORT, "proxy.log", 3.0) is True
    assert spawned == []
    looks = []

    def comes_up(port, wait_s=0.0):
        looks.append(wait_s)
        return len(looks) > 1

    monkeypatch.setattr(daemon, "listening", comes_up)
    assert daemon.ensure("proxy", protocol.PROXY_PORT, "proxy.log", 3.0) is True
    assert (spawned, looks) == ([["proxy"]], [0.0, 3.0])


def test_a_state_file_is_replaced_whole_and_kept_private(tmp_path, monkeypatch):
    monkeypatch.setattr(protocol, "_STATE_ROOT", tmp_path)
    protocol.write_state("token", "one")
    protocol.write_state("token", "two")
    target = tmp_path / protocol.STATE_DIR / "token"
    assert target.read_text() == "two"
    assert target.stat().st_mode & 0o777 == 0o600
    assert [path.name for path in target.parent.iterdir()] == ["token"]


def _toolset_steps() -> tuple[Copy, Run]:
    copy, run = image_recipe(working_dir="/home/workspace", mcp_packages=None, cpu=2).toolset
    assert isinstance(copy, Copy) and isinstance(run, Run)
    return copy, run


def test_dockerfile_installs_the_toolset_as_the_recipe_does():
    """The Docker image copies the same files to the same place and runs the
    same command, so it ends with the same state file as the other images."""
    step, run = _toolset_steps()
    copy = re.search(r"^COPY (.+) (\S+)$", _DOCKERFILE, re.MULTILINE)
    assert copy is not None
    sources, dest = copy.group(1).split(), copy.group(2)
    assert dest == f"{step.dest}/"
    copied = sorted(path.name for source in sources for path in _ROOT.glob(source))
    assert copied == list(step.files)
    assert {(_ROOT / source).parent for source in sources} == {step.source}
    # The file's own units, strictly: the Docker image installs no part's wheels,
    # which a Docker computer gets at its first converge.
    assert f"\nRUN {run.commands[0]}\n" in _DOCKERFILE
    assert run.commands[0].endswith(" converge --strict")
    # The browser's pins live in the table now, not beside the Dockerfile.
    assert "AGENT_BROWSER" not in _DOCKERFILE
    assert "chrome_for_testing/policies" not in _DOCKERFILE


def test_the_toolset_step_carries_a_runtime_that_runs(tmp_path):
    """The image runs the folder by its name, as a package, from the files the
    step copies and nothing else."""
    step, run = _toolset_steps()
    folder = tmp_path / Path(step.dest).name
    folder.mkdir()
    for name in step.files:
        shutil.copy2(step.source / name, folder / name)
    result = subprocess.run(
        [sys.executable, "-IS", str(folder), "status", "--root", str(tmp_path / "root")],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    status = json.loads(result.stdout.strip().splitlines()[-1])
    assert status["target"] == toolset_units.version()
    assert "units.json" in step.files
    assert run.commands[0].split()[:3] == ["python3", "-IS", step.dest]


@pytest.mark.parametrize("kind", ["docker", "ssh"])
def test_every_machine_is_sent_the_browser(kind):
    """A machine of the person's own sets the browser up with what is sent."""
    names = {str(rel) for _, rel in _internal_package_files(_SANDBOX_SRC, provider_class(kind))}
    assert any(name.endswith("agent-browser") for name in names)
    assert f"{protocol.PACKAGE_NAME}/install.py" in names
    # The engine fails every command when the config it is pointed at is missing.
    config = Path(launch._ENGINE_ENV["AGENT_BROWSER_CONFIG"]).name
    assert f"{protocol.PACKAGE_NAME}/{config}" in names


def test_only_the_stream_s_own_settings_reach_it():
    """On some providers the signed preview credential rides in the query."""
    upgrade = _stream_head(_head(f"/b/{TOKEN}?pacing=ack&tkn=signed&maxFps=10&X-Daytona-Preview-Token=p&pacing"))
    assert upgrade.split(b"\r\n")[0] == b"GET /?pacing=ack&maxFps=10&pacing HTTP/1.1"
    upgrade = _stream_head(_head(f"/b/{TOKEN}?tkn=signed"))
    assert upgrade.split(b"\r\n")[0] == b"GET / HTTP/1.1"


@pytest.mark.parametrize(
    "extra",
    [
        ("X-Note: a\rb",),
        ("X-Note: a\nb",),
        (" folded",),
        ("\tfolded",),
        ("Host: other.example.com",),
        ("no colon",),
        ("Host : spaced",),
    ],
    ids=["bare CR", "bare LF", "space fold", "tab fold", "second Host", "no colon", "space in name"],
)
def test_a_head_two_parsers_could_read_differently_is_refused(extra: tuple[str, ...]):
    assert read_upgrade(_head(f"/b/{TOKEN}", *extra), TOKEN) == (None, b"400 Bad Request")


def test_a_bridge_that_cannot_listen_leaves_the_token_alone(state, monkeypatch):
    """Two starts can both bind; the one that cannot listen must not write the
    token, or the file names one the live bridge refuses."""
    (state / protocol.TOKEN_FILE).write_text("live")

    class Loser:
        def __init__(self, *args):
            pass

        def setsockopt(self, *args):
            pass

        def bind(self, address):
            pass

        def listen(self, backlog):
            raise OSError(98, "Address already in use")

        def close(self):
            pass

    monkeypatch.setattr(daemon.socket, "socket", Loser)
    assert relay.serve() == 0
    assert (state / protocol.TOKEN_FILE).read_text() == "live"


_VIDEO_PATH = f"/b/{TOKEN}{protocol.VIDEO_SUFFIX}"


def test_the_token_upgrades_to_the_engine_s_stream_and_the_suffix_to_the_video():
    stream, refusal = read_upgrade(_head(), TOKEN)
    assert refusal == b"" and stream is not None and stream.video is False
    watched, refusal = read_upgrade(_head(_VIDEO_PATH + "?tkn=signed"), TOKEN)
    assert refusal == b"" and watched is not None and watched.video is True
    # The video answers the upgrade itself, so it needs the key to accept it with.
    assert watched.key == b"abc=="


@pytest.mark.parametrize(
    "target",
    [
        f"{_VIDEO_PATH}x",
        f"{_VIDEO_PATH}/",
        f"/b/{TOKEN}/VIDEO",
        f"/b/{TOKEN}/audio",
        f"/b/wrong{protocol.VIDEO_SUFFIX}",
        f"/b/{protocol.VIDEO_SUFFIX}",
        protocol.VIDEO_SUFFIX,
    ],
)
def test_nothing_but_the_token_and_the_suffix_opens_the_video(target: str):
    assert read_upgrade(_head(target), TOKEN) == (None, b"403 Forbidden")


def test_the_video_without_an_upgrade_or_a_key_is_refused():
    head = f"GET {_VIDEO_PATH} HTTP/1.1\r\nHost: x\r\n\r\n".encode()
    assert read_upgrade(head, TOKEN) == (None, b"426 Upgrade Required")
    keyless = (
        f"GET {_VIDEO_PATH} HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n"
    ).encode()
    assert read_upgrade(keyless, TOKEN) == (None, b"400 Bad Request")


def test_only_the_token_the_bridge_recorded_is_served_video(state):
    assert relay.serves_video(TOKEN) is False
    protocol.write_state(relay._VIDEO_FILE, relay._mark(TOKEN))
    assert relay.serves_video(TOKEN) is True
    assert relay.serves_video("another-token") is False
    # A digest: the record opens nothing to whoever reads it.
    assert TOKEN not in (state / relay._VIDEO_FILE).read_text()


@pytest.mark.parametrize("replacing", [False, True])
def test_a_bridge_records_its_video_before_its_token(state, monkeypatch, replacing):
    """A status that reads the token must find the video record beside it, or
    it would say no video for a bridge that serves it."""
    # A predecessor can still own the port for the first bind.
    listeners = iter([None, object()] if replacing else [object()])
    monkeypatch.setattr(relay.daemon, "bind", lambda address, port, backlog: next(listeners))
    written: list[str] = []
    real_write = relay.write_state

    def recording(name: str, text: str, mode: int = 0o600) -> None:
        written.append(name)
        real_write(name, text, mode)

    class _Listening(Exception):
        pass

    def listening():
        raise _Listening

    monkeypatch.setattr(relay, "write_state", recording)
    monkeypatch.setattr(relay.tabs, "start", listening)
    monkeypatch.setattr(video, "encoder_installed", lambda: True)
    with pytest.raises(_Listening):
        relay.serve(replacing=replacing)
    assert written == [relay._VIDEO_FILE, protocol.TOKEN_FILE]
    assert relay.serves_video((state / protocol.TOKEN_FILE).read_text())


def test_a_bridge_on_a_mac_with_the_desktop_app_serves_video_without_pyav(state, monkeypatch):
    """The app encodes the tabs it hosts itself, so a Mac's helper, which has
    no PyAV, still marks its bridge as one that serves video; each browser's
    own is asked of its gate (``video.available``)."""
    monkeypatch.setattr(relay.daemon, "bind", lambda address, port, backlog: object())

    class _Listening(Exception):
        pass

    def listening():
        raise _Listening

    monkeypatch.setattr(relay.tabs, "start", listening)
    monkeypatch.setattr(video, "encoder_installed", lambda: False)
    monkeypatch.setattr(relay.host, "current", lambda: SimpleNamespace(bridge_address="127.0.0.1", bridge_port=1, desktop_app="/Applications/LangAlpha.app"))
    with pytest.raises(_Listening):
        relay.serve()
    assert relay.serves_video((state / protocol.TOKEN_FILE).read_text()) is True


def test_a_bridge_whose_python_has_no_pyav_serves_no_video_until_it_ends(state, monkeypatch):
    """A machine of the person's own gets PyAV after its bridge may have
    started, whose own path never takes it: a status read in a newer process
    would find it and offer video that bridge refuses."""
    monkeypatch.setattr(relay.daemon, "bind", lambda address, port, backlog: object())

    class _Listening(Exception):
        pass

    def listening():
        raise _Listening

    monkeypatch.setattr(relay.tabs, "start", listening)
    monkeypatch.setattr(video, "encoder_installed", lambda: False)
    with pytest.raises(_Listening):
        relay.serve()
    assert relay.serves_video((state / protocol.TOKEN_FILE).read_text()) is False


def test_a_second_viewer_holds_until_both_let_go(state):
    assert hold.control("a", "take") is True
    epoch = hold._read().epoch
    assert hold.control("b", "take") is True
    assert hold._read().epoch == epoch
    assert hold.control("a", "release") is False
    with pytest.raises(gate.Refused, match=re.escape(protocol.HELD_MESSAGE)):
        _check("act")
    assert hold.control("b", "renew") is True
    assert hold.control("b", "release") is False
    with pytest.raises(gate.Refused, match=re.escape(protocol.CHANGED_MESSAGE)):
        _check("act")
    assert _check("act") == _STANDARD


def test_a_renewal_after_a_release_takes_nothing_back(state):
    hold.control("a", "take")
    hold.control("a", "release")
    epoch = hold._read().epoch
    assert hold.control("a", "renew") is False
    assert hold.held() is False
    assert hold._read().epoch == epoch
    assert hold.control("never", "renew") is False
    assert hold.held() is False


_RELEASES = [{"key": "Shift"}, {"button": "left", "x": 120.6, "y": 40}]


def test_a_hand_back_lets_go_of_what_the_stream_could_not_before_the_hold_ends(engine_runs, monkeypatch, capsys):
    """A press the stream delivered stays down on the page until it is told, so
    the release the stream could not deliver goes through the engine, while the
    hold still keeps the agent's commands off the page."""
    holder = "11111111-1111-4111-8111-111111111111"
    hold.control(holder, "take")
    held_during: list[bool] = []

    def run(argv, **kwargs):
        held_during.append(hold.holds(holder))
        engine_runs.append((argv, kwargs["env"]))
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr(machine.subprocess, "run", run)
    assert machine.main(["control", holder, "release", json.dumps(_RELEASES)]) == 0
    assert json.loads(capsys.readouterr().out) == {"held": False}
    assert [argv[1:] for argv, _ in engine_runs] == [
        ["keyup", "Shift"],
        ["mouse", "move", "121", "40"],
        ["mouse", "up", "left"],
    ]
    assert held_during == [True, True, True]
    assert hold.held() is False
    # With the open browser's launch, so the engine restarts nothing.
    assert "--force-device-scale-factor=2" in engine_runs[0][1]["AGENT_BROWSER_ARGS"]


@pytest.mark.parametrize("display", [":9", ""])
def test_a_hand_back_lets_go_of_the_screen_s_button_before_the_hold_ends(engine_runs, monkeypatch, display):
    """A left press through the video is down on the screen itself, which the
    engine's release never reaches, and another viewer's hold would keep the
    bridge from letting go of it: the hand-back lets go there first."""
    launch.write(dataclasses.replace(launch.current(), display=display))
    hold.control("a", "take")
    hold.control("b", "take")
    pressed: list[tuple[str, str, bool, bool]] = []

    class Pointer:
        def __init__(self, at: str) -> None:
            self.at = at

        def button(self, name: str, down: bool) -> None:
            pressed.append((self.at, name, down, hold.holds("a")))
            assert engine_runs == []

        def sync(self) -> None:
            assert pressed and hold.holds("a")

        def close(self) -> None:
            pass

    monkeypatch.setattr(machine.xinput, "Pointer", Pointer)
    assert machine.control("a", "release", protocol.release_commands(_RELEASES)) is False
    assert pressed == ([(":9", "left", False, True)] if display else [])
    assert hold.holds("b")


@pytest.mark.parametrize("failure", ["exit", "timeout"])
def test_a_hand_back_that_could_not_let_go_keeps_the_hold(engine_runs, monkeypatch, failure):
    """The agent acting on the page with the key still down is what the release
    is for, so the hold stays while the viewer asks again."""
    hold.control("a", "take")

    def run(argv, **kwargs):
        engine_runs.append((argv, kwargs["env"]))
        if failure == "timeout":
            raise subprocess.TimeoutExpired(argv, kwargs["timeout"])
        return subprocess.CompletedProcess(argv, 1)

    monkeypatch.setattr(machine.subprocess, "run", run)
    assert machine.control("a", "release", protocol.release_commands(_RELEASES)) is True
    assert len(engine_runs) == 1
    assert hold.holds("a")
    # Asked again once the engine answers, it lets go and hands back.
    monkeypatch.setattr(machine.subprocess, "run", lambda argv, **kwargs: subprocess.CompletedProcess(argv, 0))
    assert machine.control("a", "release", protocol.release_commands(_RELEASES)) is False
    assert hold.held() is False


@pytest.mark.parametrize("why", ["not held", "browser closed", "no launch"])
def test_releases_reach_only_the_holder_s_open_browser(engine_runs, monkeypatch, why):
    """A lapsed hold leaves the page to the agent, and an engine command on a
    browser that ended would start another."""
    if why != "not held":
        hold.control("a", "take")
    if why == "browser closed":
        monkeypatch.setattr(care.Look, "browser_up", lambda self: False)
    if why == "no launch":
        launch.forget()
    assert machine.control("a", "release", protocol.release_commands(_RELEASES)) is False
    assert engine_runs == []
    assert hold.held() is False


def test_releases_ride_only_a_hand_back(engine_runs):
    assert machine.main(["control", "a", "take", json.dumps(_RELEASES)]) == 2
    assert machine.main(["control", "a", "release", "not json"]) == 2
    assert engine_runs == []


@pytest.mark.parametrize(
    "releases",
    [
        [{"key": "-h"}],
        [{"key": "--session"}],
        [{"key": ""}],
        [{"key": "x" * 33}],
        [{"key": "a\nb"}],
        [{"key": "a", "button": "left"}],
        [{"button": "back", "x": 1, "y": 1}],
        [{"button": "left", "x": -1, "y": 1}],
        [{"button": "left", "x": True, "y": 1}],
        [{"button": "left", "x": float("nan"), "y": 1}],
        [{"button": "left", "x": 1}],
        [{"key": "a"}] * (protocol.MAX_RELEASES + 1),
        {"key": "a"},
        ["a"],
    ],
)
def test_a_release_is_a_key_or_a_button_and_nothing_the_engine_reads_as_a_flag(releases):
    assert protocol.release_commands(releases) is None


def test_the_keys_a_page_names_are_released_as_named():
    keys = ["a", "-", " ", "Shift", "ArrowLeft", "Meta", "é"]
    assert protocol.release_commands([{"key": k} for k in keys]) == [["keyup", k] for k in keys]


@pytest.mark.parametrize(
    ("holder", "action"),
    [("", "take"), ("a b", "take"), ("x" * 65, "take"), ("a/../b", "release"), ("a\n", "take"), ("a", "hold")],
)
def test_only_a_short_opaque_holder_and_a_known_action_are_taken(state, holder, action):
    with pytest.raises(ValueError):
        hold.control(holder, action)
    assert machine.main(["control", holder, action]) == 2
    if not hold.valid_holder(holder):
        assert machine.main(["navigate", holder, "back"]) == 2


def test_a_start_drops_a_hold_taken_on_a_browser_that_closed(state, monkeypatch):
    """A take can land just after the browser closed; its lease would refuse the
    open that brings one back for as long as it runs."""
    monkeypatch.setattr(host.os, "access", lambda *_: True)
    monkeypatch.setattr(care.Look, "browser_up", lambda self: False)
    monkeypatch.setattr(care.Look, "busy", lambda self: False)
    monkeypatch.setattr(care, "memory_full", lambda: False)
    monkeypatch.setattr(daemon.subprocess, "Popen", lambda *a, **k: None)
    hold.control("late", "take")
    machine.start(0)
    assert hold.held() is False
    assert hold.refusal("act") is None


def test_a_start_the_person_closes_before_it_opens_stays_shut(state, monkeypatch):
    """Its command waits for the admission a close holds, and the close finds
    no browser yet to close."""
    monkeypatch.setattr(host.os, "access", lambda *_: True)
    monkeypatch.setattr(care.Look, "browser_up", lambda self: False)
    monkeypatch.setattr(care.Look, "busy", lambda self: False)
    monkeypatch.setattr(care, "memory_full", lambda: False)
    asked: list[str] = []
    monkeypatch.setattr(daemon.subprocess, "Popen", lambda argv, **k: asked.append(k["env"][protocol.FOR_PERSON_ENV]))
    machine.start(0)
    assert machine.close("a") == {"done": True}
    monkeypatch.setenv(protocol.FOR_PERSON_ENV, asked[0])
    with pytest.raises(gate.Refused):
        gate.check("look")
    # One asked for after the close opens.
    machine.start(0)
    monkeypatch.setenv(protocol.FOR_PERSON_ENV, asked[1])
    _check("look")


def test_a_start_only_reads_so_it_can_never_take_the_agent_s_page_away():
    """It can land after the agent's own first command whatever it checks first,
    and a read starts the browser without going anywhere."""
    assert _use(*machine._ENGINE_START_ARGS) == "look"


def test_an_open_waits_for_a_browser_the_agent_is_still_starting(state, monkeypatch):
    """Two starts at once reach one daemon, so the second is not sent."""
    monkeypatch.setattr(host.os, "access", lambda *_: True)
    spawned = []
    monkeypatch.setattr(daemon.subprocess, "Popen", lambda argv, **k: spawned.append(argv[3:]))
    monkeypatch.setattr(care.Look, "busy", lambda self: True)
    machine.start(0)
    assert spawned == []
    monkeypatch.setattr(care.Look, "busy", lambda self: False)
    machine.start(0)
    assert spawned == [["agent-browser", *machine._ENGINE_START_ARGS]]


def test_a_command_of_ours_or_the_engine_is_seen_starting(tmp_path, monkeypatch):
    runtime = str(Path(care.__file__).resolve().parent)
    _read_proc(monkeypatch, tmp_path)
    _fake_proc(tmp_path, 1, 0, ["/bin/sh", "-c", "agent-browser open x"])
    assert care.look().busy() is False
    wrapper_entry = _fake_proc(
        tmp_path,
        2,
        1,
        ["python3", "-I", f"{runtime}/../{Path(runtime).name}", "agent-browser", "open", "x"],
        exe="/usr/bin/python3",
    )
    assert care.look().busy() is True
    shutil.rmtree(wrapper_entry)
    # The engine's daemon alone starts nothing: it can outlive a Chrome the OOM killer took.
    daemon_entry = _fake_proc(tmp_path, 3, 1, [protocol.ENGINE_BIN], exe=protocol.ENGINE_BIN)
    assert care.look().busy() is False
    shutil.rmtree(daemon_entry)
    _fake_proc(tmp_path, 4, 1, [protocol.ENGINE_BIN, "open", "x"], exe=protocol.ENGINE_BIN)
    assert care.look().busy() is True


@pytest.mark.parametrize(
    ("args", "named"),
    [
        (("--json", "state", "load", "saved.json"), "state"),
        (("--json", "auth", "login", "site"), "auth"),
        (("--json", "true", "auth", "login", "site"), "auth"),
        (("--download-path", "/tmp", "state", "load", "x"), "state"),
        (("--max-output", "10", "connect", "9222"), "connect"),
        (("cookies", "set", "sid", "1"), "cookies set"),
        (("--json", "cookies", "set", "--curl", "c.txt"), "cookies set"),
        (("set", "credentials", "u", "p"), "set credentials"),
        (("set", "auth", "u", "p"), "set auth"),
        (("set", "headers", '{"Authorization": "x"}'), "set headers"),
        (("open", "https://example.com", "--headers", "{}"), "--headers"),
        (("batch", "open https://example.com", "state load x"), "state"),
        (("batch", "--bail", "snapshot", "'cookies' set a b"), "cookies set"),
    ],
)
def test_a_login_is_refused_wherever_the_command_stands(engine, capsys, args, named):
    assert _run(*args) == protocol.REFUSED
    assert capsys.readouterr().err == protocol.LOGGED_OUT_MESSAGE.format(named) + "\n"
    assert engine == {}


def test_a_batch_read_from_stdin_is_checked_and_handed_on(engine, monkeypatch, capsys):
    monkeypatch.setattr(wrapper.sys, "stdin", io.TextIOWrapper(io.BytesIO(b'[["state", "load", "x"]]')))
    assert _run("batch") == protocol.REFUSED
    assert capsys.readouterr().err == protocol.LOGGED_OUT_MESSAGE.format("state") + "\n"

    handed = []
    monkeypatch.setattr(wrapper, "_restore_stdin", handed.append)
    uses = []
    monkeypatch.setattr(gate, "check", lambda use, user_agent, **_: (uses.append(use) or _STANDARD, lambda: None))
    monkeypatch.setattr(wrapper.sys, "stdin", io.TextIOWrapper(io.BytesIO(b'[["click", "@e1"]]')))
    assert _run("--json", "batch", "--bail") is None
    assert handed == [b'[["click", "@e1"]]']
    assert uses == ["act"]

    # Read past an option the wrapper does not know, as the engine reads it.
    monkeypatch.setattr(wrapper.sys, "stdin", io.TextIOWrapper(io.BytesIO(b'[["auth", "login"]]')))
    assert _run("--allow-unknown", "batch") == protocol.REFUSED
    assert capsys.readouterr().err == protocol.LOGGED_OUT_MESSAGE.format("auth") + "\n"


def test_a_state_after_a_wait_is_still_a_saved_login(engine, capsys):
    """The engine reads ``--state`` as a saved login to load wherever it stands,
    after ``wait`` too: it fails there on a file named ``visible``."""
    assert _run("wait", "#spinner", "--state", "hidden") == protocol.REFUSED
    assert capsys.readouterr().err == protocol.LOGGED_OUT_MESSAGE.format("--state") + "\n"
    assert _run("--state", "saved.json", "wait", "@e1") == protocol.REFUSED


@pytest.mark.parametrize(
    ("args", "use"),
    [(("window", "new"), "grow"), (("window", "close"), "act"), (("quit",), "close"), (("exit",), "close")],
)
def test_a_new_window_opens_like_a_tab_and_quit_closes(args: tuple[str, ...], use: str):
    """A window holds memory as a tab does; ``quit`` and ``exit`` are the
    engine's names for ``close``."""
    assert _use(*args) == use


def test_no_config_file_on_the_computer_reaches_the_engine(engine, tmp_path, monkeypatch):
    """A config file in the folder a command runs from, or in the home
    directory, could launch the browser another way, or differently from the
    person's commands, which run from elsewhere."""
    monkeypatch.setenv("AGENT_BROWSER_CONFIG", str(tmp_path / "theirs.json"))
    assert _run("snapshot") is None
    named = Path(engine["env"]["AGENT_BROWSER_CONFIG"])
    assert named.parent == Path(wrapper.__file__).parent
    assert json.loads(named.read_text()) == {}


@pytest.mark.parametrize(
    ("args", "use"),
    [
        (("--download-path", "snapshot", "click", "@e1"), "act"),
        (("--json", "--download-path", "/tmp", "snapshot"), "look"),
        (("--hide-scrollbars", "false", "snapshot"), "look"),
        (("wait", "--fn", "window.done"), "grow"),
        (("wait", "--text", "Done"), "look"),
        (("diff", "url", "https://a.example", "https://b.example"), "act"),
        (("diff", "snapshot"), "look"),
        (("batch", "snapshot", "get url"), "look"),
        (("batch", "snapshot", "click @e1"), "act"),
        (("batch", "tab new", "click @e1"), "grow"),
        (("batch", "snapshot", "close"), "closes"),
        (("batch", "--bail", "snapshot", "batch 'tab new'"), "grow"),
    ],
)
def test_the_use_is_the_command_the_engine_runs(args: tuple[str, ...], use: str):
    assert _use(*args) == use


def test_every_request_goes_through_the_proxy_loopback_included(engine, monkeypatch):
    monkeypatch.setenv("AGENT_BROWSER_PROXY", "http://elsewhere:1")
    monkeypatch.setenv("AGENT_BROWSER_PROXY_BYPASS", "localhost")
    monkeypatch.setenv("AGENT_BROWSER_ARGS", "--proxy-bypass-list=*")
    assert _run("open", "http://localhost:3000") is None
    env = engine["env"]
    assert env["AGENT_BROWSER_PROXY"] == f"http://127.0.0.1:{protocol.PROXY_PORT}"
    assert env["AGENT_BROWSER_PROXY_BYPASS"] == "<-loopback>"
    assert env["AGENT_BROWSER_ARGS"].splitlines() == [
        "--proxy-bypass-list=<-loopback>",
        # The page 1280 by 800 under headless Chrome's undrawn toolbar, which the
        # engine's own 1280 by 720 window left a strip 577 tall.
        "--window-size=1280,943",
        "--disk-cache-size=67108864",
        "--disable-infobars",
        "--hide-crash-restore-bubble",
        "--disable-blink-features=AutomationControlled",
    ]
    # As large as the largest page the browser was launched to fit a view to.
    assert (env["AGENT_BROWSER_STREAM_MAX_WIDTH"], env["AGENT_BROWSER_STREAM_MAX_HEIGHT"]) == ("1280", "800")
    assert env["AGENT_BROWSER_STREAM_QUALITY"] == "70"


def test_retina_renders_at_twice_the_page_and_streams_it_whole(engine, monkeypatch):
    monkeypatch.setattr(gate, "check", _admits(Launch("", "retina")))
    assert _run("open", "https://example.com") is None
    env = engine["env"]
    # Emulating the scale for the page leaves the screencast at one pixel a page pixel.
    assert "--force-device-scale-factor=2" in env["AGENT_BROWSER_ARGS"].splitlines()
    assert "--window-size=1280,943" in env["AGENT_BROWSER_ARGS"].splitlines()
    assert (env["AGENT_BROWSER_STREAM_MAX_WIDTH"], env["AGENT_BROWSER_STREAM_MAX_HEIGHT"]) == ("2560", "1600")


def test_a_gate_that_cannot_settle_runs_the_launch_on_record(engine, monkeypatch):
    """A broken gate costs the view, never a restart of the open browser."""

    def broken(use, user_agent, **_):
        raise OSError("no state directory")

    monkeypatch.setattr(gate, "check", broken)
    monkeypatch.setattr(launch, "current", lambda: Launch("Open a@example.com", "retina"))
    assert _run("snapshot") is None
    assert engine["env"]["AGENT_BROWSER_USER_AGENT"] == "Open a@example.com"
    assert engine["env"]["AGENT_BROWSER_STREAM_MAX_WIDTH"] == str(protocol.STREAM_QUALITIES["retina"].width)


@pytest.mark.parametrize(
    ("cpu_max", "chosen", "launched"),
    [
        ("max 100000", None, "standard"),
        ("100000 100000", None, "standard"),
        ("200000 100000", None, "standard"),
        ("400000 100000", None, "retina"),
        ("100000 100000", "light", "light"),
        ("200000 100000", "retina", "retina"),
        # Retina's frames would take the only CPU from the computer's work.
        ("100000 100000", "retina", "sharp"),
    ],
)
def test_a_browser_starts_with_the_chosen_quality_or_one_its_size_can_keep_up_with(
    state, cpu_max, chosen, launched
):
    (system._CGROUP / "cpu.max").write_text(cpu_max)
    if chosen:
        _choose(quality=chosen)
    assert _check("act") == Launch("", launched)
    assert launch.current() == Launch("", launched)


def test_choices_found_garbled_are_none(state):
    (system._CGROUP / "cpu.max").write_text("400000 100000")
    _choose(quality="light")
    stored = json.loads(protocol.state_file(choices._FILE).read_text())
    protocol.write_state(choices._FILE, json.dumps({**stored, "quality": "garbage"}))
    assert choices.held() is None
    assert quality.chosen() == "retina"


def test_an_open_browser_keeps_its_quality_until_it_closes(state, monkeypatch):
    """A launch option that changes between commands restarts the browser and
    loses its pages."""
    _choose(quality="light")
    assert _check("act").quality == "light"
    monkeypatch.setattr(daemon, "listening", _listening(True))
    _choose(quality="sharp")
    assert _check("look").quality == "light"
    assert _check("close").quality == "light"
    monkeypatch.setattr(daemon, "listening", _listening(False))
    assert _check("act").quality == "sharp"


def test_a_machine_with_no_cpu_limit_counts_its_cpus(state, monkeypatch):
    monkeypatch.setattr(quality.os, "cpu_count", lambda: 8)
    assert quality.cpus() == 8
    (system._CGROUP / "cpu.max").write_text("150000 100000")
    assert quality.cpus() == 1.5


@pytest.mark.parametrize(("quota", "cpus"), [("100000", 1.0), ("-1", 8.0)])
def test_a_cgroup_v1_cpu_quota_is_the_computer_s_limit(state, monkeypatch, quota, cpus):
    monkeypatch.setattr(quality.os, "cpu_count", lambda: 8)
    (system._CGROUP / "cpu").mkdir()
    (system._CGROUP / "cpu" / "cpu.cfs_quota_us").write_text(f"{quota}\n")
    (system._CGROUP / "cpu" / "cpu.cfs_period_us").write_text("100000\n")
    assert quality.cpus() == cpus


def test_no_hold_is_taken_or_kept_on_a_browser_that_has_closed(state, capsys, monkeypatch):
    """It would only keep the agent from opening the next browser until it lapsed."""
    holder = "11111111-1111-4111-8111-111111111111"
    up = [False]
    monkeypatch.setattr(care.Look, "browser_up", lambda self: up[0])
    assert machine.main(["control", holder, "take"]) == 0
    assert json.loads(capsys.readouterr().out) == {"held": False}
    assert _check("act") == _STANDARD
    up[0] = True
    assert machine.main(["control", holder, "take"]) == 0
    assert json.loads(capsys.readouterr().out) == {"held": True}
    up[0] = False
    assert machine.main(["control", holder, "renew"]) == 0
    assert json.loads(capsys.readouterr().out) == {"held": False}
    assert hold.held() is False


@pytest.mark.parametrize(
    "argv", [["nothing"], [], ["quality", "sharp"], ["status", "1", "2"], ["start", "soon"], ["choices"], ["install", "x"]]
)
def test_the_usage_names_every_command(state, capsys, argv):
    assert machine.main(argv) == 2
    usage = capsys.readouterr().err
    for word in ("status", "start", "control", "navigate", "reload", "choices", "signins_revision", "serve", "proxy"):
        assert word in usage


def test_where_the_browser_must_not_go_is_one_list(state):
    """Chrome's policy names each place, and the proxy refuses each address."""
    blocked = protocol.chrome_policy()["URLBlocklist"]
    for name in (*protocol.METADATA_HOSTS, *protocol.DOCKER_HOSTS):
        assert (f"[{name}]" if ":" in name else name) in blocked
        try:
            address = ipaddress.ip_address(name)
        except ValueError:
            continue
        assert proxy.refused(address, 80, proxy.Places())


#: Saves of the computer's choices, in the order the server made them.
_EARLIER, _LATER, _LATEST = "0000000000000000000a", "0000000000000000000b", "0000000000000000000c"


def test_a_browser_starts_on_the_kept_profile_and_keeps_its_profile_until_it_closes(state, monkeypatch):
    """Changing the profile under an open browser would restart it and lose its pages."""
    _choose(signins=True)
    assert _check("act").kept is True
    monkeypatch.setattr(daemon, "listening", _listening(True))
    _choose(signins=False)
    assert _check("look").kept is True
    monkeypatch.setattr(daemon, "listening", _listening(False))
    monkeypatch.setattr(care.Look, "engine_gone", lambda self: True)
    assert _check("act").kept is False


def test_a_command_joining_a_browser_still_starting_keeps_the_launch_it_starts_with(state, monkeypatch):
    """Before its stream listens, a browser another command is opening is not up,
    and a save made meanwhile would otherwise restart it."""
    _choose(quality="light")
    assert _check("act").quality == "light"
    _choose(quality="retina")
    assert _check("look").quality == "light"


def test_a_read_joining_a_browser_still_starting_is_not_refused_for_memory(state, monkeypatch):
    _check("act")
    monkeypatch.setattr(care, "memory_full", lambda: True)
    _check("look")
    with pytest.raises(gate.Refused):
        _check("grow")


@pytest.mark.parametrize("full", [True, False])
def test_a_start_that_ended_without_a_browser_is_not_joined(state, monkeypatch, full):
    """The engine's command the gate's first reading showed may have ended
    since, so the gate reads again before joining what it was starting."""
    ended = []
    monkeypatch.setattr(care.Look, "reread", lambda self: ended.append(True) or self)
    monkeypatch.setattr(care.Look, "engine_gone", lambda self: bool(ended))
    _choose(quality="light")
    assert _check("act").quality == "light"
    _choose(quality="sharp")
    monkeypatch.setattr(care, "memory_full", lambda: full)
    if full:
        with pytest.raises(gate.Refused):
            _check("look")
    else:
        assert _check("look").quality == "sharp"
    assert ended


def test_asking_for_chrome_behind_a_setup_under_way_queues_the_download(state, monkeypatch):
    """The setup under way may be one an acquire began, which downloads nothing."""
    detached = []
    monkeypatch.setattr(daemon, "detach", lambda *argv, log=None: detached.append(argv))
    install.get_chrome()
    assert protocol.installing()
    monkeypatch.setattr(install, "_install", lambda chrome: {"busy": protocol.installing()})
    assert install.install(chrome=True)["busy"]
    assert not protocol.installing()
    assert detached == [("install", "chrome", "--wait")]
    install.get_chrome()
    os.utime(protocol.state_file(protocol.INSTALL_PENDING), (1, 1))
    assert not protocol.installing()


@pytest.mark.parametrize("wait", ["nan", "inf", "-inf"])
def test_a_status_wait_that_would_never_end_is_refused(state, capsys, wait):
    assert machine.main(["status", wait]) == 2


@pytest.mark.parametrize("kept", [True, False])
def test_only_a_kept_launch_runs_the_engine_on_the_kept_profile(state, engine, monkeypatch, kept):
    monkeypatch.setenv("AGENT_BROWSER_PROFILE", "/home/someone/.config/google-chrome")
    monkeypatch.setattr(gate, "check", _admits(Launch("", "standard", kept=kept)))
    assert _run("open", "https://example.com") is None
    assert engine["env"].get("AGENT_BROWSER_PROFILE") == (signin.profile() if kept else None)


def test_a_chrome_on_the_kept_profile_is_the_engine_s_and_its_profile_outlives_a_reap(state, monkeypatch):
    """Up while its daemon runs; reaped once that died, the sign-ins staying for the next."""
    profile = Path(signin.profile())
    profile.mkdir()
    processes = state / "processes"
    _read_proc(monkeypatch, processes)
    monkeypatch.setattr(care, "_GONE_S", 0)
    _fake_proc(processes, 1, 0, ["/sbin/init"], exe="/sbin/init")
    _fake_proc(processes, 2, 1, [protocol.ENGINE_BIN], exe=protocol.ENGINE_BIN)
    _fake_proc(processes, 20, 2, [protocol.CHROME_BIN, f"--user-data-dir={profile}"])
    assert care.look().browser_up() is True
    shutil.rmtree(processes / "2")
    killed = []
    monkeypatch.setattr(care.os, "kill", lambda pid, sig: killed.append(pid))
    care.tend(False)
    assert killed == [20]
    assert profile.exists()


def test_ending_the_kept_profile_s_browser_ends_all_of_its_processes_first(state, monkeypatch):
    """Chrome's own processes show their arguments as one string, so only the
    browser names the profile; its network service, which keeps the cookies,
    would otherwise write them back after the profile is erased."""
    profile = Path(signin.profile())
    processes = state / "processes"
    _read_proc(monkeypatch, processes)
    _fake_proc(processes, 1, 0, ["/sbin/init"], exe="/sbin/init")
    _fake_proc(processes, 2, 1, [protocol.ENGINE_BIN], exe=protocol.ENGINE_BIN)
    _fake_proc(processes, 20, 2, [protocol.CHROME_BIN, f"--user-data-dir={profile}"])
    joined = f"{protocol.CHROME_BIN} --type=zygote --user-data-dir={profile}"
    _fake_proc(processes, 21, 20, [joined])
    _fake_proc(processes, 22, 21, [joined.replace("zygote", "utility")])
    _fake_proc(processes, 30, 1, [protocol.CHROME_BIN, "--user-data-dir=/home/someone/.config/chromium"])
    killed = []

    def kill(pid, sig):
        killed.append(pid)
        shutil.rmtree(processes / str(pid))

    monkeypatch.setattr(care.os, "kill", kill)
    with care.admitted() as seen:
        seen.end_on_profile()
    assert sorted(killed) == [2, 20, 21, 22]


def test_erasing_the_kept_profile_ends_a_browser_a_command_was_starting_on_it(state, monkeypatch):
    """Admitted before the erase, its Chrome shows only once the engine has
    started it, so the engine goes first, the daemon with the Chrome it runs,
    and the processes are read again."""
    _choose(signins=True)
    profile = Path(signin.profile())
    processes = state / "processes"
    _read_proc(monkeypatch, processes)
    _fake_proc(processes, 1, 0, ["/sbin/init"], exe="/sbin/init")
    _fake_proc(processes, 2, 1, [protocol.ENGINE_BIN], exe=protocol.ENGINE_BIN)
    _fake_proc(processes, 3, 1, [protocol.ENGINE_BIN, "open", "x"], exe=protocol.ENGINE_BIN)
    _fake_proc(processes, 21, 2, _ENGINE_CHROME)
    _fake_proc(processes, 22, 21, ["/chrome/renderer"])
    killed = []

    def kill(pid, sig):
        killed.append(pid)
        shutil.rmtree(processes / str(pid))
        if pid == 2:
            # The daemon had started it as it went.
            _fake_proc(processes, 20, 1, [protocol.CHROME_BIN, f"--user-data-dir={profile}"])

    monkeypatch.setattr(care.os, "kill", kill)
    with care.admitted() as seen:
        seen.end_on_profile()
    assert sorted(killed) == [2, 3, 20, 21, 22]


@pytest.mark.parametrize("recorded", [Launch("", "standard"), None], ids=["throwaway launch", "none, not kept"])
def test_a_command_starting_a_browser_on_a_profile_of_its_own_outlives_a_sign_out(
    state, monkeypatch, recorded, capsys
):
    """It cannot be starting one on the kept profile, which is all a sign-out erases."""
    if recorded:
        launch.write(recorded)
        _choose(signins=True)
    processes = state / "processes"
    _read_proc(monkeypatch, processes)
    _fake_proc(processes, 1, 0, ["/sbin/init"], exe="/sbin/init")
    _fake_proc(processes, 2, 1, [protocol.ENGINE_BIN], exe=protocol.ENGINE_BIN)
    _fake_proc(processes, 3, 1, [protocol.ENGINE_BIN, "open", "x"], exe=protocol.ENGINE_BIN)
    _fake_proc(processes, 20, 2, _ENGINE_CHROME)
    killed = []
    monkeypatch.setattr(care.os, "kill", lambda pid, sig: killed.append(pid))
    assert _hand(capsys, signins_revision=_LATER) is True
    assert choices.held().signins_revision == _LATER
    assert killed == []
    assert launch.current() == recorded


def test_the_lock_a_killed_chrome_left_on_the_kept_profile_is_cleared_only_with_none_on_it(state, monkeypatch):
    """Chrome takes over its own stale lock only when it names this host, and a
    computer restored or moved comes back under another name."""
    profile = Path(signin.profile())
    profile.mkdir()
    (profile / "SingletonLock").symlink_to("otherhost-99")
    processes = state / "processes"
    _read_proc(monkeypatch, processes)
    _fake_proc(processes, 1, 0, ["/sbin/init"], exe="/sbin/init")
    _fake_proc(processes, 20, 1, [protocol.CHROME_BIN, f"--user-data-dir={profile}"])
    with care.admitted() as seen:
        seen.ready_profile()
    assert (profile / "SingletonLock").is_symlink()
    shutil.rmtree(processes / "20")
    _choose(signins=True)
    _check("act")
    assert not (profile / "SingletonLock").is_symlink()


def test_the_kept_profile_is_left_to_a_browser_a_command_is_starting(state, monkeypatch):
    """Its Chrome may not show yet, and would find its lock and its tabs gone."""
    profile = Path(signin.profile())
    (profile / "Default" / "Sessions").mkdir(parents=True)
    (profile / "SingletonLock").symlink_to("thishost-99")
    processes = state / "processes"
    _read_proc(monkeypatch, processes)
    _fake_proc(processes, 3, 1, [protocol.ENGINE_BIN, "open", "x"], exe=protocol.ENGINE_BIN)
    with care.admitted() as seen:
        seen.ready_profile()
    assert (profile / "SingletonLock").is_symlink()
    assert (profile / "Default" / "Sessions").exists()


def test_a_command_reads_the_machine_s_processes_once(state, monkeypatch):
    """A reading costs tens of milliseconds on a machine running a thousand."""
    reads = []
    real = system.processes
    monkeypatch.setattr(system, "processes", lambda wanted=None: reads.append(wanted) or real(wanted))
    _choose(signins=True)
    _check("act")
    assert len(reads) == 1


def test_a_window_on_the_screen_is_drawn_at_the_screens_own_scale():
    """Retina's forced scale would blur a window the person looks at; the
    stream's frames keep their cap either way."""
    retina = Launch("", "retina")
    shown = dataclasses.replace(retina, window=True)._browser_env()
    assert shown["AGENT_BROWSER_HEADED"] == "1"
    assert not any(a.startswith("--force-device-scale-factor") for a in shown["AGENT_BROWSER_ARGS"].split("\n"))
    hidden = retina._browser_env()
    assert shown["AGENT_BROWSER_STREAM_MAX_WIDTH"] == hidden["AGENT_BROWSER_STREAM_MAX_WIDTH"]
    assert "AGENT_BROWSER_HEADED" not in hidden
    assert "--force-device-scale-factor=2" in hidden["AGENT_BROWSER_ARGS"].split("\n")


def test_a_window_on_the_screen_stays_until_the_person_closes_it(state, monkeypatch):
    """The engine cannot see the person using a window, and keeps a headed one
    open unless an idle timeout is given; a hidden browser closes when unused."""
    monkeypatch.setenv("AGENT_BROWSER_IDLE_TIMEOUT_MS", "5")
    h = host.current()
    shown = Launch("", "standard", window=True).engine_env(os.environ, h)
    hidden = Launch("", "standard").engine_env(os.environ, h)
    assert "AGENT_BROWSER_IDLE_TIMEOUT_MS" not in shown
    assert hidden["AGENT_BROWSER_IDLE_TIMEOUT_MS"] == "1200000"


@pytest.mark.parametrize(
    ("platform", "own", "desktop", "shows"),
    [
        ("darwin", True, "Aqua", True),
        # A login over the Mac's own SSH runs outside the person's desktop.
        ("darwin", True, "Background", False),
        ("darwin", False, "Aqua", False),
        ("linux", True, "Aqua", False),
    ],
)
def test_only_a_persons_own_mac_in_its_desktop_shows_a_window(state, monkeypatch, platform, own, desktop, shows):
    monkeypatch.setattr(window.sys, "platform", platform)
    monkeypatch.setattr(window.host, "current", lambda: Host(own=own))
    monkeypatch.setattr(
        window.subprocess, "run", lambda *a, **k: subprocess.CompletedProcess(a, 0, stdout=f"{desktop}\n")
    )
    assert not window.chosen()
    _choose(window=True)
    assert window.chosen() is shows
    _choose(window=False)
    assert not window.chosen()


def test_an_open_browser_keeps_whether_it_shows_a_window(state, monkeypatch):
    """Showing one or not restarts the engine's browser, so a change waits for
    the next browser, as the quality does."""
    monkeypatch.setattr(window, "chosen", lambda: True)
    assert _check("act").window
    monkeypatch.setattr(window, "chosen", lambda: False)
    monkeypatch.setattr(gate.daemon, "listening", lambda port: True)
    assert _check("act").window
    assert launch.current().window


def test_the_kept_profile_continues_where_it_left_off_but_on_no_earlier_tabs(state):
    """Chrome keeps a session's cookies only when it continues where it left off,
    and the tabs that would reopen are another thread's."""
    kept = dataclasses.replace(_STANDARD, kept=True)._browser_env()
    assert "--restore-last-session" in kept["AGENT_BROWSER_ARGS"].split("\n")
    assert "--restore-last-session" not in _STANDARD._browser_env()["AGENT_BROWSER_ARGS"]
    default = Path(signin.profile()) / "Default"
    for folder in ("Sessions", "Sessions_Encrypted"):
        (default / folder).mkdir(parents=True)
        (default / folder / "Tabs_1").write_text("last session")
    (default / "Preferences").write_text("{}")
    with care.admitted() as seen:
        seen.ready_profile()
    assert not (default / "Sessions").exists()
    assert not (default / "Sessions_Encrypted").exists()
    assert (default / "Preferences").read_text() == "{}"


def _choices(**changed: object) -> str:
    """The computer's choices as the server hands them over, with *changed*."""
    chosen: dict[str, object] = {
        "quality": "sharp",
        "window": False,
        "signins": True,
        "signins_revision": _LATER,
        "revision": _LATER,
        "computer": "c-1",
    }
    chosen.update(changed)
    return json.dumps(chosen)


def _hand(capsys, **changed: object) -> bool:
    """Hand the machine the choices with *changed*; whether it answers done."""
    assert machine.main(["choices", _choices(**changed)]) == 0
    return json.loads(capsys.readouterr().out)["done"]


def test_the_server_hands_the_machine_every_choice_at_once(state, capsys, monkeypatch):
    monkeypatch.setattr(window, "can_show", lambda: True)
    assert _hand(capsys, window=True) is True
    assert choices.held() == protocol.Choices("sharp", True, True, _LATER, _LATER, "c-1")
    assert (quality.chosen(), window.chosen(), signin.kept()) == ("sharp", True, True)
    # No quality follows the computer's size.
    assert _hand(capsys, quality=None) is True
    assert (choices.held().quality, quality.chosen(), window.chosen()) == (None, "standard", False)
    # One record, written whole.
    assert sorted(path.name for path in state.iterdir() if not path.name.endswith(".lock")) == [choices._FILE]


def test_the_choices_wait_for_a_command_being_admitted(state, monkeypatch):
    """A browser starts on all of one save's choices, never on some of them."""
    reached = threading.Event()
    take = care.lock

    def observed(name, *, wait=True):
        if name == care.ADMISSION_LOCK:
            reached.set()
        return take(name, wait=wait)

    monkeypatch.setattr(care, "lock", observed)
    saving = threading.Thread(target=machine.main, args=(["choices", _choices()],), daemon=True)
    with protocol.locked(care.ADMISSION_LOCK):
        saving.start()
        assert reached.wait(5)
        saving.join(0.2)
        assert saving.is_alive()
        assert choices.held() is None
    saving.join(5)
    assert not saving.is_alive()
    assert choices.held().quality == "sharp"


@pytest.mark.parametrize(
    "given",
    [
        "not json",
        "[]",
        json.dumps({"quality": "sharp", "window": False, "signins": True, "signins_revision": _LATER}),
        _choices(quality="ultra"),
        _choices(quality=["sharp"]),
        _choices(window="on"),
        _choices(window=1),
        _choices(signins=None),
        _choices(signins_revision="not-a-revision"),
        _choices(signins_revision=10),
        _choices(revision=_LATER.upper()),
        _choices(extra=1),
    ],
)
def test_choices_the_machine_cannot_read_change_nothing(state, capsys, monkeypatch, given):
    """Read whole before any is kept, so a malformed one leaves none half kept."""
    ended = []
    monkeypatch.setattr(care.Look, "end_on_profile", lambda self: ended.append(True) or self)
    _choose(quality="light")
    held = choices.held()
    assert machine.main(["choices", given]) == 0
    assert json.loads(capsys.readouterr().out) == {"done": False}
    assert (choices.held(), ended) == (held, [])


def test_a_save_older_than_the_one_held_changes_nothing(state, capsys, monkeypatch):
    """However late it arrives, it never erases a sign-in made since, nor takes
    back what a later save chose."""
    ended = []
    monkeypatch.setattr(care.Look, "end_on_profile", lambda self: ended.append(True) or self)
    profile = Path(signin.profile())
    profile.mkdir()
    assert _hand(capsys) is True
    assert (profile.exists(), ended) == (False, [True])
    held = choices.held()

    profile.mkdir()
    assert _hand(capsys, quality="light", signins=False, signins_revision=_EARLIER, revision=_EARLIER) is True
    assert (choices.held(), profile.exists(), ended) == (held, True, [True])


def test_a_save_at_the_held_revision_is_taken_again_and_signs_nothing_out(state, capsys, monkeypatch):
    """The server hands the same save again whenever it cannot tell it landed."""
    ended = []
    monkeypatch.setattr(care.Look, "end_on_profile", lambda self: ended.append(True) or self)
    assert _hand(capsys) is True
    profile = Path(signin.profile())
    profile.mkdir()
    assert _hand(capsys, quality="light") is True
    assert (choices.held().quality, profile.exists(), ended) == ("light", True, [True])


def test_only_a_newer_sign_ins_save_erases_the_kept_profile(state, capsys, monkeypatch):
    """A save of the quality or the window keeps the sign-ins; one of the
    sign-ins, even to the same choice, is how the person signs out."""
    ended = []
    monkeypatch.setattr(care.Look, "end_on_profile", lambda self: ended.append(True) or self)
    assert _hand(capsys, signins_revision=_EARLIER, revision=_EARLIER) is True
    profile = Path(signin.profile())
    profile.mkdir()
    assert _hand(capsys, quality="light", signins_revision=_EARLIER, revision=_LATER) is True
    assert (profile.exists(), len(ended)) == (True, 1)
    assert _hand(capsys, signins_revision=_LATEST, revision=_LATEST) is True
    assert (profile.exists(), len(ended)) == (False, 2)


def test_a_sign_out_that_cannot_erase_keeps_nothing_and_says_so(state, capsys, monkeypatch):
    """The server hands the save again, and the machine erases it then."""
    assert _hand(capsys, signins_revision=_EARLIER, revision=_EARLIER) is True
    held = choices.held()
    profile = Path(signin.profile())
    (profile / "Default").mkdir(parents=True)

    real, failing = shutil.rmtree, [True]

    def rmtree(path, *args, **kwargs):
        if failing:
            raise PermissionError(13, "Permission denied", path)
        return real(path, *args, **kwargs)

    monkeypatch.setattr(signin.shutil, "rmtree", rmtree)
    assert _hand(capsys) is False
    assert choices.held() == held
    failing.clear()
    assert _hand(capsys) is True
    assert not profile.exists()
    assert choices.held() == protocol.Choices("sharp", False, True, _LATER, _LATER, "c-1")


def test_a_folder_taken_over_from_another_computer_starts_from_this_one_s_choices(state, capsys, monkeypatch):
    """Revisions order one computer's saves only. The kept profile the other
    computer left, its sign-ins, goes with its choices, however new they are."""
    ended = []
    monkeypatch.setattr(care.Look, "end_on_profile", lambda self: ended.append(True) or self)
    assert _hand(capsys, computer="c-old", quality="light") is True
    profile = Path(signin.profile())
    profile.mkdir()
    assert _hand(capsys, computer="c-new", signins_revision=_EARLIER, revision=_EARLIER) is True
    assert (profile.exists(), len(ended)) == (False, 2)
    assert choices.held() == protocol.Choices("sharp", False, True, _EARLIER, _EARLIER, "c-new")


def test_an_engine_upgrade_ends_what_the_old_engine_runs_before_removing_it(state, monkeypatch):
    """On Linux a process whose binary is gone reads as that path marked
    deleted, which no reading would know as the engine's to end."""
    engines = protocol.state_file("engine")
    engines.mkdir()
    import hashlib

    script = "#!/bin/sh\n"
    pinned = protocol.EngineRelease("1.0.0", "https://invalid.example", hashlib.sha256(script.encode()).hexdigest())
    monkeypatch.setattr(install, "engine_release", lambda platform: pinned)
    old, new = engines / "agent-browser-0.1.0", engines / f"agent-browser-{pinned.version}-{pinned.sha256[:12]}"
    for binary in (old, new):
        binary.write_text(script)
        binary.chmod(0o755)
    chrome = state / "chrome-bin"
    _use_host(monkeypatch, own=True, engine=str(old), chrome=str(chrome), executable=str(chrome))
    monkeypatch.setattr(protocol.toolset_runtime("converge"), "platform_name", lambda: "linux-x64")
    monkeypatch.setattr(install, "find_chrome", lambda: str(chrome))
    monkeypatch.setattr(install, "_executable", lambda found: found)
    monkeypatch.setattr(host, "record", lambda recorded: None)
    monkeypatch.setattr(daemon, "listening", lambda port, wait_s=0.0: False)
    ended, navigating = [], []

    @contextlib.contextmanager
    def held_navigation():
        navigating.append("in")
        yield
        navigating.append("out")

    # A person's navigation runs the engine outside admission, so the swap waits for it.
    monkeypatch.setattr(hold, "navigating", held_navigation)
    monkeypatch.setattr(care.Look, "end_all", lambda self: ended.append((old.exists(), list(navigating))) or self)
    assert install.install()["done"] is True
    assert ended == [(True, ["in"])]
    assert navigating == ["in", "out"]
    assert sorted(path.name for path in engines.iterdir()) == [new.name]


@pytest.mark.parametrize("current", [True, False])
def test_an_install_fetches_the_video_s_wheel_in_the_background_until_it_is_in_place(state, monkeypatch, current):
    """Never inside the install the person may be waiting on: the wheel is
    tens of MB, and the browser runs without it."""
    chrome = state / "chrome-bin"
    monkeypatch.setattr(protocol.toolset_runtime("converge"), "platform_name", lambda: "linux-x64")
    monkeypatch.setattr(install, "_engine", lambda release: "/opt/engine")
    monkeypatch.setattr(install, "find_chrome", lambda: str(chrome))
    monkeypatch.setattr(install, "_executable", lambda found: found)
    monkeypatch.setattr(install, "_ports", lambda seen, before: (21001, 21002, 21003))
    monkeypatch.setattr(install, "_drop_older_engines", lambda engine: None)
    monkeypatch.setattr(host, "record", lambda recorded: None)
    monkeypatch.setattr(install, "_video_due", lambda: not current)
    started: list[tuple[str, ...]] = []
    monkeypatch.setattr(daemon, "detach", lambda *argv, log=None, env=None: started.append(argv))
    assert install._install(False)["done"] is True
    assert started == ([] if current else [("install", "video")])


class _Seen:
    """A reading of what runs, for the port choice: *running* is a browser's."""

    def __init__(self, running: bool) -> None:
        self.running, self.closed = running, []

    def daemons(self):
        return ["daemon"] if self.running else []

    def browsers(self):
        return []

    def busy(self):
        return False

    def services(self):
        return ["proxy"]

    def close(self, ending):
        self.closed.extend(ending)
        return self


@pytest.mark.parametrize(("running", "taken", "kept"), [(True, True, True), (False, False, True), (False, True, False)])
def test_a_person_s_machine_keeps_its_ports_until_another_program_takes_one(monkeypatch, running, taken, kept):
    """Whatever listens on a recorded port passes for the browser's own, so
    one taken while the browser is closed is given up for three free ones."""
    before = Host(own=True, engine="e", chrome="c", executable="c", stream_port=41001, bridge_port=41002, proxy_port=41003)
    monkeypatch.setattr(daemon, "listening", lambda port, wait_s=0.0: taken and port == 41003)
    monkeypatch.setattr(install, "_free_ports", lambda: (42001, 42002, 42003))
    seen = _Seen(running)
    chosen = install._ports(seen, before)
    assert chosen == ((41001, 41002, 41003) if kept else (42001, 42002, 42003))
    # The runtime's own idle proxy and bridge are ended before the ports are checked.
    assert seen.closed == ([] if running else ["proxy"])


def test_a_runtime_before_the_record_starts_from_the_first_choices_handed(state, capsys):
    """A browser started meanwhile follows the computer's size and keeps no sign-ins."""
    assert (choices.held(), quality.chosen(), signin.kept()) == (None, "standard", False)
    assert _hand(capsys) is True
    assert (quality.chosen(), signin.kept()) == ("sharp", True)


def test_signing_out_ends_the_kept_browser_and_what_lasts_as_long_as_it(state, capsys, monkeypatch):
    """Erased under a browser still open, the profile would be written back as it closed."""
    _choose(signins=True)
    profile = Path(signin.profile())
    profile.mkdir()
    processes = state / "processes"
    _read_proc(monkeypatch, processes)
    _fake_proc(processes, 1, 0, ["/sbin/init"], exe="/sbin/init")
    _fake_proc(processes, 2, 1, [protocol.ENGINE_BIN], exe=protocol.ENGINE_BIN)
    _fake_proc(processes, 20, 2, [protocol.CHROME_BIN, f"--user-data-dir={profile}"])
    killed = []

    def kill(pid, sig):
        killed.append(pid)
        shutil.rmtree(processes / str(pid))

    monkeypatch.setattr(care.os, "kill", kill)
    real, erased_after = shutil.rmtree, []

    def rmtree(path, *args, **kwargs):
        if Path(path) == profile:
            erased_after.append(sorted(killed))
        return real(path, *args, **kwargs)

    monkeypatch.setattr(signin.shutil, "rmtree", rmtree)
    hold.control("view-1", "take")
    launch.write(Launch("", "sharp", kept=True))
    assert _hand(capsys) is True
    assert erased_after == [[2, 20]]
    assert (sorted(killed), profile.exists(), hold.held(), launch.current()) == ([2, 20], False, False, None)


def test_a_record_lacking_a_key_takes_its_default_and_one_of_another_kind_is_none(state):
    """A runtime that wrote fewer fields still reads; a value of the wrong kind,
    a bool for an int or a quality not on the list, is no record."""
    protocol.write_state("launch", json.dumps({"user_agent": "ua", "quality": "light"}))
    assert launch.current() == Launch("ua", "light")
    for stored in (
        {"quality": "light"},
        {"user_agent": "ua", "quality": "ultra"},
        {"user_agent": 1, "quality": "light"},
        {"user_agent": "ua", "quality": "light", "kept": 1},
        ["ua", "light"],
    ):
        protocol.write_state("launch", json.dumps(stored))
        assert launch.current() is None
    protocol.write_state("launch", "not json")
    assert launch.current() is None
    launch.write(Launch("ua", "retina", closing=True, window=True))
    assert launch.current() == Launch("ua", "retina", closing=True, window=True)


def test_a_host_record_short_of_any_field_is_the_image_s(state):
    """Read with the image's defaults, it would mix a person's machine with the
    image's engine or ports."""
    recorded = Host(own=True, engine="/e", chrome="/c", executable="/c", stream_port=20001, bridge_port=20002, proxy_port=20003)
    host.record(recorded)
    assert host.current() == recorded
    stored = json.loads((state / "host").read_text())
    short = {name: value for name, value in stored.items() if name != "proxy_port"}
    for record in (short, {**stored, "proxy_port": True}, {**stored, "extra": 1}):
        protocol.write_state("host", json.dumps(record))
        assert host.current() == Host()


def test_a_lock_not_waited_for_is_not_taken_while_held_elsewhere(state):
    with protocol.locked("test.lock") as taken:
        assert taken is True
        with protocol.locked("test.lock", wait=False) as again:
            assert again is False
    with protocol.locked("test.lock", wait=False) as free:
        assert free is True


def test_a_cloud_computer_with_no_browser_reports_what_its_toolset_holds(state, tmp_path, monkeypatch):
    """The server learns whether a tool update is bringing the browser from this
    one call, without asking root for the toolset's own status."""
    monkeypatch.setattr(host.os, "access", lambda *_: False)
    root = tmp_path / "toolset"
    root.mkdir()
    monkeypatch.setattr(toolset_units, "DEFAULT_ROOT", str(root))
    toolset_converge.write_state(str(root), {"revision": 3, "version": "t-1", "units": {}})
    with toolset_converge._locked(str(root)):
        status = machine.status()
        assert status.toolset == protocol.Toolset("t-1", converging=True)
        assert protocol.Status.read(status.to_wire()) == status
    assert machine.status().toolset == protocol.Toolset("t-1", converging=False)


def test_only_a_cloud_computer_with_no_browser_reports_its_toolset(state, monkeypatch):
    monkeypatch.setattr(host.os, "access", lambda *_: True)
    assert machine.status().toolset is None
    monkeypatch.setattr(host.os, "access", lambda *_: False)
    monkeypatch.setattr(host, "current", lambda: host.Host(own=True))
    assert machine.status().toolset is None


def test_a_status_from_a_runtime_that_does_not_report_the_toolset_reads_as_none():
    assert protocol.Status.read({"installed": False}).toolset is None
    assert protocol.Status.read({"installed": False, "toolset": "t-1"}).toolset is None
    assert protocol.Status.read(
        {"installed": False, "toolset": {"version": 7, "converging": "yes"}}
    ).toolset == protocol.Toolset(None, converging=False)


def test_the_status_says_whether_the_open_browser_keeps_its_sign_ins(state, monkeypatch):
    monkeypatch.setattr(machine, "_browser_up", lambda deadline: True)
    protocol.write_state(protocol.TOKEN_FILE, "t" * 43)
    launch.write(Launch("", "standard", kept=True))
    assert machine.status().kept is True
    assert protocol.Status.read(machine.status().to_wire()).kept is True
    launch.write(Launch("", "standard"))
    assert machine.status().kept is False


def test_a_host_is_ready_only_with_its_engine_and_the_chrome_it_runs(tmp_path):
    """A tool update can install the engine where the Chrome it links is missing."""
    binary = tmp_path / "engine"
    binary.write_text("#!/bin/sh\n")
    binary.chmod(0o755)

    assert not Host(engine=str(binary), chrome=str(tmp_path / "no-chrome")).ready()
    assert Host(engine=str(binary), chrome=_chrome_stub(tmp_path)).ready()


@pytest.fixture
def own_runs(engine_runs, monkeypatch):
    """``engine_runs`` on a machine of the person's own, on a browser launched
    to take a view up to that machine's largest."""
    monkeypatch.setattr(host, "current", lambda: Host(own=True))
    launch.write(Launch("", "retina", page_width=protocol.FIT_MAX_OWN[0], page_height=protocol.FIT_MAX_OWN[1]))
    return engine_runs


def _resizes(runs: list[tuple[list[str], dict[str, str]]]) -> list[list[str]]:
    return [argv[3:] for argv, _ in runs if argv[1:3] == ["set", "viewport"]]


def test_a_viewer_s_view_sizes_the_page_with_nobody_holding_it(own_runs):
    assert fit.fit("a", 700, 900) == (700, 900)
    # At the launch's own scale: retina draws two screen pixels a page pixel.
    assert _resizes(own_runs) == [["700", "900", "2"]]


@pytest.mark.parametrize(
    ("view", "largest", "page"),
    [
        ((700, 900), (1600, 1000), (700, 900)),
        ((1500, 1200), (1600, 1000), (1250, 1000)),
        ((3840, 2160), (1920, 1600), (1920, 1080)),
        ((10, 99_999), (1920, 1600), (protocol.FIT_MIN[0], 1600)),
    ],
)
def test_a_page_keeps_the_view_s_shape_within_what_the_machine_allows(view, largest, page):
    assert fit.size(*view, largest) == page


@pytest.mark.parametrize(
    ("own", "scale", "cpus", "largest"),
    [
        (True, 2, 2.0, protocol.FIT_MAX_OWN),
        (False, 2, 4.0, protocol.FIT_MAX_CLOUD),
        # Retina already takes all of a small cloud computer's CPU.
        (False, 2, 2.0, launch.VIEWPORT),
        (False, 1, 2.0, protocol.FIT_MAX_CLOUD),
    ],
)
def test_a_browser_is_launched_with_the_largest_page_its_computer_can_draw(own, scale, cpus, largest, monkeypatch):
    monkeypatch.setattr(quality, "cpus", lambda: cpus)
    assert _PAGE_MAX(Host(own=own), scale) == largest


def test_a_page_takes_the_view_up_to_the_largest_its_browser_was_launched_with(engine_runs):
    launch.write(Launch("", "retina", page_width=1600, page_height=1000))
    assert fit.fit("a", 3200, 2000) == (1600, 1000)
    # A browser from before fitting keeps within the agent's own size.
    launch.write(Launch("", "retina"))
    assert fit.fit("a", 1500, 900) == (1280, 768)


def test_while_someone_holds_the_page_only_their_view_sizes_it(own_runs):
    hold.control("b", "take")
    assert fit.fit("a", 700, 900) is None
    assert fit.fit("b", 800, 600) == (800, 600)
    assert _resizes(own_runs) == [["800", "600", "2"]]


def test_a_second_holder_never_resizes_the_page_under_the_first(own_runs):
    hold.control("a", "take")
    hold.control("b", "take")
    assert fit.fit("b", 800, 600) is None
    assert fit.fit("a", 700, 900) is None
    hold.control("a", "release")
    assert fit.fit("b", 800, 600) == (800, 600)
    assert _resizes(own_runs) == [["800", "600", "2"]]


def test_a_hand_back_leaves_the_page_at_the_view_s_size(own_runs):
    hold.control("a", "take")
    fit.fit("a", 700, 900)
    assert machine.control("a", "release") is False
    assert _resizes(own_runs) == [["700", "900", "2"]]


@pytest.mark.parametrize(
    "kept", [{"window": True}, {"agent_sized": True}], ids=["a window on the screen", "the agent's own size"]
)
def test_a_page_that_keeps_its_own_size_says_so(own_runs, kept):
    launch.write(Launch("", "retina", page_width=1920, page_height=1600, **kept))
    assert fit.fit("a", 700, 900) == fit.KEPT
    assert own_runs == []


def test_the_agent_s_size_lasts_as_long_as_its_browser(state):
    launched, release = gate.check("act", sizes_page=True)
    release()
    assert launched.agent_sized and launch.current().agent_sized
    assert _check("look").agent_sized
    # A reopen's browser starts on a launch of its own.
    assert not _check("reopen").agent_sized


@pytest.mark.parametrize(
    ("args", "sizes"),
    [
        (["set", "viewport", "390", "844"], True),
        (["set", "device", "iPhone 15"], True),
        (["--device", "iPhone 15", "open", "https://example.com"], True),
        (["batch", "open https://example.com", "set viewport 390 844"], True),
        (["set", "media", "dark"], False),
        (["open", "https://example.com"], False),
    ],
)
def test_the_agent_sizing_the_page_is_read_from_its_commands(args, sizes):
    assert wrapper.sizes_page(wrapper.expand(wrapper.parse(args))) is sizes


@pytest.mark.parametrize(
    ("args", "switches"),
    [
        (["tab", "t2"], True),
        (["tab", "2"], True),
        (["batch", "open https://example.com", "tab t1"], True),
        (["tab", "new", "https://example.com"], False),
        (["tab", "list"], False),
        (["open", "https://example.com"], False),
    ],
)
def test_the_agent_switching_tabs_is_read_from_its_commands(args, switches):
    """A tab opening or closing reaches the bridge on its own; a switch does not."""
    assert wrapper.switches_tab(wrapper.expand(wrapper.parse(args))) is switches


def test_a_switch_the_agent_marked_has_the_tabs_read(state, monkeypatch):
    """Chrome says nothing of a tab coming to the front, so the mark is what
    tells the bridge; each mark is read once."""
    sleeps = []

    def sleep(seconds):
        sleeps.append(seconds)
        if len(sleeps) == 3:
            raise StopIteration

    monkeypatch.setattr(tabs.time, "sleep", sleep)
    changed = threading.Event()
    tabs.note_switch()
    with pytest.raises(StopIteration):
        tabs._switches(changed)
    assert changed.is_set()
    assert not protocol.state_file(tabs._SWITCHED_FILE).exists()


@pytest.mark.parametrize("why", ["no browser", "a command runs", "a navigation runs"])
def test_a_page_is_left_as_it_is_for_now(own_runs, monkeypatch, why):
    if why == "no browser":
        monkeypatch.setattr(care.Look, "browser_up", lambda self: False)
        monkeypatch.setattr(daemon, "listening", _listening(False))
    elif why == "a command runs":
        monkeypatch.setattr(care.Look, "busy", lambda self: True)
    with hold.navigating() if why == "a navigation runs" else contextlib.nullcontext():
        assert fit.fit("a", 700, 900) is None
    assert own_runs == []


def test_a_fitted_page_is_never_shrunk_by_its_frames():
    fitted = Launch("", "retina", page_width=1920, page_height=1600)
    env = fitted._browser_env()
    assert (env["AGENT_BROWSER_STREAM_MAX_WIDTH"], env["AGENT_BROWSER_STREAM_MAX_HEIGHT"]) == ("3840", "3200")
    # A browser from before fitting keeps the frames it started with.
    env = Launch("", "retina")._browser_env()
    assert env["AGENT_BROWSER_STREAM_MAX_WIDTH"] == str(protocol.STREAM_QUALITIES["retina"].width)


@pytest.mark.parametrize(
    ("typed", "goes"),
    [
        ("example.com", "https://example.com"),
        ("news.bbc.co.uk/a?b=1", "https://news.bbc.co.uk/a?b=1"),
        ("https://example.com/x y", "https://example.com/x%20y"),
        ("localhost:3000", "http://localhost:3000"),
        ("[::1]:9000/", "http://[::1]:9000/"),
        ("intranet:8080", "http://intranet:8080"),
        ("192.168.1.5:8080", "http://192.168.1.5:8080"),
        ("myapp.localhost:5173", "http://myapp.localhost:5173"),
        ("printer.local:8080/admin", "http://printer.local:8080/admin"),
        ("printer.local", "http://printer.local"),
        ("app.internal", "http://app.internal"),
        ("local", protocol.SEARCH_URL + "local"),
        ("foo.dev", "https://foo.dev"),
        ("apple earnings", protocol.SEARCH_URL + "apple+earnings"),
        ("aapl", protocol.SEARCH_URL + "aapl"),
        ("v1.2", protocol.SEARCH_URL + "v1.2"),
        ("report.pdf", protocol.SEARCH_URL + "report.pdf"),
        ("300.1.1.1", protocol.SEARCH_URL + "300.1.1.1"),
        ("?example.com", protocol.SEARCH_URL + "example.com"),
        ("bücher.de", "https://bücher.de"),
        ("例子.中国/a", "https://例子.中国/a"),
        ("example.com/?u=https://x.org", "https://example.com/?u=https://x.org"),
        ("what is https://example.com", protocol.SEARCH_URL + "what+is+https%3A%2F%2Fexample.com"),
        ("file:///etc/passwd", None),
        ("javascript:alert(1)", None),
        ("   ", None),
    ],
)
def test_typed_text_goes_where_a_browser_s_address_bar_takes_it(typed, goes):
    assert protocol.typed_address(typed) == goes


def test_a_search_for_the_longest_text_typed_still_opens():
    searched = protocol.typed_address("中" * protocol.MAX_ADDRESS_LENGTH)
    assert searched is not None
    assert protocol.page_address(searched) == searched


def test_every_top_level_domain_is_one_whole_label():
    """IANA's names in another script are ``xn--`` labels, which a wrap at their
    hyphens would cut in two and leave out of the table."""
    from harness.core.sandbox.browser_runtime.tlds import TLDS

    for tld in TLDS:
        assert re.fullmatch(r"[a-z0-9]+|xn--[a-z0-9]+(-[a-z0-9]+)*", tld), tld
        if tld.startswith("xn--"):
            tld[4:].encode().decode("punycode")
    assert {"xn--6qq986b3xl", "xn--eckvdtc9d", "xn--rovu88b", "xn--unup4y"} <= TLDS


@pytest.mark.parametrize(
    ("typed", "goes"),
    [
        ("例子.不存在", protocol.SEARCH_URL + "%E4%BE%8B%E5%AD%90.%E4%B8%8D%E5%AD%98%E5%9C%A8"),
        ("foo.xn", protocol.SEARCH_URL + "foo.xn"),
        ("例子.我爱你", "https://例子.我爱你"),
    ],
)
def test_a_name_in_another_script_names_a_site_only_under_a_real_domain(typed, goes):
    assert protocol.typed_address(typed) == goes


def test_a_browser_on_a_screen_of_its_own_runs_headed_off_the_desktop(state, monkeypatch):
    """Headless Chrome names itself in its user agent, which sign-in pages
    refuse, so it runs headed on a screen the engine starts, never on a
    desktop the machine has, and closes when unused as a headless one does."""
    monkeypatch.setenv("DISPLAY", ":0")
    monkeypatch.setenv("WAYLAND_DISPLAY", "wayland-0")
    monkeypatch.setenv("XAUTHORITY", "/home/person/.Xauthority")
    h = host.current()
    screen = Launch("", "retina", screen=True).engine_env(os.environ, h)
    assert screen["AGENT_BROWSER_HEADED"] == "1"
    assert screen["AGENT_BROWSER_IDLE_TIMEOUT_MS"] == "1200000"
    assert "--force-device-scale-factor=2" in screen["AGENT_BROWSER_ARGS"].split("\n")
    assert not {"DISPLAY", "WAYLAND_DISPLAY", "XAUTHORITY"} & screen.keys()
    window_env = Launch("", "standard", window=True).engine_env(os.environ, h)
    assert window_env["DISPLAY"] == ":0"


def test_a_browser_on_a_screen_of_its_own_drops_links_for_apps(state, monkeypatch):
    """Headed Chrome asks before handing an app's link to the desktop, in a
    dialog no one on a screen of its own sees that holds every click on the
    page; told it handles every scheme itself, it drops the link instead."""
    monkeypatch.setenv("PATH", "/usr/bin:/bin")
    h = host.current()
    env = Launch("", "retina", screen=True).engine_env(os.environ, h)
    first, rest = env["PATH"].split(os.pathsep, 1)
    assert (first, rest) == (str(launch.APP_LINKS), "/usr/bin:/bin")
    # Shipped executable, to where the runtime's own copy looks for it.
    shipped = {local: (rel, mode) for local, rel, mode in _internal_package_uploads(Path("src"))}
    assert shipped[launch.APP_LINKS / "xdg-settings"] == (
        Path(protocol.PACKAGE_NAME, "app_links", "xdg-settings"), 0o755,
    )

    def ask(*args: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["env", "-u", "BROWSER", "xdg-settings", *args],
            env={**os.environ, "PATH": env["PATH"]}, capture_output=True, text=True,
        )

    # How Chrome asks whether it is the scheme's default handler.
    answer = ask("check", "default-url-scheme-handler", "snssdk1128", "chrome.desktop")
    assert answer.returncode == 0 and answer.stdout.startswith("yes")
    assert ask("check", "default-web-browser", "chrome.desktop").returncode != 0
    assert ask("get", "default-url-scheme-handler", "snssdk1128").returncode != 0
    # A window on the person's own screen shows the dialog to them.
    window_env = Launch("", "standard", window=True).engine_env(os.environ, h)
    assert window_env["PATH"] == "/usr/bin:/bin"


@pytest.mark.parametrize(
    ("platform", "xvfb", "shown", "screen"),
    [
        ("linux", "/usr/bin/Xvfb", False, True),
        ("linux", None, False, False),
        ("darwin", "/opt/X11/bin/Xvfb", False, False),
        # A window is headed already, on the person's own screen.
        ("linux", "/usr/bin/Xvfb", True, False),
    ],
)
def test_a_browser_starts_on_a_screen_of_its_own_where_one_can_run(state, monkeypatch, platform, xvfb, shown, screen):
    monkeypatch.setattr(window.sys, "platform", platform)
    monkeypatch.setattr(window.shutil, "which", lambda name: xvfb if name == "Xvfb" else None)
    monkeypatch.setattr(window, "chosen", lambda: shown)
    monkeypatch.setattr(gate.screen, "ensure", lambda w, h: ":9")
    assert _check("act").screen is screen


def test_an_open_browser_keeps_whether_it_runs_on_a_screen_of_its_own(state, monkeypatch):
    """A browser from before the screen keeps running headless until it closes."""
    monkeypatch.setattr(window, "on_own_screen", lambda: False)
    assert not _check("act").screen
    monkeypatch.setattr(window, "on_own_screen", lambda: True)
    monkeypatch.setattr(gate.daemon, "listening", lambda port: True)
    assert not _check("act").screen


def test_only_a_screen_whose_daemon_died_is_ended(tmp_path, monkeypatch):
    """The daemon ends its screen only when it exits on its own; one killed
    outright leaves it holding memory with no browser to draw."""
    monkeypatch.setattr(care, "_GONE_S", 0)
    processes = tmp_path / "processes"
    _read_proc(monkeypatch, processes)
    left = tmp_path / f"{protocol.ENGINE_SCREEN_AUTH_PREFIX}left"
    left.write_text("cookie")
    kept = tmp_path / f"{protocol.ENGINE_SCREEN_AUTH_PREFIX}kept"
    kept.write_text("cookie")
    _fake_proc(processes, 1, 0, ["/sbin/init"], exe="/sbin/init")
    _fake_proc(processes, 2, 1, [protocol.ENGINE_BIN], exe=protocol.ENGINE_BIN)
    _fake_proc(processes, 30, 1, ["Xvfb", "-displayfd", "13", "-auth", str(left)])
    _fake_proc(processes, 31, 2, ["Xvfb", "-displayfd", "13", "-auth", str(kept)])
    # Someone else's screen, not the engine's.
    _fake_proc(processes, 32, 1, ["Xvfb", ":99", "-auth", str(tmp_path / "Xauthority")])
    killed = []
    monkeypatch.setattr(care.os, "kill", lambda pid, sig: killed.append(pid))
    care.tend(False)
    assert killed == [30]
    assert not left.exists()
    assert kept.exists()


def test_a_tab_opening_or_closing_moves_the_stream():
    pages = {"T1"}
    opened = {"method": "Target.targetCreated", "params": {"targetInfo": {"targetId": "T2", "type": "page"}}}
    worker = {"method": "Target.targetCreated", "params": {"targetInfo": {"targetId": "W1", "type": "service_worker"}}}
    assert tabs.changes_tabs(opened, pages)
    assert not tabs.changes_tabs(worker, pages)
    prerender = {"targetId": "P1", "type": "page", "subtype": "prerender"}
    assert not tabs.changes_tabs({"method": "Target.targetCreated", "params": {"targetInfo": prerender}}, pages)
    assert pages == {"T1", "T2"}
    assert tabs.changes_tabs({"method": "Target.targetDestroyed", "params": {"targetId": "T2"}}, pages)
    assert not tabs.changes_tabs({"method": "Target.targetDestroyed", "params": {"targetId": "W1"}}, pages)
    assert not tabs.changes_tabs({"method": "Page.frameNavigated", "params": {}}, pages)
    assert pages == {"T1"}


def test_the_tabs_are_read_only_once_no_command_runs_and_on_a_browser_that_is_up(state, monkeypatch):
    """A command running moves the stream at its end, but may end before the
    engine has seen the tab; and a command on a browser that is not up would
    start one."""
    ran = []
    launch.write(_STANDARD)
    monkeypatch.setattr(Launch, "run", lambda self, h, *args, timeout: ran.append(args) or "")
    monkeypatch.setattr(care.Look, "busy", lambda self: True)
    monkeypatch.setattr(care.Look, "live", lambda self: True)
    # False, not None: a busy computer waits for its command, without a limit.
    assert tabs._read_tabs() is False
    monkeypatch.setattr(care.Look, "busy", lambda self: False)
    monkeypatch.setattr(care.Look, "live", lambda self: False)
    assert tabs._read_tabs()
    assert ran == []
    monkeypatch.setattr(care.Look, "live", lambda self: True)
    # A person's navigation or tab action still running is waited out, as a
    # command is: one landing mid-read would leave the engine on a stale tab.
    with hold.navigating():
        assert tabs._read_tabs() is False
    assert ran == []
    assert tabs._read_tabs()
    assert ran == [tabs._TAB_LIST]

    def fails(self, h, *args, timeout):
        raise subprocess.TimeoutExpired(args, timeout)

    monkeypatch.setattr(Launch, "run", fails)
    assert tabs._read_tabs() is None
    # The engine answering with a failure, which run() reads as None.
    monkeypatch.setattr(Launch, "run", lambda self, h, *args, timeout: None)
    assert tabs._read_tabs() is None


def test_a_tab_read_that_fails_is_tried_again_a_few_times_and_one_that_waits_until_it_can(monkeypatch):
    """A failed read leaves the stream on the old tab, so it is tried again;
    but each try holds the agent's next command, so not for ever."""

    class Once(threading.Event):
        """One change, then the tabs keep still: a settle wait times out."""

        waited = False

        def wait(self, timeout=None):
            if timeout is not None:
                return False
            if self.waited:
                raise StopIteration
            self.waited = True
            return True

    def follow(results):
        reads = iter(results)
        calls = []
        monkeypatch.setattr(tabs, "_read_tabs", lambda: calls.append(1) or next(reads))
        with pytest.raises(StopIteration):
            tabs._follow(Once())
        return len(calls)

    monkeypatch.setattr(tabs.time, "sleep", lambda s: None)
    assert follow([None] * 10) == tabs._READ_TRIES
    assert follow([None, True]) == 2
    assert follow([False] * 5 + [True]) == 6


def test_the_tabs_are_read_once_they_have_kept_still_for_the_settle_window(monkeypatch):
    """A tab opening just before the read would be read before the engine had
    it, so each change starts the window again."""
    waits = []

    class Burst(threading.Event):
        def wait(self, timeout=None):
            waits.append(timeout)
            if timeout is None:
                if len(waits) > 1:
                    raise StopIteration
                return True
            # Two more changes inside the window, then still.
            return len(waits) <= 3

    reads = []
    monkeypatch.setattr(tabs, "_read_tabs", lambda: reads.append(len(waits)) or True)
    with pytest.raises(StopIteration):
        tabs._follow(Burst())
    assert waits[:4] == [None, tabs._SETTLE_S, tabs._SETTLE_S, tabs._SETTLE_S]
    assert reads == [4]


def test_tabs_that_never_keep_still_are_read_once_the_settle_window_s_longest_has_passed(monkeypatch):
    """A page that opens or closes a tab inside every window would otherwise
    keep the view on the old tab for as long as it went on."""
    clock = [0.0]
    monkeypatch.setattr(tabs.time, "monotonic", lambda: clock[0])
    waits = []

    class Endless(threading.Event):
        def wait(self, timeout=None):
            waits.append(timeout)
            if timeout is None:
                if len(waits) > 1:
                    raise StopIteration
                return True
            # Far past the longest window: the read never came.
            assert len(waits) < 100
            clock[0] += timeout
            return True

    reads = []
    monkeypatch.setattr(tabs, "_read_tabs", lambda: reads.append(clock[0]) or True)
    with pytest.raises(StopIteration):
        tabs._follow(Endless())
    assert len(reads) == 1
    assert tabs._SETTLE_MAX_S <= reads[0] < tabs._SETTLE_MAX_S + tabs._SETTLE_S


_HEADED = Launch("", "standard", screen=True, display=":7")
_DEVTOOLS = "ws://127.0.0.1:41234/devtools/browser/abc"


def _engine_lists(monkeypatch, active: str, *targets: str) -> list[tuple[str, ...]]:
    """The engine's commands, its tab list naming *targets* as t1, t2, … with
    *active* the one its commands act on."""
    listed = [
        {"tabId": f"t{n}", "targetId": target, "type": "page", "active": target == active}
        for n, target in enumerate(targets, 1)
    ]
    ran: list[tuple[str, ...]] = []

    def run(self, h, *args, timeout):
        ran.append(args)
        return json.dumps({"data": {"tabs": listed}}) if args == tabs._TAB_LIST else ""

    monkeypatch.setattr(Launch, "run", run)
    return ran


def test_the_engine_moves_to_the_tab_chrome_shows(monkeypatch):
    """A headed Chrome paints only the tab it shows. The engine takes a
    background tab a person's ctrl-click opened, and falls to the next in its
    own list when a window closes, so it would stream a picture that no longer
    changes and a navigation would land on a tab no one sees."""
    ran = _engine_lists(monkeypatch, "T3", "T1", "T2", "T3")
    looks = {"T1": (True, True), "T2": (False, False), "T3": (False, False)}
    monkeypatch.setattr(tabs, "look", lambda address, target: looks[target])
    assert tabs.align(_HEADED, host.current(), _DEVTOOLS, 1) == tabs.Aligned("T1")
    assert ran == [tabs._TAB_LIST, ("tab", "t1")]


def test_the_engine_stays_on_a_tab_chrome_shows(monkeypatch):
    looks = {"T1": (True, False), "T2": (True, True), "T3": None, "T4": (False, False)}
    monkeypatch.setattr(tabs, "look", lambda address, target: looks[target])

    def pick(active: str | None) -> str | None:
        return tabs.shown_tab(_DEVTOOLS, list(looks), active)

    # The shown tab of the window with focus, wherever the engine is.
    assert pick("T4") == "T2"
    assert pick(None) == "T2"
    # A page that says it has focus beside the real one leaves the engine where
    # it is, unless it is on one of the two.
    looks["T4"] = (True, True)
    assert pick("T1") is None
    assert pick("T4") == "T4"
    # No window with focus: the one tab shown, or none when each window shows one.
    looks.update(T2=(True, False), T4=(False, False))
    assert pick("T1") == "T1"
    assert pick("T4") is None
    looks["T2"] = (False, False)
    assert pick("T4") == "T1"
    # A tab that does not answer, its renderer gone or a dialog up, is not shown.
    looks["T1"] = None
    assert pick("T4") is None


def test_a_browser_that_paints_every_tab_only_has_its_tabs_read(monkeypatch):
    """Its engine stays where it is, whatever the tabs say; a headless Chrome
    says every tab is shown, so the engine's is the one the person sees."""
    ran = _engine_lists(monkeypatch, "T2", "T1", "T2")
    monkeypatch.setattr(tabs, "look", lambda address, target: (True, True))
    assert tabs.align(_STANDARD, host.current(), _DEVTOOLS, 1) == tabs.Aligned("T2")
    assert ran == [tabs._TAB_LIST]
    assert not tabs.shows_tabs_apart(_STANDARD)


_IN_APP = Launch("", "standard", attach=_DEVTOOLS)


def test_the_engine_follows_the_tab_the_desktop_app_shows(monkeypatch):
    """Every tab of the app's paints, so no page can say it is the one shown;
    the app draws only its front tab, which its gate names. An app too old to
    show the tab the engine brings to the front names none, and the engine
    stays where the agent put it."""
    ran = _engine_lists(monkeypatch, "T2", "T1", "T2")
    monkeypatch.setattr(tabs, "look", lambda address, target: pytest.fail("a page asked"))
    front: dict[str, str | None] = {"tab": "T1"}
    monkeypatch.setattr(desktop_host, "front_tab", lambda url: front["tab"])
    assert tabs.shows_tabs_apart(_IN_APP)
    assert tabs.align(_IN_APP, host.current(), _DEVTOOLS, 1) == tabs.Aligned("T1")
    assert ran == [tabs._TAB_LIST, ("tab", "t1")]
    ran.clear()
    front["tab"] = None
    assert tabs.align(_IN_APP, host.current(), _DEVTOOLS, 1) == tabs.Aligned(None)
    assert ran == [tabs._TAB_LIST]


@pytest.mark.parametrize("record", [_STANDARD, _HEADED], ids=["headless", "headed"])
def test_a_tab_the_person_asks_to_see_is_the_engine_s_wherever_chrome_paints(monkeypatch, record):
    """On a headless Chrome the engine's tab is what the person sees, so a
    switch from the tab row that only fronted Chrome's would show nothing."""
    ran = _engine_lists(monkeypatch, "T2", "T1", "T2")
    monkeypatch.setattr(tabs, "look", lambda address, target: (True, True))
    assert tabs.align(record, host.current(), _DEVTOOLS, 1, "T1") == tabs.Aligned("T1")
    assert ran == [tabs._TAB_LIST, ("tab", "t1")]
    # One closed meanwhile is not followed.
    ran.clear()
    assert tabs.align(record, host.current(), _DEVTOOLS, 1, "T9") == tabs.Aligned("T2")


def test_the_person_s_navigation_lands_on_the_tab_they_see(engine_runs, monkeypatch):
    """The tab follow runs at a tab opening or closing; a navigation moves the
    engine too, for a front tab that changed without one."""
    launch.write(_HEADED)
    hold.control("a", "take")
    order: list[object] = []
    monkeypatch.setattr(tabs, "devtools_address", lambda seen: _DEVTOOLS)
    monkeypatch.setattr(tabs, "align", lambda record, h, address, timeout, wanted=None: order.append(("align", address, timeout)) or tabs.Aligned(None))
    monkeypatch.setattr(machine.subprocess, "run", lambda argv, **kw: order.append(argv[1:]) or subprocess.CompletedProcess(argv, 0))
    assert machine.navigate("a", "open", "example.com") == {"done": True}
    assert order == [("align", _DEVTOOLS, machine._ALIGN_WAIT_S), ["open", "https://example.com"]]

    def fails(record, h, address, timeout, wanted=None):
        raise subprocess.TimeoutExpired("tab", timeout)

    order.clear()
    monkeypatch.setattr(tabs, "align", fails)
    assert machine.navigate("a", "open", "example.com") == {"done": True}
    assert order == [["open", "https://example.com"]]


@pytest.mark.parametrize(
    ("before", "here", "back_closes"),
    [
        # Opened straight on the result, or through the search engine's redirect.
        ([], "https://www.rednote.com/", True),
        (["https://www.bing.com/ck/a?u=x", "https://bing.com/search?q=x&rdr=1"], "https://www.rednote.com/", True),
        (["about:blank", "https://www.bing.com/ck/a?u=x"], "https://www.rednote.com/", True),
        # The person went on within the result's site: Back goes back there.
        (["https://www.bing.com/ck/a?u=x", "https://www.rednote.com/"], "https://www.rednote.com/x", False),
        # A page that opened one of its own in a tab, where the person went on.
        (["https://www.bing.com/maps"], "https://www.bing.com/maps?q=y", False),
    ],
)
def test_back_closes_a_tab_a_link_opened_while_it_has_been_only_through_the_opener_s_site(before, here, back_closes):
    """A step back to the redirect only sends the tab on to the same page again."""
    assert tabs.came_from(before, here, "https://www.bing.com/search?q=x") is back_closes


def test_too_many_tabs_close_the_ones_shown_least_lately_keeping_the_shown_tab_and_its_opener():
    open_pages = {target: {"openerId": "S"} if target == "R" else {} for target in "ABCSR"}
    last_seen = {"A": 5.0, "B": 1.0, "C": 3.0, "S": 0.0, "R": 9.0}
    # R is shown and S opened it, so B and C go though S was seen first.
    assert tabs.to_close(open_pages, "R", last_seen, 3) == ["B", "C"]
    assert tabs.to_close(open_pages, "R", last_seen, 5) == []
    # Which tab is shown unknown, any could be it.
    assert tabs.to_close(open_pages, None, last_seen, 3) == []


def test_tabs_past_the_limit_close_the_ones_the_person_saw_least_lately(state, monkeypatch):
    """A person's switch from the panel runs in a command of its own and Chrome
    says nothing of it, so it is noted where the bridge reads it. Only the
    closes that happened are counted for the live view."""
    closed: list[str] = []
    monkeypatch.setattr(tabs, "MAX_TABS", 2)
    monkeypatch.setattr(tabs, "_closed_for_room", 0)
    open_pages = {t: {} for t in ("A", "B", "C", "D")}
    monkeypatch.setattr(tabs, "pages", lambda address: dict(open_pages))
    monkeypatch.setattr(tabs, "close", lambda address, target: closed.append(target) or target != "C")
    tabs.make_room(_DEVTOOLS, "B")
    # All but B first seen together, in the order they opened.
    assert closed == ["A", "C"]
    assert tabs.closed_for_room() == 1
    closed.clear()
    open_pages.update(E={})
    del open_pages["A"]
    tabs.note_shown("C")
    tabs.make_room(_DEVTOOLS, "E")
    # The person was shown C since, so it stays over B and D.
    assert closed == ["B", "D"]


def test_a_tab_with_no_opener_open_goes_back_as_usual(monkeypatch):
    monkeypatch.setattr(tabs, "in_page", lambda *a, **kw: pytest.fail("history read"))
    open_pages = {"R": {"targetId": "R", "openerId": "B"}}
    assert tabs.opener_to_return_to(_DEVTOOLS, "R", open_pages) is None
    assert tabs.opener_to_return_to(_DEVTOOLS, "R", {"R": {"targetId": "R"}}) is None


@pytest.fixture
def chrome_tabs(engine_runs, monkeypatch):
    """A held, headed browser with tabs B, and R that B opened, R shown; what
    the person's tab actions asked of Chrome, and whether the engine was moved."""
    launch.write(_HEADED)
    hold.control("a", "take")
    asked: list[tuple[str, str]] = []
    # The tab Chrome shows: one closed leaves the other shown.
    chrome = {"shown": "R"}
    open_pages = {
        "B": {"targetId": "B", "url": "https://www.bing.com/search?q=x"},
        "R": {"targetId": "R", "url": "https://www.rednote.com/", "openerId": "B"},
    }
    monkeypatch.setattr(tabs, "devtools_address", lambda seen: _DEVTOOLS)
    monkeypatch.setattr(tabs, "pages", lambda address: dict(open_pages))
    monkeypatch.setattr(tabs, "shown_tab", lambda address, targets, active: "R")
    def show(address, target):
        asked.append(("show", target))
        chrome["shown"] = target
        return True

    def close(address, target):
        asked.append(("close", target))
        if chrome["shown"] == target:
            chrome["shown"] = next(t for t in open_pages if t != target)
        return True

    def go(address, target, action, url, timeout):
        asked.append(("go", target, action, url))
        return True

    monkeypatch.setattr(tabs, "show", show)
    monkeypatch.setattr(tabs, "close", close)
    monkeypatch.setattr(tabs, "go", go)
    monkeypatch.setattr(
        tabs, "align", lambda record, h, address, timeout, wanted=None: asked.append(("align", address)) or tabs.Aligned(wanted or chrome["shown"])
    )
    return SimpleNamespace(asked=asked, pages=open_pages, monkeypatch=monkeypatch)


def test_back_on_a_tab_a_result_opened_shows_the_results_and_closes_it(chrome_tabs, engine_runs):
    chrome_tabs.monkeypatch.setattr(tabs, "opener_to_return_to", lambda address, target, pages: "B")
    assert machine.navigate("a", "back") == {"done": True}
    # The opener shown first, so Chrome does not pick another tab to show.
    assert chrome_tabs.asked == [("align", _DEVTOOLS), ("show", "B"), ("close", "R"), ("align", _DEVTOOLS)]
    assert engine_runs == []


def test_a_back_whose_close_fails_shows_the_tab_it_found_again(chrome_tabs, engine_runs):
    """So pressing Back again closes it, rather than going back in the opener."""
    chrome_tabs.monkeypatch.setattr(tabs, "opener_to_return_to", lambda address, target, pages: "B")
    chrome_tabs.monkeypatch.setattr(tabs, "close", lambda address, target: chrome_tabs.asked.append(("close", target)) and False)
    assert machine.navigate("a", "back") == {"done": False, "reason": "failed"}
    assert chrome_tabs.asked == [("align", _DEVTOOLS), ("show", "B"), ("close", "R"), ("show", "R"), ("align", _DEVTOOLS)]
    assert json.loads(protocol.state_file(tabs._SHOWN_FILE).read_text()).keys() == {"R"}


def test_a_switch_the_engine_missed_is_refused(chrome_tabs, engine_runs):
    """On a headless browser the engine's tab is what the person sees, so Chrome
    showing the tab alone has shown them nothing."""
    chrome_tabs.monkeypatch.setattr(tabs, "align", lambda record, h, address, timeout, wanted=None: None)
    assert machine.act_on_tab("a", "show_tab", "B") == {"done": False, "reason": "failed"}
    chrome_tabs.monkeypatch.setattr(tabs, "align", lambda record, h, address, timeout, wanted=None: tabs.Aligned("R"))
    assert machine.act_on_tab("a", "show_tab", "B") == {"done": False, "reason": "failed"}
    # A close is the person's whatever the engine says after.
    assert machine.act_on_tab("a", "close_tab", "R") == {"done": True}


def test_a_state_directory_that_cannot_be_written_leaves_the_tabs_to_their_action(state, monkeypatch):
    def full(name, text, mode=0o600):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(tabs, "write_state", full)
    tabs.note_shown("A")
    assert set(tabs._note_shown("B", ["A", "B"])) == {"A", "B"}


def test_back_reads_the_tab_shown_from_chrome_and_the_engine_where_chrome_shows_every_tab(monkeypatch):
    """Headless Chrome says every tab is shown, so the engine's tab tells which
    one Back is on; Chrome's own reading wins elsewhere, since the engine may
    not list a tab a page has just opened."""
    monkeypatch.setattr(tabs, "pages", lambda address: {"B": {}, "R": {"openerId": "B"}})
    monkeypatch.setattr(tabs, "opener_to_return_to", lambda address, target, pages: "B" if target == "R" else None)
    monkeypatch.setattr(tabs, "look", lambda address, target: (True, False))
    assert tabs.way_back(_STANDARD, _DEVTOOLS, "R") == tabs.WayBack("R", "B")
    assert tabs.way_back(_STANDARD, _DEVTOOLS, "B") is None
    assert tabs.way_back(_STANDARD, _DEVTOOLS, None) is None
    monkeypatch.setattr(tabs, "look", lambda address, target: (target == "R", target == "R"))
    assert tabs.way_back(_STANDARD, _DEVTOOLS, None) == tabs.WayBack("R", "B")
    # The desktop app names the tab it shows, which the engine may not list yet.
    monkeypatch.setattr(desktop_host, "front_tab", lambda url: "R")
    assert tabs.way_back(_IN_APP, _DEVTOOLS, None) == tabs.WayBack("R", "B")


def test_back_asks_again_only_for_a_tab_the_engine_s_read_could_not_tell(monkeypatch):
    """The read that moved the engine already asked which tab is shown, and
    asking the app again costs a second connection."""
    monkeypatch.setattr(tabs, "pages", lambda address: {"B": {}, "R": {"openerId": "B"}})
    monkeypatch.setattr(tabs, "opener_to_return_to", lambda address, target, pages: "B" if target == "R" else None)
    monkeypatch.setattr(desktop_host, "front_tab", lambda url: pytest.fail("asked again"))
    assert tabs.way_back(_IN_APP, _DEVTOOLS, "R") == tabs.WayBack("R", "B")
    # One closed since is read again.
    monkeypatch.setattr(desktop_host, "front_tab", lambda url: "B")
    assert tabs.way_back(_IN_APP, _DEVTOOLS, "GONE") is None


def test_a_page_is_read_over_the_browser_s_own_address(monkeypatch):
    """The desktop app's gate serves no page an address of its own, so a page
    is read through a session on the browser's connection."""
    sent: list[tuple[str, dict, str | None]] = []

    class _Browser:
        def __init__(self, url, timeout):
            assert url == _DEVTOOLS

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return None

        def call(self, method, params=None, session=None):
            sent.append((method, params or {}, session))
            return {"sessionId": "S1"} if method == "Target.attachToTarget" else {"currentIndex": 0, "entries": [{"url": "u"}]}

    monkeypatch.setattr(devtools, "DevTools", _Browser)
    assert devtools.in_page(_DEVTOOLS, "R", "Page.getNavigationHistory", 1)["currentIndex"] == 0
    assert sent == [("Target.attachToTarget", {"targetId": "R", "flatten": True}, None), ("Page.getNavigationHistory", {}, "S1")]


def test_back_anywhere_else_goes_back_in_the_tab(chrome_tabs, engine_runs):
    chrome_tabs.monkeypatch.setattr(tabs, "opener_to_return_to", lambda address, target, pages: None)
    assert machine.navigate("a", "back") == {"done": True}
    assert chrome_tabs.asked == [("align", _DEVTOOLS), ("go", "R", "back", "")]
    # The engine only reads, which sends the stream's viewers the new address.
    assert [argv[1:] for argv, _ in engine_runs] == [["get", "url"]]


@pytest.mark.parametrize("action", ["open", "reload", "forward"])
def test_the_person_s_navigation_goes_to_the_tab_they_see_and_answers_once_it_commits(chrome_tabs, engine_runs, action):
    """The engine's own command waits for the page to load, holding the toolbar
    loading while the page already draws."""
    assert machine.navigate("a", action, "example.com") == {"done": True}
    url = "https://example.com" if action == "open" else ""
    assert chrome_tabs.asked == [("align", _DEVTOOLS), ("go", "R", action, url)]
    assert [argv[1:] for argv, _ in engine_runs] == [["get", "url"]]


@pytest.mark.parametrize(
    ("went", "answer", "engine"),
    [
        (False, {"done": False, "reason": "failed"}, []),
        (TimeoutError(), {"done": True}, []),
        (tabs.DevToolsError("refused"), {"done": True}, [["open", "https://example.com"]]),
    ],
    ids=["chrome-could-not", "slow-to-commit", "no-devtools"],
)
def test_a_navigation_chrome_could_not_make_fails_and_one_devtools_could_not_ask_goes_to_the_engine(
    chrome_tabs, engine_runs, went, answer, engine
):
    def go(address, target, action, url, timeout):
        if isinstance(went, BaseException):
            raise went
        return went

    chrome_tabs.monkeypatch.setattr(tabs, "go", go)
    assert machine.navigate("a", "open", "example.com") == answer
    assert [argv[1:] for argv, _ in engine_runs] == engine


@pytest.mark.parametrize(
    ("action", "history", "calls", "went"),
    [
        ("open", None, [("Page.navigate", {"url": "https://example.com/"})], True),
        ("reload", None, [("Page.reload", None)], True),
        ("back", {"currentIndex": 1, "entries": [{"id": 7}, {"id": 8}]}, [("Page.getNavigationHistory", None), ("Page.navigateToHistoryEntry", {"entryId": 7})], True),
        # Nothing that way: a press that does nothing, as a browser's own Back is.
        ("forward", {"currentIndex": 1, "entries": [{"id": 7}, {"id": 8}]}, [("Page.getNavigationHistory", None)], True),
        ("back", {"currentIndex": 0, "entries": [{"id": 7}]}, [("Page.getNavigationHistory", None)], True),
    ],
)
def test_a_tab_goes_where_the_person_asked_in_its_own_history(monkeypatch, action, history, calls, went):
    made: list[tuple[str, object]] = []

    @contextlib.contextmanager
    def session(address, target, timeout):
        assert (address, target) == (_DEVTOOLS, "T1")

        def call(method, params=None):
            made.append((method, params))
            return history if method == "Page.getNavigationHistory" else {}

        yield call

    monkeypatch.setattr(tabs, "page_session", session)
    assert tabs.go(_DEVTOOLS, "T1", action, "https://example.com/", 5) is went
    assert made == calls


@contextlib.contextmanager
def _chattering_devtools():
    """A DevTools on loopback that takes the upgrade, answers nothing and sends
    an event every 20 ms, as a tab under a screencast does."""
    import socket as socket_module

    from harness.core.sandbox.browser_runtime.websocket import TEXT, accept_key, frame

    server = socket_module.create_server(("127.0.0.1", 0))
    stop = threading.Event()

    def serve() -> None:
        conn, _ = server.accept()
        with conn:
            head = b""
            while b"\r\n\r\n" not in head:
                head += conn.recv(4096)
            key = next(line.split(b":", 1)[1].strip() for line in head.split(b"\r\n") if line.lower().startswith(b"sec-websocket-key"))
            conn.sendall(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + accept_key(key) + b"\r\n\r\n")
            while not stop.is_set():
                try:
                    conn.sendall(frame(TEXT, json.dumps({"method": "Page.screencastFrame", "params": {}}).encode(), mask=False))
                except OSError:
                    return
                time.sleep(0.02)

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        yield f"ws://127.0.0.1:{server.getsockname()[1]}/devtools/browser/x"
    finally:
        stop.set()
        server.close()
        thread.join(2)


@pytest.mark.enable_socket  # a DevTools on loopback, nothing beyond it
def test_a_devtools_call_ends_at_its_timeout_while_events_keep_coming():
    from harness.core.sandbox.browser_runtime.devtools import DevTools

    with _chattering_devtools() as address, DevTools(address, 0.3) as devtools:
        started = time.monotonic()
        with pytest.raises(TimeoutError):
            devtools.call("Page.navigate", {"url": "https://example.com/"})
        assert time.monotonic() - started < 1.5


@pytest.mark.enable_socket  # a DevTools on loopback, nothing beyond it
def test_a_page_never_attached_is_no_navigation_sent_and_goes_to_the_engine():
    """A timeout before the navigation went is not a slow page: the engine is asked."""
    with _chattering_devtools() as address, pytest.raises(DevToolsError):
        tabs.go(address, "T1", "open", "https://example.com/", 0.3)


def test_a_page_chrome_could_not_open_is_no_navigation(monkeypatch):
    @contextlib.contextmanager
    def session(address, target, timeout):
        yield lambda method, params=None: {"frameId": "F", "errorText": "net::ERR_NAME_NOT_RESOLVED"}

    monkeypatch.setattr(tabs, "page_session", session)
    assert tabs.go(_DEVTOOLS, "T1", "open", "https://nowhere.invalid/", 5) is False


def test_an_address_chrome_downloads_is_where_the_page_went(monkeypatch):
    """Chrome answers a download with an abort, and the page stays where it was."""

    @contextlib.contextmanager
    def session(address, target, timeout):
        yield lambda method, params=None: {"frameId": "F", "errorText": "net::ERR_ABORTED"}

    monkeypatch.setattr(tabs, "page_session", session)
    assert tabs.go(_DEVTOOLS, "T1", "open", "https://example.com/report.pdf", 5) is True


def test_the_person_shows_and_closes_tabs_and_the_engine_follows(chrome_tabs, engine_runs):
    assert machine.act_on_tab("a", "show_tab", "B") == {"done": True}
    assert machine.act_on_tab("a", "close_tab", "R") == {"done": True}
    assert chrome_tabs.asked == [("show", "B"), ("align", _DEVTOOLS), ("close", "R"), ("align", _DEVTOOLS)]
    assert engine_runs == []
    # Noted as the tab the person saw last, for the tabs a new one makes room by closing.
    assert set(json.loads(protocol.state_file(tabs._SHOWN_FILE).read_text())) == {"B"}


def test_no_tab_the_browser_lacks_nor_its_last_is_closed(chrome_tabs):
    """The last tab's close would end the browser, which is the menu's Close."""
    assert machine.act_on_tab("a", "close_tab", "GONE") == {"done": False, "reason": "failed"}
    del chrome_tabs.pages["R"]
    assert machine.act_on_tab("a", "close_tab", "B") == {"done": False, "reason": "failed"}
    assert ("close", "B") not in chrome_tabs.asked


def test_tab_actions_are_the_holder_s_only(chrome_tabs):
    assert machine.act_on_tab("someone-else", "show_tab", "B") == {"done": False, "reason": "not_held"}
    assert chrome_tabs.asked == []


@pytest.fixture
def new_tabs(chrome_tabs):
    """``chrome_tabs`` where a new tab, N, opens in front."""
    chrome_tabs.monkeypatch.setattr(care, "memory_full", lambda: False)

    def new_tab(address):
        chrome_tabs.asked.append(("new",))
        chrome_tabs.pages["N"] = {"targetId": "N", "url": "about:blank"}
        return "N"

    chrome_tabs.monkeypatch.setattr(tabs, "new_tab", new_tab)
    return chrome_tabs


def test_the_person_opens_a_tab_in_front_and_the_engine_follows(new_tabs, engine_runs):
    # Named, so the start page takes the keyboard in that very tab.
    assert machine.open_tab("a") == {"done": True, "tab": "N"}
    assert new_tabs.asked == [("new",), ("show", "N"), ("align", _DEVTOOLS)]
    assert engine_runs == []
    # Shown last, so making room never closes it.
    assert set(json.loads(protocol.state_file(tabs._SHOWN_FILE).read_text())) == {"N"}


def test_a_new_tab_the_engine_has_not_listed_yet_is_looked_for_until_it_is_and_is_the_person_s_either_way(new_tabs, monkeypatch):
    monkeypatch.setattr(machine, "_NEW_TAB_POLL_S", 0)
    found = itertools.chain([tabs.Aligned("R")] * 3, itertools.repeat(tabs.Aligned("N")))
    monkeypatch.setattr(tabs, "align", lambda record, h, address, timeout, wanted=None: next(found))
    assert machine.open_tab("a") == {"done": True, "tab": "N"}
    # Until the time for it runs out, when the tab, open and in front, is still
    # the person's: the engine follows at the next command.
    monkeypatch.setattr(machine, "_NEW_TAB_LISTED_S", 0)
    looks: list[str | None] = []
    monkeypatch.setattr(tabs, "align", lambda record, h, address, timeout, wanted=None: looks.append(wanted) or tabs.Aligned("R"))
    assert machine.open_tab("a") == {"done": True, "tab": "N"}
    assert looks == ["N"]
    monkeypatch.setattr(machine, "_NEW_TAB_LISTED_S", 5)
    # And not past an engine that failed.
    looks.clear()
    monkeypatch.setattr(tabs, "align", lambda record, h, address, timeout, wanted=None: looks.append(wanted) and None)
    assert machine.open_tab("a") == {"done": True, "tab": "N"}
    assert looks == ["N"]


def test_no_tab_opens_without_devtools_or_with_memory_short(new_tabs, monkeypatch):
    monkeypatch.setattr(care, "memory_full", lambda: True)
    assert machine.open_tab("a") == {"done": False, "reason": "failed"}
    monkeypatch.setattr(care, "memory_full", lambda: False)
    monkeypatch.setattr(tabs, "devtools_address", lambda seen: None)
    assert machine.open_tab("a") == {"done": False, "reason": "failed"}
    assert new_tabs.asked == []
    assert machine.open_tab("someone-else") == {"done": False, "reason": "not_held"}


def test_a_new_tab_is_asked_of_the_browser_s_devtools(monkeypatch):
    asked: list[tuple[str, dict]] = []

    class Browser:
        def __init__(self, address, timeout):
            assert address == _DEVTOOLS

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def call(self, method, params=None):
            asked.append((method, params))
            return {"targetId": "N"}

    monkeypatch.setattr(tabs, "DevTools", Browser)
    assert tabs.new_tab(_DEVTOOLS) == "N"
    assert asked == [("Target.createTarget", {"url": "about:blank"})]

    def refused(address, timeout):
        raise OSError

    monkeypatch.setattr(tabs, "DevTools", refused)
    assert tabs.new_tab(_DEVTOOLS) is None


@pytest.mark.parametrize(
    ("argv", "parsed"),
    [
        (["a", "show_tab", "B"], True),
        (["a", "close_tab", "B"], True),
        (["a", "show_tab"], False),
        (["a", "close_tab", "../x"], False),
        (["a", "new_tab"], True),
        (["a", "new_tab", "B"], False),
        (["a", "open", "example.com"], True),
        (["a", "open"], False),
        (["a", "back"], True),
        (["a", "reload", "example.com"], False),
        (["a", "home"], False),
    ],
)
def test_a_navigation_names_what_its_action_takes_and_nothing_else(argv, parsed, monkeypatch):
    ran: list[tuple[str, ...]] = []
    for action in protocol.NAVIGATE_ARGUMENT:
        monkeypatch.setitem(machine._NAVIGATIONS, action, lambda *a: ran.append(a) or {"done": True})
    assert (machine._navigate_command(argv) is not None) is parsed
    assert ran == ([tuple(argv)] if parsed else [])


def test_every_navigation_says_what_it_names_and_has_a_handler():
    assert set(protocol.NAVIGATE_ARGUMENT) == set(get_args(protocol.NavigateAction)) == set(machine._NAVIGATIONS)
    assert set(get_args(protocol.PageAction)) <= set(protocol.NAVIGATE_ARGUMENT)


def test_the_watch_finds_the_browser_s_devtools_in_its_profile(state, tmp_path, monkeypatch):
    profile = tmp_path / f"{protocol.ENGINE_PROFILE_PREFIX}1"
    profile.mkdir()
    browser = system.Process(10, 2, os.getuid(), [protocol.CHROME_BIN, f"--user-data-dir={profile}"])
    monkeypatch.setattr(care.Look, "live", lambda self: True)
    monkeypatch.setattr(care.Look, "browsers", lambda self, kept_only=False: [browser])
    seen = care.look()
    assert tabs.devtools_address(seen) is None
    (profile / "DevToolsActivePort").write_text("41234\n/devtools/browser/abc\n")
    assert tabs.devtools_address(seen) == "ws://127.0.0.1:41234/devtools/browser/abc"
    monkeypatch.setattr(care.Look, "live", lambda self: False)
    assert tabs.devtools_address(seen) is None


# The desktop app hosting the browser on a person's own Mac (``desktop_host``).

_APP_PID = 4242
_GATE_PORT = 47001
_GATE_TOKEN = "T" * 43
#: Saves made a second apart, as the server's revisions count nanoseconds.
_SAVE_1, _SAVE_2, _SAVE_3 = (f"{1_800_000_000_000_000_000 + n * 1_000_000_000:020x}" for n in range(3))


class _App:
    """The desktop app as the runtime meets it: the record it writes in the
    helper's folder, its gate, the calls made there, its tabs, and each time
    ``open`` was asked to start it. ``chrome`` is the Mac's own Chrome."""

    def __init__(self, helper: Path, app: str, chrome: Path) -> None:
        self.helper = helper
        self.app = app
        self.chrome = chrome
        self.listening: set[int] = set()
        self.calls: list[tuple[str, dict]] = []
        self.opened: list[str] = []
        self.tabs: list[dict] = []
        self.wakes = False
        self.refuses = False
        # Takes the connection and answers nothing in time, as a busy app does.
        self.hangs = False
        # Tabs closed before a close reaches them, and whether a close leaves its tab.
        self.closed_meanwhile: set[str] = set()
        self.keeps_tabs = False
        # The runs whose gates answer, each by its port and token.
        self.runs: set[tuple[int, str]] = set()
        self.probes = 0
        # The gate's version and the tab the app shows.
        self.version = 2
        self.front: str | None = None

    def up(self, token: str = _GATE_TOKEN, pid: int = _APP_PID, port: int = _GATE_PORT, beside: bool = False) -> str:
        """Record a run of the app, which replaces the last unless it runs
        *beside* it, as an installed app and a dev run do."""
        record = self.helper / "browser-host"
        record.write_text(f"version=1\npid={pid}\nport={port}\ntoken={token}\n")
        # As the app writes it: the person's alone.
        record.chmod(0o600)
        if not beside:
            self.runs.clear()
        self.runs.add((port, token))
        self.listening.add(port)
        return f"ws://127.0.0.1:{port}/devtools/browser/{token}"

    def down(self) -> None:
        (self.helper / "browser-host").unlink(missing_ok=True)
        self.listening.discard(_GATE_PORT)
        self.runs.clear()

    def open(self, app: str) -> None:
        self.opened.append(app)
        if self.wakes:
            self.up()

    def gate(self, url: str, timeout: float):
        # An app that quit answers nothing at its old address, and a run only
        # its own token.
        port, _, token = url.removeprefix("ws://127.0.0.1:").partition("/devtools/browser/")
        if self.refuses or int(port) not in self.listening or (int(port), token) not in self.runs:
            raise DevToolsError("refused")
        if self.hangs:
            raise TimeoutError("timed out")
        app = self

        class _Connection:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return None

            def call(self, method, params=None):
                params = params or {}
                if method == "Browser.getVersion":
                    # Whether the gate answers its token, which asks nothing
                    # of the app and is kept apart from what does.
                    app.probes += 1
                    return {}
                app.calls.append((method, params))
                if method == "Target.getTargets":
                    return {"targetInfos": list(app.tabs)}
                if method == "LangAlpha.status":
                    listed = [{"targetId": tab["targetId"], "active": tab["targetId"] == app.front} for tab in app.tabs]
                    return {"version": app.version, "pid": _APP_PID, "tabs": listed}
                if method == "Target.closeTarget":
                    target = params.get("targetId")
                    gone = target in app.closed_meanwhile
                    if gone or not app.keeps_tabs:
                        app.tabs = [tab for tab in app.tabs if tab.get("targetId") != target]
                    if gone:
                        raise DevToolsError("No target with given id found")
                return {}

        return _Connection()

    def methods(self) -> list[str]:
        return [method for method, _ in self.calls]


@pytest.fixture
def desktop(state, tmp_path, monkeypatch) -> _App:
    """A Mac of the person's own whose helper names the desktop app it runs
    from, with a Chrome of its own and no gate of the app's up until a test
    brings it up."""
    helper = tmp_path / "helper"
    helper.mkdir()
    bundle = tmp_path / "LangAlpha.app"
    bundle.mkdir()
    chrome = tmp_path / "Google Chrome"
    chrome.write_text("#!/bin/sh\n")
    chrome.chmod(0o755)
    monkeypatch.setenv(host.HELPER_DIR_ENV, str(helper))
    monkeypatch.setenv(host.DESKTOP_APP_ENV, str(bundle))
    monkeypatch.setattr(host, "_on_mac", lambda: True)
    monkeypatch.setattr(desktop_host, "_alive", lambda pid: pid == _APP_PID)
    monkeypatch.setattr(desktop_host, "WAKE_WAIT_S", 0.05)
    monkeypatch.setattr(desktop_host, "_POLL_S", 0.01)
    monkeypatch.setattr(system, "memory_pressed", lambda: False)
    _use_host(monkeypatch, own=True, chrome=str(chrome), executable=str(chrome))
    app = _App(helper, str(bundle), chrome)
    monkeypatch.setattr(daemon, "listening", lambda port, wait_s=0.0: port in app.listening)
    monkeypatch.setattr(desktop_host, "_open", app.open)
    monkeypatch.setattr(desktop_host, "DevTools", app.gate)
    return app


def _opened(use: str = "act") -> Launch:
    """The launch a browser that *use* opens gets (``gate._settle``)."""
    h = host.current()
    return gate._chosen(h, gate._app_gate(h, use))


def test_only_a_person_s_own_mac_whose_helper_names_the_app_hosts_the_browser_there(desktop, monkeypatch):
    assert host.current().desktop_app == desktop.app
    monkeypatch.setattr(host, "_on_mac", lambda: False)
    assert host.current().desktop_app is None
    monkeypatch.setattr(host, "_on_mac", lambda: True)
    _use_host(monkeypatch, own=False)
    assert host.current().desktop_app is None
    _use_host(monkeypatch, own=True, chrome=str(desktop.chrome))
    # A helper outside an app bundle names none.
    monkeypatch.delenv(host.DESKTOP_APP_ENV)
    assert host.current().desktop_app is None
    desktop.up()
    assert _opened().attach == ""
    assert desktop.opened == [] and desktop.calls == []


def test_a_mac_whose_app_hosts_the_browser_is_ready_with_no_chrome_while_the_app_answers(desktop, tmp_path, monkeypatch):
    engine = tmp_path / "agent-browser"
    engine.write_text("#!/bin/sh\n")
    engine.chmod(0o755)
    unready = Host(own=True, engine=str(engine), chrome=str(tmp_path / "no-chrome"))
    assert unready.ready()
    # The app's variables alone do not say it hosts anything: a wake found no
    # record lately, and one recorded since does.
    protocol.write_state(host.DESKTOP_WAKE_FAILED, str(time.time()))
    assert not unready.ready()
    assert wrapper._not_ready(unready) == protocol.DESKTOP_APP_MESSAGE
    # Nor does the record of an app that crashed, which it leaves behind.
    desktop.up(pid=7)
    assert not unready.ready()
    desktop.up()
    assert unready.ready()
    # Without the app, a Chrome is still what the browser needs.
    monkeypatch.delenv(host.DESKTOP_APP_ENV)
    assert not unready.ready()
    assert wrapper._not_ready(unready) == protocol.NO_CHROME_MESSAGE


@pytest.mark.parametrize("app", ["answers", "failed", "none"])
def test_an_install_that_finds_no_chrome_is_done_where_the_app_hosts_the_browser(desktop, monkeypatch, app):
    monkeypatch.setattr(protocol.toolset_runtime("converge"), "platform_name", lambda: "darwin-arm64")
    monkeypatch.setattr(install, "_engine", lambda release: "/opt/engine")
    monkeypatch.setattr(install, "find_chrome", lambda: None)
    monkeypatch.setattr(install, "_ports", lambda seen, before: (21001, 21002, 21003))
    monkeypatch.setattr(install, "_drop_older_engines", lambda engine: None)
    monkeypatch.setattr(host, "record", lambda recorded: None)
    if app == "none":
        monkeypatch.delenv(host.DESKTOP_APP_ENV)
    if app == "failed":
        # The tab then offers Chrome: the app did not come up when asked.
        protocol.write_state(host.DESKTOP_WAKE_FAILED, str(time.time()))
    answer = install._install(False)
    done = app == "answers"
    assert answer == {"done": done, "reason": None if done else "no_chrome", "chrome": None}


def test_the_app_s_gate_is_found_only_while_the_app_runs_and_the_gate_listens(desktop):
    assert desktop_host.found() is None
    url = desktop.up()
    assert desktop_host.found() == url and desktop_host.serves(url)
    desktop.listening.clear()
    assert desktop_host.found() is None and not desktop_host.serves(url)
    desktop.up(pid=7)
    assert desktop_host.found() is None


def test_a_gate_whose_record_went_with_a_pairing_still_serves_while_it_answers(desktop):
    url = desktop.up()
    # A pairing made since the app started removes the folder's files, and the
    # app writes its record again only later, while its tabs run on.
    (desktop.helper / "browser-host").unlink()
    assert desktop_host.found() is None
    assert desktop_host.serves(url)
    desktop.refuses = True
    assert not desktop_host.serves(url)
    # A record that stands is the answer, whatever an old address would say.
    desktop.refuses = False
    desktop.up(token="b" * 43)
    assert not desktop_host.serves(url)


def test_a_record_whose_pid_and_port_others_took_names_no_gate_and_the_app_is_woken(desktop):
    """A crashed app leaves its record, and its pid and port can both be taken
    again; only the gate's token tells it is no gate of the app's."""
    url = desktop.up()
    desktop.runs.clear()
    assert desktop_host.found() is None
    # Nor does a browser attached to the run that left it: none of its tabs is there.
    assert desktop_host.serves(url) is False
    desktop.wakes = True
    assert desktop_host.attachable(desktop.app) == url
    assert desktop.opened == [desktop.app]
    # One that takes the connection and does not answer in time is a busy app's.
    desktop.hangs = True
    assert desktop_host.found() == url


def test_an_app_serves_video_from_a_gate_of_version_3(desktop):
    """It sends the tab it shows as video, which it encodes itself
    (``desktop_video``), and is asked once per run of the app."""
    assert desktop_host.serves_video(desktop.up()) is False
    desktop.version = 3
    url = desktop.up(token="v" * 43)
    # A gate that does not answer yet is asked again.
    desktop.refuses = True
    assert desktop_host.serves_video(url) is False
    desktop.refuses = False
    assert desktop_host.serves_video(url) is True
    asked = desktop.methods().count("LangAlpha.status")
    assert desktop_host.serves_video(url) is True
    assert desktop.methods().count("LangAlpha.status") == asked


def test_a_run_beside_whose_record_won_still_serves_the_tabs_attached_to_it(desktop):
    """An installed app and a dev run may each write their record after a
    pairing; the tabs of the one that lost go on, and close as its own."""
    url = desktop.up()
    desktop.tabs = [_TAB]
    desktop.up(token="U" * 43, port=_GATE_PORT + 1, beside=True)
    assert desktop_host.serves(url) is True
    assert desktop_host.close_tabs(url) and _closed(desktop) == ["A"]
    # One that quit holds none.
    desktop.runs.discard((_GATE_PORT, _GATE_TOKEN))
    assert desktop_host.serves(url) is False


def test_the_app_names_the_tab_it_shows_once_it_shows_the_one_the_engine_brings_forward(desktop):
    url = desktop.up()
    desktop.tabs = [{"targetId": "A", "type": "page"}, {"targetId": "B", "type": "page"}]
    desktop.front = "B"
    assert desktop_host.front_tab(url) == "B"
    desktop.front = None
    assert desktop_host.front_tab(url) is None
    # An older app shows the tab it picks, and the engine is left where it is.
    desktop.front, desktop.version = "B", 1
    assert desktop_host.front_tab(url) is None
    desktop.down()
    assert desktop_host.front_tab(url) is None


def test_the_app_hears_how_many_tabs_were_closed_to_make_room(desktop):
    """Its own view of the tabs watches no stream, which tells everyone else."""
    url = desktop.up()
    desktop_host.note_closed_for_room(url, 2)
    assert desktop.calls == [("LangAlpha.noteClosedForRoom", {"count": 2})]
    desktop.down()
    desktop_host.note_closed_for_room(url, 1)


@pytest.mark.parametrize(
    "record",
    [
        f"version=2\npid={_APP_PID}\nport={_GATE_PORT}\ntoken={_GATE_TOKEN}\n",
        f"version=1\npid={_APP_PID}\nport={_GATE_PORT}\ntoken=short\n",
        f"version=1\npid={_APP_PID}\nport={_GATE_PORT}\ntoken={_GATE_TOKEN[:-1]}/\n",
        f"version=1\npid={_APP_PID}\nport=99999\ntoken={_GATE_TOKEN}\n",
        f"version=1\npid={_APP_PID}\nport=²\ntoken={_GATE_TOKEN}\n",
        f"version=1\npid=x\nport={_GATE_PORT}\ntoken={_GATE_TOKEN}\n",
        f"version=1\npid=9999999999\nport={_GATE_PORT}\ntoken={_GATE_TOKEN}\n",
        f"version=1\nport={_GATE_PORT}\ntoken={_GATE_TOKEN}\n",
        f"version=1\npid={_APP_PID}\nport={_GATE_PORT}\ntoken={_GATE_TOKEN}\n" + "x" * 5000,
    ],
    ids=["version", "short-token", "token-shape", "port-range", "port-digit", "pid", "pid-range", "no-pid", "too-large"],
)
def test_a_record_not_of_the_app_s_shape_names_no_gate(desktop, record):
    desktop.listening.add(_GATE_PORT)
    path = desktop.helper / "browser-host"
    path.write_text(record)
    path.chmod(0o600)
    # Refused as read: what ``found`` probes next, the pid and the port, would
    # also say no for some of these.
    assert desktop_host._record() is None
    assert desktop_host.found() is None


def test_a_record_another_could_have_written_names_no_gate(desktop):
    url = desktop.up()
    record = desktop.helper / "browser-host"
    record.chmod(0o644)
    assert desktop_host.found() is None
    record.chmod(0o600)
    assert desktop_host.found() == url
    # A link to the record is no record, wherever it points.
    elsewhere = desktop.helper / "elsewhere"
    record.rename(elsewhere)
    record.symlink_to(elsewhere)
    assert desktop_host.found() is None


def test_an_attached_browser_runs_the_engine_on_the_gate_it_started_at_and_nothing_of_chrome(desktop):
    url = desktop.up()
    h = host.current()
    inherited = {
        "PATH": "/bin",
        "AGENT_BROWSER_CDP": "9222",
        "AGENT_BROWSER_EXECUTABLE_PATH": "/elsewhere/chrome",
        "AGENT_BROWSER_PROFILE": "/elsewhere/profile",
        "AGENT_BROWSER_ARGS": "--remote-debugging-port=9222",
        "AGENT_BROWSER_HEADED": "1",
        "AGENT_BROWSER_PROXY": "http://elsewhere:1",
    }
    attached = Launch("", "retina", kept=True, page_width=1920, page_height=1600, attach=url)
    env = attached.engine_env(inherited, h)
    assert env["AGENT_BROWSER_CDP"] == url
    for name in (
        "AGENT_BROWSER_EXECUTABLE_PATH",
        "AGENT_BROWSER_PROFILE",
        "AGENT_BROWSER_ARGS",
        "AGENT_BROWSER_HEADED",
        "AGENT_BROWSER_PROXY",
        "AGENT_BROWSER_PROXY_BYPASS",
    ):
        assert name not in env, name
    # The stream as a browser of the engine's own would have it.
    started = dataclasses.replace(attached, attach="").engine_env(inherited, h)
    for name in (
        "AGENT_BROWSER_STREAM_PORT",
        "AGENT_BROWSER_STREAM_QUALITY",
        "AGENT_BROWSER_STREAM_MAX_WIDTH",
        "AGENT_BROWSER_STREAM_MAX_HEIGHT",
        "AGENT_BROWSER_SOCKET_DIR",
    ):
        assert env[name] == started[name], name
    assert env["PATH"] == "/bin"
    # An app started again is not reached by a command on the browser that
    # started in the run before, which handed that run its choices.
    desktop.up(token="U" * 43)
    assert attached.engine_env(inherited, h)["AGENT_BROWSER_CDP"] == url


def test_a_launch_recorded_before_its_gate_was_pinned_reads_as_none(state):
    protocol.write_state("launch", json.dumps({"user_agent": "", "quality": "standard", "attach": True}))
    assert launch.current() is None


def test_a_browser_starting_where_the_app_runs_is_hosted_by_it(desktop):
    _choose(signins=True, revision=_SAVE_1, signins_revision=_SAVE_1)
    url = desktop.up()
    chosen = _opened()
    assert chosen.attach == url and chosen.kept and not chosen.window and not chosen.screen
    assert not chosen.on_kept_profile and not chosen.fits_viewer and chosen.host == "desktop"
    assert desktop.opened == []
    # Handed the computer's choices first; a profile from before any save it
    # knows of is erased.
    assert desktop.calls == [
        ("LangAlpha.eraseSignins", {}),
        ("LangAlpha.setChoices", {"signins": True, "revision": int(_SAVE_1, 16) // 1_000_000}),
    ]


def test_choosing_the_launch_wakes_nothing(desktop):
    desktop.wakes = True
    assert gate._chosen(host.current()).attach == ""
    assert desktop.opened == [] and desktop.calls == []


def test_a_closed_app_is_woken_in_the_background_for_the_browser(desktop):
    desktop.wakes = True
    assert _opened().attach
    assert desktop.opened == [desktop.app]


def test_an_app_that_does_not_wake_leaves_chrome_and_is_not_woken_again_for_ten_minutes(desktop):
    assert _opened().attach == ""
    assert desktop.opened == [desktop.app]
    # Every command would otherwise wait for an app that never answers.
    assert _opened().attach == ""
    assert desktop.opened == [desktop.app]
    protocol.write_state(host.DESKTOP_WAKE_FAILED, str(time.time() - host.DESKTOP_WAKE_RETRY_S - 1))
    desktop.wakes = True
    assert _opened().attach
    assert desktop.opened == [desktop.app, desktop.app]
    assert not protocol.state_file(host.DESKTOP_WAKE_FAILED).exists()


def test_an_app_that_does_not_answer_on_a_mac_with_no_chrome_opens_nothing(desktop):
    desktop.chrome.unlink()
    with pytest.raises(gate.Refused) as refused:
        _opened()
    assert str(refused.value) == protocol.DESKTOP_APP_MESSAGE
    # A close opens nothing, so it needs neither.
    assert _opened("close").attach == ""


def test_an_app_that_runs_is_used_however_lately_a_wake_failed(desktop):
    assert _opened().attach == ""
    url = desktop.up()
    assert _opened().attach == url
    assert desktop.opened == [desktop.app]


def test_a_command_that_only_closes_wakes_nothing(desktop):
    desktop.wakes = True
    assert _opened("close").attach == ""
    assert desktop.opened == []


def test_an_app_that_cannot_take_the_choices_hosts_nothing(desktop):
    """Its tabs could start on sign-ins the person chose not to keep."""
    desktop.up()
    desktop.refuses = True
    assert _opened().attach == ""
    desktop.refuses = False
    assert _opened().attach


def test_a_command_where_the_app_runs_settles_on_it_and_the_status_says_so(desktop, monkeypatch):
    url = desktop.up()
    launched = _check("act")
    assert launched.attach == url and launch.current() == launched
    monkeypatch.setattr(machine, "_browser_up", lambda deadline: True)
    protocol.write_state(protocol.TOKEN_FILE, "t" * 43)
    status = machine.status()
    assert status.host == "desktop"
    assert protocol.Status.read(status.to_wire()).host == "desktop"


def test_the_status_of_a_browser_chrome_runs_says_the_engine_hosts_it(state, monkeypatch):
    monkeypatch.setattr(machine, "_browser_up", lambda deadline: True)
    protocol.write_state(protocol.TOKEN_FILE, "t" * 43)
    launch.write(_STANDARD)
    assert machine.status().host == "engine"
    # A runtime from before the desktop hosted it says nothing; nor is a
    # browser that is not running hosted anywhere.
    assert protocol.Status.read({"installed": True, "running": True, "token": "t" * 43}).host == "engine"
    assert protocol.Status.read({"installed": True, "running": False, "host": "desktop"}).host == "engine"


_ON_SCREEN = Launch("", "standard", screen=True, display=":7")


@pytest.fixture
def watchable(state, monkeypatch):
    """A running browser on the runtime's screen, with the encoder installed:
    everything video needs but the bridge's own record."""
    monkeypatch.setattr(machine, "_browser_up", lambda deadline: True)
    monkeypatch.setattr(video, "encoder_installed", lambda: True)
    token = "t" * 43
    protocol.write_state(protocol.TOKEN_FILE, token)
    launch.write(_ON_SCREEN)
    return token


def test_video_is_offered_only_by_a_bridge_that_recorded_it_for_its_token(watchable):
    """A bridge from before the video runs as long as its browser, and would
    refuse the video a newer runtime's files say the browser can be watched as."""
    assert machine.status().video is False
    protocol.write_state(relay._VIDEO_FILE, relay._mark("another-token"))
    assert machine.status().video is False
    protocol.write_state(relay._VIDEO_FILE, relay._mark(watchable))
    status = machine.status()
    assert status.video is True
    assert protocol.Status.read(status.to_wire()).video is True


def test_a_bridge_serving_video_offers_none_for_a_browser_off_the_runtime_s_screen(watchable):
    protocol.write_state(relay._VIDEO_FILE, relay._mark(watchable))
    launch.write(dataclasses.replace(_ON_SCREEN, display=""))
    assert machine.status().video is False


@pytest.mark.parametrize(
    ("answer", "video"),
    [
        ({"running": True, "video": True}, True),
        ({"running": True}, False),
        ({"running": True, "video": "true"}, False),
        ({"running": True, "video": 1}, False),
        ({"running": False, "video": True}, False),
        # A token not of the bridge's shape opens nothing, video included.
        ({"running": True, "video": True, "token": "short"}, False),
    ],
)
def test_a_status_offers_video_only_for_a_running_browser_that_says_so_exactly(answer, video):
    assert protocol.Status.read({"installed": True, "token": "t" * 43, **answer}).video is video


def test_a_browser_on_the_runtime_s_screen_runs_on_it_in_the_corner(state, monkeypatch):
    """The video reads the page off that screen at the window's place, and the
    screen takes only clients holding its cookie."""
    monkeypatch.setenv("DISPLAY", ":0")
    monkeypatch.setenv("XAUTHORITY", "/home/person/.Xauthority")
    h = host.current()
    env = _ON_SCREEN.engine_env(os.environ, h)
    assert env["DISPLAY"] == ":7"
    assert env["XAUTHORITY"] == screen.auth_file()
    assert "--window-position=0,0" in env["AGENT_BROWSER_ARGS"].split("\n")
    engine_s = dataclasses.replace(_ON_SCREEN, display="").engine_env(os.environ, h)
    assert not {"DISPLAY", "XAUTHORITY"} & engine_s.keys()
    assert "--window-position=0,0" not in engine_s["AGENT_BROWSER_ARGS"].split("\n")


@pytest.mark.parametrize(
    ("launched", "past"),
    [
        (_STANDARD, False),
        (Launch("", "standard", screen=True), False),
        (_ON_SCREEN, True),
        (Launch("", "standard", attach="ws://127.0.0.1:1/gate"), True),
    ],
)
def test_a_page_watched_past_the_engine_is_one_a_person_uses_unseen_by_it(launched, past):
    assert launched.used_past_engine is past


def test_a_browser_starting_on_its_own_screen_gets_one_large_enough_for_its_page(state, monkeypatch):
    monkeypatch.setattr(window, "on_own_screen", lambda: True)
    monkeypatch.setattr(gate, "_page_max", lambda h, scale: (1600, 1000))
    asked = []
    monkeypatch.setattr(screen, "ensure", lambda width, height: asked.append((width, height)) or ":9")
    launched = _check("act")
    assert launched.screen and launched.display == ":9"
    assert asked == [screen.size_for((1600, 1000), launched.stream.scale)]


@pytest.mark.parametrize("ensure", [lambda w, h: None, lambda w, h: (_ for _ in ()).throw(OSError())])
def test_a_screen_that_cannot_start_falls_back_to_headless(state, monkeypatch, ensure):
    monkeypatch.setattr(window, "on_own_screen", lambda: True)
    monkeypatch.setattr(screen, "ensure", ensure)
    launched = _check("act")
    assert not launched.screen and launched.display == ""


def test_failed_display_is_retried_on_environment_change_or_expiry(state, monkeypatch):
    attempts = []
    monkeypatch.setattr(window, "on_own_screen", lambda: True)
    monkeypatch.setattr(screen, "_start", lambda *args: attempts.append(args))
    monkeypatch.setattr(screen, "_environment", lambda: "readonly")
    assert not gate._chosen(Host()).screen
    assert not gate._chosen(Host(), draws=False).screen
    assert not gate._chosen(Host()).screen
    assert len(attempts) == 1
    monkeypatch.setattr(screen, "_environment", lambda: "writable")
    assert not gate._chosen(Host()).screen
    assert len(attempts) == 2
    later = time.time() + 301
    monkeypatch.setattr(screen.time, "time", lambda: later)
    assert not gate._outdated(Launch("", "standard"), Host())
    assert len(attempts) == 3
    monkeypatch.setattr(screen, "_environment", lambda: "third")
    monkeypatch.setattr(screen, "_start", lambda *args: ":12")
    assert gate._chosen(Host()).display == ":12"


def test_a_close_with_no_browser_starts_no_screen(state, monkeypatch):
    """It opens nothing, so nothing would draw on one."""
    monkeypatch.setattr(window, "on_own_screen", lambda: True)
    asked = []
    monkeypatch.setattr(screen, "ensure", lambda width, height: asked.append((width, height)) or ":9")
    assert _check("close").display == ""
    assert asked == []


_TAB = {"targetId": "A", "type": "page"}


def _attached_daemon(state: Path, monkeypatch, url: str, app: _App | None = None) -> Path:
    """The engine's daemon attached to the app's gate *url*, with no Chrome of
    its own, and *app* holding the tab it opened."""
    if app is not None and not app.tabs:
        app.tabs = [_TAB]
    processes = state / "processes"
    _read_proc(monkeypatch, processes)
    _fake_proc(processes, 1, 0, ["/sbin/init"], exe="/sbin/init")
    _fake_proc(processes, 2, 1, [protocol.ENGINE_BIN], exe=protocol.ENGINE_BIN)
    launch.write(Launch("", "standard", attach=url))
    return processes


def test_a_browser_the_app_hosts_is_up_with_no_chrome_of_the_runtime_s(state, desktop, monkeypatch):
    processes = _attached_daemon(state, monkeypatch, desktop.up(), desktop)
    killed = []

    def kill(pid, sig):
        killed.append(pid)
        shutil.rmtree(processes / str(pid))

    monkeypatch.setattr(care.os, "kill", kill)
    desktop.listening.add(host.current().stream_port)
    seen = care.look()
    assert isinstance(seen.browser, care._AppTabs) and seen.browsers() == []
    assert seen.browser_up() and seen.live()
    # Not browserless for having no Chrome, under a command's gate or the bridge's tick.
    assert seen.end_browserless().daemons() and killed == []
    care.tend(True)
    assert killed == [] and launch.current() is not None
    # The app's tabs went with the app.
    desktop.down()
    assert not care.look().browser_up()
    care.look().end_browserless()
    assert killed == [2]
    assert launch.current() is None


def test_an_app_started_again_holds_none_of_the_tabs_the_engine_attached_to(state, desktop, monkeypatch):
    _attached_daemon(state, monkeypatch, desktop.up(), desktop)
    desktop.listening.add(host.current().stream_port)
    assert care.look().browser_up()
    desktop.up(token="U" * 43)
    assert not care.look().browser_up()


def test_closing_a_browser_the_app_hosts_closes_its_tabs_and_ends_the_engine(state, desktop, monkeypatch):
    processes = _attached_daemon(state, monkeypatch, desktop.up(), desktop)
    monkeypatch.setattr(care.os, "kill", lambda pid, sig: shutil.rmtree(processes / str(pid)))
    desktop.listening.add(host.current().stream_port)
    desktop.tabs = [{"targetId": "A", "type": "page"}, {"targetId": "W", "type": "service_worker"}]
    ran = []
    monkeypatch.setattr(Launch, "run", lambda self, h, *args, timeout: ran.append(args) or "")
    seen = care.look().shut(launch.current(), timeout=1)
    # The engine's close only lets go of a browser it did not start.
    assert ran == [("close",)]
    assert _closed(desktop) == ["A"]
    assert seen.daemons() == [] and launch.current() is None


def _closed(app: _App) -> list[str]:
    """The tabs closed through the app's gate, in order."""
    return [params["targetId"] for method, params in app.calls if method == "Target.closeTarget"]


@pytest.mark.parametrize("closing", [True, False], ids=["agent-close", "idle-exit"])
def test_an_engine_that_exits_takes_the_app_s_tabs_with_it_at_the_bridge_s_tick(state, desktop, monkeypatch, closing):
    """However its engine let go, the agent's close or its idle close, a browser
    whose engine is gone is closed, and the tabs it left would keep running."""
    monkeypatch.setattr(care.Look, "engine_gone", _REAL_ENGINE_GONE)
    url = desktop.up()
    processes = _attached_daemon(state, monkeypatch, url, desktop)
    launch.write(dataclasses.replace(launch.current(), closing=closing))
    shutil.rmtree(processes / "2")
    care.tend(False)
    assert _closed(desktop) == ["A"] and launch.current() is None
    # The next browser starts in the app with none of them.
    desktop.calls.clear()
    assert _check("act").attach == url
    assert _closed(desktop) == []


def test_a_close_that_leaves_a_tab_in_the_app_keeps_its_gate_for_the_next_tick(state, desktop, monkeypatch):
    """A tab closed meanwhile stops none of the rest going, and a close that
    leaves one keeps the browser's gate, closing, for the bridge to try again:
    forgotten, nothing would ever close what is left."""
    monkeypatch.setattr(care.Look, "engine_gone", _REAL_ENGINE_GONE)
    url = desktop.up()
    processes = _attached_daemon(state, monkeypatch, url, desktop)
    desktop.tabs = [{"targetId": "A", "type": "page"}, {"targetId": "B", "type": "page"}]
    desktop.closed_meanwhile = {"A"}
    desktop.keeps_tabs = True
    shutil.rmtree(processes / "2")
    care.tend(False)
    assert _closed(desktop) == ["A", "B"]
    kept = launch.current()
    assert kept is not None and kept.attach == url and kept.closing
    assert not care.look().browser_up()
    desktop.keeps_tabs = False
    desktop.calls.clear()
    care.tend(False)
    assert _closed(desktop) == ["B"] and launch.current() is None


def test_a_gate_that_fails_the_close_keeps_the_browser_s_gate_too(state, desktop, monkeypatch):
    monkeypatch.setattr(care.Look, "engine_gone", _REAL_ENGINE_GONE)
    url = desktop.up()
    processes = _attached_daemon(state, monkeypatch, url, desktop)
    shutil.rmtree(processes / "2")
    # Busy: a gate that refused its own token would be no run of the app's.
    desktop.hangs = True
    care.tend(False)
    assert launch.current() is not None and launch.current().closing
    desktop.hangs = False
    care.tend(False)
    assert _closed(desktop) == ["A"] and launch.current() is None


def test_a_gate_with_no_record_that_does_not_answer_in_time_keeps_the_browser_s_gate(state, desktop, monkeypatch):
    """With no record, only the gate says whether the run that holds the tabs
    is gone; one that takes the connection and does not answer in time may be
    that run, busy, so its tabs are closed at a later tick, not forgotten."""
    monkeypatch.setattr(care.Look, "engine_gone", _REAL_ENGINE_GONE)
    url = desktop.up()
    processes = _attached_daemon(state, monkeypatch, url, desktop)
    shutil.rmtree(processes / "2")
    (desktop.helper / "browser-host").unlink()
    desktop.hangs = True
    care.tend(False)
    kept = launch.current()
    assert kept is not None and kept.attach == url and kept.closing
    desktop.hangs = False
    care.tend(False)
    assert _closed(desktop) == ["A"] and launch.current() is None


def test_a_record_a_pairing_removes_as_it_is_read_still_names_the_app_s_gate(desktop, monkeypatch):
    """The record is read once: one gone between two reads would say no tab
    is left, and a close would leave them all open."""
    url = desktop.up()
    reads = iter([desktop_host._record()])
    monkeypatch.setattr(desktop_host, "_record", lambda: next(reads, None))
    assert desktop_host.serves(url)


def test_an_engine_on_a_gate_that_does_not_answer_in_time_is_not_ended_as_browserless(state, desktop, monkeypatch):
    """A gate with no record that takes the connection and does not answer may
    be the run that holds the tabs, busy; one that refuses is gone."""
    url = desktop.up()
    processes = _attached_daemon(state, monkeypatch, url, desktop)
    killed = []

    def kill(pid, sig):
        killed.append(pid)
        shutil.rmtree(processes / str(pid), ignore_errors=True)

    monkeypatch.setattr(care.os, "kill", kill)
    (desktop.helper / "browser-host").unlink()
    desktop.hangs = True
    care.look().end_browserless()
    assert killed == [] and launch.current() is not None
    desktop.hangs = False
    desktop.refuses = True
    care.look().end_browserless()
    assert killed == [2]


def test_a_save_that_moves_the_app_s_tabs_to_another_profile_ends_the_browser_on_the_last(state, desktop, capsys, monkeypatch):
    """The app closes its tabs to switch, and the engine would open the next in
    the profile the save chose, on a launch that still names the last."""
    url = desktop.up()
    assert _hand(capsys, signins=False, signins_revision=_EARLIER, revision=_EARLIER) is True
    processes = _attached_daemon(state, monkeypatch, url, desktop)
    desktop.listening.add(host.current().stream_port)
    monkeypatch.setattr(care.os, "kill", lambda pid, sig: shutil.rmtree(processes / str(pid), ignore_errors=True))
    gate_of = desktop_host.DevTools

    @contextlib.contextmanager
    def switching(url, timeout):
        with gate_of(url, timeout) as connection:
            call = connection.call

            def answer(method, params=None):
                if method == "LangAlpha.setChoices":
                    desktop.tabs = []
                return call(method, params)

            connection.call = answer
            yield connection

    monkeypatch.setattr(desktop_host, "DevTools", switching)
    assert care.look().browser_up() and not launch.current().kept
    assert _hand(capsys) is True
    assert launch.current() is None and care.look().daemons() == []
    assert _check("act").kept


def test_a_save_handed_to_the_app_under_a_command_that_moves_its_tabs_ends_the_browser_on_the_last(state, desktop, capsys, monkeypatch):
    """A save the app could not take when it was made reaches it at the next
    command, which then opens a browser on the save's launch."""
    url = desktop.up()
    assert _hand(capsys, signins=False, signins_revision=_EARLIER, revision=_EARLIER) is True
    processes = _attached_daemon(state, monkeypatch, url, desktop)
    desktop.listening.add(host.current().stream_port)
    monkeypatch.setattr(care.os, "kill", lambda pid, sig: shutil.rmtree(processes / str(pid), ignore_errors=True))
    monkeypatch.setattr(Launch, "run", lambda self, h, *args, timeout: "")
    desktop.hangs = True
    assert _hand(capsys) is False
    desktop.hangs = False
    gate_of = desktop_host.DevTools

    @contextlib.contextmanager
    def switching(url, timeout):
        with gate_of(url, timeout) as connection:
            call = connection.call

            def answer(method, params=None):
                if method == "LangAlpha.setChoices":
                    desktop.tabs = []
                return call(method, params)

            connection.call = answer
            yield connection

    monkeypatch.setattr(desktop_host, "DevTools", switching)
    assert not launch.current().kept
    opened = _check("act")
    assert opened.kept and opened.attach == url
    assert care.look().daemons() == []


def test_a_save_handed_to_the_app_waits_for_a_person_s_navigation(desktop, capsys, monkeypatch):
    """Their navigation would open a tab on the launch of the browser the app
    is closing for the save, which would then outlive it."""
    url = desktop.up()
    launch.write(Launch("", "standard", attach=url))
    locked = []

    def deliver(url, chosen=None):
        with hold.navigating(wait=False) as free:
            locked.append(not free)
        return True

    monkeypatch.setattr(desktop_host, "deliver", deliver)
    assert _hand(capsys) is True
    assert locked == [True]


def test_a_save_goes_to_the_gate_the_open_browser_attached_to_not_the_record_s(desktop, capsys, monkeypatch):
    """Another run of the app may have written its record meanwhile, and would
    take the save while these tabs keep what it turned off."""
    url = desktop.up()
    launch.write(Launch("", "standard", attach=url))
    desktop.up(token="U" * 43, port=_GATE_PORT + 1, beside=True)
    handed = []
    deliver = desktop_host.deliver
    monkeypatch.setattr(desktop_host, "deliver", lambda url, chosen=None: handed.append(url) or deliver(url, chosen))
    assert _hand(capsys, signins_revision=_LATER, revision=_LATER) is True
    assert handed == [url]


def test_a_save_the_app_could_not_take_while_its_browser_is_open_is_handed_again(desktop, capsys, monkeypatch):
    """Its open tabs would keep the sign-ins the save turned off, so the server
    is told it was not taken; with no browser of the app's open, the next
    start hands it over."""
    url = desktop.up()
    launch.write(Launch("", "standard", attach=url))
    desktop.refuses = True
    assert _hand(capsys, signins_revision=_LATER, revision=_LATER) is False
    desktop.refuses = False
    assert _hand(capsys, signins_revision=_LATER, revision=_LATER) is True
    taken = [method for method in desktop.methods() if method.startswith("LangAlpha.")]
    assert taken[-2:] == ["LangAlpha.eraseSignins", "LangAlpha.setChoices"]
    launch.forget()
    desktop.down()
    assert _hand(capsys, signins_revision=_LATEST, revision=_LATEST) is True


def test_a_browser_the_app_has_not_taken_the_choices_for_ends_under_the_navigation_lock(state, desktop, monkeypatch):
    """A person's navigation runs the engine outside the gate, and would start
    a daemon on the launch being ended past the one this ends."""
    url = desktop.up()
    _attached_daemon(state, monkeypatch, url, desktop)
    monkeypatch.setattr(desktop_host, "deliver", lambda url, chosen=None: False)
    desktop.listening.add(host.current().stream_port)
    locked = []

    def shut(self, record, *, timeout):
        with hold.navigating(wait=False) as free:
            locked.append(not free)
        return self

    monkeypatch.setattr(care.Look, "shut", shut)
    _check("act")
    assert locked == [True]


def test_no_command_but_a_close_runs_on_the_app_s_tabs_while_it_has_not_taken_the_choices(state, desktop, monkeypatch):
    """Its tabs may keep sign-ins the person turned off: the browser ends, as an
    erase ends one on Chrome's kept profile, and the command opens another."""
    url = desktop.up()
    processes = _attached_daemon(state, monkeypatch, url, desktop)

    def kill(pid, sig):
        shutil.rmtree(processes / str(pid), ignore_errors=True)

    monkeypatch.setattr(care.os, "kill", kill)
    monkeypatch.setattr(Launch, "run", lambda self, h, *args, timeout: "")
    desktop.listening.add(host.current().stream_port)
    monkeypatch.setattr(desktop_host, "deliver", lambda url, chosen=None: False)
    closed = _check("close")
    assert closed.attach == url and _closed(desktop) == []
    launch.write(dataclasses.replace(closed, closing=False))
    opened = _check("act")
    assert opened.attach == "" and _closed(desktop) == ["A"]


def test_a_page_the_person_holds_is_not_ended_for_choices_the_app_has_not_taken(state, desktop, monkeypatch):
    """Their hold would go with the browser, and the command run past it on
    the next one; the page stays theirs until they hand it back."""
    url = desktop.up()
    _attached_daemon(state, monkeypatch, url, desktop)
    desktop.listening.add(host.current().stream_port)
    monkeypatch.setattr(Launch, "run", lambda self, h, *args, timeout: "")
    monkeypatch.setattr(desktop_host, "deliver", lambda url, chosen=None: False)
    shut = []
    monkeypatch.setattr(care.Look, "shut", lambda self, record, *, timeout: shut.append(record) or self)
    assert machine.control("viewer", "take")
    with pytest.raises(gate.Refused, match="taken control"):
        _check("act")
    assert _check("look").attach == url
    assert shut == [] and hold.holds("viewer") and _closed(desktop) == []


def test_a_reopen_the_app_cannot_open_leaves_the_open_browser_s_tabs(state, desktop, monkeypatch):
    """A refused command leaves the browser as it was."""
    url = desktop.up()
    _attached_daemon(state, monkeypatch, url, desktop)
    desktop.listening.add(host.current().stream_port)
    desktop.chrome.unlink()
    monkeypatch.setattr(desktop_host, "deliver", lambda url, chosen=None: False)
    with pytest.raises(gate.Refused, match=re.escape(protocol.DESKTOP_APP_MESSAGE)):
        _check("reopen")
    assert _closed(desktop) == [] and launch.current().attach == url


def test_a_switch_the_app_took_under_a_command_running_on_its_open_browser_ends_the_browser(state, desktop, monkeypatch, capsys):
    """The switch closed its tabs, and the launch names the profile the app has
    left; a command still running on the browser, not opening its first tab,
    keeps it no longer."""
    url = desktop.up()
    processes = _attached_daemon(state, monkeypatch, url, desktop)
    desktop.listening.add(host.current().stream_port)
    monkeypatch.setattr(care.os, "kill", lambda pid, sig: shutil.rmtree(processes / str(pid), ignore_errors=True))
    monkeypatch.setattr(Launch, "run", lambda self, h, *args, timeout: "")
    _fake_proc(processes, 3, 1, [protocol.ENGINE_BIN, "wait", "5000"], exe=protocol.ENGINE_BIN)
    gate_of = desktop_host.DevTools

    @contextlib.contextmanager
    def switching(url, timeout):
        with gate_of(url, timeout) as connection:
            call = connection.call

            def answer(method, params=None):
                if method == "LangAlpha.setChoices":
                    desktop.tabs = []
                return call(method, params)

            connection.call = answer
            yield connection

    monkeypatch.setattr(desktop_host, "DevTools", switching)
    assert not launch.current().kept
    _choose(signins=True, revision=_SAVE_2, signins_revision=_SAVE_2)
    opened = _check("act")
    assert opened.kept and opened.attach == url
    assert care.look().daemons() == [] and care.look().commands() == []
    # Its tabs went with it, which the agent reads before the command's output.
    assert protocol.SIGNINS_RESTARTED_MESSAGE in capsys.readouterr().err


def test_a_person_s_close_takes_the_app_s_tabs_after_the_engine_has_gone(state, desktop, monkeypatch):
    url = desktop.up()
    processes = _attached_daemon(state, monkeypatch, url, desktop)
    shutil.rmtree(processes / "2")
    ran = []
    monkeypatch.setattr(Launch, "run", lambda self, h, *args, timeout: ran.append(args) or "")
    seen = care.look().shut(launch.current(), timeout=1)
    # No engine to close with, and the tabs go all the same.
    assert ran == [] and _closed(desktop) == ["A"]
    assert seen.daemons() == [] and launch.current() is None


def test_a_browser_opened_while_the_last_one_is_still_closing_inherits_none_of_its_tabs(state, desktop, monkeypatch):
    """The agent's ``close`` then ``open`` at once: the close's engine command
    still runs, so nothing is forgotten yet, and the open starts a browser."""
    monkeypatch.setattr(care.Look, "engine_gone", _REAL_ENGINE_GONE)
    url = desktop.up()
    processes = _attached_daemon(state, monkeypatch, url, desktop)
    launch.write(dataclasses.replace(launch.current(), closing=True))
    shutil.rmtree(processes / "2")
    _fake_proc(processes, 3, 1, [protocol.ENGINE_BIN, "close"], exe=protocol.ENGINE_BIN)
    opened = _check("act")
    assert opened.attach == url and not opened.closing
    assert _closed(desktop) == ["A"]


def test_a_browser_is_not_opened_while_the_app_still_holds_the_last_one_s_tabs(state, desktop, monkeypatch):
    """It would attach to them; a close opens none, and is not held up."""
    monkeypatch.setattr(care.Look, "engine_gone", _REAL_ENGINE_GONE)
    url = desktop.up()
    processes = _attached_daemon(state, monkeypatch, url, desktop)
    launch.write(dataclasses.replace(launch.current(), closing=True))
    shutil.rmtree(processes / "2")
    _fake_proc(processes, 3, 1, [protocol.ENGINE_BIN, "close"], exe=protocol.ENGINE_BIN)
    desktop.keeps_tabs = True
    with pytest.raises(gate.Refused, match=re.escape(protocol.TABS_CLOSING_MESSAGE)):
        _check("act")
    _check("close")
    desktop.keeps_tabs = False
    assert _check("act").attach == url and not launch.current().closing


def test_an_app_with_no_tab_left_holds_no_browser_unless_one_is_starting(state, desktop, monkeypatch):
    """As Chrome closes with its last tab. A command attaching to the gate
    finds none before the engine opens its first, and is left to open it."""
    processes = _attached_daemon(state, monkeypatch, desktop.up(), desktop)
    killed = []

    def kill(pid, sig):
        killed.append(pid)
        shutil.rmtree(processes / str(pid))

    monkeypatch.setattr(care.os, "kill", kill)
    desktop.listening.add(host.current().stream_port)
    desktop.tabs = []
    starting = _fake_proc(processes, 3, 1, [protocol.ENGINE_BIN, "open", "https://example.com"], exe=protocol.ENGINE_BIN)
    seen = care.look()
    assert not seen.browser_up()
    assert seen.end_browserless().daemons() and killed == []
    shutil.rmtree(starting)
    care.look().end_browserless()
    assert killed == [2] and launch.current() is None
    # A gate that cannot say how many it holds is not taken for none.
    _fake_proc(processes, 2, 1, [protocol.ENGINE_BIN], exe=protocol.ENGINE_BIN)
    launch.write(Launch("", "standard", attach=desktop.up()))
    desktop.hangs = True
    assert care.look().browser_up()


def test_a_person_holding_a_page_the_app_shows_keeps_its_engine_from_closing_it(state, desktop, monkeypatch):
    """Their use in the app's own view never reaches the engine, so a renewal
    stands in for it, at most once a minute; a stream viewer's input reaches it."""
    url = desktop.up()
    _attached_daemon(state, monkeypatch, url, desktop)
    desktop.listening.add(host.current().stream_port)
    ran = []
    monkeypatch.setattr(Launch, "run", lambda self, h, *args, timeout: ran.append(args) or "")
    assert machine.control("viewer", "take")
    assert machine.control("viewer", "renew")
    assert ran == [("get", "url")]
    protocol.state_file(machine._ENGINE_KEPT).unlink()
    assert machine.control("viewer", "renew")
    assert ran == [("get", "url")] * 2
    # A Chrome's engine sees the person's input itself.
    protocol.state_file(machine._ENGINE_KEPT).unlink()
    machine.control("viewer", "release")
    launch.write(dataclasses.replace(launch.current(), attach=""))
    monkeypatch.setattr(care.Look, "browser_up", lambda self: True)
    monkeypatch.setattr(care.Look, "live", lambda self: True)
    assert machine.control("viewer", "take")
    assert ran == [("get", "url")] * 2


def test_a_keepalive_the_engine_failed_is_tried_again_at_the_next_renewal(state, desktop, monkeypatch):
    """Not a minute on, by when the engine may have closed the browser as unused."""
    url = desktop.up()
    _attached_daemon(state, monkeypatch, url, desktop)
    desktop.listening.add(host.current().stream_port)
    ran = []
    monkeypatch.setattr(Launch, "run", lambda self, h, *args, timeout: ran.append(args) and None)
    assert machine.control("viewer", "take")
    assert machine.control("viewer", "renew")
    assert ran == [("get", "url")] * 2


def test_a_keepalive_that_found_no_browser_up_is_tried_again_at_the_next_renewal(state, desktop, monkeypatch):
    """No command ran, so none stands in for the person's use."""
    url = desktop.up()
    _attached_daemon(state, monkeypatch, url, desktop)
    desktop.listening.add(host.current().stream_port)
    ran = []
    monkeypatch.setattr(Launch, "run", lambda self, h, *args, timeout: ran.append(args) or "")
    live = care.Look.live
    monkeypatch.setattr(care.Look, "live", lambda self: False)
    assert machine.control("viewer", "take")
    assert ran == []
    monkeypatch.setattr(care.Look, "live", live)
    assert machine.control("viewer", "renew")
    assert ran == [("get", "url")]


def test_a_keepalive_marked_ahead_of_a_clock_set_back_is_none_lately(state):
    """It would hold the next off for as long as the clock went back, and the
    engine close a page the person still holds."""
    protocol.write_state(machine._ENGINE_KEPT, "")
    marked = protocol.state_file(machine._ENGINE_KEPT)
    ahead = time.time() + 3600
    os.utime(marked, (ahead, ahead))
    assert not machine._kept_lately()
    now = time.time()
    os.utime(marked, (now, now))
    assert machine._kept_lately()


def test_a_keepalive_runs_on_the_launch_of_the_browser_it_found_up(state, desktop, monkeypatch):
    """One started since the renewal began has replaced the launch it read."""
    url = desktop.up()
    _attached_daemon(state, monkeypatch, url, desktop)
    desktop.listening.add(host.current().stream_port)
    ran = []
    monkeypatch.setattr(Launch, "run", lambda self, h, *args, timeout: ran.append(self.quality) or "")
    navigating = hold.navigating

    @contextlib.contextmanager
    def replaced(**kwargs):
        with navigating(**kwargs) as taken:
            launch.write(dataclasses.replace(launch.current(), quality="sharp"))
            yield taken

    monkeypatch.setattr(hold, "navigating", replaced)
    assert machine.control("viewer", "take")
    assert ran == ["sharp"]


def test_an_app_whose_record_appears_during_the_wake_is_not_held_to_have_failed(desktop, monkeypatch):
    # Recorded at the second poll, under a wait no scheduling runs past.
    monkeypatch.setattr(desktop_host, "WAKE_WAIT_S", 60.0)
    polls = []
    found = desktop_host.found

    def polled():
        polls.append(found())
        if len(polls) == 1:
            desktop.up()
        return polls[-1]

    monkeypatch.setattr(desktop_host, "found", polled)
    assert desktop_host.wake(desktop.app)
    assert polls[0] is None and len(polls) == 2
    assert not protocol.state_file(host.DESKTOP_WAKE_FAILED).exists()


def test_the_tab_watch_follows_the_app_s_tabs_through_its_gate(desktop, monkeypatch):
    url = desktop.up()
    launch.write(Launch("", "standard", attach=url))
    monkeypatch.setattr(care.Look, "live", lambda self: True)
    assert tabs.devtools_address(care.look()) == url
    monkeypatch.setattr(care.Look, "live", lambda self: False)
    assert tabs.devtools_address(care.look()) is None


def test_a_page_the_app_hosts_takes_the_size_of_the_app_s_view(own_runs):
    launch.write(Launch("", "retina", page_width=1920, page_height=1600, attach=f"ws://127.0.0.1:1/devtools/browser/{_GATE_TOKEN}"))
    assert fit.fit("a", 700, 900) == fit.KEPT
    assert own_runs == []


def test_the_app_is_handed_each_save_once_and_erases_only_on_a_sign_out(desktop):
    url = desktop.up()
    _choose(signins=True, revision=_SAVE_1, signins_revision=_SAVE_1, computer="c-1")
    assert desktop_host.deliver(url)
    assert desktop.methods() == ["LangAlpha.eraseSignins", "LangAlpha.setChoices"]
    desktop.calls.clear()
    assert desktop_host.deliver(url)
    assert desktop.calls == []
    # Started again, it knows no choices, but its profile stayed erased.
    url = desktop.up(token="U" * 43)
    assert desktop_host.deliver(url)
    assert desktop.methods() == ["LangAlpha.setChoices"]
    desktop.calls.clear()
    # Another choice saved: told, nothing erased.
    _choose(signins=False, revision=_SAVE_2, signins_revision=_SAVE_1, computer="c-1")
    assert desktop_host.deliver(url)
    assert desktop.calls == [("LangAlpha.setChoices", {"signins": False, "revision": int(_SAVE_2, 16) // 1_000_000})]
    desktop.calls.clear()
    # A save of the sign-ins choice signs out.
    _choose(signins=True, revision=_SAVE_3, signins_revision=_SAVE_3, computer="c-1")
    assert desktop_host.deliver(url)
    assert desktop.methods() == ["LangAlpha.eraseSignins", "LangAlpha.setChoices"]


def test_a_delivery_the_app_refused_is_made_again(desktop):
    url = desktop.up()
    desktop.refuses = True
    assert not desktop_host.deliver(url)
    desktop.refuses = False
    assert desktop_host.deliver(url)
    assert desktop.methods() == ["LangAlpha.eraseSignins", "LangAlpha.setChoices"]


def test_a_delivery_whose_record_cannot_be_kept_is_not_made(desktop, monkeypatch):
    """Raised, it would take the command past the gate's checks, the hold's
    among them, on tabs the app may not have switched."""
    url = desktop.up()
    assert desktop_host.deliver(url)
    # A save that erases nothing: only what the app took is recorded.
    _choose(revision=_SAVE_2)

    def full(name, record):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(desktop_host, "write_record", full)
    assert desktop_host.deliver(url) is False


def test_choices_the_app_refused_after_its_erase_are_handed_again_without_another(desktop, monkeypatch):
    """What the person signed in to since the erase is theirs to keep."""
    url = desktop.up()
    gate_of = desktop_host.DevTools
    refused = []

    @contextlib.contextmanager
    def refusing(url, timeout):
        with gate_of(url, timeout) as connection:
            call = connection.call

            def answer(method, params=None):
                if method == "LangAlpha.setChoices" and not refused:
                    refused.append(method)
                    raise DevToolsError("busy")
                return call(method, params)

            connection.call = answer
            yield connection

    monkeypatch.setattr(desktop_host, "DevTools", refusing)
    assert not desktop_host.deliver(url)
    assert desktop_host.deliver(url)
    assert desktop.methods() == ["LangAlpha.eraseSignins", "LangAlpha.setChoices"]


def test_signing_out_erases_the_app_s_profile_through_its_gate(desktop, capsys):
    desktop.up()
    assert _hand(capsys, signins_revision=_LATER, revision=_LATER) is True
    assert "LangAlpha.eraseSignins" in desktop.methods()
    desktop.calls.clear()
    assert _hand(capsys, signins_revision=_LATEST, revision=_LATEST) is True
    assert desktop.methods() == ["LangAlpha.eraseSignins", "LangAlpha.setChoices"]


def test_a_sign_out_the_closed_app_missed_reaches_it_before_a_browser_starts_there(desktop, capsys):
    desktop.up()
    assert _hand(capsys, signins_revision=_LATER, revision=_LATER) is True
    desktop.down()
    desktop.calls.clear()
    assert _hand(capsys, signins_revision=_LATEST, revision=_LATEST) is True
    assert desktop.calls == []
    desktop.up(token="U" * 43)
    assert _opened().attach
    assert desktop.methods() == ["LangAlpha.eraseSignins", "LangAlpha.setChoices"]


def test_a_save_reaches_the_app_at_the_next_command_on_its_open_browser(desktop, monkeypatch):
    desktop.up()
    assert _check("act").attach
    desktop.calls.clear()
    # A sign-out that keeps sign-ins as they were, off: the launch still names
    # the profile the app keeps its tabs on.
    _choose(signins=False, revision=_SAVE_2, signins_revision=_SAVE_2)
    # The browser is up: its stream listens.
    monkeypatch.setattr(care.Look, "busy", lambda self: True)
    desktop.listening.add(host.current().stream_port)
    assert _check("look").attach
    assert desktop.methods() == ["LangAlpha.eraseSignins", "LangAlpha.setChoices"]


def test_skip_playwright_forwarder_and_use_real_cached_chromium(tmp_path, monkeypatch):
    from harness.core.sandbox.browser_runtime import install

    monkeypatch.setattr(install.sys, "platform", "linux")
    monkeypatch.setattr(install, "BROWSERS", ())
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("PLAYWRIGHT_BROWSERS_PATH", str(tmp_path / "managed"))
    fake = tmp_path / "managed/chromium-1248/chrome-linux64/chrome"
    fake.parent.mkdir(parents=True)
    fake.touch(mode=0o755)
    (fake.parents[1] / ".langalpha-launcher").touch()
    assert install.find_chrome() is None
    real = tmp_path / ".cache/ms-playwright/chromium-1243/chrome-linux64/chrome"
    real.parent.mkdir(parents=True)
    real.touch(mode=0o755)
    assert install.find_chrome() == str(real.resolve())


def test_local_browser_download_verified_before_use(state, tmp_path, monkeypatch):
    import hashlib
    from harness.core.sandbox.browser_runtime import install

    monkeypatch.setenv("HOME", str(tmp_path))
    digest = hashlib.sha256(b"binary").hexdigest()
    release = install.EngineRelease("1", "https://invalid.example", digest)
    path = tmp_path / ".langalpha/downloads" / (digest + ".bin")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"wrong")
    import io
    monkeypatch.setattr(install.urllib.request, "urlopen", lambda *a, **kw: io.BytesIO(b"invalid"))
    with pytest.raises(ValueError):
        install._engine(release)
    path.write_bytes(b"binary")
    engine = install.Path(install._engine(release))
    assert engine.read_bytes() == b"binary"
    engine.write_bytes(b"corrupt")
    assert install.Path(install._engine(release)).read_bytes() == b"binary"


def test_chromium_title_preserves_profile_and_does_not_adopt_renderers():
    exe = "/opt/Chrome Preview/chrome"
    profile = "/home/a user/kept profile"
    title = f"{exe} --headless=new --user-data-dir={profile} --no-first-run"
    browser = system.Process(10, 5, 42, [title, ""], exe)
    assert care.profile_of(care._chrome_args(browser, exe)) == profile
    assert care._chrome_args(browser, "/opt/other") is browser
    child = system.Process(11, 10, 42, [title + " --type=renderer", ""], exe)
    assert care._chrome_args(child, exe) is child


@pytest.mark.parametrize("chrome,found", [(False, False), (False, True), (True, False)])
def test_only_request_missing_browser_pins_for_this_platform(state, monkeypatch, chrome, found):
    from types import SimpleNamespace

    release = install.EngineRelease("1", "https://invalid.example", "a" * 64)
    monkeypatch.setattr(install, "engine_release", lambda platform: release)
    monkeypatch.setattr(install.toolset_runtime("converge"), "platform_name", lambda: "linux-amd64")
    monkeypatch.setattr(install, "find_chrome", lambda: found)
    monkeypatch.setattr(install, "_video_due", lambda: True)
    table = SimpleNamespace(units=[{"platforms": {"linux-amd64": {"sha256": "b" * 64}}}])
    monkeypatch.setattr(install, "video_wheel", lambda: ("video", table))
    expected = {"agent-browser": release.sha256}
    if found or chrome:
        expected[install.VIDEO_UNIT] = "b" * 64
    assert install.requirements(chrome=chrome) == expected
    monkeypatch.setattr(install, "_video_due", lambda: False)
    monkeypatch.setattr(install, "_installed_engine", lambda *args: True)
    assert install.requirements(chrome=chrome) == {}


def test_browser_install_status_waits_for_unpack_and_checks_system_libraries(monkeypatch):
    monkeypatch.setattr(machine, "installing", lambda: True)
    monkeypatch.setattr(host, "current", lambda: SimpleNamespace(ready=lambda: True, chrome="/no/chrome"))
    monkeypatch.setattr(sys, "platform", "linux")
    assert machine._install_command(["status"]) == {"state": "installing"}
    monkeypatch.setattr(machine, "installing", lambda: False)
    assert machine._install_command(["status"]) == {"state": "unusable"}


@pytest.mark.parametrize("platform", ["linux-arm64", "linux-x64", "darwin-arm64"])
def test_browser_download_uses_isolated_playwright_only_on_linux_arm64(monkeypatch, platform):
    commands = []
    monkeypatch.setattr(install, "toolset_runtime", lambda name: SimpleNamespace(platform_name=lambda: platform))
    monkeypatch.setattr(install.subprocess, "run", lambda cmd, **kw: commands.append(cmd))
    install._download_chrome("engine")
    if platform == "linux-arm64":
        assert commands == [["uvx", "--python", sys.executable, "playwright@1.64.0", "install", "--no-shell", "chromium"]]
    else:
        assert commands == [["engine", "install"]]
