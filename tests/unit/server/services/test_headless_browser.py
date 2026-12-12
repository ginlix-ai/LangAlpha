"""The render browser: its context's routing (what answers a request, and that
one which fails to be answered is aborted rather than left pending in the
page), what a render's context may do, and how Chromium is launched."""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.server.services import headless_browser as hb


async def _handler(own=None, gate=None):
    """The route handler ``gated_context`` installs, from a fake browser."""
    context = MagicMock()
    context.route = AsyncMock()
    context.route_web_socket = AsyncMock()
    context.add_init_script = AsyncMock()
    context.close = AsyncMock()
    browser = MagicMock()
    browser.new_context = AsyncMock(return_value=context)
    async with hb.gated_context(browser, gate or MagicMock(answer=AsyncMock()), own=own):
        pass
    context.close.assert_awaited_once()
    return context.route.await_args.args[1]


@pytest.mark.asyncio
async def test_a_request_that_fails_to_be_answered_is_aborted():
    gate = MagicMock(answer=AsyncMock(side_effect=RuntimeError("context closed")))
    handle = await _handler(gate=gate)
    route = MagicMock(abort=AsyncMock())
    await handle(route, MagicMock(url="https://a.example.com/x"))
    route.abort.assert_awaited_once()


@pytest.mark.asyncio
async def test_what_the_render_answers_itself_never_meets_the_gate():
    gate = MagicMock(answer=AsyncMock())
    handle = await _handler(own=AsyncMock(return_value=True), gate=gate)
    await handle(MagicMock(), MagicMock(url="https://own.invalid/a.js"))
    gate.answer.assert_not_awaited()

    handle = await _handler(own=AsyncMock(return_value=False), gate=gate)
    await handle(MagicMock(), MagicMock(url="https://a.example.com/x"))
    gate.answer.assert_awaited_once()


@pytest.mark.asyncio
async def test_no_request_asks_for_a_pdf_not_even_one_the_render_answers_itself():
    """A widget's own file request is forwarded to the serve route, where
    ``format=pdf`` would start a render inside the render."""
    own = AsyncMock(return_value=True)
    gate = MagicMock(answer=AsyncMock())
    handle = await _handler(own=own, gate=gate)
    route = MagicMock(abort=AsyncMock())
    await handle(
        route,
        MagicMock(url="https://workspace.widget-render.invalid/g/t/report.html?format=%70df"),
    )
    route.abort.assert_awaited_once()
    own.assert_not_awaited()
    gate.answer.assert_not_awaited()


def test_a_budget_is_spent_across_calls():
    budget = hb.Budget(10)
    assert budget.spend(6)
    assert not budget.spend(6)
    assert budget.left == -2


@pytest.mark.asyncio
async def test_a_render_context_takes_no_downloads_whatever_it_asks():
    context = MagicMock()
    context.route = AsyncMock()
    context.route_web_socket = AsyncMock()
    context.add_init_script = AsyncMock()
    context.close = AsyncMock()
    browser = MagicMock()
    browser.new_context = AsyncMock(return_value=context)
    async with hb.gated_context(
        browser, MagicMock(), accept_downloads=True, service_workers="allow"
    ):
        pass
    options = browser.new_context.await_args.kwargs
    assert options["accept_downloads"] is False
    assert options["service_workers"] == "block"


@pytest.mark.asyncio
async def test_a_render_keeps_its_first_window_and_closes_any_other(monkeypatch, caplog):
    monkeypatch.setattr("src.utils.refusals._seen", {})
    context = MagicMock()
    context.route = AsyncMock()
    context.route_web_socket = AsyncMock()
    context.add_init_script = AsyncMock()
    context.close = AsyncMock()
    browser = MagicMock()
    browser.new_context = AsyncMock(return_value=context)
    first, popup = MagicMock(close=AsyncMock()), MagicMock(close=AsyncMock())
    another = MagicMock(close=AsyncMock())
    with caplog.at_level("WARNING", logger=hb.__name__):
        async with hb.gated_context(browser, MagicMock()):
            event, on_page = context.on.call_args.args
            assert event == "page"
            on_page(first)
            on_page(popup)
            on_page(another)
            await asyncio.sleep(0)
    first.close.assert_not_awaited()
    popup.close.assert_awaited_once()
    another.close.assert_awaited_once()
    # Said once per render, however many windows it opens.
    lines = [r for r in caplog.records if r.getMessage().startswith("[guard:render.popup_closed]")]
    assert len(lines) == 1


@pytest.mark.asyncio
async def test_a_declined_download_is_said_in_the_log(monkeypatch, caplog):
    monkeypatch.setattr("src.utils.refusals._seen", {})
    context = MagicMock()
    context.route = AsyncMock()
    context.route_web_socket = AsyncMock()
    context.add_init_script = AsyncMock()
    context.close = AsyncMock()
    browser = MagicMock()
    browser.new_context = AsyncMock(return_value=context)
    first = MagicMock(close=AsyncMock())
    with caplog.at_level("WARNING", logger=hb.__name__):
        async with hb.gated_context(browser, MagicMock()):
            _event, on_page = context.on.call_args.args
            on_page(first)
            event, on_download = first.on.call_args.args
            assert event == "download"
            on_download(MagicMock())
    assert any(
        r.getMessage().startswith("[guard:render.download_refused]") for r in caplog.records
    )


# --- The launch -----------------------------------------------------------------


@pytest.fixture
def _no_browser(tmp_path):
    """No cached browser, and an OOM wrapper that needs no driver to find."""
    saved = (hb._browser, hb._playwright, hb._oom_wrapper, hb._users, hb._idle_watch)
    saved_logged = (hb._sandbox_failure_logged, hb._sandbox_fallback, hb._env_withheld_logged)
    hb._browser = hb._playwright = hb._idle_watch = None
    hb._sandbox_failure_logged = False
    hb._sandbox_fallback = False
    # Said once per process; its own test turns it back on.
    hb._env_withheld_logged = True
    wrapper = tmp_path / "chromium"
    wrapper.touch()
    hb._oom_wrapper = str(wrapper)
    hb._users = 0
    try:
        yield
    finally:
        if hb._idle_watch is not None:
            hb._idle_watch.cancel()
        hb._browser, hb._playwright, hb._oom_wrapper, hb._users, hb._idle_watch = saved
        hb._sandbox_failure_logged, hb._sandbox_fallback, hb._env_withheld_logged = saved_logged


def _launching(*results):
    """``async_playwright`` patched so each launch returns or raises the next of ``results``."""
    from playwright.async_api._context_manager import PlaywrightContextManager

    pw = MagicMock()
    pw.stop = AsyncMock()
    pw.chromium.launch = AsyncMock(side_effect=list(results))
    manager = MagicMock(spec=PlaywrightContextManager)
    manager.start = AsyncMock(return_value=pw)
    return patch("playwright.async_api.async_playwright", return_value=manager), pw


@pytest.mark.asyncio
async def test_chromium_launches_in_its_sandbox_with_none_of_the_servers_secrets(
    _no_browser, monkeypatch
):
    monkeypatch.delenv(hb.SANDBOX_SETTING, raising=False)
    monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@db/app")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-test")
    monkeypatch.setenv("HTTPS_PROXY", "http://u:p@proxy:3128")
    monkeypatch.setenv("LC_ALL", "C.UTF-8")
    browser = MagicMock(is_connected=MagicMock(return_value=True))
    launching, pw = _launching(browser)
    with launching:
        assert await hb.get_browser() is browser

    options = pw.chromium.launch.await_args.kwargs
    assert options["chromium_sandbox"] is True
    # The sandbox needs the zygote, wrapper or not.
    assert options["executable_path"] == hb._oom_wrapper
    assert "--no-zygote" not in options["args"]
    env = options["env"]
    assert not {"DATABASE_URL", "ANTHROPIC_API_KEY", "HTTPS_PROXY"} & set(env)
    assert env["LC_ALL"] == "C.UTF-8"
    assert env["PATH"] and env["HOME"]


@pytest.mark.asyncio
async def test_the_withheld_environment_is_named_once(_no_browser, monkeypatch, caplog):
    monkeypatch.delenv(hb.SANDBOX_SETTING, raising=False)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-test")
    hb._env_withheld_logged = False
    with caplog.at_level("WARNING", logger=hb.__name__):
        hb._browser_env()
        hb._browser_env()
    lines = [
        r.getMessage()
        for r in caplog.records
        if r.getMessage().startswith("[guard:render.env_withheld]")
    ]
    assert len(lines) == 1
    assert "ANTHROPIC_API_KEY" in lines[0] and "sk-test" not in lines[0]


@pytest.mark.asyncio
async def test_without_the_sandbox_only_when_asked_and_said_so(
    _no_browser, monkeypatch, caplog
):
    monkeypatch.setenv(hb.SANDBOX_SETTING, "0")
    launching, pw = _launching(MagicMock(is_connected=MagicMock(return_value=True)))
    with launching, caplog.at_level("WARNING", logger=hb.__name__):
        await hb.get_browser()

    options = pw.chromium.launch.await_args.kwargs
    assert options["chromium_sandbox"] is False
    assert "--no-zygote" in options["args"]
    assert any(
        r.levelname == "WARNING"
        and r.getMessage().startswith("[guard:render.sandbox_off]")
        and hb.SANDBOX_SETTING in r.getMessage()
        for r in caplog.records
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("value", ["1", "false", "no"])
async def test_any_other_value_requires_the_sandbox(_no_browser, monkeypatch, value):
    monkeypatch.setenv(hb.SANDBOX_SETTING, value)
    launching, pw = _launching(MagicMock(is_connected=MagicMock(return_value=True)))
    with launching:
        await hb.get_browser()
    assert pw.chromium.launch.await_args.kwargs["chromium_sandbox"] is True


@pytest.mark.asyncio
async def test_a_sandbox_that_cannot_start_fails_the_launch_and_names_the_way_out(
    _no_browser, monkeypatch, caplog
):
    from playwright.async_api import Error as PlaywrightError

    monkeypatch.setenv(hb.SANDBOX_SETTING, "1")
    failure = PlaywrightError(
        "BrowserType.launch: Target page, context or browser has been closed\n"
        "Browser logs:\nChromium sandboxing failed!\n"
        "[FATAL:zygote_host_impl_linux.cc:128] No usable sandbox!"
    )
    launching, pw = _launching(failure)
    with launching, caplog.at_level("ERROR", logger=hb.__name__):
        with pytest.raises(hb.BrowserSandboxUnavailable, match="sandbox cannot start"):
            await hb.get_browser()

    # Tried once, sandboxed; never again without it.
    pw.chromium.launch.assert_awaited_once()
    assert pw.chromium.launch.await_args.kwargs["chromium_sandbox"] is True
    pw.stop.assert_awaited_once()
    assert hb._browser is None
    message = next(r.getMessage() for r in caplog.records if r.levelname == "ERROR")
    assert f"{hb.SANDBOX_SETTING}=0" in message
    assert "kernel.apparmor_restrict_unprivileged_userns" in message
    assert "AppArmor profile" in message
    assert "No usable sandbox!" in message


_NO_SANDBOX = (
    "BrowserType.launch: Target page, context or browser has been closed\n"
    "[FATAL:zygote_host_impl_linux.cc:128] No usable sandbox!"
)


@pytest.mark.asyncio
async def test_unset_falls_back_without_the_sandbox_and_warns_once(
    _no_browser, monkeypatch, caplog
):
    from playwright.async_api import Error as PlaywrightError

    monkeypatch.delenv(hb.SANDBOX_SETTING, raising=False)
    first = MagicMock(is_connected=MagicMock(return_value=True))
    second = MagicMock(is_connected=MagicMock(return_value=True))
    launching, pw = _launching(PlaywrightError(_NO_SANDBOX), first, second)
    with launching, caplog.at_level("WARNING", logger=hb.__name__):
        assert await hb.get_browser() is first
        calls = pw.chromium.launch.await_args_list
        assert [c.kwargs["chromium_sandbox"] for c in calls] == [True, False]
        # A later launch does not try the sandbox again.
        await hb._reset_browser()
        assert await hb.get_browser() is second
    calls = pw.chromium.launch.await_args_list
    assert [c.kwargs["chromium_sandbox"] for c in calls] == [True, False, False]
    warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert len(warnings) == 1
    assert warnings[0].startswith("[guard:render.sandbox_fallback]")
    assert f"{hb.SANDBOX_SETTING}=1" in warnings[0]
    assert not [r for r in caplog.records if r.levelname == "ERROR"]


@pytest.mark.asyncio
async def test_unset_fallback_does_not_hide_other_launch_failures(_no_browser, monkeypatch):
    from playwright.async_api import Error as PlaywrightError

    monkeypatch.delenv(hb.SANDBOX_SETTING, raising=False)
    launching, pw = _launching(PlaywrightError("Executable doesn't exist at /x"))
    with launching, pytest.raises(hb.BrowserUnavailable):
        await hb.get_browser()
    pw.chromium.launch.assert_awaited_once()


@pytest.mark.asyncio
async def test_off_launches_unsandboxed_directly(_no_browser, monkeypatch):
    monkeypatch.setenv(hb.SANDBOX_SETTING, "0")
    launching, pw = _launching(MagicMock(is_connected=MagicMock(return_value=True)))
    with launching:
        await hb.get_browser()
    pw.chromium.launch.assert_awaited_once()
    assert pw.chromium.launch.await_args.kwargs["chromium_sandbox"] is False
    assert hb._sandbox_fallback is False


# What Chromium prints on the hosts its sandbox cannot start on.
_SANDBOX_FAILURES = [
    "[FATAL:zygote_host_impl_linux.cc(127)] No usable sandbox! If you are running "
    "on Ubuntu 23.10+ or another Linux distro that has disabled unprivileged user "
    "namespaces with AppArmor, see https://chromium.googlesource.com/chromium/src/"
    "+/main/docs/security/apparmor-userns-restrictions.md",
    "[FATAL:zygote_host_impl_linux.cc(201)] Check failed: . : Invalid argument (22)",
    "Failed to move to new namespace: PID namespaces supported, Network namespace "
    "supported, but failed: errno = Operation not permitted",
    "The SUID sandbox helper binary was found, but is not configured correctly.",
    "Running as root without --no-sandbox is not supported. See https://crbug.com/638180.",
    "Chromium sandboxing failed!",
]


@pytest.mark.parametrize("text", _SANDBOX_FAILURES)
def test_a_sandbox_failure_is_told_by_chromiums_own_words(text):
    assert hb._is_sandbox_failure(f"BrowserType.launch: closed\nBrowser logs:\n{text}")


@pytest.mark.parametrize(
    "text",
    [
        "BrowserType.launch: Target page, context or browser has been closed\n"
        "<launching> /ms-playwright/chromium_headless_shell/chrome-headless-shell "
        "--headless --no-sandbox --disable-gpu\n"
        "error while loading shared libraries: libnss3.so: cannot open shared object file",
        "BrowserType.launch: Timeout 180000ms exceeded.",
        "[FATAL:platform_font_skia.cc] Check failed: InitDefaultFont()",
    ],
)
def test_other_launch_failures_are_not_the_sandbox(text):
    assert not hb._is_sandbox_failure(text)


@pytest.mark.asyncio
async def test_the_sandbox_fix_is_logged_once_however_many_renders_fail(
    _no_browser, monkeypatch, caplog
):
    from playwright.async_api import Error as PlaywrightError

    monkeypatch.setattr("src.utils.refusals._seen", {})
    monkeypatch.setenv(hb.SANDBOX_SETTING, "1")
    with caplog.at_level("DEBUG", logger=hb.__name__):
        for _ in range(2):
            failure = PlaywrightError(
                "BrowserType.launch: closed\nBrowser logs:\n"
                "Failed to move to new namespace: errno = Operation not permitted"
            )
            launching, _pw = _launching(failure)
            with launching, pytest.raises(hb.BrowserSandboxUnavailable):
                await hb.get_browser()

    errors = [r for r in caplog.records if r.levelname == "ERROR"]
    assert len(errors) == 1
    assert errors[0].getMessage().startswith("[guard:render.sandbox_required]")
    assert "Failed to move to new namespace" in errors[0].getMessage()
    # Each later refused render is still said, at WARNING and keyed.
    repeats = [
        r.getMessage()
        for r in caplog.records
        if r.levelname == "WARNING" and r.getMessage().startswith("[guard:render.sandbox_required]")
    ]
    assert len(repeats) == 1 and f"{hb.SANDBOX_SETTING}=1" in repeats[0]


@pytest.mark.asyncio
async def test_an_unsandboxed_launch_failure_is_never_called_the_sandbox(
    _no_browser, monkeypatch, caplog
):
    from playwright.async_api import Error as PlaywrightError

    monkeypatch.setenv(hb.SANDBOX_SETTING, "0")
    launching, _pw = _launching(
        PlaywrightError("[FATAL:zygote_host_impl_linux.cc(90)] Check failed: fork")
    )
    with launching, caplog.at_level("ERROR", logger=hb.__name__):
        with pytest.raises(hb.BrowserError, match="Failed to launch Chromium") as raised:
            await hb.get_browser()
    assert not isinstance(raised.value, hb.BrowserSandboxUnavailable)
    assert not [r for r in caplog.records if r.levelname == "ERROR"]


# --- The OOM wrapper --------------------------------------------------------------


@pytest.fixture
def _oom_host(tmp_path, monkeypatch):
    """A Linux host as ``_oom_first`` sees one, its temp folder under ``tmp_path``
    and the headless shell at a made-up path."""
    import os
    import tempfile

    saved = hb._oom_wrapper
    hb._oom_wrapper = None
    exists = os.path.exists
    monkeypatch.setattr(hb.sys, "platform", "linux")
    monkeypatch.setattr(
        hb.os.path, "exists", lambda p: p == "/proc/self/oom_score_adj" or exists(p)
    )
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    monkeypatch.setattr(hb, "_headless_shell", AsyncMock(return_value="/opt/pw/headless_shell"))
    try:
        yield tmp_path
    finally:
        hb._oom_wrapper = saved


@pytest.mark.asyncio
async def test_chromium_launches_through_the_oom_wrapper(_oom_host):
    wrapper = await hb._oom_first()
    assert wrapper is not None and wrapper.startswith(str(_oom_host))
    script = open(wrapper).read()
    assert "echo 1000 > /proc/self/oom_score_adj" in script
    assert "exec /opt/pw/headless_shell" in script


@pytest.mark.asyncio
async def test_a_noexec_temp_folder_launches_without_the_wrapper_and_says_why(
    _oom_host, monkeypatch, caplog
):
    import os

    access = os.access
    # A noexec mount: the file is there, mode 700, and access(X_OK) says no.
    monkeypatch.setattr(
        hb.os,
        "access",
        lambda p, mode: False if mode == os.X_OK and str(p).startswith(str(_oom_host)) else access(p, mode),
    )
    with caplog.at_level("WARNING", logger=hb.__name__):
        assert await hb._oom_first() is None
        options = await hb._launch_options(sandboxed=False)

    assert "executable_path" not in options
    assert "--no-zygote" not in options["args"]
    assert not list(_oom_host.glob("langalpha-render-*"))
    message = next(r.getMessage() for r in caplog.records if "OOM score" in r.getMessage())
    assert message.startswith("[guard:render.oom_score]")
    assert "noexec" in message and "TMPDIR" in message and str(_oom_host) in message
    # Decided once per process: the next launch does not try again.
    assert await hb._oom_first() is None
    hb._headless_shell.assert_awaited_once()
