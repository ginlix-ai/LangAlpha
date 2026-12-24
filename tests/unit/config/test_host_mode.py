"""HOST_MODE is read once, as one of the known modes, and what guards users
asks for it in the direction that fails closed."""

import os

import pytest

from src.config import env, settings


@pytest.mark.parametrize(
    ("raw", "mode"),
    [
        (None, "oss"),
        ("oss", "oss"),
        ("platform", "platform"),
        ("Platform", "platform"),
        (" platform ", "platform"),
        ("platform\n", "platform"),
        ("OSS", "oss"),
    ],
)
def test_a_known_mode_is_read_however_it_is_written(monkeypatch, raw, mode):
    if raw is None:
        monkeypatch.delenv("HOST_MODE", raising=False)
    else:
        monkeypatch.setenv("HOST_MODE", raw)
    assert env._host_mode() == mode
    # Written back, so a reader of the raw environment agrees.
    assert os.environ.get("HOST_MODE", "oss") == mode


@pytest.mark.parametrize("raw", ["", "  ", "prod", "platfrom", "saas", "oss,platform"])
def test_any_other_value_fails_the_boot(monkeypatch, raw):
    monkeypatch.setenv("HOST_MODE", raw)
    # Read from env at call time: another test may have reloaded the module.
    with pytest.raises(env.HostModeError, match="HOST_MODE="):
        env._host_mode()


@pytest.mark.parametrize(("mode", "multi"), [("oss", False), ("platform", True), ("anything", True)])
def test_only_an_explicit_oss_server_is_single_user(monkeypatch, mode, multi):
    monkeypatch.setattr(settings, "HOST_MODE", mode)
    assert settings.multi_user() is multi


@pytest.mark.parametrize(("mode", "enforced"), [("oss", False), ("platform", True), ("Platform ", True)])
def test_the_llm_egress_guard_is_off_only_for_oss(monkeypatch, mode, enforced):
    from src.server.services.llm import egress

    monkeypatch.setattr(settings, "HOST_MODE", mode)
    assert egress.enforced() is enforced


def test_the_mode_this_process_runs_is_a_known_one():
    assert env.HOST_MODE in env.HOST_MODES
