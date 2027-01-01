"""How much of a machine its agent may use: which machines, what the machine is
told, and what counts as taken. Who is told when is the row's, in
``tests/integration/test_ssh_tunnel_limits_db.py``."""

from __future__ import annotations

import subprocess

import pytest

from src.server.models.computer_ssh import ComputerLimits
from src.server.services import computer_limits

TUNNEL = "7c9e6679-7425-40de-944b-e07fc1f90ae7"
GB = 1024**3


def _computer(**target):
    return {
        "computer_id": "c-1",
        "kind": "ssh",
        "provider_config": {"helper": True, "os": "Linux", "tunnel": TUNNEL, **target},
    }


class _Machine:
    """Answers each run in turn, and keeps the scripts."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.scripts: list[str] = []

    async def run_on_machine(self, script, *, timeout):
        self.scripts.append(script)
        return self.answers.pop(0)


def test_only_a_linux_machine_under_remote_control_can_be_limited():
    assert computer_limits.available(_computer())
    assert not computer_limits.available(_computer(os="Darwin"))
    assert not computer_limits.available(_computer(helper=False))
    assert not computer_limits.available(_computer(tunnel=""))
    assert not computer_limits.available({**_computer(), "kind": "docker"})


def test_a_limit_this_build_does_not_know_leaves_the_others_readable():
    assert computer_limits.kept({"limits": {"cores": 2, "gpus": 1}}) == ComputerLimits(cores=2)
    assert computer_limits.kept({"limits": None}) == ComputerLimits()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("limits", "answer", "taken"),
    [
        (ComputerLimits(memory_gb=24, cores=16), f"memory={24 * GB}\ncpu=1600000 100000", True),
        (ComputerLimits(memory_gb=24), f"memory={24 * GB}\ncpu=max 100000", True),
        (ComputerLimits(memory_gb=24), f"memory={24 * GB}\ncpu=", True),
        (ComputerLimits(), "memory=max\ncpu=max 100000", True),
        # systemd took the quota, but the account has no cpu controller.
        (ComputerLimits(cores=16), "memory=max\ncpu=", False),
        (ComputerLimits(memory_gb=24), "memory=max\ncpu=", False),
        (ComputerLimits(memory_gb=24), "refused=service", False),
        (ComputerLimits(memory_gb=24), "", False),
    ],
)
async def test_what_is_in_force_decides_whether_they_were_taken(limits, answer, taken):
    assert await computer_limits._put(_Machine(answer), limits) is taken


@pytest.mark.parametrize(
    ("limits", "drop_in"),
    [
        (ComputerLimits(memory_gb=8), "[Service]\nOOMPolicy=continue\nMemoryMax=8G\nMemorySwapMax=0\n"),
        (ComputerLimits(cores=4), "[Service]\nOOMPolicy=continue\nCPUQuota=400%\n"),
        (ComputerLimits(), None),
    ],
)
def test_the_service_is_reloaded_only_for_a_change(tmp_path, limits, drop_in):
    """A connection that finds the machine as it should be costs it nothing."""
    unit = "langalpha-helper-1.service"
    reloads = tmp_path / "reloads"
    (tmp_path / "bin").mkdir()
    for name, body in {
        "systemctl": f"echo x >>{reloads}",
        "sed": f'case "$1" in -n) case "$2" in *".*/"*) echo {unit} ;; esac ;; esac',
    }.items():
        (tmp_path / "bin" / name).write_text(f"#!/bin/sh\n{body}\n")
        (tmp_path / "bin" / name).chmod(0o755)
    file = tmp_path / "config" / "systemd" / "user" / f"{unit}.d" / "50-langalpha.conf"
    file.parent.mkdir(parents=True)
    file.write_text("[Service]\nMemoryMax=99G\n")
    script = computer_limits._SCRIPT % {"memory": limits.memory_gb or 0, "cores": limits.cores or 0}
    env = {"PATH": f"{tmp_path / 'bin'}:/usr/bin:/bin", "HOME": str(tmp_path), "XDG_CONFIG_HOME": str(tmp_path / "config")}
    for _ in range(2):
        subprocess.run(["sh", "-c", script], env=env, check=True, capture_output=True)
        assert (file.read_text() if file.exists() else None) == drop_in
    assert reloads.read_text() == "x\n"
