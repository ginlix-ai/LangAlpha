"""The deployment's key line on a machine, how each start keeps it current,
and how a removal takes it away.

The converge and remove scripts run here against a real file, since their
whole job is leaving the account's other keys exactly as they were while they
rewrite ours.
"""

import os
import shlex
import shutil
import subprocess
import sys
import time

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import asyncssh
import pytest

from harness.config.core import SSHConfig
from harness.core.sandbox.providers._ssh_authorized_key import (
    admits,
    authorized_key_line,
    converge_script,
    line_for,
    may_take_older,
    remove_script,
    restricts,
)
from harness.core.sandbox.providers._ssh_shell import home_shared_script
from harness.core.sandbox.providers._ssh_transport import HostFacts, Link
from harness.core.sandbox.providers import ssh_runtime
from harness.core.sandbox.providers.ssh_runtime import SSHRuntime

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX shell")

_KEY = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl langalpha"
_OTHERS = [
    "ssh-rsa AAAAold old@host",
    'from="198.51.100.4" ssh-ed25519 AAAAmine me@laptop',
]
# The lines written before the current options, which machines still hold.
_BEFORE = [
    f"no-agent-forwarding,no-X11-forwarding {_KEY}",
    f'from="192.0.2.1,127.0.0.1,::1",no-agent-forwarding,no-X11-forwarding {_KEY}',
]


def _sh(home, script: str) -> str:
    run = subprocess.run(
        ["sh", "-c", script],
        env={"HOME": str(home), "PATH": "/usr/bin:/bin"},
        capture_output=True,
        text=True,
        check=True,
    )
    return run.stdout.strip()


def _converge(home, line: str) -> str:
    return _sh(home, converge_script(line))


def _remove(home) -> str:
    return _sh(home, remove_script(_KEY))


def _keys(home, *lines: str):
    path = home / ".ssh" / "authorized_keys"
    path.parent.mkdir(exist_ok=True)
    path.write_text("".join(f"{line}\n" for line in lines))
    path.chmod(0o600)
    return path


class TestConverge:
    @pytest.mark.parametrize(
        "stale",
        [
            [_KEY],
            [authorized_key_line(_KEY), authorized_key_line(_KEY, ["192.0.2.1"])],
            _BEFORE,
            [_BEFORE[0], authorized_key_line(_KEY)],
        ],
        ids=["bare", "two-older-lines", "before-restrict", "old-and-new"],
    )
    def test_our_lines_become_the_one_current_line_and_the_rest_stay(
        self, tmp_path, stale
    ):
        line = authorized_key_line(_KEY, ["203.0.113.7"])
        path = _keys(tmp_path, _OTHERS[0], *stale, _OTHERS[1])

        assert _converge(tmp_path, line) == "updated"
        assert path.read_text() == "".join(f"{x}\n" for x in [*_OTHERS, line])
        assert path.stat().st_mode & 0o777 == 0o600
        assert _converge(tmp_path, line) == "current"

    def test_a_machine_whose_sshd_predates_restrict_goes_back_to_the_older_line(
        self, tmp_path
    ):
        line = authorized_key_line(_KEY, ["203.0.113.7"], restrict=False)
        path = _keys(tmp_path, _OTHERS[0], authorized_key_line(_KEY, ["203.0.113.7"]))

        assert _converge(tmp_path, line) == "updated"
        assert path.read_text() == f"{_OTHERS[0]}\n{line}\n"
        assert _converge(tmp_path, line) == "current"

    def test_a_file_grep_reads_as_binary_keeps_every_other_line(self, tmp_path):
        """A NUL byte has grep print "Binary file matches", or stop there, and
        exit 0, which once replaced every other key with that."""
        path = _keys(tmp_path, _OTHERS[0])
        path.write_bytes(
            path.read_bytes()
            + f"bad\0paste\n{authorized_key_line(_KEY)}\n{_OTHERS[1]}".encode()
        )
        line = authorized_key_line(_KEY, ["203.0.113.7"])

        assert _converge(tmp_path, line) == "updated"
        assert path.read_bytes() == (
            f"{_OTHERS[0]}\nbad\0paste\n{_OTHERS[1]}\n{line}\n".encode()
        )

    @pytest.mark.parametrize(
        "theirs",
        [
            f"no-port-forwarding,no-agent-forwarding,no-X11-forwarding {_KEY}",
            f'from="203.0.113.7",command="true",no-agent-forwarding,no-X11-forwarding {_KEY}',
            f"# {authorized_key_line(_KEY)}",
        ],
        ids=["narrowed", "options-inside-from", "commented-out"],
    )
    def test_a_line_the_owner_changed_is_theirs(self, tmp_path, theirs):
        path = _keys(tmp_path, _OTHERS[0], theirs)

        assert _converge(tmp_path, authorized_key_line(_KEY, ["203.0.113.7"])) == (
            "skipped"
        )
        assert path.read_text() == f"{_OTHERS[0]}\n{theirs}\n"

    @pytest.mark.parametrize(
        "narrowed",
        [
            f'from="198.51.100.9",{authorized_key_line(_KEY)}',
            f'from="198.51.100.9",{_BEFORE[0]}',
            _BEFORE[1],
        ],
        ids=["current", "before-restrict", "set-before"],
    )
    def test_a_line_with_from_is_never_made_one_any_address_logs_in_by(
        self, tmp_path, narrowed
    ):
        """A start with no ``login_from`` converges too: a ``from=`` an owner
        put before our line, or one a setting since dropped wrote, stays."""
        path = _keys(tmp_path, _OTHERS[0], narrowed)

        assert _converge(tmp_path, authorized_key_line(_KEY)) == "skipped"
        assert path.read_text() == f"{_OTHERS[0]}\n{narrowed}\n"

    @pytest.mark.parametrize(
        "written",
        [
            authorized_key_line(_KEY, ["192.0.2.1"]),
            authorized_key_line(_KEY, ["192.0.2.1"], restrict=False),
            _BEFORE[1],
        ],
        ids=["current", "older", "before-restrict"],
    )
    def test_a_from_this_module_wrote_follows_the_setting(self, tmp_path, written):
        path = _keys(tmp_path, _OTHERS[0], written)
        line = authorized_key_line(_KEY, ["203.0.113.0/24"])

        assert _converge(tmp_path, line) == "updated"
        assert path.read_text() == f"{_OTHERS[0]}\n{line}\n"

    @pytest.mark.parametrize(
        "narrowed",
        [
            f'from="203.0.113.7",{authorized_key_line(_KEY)}',
            f'from="203.0.113.7",{_BEFORE[0]}',
        ],
        ids=["current", "before-restrict"],
    )
    def test_a_from_the_owner_put_before_our_line_stays_with_login_from_set(
        self, tmp_path, narrowed
    ):
        """Its list lacks the machine's own addresses this module always
        writes, so a setting that admits more sources never replaces it."""
        path = _keys(tmp_path, _OTHERS[0], narrowed)

        assert _converge(tmp_path, authorized_key_line(_KEY, ["203.0.113.0/24"])) == (
            "skipped"
        )
        assert path.read_text() == f"{_OTHERS[0]}\n{narrowed}\n"
        # A removal still takes it.
        assert _remove(tmp_path) == "removed"

    def test_a_file_without_our_key_is_left_alone(self, tmp_path):
        """The login came by another file sshd reads, which is not ours to edit."""
        path = _keys(tmp_path, *_OTHERS)

        assert _converge(tmp_path, authorized_key_line(_KEY)) == "absent"
        assert path.read_text() == "".join(f"{x}\n" for x in _OTHERS)

    def test_a_linked_file_is_left_alone(self, tmp_path):
        """Replacing it would cut the link to whatever manages the real one."""
        real = _keys(tmp_path, _KEY)
        link = tmp_path / ".ssh" / "linked"
        real.rename(link)
        real.symlink_to(link)

        assert _converge(tmp_path, authorized_key_line(_KEY)) == "skipped"
        assert link.read_text() == f"{_KEY}\n"
        assert real.is_symlink()


class TestRemove:
    @pytest.mark.parametrize(
        "ours",
        [
            [_KEY],
            [authorized_key_line(_KEY), authorized_key_line(_KEY, ["192.0.2.1"])],
            [*_BEFORE, authorized_key_line(_KEY, ["192.0.2.1"])],
        ],
        ids=["bare", "two-lines", "before-and-after-restrict"],
    )
    def test_only_our_lines_go(self, tmp_path, ours):
        path = _keys(tmp_path, _OTHERS[0], ours[0], _OTHERS[1], *ours[1:])

        assert _remove(tmp_path) == "removed"
        assert path.read_text() == "".join(f"{x}\n" for x in _OTHERS)
        assert path.stat().st_mode & 0o777 == 0o600
        assert _remove(tmp_path) == "absent"

    def test_a_file_left_with_no_line_stays(self, tmp_path):
        """sshd reads a missing file and an empty one alike; the owner may
        keep the file, and its mode, for keys they add later."""
        path = _keys(tmp_path)
        path.write_text(authorized_key_line(_KEY))  # no newline at the end

        assert _remove(tmp_path) == "removed"
        assert path.read_bytes() == b""
        assert path.stat().st_mode & 0o777 == 0o600

    def test_a_file_grep_reads_as_binary_keeps_every_other_line(self, tmp_path):
        path = _keys(tmp_path, _OTHERS[0])
        path.write_bytes(
            path.read_bytes()
            + f"bad\0paste\n{authorized_key_line(_KEY)}\n{_OTHERS[1]}\n".encode()
        )

        assert _remove(tmp_path) == "removed"
        assert path.read_bytes() == f"{_OTHERS[0]}\nbad\0paste\n{_OTHERS[1]}\n".encode()

    @pytest.mark.parametrize(
        "theirs",
        [
            f"no-port-forwarding,no-agent-forwarding,no-X11-forwarding {_KEY}",
            f'from="203.0.113.7",command="true",no-agent-forwarding,no-X11-forwarding {_KEY}',
            f"# {authorized_key_line(_KEY)}",
        ],
        ids=["narrowed", "options-inside-from", "commented-out"],
    )
    def test_a_line_the_owner_changed_keeps_the_whole_file(self, tmp_path, theirs):
        """Our own line beside it stays too: half a removal would read as done."""
        path = _keys(tmp_path, _OTHERS[0], authorized_key_line(_KEY), theirs)

        assert _remove(tmp_path) == "skipped"
        assert path.read_text() == (
            f"{_OTHERS[0]}\n{authorized_key_line(_KEY)}\n{theirs}\n"
        )

    def test_a_file_without_our_key_is_left_alone(self, tmp_path):
        path = _keys(tmp_path, *_OTHERS)

        assert _remove(tmp_path) == "absent"
        assert path.read_text() == "".join(f"{x}\n" for x in _OTHERS)

    def test_a_linked_file_is_left_alone(self, tmp_path):
        real = _keys(tmp_path, _KEY)
        link = tmp_path / ".ssh" / "linked"
        real.rename(link)
        real.symlink_to(link)

        assert _remove(tmp_path) == "skipped"
        assert link.read_text() == f"{_KEY}\n"
        assert real.is_symlink()

    @pytest.mark.parametrize("ssh_dir", [True, False], ids=["no-file", "no-dir"])
    def test_no_file_is_skipped(self, tmp_path, ssh_dir):
        if ssh_dir:
            (tmp_path / ".ssh").mkdir()

        assert _remove(tmp_path) == "skipped"
        assert not (tmp_path / ".ssh" / "authorized_keys").exists()

    def test_a_key_line_of_another_shape_is_refused(self):
        with pytest.raises(ValueError):
            remove_script(f'command="sh" {_KEY}')

    def test_a_home_another_computer_keeps_its_folder_in_is_left_alone(self, tmp_path):
        """Hosts that mount one home read one file, so a computer on another
        host logs in through the line too; its folder in the home says so."""
        path = _keys(tmp_path, _OTHERS[0], authorized_key_line(_KEY))
        (tmp_path / ".langalpha" / "computers" / "b2").mkdir(parents=True)

        shared = _sh(tmp_path, home_shared_script(["a1", "b2"]) + remove_script(_KEY))

        assert shared == "shared b2"
        assert path.read_text() == f"{_OTHERS[0]}\n{authorized_key_line(_KEY)}\n"
        assert _sh(tmp_path, home_shared_script(["a1"]) + remove_script(_KEY)) == (
            "removed"
        )
        assert home_shared_script([]) == ""


class TestTurns:
    """Two accounts' removals, or a start's converge, can reach one login at once."""

    _SECOND = (
        "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIGjvFCxPkqvLhGmK1FKCXvG1YwVYW0NQ5vJWbg2pDcJw"
        " langalpha"
    )

    def test_overlapping_removals_each_keep_the_others_removal(self, tmp_path):
        # The run that waits for the lock sleeps a second between tries; a
        # shorter sleep keeps the race and its ten attempts out of the clock.
        stub = tmp_path / "bin"
        stub.mkdir()
        (stub / "sleep").write_text(
            f"#!/bin/sh\nexec {shutil.which('sleep', path='/usr/bin:/bin')} 0.2\n"
        )
        (stub / "sleep").chmod(0o755)
        for attempt in range(10):
            home = tmp_path / str(attempt)
            home.mkdir()
            path = _keys(
                home, _OTHERS[0], authorized_key_line(_KEY), _OTHERS[1], self._SECOND
            )
            runs = [
                subprocess.Popen(
                    ["sh", "-c", remove_script(key)],
                    env={"HOME": str(home), "PATH": f"{stub}:/usr/bin:/bin"},
                    stdout=subprocess.PIPE,
                    text=True,
                )
                for key in (_KEY, self._SECOND)
            ]

            assert [run.communicate()[0].strip() for run in runs] == ["removed"] * 2
            assert path.read_text() == "".join(f"{x}\n" for x in _OTHERS)
            assert not (home / ".ssh" / "authorized_keys.langalpha.lock").exists()

    @pytest.mark.parametrize("left_by", ["this script", "an older script"])
    def test_a_lock_left_by_a_run_that_died_is_broken(self, tmp_path, left_by):
        path = _keys(tmp_path, _OTHERS[0], _KEY)
        lock = tmp_path / ".ssh" / "authorized_keys.langalpha.lock"
        lock.mkdir()
        if left_by == "this script":
            (lock / "held").touch()
        os.utime(lock, (time.time() - 300, time.time() - 300))

        assert _remove(tmp_path) == "removed"
        assert path.read_text() == f"{_OTHERS[0]}\n"
        assert not lock.exists()

    def test_a_line_added_meanwhile_keeps_the_file_as_it_is(self, tmp_path):
        """An install appending while the file is rewritten loses nothing."""
        path = _keys(tmp_path, _OTHERS[0], _KEY)
        stub = tmp_path / "bin"
        stub.mkdir()
        # The second read, just before the rewrite, finds a line added since.
        (stub / "cksum").write_text(
            '#!/bin/sh\nn=$(cat "$HOME/n" 2>/dev/null); echo "$((n + 1))" > "$HOME/n"\n'
            f'[ "$n" = 1 ] && echo {shlex.quote(_OTHERS[1])} >> "$HOME/.ssh/authorized_keys"\n'
            "exec /usr/bin/cksum\n"
        )
        (stub / "cksum").chmod(0o755)

        run = subprocess.run(
            ["sh", "-c", remove_script(_KEY)],
            env={"HOME": str(tmp_path), "PATH": f"{stub}:/usr/bin:/bin"},
            capture_output=True,
            text=True,
        )

        assert run.returncode == 1
        assert path.read_text() == f"{_OTHERS[0]}\n{_KEY}\n{_OTHERS[1]}\n"

    def test_a_folder_that_takes_no_file_is_still_read(self, tmp_path):
        _keys(tmp_path, authorized_key_line(_KEY))
        (tmp_path / ".ssh").chmod(0o500)
        try:
            assert _converge(tmp_path, authorized_key_line(_KEY)) == "current"
        finally:
            (tmp_path / ".ssh").chmod(0o700)


class TestAdmits:
    @pytest.mark.parametrize(
        "login_from,address,admitted",
        [
            ([], "198.51.100.9", True),
            (["203.0.113.7"], "203.0.113.7", True),
            (["203.0.113.0/24"], "203.0.113.200", True),
            (["203.0.113.7"], "::ffff:203.0.113.7", True),
            (["203.0.113.7"], "127.0.0.1", True),
            (["203.0.113.7"], "::1", True),
            (["2001:db8::/32"], "2001:db8::5%eth0", True),
            (["203.0.113.7"], "203.0.113.8", False),
            (["203.0.113.7"], "", False),
        ],
        ids=[
            "unset",
            "listed",
            "in-network",
            "v4-mapped",
            "tunnel-v4",
            "tunnel-v6",
            "zoned",
            "unlisted",
            "unknown",
        ],
    )
    def test_a_line_admits_what_sshd_would(self, login_from, address, admitted):
        assert admits(login_from, address) is admitted


class TestLine:
    def test_unset_restricts_the_key_to_commands_and_forwards_to_loopback(self):
        """No terminal, agent or X11 forwarding or ~/.ssh/rc, and a forward only
        to 127.0.0.1, the host a preview's forward names, at any port."""
        assert authorized_key_line(_KEY) == (
            f'restrict,port-forwarding,permitopen="127.0.0.1:*" {_KEY}'
        )

    def test_the_older_line_for_an_sshd_that_predates_restrict(self):
        assert authorized_key_line(_KEY, restrict=False) == _BEFORE[0]
        assert authorized_key_line(_KEY, ["192.0.2.1"], restrict=False) == _BEFORE[1]

    @pytest.mark.parametrize(
        ("server_version", "takes"),
        [
            ("SSH-2.0-OpenSSH_9.6p1 Ubuntu-3ubuntu13", True),
            ("SSH-2.0-OpenSSH_7.2p2 Ubuntu-4ubuntu2.10", True),
            ("SSH-2.0-OpenSSH_10.0", True),
            ("SSH-2.0-OpenSSH_for_Windows_8.1", True),
            ("SSH-2.0-LangAlphaHelper_1.0", True),
            ("SSH-2.0-OpenSSH_7.1", False),
            ("SSH-2.0-OpenSSH_6.6.1p1 Ubuntu-2ubuntu2.13", False),
            ("SSH-2.0-OpenSSH_5.3", False),
            ("SSH-2.0-dropbear_2022.83", False),
        ],
    )
    def test_an_sshd_that_would_refuse_the_line_is_told_apart(
        self, server_version, takes
    ):
        assert restricts(server_version) is takes

    @pytest.mark.parametrize(
        ("login_from", "server_version", "takes"),
        [
            ((), "SSH-2.0-OpenSSH_7.1", True),
            ((), "SSH-2.0-OpenSSH_9.6p1", False),
            ((), "", False),
            ((), "SSH-2.0-dropbear_2022.83", True),
            (("192.0.2.1",), "SSH-2.0-dropbear_2022.83", False),
            # The helper takes either line, so the older one could not help.
            ((), "SSH-2.0-LangAlphaHelper_1.0", False),
        ],
    )
    def test_only_a_server_the_older_line_could_help_is_offered_it(
        self, login_from, server_version, takes
    ):
        assert may_take_older(login_from, server_version) is takes

    def test_set_admits_the_machine_itself_for_its_tunnel(self):
        assert authorized_key_line(_KEY, ["203.0.113.7"]).startswith(
            'from="203.0.113.7,127.0.0.1,::1",'
        )

    @pytest.mark.parametrize(
        "public_key,login_from",
        [
            (f"{_KEY}\nssh-rsa AAAAx", ()),
            (f'command="sh" {_KEY}', ()),
            (_KEY, ['203.0.113.7",command="sh']),
        ],
        ids=["two-lines", "options-in-the-key", "quote-in-a-source"],
    )
    def test_anything_sshd_would_read_as_more_is_refused(self, public_key, login_from):
        with pytest.raises(ValueError):
            authorized_key_line(public_key, login_from)


class TestSetting:
    def test_sources_are_normalized_as_sshd_matches_them(self):
        config = SSHConfig(
            login_from=[
                "203.0.113.7/32",
                " 203.0.113.7",
                "198.51.100.5/24",
                "2001:db8::1",
            ]
        )

        assert config.login_from == ["203.0.113.7", "198.51.100.0/24", "2001:db8::1"]

    def test_a_host_name_is_refused(self):
        """sshd does not resolve clients by name unless told to, so it would never match."""
        with pytest.raises(ValueError, match="not an IP address or network"):
            SSHConfig(login_from=["egress.example.com"])


class TestLineFor:
    """The one place the line for an sshd is chosen, for a start's convergence
    and for the line a refused probe offers alike."""

    @pytest.mark.parametrize(
        ("server_version", "login_from", "expected"),
        [
            ("SSH-2.0-OpenSSH_9.6p1", (), authorized_key_line(_KEY)),
            ("SSH-2.0-OpenSSH_7.1", (), _BEFORE[0]),
            ("SSH-2.0-OpenSSH_7.1", ("192.0.2.1",), _BEFORE[1]),
            ("SSH-2.0-dropbear_2022.83", (), _BEFORE[0]),
            ("SSH-2.0-dropbear_2022.83", ("192.0.2.1",), None),
            ("SSH-2.0-LangAlphaHelper_1.0", (), authorized_key_line(_KEY)),
        ],
        ids=[
            "current",
            "predates-restrict",
            "predates-restrict-from",
            "dropbear",
            "dropbear-from",
            "helper",
        ],
    )
    def test_each_sshd_gets_a_line_it_takes(self, server_version, login_from, expected):
        assert line_for(_KEY, login_from, server_version) == expected


class TestStart:
    """Each start converges the machine to the line its sshd takes."""

    @staticmethod
    def _runtime(key, server_version, login_from=("203.0.113.7",)):
        runtime = object.__new__(SSHRuntime)
        runtime._id = "c1"
        runtime._target = SimpleNamespace(host="m", label="u@m")
        runtime._login_from = login_from
        runtime._load_key = AsyncMock(return_value=key.export_private_key().decode())
        runtime._run = AsyncMock(return_value="updated\n")
        conn = MagicMock()
        conn.get_extra_info.side_effect = lambda name: (
            server_version if name == "server_version" else None
        )
        link = Link(runtime._target, conn)
        link.facts = HostFacts(
            uid=1000,
            user="u",
            home="/home/u",
            os="Linux",
            arch="x86_64",
            client_address="203.0.113.7",
        )
        return runtime, link

    @pytest.mark.asyncio
    async def test_a_dropbear_line_is_left_alone_when_the_addresses_are_limited(self):
        """Dropbear knows no ``from=`` and refuses a line with an option it
        does not know, so the older line with the addresses would lock the
        deployment out of a machine whose line works today."""
        key = asyncssh.generate_private_key("ssh-ed25519", comment="langalpha")
        runtime, link = self._runtime(key, "SSH-2.0-dropbear_2022.83")

        await runtime._ensure_key_line(link)

        runtime._run.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("server_version", "restrict"),
        [("SSH-2.0-OpenSSH_9.6p1", True), ("SSH-2.0-OpenSSH_6.6.1p1", False)],
        ids=["current", "predates-restrict"],
    )
    async def test_the_line_follows_the_sshd(self, server_version, restrict):
        key = asyncssh.generate_private_key("ssh-ed25519", comment="langalpha")
        public = key.export_public_key().decode().strip()
        runtime, link = self._runtime(key, server_version)

        await runtime._ensure_key_line(link)

        expected = authorized_key_line(public, ["203.0.113.7"], restrict=restrict)
        assert runtime._run.await_args.args[1] == converge_script(expected)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("server_version", "restrict"),
        [
            ("SSH-2.0-OpenSSH_9.6p1", True),
            ("SSH-2.0-OpenSSH_6.6.1p1", False),
            ("SSH-2.0-dropbear_2025.89", False),
        ],
        ids=["openssh", "predates-restrict", "dropbear"],
    )
    async def test_without_login_from_the_line_still_converges(
        self, server_version, restrict
    ):
        """A machine paired before the current line, or paired again beside
        an older one, gets the one current line at its next start."""
        key = asyncssh.generate_private_key("ssh-ed25519", comment="langalpha")
        public = key.export_public_key().decode().strip()
        runtime, link = self._runtime(key, server_version, login_from=())

        await runtime._ensure_key_line(link)

        expected = authorized_key_line(public, restrict=restrict)
        assert runtime._run.await_args.args[1] == converge_script(expected)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "server_version", ["SSH-2.0-SomeSSH_1.0", "SSH-2.0-LangAlphaHelper_1.0", ""]
    )
    async def test_a_server_whose_options_are_not_known_keeps_its_line(
        self, server_version
    ):
        """It took the line it has; a rewrite to one it may not take would
        lock the deployment out."""
        key = asyncssh.generate_private_key("ssh-ed25519", comment="langalpha")
        runtime, link = self._runtime(key, server_version, login_from=())

        await runtime._ensure_key_line(link)

        runtime._run.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("server_version", "told"),
        [("SSH-2.0-dropbear_2022.83", True), ("SSH-2.0-OpenSSH_9.6p1", False)],
        ids=["dropbear", "openssh"],
    )
    async def test_the_owner_is_told_when_the_line_cannot_hold_the_addresses(
        self, monkeypatch, server_version, told
    ):
        notes = []

        async def noticer(target, note):
            notes.append((target.label, note))

        monkeypatch.setattr(ssh_runtime, "_key_line_noticer", noticer)
        key = asyncssh.generate_private_key("ssh-ed25519", comment="langalpha")
        runtime, link = self._runtime(key, server_version)

        await runtime._ensure_key_line(link)

        [(label, note)] = notes
        assert label == "u@m"
        if told:
            assert "Dropbear" in note and "any address" in note
        else:
            assert note is None
