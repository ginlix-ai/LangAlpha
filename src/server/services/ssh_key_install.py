"""Putting the deployment's key on a machine: the line every install writes,
its older form for an sshd that refuses it, the command that adds it by hand,
and what to tell an owner whose sshd refused it."""

from __future__ import annotations

import re
from typing import Dict, Optional, Sequence

from harness.config.core import SSHConfig
from harness.core.sandbox.providers._ssh_authorized_key import (
    authorized_key_line,
    converge_script,
    is_dropbear,
    line_for,
    may_take_older,
    restricts,
)
from harness.core.sandbox.providers.ssh_errors import SSHConnectError

__all__ = [
    "authorized_keys_command",
    "converge_script",
    "install_line",
    "key_install",
    "key_line_refused",
    "may_take_older",
    "older_install_line",
]

# A key line's characters: the key's base64, its type and comment, and the
# options' address list and permitopen port wildcard, whose double quotes the
# command escapes. Inside the quotes nothing expands a "*".
_QUOTABLE_LINE = re.compile(r'[A-Za-z0-9+/=@._ ,:"*-]+')


def install_line(public_key: str, settings: SSHConfig) -> str:
    """The line every install writes for ``public_key``: the pairing script,
    the command run by hand and LangAlpha's helper alike.

    Raises:
        ValueError: As for :func:`authorized_key_line`.
    """
    return authorized_key_line(public_key, settings.login_from)


def older_install_line(public_key: str, settings: SSHConfig) -> str:
    """The line the pairing script puts in place of :func:`install_line` on a
    server that turned that one away and may take this (``may_take_older``):
    the older form, with only agent and X11 forwarding off.

    Raises:
        ValueError: As for :func:`authorized_key_line`.
    """
    return authorized_key_line(public_key, settings.login_from, restrict=False)


def authorized_keys_command(line: str) -> str:
    """Adds the key's line to the login account once, however often it is run.

    A file whose last line has no newline gets one first, or the line would
    be appended to that one and both keys stop working. It runs under
    ``sh -c`` so a fish or csh login shell runs it as well, which is why the
    line, ours, must hold nothing either shell would read as quoting but the
    double quotes escaped here, which neither reads inside single quotes. An
    older line for the key is left; the computer's next start replaces it.
    """
    if not _QUOTABLE_LINE.fullmatch(line):
        raise ValueError("The key line holds characters the command cannot quote.")
    quoted = line.replace('"', '\\"')
    return (
        f'sh -c \'k="{quoted}"; f=~/.ssh/authorized_keys; '
        "mkdir -p ~/.ssh && chmod 700 ~/.ssh && "
        '{ grep -qxF "$k" "$f" 2>/dev/null || '
        '{ [ -s "$f" ] && [ -n "$(tail -c 1 "$f")" ] && echo >> "$f"; '
        'echo "$k" >> "$f"; }; } && chmod 600 "$f"\''
    )


def key_install(key: Dict[str, str], settings: SSHConfig) -> Dict[str, str]:
    """``key``, from ``ensure_client_key``, with the command that installs it."""
    line = install_line(key["public_key"], settings)
    return {**key, "authorized_keys_command": authorized_keys_command(line)}


def key_line_refused(
    failure: SSHConnectError,
    public_key: str,
    login_from: Sequence[str],
    *,
    username: str,
    host: str,
) -> Optional[SSHConnectError]:
    """A refused key (``auth_failed``) on an sshd that predates the line every
    install writes, worded for its owner; None for any other sshd.

    Such a server drops the whole line over an option it does not know
    (``restrict`` before OpenSSH 7.2, ``port-forwarding`` on Dropbear), so its
    owner is told so, and given the line a start would converge it to
    (``line_for``), unless there is none.
    """
    if restricts(failure.server_version):
        return None
    line = line_for(public_key, login_from, failure.server_version)
    dropbear = is_dropbear(failure.server_version)
    server = "is Dropbear" if dropbear else "is older than OpenSSH 7.2"
    message = (
        f"{username}@{host} did not accept our key. Its SSH server {server}, "
        "which turns away the whole line we add for the key, because the line holds "
        "options it does not know (restrict, port-forwarding). Update it to "
        "OpenSSH 7.2 or later, then try again"
    )
    if line is None:
        message += (
            ". Dropbear also cannot limit the addresses a key logs in from, "
            "which this server requires of its key."
        )
    else:
        message += (
            f". Or run this on the machine as {username}, which adds a line it "
            "takes, with only agent and X11 forwarding turned off, then try "
            f"again: {authorized_keys_command(line)}"
        )
    return SSHConnectError(
        "key_line_refused", message, server_version=failure.server_version
    )
