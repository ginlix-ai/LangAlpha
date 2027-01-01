"""The line that lets the deployment log in to a machine its owner adds.

The client key authorizes the deployment on every machine the user adds, so
its line narrows what the key can do to what the deployment does with it:
commands and SFTP, and local forwarding only to the machine's own
127.0.0.1, which is how a preview reaches a port there; no terminal, agent
or X11 forwarding, and no ``~/.ssh/rc``. Remote forwarding stays open, since
``port-forwarding`` turns both kinds on and limiting it takes OpenSSH 7.8;
the key runs commands as the user anyway. Once the deployment names the
addresses its connections come from (``SSHConfig.login_from``), logins come
only from those and from the machine itself, which is where a tunnel
delivers them. Logins to a dialed machine are then admitted only from those
sources.

``restrict`` and ``port-forwarding`` need OpenSSH 7.2 or later, and Dropbear
has no ``port-forwarding``: either refuses the whole line, and with it the
key. A machine whose sshd names itself as one of those gets the older line
instead, which turns off only agent and X11 forwarding (:func:`line_for`).
Dropbear has no ``from=`` either, so with ``login_from`` set it has no line
at all that keeps it.

The line is written by whatever installs the key: the pairing script, which
makes it the only line for the key (``converge_script``) and, on an sshd
that refuses it, puts the older one in its place, or the command the user
runs by hand, which adds it when absent. Each create and start brings the
machine's lines for the key to the one its sshd takes (:func:`converged_line`),
so a change to ``login_from`` or to the line reaches the machines already
added, and a removal takes them away again (``remove_script``) when no other
computer of the owner's logs in to the machine as that user. A line the owner
changed by hand is theirs, and is never replaced by a broader one.
"""

from __future__ import annotations

import ipaddress
import re
import shlex
from collections.abc import Sequence

# Where a tunnel's connections reach sshd: the machine's own ssh client
# forwards them to localhost.
LOOPBACK = ("127.0.0.1", "::1")
# Everything off, then forwarding back on to 127.0.0.1 at any port, the one
# host the server forwards to (``Link.forward``). sshd matches the host as
# written, with no lookup, so "localhost" would not pass.
_OPTIONS = 'restrict,port-forwarding,permitopen="127.0.0.1:*"'
# The line before ``restrict``, which an sshd that predates it still gets.
_LEGACY_OPTIONS = "no-agent-forwarding,no-X11-forwarding"
# How Dropbear names itself in its handshake ("SSH-2.0-dropbear_2022.83").
_DROPBEAR = "SSH-2.0-dropbear"
# The helper app's own sshd, as ``_ssh_connect.HELPER_ID_PREFIX`` names it.
_HELPER = "SSH-2.0-LangAlphaHelper_"
# How an OpenSSH sshd names itself in its handshake ("SSH-2.0-OpenSSH_9.6p1",
# "SSH-2.0-OpenSSH_for_Windows_8.1").
_OPENSSH = re.compile(r"SSH-2\.0-OpenSSH_(?:for_Windows_)?(\d+)\.(\d+)")
_KEY = re.compile(r"^[A-Za-z0-9@.-]+ [A-Za-z0-9+/=]+( [A-Za-z0-9@._-]+)?$")


def authorized_key_line(
    public_key: str, login_from: Sequence[str] = (), *, restrict: bool = True
) -> str:
    """The line for ``public_key`` ("ssh-ed25519 AAAA... comment").

    ``restrict`` False is the older line, for an sshd :func:`restricts` says
    would refuse the current one (:func:`line_for`).

    Raises:
        ValueError: The key is not one line of the shape a generated key has,
            or a source is not an address or network, either of which could
            carry text a shell or sshd would read as more.
    """
    key = public_key.strip()
    if not _KEY.fullmatch(key):
        raise ValueError("The public key is not a single OpenSSH key line.")
    for source in login_from:
        ipaddress.ip_network(source, strict=False)
    options = _OPTIONS if restrict else _LEGACY_OPTIONS
    if login_from:
        options = f'from="{",".join([*login_from, *LOOPBACK])}",{options}'
    return f"{options} {key}"


def restricts(server_version: str) -> bool:
    """Whether the server that sent ``server_version`` in its handshake takes
    the current line: anything but an OpenSSH older than 7.2 or a Dropbear.

    LangAlpha's helper keeps the line in its own folder and reads only the
    key from it, so it takes either.
    """
    if is_dropbear(server_version):
        return False
    found = openssh_version(server_version)
    return found is None or found >= (7, 2)


def known_to_restrict(server_version: str) -> bool:
    """Whether the server is an OpenSSH known to take the current line (7.2 or
    later). Any other may refuse it, so a pairing that finds the key refused
    there tries the older line before it gives up."""
    found = openssh_version(server_version)
    return found is not None and found >= (7, 2)


def may_take_older(login_from: Sequence[str], server_version: str) -> bool:
    """Whether a server that turned the current line away may take the older
    one: any that answered but an OpenSSH known to take the current, and
    Dropbear only while no ``login_from`` asks for ``from=``. The helper's
    takes either line, so a refusal there is not the line's form."""
    if (
        not server_version
        or known_to_restrict(server_version)
        or server_version.startswith(_HELPER)
    ):
        return False
    return not (login_from and is_dropbear(server_version))


def is_dropbear(server_version: str) -> bool:
    """Whether ``server_version`` is a Dropbear sshd's handshake."""
    return server_version.startswith(_DROPBEAR)


def openssh_version(server_version: str) -> tuple[int, int] | None:
    """The version of the OpenSSH sshd that sent ``server_version``, or None
    for any other server."""
    found = _OPENSSH.match(server_version)
    return None if found is None else (int(found[1]), int(found[2]))


def line_for(
    public_key: str, login_from: Sequence[str], server_version: str
) -> str | None:
    """The line for ``public_key`` that the sshd which sent ``server_version``
    takes, None when no line it takes keeps ``login_from``.

    Dropbear refuses a line holding any option it does not know, and knows
    no ``from=`` (``svr-authpubkeyoptions.c``), so with ``login_from`` set
    it gets no line: the one it has stays as it is rather than be rewritten
    into one it would refuse, or one that drops the addresses.

    Raises:
        ValueError: As for :func:`authorized_key_line`.
    """
    if restricts(server_version):
        return authorized_key_line(public_key, login_from)
    if login_from and is_dropbear(server_version):
        return None
    return authorized_key_line(public_key, login_from, restrict=False)


def converged_line(
    public_key: str, login_from: Sequence[str], server_version: str
) -> str | None:
    """The line a create or start makes the machine's lines for the key, None
    to leave them as they are.

    :func:`line_for`, on the sshds whose options are known: OpenSSH and
    Dropbear. Any other server took the line it has, and a rewrite to one it
    may not take would lock the deployment out of it.

    Raises:
        ValueError: As for :func:`authorized_key_line`.
    """
    if openssh_version(server_version) is None and not is_dropbear(server_version):
        return None
    return line_for(public_key, login_from, server_version)


def admits(login_from: Sequence[str], address: str) -> bool:
    """Whether the line made from ``login_from`` lets in a login from ``address``.

    ``address`` is where the machine sees the connection come from
    (``$SSH_CONNECTION``), the address sshd matches ``from=`` against.
    """
    if not login_from:
        return True
    try:
        ip = ipaddress.ip_address(address.split("%", 1)[0])
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return any(
        ip in ipaddress.ip_network(source, strict=False)
        for source in (*login_from, *LOOPBACK)
    )


def converge_script(line: str) -> str:
    """Make ``line``, an :func:`authorized_key_line`, the only line in
    ``~/.ssh/authorized_keys`` that holds its key.

    Prints ``current``, ``updated``, ``absent`` (the login came by another
    file, which is left alone) or ``skipped``: a link, a file this account
    does not own (as a managed one is), or a line for the key the owner
    changed, by commenting it out or giving it options of their own, which
    is theirs to keep. Only a line as this module writes it, current or
    older (``restrict`` False, or from before ``restrict``), or the key
    bare, is ours to replace, and one with ``from=`` only when its list ends
    with the machine's own addresses, as this module writes it, and only by
    a line with ``from=`` too: an owner narrows ours by putting a ``from=``
    of their own before it.
    The file is replaced whole, and only when the new one holds every other
    line byte for byte, so a failure part way, or a grep that reads the file
    as binary, leaves it as it was. Rewrites on one login take turns, and
    one that finds the file changed since it read it leaves it alone.
    """
    # Options, key type, key, comment: the options hold no spaces.
    _, key_type, blob, *_ = line.split()
    return _rewrite_script(key_type, blob, line)


def remove_script(public_key: str) -> str:
    """Take every line for ``public_key`` out of ``~/.ssh/authorized_keys``.

    Prints ``removed``, ``absent`` or ``skipped``, each as for
    :func:`converge_script`, whose checks it shares: a line the owner changed
    keeps the whole file as it was, and the file stays when no line is left.

    Raises:
        ValueError: As for :func:`authorized_key_line`.
    """
    if not _KEY.fullmatch(public_key.strip()):
        raise ValueError("The public key is not a single OpenSSH key line.")
    key_type, blob, *_ = public_key.split()
    return _rewrite_script(key_type, blob, None)


def _rewrite_script(key_type: str, blob: str, line: str | None) -> str:
    """The file with no line for the key but ``line``, when one is given."""
    keep = line is not None
    # Set when ``line`` admits any address, which never replaces a line
    # with from=; a removal takes such a line all the same.
    wide = "1" if keep and not line.startswith("from=") else ""
    # A from= list this module writes ends with the machine's own addresses;
    # one that does not is the owner's, and a rewrite keeps it.
    owned_from = (
        f"        case $a in *,{','.join(LOOPBACK)}) ;; *) exit 3 ;; esac\n" if keep else ""
    )
    k = f"k={shlex.quote(line)}\n" if keep else ""
    current = (
        'if [ "$m" = 1 ] && grep -aqxF -- "$k" "$f"; then echo current; exit 0; fi\n'
        if keep
        else ""
    )
    append = (
        """printf '%s\\n' "$k" >> "$t" || { rm -f "$t"; echo "Could not rewrite $f" >&2; exit 1; }\n"""
        if keep
        else ""
    )
    return f"""\
f="$HOME/.ssh/authorized_keys"
{k}y={shlex.quote(key_type)}
b={shlex.quote(blob)}
o={shlex.quote(_OPTIONS)}
p={shlex.quote(_LEGACY_OPTIONS)}
w={wide}
if [ -L "$f" ] || [ ! -f "$f" ] || [ ! -O "$f" ]; then echo skipped; exit 0; fi
LC_ALL=C; export LC_ALL
umask 077
# One rewrite at a time, or two that overlap each put back the line the other
# took out. A folder that takes no new file is read but never rewritten. The
# lock is a folder, which a script from before ``held`` waits on too, and the
# run that makes the file in it exclusively (noclobber) holds it: a uutils
# mkdir reports success for a folder another run made at the same moment.
if [ -w "${{f%/*}}" ]; then
  l="$f.langalpha.lock"
  i=0
  until mkdir "$l" 2>/dev/null && (set -C && : > "$l/held") 2>/dev/null; do
    i=$((i + 1))
    [ "$i" -le 10 ] || {{ echo "Could not lock $f to rewrite it" >&2; exit 1; }}
    # A lock a minute old was left by a run that died.
    if [ -n "$(find "$l" -prune -mmin +1 2>/dev/null)" ]; then
      rm -f "$l/held"; rmdir "$l" 2>/dev/null
    fi
    [ -d "$l" ] && sleep 1
  done
  trap 'rm -f "$l/held"; rmdir "$l" 2>/dev/null' EXIT
  trap 'exit 1' HUP INT TERM
fi
s=$(cksum < "$f")
m=$(grep -acF -- "$b" "$f")
[ $? -le 1 ] || {{ echo "Could not read $f" >&2; exit 1; }}
[ "$m" -gt 0 ] || {{ echo absent; exit 0; }}
# Ours: the key bare, or with either set of options authorized_key_line
# writes. The options are matched as written: the current ones hold a "*".
grep -aF -- "$b" "$f" | (
  set -f
  while IFS= read -r l; do
    set -- $l
    case $1 in
      "$y") [ "$2" = "$b" ] || exit 3 ;;
      "$o"|"$p") [ "$2 $3" = "$y $b" ] || exit 3 ;;
      from=\\"*\\","$o"|from=\\"*\\","$p")
        [ -z "$w" ] || exit 3
        a=${{1#from=\\"}}; a=${{a%\\","$o"}}; a=${{a%\\","$p"}}
        case $a in *\\"*) exit 3 ;; esac
{owned_from}        [ "$2 $3" = "$y $b" ] || exit 3 ;;
      *) exit 3 ;;
    esac
  done
)
[ $? = 0 ] || {{ echo skipped; exit 0; }}
{current}# A file with no bytes has no lines, rather than one missing its newline.
lines() {{
  [ -s "$1" ] || {{ echo 0; return; }}
  n=$(($(wc -l < "$1"))); [ "$(tail -c 1 "$1" | wc -l)" -eq 1 ] || n=$((n + 1)); echo $n
}}
t="$f.langalpha.$$"
grep -avF -- "$b" "$f" > "$t"
[ $? -le 1 ] || {{ rm -f "$t"; echo "Could not read $f" >&2; exit 1; }}
# grep ends every line it prints with a newline, the last one included.
kept=$(($(wc -c < "$t")))
ours=$(($(grep -aF -- "$b" "$f" | wc -c)))
whole=$(($(wc -c < "$f")))
[ "$(tail -c 1 "$f" | wc -l)" -eq 1 ] || whole=$((whole + 1))
{append}if [ "$(lines "$t")" -ne $(($(lines "$f") - m{" + 1" if keep else ""})) ] || [ $((kept + ours)) -ne "$whole" ]; then
  rm -f "$t"
  echo "Left $f as it was: grep did not read its other lines back whole" >&2
  exit 1
fi
# A line added meanwhile, by hand or by an install, is not ours to drop.
if [ "$(cksum < "$f")" != "$s" ]; then
  rm -f "$t"
  echo "Left $f as it was: it changed while it was being rewritten" >&2
  exit 1
fi
if chmod 600 "$t" && mv -f "$t" "$f"; then
  command -v restorecon >/dev/null 2>&1 && restorecon "$f" 2>/dev/null
  echo {"updated" if keep else "removed"}
else
  rm -f "$t"
  echo "Could not rewrite $f" >&2
  exit 1
fi
"""
