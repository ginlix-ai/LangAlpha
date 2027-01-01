"""What the SSH pairing tests share: keys, names, a pairing, the fake curl,
and the few Redis commands a pairing uses."""

import json
import time
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

from harness.config.core import SSHConfig
from src.server.services.ssh_pairing import script, state

_KEY = (
    "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl"
)
_OTHER_KEY = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIHVXzG7KIOqaXH6YHUnmlYDxqplyW8Ds"
# Another machine's, whole, for what parses a key rather than only stores it.
_SECOND_KEY = (
    "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAINtrK5WFrGlR2uf038jBnBgAvICChwc8DD1Mw46Bixsq"
)
_TUNNEL = "5b0f3c1e-8d2a-4c6b-9e7f-1a2b3c4d5e6f"
# What this deployment's gateway key names its machines' tunnels.
_TUNNEL_NAME = "tunnel-0a1b2c3d"
_SETTINGS = SSHConfig()


# Keeps its arguments, and the config it reads on its stdin when told to.
_FAKE_CURL = (
    'printf "%s\\n" "$@" >> "$HOME/curl-args"; '
    'case " $* " in *" -K - "*) cat > "$HOME/curl-config" ;; esac; '
)


def _pairing(*, token="abc", base="https://example.com", expires_in=15 * 60, **fields):
    return state.PairingState(
        token=token,
        user_id="u",
        base=base,
        expires_at=datetime.now(timezone.utc) + timedelta(seconds=expires_in),
        **fields,
    )


def _serve(monkeypatch, pairing=None, tunnel_name=_TUNNEL_NAME, tunnels=None):
    """The script's render for *pairing*, its key ours. *tunnels* says whether
    the deployment offers them, else that is left as it is."""

    async def load(token):
        return pairing if pairing is not None else _pairing(token=token)

    async def key(user_id):
        return {"public_key": f"{_KEY} langalpha"}

    monkeypatch.setattr(state, "load", load)
    monkeypatch.setattr(script, "ensure_client_key", key)
    monkeypatch.setattr(
        script, "deployment_tunnel_name", AsyncMock(return_value=tunnel_name)
    )
    if tunnels is not None:
        monkeypatch.setattr(script, "tunnels_enabled", lambda: tunnels)


def _fake_bin(tmp_path, fakes):
    """A PATH folder of sh stand-ins, one per command in *fakes*."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in fakes.items():
        (bin_dir / name).write_text(f"#!/bin/sh\n{body}\n")
        (bin_dir / name).chmod(0o755)
    return bin_dir


# Stand-ins for what a tunneled run reaches on a Linux machine, the service
# managers among them, so nothing here starts, stops or reads a real service.
# The report answers 202 to send the run off to tunnel, and then 200.
_TUNNEL_FAKES = {
    "uname": "echo Linux",
    "curl": _FAKE_CURL
    + """
case $(cat "$HOME/curl-config") in
  *'/tunnel"'*) printf 'tunnel_id=%s\\ngateway_host=gw.example\\ngateway_port=2022\\n' "$TID"
    printf 'known_hosts=[gw.example]:2022 ssh-ed25519 AAAAgateway\\n200' ;;
  *) n=$(( $(cat "$HOME/reports" 2>/dev/null || echo 0) + 1 )); echo $n > "$HOME/reports"
    if [ $((n % 2)) = 1 ]; then printf 'tunnel\\nIt connects out.\\n202'; else printf 'Connected.\\n200'; fi ;;
esac""",
    "ssh-keyscan": "echo localhost ssh-ed25519 AAAAmachine",
    "ssh-keygen": """
y=
while [ $# -gt 0 ]; do case $1 in -y) y=1 ;; -f) f=$2; shift ;; esac; shift; done
if [ -n "$y" ]; then echo "ssh-ed25519 AAAA$(cksum < "$f" | cut -d' ' -f1)"
else echo "key $$" > "$f" && echo "ssh-ed25519 AAAAx" > "$f.pub"; fi""",
    "ssh": "exit 0",
    "systemctl": 'echo "$*" >> "$HOME/systemctl.log"',
    "loginctl": "exit 0",
    "crontab": "exit 0",
    "launchctl": 'echo "$*" >> "$HOME/launchctl.log"; exit 1',
}


class _Redis:
    """The few hash commands a pairing uses, each transaction applied whole."""

    def __init__(self):
        self.hashes = {}

    async def hgetall(self, key):
        return dict(self.hashes.get(key, {}))

    def pipeline(self, transaction):
        assert transaction
        return _Pipeline(self)


class _Pipeline:
    def __init__(self, redis):
        self.redis, self.queued = redis, []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    def __getattr__(self, command):
        return lambda *args, **kwargs: self.queued.append((command, args, kwargs))

    async def execute(self):
        hashes, results = self.redis.hashes, []
        for command, args, kwargs in self.queued:
            key = args[0]
            if command == "exists":
                results.append(int(key in hashes))
            elif command == "hset":
                fields = kwargs.get("mapping") or {args[1]: args[2]}
                hashes.setdefault(key, {}).update(
                    {f.encode(): v.encode() for f, v in fields.items()}
                )
                results.append(len(fields))
            elif command == "hsetnx":
                fields = hashes.setdefault(key, {})
                results.append(int(args[1].encode() not in fields))
                fields.setdefault(args[1].encode(), args[2].encode())
            elif command == "hmget":
                fields = hashes.get(key, {})
                results.append([fields.get(f.encode()) for f in args[1]])
            elif command == "hdel":
                for field in args[1:]:
                    hashes.get(key, {}).pop(field.encode(), None)
                results.append(len(args) - 1)
            elif command == "pexpireat":
                if args[1] <= time.time() * 1000:
                    hashes.pop(key, None)
                results.append(1)
        return results


async def _store(*, expires_in=15 * 60, **fields):
    """A pairing as the mint left it, then the given fields as their writers would."""
    pairing = _pairing(expires_in=expires_in)
    minted = {
        "user_id": pairing.user_id,
        "base": pairing.base,
        "expires_at": pairing.expires_at.isoformat(),
    }
    await state._write(pairing, {"pairing": json.dumps(minted), **fields})
    return await state.load(pairing.token)
