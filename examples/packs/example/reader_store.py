"""Each user's token for the sample reading service, in a JSON file.

A real credential kind keeps its credentials in the pack's Postgres table and
reads it on every call, so every worker sees a sign-in and a refusal at once,
and guards its invalidation with the row's version in the ``UPDATE``. This
sample keeps one file at ``$EXAMPLE_READER_STORE`` instead, so it needs no
table. Every worker writes it, so each read-modify-write holds an exclusive
``flock`` on a lock file beside it, and the version guard is checked under
that lock; a write replaces the whole file, so a reader never sees half of
one.

Each user's row also keeps the tenant the operator put them in, which the
argument source (``tenant.py``) fills into the service's calls, and the roles
the operator gave them, which the audience source (``audience.py``) reads to
say who the service is offered to; storing a token keeps both.

It imports nothing but the standard library, so it also runs as a script,
which is how a user's token and tenant are stored without an HTTP route that
takes them:

    echo -n "$TOKEN" | python examples/packs/example/reader_store.py store USER_ID
    echo -n "$TENANT" | python examples/packs/example/reader_store.py tenant USER_ID
"""

from __future__ import annotations

import fcntl
import json
import os
import sys
import tempfile
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

STORE_ENV = "EXAMPLE_READER_STORE"


@dataclass(frozen=True)
class Stored:
    token: str
    #: Changes with every store, so invalidating a version a call carried
    #: never touches a token stored since.
    version: str


def store_path() -> Path | None:
    path = os.environ.get(STORE_ENV, "").strip()
    return Path(path) if path else None


def _read(path: Path) -> dict[str, dict]:
    try:
        loaded = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    return loaded if isinstance(loaded, dict) else {}


def _write(path: Path, rows: dict[str, dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(rows, f)
    os.replace(tmp, path)


@contextmanager
def _locked(path: Path) -> Iterator[None]:
    # A lock file of its own: the store itself is replaced on every write, so
    # a lock on it would be held on a file no one opens any more.
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path.with_name(f"{path.name}.lock"), "a") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)


def _usable(row: object) -> Stored | None:
    if not isinstance(row, dict) or row.get("invalid"):
        return None
    token, version = row.get("token"), row.get("version")
    if not isinstance(token, str) or not token or not isinstance(version, str):
        return None
    return Stored(token=token, version=version)


def usable(path: Path, user_id: str) -> Stored | None:
    """``user_id``'s token, unless it is missing or was refused."""
    return _usable(_read(path).get(user_id))


def newest_usable(path: Path) -> Stored | None:
    """The token stored last of those not refused, whoever's it is: what the
    kind lends to list the service's tools (``credential.py`` says what that
    discloses)."""
    rows = sorted(
        (row for row in _read(path).values() if isinstance(row, dict)),
        key=lambda row: row.get("stored_at") or 0,
        reverse=True,
    )
    return next((stored for row in rows if (stored := _usable(row)) is not None), None)


def store(path: Path, user_id: str, token: str) -> str:
    """Keep ``token`` as ``user_id``'s, replacing any before it; returns its
    version."""
    version = uuid.uuid4().hex
    with _locked(path):
        rows = _read(path)
        row = {"token": token, "version": version, "stored_at": time.time()}
        before = rows.get(user_id)
        tenant = _tenant(before)
        if tenant is not None:
            row["tenant"] = tenant
        roles = _roles(before)
        if roles:
            row["roles"] = sorted(roles)
        rows[user_id] = row
        _write(path, rows)
    return version


def _tenant(row: object) -> str | None:
    tenant = row.get("tenant") if isinstance(row, dict) else None
    return tenant if isinstance(tenant, str) and tenant else None


def tenant_of(path: Path, user_id: str) -> str | None:
    """The tenant the operator put ``user_id`` in, None for none."""
    return _tenant(_read(path).get(user_id))


def put_in_tenant(path: Path, user_id: str, tenant: str) -> None:
    """Put ``user_id`` in ``tenant``, keeping their token."""
    with _locked(path):
        rows = _read(path)
        row = rows.get(user_id)
        rows[user_id] = {**(row if isinstance(row, dict) else {}), "tenant": tenant}
        _write(path, rows)


def _roles(row: object) -> frozenset[str]:
    roles = row.get("roles") if isinstance(row, dict) else None
    if not isinstance(roles, list):
        return frozenset()
    return frozenset(role for role in roles if isinstance(role, str) and role)


def roles_of(path: Path, user_id: str) -> frozenset[str]:
    """The roles the operator gave ``user_id``, none for none."""
    return _roles(_read(path).get(user_id))


def set_role(path: Path, user_id: str, role: str, *, held: bool) -> bool:
    """Give ``user_id`` the ``role``, or take it away, keeping the rest of
    their row; whether that changed what they hold."""
    with _locked(path):
        rows = _read(path)
        row = rows.get(user_id)
        row = dict(row) if isinstance(row, dict) else {}
        roles = _roles(row)
        changed = roles | {role} if held else roles - {role}
        if changed == roles:
            return False
        row["roles"] = sorted(changed)
        rows[user_id] = row
        _write(path, rows)
        return True


def invalidate(path: Path, user_id: str, version: str | None) -> bool:
    """Mark ``user_id``'s token refused if it is still the ``version`` a
    call carried; whether it was."""
    with _locked(path):
        rows = _read(path)
        row = rows.get(user_id)
        if not isinstance(row, dict) or row.get("invalid") or row.get("version") != version:
            return False
        row["invalid"] = True
        _write(path, rows)
        return True


def invalidate_version(path: Path, version: str) -> bool:
    """Mark the token of ``version`` refused, whoever's it is: the one lent
    to list the tools carries no user. Whether one was."""
    with _locked(path):
        rows = _read(path)
        for row in rows.values():
            if isinstance(row, dict) and not row.get("invalid") and row.get("version") == version:
                row["invalid"] = True
                _write(path, rows)
                return True
        return False


def main(argv: list[str]) -> int:
    if len(argv) != 2 or argv[0] not in ("store", "tenant"):
        print(
            "usage: reader_store.py store USER_ID  (the token on stdin)\n"
            "       reader_store.py tenant USER_ID  (the tenant on stdin)",
            file=sys.stderr,
        )
        return 2
    path = store_path()
    if path is None:
        print(f"{STORE_ENV} is not set", file=sys.stderr)
        return 1
    value = sys.stdin.read().strip()
    if not value:
        print(f"no {'token' if argv[0] == 'store' else 'tenant'} on stdin", file=sys.stderr)
        return 1
    if argv[0] == "store":
        store(path, argv[1], value)
        print(f"stored a reader token for {argv[1]}", file=sys.stderr)
    else:
        put_in_tenant(path, argv[1], value)
        print(f"put {argv[1]} in a tenant", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
