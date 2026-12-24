"""The sign-in providers packs record on the accounts they write, and the
account a pack writes under one.

The sign-in sync (``POST /api/v1/auth/sync``) gives an account the signed
token's email whenever the two differ, which is right for an account the
sign-in server signed up: that server owns its address. A pack that signs
people in by a route of its own may hold the real address itself while the
sign-in server holds only a placeholder. It names the provider it records on
the accounts it writes (``ServerPart.auth_providers``, each ``<pack>_<word>``),
and those accounts keep the address the pack gave them.

The names are read from every pack on disk, running or not: a name is in the
rows, so an account keeps its address while its pack is left out of
``packs``. Only a running pack writes, so a write names a provider a running
pack declares, and touches only accounts recorded under that provider.
"""

from __future__ import annotations

import logging
from functools import lru_cache
from typing import Any, NamedTuple, NoReturn

from psycopg.pq import TransactionStatus

import src.packs as packs
from src.server.database import user as user_db
from src.utils.refusals import refused

logger = logging.getLogger(__name__)

#: The width of ``users.email``.
EMAIL_WIDTH = 255


class AccountRefused(RuntimeError):
    """A pack's account was not written: its provider is not one a running
    pack declares, the row is another provider's, or the address cannot be
    stored."""


class _Providers(NamedTuple):
    #: Every pack's on disk: the accounts that keep their address.
    kept: frozenset[str]
    #: The running packs': what a write may name.
    writable: frozenset[str]


@lru_cache(maxsize=8)
def _providers(declared: packs.Declared) -> _Providers:
    # Keyed on what the packs declare, so a test that runs other packs reads
    # its own names. Each name was checked where its pack loaded.
    return _Providers(
        kept=frozenset(name for _, names in declared.all for name in names),
        writable=frozenset(name for _, names in declared.running for name in names),
    )


def kept_email_providers() -> frozenset[str]:
    """The providers whose accounts keep the email they hold: every one a
    pack on disk declares, running or not."""
    return _providers(packs.declared("auth_providers")).kept


def _refuse_open_transaction(user_id: str, conn: Any, doing: str) -> None:
    """A caller's connection writes only where each statement commits as it
    runs: the cached profile is dropped once the call writes, and a commit
    of the caller's after that would let a turn cache the old profile again
    until it expires. A caller's mistake, not a fact about the account, so a
    ``ValueError`` as the pack API's other misuses are."""
    if conn is None or (
        conn.autocommit and conn.info.transaction_status == TransactionStatus.IDLE
    ):
        return
    refused(
        logger,
        "users.conn_in_transaction",
        "Did not %s account %s: the connection given is not in autocommit outside a "
        "transaction, so the write would commit after the cached profile is dropped",
        doing,
        user_id,
        key=user_id,
    )
    raise ValueError(
        "a connection passed to pack_api.users must be in autocommit and outside a "
        "transaction"
    )


def _refuse_undeclared(user_id: str, auth_provider: str, doing: str) -> None:
    if auth_provider in _providers(packs.declared("auth_providers")).writable:
        return
    refused(
        logger,
        "users.provider_undeclared",
        "Did not %s account %s under the sign-in provider %r: no running pack "
        "declares it in ServerPart.auth_providers, so the account would lose its "
        "address at the next sign-in",
        doing,
        user_id,
        auth_provider,
        key=auth_provider,
    )
    raise AccountRefused(
        f"no running pack declares the sign-in provider {auth_provider!r} "
        f"(ServerPart.auth_providers)"
    )


def _stored_email(user_id: str, email: str | None) -> str | None:
    """The address as the account stores it: stripped and lower-cased, as
    the sign-in server stores addresses; None for none."""
    if email is None or not (email := email.strip().lower()):
        return None
    if len(email) > EMAIL_WIDTH:
        refused(
            logger,
            "users.email_too_long",
            "Did not write account %s: its address is longer than the %d characters "
            "an account's email holds",
            user_id,
            EMAIL_WIDTH,
            key=user_id,
        )
        raise AccountRefused(
            f"the address is longer than the {EMAIL_WIDTH} characters an account's email holds"
        )
    return email


def _given(value: str | None) -> str | None:
    """A value as given, a blank one counting as none, so it never blanks
    out what the account holds."""
    return value if value is not None and value.strip() else None


def _refuse_taken(user_id: str, auth_provider: str, doing: str) -> NoReturn:
    refused(
        logger,
        "users.provider_taken",
        "Did not %s account %s under the sign-in provider %r: the account records "
        "another provider, or none and an address, so its sign-in owns it",
        doing,
        user_id,
        auth_provider,
        key=user_id,
    )
    raise AccountRefused(
        f"the account {user_id} is not one of the sign-in provider {auth_provider!r}"
    )


async def create_user_from_auth(
    user_id: str,
    *,
    auth_provider: str,
    email: str | None = None,
    name: str | None = None,
    avatar_url: str | None = None,
    timezone: str | None = None,
    locale: str | None = None,
    conn=None,
) -> dict[str, Any]:
    """Write the account ``user_id`` (the sign-in server's id for the
    person) under ``auth_provider``, a provider the pack declares in
    ``ServerPart.auth_providers``, and return its row. For what the pack is
    the source of: it replaces the email, name and picture given, where
    ``fill_profile`` only fills what the account lacks.

    A new row is made with what is given. An existing row is written only
    where it records ``auth_provider``, or records no provider (none, or a
    blank one) and holds no email (a stub no sign-in has given an address),
    which it then takes. Every value given replaces what the row holds, the
    time zone and locale included, so a pack passes only what it is the
    source of; a value left out (None, or a blank one) keeps the row's. From
    then on the account keeps this email when its person signs in: only the
    pack changes it. An account written with no address has none until the
    pack writes one, since its sign-in never supplies it. The address is
    stored stripped and lower-cased, as the sign-in server stores addresses.

    The pack owes the base two things, since the base trusts the address:

    - It writes only an address it has verified as the person's: members are
      found by it. An address another account already holds is not refused,
      and a lookup by it then finds neither account, so a pack that must not
      make that so checks before it writes.
    - It writes the account before it hands out a session: a sign-in that
      finds no row writes one under the sign-in server's provider and
      address, and this call then refuses that row as the sign-in's.

    Raises ``AccountRefused``, writing nothing, when ``auth_provider`` is
    not one a running pack declares, when the row is another provider's
    (one recording another provider, or none and an address), and when the
    address is longer than an account's email holds. A write drops the
    cached profile the agent's prompt reads the name, time zone and locale
    from. ``conn``, a connection of the caller's to write on, must be in
    autocommit and outside a transaction, so the write is committed before
    the cached profile is dropped; any other raises ``ValueError``, writing
    nothing.
    """
    _refuse_open_transaction(user_id, conn, "write")
    _refuse_undeclared(user_id, auth_provider, "write")
    row = await user_db.create_user_from_auth(
        user_id,
        email=_stored_email(user_id, email),
        name=_given(name),
        avatar_url=_given(avatar_url),
        auth_provider=auth_provider,
        timezone=_given(timezone),
        locale=_given(locale),
        own_rows_only=True,
        conn=conn,
    )
    if row is None:
        _refuse_taken(user_id, auth_provider, "write")
    await user_db.invalidate_user_profile_cache(user_id)
    return row


async def fill_profile(
    user_id: str,
    *,
    auth_provider: str,
    name: str | None,
    avatar_url: str | None,
    email: str | None = None,
    conn=None,
) -> bool:
    """Set the name, picture and email given on the account ``user_id``,
    each only where the row has none (NULL or blank), so a value already
    there, the person's own included, is never replaced; whether the row
    changed. For what the pack only offers where the account has nothing,
    where ``create_user_from_auth`` replaces what the pack is the source of.
    A value left out (None, or a blank one) is not filled. False for an
    account with no row.

    Only an account recorded under ``auth_provider``, a provider a running
    pack declares, is filled: on any other row, one with no provider (none,
    or a blank one) or one the sign-in server signed up included, nothing is
    written. An email filled in here is kept, and stored, as
    ``create_user_from_auth``'s is, under the same rules: only an address the pack has verified as the
    person's, and one another account already holds is not refused.

    Raises ``AccountRefused``, writing nothing, when ``auth_provider`` is
    not one a running pack declares, when the row is not under it, and when
    the address is longer than an account's email holds. The cached profile
    the agent's prompt reads the name from is dropped whenever the row is
    the caller's, changed or not, so a call repeated after one cut short
    before its drop still drops it. ``conn``, a connection of the caller's
    to write on, must be in autocommit and outside a transaction, so the
    write is committed before the cached profile is dropped; any other
    raises ``ValueError``, writing nothing.
    """
    _refuse_open_transaction(user_id, conn, "fill in")
    _refuse_undeclared(user_id, auth_provider, "fill in")
    changed = await user_db.fill_profile(
        user_id,
        auth_provider=auth_provider,
        name=_given(name),
        avatar_url=_given(avatar_url),
        email=_stored_email(user_id, email),
        conn=conn,
    )
    if changed is None:
        _refuse_taken(user_id, auth_provider, "fill in")
    return changed
