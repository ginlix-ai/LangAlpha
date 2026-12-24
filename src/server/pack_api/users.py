"""The account of a person a pack signs in by a route of its own: writing it
under a sign-in provider the pack declares (``ServerPart.auth_providers``,
each ``<pack>_<word>``), so it keeps the address the pack gives it, and
filling in what such an account lacks.

The base trusts the address a pack writes, since members are found by it: a
pack writes only an address it has verified, and writes the account before
it hands out a session (``create_user_from_auth`` says why)."""

from src.server.services.account_providers import AccountRefused as AccountRefused
from src.server.services.account_providers import (
    create_user_from_auth as create_user_from_auth,
)
from src.server.services.account_providers import fill_profile as fill_profile

__all__ = ["AccountRefused", "create_user_from_auth", "fill_profile"]
