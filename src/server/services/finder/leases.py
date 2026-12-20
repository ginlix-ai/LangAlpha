"""Finder has its own wire format, database and Redis namespace.

Even a daemon worker from before Finder existed cannot admit this lease.
"""

import logging
from datetime import timedelta

from src.config.features import FeatureGate, org_value, system_flag
from src.server.auth import computer_token_core as core
from src.server.database import finder_leases as db
from src.server.services import account, features
from src.server.services.livefs import cache
from src.server.services.livefs.tokens import LivefsIdentity

logger = logging.getLogger(__name__)

KIND = core.Kind(
    prefix="finder1",
    key_tag=lambda computer: f"finder:{{{computer}}}",
    ttl=timedelta(minutes=15),
    rate_per_s=40,
    burst=400,
    client=cache.client,
    invalidation_client=cache.invalidation_client,
)


async def allowed(user_id: str) -> bool:
    current = await account.account_for(user_id)
    if current is None:
        raise account.AccountUnknown()
    flag = system_flag("finder_sync")
    if not flag.enabled or org_value(current.features, "finder_sync") is False:
        return False
    if flag.gate is FeatureGate.NONE:
        return True
    # An existing lease must stop working on the first request after opt-out.
    flags = await features.flags_for_account(user_id, current, fresh=True)
    return flags.get("finder_sync", False)


async def mint(computer_id: str, user_id: str) -> core.Minted | None:
    return await core.mint(
        KIND,
        computer_id,
        lambda digest, expiry: db.save(computer_id, user_id, digest, expiry),
    )


async def revoke(computer_id: str) -> None:
    await core.revoke(KIND, computer_id, lambda: db.delete(computer_id))


async def retire(computer_id: str) -> None:
    """A computer stop must complete even if row deletion fails. The token
    core still drops the mirror and the database refuses stopped computers.
    Explicit disconnects use revoke directly so the caller learns of errors.
    """
    try:
        await revoke(computer_id)
    except Exception as exc:
        logger.warning("Finder lease cleanup failed for computer %s (%s)", computer_id, type(exc).__name__)


async def authenticate(authorization: str) -> LivefsIdentity:
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer":
        raise core.Refused
    computer, digest = core.parse(token, KIND.prefix)
    admitted = await core.admit(
        KIND,
        computer,
        digest,
        lambda: db.load(computer),
        lambda row: [row["user_id"], row["root_dir"]],
    )
    return LivefsIdentity(computer, *admitted.who)
