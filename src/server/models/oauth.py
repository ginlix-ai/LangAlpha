"""The status a client reads for a subscription connection."""

from datetime import datetime
from typing import Any, Literal, Mapping, Optional

from pydantic import BaseModel

from src.server.services.oauth_health import ConnectionState, connection_state
from src.server.services.oauth_providers import SUBSCRIPTIONS


def _iso(value: Optional[datetime]) -> Optional[str]:
    return value.isoformat() if value else None


class OAuthStatus(BaseModel):
    # ``connected`` stays "a connection is stored", as older clients read it;
    # ``state`` says whether it still works.
    connected: bool
    computer_id: str | None = None
    relay_enabled: bool = False
    relay_revision: str | None = None
    relay_method: Literal["official", "codex"] | None = None
    state: ConnectionState
    account_id: Optional[str] = None
    email: Optional[str] = None
    plan_type: Optional[str] = None
    #: The plan's name after its account's (``Plus`` of ChatGPT Plus), None for a code with none known.
    plan_name: Optional[str] = None
    expires_at: Optional[str] = None
    needs_reauth_at: Optional[str] = None
    last_error_code: Optional[str] = None

    @classmethod
    def from_row(cls, row: Optional[Mapping[str, Any]], provider: str) -> "OAuthStatus":
        """From ``provider``'s ``user_oauth_tokens`` row, or None when nothing is stored."""
        state = connection_state(row)
        if not row:
            return cls(connected=False, state=state)
        flagged = state == "needs_reauth"
        return cls(
            connected=True,
            computer_id=row.get("computer_id"),
            relay_method=row.get("relay_method"),
            state=state,
            account_id=row.get("account_id"),
            email=row.get("email"),
            plan_type=row.get("plan_type"),
            plan_name=SUBSCRIPTIONS[provider].plan_name(row.get("plan_type")),
            expires_at=_iso(row.get("expires_at")),
            needs_reauth_at=_iso(row.get("needs_reauth_at")),
            # Only meaningful while flagged.
            last_error_code=row.get("last_error_code") if flagged else None,
        )
