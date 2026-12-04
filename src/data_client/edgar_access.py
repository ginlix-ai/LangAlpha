"""What every EDGAR read in data_client shares: the name SEC asks each client to send, whether edgar_engine can
run here, and whether a failure means EDGAR has no such company.
"""

from __future__ import annotations

import logging
import os
import re

logger = logging.getLogger(__name__)

_MISSING = ("EDGAR_IDENTITY is not set to a usable name and email: SEC asks every client to name itself as its "
            "User-Agent, in ASCII and not at a placeholder domain, so no EDGAR request is sent without one")
# Domains reserved so they never reach anyone (RFC 2606, RFC 6761): an address there is a placeholder, never a contact.
_RESERVED_TLDS = frozenset({"test", "example", "invalid", "localhost"})
_EXAMPLE_DOMAINS = ("example.com", "example.net", "example.org")
_EMAIL_DOMAIN = re.compile(r"@([A-Za-z0-9.-]+)")
_warned = False


def _placeholder(identity: str) -> bool:
    """Whether an email in *identity* is at a reserved domain: a reserved top-level domain, or an example domain or
    a subdomain of one."""
    for domain in _EMAIL_DOMAIN.findall(identity):
        domain = domain.strip(".").lower()
        if domain.rsplit(".", 1)[-1] in _RESERVED_TLDS or any(
            domain == example or domain.endswith("." + example) for example in _EXAMPLE_DOMAINS
        ):
            return True
    return False


def usable_edgar_identity(value: str | None) -> str | None:
    """*value* stripped when it can name a client to EDGAR: set, ASCII and printable (an HTTP header carries it),
    with no email at a reserved domain; None otherwise."""
    identity = (value or "").strip()
    if identity and identity.isascii() and identity.isprintable() and not _placeholder(identity):
        return identity
    return None


class EdgarIdentityMissing(RuntimeError):
    """EDGAR_IDENTITY is not set, so a direct sec.gov request is not sent."""


def edgar_identity() -> str | None:
    """EDGAR_IDENTITY, the name and email SEC asks every client to send as its User-Agent, stripped and written back
    so edgartools sends the same header; None when it is unset, blank, not ASCII (no HTTP header can carry it) or at
    a reserved domain. Then the variable is removed, so edgartools refuses with its own IdentityNotSetError instead
    of sending it: no request goes out under a placeholder. The first miss logs a warning."""
    global _warned
    identity = usable_edgar_identity(os.environ.get("EDGAR_IDENTITY"))
    if identity:
        os.environ["EDGAR_IDENTITY"] = identity
        return identity
    os.environ.pop("EDGAR_IDENTITY", None)
    if not _warned:
        _warned = True
        logger.warning(_MISSING)
    return None


def apply_edgar_identity() -> None:
    """Settle EDGAR_IDENTITY for edgartools before it reads EDGAR: written back stripped when usable, removed
    otherwise, so edgartools never sends a placeholder."""
    edgar_identity()


def edgar_headers() -> dict[str, str]:
    """The headers of a direct sec.gov request: the declared User-Agent. Raises EdgarIdentityMissing when
    EDGAR_IDENTITY is not set."""
    identity = edgar_identity()
    if identity is None:
        raise EdgarIdentityMissing(_MISSING)
    return {"User-Agent": identity}


def engine_available() -> bool:
    """Whether edgar_engine and the edgartools it reads EDGAR with are installed here (a sandbox image built
    before edgartools joined its packages ships the engine without it)."""
    try:
        import edgar  # noqa: F401
        import edgar_engine  # noqa: F401
    except ImportError:
        return False
    return True


def unknown_company(exc: BaseException) -> bool:
    """Whether *exc* says EDGAR has no such company: edgartools' NotFoundError for a ticker it cannot map to a
    CIK, or EDGAR's 404 for the submissions of a CIK it does not know."""
    from edgar.exceptions import NotFoundError

    if isinstance(exc, NotFoundError):
        return True
    response, request = getattr(exc, "response", None), getattr(exc, "request", None)
    return getattr(response, "status_code", None) == 404 and "/submissions/" in str(getattr(request, "url", ""))


def filing_url(cik: int | str, accession: str) -> str:
    """The sec.gov index page of a filing: the link a model cites for what the filing states."""
    return f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{accession.replace('-', '')}/{accession}-index.htm"
