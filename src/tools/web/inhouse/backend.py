"""What a crawler backend returns."""

from dataclasses import dataclass
from typing import Literal, Optional


FailureKind = Literal[
    "blocked",          # 401/451 — host permanently rejects us (403 falls through to Tier 2/3 because some Cloudflare configs return 403 to curl_cffi but 200 to Camoufox)
    "stealth_failed",   # Tier 3 reached but came back with no usable content
    "rate_limited",     # 429
    "infra_error",      # the host did not resolve or refused the connection at Tier 1
]


@dataclass
class CrawlOutput:
    """Raw output from a crawler backend."""

    title: str
    html: str
    markdown: str
    status: Optional[int] = None
    failure_kind: Optional[FailureKind] = None
