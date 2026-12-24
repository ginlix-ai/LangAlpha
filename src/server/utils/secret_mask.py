"""How much of a stored secret a settings screen may show.

A fixed "first 3, last 4" gives away most of a short secret, so the visible
part is sized to the secret instead: nothing under ``MIN_MASKABLE_LENGTH``,
and above it at most a quarter of the characters, capped at 3 leading and 4
trailing.
"""

MIN_MASKABLE_LENGTH = 20
_MAX_PREFIX = 3
_MAX_SUFFIX = 4


def visible_ends(secret: str) -> tuple[str, str] | None:
    """The leading and trailing characters safe to show, or None to show none."""
    n = len(secret)
    if n < MIN_MASKABLE_LENGTH:
        return None
    budget = min(_MAX_PREFIX + _MAX_SUFFIX, n // 4)
    prefix = min(_MAX_PREFIX, budget - 2)
    return secret[:prefix], secret[n - (budget - prefix):]
