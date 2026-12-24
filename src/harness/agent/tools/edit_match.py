"""What the Edit tool says when ``old_string`` is not in the file.

Most misses are a misquote (a hyphen typed for the file's en dash, straight
quotes for curly ones, a dropped word) or a stale copy. A misquote of dashes or
quotes alone never reaches here: the backend resolves it under its lock
(``harness.core.edit_resolution``) and the Edit tool adds
``FOLDED_EDIT_NOTE``. Anything else gets the closest text the file holds now,
numbered as Read numbers it, to copy from (``not_found_error``), worked out from
the text the backend handed back with its not-found result.
"""

from __future__ import annotations

import re
from collections import Counter
from difflib import SequenceMatcher

from harness.agent.backends.read_window import format_cat_n
from harness.core.edit_resolution import SEARCH_MAX_CHARS, fold

FOLDED_EDIT_NOTE = (
    "old_string differed from the file only in dashes or quotes; "
    "new_string was written as you gave it."
)

CLOSEST_MIN_RATIO = 0.6
# A window as long as the old_string it stands for: past this many lines it
# would not fit the answer whole, and a cut window ends short of the text the
# model is told to copy.
CLOSEST_MAX_LINES = 40
# The shown window, numbers included: an Edit answer is never evicted for
# size, so it has to stay short.
CLOSEST_MAX_CHARS = 4_000
# Scoring is ``SequenceMatcher`` in pure Python. Each longest-match pass
# steps once per word of its window range and once per place the target
# holds that word, and a pass runs for every matching block it finds, so a
# window that matches the target in many short runs repeats that work once
# per run: quadratic where both repeat a few words throughout (CSV rows, a
# table, a repeated block), or where the match is hundreds of two-word runs.
# Each pass is charged that bound before it runs (``_BudgetedMatcher``),
# summed over the windows scored, and the search stops at the budget, about
# 50 ms of scoring on a laptop, so a file of near-identical windows answers
# in under 100 ms; prose, whose words rarely repeat and whose misquote leaves
# a few long runs, scores many windows within it.
CLOSEST_MAX_TOKENS = 1_500
_SCORE_BUDGET = 750_000
_TOKEN = re.compile(r"\w+|[^\w\s]")

_PLAIN = "ERROR: old_string is not in {path}. Read the file: it may have changed since you saw it."


def closest_window(text: str, old_string: str) -> tuple[int, list[str]] | None:
    """The run of ``text``'s lines most like ``old_string`` (as many lines as
    it has) and the 1-based number of its first line, or None when none
    scores ``CLOSEST_MIN_RATIO`` within the scoring budget, or showing one
    would not help: a file past ``SEARCH_MAX_CHARS``, an ``old_string`` past
    ``CLOSEST_MAX_LINES`` lines or ``CLOSEST_MAX_TOKENS`` words, a window past
    ``CLOSEST_MAX_CHARS``, or lines a copy could not match (a CRLF file,
    which Read shows without its ``\\r``).

    Scored by ``SequenceMatcher.ratio`` over words and punctuation, which
    weighs a dropped word or a changed line as a person would.
    """
    # Each check is cheaper than the next, the size checks before any scan.
    # An old_string twice the window cap is not searched: a window short
    # enough to show would rarely score against it.
    if len(text) > SEARCH_MAX_CHARS or len(old_string) > 2 * CLOSEST_MAX_CHARS:
        return None
    old_lines = old_string.splitlines()
    size = len(old_lines) or 1
    if size > CLOSEST_MAX_LINES or (size > 1 and "\r\n" in text):
        return None
    target = _tokens("\n".join(old_lines))
    if not target or len(target) > CLOSEST_MAX_TOKENS:
        return None
    # Numbered as Read numbers them.
    lines = text.splitlines()
    if not lines:
        return None
    per_line = [_tokens(line) for line in lines]
    need = Counter(target)

    # ``quick_ratio`` of every window, kept as the window slides: it bounds
    # ``ratio`` from above, so windows are scored best bound first and the
    # search stops at the first bound below the best ratio found.
    have: Counter[str] = Counter()
    common = held = 0
    bounds: list[tuple[float, int]] = []
    for at in range(max(len(lines) - size + 1, 1)):
        entering = range(min(size, len(lines))) if at == 0 else (at + size - 1,)
        leaving = () if at == 0 else (at - 1,)
        for i in leaving:
            for word in per_line[i]:
                have[word] -= 1
                held -= 1
                if have[word] < need[word]:
                    common -= 1
        for i in entering:
            for word in per_line[i]:
                if have[word] < need[word]:
                    common += 1
                have[word] += 1
                held += 1
        bound = 2 * common / (held + len(target))
        if bound >= CLOSEST_MIN_RATIO:
            bounds.append((bound, at))
    bounds.sort(key=lambda b: (-b[0], b[1]))

    matcher = _BudgetedMatcher(target, _SCORE_BUDGET)
    best_ratio = CLOSEST_MIN_RATIO
    best_at: int | None = None
    for bound, at in bounds:
        if bound < best_ratio or (best_at is not None and bound <= best_ratio):
            break
        ratio = matcher.ratio_of([word for words in per_line[at : at + size] for word in words])
        if ratio is None:
            break
        if ratio > best_ratio or (best_at is None and ratio >= best_ratio):
            best_ratio, best_at = ratio, at
    if best_at is None:
        return None
    shown = lines[best_at : best_at + size]
    # Each shown line adds its number, a tab and a newline (``format_cat_n``).
    if sum(len(line) for line in shown) + 8 * len(shown) - 1 > CLOSEST_MAX_CHARS:
        return None
    # Lines a copy can match: a separator other than "\n" that splitlines
    # breaks on (a lone "\r", a form feed) would make them a loop.
    if "\n".join(shown) not in text:
        return None
    return best_at + 1, shown


class _OverBudget(Exception):
    pass


class _BudgetedMatcher(SequenceMatcher):
    """``SequenceMatcher`` over a fixed target that charges every
    longest-match pass the most it can cost before running it, and stops
    when a search's budget is spent."""

    def __init__(self, target: list[str], budget: int) -> None:
        super().__init__(None, autojunk=False)
        self.set_seq2(target)
        self.left = budget
        self._cost = [0]

    def ratio_of(self, window: list[str]) -> float | None:
        """``ratio`` of ``window`` against the target, or None once the
        budget is spent (this window included)."""
        self.left -= len(window)
        if self.left < 0:
            return None
        # ``_cost[i]``: the steps a pass makes over ``window[:i]``, one per
        # word and one per place the target holds it.
        b2j = self.b2j
        cost = [0]
        total = 0
        for word in window:
            total += 1 + len(b2j.get(word, ()))
            cost.append(total)
        self._cost = cost
        self.set_seq1(window)
        try:
            return self.ratio()
        except _OverBudget:
            return None

    def find_longest_match(self, alo=0, ahi=None, blo=0, bhi=None):
        if ahi is None:
            ahi = len(self.a)
        self.left -= self._cost[ahi] - self._cost[alo]
        if self.left < 0:
            raise _OverBudget
        return super().find_longest_match(alo, ahi, blo, bhi)


def _tokens(text: str) -> list[str]:
    return _TOKEN.findall(fold(text))


def not_found_error(path: str, text: str | None, old_string: str) -> str:
    """The Edit tool's answer to an ``old_string`` that is not in ``path``."""
    window = closest_window(text, old_string) if text is not None else None
    if window is None:
        return _PLAIN.format(path=path)
    first, lines = window
    last = first + len(lines) - 1
    where = f"line {first}" if last == first else f"lines {first}-{last}"
    return (
        f"ERROR: old_string is not in {path}. Closest text there now, {where}:\n"
        f"{format_cat_n(lines, start_line_number=first)}\n"
        "Copy old_string from these lines exactly, without the numbers, and retry. "
        "If this is not the text you meant, Read the file: it may have changed since you saw it."
    )
