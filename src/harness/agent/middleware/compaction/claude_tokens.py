"""Local Claude estimates for text the provider has not measured.

The fits and bounds come from the source-held-out table and prose trials in
langalpha-evals/token_counting/validation. Message framing is paid once, even
when a tool result interleaves explanation and multiple data tables.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterator
from itertools import chain

import tiktoken

_NON_ASCII = re.compile(r"[^\x00-\x7f]+")
_HAN = re.compile("[一-鿿㐀-䶿]+")
_KANA = re.compile("[ぁ-ヿ]")
_WORD = re.compile("[a-zA-Z]+")
_PADDING = re.compile(" {2,}")
_DIGIT = re.compile("[0-9]")
_NUMBER = re.compile(r"[-+]?\d+(?:\.\d*)?(?:[eE][-+]?\d+)?%?")


def _row(line: str) -> tuple[str, int] | None:
    """Adjacent rows must agree on the separator and width."""
    if not _DIGIT.search(line):
        return None
    line = line.strip()
    if line.startswith("{") and line.endswith("}"):
        # A single timestamp can contain several colon-digit pairs. Count
        # complete numeric values, including strings from CSV exports.
        try:
            fields = json.loads(line)
        except (ValueError, RecursionError):
            return None
        numbers = sum(
            type(value) in (int, float) or (isinstance(value, str) and bool(_NUMBER.fullmatch(value)))
            for value in fields.values()
        )
        return ("json", len(fields)) if numbers >= 2 else None
    if "|" in line:
        sep = "|"
    elif "\t" in line:
        sep = "\t"
    elif "," in line:
        sep = ","
    elif "  " in line:
        sep = "  "
    else:
        return None
    cells = _PADDING.split(line) if sep == "  " else line.strip("|").split(sep)
    if len(cells) < 3:
        return None
    numbers = sum(bool(_NUMBER.fullmatch(cell.strip(' "'))) for cell in cells)
    if numbers >= 2 and numbers * 3 >= len(cells):
        return sep, len(cells)
    return None


def _blocks(text: str) -> Iterator[tuple[str, bool]]:
    """Keep newlines and headers. Only runs of three or more data rows get a table estimate."""
    start = offset = run = length = 0
    shape = None
    if text.count("\n") >= 2:
        # An empty last row flushes a table that ends at the message boundary.
        for line in chain(text.splitlines(keepends=True), ("",)):
            row = _row(line)
            if row != shape:
                if length >= 3:
                    if start < run:
                        yield text[start:run], False
                    yield text[run:offset], True
                    start = offset
                shape, run, length = row, offset, 0
            if row:
                length += 1
            offset += len(line)
    if start < len(text):
        yield text[start:], False


def _count(enc: tiktoken.Encoding, text: str) -> int:
    return len(enc.encode(text, disallowed_special=()))


def _estimate(enc: tiktoken.Encoding, text: str, table: bool) -> float:
    tokens = _count(enc, text)
    other = extra = kana = 0
    if not text.isascii():
        for run in _NON_ASCII.findall(text):
            n = _count(enc, run)
            other += n
            if table:
                continue
            kana += len(_KANA.findall(run))
            if _HAN.fullmatch(run):
                extra += n - len(run)
            else:
                extra += sum(_count(enc, han) - len(han) for han in _HAN.findall(run))

    # cl100k packs three digits per token. The floor keeps long numbers from disappearing.
    digits = sum(map(text.count, "0123456789"))
    base = max(1.59 * (tokens - other) + 0.99 * other - 0.52 * digits, 0.95 * tokens)
    if table:
        # Fit on ASCII tables. Repeated spaces and Markdown pipes have different costs.
        estimate = (
            tokens
            + 1.457 * len(_WORD.findall(text))
            + 0.481 * text.count("|")
            - 0.603 * len(_PADDING.findall(text))
            + 0.159 * text.count('"')
        )
        return min(1.15 * base, max(0.85 * base, estimate))
    # Some Han runs cost multiple cl100k tokens per character. A separate Hangul
    # adjustment did not generalize from software translations to prose.
    return base - min(0.10 * base, max(-0.10 * base, 0.142 * kana + 0.372 * extra))


def estimate_text(enc: tiktoken.Encoding, text: str) -> int:
    return round(sum(_estimate(enc, block, table) for block, table in _blocks(text))) + 3
