"""A message read past its quote tags: for the title a first message stamps, the title generated from it, and a reader of it as Markdown."""

import re

_TITLE_CHARS = 255
# Enough of the message to find its own words. Bounds the patterns below too,
# which are lazy and run on text a client sends.
SCANNED_CHARS = 8000
# A chip trails the message and may hold what looks like a quote, while a quote's
# own text may hold what looks like a chip, so whichever opens first decides. A
# chip's summary is a `[label]` or an `@path`, as the composer writes it; any
# other `<details>` is what the person typed.
_QUOTE_OR_CHIP = re.compile(
    r'<quote source="[^"]*">(.*?)</quote>(?:\s*<reply>(.*?)</reply>)?'
    r"|<details>\n<summary>(?:\[[^\n]*\]|@[^\n]*)</summary>\n\n",
    re.DOTALL,
)
# Cut short, by this scan or by what a client clips a first query to.
_UNCLOSED_QUOTE = re.compile(r'<quote source="[^"]*(?:">|$)')
_CUT_TAG = re.compile(r"</?[a-z]*$")
# Stands in for the `<` of a tag that has no close after it, the same length, so
# no match moves: the patterns above are lazy and would scan to the end from it.
_HELD = "\ue000"
# A placeholder the person typed is marked, so only a held tag is put back.
_TYPED_HELD = _HELD + "\ue001"
_HELD_TAGS = (('<quote source="', "</quote>"), ("<reply>", "</reply>"))


def _hold(text: str) -> str:
    text = text.replace(_HELD, _TYPED_HELD)
    for opener, closer in _HELD_TAGS:
        last = text.rfind(closer)
        tail = last + len(closer) if last >= 0 else 0
        text = text[:tail] + text[tail:].replace(opener, _HELD + opener[1:])
    return text


def _release(text: str) -> str:
    for opener, _ in _HELD_TAGS:
        text = text.replace(_HELD + opener[1:], opener)
    return text.replace(_TYPED_HELD, _HELD)


def _read(scanned: str) -> tuple[str, list[str], str]:
    """What the user said, with their replies in place, what they quoted, and
    the chips the message trails."""
    scanned = _hold(scanned)
    said: list[str] = []
    quoted: list[str] = []
    at = 0
    for match in _QUOTE_OR_CHIP.finditer(scanned):
        typed = scanned[at : match.start()]
        # Inside a code fence the person typed, a quote or a chip is an example of one.
        if ("".join(said) + typed).count("```") % 2:
            continue
        if match[1] is None:
            said.append(typed)
            at = len(scanned)
            chips = scanned[match.start() :].strip()
            break
        said.append(f"{typed} {match[2] or ''} ")
        if passage := _release(match[1]).strip():
            quoted.append(passage)
        at = match.end()
    else:
        chips = ""
    chips = _release(chips)
    rest = _release("".join([*said, scanned[at:]]))
    # Only an opener with no closer after it was cut short; one before a closer is
    # part of an example the person typed.
    cut = rest.rfind("</quote>") + 1
    rest = rest[:cut] + _UNCLOSED_QUOTE.sub(" ", rest[cut:])
    rest = _CUT_TAG.sub("", rest).replace("<reply>", " ")
    return rest.strip(), quoted, chips


def typed_words(message: str) -> str:
    """What the user typed in a message, without the tags a quote of theirs
    travels in and the chips it trails; what they quoted when that is all."""
    if "<quote " not in message and not _QUOTE_OR_CHIP.search(message):
        return message.strip()
    said, quoted, _ = _read(message)
    return said or (quoted[0] if quoted else message.strip())


# A code fence too, as Markdown reads one: whichever opens first holds the rest.
_FENCE_QUOTE_OR_CHIP = re.compile(
    _QUOTE_OR_CHIP.pattern
    + r"|^ {0,3}(`{3,}(?![^\n]*`)|~{3,}).*?(?:^ {0,3}\3[`~]*[ \t]*$|\Z)",
    re.DOTALL | re.MULTILINE,
)


def quotes_as_markdown(message: str) -> str:
    """``message`` with each quote as a Markdown block quote, its reply under
    it, and everything else as sent."""
    if "<quote " not in message:
        return message
    held = _hold(message)
    parts: list[str] = []
    at = 0
    for match in _FENCE_QUOTE_OR_CHIP.finditer(held):
        if match[3]:
            # Inside a code fence the person typed, a quote is an example of one.
            continue
        if match[1] is None:
            # Chips come last, and what one holds is not a quote.
            break
        quoted = "\n".join(f"> {line}".rstrip() for line in match[1].strip().splitlines())
        parts += [held[at : match.start()], quoted, match[2] or ""]
        at = match.end()
    if not parts:
        return message
    return _release("\n\n".join(p.strip("\r\n") for p in (*parts, held[at:]) if p.strip()))


def stamped_title(first_query: str) -> str:
    """The first message as a line of words, not the tags a quote travels in.

    What the user said, else what they quoted. A message with no quote stamps as
    itself, which is also what the title generator's compare-and-swap expects.
    """
    scanned = first_query[:SCANNED_CHARS]
    if "<quote " not in scanned:
        return first_query[:_TITLE_CHARS]
    said, quoted, _ = _read(scanned)
    title = said or (quoted[0] if quoted else first_query)
    return " ".join(title.split())[:_TITLE_CHARS]


def message_to_title(first_query: str) -> str:
    """The first message as the title generator reads it.

    What the user said comes first, so a long passage cannot push it past the
    generator's cut, and the chips the message carries come last, as sent. A
    message with no quote stays exactly itself, which includes one that only
    mentions the tag, or a quote cut short before it closed.
    """
    said, quoted, chips = _read(first_query[:SCANNED_CHARS])
    if not quoted:
        return first_query
    passages = [f"Quoted passage:\n{passage}" for passage in quoted]
    return "\n\n".join(part for part in (said, *passages, chips) if part)
