#!/usr/bin/env python3
"""What the pdf scripts share: reading arguments, opening a file, and walking a form's fields."""

from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

from pypdf import PdfReader
from pypdf.generic import DictionaryObject


def fail(message: str, **extra) -> None:
    print(json.dumps({"status": "error", "message": message, **extra}, indent=2))
    sys.exit(1)


def pdf_reader(path: Path) -> PdfReader:
    """A PdfReader over a file that may not be a readable PDF at all.

    pypdf raises out of the constructor on an empty, truncated or non-PDF file, and a
    traceback is not this script's contract: every other failure here is a JSON report.
    """
    try:
        return PdfReader(str(path))
    except Exception as exc:
        fail(f"cannot read {path} as a PDF: {type(exc).__name__}: {exc}", unreadable=True)


def as_bool(value) -> bool:
    """pypdf's BooleanObject has no __bool__, so bool(BooleanObject(False)) is True."""
    return bool(getattr(value, "value", value))


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def parse_pages(spec: str, total: int) -> list[int]:
    """The pages an explicit `--pages` asks for, as a sorted list.

    A spec that selects nothing is an error, not an empty read: `--pages ""` and `--pages ,`
    asked for pages, and a report of `ok` over no page at all reads as a document with
    nothing in it. A token that is not a number is the same kind of mistake and gets the
    same JSON error rather than a traceback.
    """
    wanted: list[int] = []
    for part in spec.replace(" ", "").split(","):
        if not part:
            continue
        try:
            if "-" in part:
                first, _, last = part.partition("-")
                start = int(first) if first else 1
                end = int(last) if last else total
            else:
                start = end = int(part)
        except ValueError:
            fail(f"--pages {part!r} is not a page number or range; write 3, 2-5, -4 or 7-")
        if start < 1 or end > total or start > end:
            fail(f"page range {part!r} is outside 1-{total}")
        wanted += list(range(start, end + 1))
    if not wanted:
        fail(f"--pages {spec!r} selects no page; give a page number or range within 1-{total}")
    return sorted(set(wanted))


def parse_args(
    argv: list[str], takes_value: dict[str, bool], usage: str
) -> tuple[list[str], dict[str, str | bool]]:
    """Positional arguments and flags, refusing any token `takes_value` does not name.

    A flag read past unnoticed makes the run report success over something nobody
    asked for: a misspelt --out writes to the default place, and a value read off
    another option eats that option. So an unknown, repeated or valueless option
    stops the script before any work starts.
    """
    args: list[str] = []
    flags: dict[str, str | bool] = {}
    i = 0
    while i < len(argv):
        token = argv[i]
        if not token.startswith("--"):
            args.append(token)
            i += 1
        elif token not in takes_value:
            fail(f"unknown option: {token}; usage: {usage}")
        elif token in flags:
            fail(f"repeated option: {token}; usage: {usage}")
        elif not takes_value[token]:
            flags[token] = True
            i += 1
        elif i + 1 >= len(argv) or argv[i + 1].startswith("--"):
            fail(f"{token} requires a value; usage: {usage}")
        else:
            flags[token] = argv[i + 1]
            i += 2
    return args, flags


def holder(node, key: str):
    """The node in this field's parent chain that carries `key`, or None.

    Deleting an inherited entry has to happen on the node that holds it, which is not
    always the terminal field; reading one does not care, so `inherited` is this plus
    the lookup.
    """
    seen = 0
    while node is not None and seen < 32:
        if key in node:
            return node
        parent = node.get("/Parent")
        node = parent.get_object() if parent is not None else None
        seen += 1
    return None


def inherited(node, key: str):
    owner = holder(node, key)
    return owner[key] if owner is not None else None


def acroform_of(pdf) -> DictionaryObject | None:
    """The /AcroForm dictionary of a reader or a writer, or None when the file carries no form."""
    form = pdf.root_object.get("/AcroForm")
    return form.get_object() if form is not None else None


def terminal_fields(acroform, read=str) -> list[tuple[str, DictionaryObject, list]]:
    """Every terminal field under /Fields, as (qualified name, field node, widget references).

    One walk for every caller: a signature nested two groups down has to be found by the
    same traversal that names the fields, or it is missed by exactly the reports that
    would have caught it. `read` turns a name into text, and gets bytes for one that is not.
    """
    found: list[tuple[str, DictionaryObject, list]] = []

    def walk(ref, prefix: str, depth: int) -> None:
        if depth > 24:
            return
        node = ref.get_object()
        name = read(node.get("/T") or "")
        qualified = f"{prefix}.{name}" if prefix and name else (name or prefix)
        kids = node.get("/Kids")
        kid_objects = [k for k in kids.get_object()] if kids is not None else []
        # A kid with its own /T is a field in its own right; a kid without one is
        # just this field's widget on some page.
        child_fields = [k for k in kid_objects if "/T" in k.get_object()]
        if child_fields:
            for kid in child_fields:
                walk(kid, qualified, depth + 1)
            return
        found.append((qualified, node, kid_objects or [ref]))

    for ref in acroform.get("/Fields", []) or []:
        walk(ref, "", 0)
    return found


def is_signed(value) -> bool:
    """True when a signature field's /V is a signature and not an empty placeholder.

    A signature covers a byte range of the file it was made in and stores the bytes it
    signed with; a field carrying neither signs nothing, so rewriting the file past it
    breaks nothing.
    """
    value = value.get_object() if value is not None else None
    return isinstance(value, DictionaryObject) and "/ByteRange" in value and "/Contents" in value


def populated_signatures(acroform, read=str) -> list[tuple[str, DictionaryObject, list]]:
    """The terminal fields that hold a signature, shaped as `terminal_fields` returns them."""
    if acroform is None:
        return []
    return [
        (qualified, node, widgets)
        for qualified, node, widgets in terminal_fields(acroform, read)
        if str(inherited(node, "/FT") or "") == "/Sig" and is_signed(inherited(node, "/V"))
    ]
