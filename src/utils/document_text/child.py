"""Reads the text out of one Word or PDF file, in a process of its own.

The server runs this file as a child (``read_document``) so a hostile
file costs that child, never the worker: a PDF stream that inflates to
blank space, or Word XML of millions of empty paragraphs, can take a
gigabyte inside a parser no caller can bound. The child caps its own
address space (Linux; macOS does not enforce ``RLIMIT_AS``, so there only
the parent's wall-clock kill bounds it), caps the text it returns, and
the parent kills it at its deadline.

PDFium is native code, where a bug can run what a file says, so it reads in
a fork of the child that may only compute and answer (``_apart``).

Protocol: ``python -P child.py <kind> <memory bytes> <text cap>``
with the file's bytes on stdin. Stdout is one status line,
``<status> <truncated 0|1>``, then the text as UTF-8. Stdlib only at import,
so the Word path loads nothing else and the server process never loads
the PDF libraries.
"""

from __future__ import annotations

import ctypes
import io
import os
import platform
import re
import signal
import struct
import sys
import zipfile
from collections.abc import Callable, Iterable, Iterator
from typing import Any, Literal
from xml.etree import ElementTree
from xml.parsers import expat

#: The most of ``word/document.xml`` a Word file may unpack to.
DOCX_XML_MAX_BYTES = 50 * 1024 * 1024

#: Statuses as ``drive_extracts`` keeps them; the one list of them.
Status = Literal["ok", "empty", "failed", "too_large"]
OK, EMPTY, FAILED, TOO_LARGE = "ok", "empty", "failed", "too_large"
STATUSES: tuple[Status, ...] = (OK, EMPTY, FAILED, TOO_LARGE)


class TooLarge(Exception):
    """The file is past what the reader takes."""


class DocxTooLarge(TooLarge, ValueError):
    pass


_W = "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}"
#: The same elements as Word's Strict Open XML save names them.
_W_STRICT = "{http://purl.oclc.org/ooxml/wordprocessingml/main}"
_MC = "{http://schemas.openxmlformats.org/markup-compatibility/2006}"
#: Not shown as the document's text: deletions and text moved away (tracked
#: changes), field codes, and properties, whose ``w:tabs`` are tab stops.
_SKIPPED = {
    _W + "del",
    _W + "moveFrom",
    _W + "delText",
    _W + "instrText",
    _W + "pPr",
    _W + "rPr",
    _MC + "Fallback",
}


class _PrologRead(Exception):
    pass


def _refuse_dtd(xml: bytes) -> None:
    """Raise if the document declares a DTD, which Word never writes and is
    only there to expand entities. Asked of the parser, up to the root
    element, so it holds in whatever encoding the document is in."""

    def dtd(*_: object) -> None:
        raise ValueError("word/document.xml declares a DTD")

    def root(*_: object) -> None:
        raise _PrologRead

    probe = expat.ParserCreate()
    probe.StartDoctypeDeclHandler = dtd
    probe.StartElementHandler = root
    try:
        probe.Parse(xml, True)
    except _PrologRead:
        pass


def docx_text(data: bytes, cap: int | None = None) -> tuple[str, bool]:
    """The text of a Word file and whether it was cut at ``cap`` bytes: one
    line per paragraph, tabs and breaks as written, tracked insertions in
    and deletions out. Refused past ``DOCX_XML_MAX_BYTES`` unpacked, and
    parsed as a stream, each element dropped once read, so a document of
    millions of paragraphs holds only the text it yields."""
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        info = z.getinfo("word/document.xml")
        if info.file_size > DOCX_XML_MAX_BYTES:
            raise DocxTooLarge("word/document.xml unpacks too large")
        # zipfile reads no more than the size the header claims.
        with z.open(info) as f:
            xml = f.read(DOCX_XML_MAX_BYTES + 1)
    if len(xml) > DOCX_XML_MAX_BYTES:
        raise DocxTooLarge("word/document.xml unpacks too large")
    _refuse_dtd(xml)
    lines: list[str] = []
    size = 0
    #: Text of each paragraph open around the parser, innermost last (a
    #: text box's paragraphs sit inside another's), with the line it fills:
    #: a paragraph reads where it starts, before the boxes anchored in it.
    paragraphs: list[list[str]] = []
    slots: list[int] = []
    open_elements: list[ElementTree.Element] = []
    skipping = 0
    for event, element in ElementTree.iterparse(io.BytesIO(xml), events=("start", "end")):
        tag = element.tag
        if tag.startswith(_W_STRICT):
            tag = _W + tag[len(_W_STRICT) :]
        if event == "start":
            open_elements.append(element)
            if tag in _SKIPPED:
                skipping += 1
            elif tag == _W + "p" and not skipping:
                paragraphs.append([])
                slots.append(len(lines))
                lines.append("")
            continue
        open_elements.pop()
        if tag in _SKIPPED:
            skipping -= 1
        elif not skipping:
            if tag == _W + "p":
                line = "".join(paragraphs.pop())
                lines[slots.pop()] = line
                size += len(line.encode("utf-8", "replace")) + 1
                # Joined, the last line has no newline after it.
                if cap is not None and size - 1 > cap:
                    # A paragraph still open around this one keeps what it read.
                    for slot, parts in zip(slots, paragraphs):
                        lines[slot] = "".join(parts)
                    return "\n".join(lines), True
            elif paragraphs:
                if tag == _W + "t":
                    paragraphs[-1].append(element.text or "")
                elif tag == _W + "tab":
                    paragraphs[-1].append("\t")
                elif tag in (_W + "br", _W + "cr"):
                    paragraphs[-1].append("\n")
                elif tag == _W + "noBreakHyphen":
                    paragraphs[-1].append("-")
        # Read at its end, it is not needed again: drop it from its parent,
        # whose earlier children are all closed and read too.
        element.clear()
        if open_elements:
            del open_elements[-1][:]
    del xml
    return "\n".join(lines), False


#: A reader that finds fewer characters than this (non-blank) may have
#: missed the text layer, so the other reader is tried.
MIN_CHARS = 50

#: Past this many pages a PDF is not read: about 10 s of reading.
PDF_MAX_PAGES = 2000


def _paged(count: int, texts: Iterable[str], cap: int) -> str:
    """A PDF's text from each page's own, under ``--- Page n ---`` marks,
    pages without text left out. It ends at the page that takes it past
    ``cap`` bytes, so pages that emit megabytes each (embedded fonts,
    repeated streams) are not all read."""
    if count > PDF_MAX_PAGES:
        raise TooLarge(
            f"PDF has {count} pages; "
            f"max is {PDF_MAX_PAGES}. Split the document or summarize first."
        )
    pages: list[str] = []
    size = 0
    for n, text in enumerate(texts, 1):
        if not text.strip():
            continue
        pages.append(f"--- Page {n} ---\n\n{text}")
        # A broken font map leaves lone surrogates, which ``capped`` replaces.
        size += len(text.encode("utf-8", "replace"))
        if size > cap:
            break
    return "\n\n".join(pages)


#: The gap between two characters that reads as a space, in heights of the
#: font. Filings set by common report software hold no space characters, and
#: PDFium's own rule runs their words together. Kerning stays under 0.05.
_SPACE_GAP = 0.1
#: Letters set apart on purpose stay within this, and figures in columns are
#: wider apart. Fewer gaps than ``_TRACKED_GAPS`` say nothing of it.
_TRACKED_GAP = 0.3
_TRACKED_GAPS = 4
#: A line of figures alone: a table cell or row of them, not prose.
_FIGURES = re.compile(r"(?=.*[\d–—-])[\s\d.,()%$€£¥+–—-]*")


class _Line:
    """One line of a page: where it starts and ends, and its characters."""

    __slots__ = ("left", "right", "base", "height", "parts", "gaps", "text")

    def __init__(self) -> None:
        self.left = self.right = self.base = self.height = 0.0
        self.parts: list[str] = []
        #: Between two characters with no space in the file: the second's place
        #: in ``parts``, how far apart they are in heights of the font, and
        #: whether PDFium would put a space there.
        self.gaps: list[tuple[int, float, bool]] = []
        self.text = ""

    def read(self) -> str:
        """Its characters, with the spaces the page shows but does not hold. A
        line whose letters are all set apart (a heading, justified Chinese) has
        a space only where the gap is wider than its usual one."""
        widths = sorted(
            gap
            for at, gap, _ in self.gaps
            # Not the dots that lead to a page number, or a formula's signs.
            if self.parts[at - 1].isalnum() and self.parts[at].isalnum()
        )
        usual = widths[len(widths) // 2] if len(widths) >= _TRACKED_GAPS else 0.0
        # Figures with no word beside them may each be a cell of a table.
        tracked = _SPACE_GAP < usual < _TRACKED_GAP and any(map(str.isalpha, self.parts))
        space = _SPACE_GAP + (usual if tracked else 0.0)
        for at, gap, added in reversed(self.gaps):
            if gap > space or (added and not tracked):
                self.parts.insert(at, " ")
        return "".join(self.parts)


def _pdfium_lines(textpage: Any, rotation: int) -> list[_Line]:
    import pypdfium2.raw as pdfium

    unicode_at, box_at = pdfium.FPDFText_GetUnicode, pdfium.FPDFText_GetLooseCharBox
    is_added = pdfium.FPDFText_IsGenerated
    box = pdfium.FS_RECTF()
    box_ref = ctypes.byref(box)
    lines = [_Line()]
    right: float | None = None  # where the last character ended, None after a space
    added = False
    for i in range(pdfium.FPDFText_CountChars(textpage)):
        code = unicode_at(textpage, i)
        line = lines[-1]
        if code in (0x0A, 0x02, 0xFFFE):
            if code != 0x0A:
                line.parts.append("-")  # PDFium's mark for a word broken over two lines
            lines.append(_Line())
            right, added = None, False
            continue
        if code < 0x20 and code != 0x09:
            continue
        if code in (0x20, 0x09, 0xA0):
            if right is not None and is_added(textpage, i) == 1:
                added = True  # PDFium's guess, which the gap settles
                continue
            line.parts.append(chr(code))
            right = None
            continue
        box_at(textpage, i, box_ref)
        # Boxes are in the page's own space; a turned page reads along the other axis.
        if rotation == 90:
            start, end, base, height = box.bottom, box.top, -box.right, box.right - box.left
        elif rotation == 180:
            start, end, base, height = -box.right, -box.left, -box.top, box.top - box.bottom
        elif rotation == 270:
            start, end, base, height = -box.top, -box.bottom, box.left, box.right - box.left
        else:
            start, end, base, height = box.left, box.right, box.bottom, box.top - box.bottom
        if not line.height:
            line.left, line.base, line.height = start, base, height
        if right is not None and height > 0:
            line.gaps.append((len(line.parts), (start - right) / height, added))
        added = False
        line.parts.append(chr(code))
        line.right = right = end
    return lines


def _page_text(lines: list[_Line]) -> str:
    """The lines in the order the page draws them, except that figures drawn
    apart from their row go back to it: some tables are drawn a column at a
    time, which would leave every number away from its label."""
    out: list[_Line] = []
    for line in lines:
        line.text = line.read()
        if line.height and _FIGURES.fullmatch(line.text):
            reach = 0.25 * line.height
            beside = (
                o for o in out
                if o.height and abs(o.base - line.base) <= reach and o.right <= line.left
            )
            row = max(beside, key=lambda o: o.right, default=None)
            if row is not None:
                row.text = f"{row.text.rstrip()} {line.text.strip()}"
                row.right = line.right
                continue
        out.append(line)
    joined = "\n".join(line.text for line in out)
    # PDFium gives UTF-16 units: a pair is one character, a half is no character.
    return joined.encode("utf-16-le", "surrogatepass").decode("utf-16-le", "replace")


#: The system calls PDFium's fork may make, as (x86-64, arm64) numbers: memory,
#: time, and reading and writing what is already open. No file, network,
#: process or signal to another.
_ALLOWED_CALLS = {
    "read": (0, 63), "write": (1, 64), "close": (3, 57), "fstat": (5, 80),
    "lseek": (8, 62), "mmap": (9, 222), "mprotect": (10, 226), "munmap": (11, 215),
    "brk": (12, 214), "rt_sigaction": (13, 134), "rt_sigprocmask": (14, 135),
    "rt_sigreturn": (15, 139), "sched_yield": (24, 124), "mremap": (25, 216),
    "madvise": (28, 233), "getpid": (39, 172), "exit": (60, 93), "gettid": (186, 178),
    "futex": (202, 98), "clock_gettime": (228, 113), "exit_group": (231, 94),
    "getrandom": (318, 278),
}  # fmt: skip
#: ``AUDIT_ARCH_*`` of each, by its column above.
_ARCHES = {"x86_64": (0, 0xC000003E), "aarch64": (1, 0xC00000B7)}


def _confine() -> None:
    """Refuse this process every other system call, for good. Raises on a
    Linux that can't, where pypdf reads instead. macOS has no such filter."""
    if sys.platform != "linux":
        return
    column, arch = _ARCHES[platform.machine()]
    libc = ctypes.CDLL(None, use_errno=True)

    rest = (ctypes.c_ulong(0), ctypes.c_ulong(0))

    def prctl(option: int, arg: int, filter_: object = None) -> None:
        if libc.prctl(option, ctypes.c_ulong(arg), filter_, *rest) != 0:
            raise OSError(ctypes.get_errno(), "prctl")

    prctl(1, signal.SIGKILL)  # PR_SET_PDEATHSIG: the parent kills only the child
    numbers = [both[column] for both in _ALLOWED_CALLS.values()]
    load, equal, answer = 0x20, 0x15, 0x06  # BPF_LD|W|ABS, BPF_JMP|JEQ|K, BPF_RET|K
    steps = [
        (load, 0, 0, 4),  # seccomp_data.arch
        (equal, 1, 0, arch),
        (answer, 0, 0, 0x80000000),  # SECCOMP_RET_KILL_PROCESS
        (load, 0, 0, 0),  # seccomp_data.nr
        *((equal, len(numbers) - i, 0, number) for i, number in enumerate(numbers)),
        (answer, 0, 0, 0x00050001),  # SECCOMP_RET_ERRNO, EPERM
        (answer, 0, 0, 0x7FFF0000),  # SECCOMP_RET_ALLOW
    ]
    code = ctypes.create_string_buffer(b"".join(struct.pack("HBBI", *s) for s in steps))
    program = ctypes.create_string_buffer(
        struct.pack("HxxxxxxP", len(steps), ctypes.addressof(code))
    )
    prctl(38, 1)  # PR_SET_NO_NEW_PRIVS
    prctl(22, 2, program)  # PR_SET_SECCOMP, SECCOMP_MODE_FILTER


def _apart(read: Callable[[bytes, int], str], content: bytes, cap: int) -> str:
    """``read`` in a confined fork. One that dies raises here, and the next
    reader has its turn."""
    receive, send = os.pipe()
    pid = os.fork()
    if pid == 0:
        try:
            os.close(receive)
            os.closerange(0, 3)  # stdout is the worker's, which reads it uncapped
            try:
                _confine()
                answer = b"=" + read(content, cap).encode("utf-8", "surrogatepass")
            except (MemoryError, TooLarge) as e:
                answer = b">" + str(e).encode("utf-8", "replace")
            except Exception as e:  # noqa: BLE001 - said to the parent, which raises it
                answer = b"!" + repr(e).encode("utf-8", "replace")
            with open(send, "wb") as out:
                out.write(answer)
        finally:
            os._exit(0)
    os.close(send)
    with open(receive, "rb") as answers:
        answer = answers.read()
    os.waitpid(pid, 0)
    if answer[:1] == b"=":
        return answer[1:].decode("utf-8", "surrogatepass")
    said = answer[1:].decode("utf-8", "replace")
    if answer[:1] == b">":
        raise TooLarge(said or "the file is past what PDFium may hold")
    raise RuntimeError(said or "PDFium died")


def _pdfium_extract(content: bytes, cap: int) -> str:
    import pypdfium2
    import pypdfium2.raw  # noqa: F401 - the fork can open no file to import it

    "".encode("utf-16-le").decode("utf-16-le")  # nor this codec
    return _apart(_pdfium_read, content, cap)


def _pdfium_read(content: bytes, cap: int) -> str:
    import pypdfium2

    def texts(pdf: Any) -> Iterator[str]:
        for page in pdf:
            textpage = page.get_textpage()
            text = _page_text(_pdfium_lines(textpage, page.get_rotation()))
            textpage.close()
            page.close()
            yield text

    with pypdfium2.PdfDocument(content) as pdf:
        return _paged(len(pdf), texts(pdf), cap)


def _pypdf_extract(content: bytes, cap: int) -> str:
    import pypdf

    pages = pypdf.PdfReader(io.BytesIO(content)).pages
    return _paged(len(pages), (page.extract_text() or "" for page in pages), cap)


def pdf_text(data: bytes, cap: int) -> str:
    """PDFium, then pypdf, each imported only when a PDF is read.
    ``TooLarge`` past their page cap; an error only when both fail."""
    best = None
    errors: list[Exception] = []
    for read in (_pdfium_extract, _pypdf_extract):
        try:
            text = read(data, cap)
        except (MemoryError, TooLarge):
            raise
        except Exception as e:  # noqa: BLE001 - the other reader may manage
            errors.append(e)
            continue
        if len(text.strip()) >= MIN_CHARS:
            return text
        best = text if best is None or len(text) > len(best) else best
    if best is not None:
        return best
    if any(_out_of_room(e) for e in errors):
        raise TooLarge("the file inflates past what a reader may hold")
    raise errors[-1]


def _out_of_room(error: BaseException | None) -> bool:
    """The readers wrap running out of memory: pypdf as its
    decompression limit, a library in its own error over a ``MemoryError``."""
    seen = 0
    while error is not None and seen < 10:
        if isinstance(error, MemoryError) or type(error).__name__ == "LimitReachedError":
            return True
        error = error.__cause__ or error.__context__
        seen += 1
    return False


def capped(text: str, cap: int) -> tuple[bytes, bool]:
    """``text`` as UTF-8 at most ``cap`` bytes, lone surrogates (a PDF's
    broken font maps) replaced so it can be stored at all."""
    data = text.replace("\x00", "").encode("utf-8", "replace")
    if len(data) <= cap:
        return data, False
    return data[:cap].decode("utf-8", "ignore").encode("utf-8"), True


def read_out(kind: str, data: bytes, cap: int) -> tuple[str, bytes, bool]:
    """``(status, text, truncated)``."""
    try:
        if kind == "docx":
            text, truncated = docx_text(data, cap)
        else:
            text, truncated = pdf_text(data, cap), False
    except (MemoryError, TooLarge):
        return TOO_LARGE, b"", False
    except Exception:  # noqa: BLE001 - an unreadable file is an answer
        return FAILED, b"", False
    if not text.strip():
        # Blank as far as the cap reached is not a file with no text.
        return (OK, b"", True) if truncated else (EMPTY, b"", False)
    out, cut = capped(text, cap)
    return OK, out, truncated or cut


def _limit_memory(limit: int) -> None:
    try:
        import resource

        resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
    except (ImportError, ValueError, OSError):
        pass  # macOS refuses or ignores it: the parent's deadline still holds


def main() -> None:
    kind, limit, cap = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
    # Before the file is read in, so the file counts against the limit too.
    _limit_memory(limit)
    data = b""
    try:
        data = sys.stdin.buffer.read()
        status, text, truncated = read_out(kind, data, cap)
    except MemoryError:
        status, text, truncated = TOO_LARGE, b"", False
    del data
    sys.stdout.buffer.write(f"{status} {int(truncated)}\n".encode() + text)
    sys.stdout.buffer.flush()


if __name__ == "__main__":
    main()
