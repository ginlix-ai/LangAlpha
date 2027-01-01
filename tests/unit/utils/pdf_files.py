"""Small PDFs written by hand, so a test says exactly where each string is drawn."""

from __future__ import annotations


def _matrix(x: float, y: float, rotate: int) -> str:
    """The text matrix that shows a string upright at ``(x, y)``."""
    return {
        0: f"1 0 0 1 {x} {y}",
        90: f"0 1 -1 0 {612 - y} {x}",
        180: f"-1 0 0 -1 {612 - x} {792 - y}",
        270: f"0 -1 1 0 {y} {792 - x}",
    }[rotate]


def text_pdf(*pages: str | list[tuple[float, float, str]], rotate: int = 0) -> bytes:
    """One page each: a string, or ``(x, y, string)`` in the order drawn, in
    10 point Helvetica. A turned page draws its text turned the other way, as
    a landscape table does, so it still shows upright at ``(x, y)``."""
    objects = [
        b"<</Type/Catalog/Pages 2 0 R>>",
        b"",
        b"<</Type/Font/Subtype/Type1/BaseFont/Helvetica/Encoding/WinAnsiEncoding>>",
    ]
    kids = []
    for page in pages:
        draws = [(72.0, 700.0, page)] if isinstance(page, str) else page
        ops = "".join(
            f"BT /F1 10 Tf {_matrix(x, y, rotate)} Tm ({text}) Tj ET\n" for x, y, text in draws
        )
        stream = ops.encode("cp1252")
        objects.append(b"<</Length %d>>stream\n%s\nendstream" % (len(stream), stream))
        objects.append(
            b"<</Type/Page/Parent 2 0 R/MediaBox[0 0 612 792]/Rotate %d"
            b"/Resources<</Font<</F1 3 0 R>>>>/Contents %d 0 R>>" % (rotate, len(objects))
        )
        kids.append(b"%d 0 R" % len(objects))
    objects[1] = b"<</Type/Pages/Count %d/Kids[%s]>>" % (len(kids), b" ".join(kids))
    out, offsets = b"%PDF-1.4\n", []
    for n, body in enumerate(objects, 1):
        offsets.append(len(out))
        out += b"%d 0 obj%s endobj\n" % (n, body)
    table = b"".join(b"%010d 00000 n \n" % at for at in offsets)
    size = len(objects) + 1
    return out + (
        b"xref\n0 %d\n0000000000 65535 f \n%s"
        b"trailer<</Size %d/Root 1 0 R>>\nstartxref\n%d\n%%%%EOF" % (size, table, size, len(out))
    )
