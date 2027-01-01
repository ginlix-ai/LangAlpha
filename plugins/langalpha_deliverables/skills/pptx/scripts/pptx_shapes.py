#!/usr/bin/env python3
"""The shape facts check.py and extract.py have to agree on, so the frames one reports
are the frames the other audits."""

from __future__ import annotations

from pptx.exc import InvalidXmlError

EMU_PER_IN = 914400
A_NS = "{http://schemas.openxmlformats.org/drawingml/2006/main}"
P_NS = "{http://schemas.openxmlformats.org/presentationml/2006/main}"
HIDDEN = {"1", "true"}  # how the file spells a shape nobody is meant to see
FLIPPED = {"1", "true"}  # and how it spells a transform mirrored about its own box


def rows_height_emu(shape) -> int:
    total = 0
    for row in shape.table.rows:
        try:
            total += row.height
        except InvalidXmlError:  # a row that declares no height, which no writer emits
            continue
    return total


def is_hidden(shape) -> bool:
    """Whether the file marks this shape hidden, which means no renderer draws it.

    The flag sits on the shape's own `p:cNvPr`, and that is the one under its
    non-visual properties: searching its descendants instead would let a member
    of a group answer for the group.
    """
    for child in shape.element:  # the non-visual properties come first
        node = child.find(f"{P_NS}cNvPr")
        if node is not None:
            return node.get("hidden") in HIDDEN
    return False


def child_space(group, outer: tuple) -> tuple:
    """`outer`, extended by the map from this group's child space onto the slide.

    Resizing a group rewrites its ext and leaves chExt, and every child, alone:
    a child's stored width is the width it had before the resize, and only the
    ratio of the two says how wide the slide draws it. A flip mirrors every
    member about the group's own box, which is that scale turned negative and
    measured from the far edge: it decides which side of the group a member
    lands on, so reading the group as a move and a stretch alone audits each
    member at the position the slide gives its opposite number.
    """
    xfrm = group.element.find(f"{P_NS}grpSpPr/{A_NS}xfrm")
    try:
        off, ext = xfrm.find(f"{A_NS}off"), xfrm.find(f"{A_NS}ext")
        ch_off, ch_ext = xfrm.find(f"{A_NS}chOff"), xfrm.find(f"{A_NS}chExt")
        scale_x = int(ext.get("cx")) / int(ch_ext.get("cx"))
        scale_y = int(ext.get("cy")) / int(ch_ext.get("cy"))
        if scale_x <= 0 or scale_y <= 0:  # a group scaled to nothing draws nothing
            return outer
        flip_x = xfrm.get("flipH") in FLIPPED
        flip_y = xfrm.get("flipV") in FLIPPED
        scale_x = -scale_x if flip_x else scale_x
        scale_y = -scale_y if flip_y else scale_y
        edge_x = int(ext.get("cx")) if flip_x else 0
        edge_y = int(ext.get("cy")) if flip_y else 0
        shift_x = (int(off.get("x")) + edge_x - int(ch_off.get("x")) * scale_x) / EMU_PER_IN
        shift_y = (int(off.get("y")) + edge_y - int(ch_off.get("y")) * scale_y) / EMU_PER_IN
    except (AttributeError, TypeError, ValueError, ZeroDivisionError):
        return outer
    dx, dy, sx, sy = outer
    return dx + shift_x * sx, dy + shift_y * sy, scale_x * sx, scale_y * sy


def notes_text(slide) -> str:
    """The speaker notes on this slide, empty when the notes part carries none.

    A notes part with no body placeholder is still a notes part: the text a
    reader typed into the notes pane lives in that placeholder, so without one
    there are no notes to read, and `notes_text_frame` is None rather than an
    empty frame. Reading `.text` straight off it is what stopped both scripts
    dead on a deck whose notes pages hold ordinary boxes instead.
    """
    if not slide.has_notes_slide:
        return ""
    frame = slide.notes_slide.notes_text_frame
    return frame.text.strip() if frame is not None else ""
