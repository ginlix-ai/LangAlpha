"""How a comment on a chart reads to the agent: the marks it picked."""

from __future__ import annotations

from typing import Any

from src.server.models.chart_layer import element_label, layer_number, point_text
from src.server.services.artifacts.anchors import (
    AnchorRenderer,
    FilePlace,
    Parts,
    attr,
    data,
    picture_line,
)


def _chart_point(mark: dict[str, Any]) -> str:
    return data(point_text(mark["price"], mark["time"]))


def _chart_element(mark: dict[str, Any]) -> str:
    return data(
        element_label(
            mark["element_kind"],
            mark.get("element_type"),
            mark.get("element_id"),
            mark.get("element_name"),
        )
    )


def _render_chart(
    anchor: dict[str, Any], place: FilePlace | None, parts: Parts
) -> list[str]:
    """A chart's marks in the order picked, in the layers' own terms: times
    as the chart's exchange writes them, points as ``price @time``, elements
    named as the layer read-back names them."""
    lines = ['<anchor kind="chart">']
    for mark in anchor.get("marks") or []:
        if not isinstance(mark, dict):
            continue
        kind = mark.get("type")
        if kind == "region":
            low, high = layer_number(mark["low"]), layer_number(mark["high"])
            span = f"{mark['start']} to {mark['end']}, price {low} to {high}"
            lines.append(f"<region>{data(span)}</region>")
            if picture := mark.get("picture"):
                lines.append(picture_line(picture, place, parts))
        elif kind == "point":
            lines.append(f"<point>{_chart_point(mark)}</point>")
        elif kind == "element":
            lines.append(
                f'<layer id="{attr(mark["layer"])}">'
                f"{data(mark.get('layer_title') or '')}</layer>"
            )
            lines.append(f"<element>{_chart_element(mark)}</element>")
            lines.append(f"<at>{_chart_point(mark)}</at>")
    lines.append("</anchor>")
    return lines if len(lines) > 2 else []


RENDERERS: dict[str, AnchorRenderer] = {"chart": _render_chart}
