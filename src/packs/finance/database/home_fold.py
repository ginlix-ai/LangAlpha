"""Finance's tables in the fold of a former Home into Home
(``src.server.database.home_fold``).

A chart's layers follow the chart into Home, and a trading plan the conversation
that proposed it. An order attempt stays as a record of where it ran.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from itertools import count
from types import MappingProxyType

from psycopg.types.json import Jsonb

from src.server.pack_api.home_fold import PackFold

#: A layer id's longest (``chartkit.schema.LAYER_ID_PATTERN``), which a
#: renamed one keeps to.
_LAYER_ID_MAX = 48
_LAYER_ID = re.compile(r"^[a-z0-9-]{1,48}$")


def renamed_layer_id(layer_id: str, taken: set[str]) -> str:
    """``layer_id`` with the first ``-<n>`` suffix (from 2) no id in ``taken``
    has, cut to the layer id's length cap."""
    for n in count(2):
        suffix = f"-{n}"
        candidate = layer_id[: _LAYER_ID_MAX - len(suffix)] + suffix
        if candidate not in taken:
            return candidate
    raise AssertionError("unreachable")


async def _rename_colliding_layers(
    cur, params: Mapping[str, str]
) -> dict[str, dict[str, str]]:
    """Give each of the former row's layers whose id its chart in Home
    already has a free id of its own (``renamed_layer_id``), in its row and
    its payload, so the fold keeps both. Layer ids are the agent's own, and
    every chart 117 converted holds ``earlier-annotations``, so two Homes'
    charts often share one. Returns each chart's renames, old id to new."""
    await cur.execute(
        """
        SELECT a.chart_id, a.annotation_id,
               ARRAY(
                   SELECT o.annotation_id FROM chart_annotations o
                   WHERE o.chart_id = a.chart_id
                     AND o.workspace_id IN (%(home)s, %(former)s)
               ) AS taken
        FROM chart_annotations a
        JOIN chart_annotations h
          ON h.workspace_id = %(home)s
         AND h.chart_id = a.chart_id AND h.annotation_id = a.annotation_id
        WHERE a.workspace_id = %(former)s
        ORDER BY a.chart_id, a.annotation_id
        """,
        params,
    )
    taken_on: dict[str, set[str]] = {}
    renamed: dict[str, dict[str, str]] = {}
    for row in await cur.fetchall():
        old = row["annotation_id"]
        if not _LAYER_ID.match(old):
            # A legacy annotation: no read shows it, so it stays put.
            continue
        taken = taken_on.setdefault(row["chart_id"], set(row["taken"]))
        new = renamed_layer_id(old, taken)
        taken.add(new)
        renamed.setdefault(row["chart_id"], {})[old] = new
        await cur.execute(
            """
            UPDATE chart_annotations
            SET annotation_id = %(new)s::text,
                payload = CASE WHEN payload ? 'id'
                               THEN jsonb_set(payload, '{id}', to_jsonb(%(new)s::text))
                               ELSE payload END
            WHERE workspace_id = %(former)s AND chart_id = %(chart)s AND annotation_id = %(old)s
            """,
            {**params, "new": new, "old": old, "chart": row["chart_id"]},
        )
    return renamed


async def _rename_marked_layers(
    cur, params: Mapping[str, str], renamed: dict[str, dict[str, str]]
) -> None:
    """Point the element marks of comments on the former row's chart records
    at their layers' new ids (``_rename_colliding_layers``). A mark names its
    layer by id, so once the comment reaches Home the old id would find
    Home's own layer of that id, or nothing. Only an element mark names a
    layer; every other mark is kept as it was, in its place."""
    for chart_id, ids in renamed.items():
        await cur.execute(
            """
            UPDATE artifact_comments c
            SET anchor = jsonb_set(c.anchor, '{marks}', (
                SELECT jsonb_agg(
                    CASE WHEN m->>'type' = 'element' AND %(ids)s::jsonb ? (m->>'layer')
                         THEN jsonb_set(m, '{layer}', %(ids)s::jsonb -> (m->>'layer'))
                         ELSE m END
                    ORDER BY i)
                FROM jsonb_array_elements(c.anchor->'marks') WITH ORDINALITY AS e(m, i)
            ))
            FROM share_links l
            WHERE l.artifact_id = c.artifact_id
              AND l.workspace_id = %(former)s AND l.kind = 'chart' AND l.path = %(chart)s
              AND c.anchor->>'kind' = 'chart'
              AND jsonb_typeof(c.anchor->'marks') = 'array'
            """,
            {**params, "chart": chart_id, "ids": Jsonb(ids)},
        )


async def _prepare(cur, params: Mapping[str, str]) -> None:
    """Before the records merge: a moved comment's mark names its layer by
    the id the rename gave it, and the merge moves comments off the former
    row's records."""
    renamed = await _rename_colliding_layers(cur, params)
    await _rename_marked_layers(cur, params, renamed)


FOLD = PackFold(
    moves=MappingProxyType({
        # A layer whose id Home's chart already has was renamed first
        # (``_rename_colliding_layers``), so both charts' layers land in Home.
        # Only a legacy annotation that collides, which no read shows, is left
        # on the retired row.
        "chart_annotations": """
        UPDATE chart_annotations a SET workspace_id = %(home)s
        WHERE a.workspace_id = %(former)s AND NOT EXISTS (
            SELECT 1 FROM chart_annotations h
            WHERE h.workspace_id = %(home)s
              AND h.chart_id = a.chart_id AND h.annotation_id = a.annotation_id
        )
    """,
        # With the conversation that proposed it, which is where it is used.
        "trading_plans": """
        UPDATE trading_plans SET workspace_id = %(home)s
        WHERE workspace_id = %(former)s
    """,
    }),
    stays=MappingProxyType({"order_attempts": "a record of where it ran"}),
    prepare=_prepare,
)
