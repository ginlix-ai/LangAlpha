"""A turn's scope of the installed agent parts (``harness.agent.parts.scope``)."""

from __future__ import annotations

import asyncio

import pytest

from harness.agent import parts
from harness.agent.middleware.skills.registry import SkillDefinition, builtin_skills
from harness.agent.parts import AgentPart, PlacedSkill

ONE = AgentPart(name="one")
TWO = AgentPart(name="two")
GONE = AgentPart(name="gone")


def test_with_no_scope_the_installed_parts_answer_as_installed(installing):
    installing((ONE, TWO), absent=(GONE,))

    assert parts.installed() == (ONE, TWO)
    assert parts.absent() == (GONE,)
    assert parts.left_out() == ()


def test_a_scope_reads_the_parts_it_leaves_out_as_absent(installing):
    installing((ONE, TWO), absent=(GONE,))

    with parts.scope((TWO,)):
        assert parts.installed() == (TWO,)
        assert parts.absent() == (GONE, ONE)
        assert parts.left_out() == (ONE,)
    assert parts.installed() == (ONE, TWO)
    assert parts.absent() == (GONE,)


def test_a_scope_keeps_the_install_order_and_none_is_every_part(installing):
    installing((ONE, TWO))

    with parts.scope((TWO, ONE)):
        assert parts.installed() == (ONE, TWO)
        assert parts.left_out() == ()
    with parts.scope((ONE,)):
        with parts.scope(None):
            assert parts.installed() == (ONE, TWO)
            assert parts.absent() == ()
        assert parts.installed() == (ONE,)


def test_a_scope_reaches_the_tasks_started_inside_it_and_no_others(installing):
    installing((ONE, TWO))

    async def seen() -> tuple[AgentPart, ...]:
        return parts.installed()

    async def run() -> tuple[tuple[AgentPart, ...], tuple[AgentPart, ...]]:
        with parts.scope((ONE,)):
            inside = asyncio.create_task(seen())
        outside = asyncio.create_task(seen())
        return await inside, await outside

    assert asyncio.run(run()) == ((ONE,), (ONE, TWO))


def test_a_scope_never_adds_a_part(installing):
    installing((ONE,))

    with pytest.raises(ValueError, match="'two'"), parts.scope((TWO,)):
        pass


def _placed(name: str, after: str | None) -> PlacedSkill:
    return PlacedSkill(SkillDefinition(name=name, description=name), after=after)


def test_install_puts_each_scope_together_and_refuses_a_broken_one(installing):
    """A skill anchored on another part's skill places with both installed
    and fails alone, so a scope that keeps only its part stops the start."""
    base = AgentPart(name="base", skills=lambda: (_placed("anchor", None),))
    leaning = AgentPart(name="leaning", skills=lambda: (_placed("leaner", "anchor"),))
    installing((base, leaning), scopes=((base,),))
    with parts.scope((base,)):
        assert "leaner" not in builtin_skills()
    before = parts.installed()

    with pytest.raises(ValueError, match="'leaner'.*'anchor'"):
        installing((base, leaning), scopes=((leaning,),))

    assert parts.installed() == before
