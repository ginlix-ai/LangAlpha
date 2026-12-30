"""research-conventions is a shared layer: the research skills mandate reading
it, so a user disable of it alone must not strand their first mandated read."""

from unittest.mock import AsyncMock

import pytest

from harness.agent.middleware.skills.registry import (
    builtin_skills,
    build_effective_skill_registry,
    resolve_disabled_skills,
)
from harness.core.sandbox import SkillDelivery
from tests.unit.core.sandbox.test_fresh_sync_manifest import _make_sandbox, _setup_manifest

LAYER = "research-conventions"
#: The layer, the skills that read it and dashboard-page are finance's.
pytestmark = pytest.mark.pack("finance")


def _dependents() -> list[str]:
    return sorted(name for name, s in builtin_skills().items() if LAYER in s.requires)


def _shipped_dependents() -> list[str]:
    """Shipped skills whose own files point into the layer, from disk.

    The registry entry is what a disable acts on, so a skill that reads the
    layer has to declare it there; scanning the bundles is what catches the
    next research skill that lands without the declaration.
    """
    from harness.config.plugins import bundled_skill_dirs

    found = set()
    for root in bundled_skill_dirs():
        for skill_dir in root.iterdir():
            if not skill_dir.is_dir() or skill_dir.name in (LAYER, ""):
                continue
            if skill_dir.name not in builtin_skills():
                continue
            for path in skill_dir.rglob("*.md"):
                if f".agents/skills/{LAYER}/" in path.read_text(encoding="utf-8"):
                    found.add(skill_dir.name)
                    break
    return sorted(found)


@pytest.mark.parametrize("name", _shipped_dependents())
def test_skill_that_reads_the_layer_declares_it(name):
    assert LAYER in builtin_skills()[name].requires


def test_layer_survives_its_own_disable():
    """The switch that takes the layer away is the dependent's, not its own."""
    assert resolve_disabled_skills({LAYER}) == frozenset()

    registry = build_effective_skill_registry(disabled_skills={LAYER})
    assert LAYER in registry
    assert "comps-analysis" in registry


def test_layer_goes_when_every_dependent_is_off():
    disabled = {LAYER, *_dependents()}
    assert resolve_disabled_skills(disabled) == frozenset(disabled)
    assert LAYER not in build_effective_skill_registry(disabled_skills=disabled)


def test_disabling_a_dependent_keeps_the_layer():
    registry = build_effective_skill_registry(disabled_skills={"comps-analysis"})
    assert "comps-analysis" not in registry
    assert LAYER in registry


@pytest.mark.asyncio
async def test_sandbox_sync_keeps_the_layer(tmp_path):
    """The sync reads the same rule, so the mandated read finds a file."""
    for name in (LAYER, "comps-analysis"):
        (tmp_path / name).mkdir()
        (tmp_path / name / "SKILL.md").write_text("body", encoding="utf-8")

    async def delivered(disabled, withheld=frozenset()):
        sandbox = _make_sandbox()
        sandbox._read_unified_manifest = AsyncMock(return_value=await _setup_manifest(sandbox))
        await sandbox.sync_sandbox_assets(
            skill_dirs=[str(tmp_path)],
            skills=SkillDelivery(disabled=disabled, withheld=withheld),
        )
        return sandbox._prune_remote_skills.await_args.args[0]

    assert await delivered(frozenset({LAYER})) == {LAYER, "comps-analysis"}
    assert await delivered(frozenset({LAYER, *_dependents()})) == set()
    assert await delivered(frozenset(), frozenset({LAYER})) == {"comps-analysis"}


def test_dashboard_apps_keep_the_kit_they_read():
    """interactive-dashboard's apps read the dashboard kit from dashboard-page's
    references, so dashboard-page's disable alone does not take it away."""
    assert "dashboard-page" in builtin_skills()["interactive-dashboard"].requires
    assert "dashboard-page" in build_effective_skill_registry(
        disabled_skills={"dashboard-page"}
    )
    assert "dashboard-page" not in build_effective_skill_registry(
        disabled_skills={"dashboard-page", "interactive-dashboard"}
    )
