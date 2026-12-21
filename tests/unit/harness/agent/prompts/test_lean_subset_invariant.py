"""Lean must be a strict subset of detailed, on every rendered surface.

The whole guidance design rests on there being one template body with the
coaching fenced off — not two texts to keep in sync. This catches the drift
that would reintroduce: text parked in an ``{% else %}``, or a lean-only
rewording that detailed never got.
"""

from collections import Counter
from types import SimpleNamespace

import pytest

from harness.agent.prompts import guidance_template_vars, init_loader
from harness.agent.subagents import SubagentCompiler, SubagentRegistry
from tests.unit.packs.deployment import runs

# Text lean is permitted to introduce, because the steering genuinely inverts
# between tiers rather than merely expanding. Every entry costs the drift
# guarantee for that block, so each needs a comment saying why it inverts.
# Keep this list near-empty.
EITHER_OR_ALLOWLIST: list[str] = []

#: Finance's subagents, which only a session running finance can render.
FINANCE_SUBAGENTS = ("data-prep", "equity-analyst")
_SUBAGENT_NAMES = ["research", "general-purpose", *FINANCE_SUBAGENTS, "report-builder"]
SUBAGENTS = [
    pytest.param(name, marks=pytest.mark.pack("finance"))
    if name in FINANCE_SUBAGENTS
    else name
    for name in _SUBAGENT_NAMES
]

_STUB_TOOL_SETS = {
    n: [SimpleNamespace(name=n)]
    for n in ["execute_code", "bash", "filesystem", "web_search", "finance", "think", "todo"]
}


class _PinnedConfig:
    """The slice of ``AgentConfig`` the compiler reads, pinned to one level.

    The runtime resolves a level per model in ``resolve_llm_config``; this
    surface only needs both levels rendered from the same definition.
    """

    llm = None

    def __init__(self, guidance: str) -> None:
        self._guidance = guidance

    def prompt_guidance_for_role(self, role: str) -> str:
        return self._guidance

    def feature_enabled(self, key: str) -> bool:
        return False

    def client_for_role(self, role: str, *, fallback_to_main: bool = False):
        return None


def _render_pair(surface: str) -> tuple[str, str]:
    """Return (detailed, lean) for a surface name."""
    loader = init_loader()
    base, _, scratchpad = surface.partition("+")
    if base in ("analyst", "chief-of-staff"):
        # No tool_summary: the main agent's roster lives in the baseline now,
        # so the shipped render is the one that points at <mcp-servers>.
        kwargs = dict(
            crawl_enabled=True,
            scratchpad_enabled=bool(scratchpad),
        )
        if base == "chief-of-staff":
            kwargs["role"] = "chief_of_staff"
        return (
            loader.get_system_prompt(**guidance_template_vars("detailed"), **kwargs),
            loader.get_system_prompt(**guidance_template_vars("lean"), **kwargs),
        )
    defn = SubagentRegistry().get(surface)
    assert defn is not None, f"unknown subagent {surface}"

    def compile_at(level: str) -> str:
        compiler = SubagentCompiler(
            current_time="2026-01-01", thread_id="t", tool_sets=_STUB_TOOL_SETS,
            config=_PinnedConfig(level),
        )
        return compiler.compile(defn)["system_prompt"]

    return compile_at("detailed"), compile_at("lean")


def _significant(text: str) -> Counter:
    """Non-blank, non-fence lines. Whitespace-only differences around a fence
    are an artifact of Jinja trimming, not content drift."""
    return Counter(line.strip() for line in text.splitlines() if line.strip())


# "+scratchpad" renders the surface with the feature on; the bare name is the
# flag-off render every user gets by default.
_MAIN_SURFACES = ["analyst", "analyst+scratchpad", "chief-of-staff", "chief-of-staff+scratchpad"]
SURFACES = [*_MAIN_SURFACES, *SUBAGENTS]


@pytest.mark.parametrize("surface", SURFACES)
class TestLeanSubset:
    def test_lean_introduces_no_new_text(self, surface):
        detailed, lean = _render_pair(surface)
        extra = _significant(lean) - _significant(detailed)
        unexplained = [
            line
            for line in extra
            if not any(allowed in line for allowed in EITHER_OR_ALLOWLIST)
        ]
        assert not unexplained, (
            f"{surface}: lean renders text absent from detailed. Either move it "
            f"outside the fence so both tiers get it, or register it in "
            f"EITHER_OR_ALLOWLIST with a note on why the steering inverts:\n"
            + "\n".join(f"  + {line}" for line in sorted(unexplained)[:10])
        )

    def test_lean_is_not_larger(self, surface):
        detailed, lean = _render_pair(surface)
        assert len(lean) <= len(detailed)


def test_at_least_one_surface_actually_differs():
    """Guards against the invariant passing vacuously — if no fence is wired,
    lean == detailed everywhere and the subset check proves nothing."""
    finance = runs("finance")
    rendered = [
        s
        for s in [*_MAIN_SURFACES, *_SUBAGENT_NAMES]
        if finance or s not in FINANCE_SUBAGENTS
    ]
    differing = [s for s in rendered if len(set(_render_pair(s))) > 1]
    assert differing, "no surface renders lean differently from detailed"


def test_reads_only_teaches_nothing_it_cannot_do():
    """The prompt of a turn that saves nothing: no section on writing files
    or memory, delegating or reports, and no word of how to do either, at
    either level."""
    for level in ("lean", "detailed"):
        prompt = init_loader().get_system_prompt(
            reads_only=True,
            show_widget_enabled=False,
            code_enabled=False,
            bash_enabled=False,
            memory_enabled=True,
            user_memory_enabled=False,
            user_data_enabled=False,
            channels_enabled=True,
            langalpha_doc_enabled=True,
            drive_shared=True,
            **guidance_template_vars(level),
        )
        assert "`.agents/memory/memory.md`" in prompt
        for taught in (
            "How to save a memory", "Before you write `agent.md`", "Task()", "mkdir",
            "Produce deliverables", "HTML report", "attached file", "subagents.",
            "la skills save", "Change a file there",
        ):
            assert taught not in prompt, (level, taught)
