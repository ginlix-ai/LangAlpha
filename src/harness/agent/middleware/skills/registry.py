"""
Skill registry for dynamic tool loading.

This module defines the registry of available skills. A skill loads when the
agent reads its SKILL.md or a turn requests it; any tools it gates are
pre-registered but hidden until then.
"""

from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from functools import lru_cache
from types import MappingProxyType
from typing import Any, Callable, Literal

from harness.agent.parts import (
    AgentPart,
    PlacedSkill,
    installed,
    merge_by_part,
    place_by_anchor,
    process_parts,
)
from src.config.features import is_feature_enabled_system
from src.config.settings import get_workflow_orchestration_config


@dataclass
class SkillDefinition:
    """Definition of a loadable skill.

    Attributes:
        name: Unique skill identifier
        description: Human-readable description of what the skill does
        tool_names: Names of the tools this skill hides until it loads. The
            agent build registers each tool (RunWorkflow is a per-thread
            factory tool that can't be instantiated at import time); the skill
            only controls its visibility.
        switched_tools: Names of tools the agent binds without loading this
            skill but drops when the skill is switched off. Never hidden
            until the skill loads; listed with the skill so the Plugins page
            shows what its switch removes.
        skill_md_path: Where the agent reaches SKILL.md, not where the repo
            keeps it. A sandbox-relative suffix, matched against the reads
            the agent makes under ``.agents/skills/``, which the sync
            flattens every source into. A shipped skill's files live in the
            bundle that declares it; that path never appears here.
        hidden: Activated only programmatically (via additionalContext), so
            it stays out of listings, the manifest and the sandbox.
        system_gate: Deployment kill switch for skills owned by a config section
            rather than the feature catalog. False drops the skill everywhere.
        source_dir: Absolute host directory containing ``<name>/SKILL.md`` for
            user-tier skills. It lets the loader read the body without any
            ``skill_dirs`` search. None for platform skills.
        origin: Whose content this is. "user" entries get trust framing in the
            manifest and the user-tier wire shape in the API.
        requires: Names of registry skills this one reads at runtime. A
            required skill survives a disable of its own for as long as one
            skill declaring it is not itself disabled (see
            ``resolve_disabled_skills``).
        tool_set: The switchable tool set whose tools this skill teaches. A
            turn whose tool ceiling takes the set off binds none of them, so
            its registry leaves the skill out.
    """

    name: str
    description: str
    tool_names: tuple[str, ...] = ()
    switched_tools: tuple[str, ...] = ()
    skill_md_path: str | None = None
    hidden: bool = False
    command: str | None = None
    # Feature-flag key (src/config/features.py) owning this skill; the skill
    # drops out of every accessor while the feature's system default is off.
    # Per-user resolution happens at agent build (SkillsMiddleware injection).
    feature: str | None = None
    system_gate: Callable[[], bool] | None = None
    source_dir: str | None = None
    origin: Literal["platform", "user"] = "platform"
    requires: tuple[str, ...] = ()
    tool_set: str | None = None

    def listed_tool_names(self) -> list[str]:
        """Every tool this skill's switch governs, for listings."""
        return [*self.tool_names, *self.switched_tools]


def _run_workflow_enabled() -> bool:
    return get_workflow_orchestration_config().enabled


def _is_enabled(
    skill: SkillDefinition, feature_resolver: Callable[[str], bool] | None = None
) -> bool:
    """Availability gate: skills whose deployment switch or owning feature is
    off drop out of every accessor (listings, lookups, sandbox sync).

    ``feature_resolver`` defaults to the system gate, the no-user-context
    default these accessors run under. The agent build injects a per-user
    resolver (via ``get_skill_registry``) so a user's opt-in/out is honored
    when skills are assembled for that build. ``system_gate`` is a deployment
    kill switch, so no resolver overrides it.
    """
    if skill.system_gate is not None and not skill.system_gate():
        return False
    if skill.feature is None:
        return True
    resolve = feature_resolver or is_feature_enabled_system
    return resolve(skill.feature)


# The agent's own skills, in the order the model reads them; the installed
# parts place theirs among these (see ``builtin_skills``).
# Skills are pre-registered at agent creation but tools are hidden until loaded
_OWN_SKILLS: dict[str, SkillDefinition] = {
    "run-workflow": SkillDefinition(
        name="run-workflow",
        # Keep in sync with the `description:` in
        # plugins/langalpha_service/skills/run-workflow/SKILL.md
        # frontmatter (locked by a unit test). RunWorkflow itself is a per-thread
        # factory tool registered in agent.py, so it's gated by name here.
        description=(
            "Orchestrate parallel subagent pipelines from a JavaScript workflow "
            "script. Fan out work across many items (tickers, filings, findings) "
            "then synthesize, or run a saved workflow by name. "
            "Unlocks the RunWorkflow tool."
        ),
        tool_names=("RunWorkflow",),
        skill_md_path="skills/run-workflow/SKILL.md",
        system_gate=_run_workflow_enabled,
    ),
    "langalpha-doc": SkillDefinition(
        name="langalpha-doc",
        # Keep in sync with the `description:` in
        # plugins/langalpha_service/skills/langalpha-doc/SKILL.md
        # frontmatter (locked by a unit test).
        description=(
            "How the platform under you works: the computer and its "
            "workspaces, files and what survives a restart, conversation "
            "transcripts, saved tool results, memory, chat apps, and adding "
            "skills, MCP servers, brokerages or plugins. Read it when the "
            "user points back at an earlier conversation, when something is "
            "missing or behaves unexpectedly, before adding any of those, "
            "and when the user asks how the platform works and you don't "
            "know."
        ),
        # No `command`: the prompt points into its reference files, and a
        # user has no reason to invoke it.
        skill_md_path="skills/langalpha-doc/SKILL.md",
    ),
    "knowledge-base": SkillDefinition(
        name="knowledge-base",
        # Keep in sync with the `description:` in
        # plugins/langalpha_service/skills/knowledge-base/SKILL.md
        # frontmatter (locked by a unit test). Its bundle's plugin.json
        # withholds it from an account without the knowledge base.
        description=(
            "Knowledge bases: listing and reading their entries, and "
            "publishing, updating or unpublishing one with `la knowledge`. "
            "Read it before you list a knowledge base or change an entry."
        ),
        skill_md_path="skills/knowledge-base/SKILL.md",
    ),
    "pdf": SkillDefinition(
        name="pdf",
        description="Read, fill and build PDFs: inspect structure and fonts, extract text and tables with pdfplumber and poppler, fill and flatten AcroForms with pypdf, create with reportlab, merge, split and encrypt with qpdf, and verify by rendering the page and looking at it",
        skill_md_path="skills/pdf/SKILL.md",
    ),
    "docx": SkillDefinition(
        name="docx",
        description="Word documents a human will review and edit: build with python-docx, edit an existing file in place with tracked changes and comment threads, render, validate",
        skill_md_path="skills/docx/SKILL.md",
    ),
    "pptx": SkillDefinition(
        name="pptx",
        description="PowerPoint decks built with pptxgenjs and native charts, existing decks edited in place with python-pptx, then rendered to images and audited for overflow, overlap, bounds and typography before delivery",
        skill_md_path="skills/pptx/SKILL.md",
    ),
    "xlsx": SkillDefinition(
        name="xlsx",
        description="Excel workbooks with live formulas: build or edit .xlsx models with openpyxl, recalculate with IronCalc or LibreOffice, audit conventions, profile messy uploads, render for review",
        skill_md_path="skills/xlsx/SKILL.md",
    ),
    "inline-widget": SkillDefinition(
        name="inline-widget",
        description="Inline HTML widgets: charts, dashboards, tables, calculators, galleries and questions the user answers by clicking, rendered in the chat via ShowWidget",
        skill_md_path="skills/inline-widget/SKILL.md",
    ),
    "interactive-dashboard": SkillDefinition(
        name="interactive-dashboard",
        description="Interactive web apps served from the computer via preview URL: dashboards, trackers, screeners, monitors, tools, multi-page or React apps, anything that needs a running server",
        skill_md_path="skills/interactive-dashboard/SKILL.md",
        command="web-app",
    ),
    "web-scraping": SkillDefinition(
        name="web-scraping",
        description="Web scraping: scrape_page / scrape_pages MCP tools for fetching pages as markdown, HTML, or text (fast HTTP, browser rendering, anti-bot stealth), plus the direct Scrapling Python API for selectors, sessions, and spiders",
        skill_md_path="skills/web-scraping/SKILL.md",
        command="web-scraping",
    ),
    "browser": SkillDefinition(
        name="browser",
        description="A real Chrome on this computer, driven from Bash with the `agent-browser` command, for pages that only show what you need after clicking, typing or running JavaScript. The person can watch it live and use it with you",
        skill_md_path="skills/browser/SKILL.md",
        command="browser",
        feature="browser",
    ),
    "html-report": SkillDefinition(
        name="html-report",
        description="Self-contained styled HTML reports written to the task directory: PDF-exportable research documents with inline data, charts, and theme-aware CSS",
        skill_md_path="skills/html-report/SKILL.md",
        command="html-report",
    ),
    "ui-design": SkillDefinition(
        name="ui-design",
        description="Design-quality reference for financial-research visual output: typography, color, composition, and avoiding generic AI aesthetics",
        skill_md_path="skills/ui-design/SKILL.md",
    ),
    "data-catalog": SkillDefinition(
        name="data-catalog",
        # Keep in sync with the `description:` in
        # plugins/firecrawl/skills/data-catalog/SKILL.md frontmatter (locked by a unit test).
        description=(
            "Structured data the market data servers don't carry, from a catalog of "
            "providers called in code: earnings call transcripts with speakers, segment "
            "revenue and KPIs, as-reported statements, analyst ratings and consensus, "
            "unusual options activity, 'why is it moving' notes, 10-K/10-Q item text, "
            "13F/13D/Form 4 ownership, FedWatch rate probabilities, Commitments of "
            "Traders positioning, senators' trades, federal contracts, private funding "
            "rounds, executive podcast appearances, search interest, web traffic, "
            "prediction markets. Triggers on any of these, or when a request needs a "
            "dataset the built-in tools lack."
        ),
        skill_md_path="skills/data-catalog/SKILL.md",
    ),
    "alt-data": SkillDefinition(
        name="alt-data",
        # Keep in sync with the `description:` in
        # plugins/alternative_data/skills/alt-data/SKILL.md frontmatter (locked by a unit test).
        description=(
            "Social sentiment and alternative data, called from code one paid channel at "
            "a time: Reddit and X chatter on a ticker, Truth Social posts, Weibo, "
            "Xiaohongshu, Zhihu and WeChat articles (微博 小红书 知乎 公众号), headline sentiment "
            "labels, Fear & Greed, retail trading flow, congress trades, web traffic, app"
            " store ranks and reviews, Google Trends, Glassdoor reviews, job boards "
            "(Greenhouse, Ashby, Lever, Workday) and LinkedIn headcount, Trustpilot "
            "company reviews, crypto funding, open interest and ETF flows, Kalshi and "
            "Polymarket odds. Triggers on retail or social sentiment, alternative data, "
            "or any of these sources."
        ),
        skill_md_path="skills/alt-data/SKILL.md",
    ),
}


@dataclass(frozen=True)
class _Builtins:
    skills: Mapping[str, SkillDefinition]
    subagent_withheld: frozenset[str]


@lru_cache(maxsize=8)
def _builtins(parts: tuple[AgentPart, ...]) -> _Builtins:
    # Keyed on the parts, as the subagent roster is: every accessor and every
    # build reads this, a process that installs once works it out once, and a
    # test that swaps them sees it.
    given = _placed(parts)
    merge_by_part(
        "skill",
        ((name, {placed.skill.name: placed}) for name, placed in given),
        taken=dict.fromkeys(_OWN_SKILLS, "the agent"),
    )
    skills = {**_OWN_SKILLS, **{placed.skill.name: placed.skill for _, placed in given}}
    order = place_by_anchor(
        "skill",
        list(_OWN_SKILLS),
        ((name, placed.skill.name, placed.after) for name, placed in given),
    )
    withheld = {placed.skill.name for _, placed in given if not placed.subagents}
    for part_name, placed in given:
        for dependent in placed.needed_by:
            if dependent not in skills:
                raise ValueError(
                    f"the {part_name!r} agent part says the skill "
                    f"{placed.skill.name!r} is needed by {dependent!r}, which no "
                    f"skill has"
                )
            # A copy: the agent's own definition stays as it is for a build
            # without this part.
            skills[dependent] = replace(
                skills[dependent],
                requires=(*skills[dependent].requires, placed.skill.name),
            )
    return _Builtins(
        skills=MappingProxyType({name: skills[name] for name in order}),
        subagent_withheld=frozenset(withheld),
    )


def _placed(parts: tuple[AgentPart, ...]) -> list[tuple[str, PlacedSkill]]:
    """Every skill ``parts`` place, with the name of the part placing it."""
    return [
        (part.name, placed)
        for part in parts
        if part.skills is not None
        for placed in part.skills()
    ]


def builtin_skills(parts: tuple[AgentPart, ...] | None = None) -> Mapping[str, SkillDefinition]:
    """Every built-in skill by name, in the order the model reads them: the
    agent's own and the parts' (the installed ones by default), before any
    gate drops one."""
    return _builtins(installed() if parts is None else parts).skills


def subagent_withheld_skills() -> frozenset[str]:
    """Skills no subagent gets, as the installed parts place them."""
    return _builtins(installed()).subagent_withheld


@lru_cache(maxsize=8)
def part_skills(parts: tuple[AgentPart, ...]) -> Mapping[str, SkillDefinition]:
    """The skills ``parts`` place, by name, without the agent's own: how the
    names an absent part would add are read."""
    return MappingProxyType({placed.skill.name: placed.skill for _, placed in _placed(parts)})


def absent_skills() -> frozenset[str]:
    """The skills the packs this process does not run would add. Their
    folders may sit in a bundle the deployment loads, so every reader of a
    skill folder leaves these out. The process's, whatever turn's scope asks
    (``process_parts``): a turn's own registry already leaves out the skills
    of the parts it does not run."""
    return frozenset(part_skills(process_parts()[1]))


# Built-ins no build ships any more: the ones only the retired Flash agent
# loaded, and x-api, whose X API server is retired. Threads still name them,
# and no build has a SKILL.md for them.
RETIRED_SKILLS = frozenset({"secretary", "automation", "x-api"})


def build_user_skill_definitions(
    specs: Sequence[Any],
    *,
    source_dir: str | None,
    workspace_source_dir: str | None = None,
) -> dict[str, SkillDefinition]:
    """Build registry entries for a user's uploaded skills.

    ``specs`` is duck-typed (needs ``.name``/``.description``, optional
    ``.command``/``.workspace_scoped``) so the server's spec dataclass never
    has to be imported here. Every entry is docs-only (no tools) and carries
    ``skill_md_path="skills/<name>/SKILL.md"`` so auto-load on ``Read`` of
    ``.agents/skills/<name>/SKILL.md`` matches with no extra code.

    The two tiers read from different host dirs (see
    ``load_user_skill_bundle``); a spec whose tier has no dir is skipped
    rather than pointed at the other one's.
    """
    out: dict[str, SkillDefinition] = {}
    for spec in specs:
        root = (
            workspace_source_dir
            if getattr(spec, "workspace_scoped", False)
            else source_dir
        )
        if root is None:
            continue
        out[spec.name] = SkillDefinition(
            name=spec.name,
            description=spec.description,
            skill_md_path=f"skills/{spec.name}/SKILL.md",
            command=getattr(spec, "command", None) or spec.name,
            origin="user",
            source_dir=root,
        )
    return out


def resolve_disabled_skills(disabled: Iterable[str]) -> frozenset[str]:
    """Drop from *disabled* every skill another, undisabled skill declares
    in ``requires``.

    A shared layer like ``research-conventions`` carries no command of its
    own and is reached only through the skills that mandate reading it, so
    switching it off while one of them is on would point that skill's first
    mandated read at a file the sandbox sync never uploads. The dependent's
    own switch is the one that takes the layer away.
    """
    blocked = frozenset(disabled)
    if not blocked:
        return blocked
    return blocked - {
        required
        for name, skill in builtin_skills().items()
        if name not in blocked
        for required in skill.requires
    }


def build_effective_skill_registry(
    *,
    feature_resolver: Callable[[str], bool] | None = None,
    disabled_skills: Iterable[str] = (),
    user_skills: Sequence[Any] = (),
    user_skill_dir: str | None = None,
    workspace_skill_dir: str | None = None,
    withheld: Iterable[str] = (),
    tool_sets_off: Collection[str] = (),
) -> dict[str, SkillDefinition]:
    """Assemble the per-build registry every agent surface consumes.

    Feature gating, minus the user's builtin disables (as
    ``resolve_disabled_skills`` reads them) and the built-ins the turn's
    computer does not carry (``withheld``, the config's ``withheld_skills``,
    which no ``requires`` keeps), plus the user's uploaded skills. Both are
    taken from the built-ins before the user's skills merge, so a user's own
    skill of the same name stays, as it shadows the built-in where nothing is
    withheld. The skills that teach a tool set the turn's ceiling takes off
    (``tool_sets_off``, see ``SkillDefinition.tool_set``) are left out too.
    The one assembly path
    shared by the agent build, the subagent compiler and the server's per-turn
    checks, so a gate applied in one can't be missed in another.
    """
    registry = {
        name: skill
        for name, skill in get_skill_registry(feature_resolver=feature_resolver).items()
        if skill.tool_set is None or skill.tool_set not in tool_sets_off
    }
    for name in resolve_disabled_skills(disabled_skills) | set(withheld):
        registry.pop(name, None)
    registry.update(
        build_user_skill_definitions(
            user_skills,
            source_dir=user_skill_dir,
            workspace_source_dir=workspace_skill_dir,
        )
    )
    return registry


def turn_skill_registry(
    config: Any,
    ceiling: Any,
    *,
    reach: Collection[str] | None,
    connected: Collection[str] | None,
    direct_tools: Iterable[Any] = (),
) -> tuple[dict[str, SkillDefinition], frozenset[str]]:
    """The registry of one turn's build under its ``ceiling`` and its parts
    scope, before the build's own trims (a gate's tool it did not register,
    what a part withholds), and the skills it withholds from the built-ins:
    the agent build and a slash command's detection (``turn_skill_names`` in
    the server) both read it, so a command never matches a skill the build
    then refuses.

    Beside ``build_effective_skill_registry``'s gates, the skills of the
    bundles the scope leaves out go, and so does a skill whose servers
    (``config.skill_servers``) the agent cannot call. Through its code it
    calls the servers in ``reach`` (``turn_reach``), or with that None every
    one ``connected`` names (every one, with that None too); where the
    ceiling takes code off, it calls the servers of its ``direct_tools``
    alone.
    """
    from harness.agent.middleware.direct_mcp import direct_tool_meta
    from harness.agent.subagents.ceiling import left_out_bundles, sets_off
    from harness.config.plugins import bundle_skills, unavailable_skills

    withheld = frozenset(getattr(config, "withheld_skills", None) or ())
    if left_bundles := left_out_bundles():
        withheld |= bundle_skills(left_bundles)
    off = sets_off(ceiling)
    if skill_servers := getattr(config, "skill_servers", None):
        available = (
            (reach if reach is not None else connected)
            if "execute_code" not in off
            else {
                server
                for tool in direct_tools
                if (server := (direct_tool_meta(tool) or {}).get("server")) is not None
                and (reach is None or server in reach)
            }
        )
        if available is not None:
            withheld |= unavailable_skills(skill_servers, frozenset(available))
    registry = build_effective_skill_registry(
        feature_resolver=getattr(config, "feature_enabled", None),
        disabled_skills=getattr(config, "disabled_skills", None) or (),
        user_skills=getattr(config, "user_skills", None) or (),
        user_skill_dir=getattr(config, "user_skill_dir", None),
        workspace_skill_dir=getattr(config, "workspace_skill_dir", None),
        withheld=withheld,
        tool_sets_off=off,
    )
    return registry, withheld


def get_skill_registry(
    *,
    feature_resolver: Callable[[str], bool] | None = None,
) -> dict[str, SkillDefinition]:
    """Get the enabled skills.

    Args:
        feature_resolver: Optional per-user feature gate. Defaults to the
              system gate; the agent build passes the build's own
              ``feature_enabled`` so opt-in/out drops the skill for that user.

    Returns:
        Dict of skill name to SkillDefinition for enabled skills
    """
    return {
        name: skill
        for name, skill in builtin_skills().items()
        if _is_enabled(skill, feature_resolver)
    }


def skills_outside_sandbox() -> frozenset[str]:
    """Built-in skills the sandbox does not carry, even when their directory
    is on disk.

    One gated off (``_is_enabled``) has nothing to offer there, and a hidden
    one reaches the agent only as a body injected from the host. A skill of a
    pack this process does not run is in it too (``absent_skills``). The
    sandbox sync leaves these out and a summary does not send the agent back
    to them. A user's skill is never in it. The process's parts, whatever
    turn's scope asks: every turn on a computer shares what it carries.
    """
    return absent_skills() | frozenset(
        name
        for name, skill in builtin_skills(process_parts()[0]).items()
        if skill.hidden or not _is_enabled(skill)
    )


def get_skill(skill_name: str) -> SkillDefinition | None:
    """Get an enabled skill definition by name, or None."""
    skill = builtin_skills().get(skill_name)
    if skill is None or not _is_enabled(skill):
        return None
    return skill


def get_command_to_skill_map() -> dict[str, str]:
    """Map slash command names to skill names.

    Returns a dict where keys are command strings (e.g. "3-statement-model")
    and values are skill names (e.g. "3-statements"). Only includes enabled
    skills that have a non-None command field.
    """
    return {
        skill.command: name
        for name, skill in builtin_skills().items()
        if skill.command and _is_enabled(skill)
    }


def list_skills() -> list[dict[str, Any]]:
    """List available skills with their metadata.

    Hidden skills are excluded from listings (they can only be activated
    programmatically via additionalContext).

    Returns:
        List of skill info dicts with name, description, and tool count
    """
    return [
        {
            "name": skill.name,
            "description": skill.description,
            "tool_count": len(skill.listed_tool_names()),
            "tools": skill.listed_tool_names(),
            "command": skill.command,
        }
        for skill in builtin_skills().values()
        if _is_enabled(skill) and not skill.hidden
    ]
