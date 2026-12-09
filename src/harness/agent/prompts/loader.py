"""Jinja2 template loader for prompt templates."""

import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any

import yaml
from jinja2 import Environment, FileSystemLoader, nodes

from harness.agent.parts import AgentPart, PromptBuild, installed, merge_by_part
from harness.agent.prompts.formatter import workspace_path_vars
from harness.core.paths import DEFAULT_SANDBOX_ROOT
from src.config.product import get_product
from src.utils.timezone_utils import get_timezone_label, zone_or_none

_SLOTS = "slots"
# The default that follows the product's identity on the prompt's first line.
_FOCUS = "agent_focus"


@dataclass(frozen=True)
class _Rendering:
    """What one set of installed parts adds to every render."""

    env: Environment
    defaults: Mapping[str, Any]


def _template_names(folder: Path) -> list[str]:
    return sorted(path.relative_to(folder).as_posix() for path in folder.rglob("*.j2"))


def _declared_slots(env: Environment, names: list[str]) -> frozenset[str]:
    """The slots the templates ``names`` fill with ``slots('<name>')``."""
    declared: set[str] = set()
    for name in names:
        source = env.loader.get_source(env, name)[0]
        for call in env.parse(source).find_all(nodes.Call):
            if (
                isinstance(call.node, nodes.Name)
                and call.node.name == "slots"
                and call.args
                and isinstance(call.args[0], nodes.Const)
            ):
                declared.add(call.args[0].value)
    return frozenset(declared)


def part_prompt_vars(
    build: PromptBuild, *, taken: Mapping[str, str] = MappingProxyType({})
) -> dict[str, Any]:
    """The installed parts' variables for one build's prompt, beside the
    caller's own, which ``taken`` names with who sets them.

    A variable two of them set would leave its value to the order they are
    passed in, so that is refused rather than settled.
    """
    return merge_by_part(
        "prompt variable",
        (
            (part.name, part.prompt_vars(build))
            for part in installed()
            if part.prompt_vars is not None
        ),
        taken=taken,
    )


class PromptLoader:
    """Load and render Jinja2 prompt templates.

    Uses Jinja2's built-in template object caching for efficient
    repeated template lookups.

    Time is captured once at initialization to ensure consistent
    date values across all prompts (preserves input cache).
    """

    def __init__(
        self,
        templates_dir: Path | None = None,
        session_start_time: datetime | None = None,
    ) -> None:
        """Initialize the prompt loader.

        Args:
            templates_dir: Path to templates directory. Defaults to
                          ./templates relative to this file.
            session_start_time: Time to use for all prompts. If None,
                               captures current time at initialization.
        """
        self.templates_dir = templates_dir or Path(__file__).parent / "templates"
        # Capture session start time once at initialization for cache consistency
        self._session_start_time = session_start_time or datetime.now(tz=UTC)
        self._auto_reload = os.getenv("LANGALPHA_RELOAD") == "1"
        self._config = self._load_config()
        # By the installed parts, so a test that swaps them never renders a
        # template compiled against another set's search path.
        self._renderings: dict[tuple[AgentPart, ...], _Rendering] = {}

    @property
    def env(self) -> Environment:
        return self._rendering().env

    def _rendering(self) -> _Rendering:
        parts = installed()
        rendering = self._renderings.get(parts)
        if rendering is None:
            rendering = self._renderings[parts] = self._build_rendering(parts)
        return rendering

    def _build_rendering(self, parts: tuple[AgentPart, ...]) -> _Rendering:
        """The environment and defaults of ``parts``, refusing a part that
        would replace a template or a default someone else provides: which one
        won would depend on the search order, not on what either meant."""
        own = _template_names(self.templates_dir)
        folders = {
            part.name: part.prompt_templates()
            for part in parts
            if part.prompt_templates is not None
        }
        added = merge_by_part(
            "prompt template",
            ((name, dict.fromkeys(_template_names(folder), name)) for name, folder in folders.items()),
            taken=dict.fromkeys(own, "the agent"),
        )
        env = Environment(
            loader=FileSystemLoader([str(self.templates_dir), *map(str, folders.values())]),
            trim_blocks=True,
            lstrip_blocks=True,
            keep_trailing_newline=True,
            auto_reload=self._auto_reload,
        )
        # Only the agent's templates declare slots: a part's file for a slot
        # none of them names would render nowhere and pass every check.
        declared = _declared_slots(env, own)
        slots: dict[str, list[str]] = {}
        for name, part_name in added.items():
            head, _, rest = name.partition("/")
            if head != _SLOTS:
                continue
            slot, _, file = rest.rpartition("/")
            if not slot or "/" in slot or file != f"{part_name}.md.j2":
                raise ValueError(
                    f"the {part_name!r} agent part's template {name!r} fills "
                    f"no slot: a slot's file is {_SLOTS}/<slot>/{part_name}.md.j2"
                )
            if slot not in declared:
                raise ValueError(
                    f"the {part_name!r} agent part's template {name!r} fills the "
                    f"slot {slot!r}, which no agent template names"
                )
            slots.setdefault(slot, []).append(name)
        filled = {slot: tuple(names) for slot, names in slots.items()}
        env.globals["slots"] = lambda name: filled.get(name, ())

        given = [
            (part.name, dict(part.prompt_defaults()))
            for part in parts
            if part.prompt_defaults is not None
        ]
        # The first line says what the agent does in one sentence, so the
        # first part to give one says it: a part listed after it adds its
        # tools and slots without changing what the agent says it is.
        focus = [entries.pop(_FOCUS) for _, entries in given if _FOCUS in entries]
        defaults = merge_by_part(
            "prompt default",
            given,
            taken={
                **dict.fromkeys(self._config.get("defaults", {}), "prompts.yaml"),
                "product_identity": "the product",
            },
        )
        if focus:
            defaults[_FOCUS] = focus[0]
        return _Rendering(env=env, defaults=MappingProxyType(defaults))

    @property
    def session_date(self) -> str:
        """Get formatted session date (YYYY-MM-DD)."""
        return self._session_start_time.strftime("%Y-%m-%d")

    @property
    def session_datetime(self) -> str:
        """Get formatted session datetime (YYYY-MM-DD HH:MM:SS)."""
        return self._session_start_time.strftime("%Y-%m-%d %H:%M:%S")

    @property
    def session_start_time(self) -> datetime:
        """Get the raw session start time."""
        return self._session_start_time

    def _load_config(self) -> dict:
        """Load configuration from prompts.yaml."""
        config_path = Path(__file__).parent / "config" / "prompts.yaml"
        if config_path.exists():
            return yaml.safe_load(config_path.read_text())
        return {}

    def render(self, template_name: str, **kwargs: Any) -> str:
        """Render a template with variables.

        Args:
            template_name: Path to template relative to templates_dir, or
                to an installed part's template folder
            **kwargs: Variables to pass to the template

        Returns:
            Rendered template string
        """
        rendering = self._rendering()
        template = rendering.env.get_template(template_name)
        # Build context with session time, config defaults, then user overrides
        # Order: session time (lowest) -> config defaults -> the parts'
        # defaults -> kwargs (highest)
        context = {
            "date": self.session_date,
            "datetime": self.session_datetime,
            # The stock layout, so a caller with no workspace bound (a preview,
            # a component rendered on its own) still gets a coherent path table
            # instead of a template error.
            **workspace_path_vars(None, root=DEFAULT_SANDBOX_ROOT),
            # Read here rather than given by a part, so an agent built with
            # none installed still speaks as the deployment's product.
            "product_identity": get_product().identity,
            **self._config.get("defaults", {}),
            **rendering.defaults,
            **kwargs,  # User can override date if needed
        }
        return template.render(**context)

    def get_system_prompt(self, **kwargs: Any) -> str:
        """Get the main system prompt.

        Args:
            **kwargs: Variables to pass to the template

        Returns:
            Rendered system prompt
        """
        return self.render("system.md.j2", **kwargs)

    def get_subagent_prompt(self, subagent_type: str, **kwargs: Any) -> str:
        """Get prompt for a sub-agent type.

        Args:
            subagent_type: Sub-agent type name (researcher, general)
            **kwargs: Variables to pass to the template

        Returns:
            Rendered sub-agent prompt
        """
        return self.render(f"subagents/{subagent_type}.md.j2", **kwargs)

    def get_subagent_base_prompt(
        self,
        *,
        identity_line: str = "",
        role_prompt: str = "",
        role_prompt_template: str | None = None,
        preloaded_skills_content: str = "",
        sections: dict[str, bool] | None = None,
        **kwargs: Any,
    ) -> str:
        """Render a subagent prompt using the unified ``subagent_base.md.j2``.

        Args:
            identity_line: First line of the prompt (agent identity).
            role_prompt: Inline role-specific instructions.
            role_prompt_template: Path to role template (relative to
                ``templates/subagents/``).  Rendered and used as ``role_prompt``
                if ``role_prompt`` is empty.
            preloaded_skills_content: Pre-loaded SKILL.md content to inject.
            sections: Section toggle overrides (``section_<name>`` vars).
            **kwargs: Additional template variables.

        Returns:
            Rendered subagent prompt string.
        """
        # Render role template if specified and no inline role_prompt provided
        if role_prompt_template and not role_prompt:
            role_prompt = self.render(f"subagents/{role_prompt_template}", **kwargs)

        # Convert sections dict to section_* template variables
        section_vars: dict[str, bool] = {}
        for key, value in (sections or {}).items():
            section_vars[f"section_{key}"] = value

        return self.render(
            "subagent_base.md.j2",
            identity_line=identity_line,
            role_prompt=role_prompt,
            preloaded_skills_content=preloaded_skills_content,
            **section_vars,
            **kwargs,
        )

    def get_component(self, component_name: str, **kwargs: Any) -> str:
        """Get a single component template.

        Args:
            component_name: Component name (search_first, visualizations, etc.)
            **kwargs: Variables to pass to the template

        Returns:
            Rendered component string
        """
        return self.render(f"components/{component_name}.md.j2", **kwargs)


# Singleton instance
_loader: PromptLoader | None = None


def get_loader(session_start_time: datetime | None = None) -> PromptLoader:
    """Get the singleton PromptLoader instance.

    Args:
        session_start_time: Optional time to use if creating a new loader.
                           Ignored if loader already exists.

    Returns:
        The global PromptLoader instance
    """
    global _loader
    if _loader is None:
        _loader = PromptLoader(session_start_time=session_start_time)
    return _loader


def init_loader(session_start_time: datetime | None = None) -> PromptLoader:
    """Initialize a new loader with a specific start time.

    This resets any existing loader and creates a new one with the
    specified start time. Use this at the start of a new session.

    Args:
        session_start_time: Time to use for all prompts. If None,
                           captures current time.

    Returns:
        The new PromptLoader instance
    """
    global _loader
    _loader = PromptLoader(session_start_time=session_start_time)
    return _loader


def reset_loader() -> None:
    """Reset the singleton loader (useful for testing)."""
    global _loader
    _loader = None


def format_current_time(dt: datetime, timezone_str: str | None = None) -> str:
    """Format a datetime into a human-readable current time string.

    Pure function — never calls datetime.now() itself. Takes a pre-captured
    datetime and optional timezone string, returns formatted time.

    Args:
        dt: Pre-captured timezone-aware datetime (typically from datetime.now(tz=UTC)).
        timezone_str: Optional IANA timezone (e.g., "America/New_York") to convert to.

    Returns:
        Formatted string like "3:00 PM EST, Monday, February 23, 2026"
    """
    zone = zone_or_none(timezone_str)
    if zone is not None:
        dt = dt.astimezone(zone)
    tz_label = get_timezone_label(dt)
    return dt.strftime("%-I:%M %p") + f" {tz_label}, " + dt.strftime("%A, %B %-d, %Y")
