"""Jinja2 template loader for prompt templates."""

import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any

import yaml
from jinja2 import Environment, FileSystemLoader

from ptc_agent.agent.parts import AgentPart, PromptBuild, installed
from ptc_agent.agent.prompts.formatter import workspace_path_vars
from ptc_agent.core.paths import DEFAULT_SANDBOX_ROOT
from src.utils.timezone_utils import get_timezone_label, zone_or_none

_SLOTS = "slots"


@dataclass(frozen=True)
class _Rendering:
    """What one set of installed parts adds to every render."""

    env: Environment
    defaults: Mapping[str, Any]


def _template_names(folder: Path) -> list[str]:
    return sorted(path.relative_to(folder).as_posix() for path in folder.rglob("*.j2"))


def part_prompt_vars(build: PromptBuild) -> dict[str, Any]:
    """The installed parts' variables for one build's prompt.

    Two parts setting one variable would leave its value to their order, so
    that is refused rather than settled.
    """
    merged: dict[str, Any] = {}
    owners: dict[str, str] = {}
    for part in installed():
        if part.prompt_vars is None:
            continue
        for key, value in part.prompt_vars(build).items():
            if key in owners:
                raise ValueError(
                    f"the {part.name!r} agent part sets the prompt variable "
                    f"{key!r}, which the {owners[key]!r} agent part already sets"
                )
            owners[key] = part.name
            merged[key] = value
    return merged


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
        folders = [self.templates_dir]
        owners = dict.fromkeys(_template_names(self.templates_dir), "the agent")
        slots: dict[str, list[str]] = {}
        for part in parts:
            if part.prompt_templates is None:
                continue
            folder = part.prompt_templates()
            for name in _template_names(folder):
                if name in owners:
                    raise ValueError(
                        f"the {part.name!r} agent part provides the prompt "
                        f"template {name!r}, which {owners[name]} already has"
                    )
                owners[name] = f"the {part.name!r} agent part"
                head, _, rest = name.partition("/")
                if head != _SLOTS:
                    continue
                slot, _, file = rest.rpartition("/")
                if not slot or "/" in slot or file != f"{part.name}.md.j2":
                    raise ValueError(
                        f"the {part.name!r} agent part's template {name!r} fills "
                        f"no slot: a slot's file is {_SLOTS}/<slot>/{part.name}.md.j2"
                    )
                slots.setdefault(slot, []).append(name)
            folders.append(folder)
        filled = {slot: tuple(names) for slot, names in slots.items()}
        env = Environment(
            loader=FileSystemLoader([str(folder) for folder in folders]),
            trim_blocks=True,
            lstrip_blocks=True,
            keep_trailing_newline=True,
            auto_reload=self._auto_reload,
        )
        env.globals["slots"] = lambda name: filled.get(name, ())

        defaults: dict[str, Any] = {}
        default_owners = dict.fromkeys(self._config.get("defaults", {}), "prompts.yaml")
        for part in parts:
            if part.prompt_defaults is None:
                continue
            for key, value in part.prompt_defaults().items():
                if key in default_owners:
                    raise ValueError(
                        f"the {part.name!r} agent part sets the prompt default "
                        f"{key!r}, which {default_owners[key]} already sets"
                    )
                default_owners[key] = f"the {part.name!r} agent part"
                defaults[key] = value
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
