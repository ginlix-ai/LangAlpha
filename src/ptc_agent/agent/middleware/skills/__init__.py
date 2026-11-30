"""
Skills module — registry, middleware, and helpers for dynamic tool loading.

This module provides:
- SkillDefinition: Dataclass for defining loadable skills
- builtin_skills: Every built-in skill, the agent's and the installed parts'
- SkillsMiddleware: Unified middleware for skill discovery and tool gating
- Helper functions for skill management
"""

from ptc_agent.agent.middleware.skills.content import (
    SkillPrefixResult,
    SkillRequest,
    build_skill_content,
    compute_already_loaded,
    load_skill_content,
    resolve_skill_dir,
)
from ptc_agent.agent.middleware.skills.discovery import SkillMetadata
from ptc_agent.agent.middleware.skills.lock import (
    SkillLockEntry,
    SkillsLockFile,
)
from ptc_agent.agent.middleware.skills.registry import (
    SkillDefinition,
    absent_skills,
    build_effective_skill_registry,
    builtin_skills,
    get_command_to_skill_map,
    get_skill,
    get_skill_registry,
    list_skills,
    resolve_disabled_skills,
    skills_outside_sandbox,
    subagent_withheld_skills,
)
from ptc_agent.agent.middleware.skills.middleware import (
    SkillsMiddleware,
)

__all__ = [
    "SkillDefinition",
    "SkillLockEntry",
    "SkillMetadata",
    "SkillsLockFile",
    "SkillPrefixResult",
    "SkillRequest",
    "SkillsMiddleware",
    "absent_skills",
    "build_effective_skill_registry",
    "builtin_skills",
    "build_skill_content",
    "compute_already_loaded",
    "get_command_to_skill_map",
    "get_skill",
    "get_skill_registry",
    "list_skills",
    "load_skill_content",
    "resolve_skill_dir",
    "resolve_disabled_skills",
    "skills_outside_sandbox",
    "subagent_withheld_skills",
]
