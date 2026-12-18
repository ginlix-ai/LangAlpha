"""The server's own built-in skills: how-tos for product features the server
runs, placed in the registry the model reads."""

from __future__ import annotations

from harness.agent.parts import PlacedSkill, SkillDefinition

SKILLS: tuple[PlacedSkill, ...] = (
    PlacedSkill(
        SkillDefinition(
            name="org-catalog",
            # Keep in sync with the `description:` in
            # plugins/langalpha_service/skills/org-catalog/SKILL.md
            # frontmatter (locked by a unit test). Its bundle's plugin.json
            # withholds it from an account without the organization catalog.
            description=(
                "The organization's skills: what reaches the user, their versions "
                "and who maintains them. Read it when the user asks about an "
                "organization skill or wants to share one."
            ),
            skill_md_path="skills/org-catalog/SKILL.md",
        ),
        after="knowledge-base",
    ),
    PlacedSkill(
        SkillDefinition(
            name="org-admin",
            # Keep in sync with the `description:` in
            # plugins/langalpha_service/skills/org-admin/SKILL.md frontmatter
            # (locked by a unit test). Its bundle's plugin.json gives it only to
            # an organization admin, a team admin or a skill's maintainer.
            description=(
                "Changing the organization's skills as a maintainer or admin: "
                "publishing a version, trying a draft, rolling back, unpublishing, "
                "maintainers, and who a skill reaches. Read it before you run "
                "`la admin catalog`."
            ),
            skill_md_path="skills/org-admin/SKILL.md",
        ),
        after="org-catalog",
    ),
)
