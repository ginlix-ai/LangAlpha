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
    # The schedule_wakeup tool names both by path, so their descriptions stay
    # short. Their bundle's plugin.json withholds them from an account without
    # wakeups, and no subagent sets a check.
    PlacedSkill(
        SkillDefinition(
            name="check-script",
            # Keep in sync with the `description:` in
            # plugins/langalpha_service/skills/check-script/SKILL.md frontmatter.
            description=(
                "Writing the script a scheduled check runs: what it prints to wake you or "
                "not, remembering what it has seen, feeds that cost money. Read it before "
                "you set a check with a script."
            ),
            skill_md_path="skills/check-script/SKILL.md",
            requires=("setup-checker",),
        ),
        after="org-admin",
        subagents=False,
    ),
    PlacedSkill(
        SkillDefinition(
            name="setup-checker",
            # Keep in sync with the `description:` in
            # plugins/langalpha_service/skills/setup-checker/SKILL.md frontmatter.
            description=(
                "Sending the checker subagent on a scheduled check: its brief, its data "
                "servers, how many steps to give it. Read it before you set a check with an "
                "agent."
            ),
            skill_md_path="skills/setup-checker/SKILL.md",
        ),
        after="check-script",
        subagents=False,
    ),
)
