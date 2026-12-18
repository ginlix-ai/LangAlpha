---
name: org-catalog
description: "The organization's skills: what reaches the user, their versions and who maintains them. Read it when the user asks about an organization skill or wants to share one."
---

# Organization skills

The organization publishes skills to its members. One that reaches the user sits with the shared skills, takes the place of any skill of the user's own with the same name, and is listed in your context like any other.

```bash
la catalog list                                # every organization skill the user sees: live version, who it reaches, whether they maintain it
la catalog show <name>                         # its versions with their notes, its maintainers
la catalog get <name> --to <task>/<name>       # the live version's whole folder (the latest when none is live); add a version number for another
la catalog diff <name> <from> [<to>]           # what changed, file by file
```

A skill is its whole folder: SKILL.md with its scripts, references and templates. Its folder under `.agents/skills/` is read-only, and a workspace skill of the same name is replaced by the organization's. To change one for this workspace, fork it under a new name, replace the `.agents/skills/<name>/` paths inside the fork with the new name (or it keeps running the organization's scripts), then save it:

```bash
la catalog get <name> --as <new-name> --to .agents/skills/<new-name>   # sets name: in SKILL.md, nothing else
la skills save <new-name>                                              # once the paths are replaced
```

An edit made in the organization's folder anyway is kept, when the next delivery arrives, as an account skill `<name>-edited` (`-edited-2` and on when that name is taken), turned off until the user turns it on in Plugins.

A skill's maintainers publish and roll it back, and the organization's or a team's admins set who it reaches. When the user wants an organization skill changed or shared and is none of these, tell them who maintains it (`la catalog show <name>`), or that an admin deploys it in the app. To share a skill of their own with the organization for the first time, the user publishes it in the app (Plugins, open the skill, Publish to organization); it reaches no one until an admin chooses who gets it, and the user maintains it from then on.
