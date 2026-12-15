---
name: org-catalog
description: "The organization's skills: sharing a skill with the organization, publishing a new version, trying a draft, rolling back, unpublishing and deploying. Read it before you change an organization skill or when the user asks to share one."
---

# Organization skills

The organization publishes skills to its members. One that reaches the user sits with the shared skills, takes the place of any skill of the user's own with the same name, and is listed in your context like any other. `la catalog list` shows every organization skill the user sees, its live version, who it reaches and whether the user maintains it; `la catalog show <name>` lists its versions with their notes and its maintainers.

## Changing one

Change an organization skill only when the user asks. `la` only reads the catalog. The changes are the `catalog_*` tools, which you have only when the user may make them: a skill's maintainers and organization admins publish, roll back and unpublish it, and admins set who it reaches. Each tool shows the user what it will do and waits for their OK. Without the tool you need, tell the user who maintains the skill (`la catalog show <name>`), or that an admin sets who it reaches in the app.

A skill is its whole folder: SKILL.md with its scripts, references and templates, published and delivered together. An edit to its folder under `.agents/skills/` is lost at the next upload, and a workspace skill of the same name is replaced by the organization's. Work on a copy outside `.agents/skills/`:

```bash
la catalog get <name> --to <task>/<name>      # the live version; add a version number for another
la catalog diff <name> <from> [<to>]           # what changed, file by file
```

Then `catalog_publish` that folder.

- Before you publish, compare your folder with the live version (`la catalog get <name> --to <task>/live`, then `diff -ru`) and tell the user what the skill will do differently.
- Files arrive without the executable bit, so a SKILL.md runs its scripts through their interpreter (`python3 scripts/x.py`, `bash scripts/x.sh`).
- The skill's `name:` is the item it publishes to. A name the organization has no skill of yet becomes a new one, which reaches no one until an admin deploys it; say so.
- A change reaches each computer at the start of its next turn, this one's included, so `.agents/skills/<name>` keeps the old version until then. Test the folder you published, and tell the user the change applies from their next message.
- A draft reaches only the user who published it, so they try it on their next turn; other maintainers read it with `la catalog get`. `catalog_make_live` with the draft's version makes it live for everyone; with an earlier version it rolls back. Before a rollback, `la catalog diff` the two versions and tell the user what goes back.
- `catalog_unpublish` takes the skill from everyone it reaches; the user's own skill of that name comes back.
- To reach more people, a maintainer asks the admins with `catalog_ask_audience`; an admin sets it with `catalog_set_audience`.
