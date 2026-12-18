---
name: org-admin
description: "Changing the organization's skills as a maintainer or admin: publishing a version, trying a draft, rolling back, unpublishing, maintainers, and who a skill reaches. Read it before you run `la admin catalog`."
---

# Organization admin: the skill catalog

`la admin catalog` changes the organization's skills. Run it only when the user asks for the change. Each command waits for the user to approve it in the app and prints their answer; a declined or expired request changed nothing. `la admin catalog --help` lists the commands and their options.

Who may do what: a skill's maintainers and organization admins publish it, make a version live, discard its draft, unpublish it, change its maintainers and ask for a wider audience. Organization admins set who any skill reaches; a team admin adds or removes only the teams they admin. A refusal names what the user lacks; tell them who can do it (`la catalog show <name>` lists the maintainers).

## Publishing a version

```bash
la catalog get <name> --to <task>/<name>                     # the live version, to change
la admin catalog publish <task>/<name> --note "<what changed>" [--draft]
```

- The folder's SKILL.md `name:` is the skill it publishes to. A name the organization has no skill of yet becomes a new one, which reaches no one until an admin sets who gets it; say so.
- Before you publish, compare the folder with the live version (`la catalog get <name> --to <task>/live`, then `diff -ru`) and tell the user what the skill will do differently.
- Hidden files, `node_modules` and `__pycache__` are left out, and a link refuses the folder.
- A change reaches each computer at the start of its next turn, so `.agents/skills/<name>` keeps the old version until then. Tell the user it applies from their next message.

## Drafts and rollback

A draft reaches only the user who published it, on their next turn; other maintainers read it with `la catalog get`.

```bash
la admin catalog live <name> <version>        # the draft's version makes it live for everyone; an earlier one rolls back
la admin catalog discard <name>               # drop the draft; it stays in the history
la admin catalog unpublish <name>             # take the live version from everyone; versions and audience stay
```

Before a rollback, `la catalog diff <name> <live> <version>` and tell the user what goes back. After an unpublish, a user's own skill of that name comes back to them.

## Maintainers and audience

```bash
la admin catalog maintainers add <name> <email>
la admin catalog maintainers remove <name> <email>
la admin catalog ask <name> --note "<why>" (--org | --team <team>...)     # a maintainer asks the admins
la admin catalog audience <name> (--org | --team <team>... | --none)      # an admin sets it; the teams given replace the current ones
la admin catalog requests <name>                                          # open requests to deploy it
la admin catalog dismiss <request-id>
```

A skill keeps at least one maintainer. A new audience reaches its people from their next message, and settles the requests it covers.
