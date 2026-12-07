# Variant checks

A variant is the base plus its own packs and a manifest.
It stays cheap to bring back on top of a newer base only while it has changed no base file but `config.yaml`.
A feature it grew stays cheap to contribute back only while its commits do not mix base changes with pack changes.
`check.py` runs both checks against a base given as a git ref, so a variant can be a branch of this repository or a repository that pins the base at a commit.
It compares against the merge base of that ref and HEAD and names it in its output, so a base ref that moved on since the variant branched does not count against the variant.
It needs the history back to that merge base: in a shallow clone that lacks it, it refuses and says to fetch more.
It uses only the standard library and works on the repository it is run in.

Own paths are pack folders that do not exist at the base (`src/packs/<name>/`, `web/src/packs/<name>/`, any `--pack-root <dir>`), test folders under `tests/unit/packs/` that do not exist at the base, and anything matching `--own <glob>`.
Everything else is base, and `--allow <glob>` names base paths that may differ.
Two places need saying so:

- A plugin bundle a pack ships under the top-level `plugins/` is base until `--own 'plugins/<bundle>/*'` says otherwise; one under the pack's own folder is the pack's already.
- A pack under `examples/packs` or `web/examples/packs` is base unless that folder is given as `--pack-root`.

Both commands print one path per line and exit 1 on a failure, and `--json` prints one JSON object instead.
A glob is matched with `fnmatch`, where `*` also crosses `/`.

```
python scripts/variant/check.py base-touch --base <ref> [--own <glob>] [--allow <glob>] [--pack-root <dir>]
python scripts/variant/check.py commits --base <ref> [--own <glob>] [--allow <glob>] [--pack-root <dir>]
```

## Bringing a variant onto a newer base

The rule every step holds: a variant changes no base file but `config.yaml`, and what it takes from the base is the catalog in `src/packs/CONTRACT.txt`.
A variant's `config.yaml` selects packs and sets values; it never overrides or removes a part of the base by name.
`config.yaml` is a base file the base edits too, so it is the one file a variant edits and the one place a bump can conflict: `--allow` lists it rather than `--own` hiding it.
The steps below take a variant whose own files outside its pack folders are its composition dump, at `variant/composition.json`, and a plugin bundle `plugins/mine/`.

1. Before the bump, nothing but `config.yaml` differs from the base, so the bump can conflict only there:
   `python scripts/variant/check.py base-touch --base <old pin> --allow config.yaml --own 'variant/*' --own 'plugins/mine/*'`
2. No commit mixes base and own paths, so a feature the variant grew can go to the base as its own commits:
   `python scripts/variant/check.py commits --base <old pin> --allow config.yaml --own 'variant/*' --own 'plugins/mine/*'`
3. After the bump, `python scripts/variant/contract.py --since <old pin>` prints the catalog lines added, removed or changed since the old pin, each marked additive or breaking, then the upgrade notes (`src/packs/UPGRADING.md`) for every contract version in between.
4. `python scripts/variant/composition.py --diff variant/composition.json` prints what the checkout now boots that it did not (packs, the base's own parts, routes, what each part sets, hook executors, agent parts); then `--out variant/composition.json` keeps the new dump.
   The dump is of this checkout with its configuration, and a channel gateway or a market-data feed set in `.env` adds routes and tool sets, so both dumps are taken with the same configuration.
5. `python -m src.packs.migrate upgrade` brings the base's migration chain and then each pack's to head; a pack's tables are its own chain's (`src/packs/MIGRATIONS.md`), so a variant's table never takes the base chain's next number.

`contract.py --write` regenerates the catalog after a change to the contract, and a unit test fails while it is stale.
A removed or changed line raises `CONTRACT_VERSION` in `src/packs/__init__.py` and adds that version's section, with words in it, to `src/packs/UPGRADING.md`.
So does an added line that asks something of a pack written before it: a newly reserved name, or a `required` or `implement` member of a class or web part the catalog already listed.
Any other added line needs neither.
The composition dump is kept in the variant's own tree, never in the base's, since it changes with every feature.
