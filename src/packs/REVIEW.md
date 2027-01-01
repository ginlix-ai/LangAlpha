# Reviewing a change against the pack contract

You are reviewing a diff that touches a pack, the pack contract, or a check that holds the boundary between the base and the packs.
The suites decide most of that boundary on their own; this file is the part they cannot decide.
Whether the changed code is correct is another reviewer's question; a defect you meet on the way goes in one line after your findings.
Each section names the file that states its rule: read the sentence a finding rests on before you report it, and read every file you cite at the head of the branch, not from the diff alone.

A pack's folders sit under a pack root: `src/packs/` and `web/src/packs/`, `examples/packs/` and `web/examples/packs/` for the sample pack, and any other folder `pack_roots` or `VITE_PACK_ROOTS` names.
On the server a pack is a folder there that holds a `pack.py`; on the web it is every folder there but `slots/` and `__tests__/`, which are the base's side of the seam.
The base is every other file, those two folders and a root's loose files included, except the paths `FINANCE_PATHS`, `FINANCE_DIRS` and `FINANCE_FILES` claim for finance.

## What the suites already decide

A failure here is CI's to report, so leave these out of your findings:

| Rule | Held by |
|---|---|
| Which Python modules may import which | `tests/unit/test_layer_boundaries.py`, `tests/unit/test_harness_alone.py` |
| Which web modules may import a pack | `web/src/__tests__/packBoundary.test.ts` |
| What the SQL of a pack's revision may name, and what its lineage hook may do | `tests/unit/migrations/test_pack_chains.py`, `tests/unit/migrations/test_lineage_hooks.py` |
| A pack API module holds names only, and a pack speaks under its own name | `tests/unit/packs/test_pack_api_seam.py` |
| `CONTRACT.txt` matches the code, and a breaking line raises `CONTRACT_VERSION` and has a section in `UPGRADING.md` | `tests/unit/packs/test_contract_catalog.py` |
| The server and the web app build and pass with no pack, and with the sample pack alone | the `backend-unit-no-packs` job (on main, and on a PR that touches the paths its `packs` filter lists; where it did not run, run `LANGALPHA_TEST_PACKS= uv run pytest tests/unit/` for a base change that behaves differently without a pack), the sample pack's tests in `backend-checks` (on every PR), `pnpm build:no-packs`, `pnpm build:example` |

## Start from these three outputs

`<base>` is the branch the change merges into.

```bash
uv run python scripts/variant/contract.py --since "$(git merge-base origin/<base> HEAD)"
git diff origin/<base>...HEAD -- tests/unit/test_layer_boundaries.py tests/unit/test_harness_alone.py \
  tests/unit/migrations/test_pack_chains.py tests/unit/migrations/test_lineage_hooks.py \
  ':(glob)tests/unit/packs/*.py' tests/unit/packs/example tests/conftest.py \
  web/src/__tests__/packBoundary.test.ts web/src/packs/__tests__ web/examples/packs/example/__tests__ \
  web/scripts/check-pack-boundary.mjs web/scripts/packNamespaceReads.ts web/scripts/vite-plugins/packRoots.ts \
  web/scripts/build-checked.mjs web/package.json \
  src/harness/__init__.py src/server/pack_api/__init__.py src/server/contracts/pack_schema.py \
  .github/workflows/test.yml
git diff origin/<base>...HEAD -- tests | grep -nE '^\+.*mark\.pack|^\+ *@[A-Za-z_]+ *$|^\+.*[ (,]marks *=([^=]|$)|^\+ *pytestmark *='
```

The first lists every contract line the change adds, removes or alters, each marked additive or breaking: sections 4 and 5 go through that list line by line.
The second is every edit to a check, a list a check reads, the sample pack's tests, `tests/conftest.py` (which sets the session's packs), or the jobs that run them: section 1 goes through it hunk by hunk.
The third is every line that puts a test under a pack's mark, and every bare decorator, `marks=` argument and `pytestmark` assignment, because a file may bind the mark to a name (`finance = pytest.mark.pack("finance")`, then `@finance`, `marks=finance` or `pytestmark = finance`).
It misses a test added under a mark already there, a `pytestmark` in its file or a decorator on its class, so look for both wherever the diff adds a test.
An output with nothing in it is an answer: the change touches no contract line, no check, or no mark.

## 1. A check changed so the change passes

The tables in those files are today's exceptions, and they only shrink.
A hunk that widens one or weakens a check is a finding unless the diff also removes what it stood for; a hunk that does neither is cleared:

- A row added or a count raised in `HARNESS_INTERNAL_IMPORTS`, `PACK_BASE_IMPORTS`, `FINANCE_CROSSINGS`, `DATABASE_UPWARD` or `PORTS_THROUGH_DATABASE`.
  The fix is the registration point that lets the pack name itself to the base: a field of `ServerPart` or `AgentPart`, the host, or a pack API module.
- A file the diff creates added to `FINANCE_PATHS`, `FINANCE_DIRS` or `FINANCE_FILES`, or a table it creates added to `ADOPTED`.
  Those lists claim what finance held before it had a folder, so claiming an older file there is sound; a new file goes under `src/packs/finance/` or `web/src/packs/finance/`, and a new table in the pack's own chain.
- A pack's mark put on a test whose subject is the base: `@pytest.mark.pack("<name>")`, a name bound to it, a `marks=` on a parametrized case, or a `pytestmark` added to the test's file.
  The session with no pack skips a marked test, so the mark takes the base's behaviour out of the one run that proves it without a pack.
- A pattern exempted in `web/scripts/check-pack-boundary.mjs`.
- A test or an assertion in the second output removed or loosened (a narrower pattern, a case skipped), or a job, step or script that runs the no-pack or sample-pack suites and builds dropped (`pnpm build:no-packs` and `pnpm build:example` run the boundary check through `web/scripts/build-checked.mjs`).
  CI then passes without the rule that check held, so it is a finding unless the diff also removes the rule from the file that states it.

A module added to either `PUBLIC_MODULES` or to `ALSO_PUBLIC`, a name added to a pack API module's `__all__`, and an entry added to `PACK_FOREIGN_KEYS` or `PACK_BASE_FUNCTIONS` are additions to the contract.
Judge each under section 4. One whose only effect is to lower a count in a table above is a finding: the code it exposes was left off the contract because one product area shaped it.

## 2. A product area named in the base

The import checks see imports. They do not see a name.
The rule is in `src/packs/__init__.py`: the code that assembles the system asks the loaded packs for what an area adds and never names a product area itself.
In the base files the diff changes, a finding is an added line that:

- Compares against a pack's name, or branches on which pack runs.
- Writes one of a pack's own names as a literal: a wakeup kind, an automation trigger type, an outbox kind, a connector family, a table, a route path, a cache or artifact key.
  The base reads these from the packs (`declared`, `wakeup_kinds`, `pack_tables` and their neighbours in `src/packs/__init__.py`).
- Puts a pack's wording in a base prompt template.
  It belongs in a slot file, and the template's `{% else %}` holds what an agent with no part reads (`src/harness/agent/prompts/templates/AGENTS.md`).
- Names in base copy what only a pack brings, or draws a pack's page or card from a base component.
  The copy is reworded under `locales/=<ns>/` and the component arrives through a slot (`web/AGENTS.md`, Packs).
- Joins or reads a pack's table in SQL the server runs.
  The pack supplies that read, on its own cursor, so a database that never ran the pack answers.

Report what the diff adds. A name the base already held before the change is known and out of scope.

## 3. Code on the wrong side

Ask of each new route, tool, service, table, page and setting: does a deployment that runs no pack need it?

- It does: the base.
- Only a deployment with this product area does: the pack's folder, `src/packs/<name>/` and `web/src/packs/<name>/`.
- An agent built with no server beside it does: `src/harness/`.

A finding is new code for one product area placed under `src/server/`, `src/tools/` or `web/src/` outside the packs, and equally a general capability placed inside a pack, where a second pack would have to copy it.
A domain of the server's own declares itself as a built-in part in `src/server/builtin/`, written as a pack's part is.

## 4. A new place a pack fills

For each added contract line from the first output (a field of `ServerPart`, `AgentPart`, `Pack` or the host, a pack API module or export, a public harness module, a web slot or a field of one, a wire interface, an entry in `pack_schema.py`), answer:

1. Does the diff also add the base code that reads it and a pack that fills it? A contract line nothing reads is a promise with nothing behind it.
2. Could the sample pack in `examples/packs/example/` fill it with something that has nothing to do with the pack that prompted it? A place named or shaped after one pack's feature fails this.
3. Could a place that already exists carry it? On the web, a field of an existing slot comes before a new slot (`web/AGENTS.md`, Packs).
4. Does the value hold functions or names, so reading it imports nothing (`ServerPart`'s docstring)?
5. For an agent part: does it fill a named place and leave the order to the agent's assembly (`src/harness/agent/parts.py`)? A part that moves a tool, a middleware or a prompt section changes what the model's cached prefix is made of.
6. Is the value fixed for the life of the process and the same on every worker? A request must never read it to learn what is running.
7. Where two packs may not declare one name, is the clash refused at load (`refuse_clashes`, `mergeNamespaced`, `mergeFields`)?
8. Is a name that ends up stored in a row read from every pack on disk (`declared`), so the row still lists and cancels once its pack stops running?
9. Is a new member `required` or `implement` where a default would keep every pack written before it working?
10. Does the sample pack use the new place, so CI builds and tests it with finance absent?

Each answer against the place is a finding. Press questions 2 and 3 hardest: every line added to `CONTRACT.txt` is a promise to packs this repository never sees.

## 5. A breaking line

For each line the first output marks breaking, read its section in `src/packs/UPGRADING.md` as the author of a pack outside this repository would.
A finding is a note that cannot be acted on without reading the diff, or a breaking change that an additive one would have served: a new name beside the old, a default for the new member.

## 6. The deployments the author did not run

For each behaviour the diff adds to the base or changes there, say what happens in these three, from the code:

- No pack runs: a slot renders its `{% else %}`, a table of parts is empty, a route is absent.
- The pack is on disk and left out of `packs`: its stored kinds and names are still reserved and its rows still list and cancel.
- Two packs fill the same place.

A finding is a case the code leaves undefined, or base behaviour whose only test carries a pack's mark.
On the web, what the app offers follows the server's packs (`useServerPacks`), so a new route, nav item, command or setting of a pack is a finding when it shows on a server that does not run the pack.

## 7. What the chain check does not read

`src/packs/MIGRATIONS.md` lists it under "What it does not follow": `CASCADE` on a drop or a truncate, the body of a function the SQL calls, and `search_path`.
Read those by hand in every pack revision the diff adds or edits, and report one that creates, alters, drops or writes a table the pack does not own. A read of another table is allowed.

## What to report

Report in the format your caller set. With none, write one paragraph per finding, the most severe first.
Every finding carries:

- the file and line at the head of the branch;
- the section above it falls under, and the rule it rests on, quoted from the file that states it (this one, where no other does) or from the contract line or table row;
- what a deployment or a pack's author meets because of it;
- the change that fixes it;
- `defect` when the diff breaks a rule a file states, or `design` when the choice is defensible and the author owes a reason.

Sections 1, 2 and 7 yield defects. Sections 3 to 6 yield either.
When a section has nothing, leave it out, and when none has, answer `NO FINDINGS`.
You are done when every hunk of the second output, every line of the first, every base file the diff changes, every route, tool, service, table, page and setting it adds in the base or in a pack, and every pack revision it adds or edits has been either reported or cleared.
