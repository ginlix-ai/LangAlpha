# A pack's own tables

A pack that needs tables keeps a migration chain of its own in its folder, recorded in a version table of its own, and applied after the base's chain:

```
migrations/versions/001 ... BASE_CUT ...    base chain        -> alembic_version
<pack folder>/migrations/versions/0001 ...  the pack's chain  -> alembic_version_<pack>
```

`BASE_CUT` (`src/server/contracts/pack_schema.py`) is the base revision from which packs keep chains of their own: no later base revision names a pack's table, and every pack revision requires the base at or past it.
So two variants that each add a table never meet on the base chain's head, and a pack outside this repository brings its tables with it.

## Running the chains

```bash
python -m src.packs.migrate upgrade                      # the base chain, then every pack on disk by name
python -m src.packs.migrate upgrade --base-only          # the base chain alone
python -m src.packs.migrate upgrade <pack>               # one pack's chain
python -m src.packs.migrate downgrade <pack> <rev>       # one pack's chain, to a named revision or base
python -m src.packs.migrate downgrade base <rev>         # the base chain, to a named revision
python -m src.packs.migrate current                      # each chain: applied revision, head
python -m src.packs.migrate unknown                      # applied revisions this build lacks; exits 3 on one
python -m src.packs.migrate revision <pack> -m "words"   # writes the pack's next revision file
```

`make migrate`, the entrypoint script (`scripts/docker_entrypoint.sh`) and the integration fixture run `upgrade`. The dev image starts through that script; the backend image carries it and the base chain, and its default command starts the server alone, so a deployment of it runs the script ahead of its command or `upgrade` as a step of its own. `SKIP_MIGRATIONS=1` leaves the script's run out.
Every pack on disk is migrated, whether or not `config.yaml` runs it, and a run holds a Postgres advisory lock for its whole pass, so two containers starting at once take turns. The lock is its session's: a run whose session ended stops before its next chain moves, since another run may hold the lock by then.

`alembic upgrade head` moves the base chain alone.
Take the base chain down with `downgrade base <rev>` rather than `alembic downgrade`: it refuses to go below a base revision that an applied pack revision requires, and names the pack downgrade to run first.
A `downgrade` of either chain also asks every revision it would take down whether it can go down, before any runs, and refuses with each one's reason, changing nothing.
That holds on a database nothing else writes to: the advisory lock keeps only migration runs apart, so a row a serving build writes after the check (a thread made private before 146 is reached) still meets the revision's own refusal partway down. Stop the build before a downgrade, as 160's rollback note says.
`alembic downgrade` across several revisions asks each only when it reaches it. A refusal then undoes only what ran since the last autocommit block, so the version table is left at the last revision whose downgrade has one, recorded as applied though its downgrade and every one above it have committed.
A revision whose downgrade can refuse defines `downgrade_refusal(bind)` beside `downgrade`: it returns why the database cannot go below the revision, or None, and only reads, since the runner asks it in a read-only transaction before the revisions above it go down; its `downgrade` asks it again and raises what it says.

The server reads the base chain's version table and every pack's where it starts. It refuses to start while the base chain is behind this build's head, or a pack on disk behind its chain's head, naming `python -m src.packs.migrate upgrade`. A base chain ahead of the build only logs a warning: an older build keeps serving on a newer schema while a deploy cuts over (what reads as ahead is below). The start reads no revision file, and a deployment may migrate from an image other than the one that serves, so the base head the start holds to is `BASE_HEAD` in `src/server/services/pack_migrations.py`, which a unit test keeps equal to the chain's; a new base revision moves it. For a pack, it logs a warning and starts in two cases:

- the pack's chain is unrecorded (no version table, or an empty one, which stepping a chain down to base leaves), every revision of it sets `adopts_existing`, and every table the pack declares exists: a database the base chain's history built, before its first `upgrade`;
- the pack's version table holds a revision numbered after its chain's head: a later build applied it.

## An older build on a newer database

Rolling back starts an older build on a database a later one migrated. The runner and the server's start read where each chain stands with one function, `standing` in `src/packs/migrate.py`, so they cannot disagree:

- A chain whose version table holds one revision this build does not have, numbered after this build's head, is ahead. Every form of `upgrade` leaves it as it is, writes nothing, says `NOTHING MIGRATED for the 'base' chain: the database is at 161 and this build's head is 160`, and exits 0; the start warns and serves. A chain is numbered when its revisions are digits rising along it, zero-padded to three for the base and four for a pack (`revision` writes them so, and `test_pack_chains.py` holds every pack on disk to it); a pack chain that is not numbered never reads as ahead.
- Any other revision this build does not have (letters, `0161` where the chain writes `161`, a number at or below the head that the chain lacks) and a version table of several rows are refused by both, changing nothing.

The lineage files are asked first, as in every `upgrade`. Telling another line's database apart is their job alone: a database of another line that numbers its revisions on past this build's head, which no pack on disk ships a lineage file for, reads as ahead, and the start serves it.

## Back to a build without the runner

A build from before `BASE_CUT` has no runner. It starts through `alembic upgrade head`, which stops at a version table naming a revision it lacks (`Can't locate revision identified by '160'`), so it cannot start on a database this build migrated, and nothing in it can take the schema down. Only the newer image has the revisions, so the way down is run from it, with the database idle:

1. Stop taking requests, then stop every process of the newer build. It writes rows the older checks refuse (160's rollback note), so a downgrade beside a serving build can fail partway.
2. In a one-off container of the newer image, with the deployment's database settings:

   ```bash
   python -m src.packs.migrate current                      # which chains are applied
   python -m src.packs.migrate downgrade <pack> base        # each pack that has a revision applied
   python -m src.packs.migrate downgrade base <rev>         # <rev> is the older build's head
   ```

3. Start the older build. Its `alembic upgrade head` finds nothing to apply.

The base chain before a pack's is refused, naming the pack's command. Either `downgrade` asks every revision it would take down first and refuses with each one's reason, changing nothing: 158, for one, refuses while a row holds a kind the older lists do not allow. A pack's version table stays behind, empty; the older build never reads it and the next `upgrade` fills it again. On large tables, run `scripts/ops/rewrite_msg_type.py --back` before step 1, as 160's note says, so its rewrite inside the window finds few rows.

Run step 2 from the image's own files, and serve from them too. The image carries its entrypoint and revisions; a deployment that mounts `scripts/` or `migrations/` over them from a checkout ties each running container to whatever commit that checkout was last moved to. A deploy of the older commit moves it before the older build fails to start, and the newer container still serving would then restart into the older entrypoint and fail the same way.

A turn the stop cut short is picked up by the build that starts next, as at any restart.

## Adding a table

1. Name the tables on the pack's `ServerPart`: `tables=("notebook_entries",)`. A pack with a `migrations/versions` folder names its tables, a pack without one names none, and no two packs name one table; each is refused where packs load. A table the base chain creates is never a pack's: reference it through `PACK_FOREIGN_KEYS` instead.
2. Write `migrations/versions/0001_<slug>.py` in the pack's folder, or have `revision` write it. Revisions are numbered `0001` up, one after another, each file named for its revision.

```python
"""Notebook 0001: a user's notebook entries.

Rollback: ``python -m src.packs.migrate downgrade notebook base``
"""

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

#: The base revision this one needs: the runner refuses it on an older base.
requires_base = "<base head>"  # `revision` fills in the base chain's head, at or past BASE_CUT


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE notebook_entries (
            entry_id uuid DEFAULT gen_random_uuid() PRIMARY KEY,
            user_id character varying(255) NOT NULL
                REFERENCES users (user_id) ON DELETE CASCADE,
            body text NOT NULL
        )
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE notebook_entries")
```

3. Run `python -m src.packs.migrate upgrade`.

## The rules

`tests/unit/migrations/test_pack_chains.py` reads them off every pack on disk:

- A pack revision creates, alters, drops, indexes and writes only the pack's own tables. It may read anything.
- A pack declares no table a base revision creates. The tables finance's chain adopted at the cut are the one exception, listed in that test as `ADOPTED`, which only shrinks.
- A foreign key to the base points only at a column `PACK_FOREIGN_KEYS` lists, and a trigger executes only a base function `PACK_BASE_FUNCTIONS` lists, both in `src/server/contracts/pack_schema.py` and printed in `CONTRACT.txt`. A pack never creates, replaces or drops a function any base revision defines, and no two packs create one function.
- No pack references another pack's tables.
- A revision's rollback note names the revision below it, or `base` for the first, in the form above.
- `requires_base` names a base revision, and every pack revision sets it, at `BASE_CUT` or later; `revision` fills in the base head. The runner refuses the revision on a database whose base chain is not at or past it, and refuses a base downgrade below it until the pack is taken down first.
- No base revision after `BASE_CUT` names a pack's table in its SQL, and `BASE_CUT` is the base's marker revision, `*_pack_chains.py`, which runs nothing.

## What the check reads

- The SQL a revision passes to `op.execute` or a connection's `execute`: a string literal, `text(<literal>)`, or a name the file binds only to literals or to a tuple or list of them, a `for` over such a name included. Any other argument fails.
- A revision imports only `op` from `alembic`, `text` from `sqlalchemy` (or `sqlalchemy` itself, used only for `text`), and `__future__`. It calls no `op` method but `execute` and `get_bind`, reaches no raw connection or cursor, and calls none of `exec`, `eval`, `compile`, `open`, `getattr` or `__import__`.
- Each statement is one of: `CREATE`, `ALTER` or `DROP` of a `TABLE`, `INDEX`, `TRIGGER` or `FUNCTION`; `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, `MERGE`; `COMMENT ON` a table, column or index; `SELECT` without `INTO`; `WITH`; `DO`; and `SET` of `lock_timeout` or `statement_timeout`. Views, sequences, types, extensions, grants, policies, rules, `COPY`, `LOCK`, `SET SCHEMA` and every other statement fail, in a function's or `DO` block's body too, where dynamic `EXECUTE` fails as well.
- Table names are read after each of those verbs and after `REFERENCES`, `INHERITS`, `PARTITION OF`, `ATTACH PARTITION`, `DETACH PARTITION` and `RENAME TO`, in any case, with or without `public.` and quotes. A name it cannot read, such as a placeholder or a `format` argument, fails.
- An index is dropped, altered or commented on, and a function dropped or altered, only where the pack's own chain creates it.

What it does not follow:

- `CASCADE` on `DROP TABLE` or `TRUNCATE` reaches whatever depends on the pack's tables.
- A function the SQL calls runs what its body says, which is read only where the pack's chain defines that function.
- A name is read as written: the check does not follow `search_path`, so a function that sets it with `set_config` is not seen.

So SQL is written out with its table names in the revision's own file, never assembled at run time or brought in from elsewhere.

## Adopting tables that exist

A revision may set `adopts_existing = True`. Only the server's start reads it: where the pack's chain is unrecorded, every pending revision sets it and every table the pack declares exists, the server warns and starts instead of refusing. Nothing else acts on the flag, so a revision that sets it does the adopting itself: it does nothing where its tables exist, creates them where none do, and refuses a database where only some exist, as finance's `0001` does for the tables the base chain's history created. An ordinary revision never sets it.

## A database another line built

A line of the product that forked the base chain at some revision and numbered its own revisions on from there leaves a database whose base version marker can name a revision this build has with another meaning. `upgrade` would trust the marker, skip revisions that never ran, and fail many revisions later, after some had committed (several base revisions run autocommit blocks). The base cannot tell such a database apart. The pack that came from that line can.

Such a pack ships `migrations/lineage.py` beside its `versions/` folder, or in a `migrations/` folder of its own where it keeps no chain, defining `upgrade_refusal(bind)`: why this database must not be upgraded as it stands, or None.

```python
"""What the notebook line leaves in a database it built."""

from sqlalchemy import text


def upgrade_refusal(bind) -> str | None:
    if bind.execute(text("SELECT to_regclass('notebook_line_marker')")).scalar() is None:
        return None
    return (
        "the notebook line built this database, and its base version marker is that "
        "line's; move it first: python -m src.packs.notebook.move"
    )
```

- Every form of `upgrade` (every chain, `--base-only`, one pack) asks every pack on disk that ships the file, whether or not `config.yaml` runs it, under the advisory lock and before any chain moves. A refusal stops the run, listing every pack that refused with its words, and changes nothing. So does a hook that fails or answers with anything but None or words, a file that cannot be loaded, or packs on disk that cannot be found. `alembic upgrade head` asks nothing: only the runner does.
- The hook only reads. The runner asks it on a connection whose every transaction is read-only, one the hook opens after a commit or a rollback included, and rolls back, so a write fails and is reported as the pack's. A statement waiting more than 10 seconds for a lock fails the same way, since every container's start waits on the run.
- `tests/unit/migrations/test_lineage_hooks.py` holds every pack's file to the hook, the constants and helpers it uses, SQL that is SELECT alone, no imports but `text` from SQLAlchemy, and no reach past `execute` (no `commit`, a raw connection or the engine). The runner loads the file by its path and never imports the pack's package itself, though only that test keeps the file from importing it.
- `downgrade`, `current`, `unknown` and `revision` do not ask it. Neither does the server's start, which reads version tables without Alembic or SQLAlchemy and serves a marker it reads as ahead. So only an `upgrade` stops such a database: the entrypoint's, or the step a deployment that sets `SKIP_MIGRATIONS` runs before its servers start. A server started with no `upgrade` run before it is never asked.
- Moving the database onto this build's chains is the pack's own command, run by an operator. An upgrade never runs it, and the hook only names it.

The move holds the runner's advisory lock for its whole pass, the upgrade included, so a container starting mid-move waits rather than upgrading a database half moved and serving it before the pack has carried its data. `src.server.pack_api.migrations` gives the command what it needs: `migration_lock` holds the lock and yields the database's URL, and `upgrade` runs every chain as `python -m src.packs.migrate upgrade` does, lineage files first, raising `MigrateError` where it refuses. Called inside `migration_lock` on the same database, in the same thread or task, `upgrade` runs under the lock already held, and so does `main(["upgrade"])`; another thread, task or process waits for it.

```python
from src.server.pack_api.migrations import migration_lock, upgrade

with migration_lock() as url:
    ...  # prepare: rewrite what the other line left so the base marker means what this build reads, and the lineage file stops refusing
    upgrade(url)  # every chain to its head
    ...  # carry: move the line's data into this build's tables
# released here, on success, on an exception, or when the process ends
```

Starting the runner as a subprocess (`python -m src.packs.migrate upgrade`) while holding the lock waits forever: the lock is the session's, and the subprocess is another session waiting for this one to end.

## A variant on a moving base

- When the base moves under the pack, nothing in the pack's chain changes. A base change the pack's revisions rely on shows in the `schema.*` lines of `src/packs/CONTRACT.txt`'s diff (`python scripts/variant/contract.py --since <old pin>`): the cut, the columns a foreign key may reference and the functions a trigger may execute.
- When the base takes a pack's feature in under the same folder name, the pack's chain and version table carry over as they are. Under a new name, the new chain's first revision adopts the tables (`adopts_existing`, above), and the old name's version table is left behind.
- A pack in another root is found, and migrated, only where `config.yaml`'s `pack_roots` names that root.
