# Setup step

**Setup step** (`HOST_MODE=oss`; `/api/v1/setup`, `src/server/services/setup_settings/`): the vendor keys and sandbox choice a self-hoster sets in the app, in the encrypted `deployment_settings` table. They reach code as environment values, loaded before config at boot; a non-empty value set in the real environment or `.env` wins and is read-only there (an empty one, as in a `.env` copied from the example, counts as unset). A save applies across workers without a restart: each worker re-reads the whole table on a Redis nudge and on a timer. A computer's own processes hold the keys from when it was created, or for This computer and an SSH one from its last start, so a changed data key reaches a running computer only through that. A new key needs its name in `setup_settings/catalog.py` (web providers come from their manifest) and a probe in `key_test.py`.

_Bare paths are relative to `src/server/services/`; `key_test.py` sits in `setup_settings/` beside `catalog.py`._
