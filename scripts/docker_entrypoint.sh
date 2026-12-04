#!/bin/bash
# Docker entrypoint: wait for database, run migrations, then exec CMD.
# The dev image (deploy/Dockerfile.dev) runs it as its entrypoint; the backend
# image (deploy/Dockerfile.backend) carries it at scripts/docker_entrypoint.sh.
#
# SKIP_MIGRATIONS=1 (or true, yes) leaves the migration step out, for a
# deployment that migrates once in a step of its own before its servers start.
set -e

DB_HOST="${DB_HOST:-localhost}"
DB_PORT="${DB_PORT:-5432}"
DB_USER="${DB_USER:-postgres}"

echo "Waiting for PostgreSQL at ${DB_HOST}:${DB_PORT}..."
until pg_isready -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -q; do
  sleep 1
done

case "${SKIP_MIGRATIONS:-}" in
  1|[Tt][Rr][Uu][Ee]|[Yy][Ee][Ss])
    echo "SKIP_MIGRATIONS is set; not running database migrations."
    ;;
  *)
    echo "Running database migrations..."
    # The base chain, then each pack's (src/packs/migrate.py). A chain a later
    # build of this line moved past this build's head is left as it is.
    uv run python -m src.packs.migrate upgrade
    ;;
esac

echo "Database ready."
exec "$@"
