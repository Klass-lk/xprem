-- +goose Up

-- Leases that elect one replica for a job (internal/database/postgres/lease.go).
-- They replace Postgres advisory locks, which Aurora DSQL does not have. The
-- migrator also creates this table before it runs anything, since the
-- migration lease itself lives here; this migration records it in the schema.
CREATE TABLE IF NOT EXISTS distributed_locks (
    name TEXT PRIMARY KEY,
    owner TEXT NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL
);

-- +goose Down
DROP TABLE IF EXISTS distributed_locks;
