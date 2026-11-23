-- +goose Up

-- The job queue (internal/jobs), which replaces River: River needs advisory
-- locks, SKIP LOCKED, LISTEN/NOTIFY and PL/pgSQL, none of which Aurora DSQL
-- has. River's own tables are left as they were; once no job is pending in
-- river_job they can be dropped by hand (go run
-- github.com/riverqueue/river/cmd/river migrate-down --max-steps 100).
CREATE TABLE background_jobs (
    id BIGSERIAL PRIMARY KEY,
    kind TEXT NOT NULL,
    queue TEXT NOT NULL,
    args JSONB NOT NULL,
    -- Hash of the kind and the args tagged jobs:"unique"; NULL when the kind
    -- is not unique.
    unique_key TEXT,
    state TEXT NOT NULL CHECK (state IN ('available', 'running', 'retryable', 'completed', 'cancelled', 'discarded')),
    attempt INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL,
    errors JSONB NOT NULL DEFAULT '[]'::jsonb,
    output JSONB,
    attempted_by TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    scheduled_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    attempted_at TIMESTAMPTZ,
    -- A running job whose claim lapsed is reclaimed as a new attempt.
    lease_expires_at TIMESTAMPTZ,
    cancel_requested_at TIMESTAMPTZ,
    finalized_at TIMESTAMPTZ
);

-- One live job per unique key: a finished one does not block asking again.
CREATE UNIQUE INDEX uq_background_jobs_live ON background_jobs (unique_key)
    WHERE unique_key IS NOT NULL AND state IN ('available', 'running', 'retryable');

CREATE INDEX idx_background_jobs_due ON background_jobs (queue, state, scheduled_at);

CREATE INDEX idx_background_jobs_kind ON background_jobs (kind, id);

CREATE INDEX idx_background_jobs_finalized ON background_jobs (state, finalized_at)
    WHERE finalized_at IS NOT NULL;

-- When each periodic job runs next. Claimed in a transaction, so one replica
-- inserts each run.
CREATE TABLE background_job_schedules (
    name TEXT PRIMARY KEY,
    next_run_at TIMESTAMPTZ NOT NULL
);

-- +goose Down
DROP TABLE background_job_schedules;
DROP TABLE background_jobs;
