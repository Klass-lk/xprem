// Package jobs runs background work on a job queue kept in the control-plane
// database (background_jobs), on Postgres and Aurora DSQL alike.
//
// It replaced River, which needs what DSQL does not have (advisory locks,
// SELECT ... SKIP LOCKED, LISTEN/NOTIFY, PL/pgSQL). The model is the same:
// a job is a row; a replica claims it with a conditional UPDATE, runs it,
// and records the outcome. Two replicas racing for one row cannot both win:
// on Postgres the second UPDATE re-checks the row after the first commits and
// matches nothing, on DSQL the second commit fails with a serialization
// failure and the claim is simply dropped.
package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strconv"
	"time"
	"xprem/internal/database"
	"xprem/internal/repository"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrAlreadyRunning = errors.New("a job of this kind is already running for this scope")

// QueueDefault runs every job that names no queue.
const QueueDefault = "default"

// QueueBSDiff runs the bundle patch jobs. Each one holds two bundles and the
// patch in memory, so the queue stays narrow.
const QueueBSDiff = "bsdiff"

// QueueSourcemapIndex runs the source map index jobs. Each one decodes a
// whole map in memory, so one at a time.
const QueueSourcemapIndex = "sourcemap-index"

const (
	defaultMaxAttempts = 25
	// defaultJobTimeout applies to a worker that names none.
	defaultJobTimeout = time.Minute
)

// Job states. A job is live while available, running or retryable; the
// other three are final.
const (
	stateAvailable = "available"
	stateRunning   = "running"
	stateRetryable = "retryable"
	stateCompleted = "completed"
	stateCancelled = "cancelled"
	stateDiscarded = "discarded"
)

// JobRow is a job as stored.
type JobRow struct {
	ID                int64
	Kind              string
	Queue             string
	EncodedArgs       []byte
	State             string
	Attempt           int
	MaxAttempts       int
	Errors            []AttemptError
	EncodedOutput     []byte
	AttemptedBy       string
	CreatedAt         time.Time
	ScheduledAt       time.Time
	CancelRequestedAt *time.Time
	FinalizedAt       *time.Time
}

// AttemptError is one failed attempt, kept on the job.
type AttemptError struct {
	Attempt int       `json:"attempt"`
	At      time.Time `json:"at"`
	Error   string    `json:"error"`
}

// Output is the raw output a job recorded, nil when none.
func (r *JobRow) Output() []byte {
	return r.EncodedOutput
}

const jobColumns = `id, kind, queue, args, state, attempt, max_attempts, errors, output,
	COALESCE(attempted_by, ''), created_at, scheduled_at, cancel_requested_at, finalized_at`

func scanJob(row pgx.Row) (*JobRow, error) {
	var job JobRow
	var errorsJSON []byte
	if err := row.Scan(&job.ID, &job.Kind, &job.Queue, &job.EncodedArgs, &job.State, &job.Attempt,
		&job.MaxAttempts, &errorsJSON, &job.EncodedOutput, &job.AttemptedBy, &job.CreatedAt,
		&job.ScheduledAt, &job.CancelRequestedAt, &job.FinalizedAt); err != nil {
		return nil, err
	}
	if len(errorsJSON) > 0 {
		_ = json.Unmarshal(errorsJSON, &job.Errors)
	}
	return &job, nil
}

type Client struct {
	pool     *pgxpool.Pool
	workers  *Workers
	periodic []*PeriodicJob
	// ready is false until Start or Prepare: before that, nothing enqueues.
	ready    bool
	executor *executor
}

func NewClient(engine *database.Engine) (*Client, error) {
	if engine.Pool == nil {
		return nil, fmt.Errorf("the jobs client needs the pgx pool, got %T", engine.DB)
	}
	return &Client{pool: engine.Pool, workers: NewWorkers()}, nil
}

// Workers is the registry to add workers to, before Start.
func (c *Client) Workers() *Workers {
	return c.workers
}

// AddPeriodic schedules a job, before Start. One replica inserts it each
// time it is due.
func (c *Client) AddPeriodic(job *PeriodicJob) {
	c.periodic = append(c.periodic, job)
}

func (c *Client) queues(narrow bool) map[string]int {
	queues := map[string]int{
		QueueDefault:        10,
		QueueBSDiff:         2,
		QueueSourcemapIndex: 1,
	}
	if narrow {
		// A Lambda-sized connection pool.
		queues[QueueDefault] = 1
		queues[QueueBSDiff] = 1
	}
	return queues
}

func (c *Client) Start(ctx context.Context) error {
	c.executor = newExecutor(c.pool, c.workers, c.queues(false), c.periodic)
	c.executor.start()
	c.ready = true
	log.Println("🛠️  [JOBS] Job client started")
	return nil
}

// Prepare readies the client to enqueue without working any job: in scheduler
// mode the jobs are worked by Drain, one pass per scheduler invocation.
func (c *Client) Prepare(ctx context.Context) error {
	c.ready = true
	log.Println("🛠️  [JOBS] Job client ready, jobs are worked by the scheduler")
	return nil
}

// ErrDrainIncomplete reports that jobs were still waiting when Drain ran out
// of time; the next pass picks them up.
var ErrDrainIncomplete = errors.New("jobs were still waiting when the drain ran out of time")

const (
	// drainBudget bounds a pass that has no deadline of its own (a long-lived
	// scheduler); a Lambda pass stops drainStopMargin before its deadline,
	// leaving room for running jobs to finish.
	drainBudget       = 5 * time.Minute
	drainStopMargin   = 90 * time.Second
	drainPollInterval = 2 * time.Second
)

// Drain works the queues until no job is due, then stops once the jobs in
// flight finish.
func (c *Client) Drain(ctx context.Context) error {
	deadline := time.Now().Add(drainBudget)
	if ctxDeadline, ok := ctx.Deadline(); ok {
		deadline = ctxDeadline.Add(-drainStopMargin)
	}
	pass := newExecutor(c.pool, c.workers, c.queues(true), c.periodic)
	pass.start()
	pending, waitErr := c.waitForDueJobs(ctx, deadline)
	stopCtx, cancel := context.WithDeadline(context.Background(), deadline.Add(drainStopMargin/2))
	defer cancel()
	if err := pass.stop(stopCtx); err != nil {
		// A pass must not return with jobs still running: on Lambda it would
		// freeze mid-job. Cancelled jobs are retried by a later pass.
		log.Printf("[jobs] jobs did not finish in time, cancelling them: %v", err)
		cancelCtx, cancelStop := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelStop()
		if err := pass.stopAndCancel(cancelCtx); err != nil {
			log.Printf("[jobs] jobs did not stop cleanly: %v", err)
		}
	}
	if waitErr != nil {
		return waitErr
	}
	if pending > 0 {
		return fmt.Errorf("%w (%d due)", ErrDrainIncomplete, pending)
	}
	return nil
}

// waitForDueJobs returns once no job is due, or with the count still due at
// the deadline. Running jobs are left out: stop waits for this pass's, and
// one orphaned by a frozen invocation is reclaimed once its lease lapses.
func (c *Client) waitForDueJobs(ctx context.Context, deadline time.Time) (int64, error) {
	for {
		var due int64
		err := c.pool.QueryRow(ctx, `SELECT count(*) FROM background_jobs
			WHERE state IN ('available', 'retryable') AND scheduled_at <= now()`).Scan(&due)
		if err != nil {
			return 0, fmt.Errorf("failed to count due jobs: %w", err)
		}
		if due == 0 || !time.Now().Add(drainPollInterval).Before(deadline) {
			return due, nil
		}
		select {
		case <-ctx.Done():
			return due, ctx.Err()
		case <-time.After(drainPollInterval):
		}
	}
}

func (c *Client) Stop() {
	if c == nil || c.executor == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := c.executor.stop(ctx); err != nil {
		log.Printf("[jobs] jobs did not stop cleanly: %v", err)
		cancelCtx, cancelStop := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelStop()
		_ = c.executor.stopAndCancel(cancelCtx)
	}
}

// Enqueue inserts args as a job; ErrAlreadyRunning when a unique job for the
// same work is still live.
func (c *Client) Enqueue(ctx context.Context, args JobArgs) (string, error) {
	if c == nil || !c.ready {
		return "", repository.ErrNotSupportedInStatelessMode
	}
	id, err := insertJob(ctx, c.pool, args)
	if err != nil {
		return "", err
	}
	if c.executor != nil {
		c.executor.wake()
	}
	return strconv.FormatInt(id, 10), nil
}

func insertJob(ctx context.Context, db interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}, args JobArgs) (int64, error) {
	opts := insertOptsOf(args)
	encoded, err := json.Marshal(args)
	if err != nil {
		return 0, fmt.Errorf("failed to encode the job: %w", err)
	}
	var key *string
	if opts.Unique {
		k, err := uniqueKey(args)
		if err != nil {
			return 0, fmt.Errorf("failed to key the job: %w", err)
		}
		key = &k
	}
	var id int64
	err = database.RetryOnConflict(ctx, func() error {
		return db.QueryRow(ctx, `INSERT INTO background_jobs (kind, queue, args, unique_key, state, max_attempts)
			VALUES ($1, $2, $3, $4, 'available', $5) RETURNING id`,
			args.Kind(), opts.Queue, encoded, key, opts.MaxAttempts).Scan(&id)
	})
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return 0, ErrAlreadyRunning
	}
	if err != nil {
		return 0, fmt.Errorf("failed to enqueue the job: %w", err)
	}
	return id, nil
}

func (c *Client) Get(ctx context.Context, jobId string) (*JobRow, error) {
	if c == nil || !c.ready {
		return nil, nil
	}
	id, err := strconv.ParseInt(jobId, 10, 64)
	if err != nil {
		return nil, nil
	}
	job, err := scanJob(c.pool.QueryRow(ctx, `SELECT `+jobColumns+` FROM background_jobs WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to read the job: %w", err)
	}
	return job, nil
}

// LatestByArg returns the newest job of the kind whose args carry the value
// at the key, or nil.
func (c *Client) LatestByArg(ctx context.Context, kind string, argKey string, argValue string) (*JobRow, error) {
	if c == nil || !c.ready {
		return nil, nil
	}
	job, err := scanJob(c.pool.QueryRow(ctx, `SELECT `+jobColumns+` FROM background_jobs
		WHERE kind = $1 AND args->>($2::text) = $3
		ORDER BY id DESC LIMIT 1`, kind, argKey, argValue))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to list the scope's jobs: %w", err)
	}
	return job, nil
}

// Cancel stops a job: immediately when it still waits, at its next context
// check when it runs. False means the job is unknown.
func (c *Client) Cancel(ctx context.Context, jobId string) (bool, error) {
	if c == nil || !c.ready {
		return false, nil
	}
	id, err := strconv.ParseInt(jobId, 10, 64)
	if err != nil {
		return false, nil
	}
	var state string
	err = database.RetryOnConflict(ctx, func() error {
		return c.pool.QueryRow(ctx, `UPDATE background_jobs SET
				state = CASE WHEN state IN ('available', 'retryable') THEN 'cancelled' ELSE state END,
				finalized_at = CASE WHEN state IN ('available', 'retryable') THEN now() ELSE finalized_at END,
				cancel_requested_at = CASE WHEN state = 'running' THEN now() ELSE cancel_requested_at END
			WHERE id = $1
			RETURNING state`, id).Scan(&state)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("failed to cancel the job: %w", err)
	}
	if c.executor != nil {
		c.executor.wake()
	}
	return true, nil
}
