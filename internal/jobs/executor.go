package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"os"
	"sync"
	"time"
	"xprem/internal/database"
	"xprem/internal/database/postgres"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// fetchPollInterval is how long a job inserted by another replica can
	// wait before it is noticed; one inserted here wakes the fetchers at once.
	fetchPollInterval = time.Second
	// maintenanceInterval paces periodic inserts and cancel checks.
	maintenanceInterval = 2 * time.Second
	// leaseGrace is added to a job's timeout to form its claim. A replica
	// that dies mid-job leaves the job running until timeout+grace, then any
	// replica reclaims it as a new attempt.
	leaseGrace = time.Minute
	// Finished jobs are kept for the dashboard, then deleted in batches.
	completedRetention = 24 * time.Hour
	failedRetention    = 7 * 24 * time.Hour
	retentionInterval  = 10 * time.Minute
	// retentionBatch stays far below DSQL's 3,000 rows per transaction.
	retentionBatch = 1000
)

const retentionLease = "jobs:retention"

type executor struct {
	pool     *pgxpool.Pool
	workers  *Workers
	queues   map[string]int
	periodic []*PeriodicJob
	owner    string

	// fetchCtx ends the fetch and maintenance loops; workCtx is the parent
	// of every running job, cancelled only by stopAndCancel.
	fetchCtx    context.Context
	stopFetch   context.CancelFunc
	workCtx     context.Context
	cancelWork  context.CancelFunc
	loops       sync.WaitGroup
	jobsRunning sync.WaitGroup
	wakeUp      chan struct{}

	mu        sync.Mutex
	inFlight  map[string]int
	running   map[int64]*runningJob
	lastSweep time.Time
}

type runningJob struct {
	cancel          context.CancelFunc
	cancelRequested bool
}

func newExecutor(pool *pgxpool.Pool, workers *Workers, queues map[string]int, periodic []*PeriodicJob) *executor {
	host, _ := os.Hostname()
	return &executor{
		pool:     pool,
		workers:  workers,
		queues:   queues,
		periodic: periodic,
		owner:    fmt.Sprintf("%s:%d", host, os.Getpid()),
		wakeUp:   make(chan struct{}, 1),
		inFlight: map[string]int{},
		running:  map[int64]*runningJob{},
	}
}

func (e *executor) start() {
	e.fetchCtx, e.stopFetch = context.WithCancel(context.Background())
	e.workCtx, e.cancelWork = context.WithCancel(context.Background())
	for queue := range e.queues {
		e.loops.Add(1)
		go e.fetchLoop(queue)
	}
	e.loops.Add(1)
	go e.maintenanceLoop()
}

// stop stops fetching and waits for the running jobs, at most until ctx ends.
func (e *executor) stop(ctx context.Context) error {
	e.stopFetch()
	e.loops.Wait()
	done := make(chan struct{})
	go func() {
		e.jobsRunning.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// stopAndCancel cancels the running jobs and waits for them to record it.
func (e *executor) stopAndCancel(ctx context.Context) error {
	e.stopFetch()
	e.cancelWork()
	return e.stop(ctx)
}

func (e *executor) wake() {
	select {
	case e.wakeUp <- struct{}{}:
	default:
	}
}

func (e *executor) fetchLoop(queue string) {
	defer e.loops.Done()
	ticker := time.NewTicker(fetchPollInterval)
	defer ticker.Stop()
	for {
		e.fetch(queue)
		select {
		case <-e.fetchCtx.Done():
			return
		case <-ticker.C:
		case <-e.wakeUp:
			// One wake-up per insert: pass it on so every queue checks.
			e.wake()
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// fetch claims as many due jobs of the queue as it has free workers for.
func (e *executor) fetch(queue string) {
	e.mu.Lock()
	free := e.queues[queue] - e.inFlight[queue]
	e.mu.Unlock()
	if free <= 0 {
		return
	}
	ctx := e.fetchCtx
	rows, err := e.pool.Query(ctx, `SELECT id, kind FROM background_jobs
		WHERE queue = $1 AND scheduled_at <= now()
		  AND (state IN ('available', 'retryable') OR (state = 'running' AND lease_expires_at < now()))
		ORDER BY scheduled_at, id
		LIMIT $2`, queue, free*2)
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("[jobs] fetching %s jobs failed: %v", queue, err)
		}
		return
	}
	type candidate struct {
		id   int64
		kind string
	}
	var candidates []candidate
	for rows.Next() {
		var c candidate
		if err := rows.Scan(&c.id, &c.kind); err == nil {
			candidates = append(candidates, c)
		}
	}
	rows.Close()

	for _, c := range candidates {
		if free == 0 {
			return
		}
		worker, ok := e.workers.byKind[c.kind]
		if !ok {
			// Another build's job; leave it to a replica that knows it.
			continue
		}
		job, ok := e.claim(ctx, c.id, worker)
		if !ok {
			continue
		}
		free--
		e.launch(queue, worker, job)
	}
}

// claim marks the job running for this replica. False means another replica
// got it first (or the job stopped being due), which is not an error.
func (e *executor) claim(ctx context.Context, id int64, worker registeredWorker) (*JobRow, bool) {
	timeout := worker.timeout()
	if timeout <= 0 {
		timeout = defaultJobTimeout
	}
	job, err := scanJob(e.pool.QueryRow(ctx, `UPDATE background_jobs SET
			state = 'running',
			attempt = attempt + 1,
			attempted_at = now(),
			attempted_by = $2,
			lease_expires_at = now() + $3 * interval '1 millisecond'
		WHERE id = $1 AND scheduled_at <= now()
		  AND (state IN ('available', 'retryable') OR (state = 'running' AND lease_expires_at < now()))
		RETURNING `+jobColumns, id, e.owner, (timeout + leaseGrace).Milliseconds()))
	if errors.Is(err, pgx.ErrNoRows) || database.IsSerializationFailure(err) {
		return nil, false
	}
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("[jobs] claiming job %d failed: %v", id, err)
		}
		return nil, false
	}
	return job, true
}

func (e *executor) launch(queue string, worker registeredWorker, job *JobRow) {
	ctx, cancel := context.WithCancel(e.workCtx)
	ctx = context.WithValue(ctx, jobContextKey{}, &jobContext{pool: e.pool, id: job.ID})
	running := &runningJob{cancel: cancel}
	e.mu.Lock()
	e.inFlight[queue]++
	e.running[job.ID] = running
	e.mu.Unlock()
	e.jobsRunning.Add(1)

	go func() {
		defer e.jobsRunning.Done()
		defer func() {
			cancel()
			e.mu.Lock()
			e.inFlight[queue]--
			delete(e.running, job.ID)
			e.mu.Unlock()
			e.wake()
		}()

		var err error
		if job.Attempt > job.MaxAttempts {
			// Reclaimed after its last attempt was abandoned.
			err = fmt.Errorf("abandoned by %s on its last attempt", job.AttemptedBy)
		} else {
			err = runSafely(ctx, worker, job)
		}
		e.mu.Lock()
		cancelRequested := running.cancelRequested
		e.mu.Unlock()
		e.finish(job, err, cancelRequested)
	}()
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

func runSafely(ctx context.Context, worker registeredWorker, job *JobRow) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("job panicked: %v", recovered)
		}
	}()
	return worker.run(ctx, job)
}

// finish records the attempt's outcome. The update is guarded on this
// replica still holding the job: one whose lease lapsed and was reclaimed
// elsewhere belongs to the new attempt.
func (e *executor) finish(job *JobRow, runErr error, cancelRequested bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	state := stateCompleted
	scheduledAt := time.Now()
	errorsJSON := []byte(nil)
	var cancelErr *CancelError
	switch {
	case runErr == nil:
	case cancelRequested, errors.As(runErr, &cancelErr):
		state = stateCancelled
	case job.Attempt >= job.MaxAttempts:
		state = stateDiscarded
	default:
		state = stateRetryable
		scheduledAt = time.Now().Add(retryBackoff(job.Attempt))
	}
	if runErr != nil {
		attemptErrors := append(job.Errors, AttemptError{Attempt: job.Attempt, At: time.Now().UTC(), Error: runErr.Error()})
		errorsJSON, _ = json.Marshal(attemptErrors)
		log.Printf("[jobs] %s job %d attempt %d/%d: %s: %v", job.Kind, job.ID, job.Attempt, job.MaxAttempts, state, runErr)
	}

	err := database.RetryOnConflict(ctx, func() error {
		_, err := e.pool.Exec(ctx, `UPDATE background_jobs SET
				state = $3,
				errors = COALESCE($4, errors),
				scheduled_at = $5,
				lease_expires_at = NULL,
				finalized_at = CASE WHEN $3 IN ('completed', 'cancelled', 'discarded') THEN now() ELSE NULL END
			WHERE id = $1 AND attempted_by = $2 AND state = 'running'`,
			job.ID, e.owner, state, errorsJSON, scheduledAt)
		return err
	})
	if err != nil {
		log.Printf("[jobs] recording the outcome of job %d failed, it is retried once its claim lapses: %v", job.ID, err)
	}
}

// retryBackoff waits attempt^4 seconds, with 10% jitter, before the next
// attempt: 1s, 16s, 81s, 256s...
func retryBackoff(attempt int) time.Duration {
	base := math.Pow(float64(attempt), 4)
	jitter := base * 0.1 * (rand.Float64()*2 - 1)
	return time.Duration((base + jitter) * float64(time.Second))
}

func (e *executor) maintenanceLoop() {
	defer e.loops.Done()
	ticker := time.NewTicker(maintenanceInterval)
	defer ticker.Stop()
	for {
		e.insertDuePeriodic()
		e.checkCancelRequests()
		e.sweepFinished()
		select {
		case <-e.fetchCtx.Done():
			return
		case <-ticker.C:
		}
	}
}

// insertDuePeriodic inserts every periodic job whose schedule is due. The
// schedule row is claimed in a transaction, so one replica inserts each run.
func (e *executor) insertDuePeriodic() {
	for _, periodic := range e.periodic {
		args := periodic.Args()
		if err := e.insertIfDue(args, periodic); err != nil && e.fetchCtx.Err() == nil {
			log.Printf("[jobs] scheduling %s failed: %v", args.Kind(), err)
		}
	}
}

func (e *executor) insertIfDue(args JobArgs, periodic *PeriodicJob) error {
	ctx := e.fetchCtx
	err := pgx.BeginTxFunc(ctx, e.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead}, func(tx pgx.Tx) error {
		var due bool
		err := tx.QueryRow(ctx, `SELECT next_run_at <= now() FROM background_job_schedules WHERE name = $1 FOR UPDATE`,
			args.Kind()).Scan(&due)
		firstRun := errors.Is(err, pgx.ErrNoRows)
		if err != nil && !firstRun {
			return err
		}
		interval := periodic.Interval.Milliseconds()
		switch {
		case firstRun && !periodic.RunOnStart:
			_, err = tx.Exec(ctx, `INSERT INTO background_job_schedules (name, next_run_at)
				VALUES ($1, now() + $2 * interval '1 millisecond')`, args.Kind(), interval)
			return err
		case firstRun:
			_, err = tx.Exec(ctx, `INSERT INTO background_job_schedules (name, next_run_at)
				VALUES ($1, now() + $2 * interval '1 millisecond')`, args.Kind(), interval)
		case due:
			_, err = tx.Exec(ctx, `UPDATE background_job_schedules
				SET next_run_at = now() + $2 * interval '1 millisecond' WHERE name = $1`, args.Kind(), interval)
		default:
			return nil
		}
		if err != nil {
			return err
		}
		if _, err := insertJob(ctx, tx, args); err != nil && !errors.Is(err, ErrAlreadyRunning) {
			return err
		}
		return nil
	})
	// Another replica scheduled it first.
	if database.IsSerializationFailure(err) || isUniqueViolation(err) {
		return nil
	}
	return err
}

// checkCancelRequests cancels the context of every running job someone asked
// to cancel (Client.Cancel only marks the row: the job may run elsewhere).
func (e *executor) checkCancelRequests() {
	e.mu.Lock()
	ids := make([]int64, 0, len(e.running))
	for id, job := range e.running {
		if !job.cancelRequested {
			ids = append(ids, id)
		}
	}
	e.mu.Unlock()
	if len(ids) == 0 {
		return
	}
	rows, err := e.pool.Query(e.fetchCtx, `SELECT id FROM background_jobs
		WHERE id = ANY($1::bigint[]) AND cancel_requested_at IS NOT NULL`, ids)
	if err != nil {
		return
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		if rows.Scan(&id) != nil {
			continue
		}
		e.mu.Lock()
		if job, ok := e.running[id]; ok {
			job.cancelRequested = true
			job.cancel()
		}
		e.mu.Unlock()
	}
}

// sweepFinished deletes finished jobs past their retention, in batches, on
// one replica at a time.
func (e *executor) sweepFinished() {
	if time.Since(e.lastSweep) < retentionInterval {
		return
	}
	e.lastSweep = time.Now()
	release, claimed, err := postgres.TryLease(e.fetchCtx, e.pool, retentionLease)
	if err != nil || !claimed {
		return
	}
	defer release()
	for _, rule := range []struct {
		states string
		keep   time.Duration
	}{
		{`'completed'`, completedRetention},
		{`'cancelled', 'discarded'`, failedRetention},
	} {
		for e.fetchCtx.Err() == nil {
			tag, err := e.pool.Exec(e.fetchCtx, `DELETE FROM background_jobs WHERE id IN (
					SELECT id FROM background_jobs
					WHERE state IN (`+rule.states+`) AND finalized_at < now() - $1 * interval '1 millisecond'
					LIMIT $2)`, rule.keep.Milliseconds(), retentionBatch)
			if err != nil {
				log.Printf("[jobs] deleting finished jobs failed: %v", err)
				break
			}
			if tag.RowsAffected() < retentionBatch {
				break
			}
		}
	}
}
