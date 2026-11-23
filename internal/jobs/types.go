package jobs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"time"
)

// JobArgs is a job's payload. Kind names the worker that runs it and is
// stored with the job, so it must never change once jobs of that kind exist.
type JobArgs interface {
	Kind() string
}

// InsertOpts tunes how a kind of job is inserted. A JobArgs that also
// implements InsertOptsProvider gets its own.
type InsertOpts struct {
	// Queue the job runs on; QueueDefault when empty.
	Queue string
	// MaxAttempts before the job is discarded; defaultMaxAttempts when 0.
	MaxAttempts int
	// Unique refuses the insert (ErrAlreadyRunning) while a live job of the
	// same kind carries the same values in the fields tagged `jobs:"unique"`
	// (the kind alone when no field is tagged). A finished job does not
	// count: the work can be asked for again.
	Unique bool
}

type InsertOptsProvider interface {
	InsertOpts() InsertOpts
}

// Job is one attempt at a job, as handed to its worker.
type Job[T JobArgs] struct {
	ID          int64
	Args        T
	Attempt     int
	MaxAttempts int
}

// Worker runs jobs of one kind. Embed WorkerDefaults to inherit Timeout.
type Worker[T JobArgs] interface {
	Work(ctx context.Context, job *Job[T]) error
	Timeout(job *Job[T]) time.Duration
}

// WorkerDefaults gives a worker the default timeout.
type WorkerDefaults[T JobArgs] struct{}

func (WorkerDefaults[T]) Timeout(*Job[T]) time.Duration { return defaultJobTimeout }

// CancelError is returned by a worker that knows retrying cannot help: the
// job is cancelled instead of retried.
type CancelError struct {
	err error
}

func (e *CancelError) Error() string { return e.err.Error() }
func (e *CancelError) Unwrap() error { return e.err }

// JobCancel wraps err so the job is cancelled rather than retried.
func JobCancel(err error) error {
	return &CancelError{err: err}
}

// Workers is the registry of workers, filled before the client starts.
type Workers struct {
	byKind map[string]registeredWorker
}

func NewWorkers() *Workers {
	return &Workers{byKind: map[string]registeredWorker{}}
}

type registeredWorker struct {
	opts InsertOpts
	// timeout is the worker's timeout, known before a job is claimed: the
	// claim lasts that long plus a grace.
	timeout func() time.Duration
	// run decodes the stored args and runs one attempt under the worker's
	// timeout.
	run func(ctx context.Context, row *JobRow) error
}

// AddWorker registers the worker for T's kind. It panics on a second worker
// for the same kind, which is a wiring bug.
func AddWorker[T JobArgs](workers *Workers, worker Worker[T]) {
	var zero T
	kind := zero.Kind()
	if _, taken := workers.byKind[kind]; taken {
		panic(fmt.Sprintf("jobs: a worker for %q is already registered", kind))
	}
	workers.byKind[kind] = registeredWorker{
		opts:    insertOptsOf(zero),
		timeout: func() time.Duration { return worker.Timeout(&Job[T]{}) },
		run: func(ctx context.Context, row *JobRow) error {
			var args T
			if err := json.Unmarshal(row.EncodedArgs, &args); err != nil {
				return JobCancel(fmt.Errorf("decoding %s args: %w", kind, err))
			}
			job := &Job[T]{ID: row.ID, Args: args, Attempt: row.Attempt, MaxAttempts: row.MaxAttempts}
			timeout := worker.Timeout(job)
			if timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, timeout)
				defer cancel()
			}
			return worker.Work(ctx, job)
		},
	}
}

// PeriodicJob is a job inserted every Interval. One replica inserts it: the
// schedule is a row, claimed in a transaction.
type PeriodicJob struct {
	Interval   time.Duration
	Args       func() JobArgs
	RunOnStart bool
}

func NewPeriodicJob(interval time.Duration, args func() JobArgs, runOnStart bool) *PeriodicJob {
	return &PeriodicJob{Interval: interval, Args: args, RunOnStart: runOnStart}
}

func insertOptsOf(args JobArgs) InsertOpts {
	var opts InsertOpts
	if provider, ok := args.(InsertOptsProvider); ok {
		opts = provider.InsertOpts()
	}
	if opts.Queue == "" {
		opts.Queue = QueueDefault
	}
	if opts.MaxAttempts <= 0 {
		opts.MaxAttempts = defaultMaxAttempts
	}
	return opts
}

// uniqueKey hashes the kind and the `jobs:"unique"` fields of args, in field
// order, so two inserts of the same work collide on it.
func uniqueKey(args JobArgs) (string, error) {
	value := reflect.ValueOf(args)
	for value.Kind() == reflect.Pointer {
		value = value.Elem()
	}
	parts := []any{args.Kind()}
	if value.Kind() == reflect.Struct {
		for i := 0; i < value.NumField(); i++ {
			if value.Type().Field(i).Tag.Get("jobs") == "unique" {
				parts = append(parts, value.Field(i).Interface())
			}
		}
	}
	encoded, err := json.Marshal(parts)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}
