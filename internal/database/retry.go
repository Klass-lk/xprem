package database

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// conflictAttempts bounds how often one statement or transaction is run
// before a conflict is returned to the caller. Conflicts on one row are
// resolved by whoever commits first, so a handful of attempts covers all but
// a pathologically hot row.
const conflictAttempts = 6

const (
	conflictBaseBackoff = 10 * time.Millisecond
	conflictMaxBackoff  = 500 * time.Millisecond
)

// IsSerializationFailure reports SQLSTATE 40001. On Aurora DSQL it is how
// optimistic concurrency control reports a lost race, for data (OC000) and for
// schema (OC001) alike; on Postgres it is a serialization failure. Either way
// nothing was written and the work can be run again.
func IsSerializationFailure(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "40001"
}

// RetryOnConflict runs fn until it does not fail with a serialization
// failure, backing off with jitter between attempts.
func RetryOnConflict(ctx context.Context, fn func() error) error {
	var err error
	for attempt := 0; attempt < conflictAttempts; attempt++ {
		if attempt > 0 {
			if waitErr := sleepBackoff(ctx, attempt); waitErr != nil {
				return err
			}
		}
		err = fn()
		if !IsSerializationFailure(err) {
			return err
		}
	}
	return err
}

func sleepBackoff(ctx context.Context, attempt int) error {
	backoff := conflictBaseBackoff << (attempt - 1)
	if backoff > conflictMaxBackoff {
		backoff = conflictMaxBackoff
	}
	// Full jitter: two writers that collided do not collide again in step.
	wait := time.Duration(rand.Int64N(int64(backoff) + 1))
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// RetryingPool is the pool the engine queries through. A statement run on
// its own is its own transaction, and on Aurora DSQL that transaction can
// lose a conflict at commit, so Exec and QueryRow run the statement again on
// a serialization failure: nothing was written, so running it again is safe.
//
// Query is not retried: by the time a conflict surfaces the caller has
// usually consumed rows, and running the statement again would hand them out
// twice. Multi-row writes belong in Engine.WithTx, which retries the whole
// transaction.
type RetryingPool struct {
	*pgxpool.Pool
}

func (p RetryingPool) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	var tag pgconn.CommandTag
	err := RetryOnConflict(ctx, func() error {
		var err error
		tag, err = p.Pool.Exec(ctx, sql, args...)
		return err
	})
	return tag, err
}

func (p RetryingPool) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return &retryingRow{ctx: ctx, pool: p.Pool, sql: sql, args: args}
}

// retryingRow defers the query to Scan, where pgx reports its error, so a
// conflict can be retried there.
type retryingRow struct {
	ctx  context.Context
	pool *pgxpool.Pool
	sql  string
	args []any
}

func (r *retryingRow) Scan(dest ...any) error {
	return RetryOnConflict(r.ctx, func() error {
		return r.pool.QueryRow(r.ctx, r.sql, r.args...).Scan(dest...)
	})
}

// DeleteBatch is the row budget of one batched statement: far below Aurora
// DSQL's 3,000 rows per transaction, cascades included.
const DeleteBatch = 1000

// IsRowLimitExceeded reports DSQL refusing a transaction that modifies more
// than 3,000 rows (SQLSTATE 54000). Postgres has no such limit.
func IsRowLimitExceeded(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "54000"
}

// DrainBatches runs one batch at a time until a batch affects fewer than
// batch rows, and returns the rows affected in total. Each batch is its own
// transaction, so a drain interrupted halfway leaves the rest for the next.
func DrainBatches(ctx context.Context, batch int32, run func(ctx context.Context, batch int32) (int64, error)) (int64, error) {
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		var n int64
		err := RetryOnConflict(ctx, func() error {
			var err error
			n, err = run(ctx, batch)
			return err
		})
		total += n
		if err != nil {
			return total, err
		}
		if n < int64(batch) {
			return total, nil
		}
	}
}
