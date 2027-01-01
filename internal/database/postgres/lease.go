package postgres

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"os"
	"sync"
	"time"
	"xprem/internal/database/dbconn"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Every lease name in the codebase, in one block so a new one cannot collide
// with an existing one unnoticed.
const (
	MigrationLease             = "migrations:postgres"   // goose schema migrations
	ClickHouseMigrationLease   = "migrations:clickhouse" // ClickHouse migrations, held on the Postgres control plane
	JobsMigrationLease         = "migrations:jobs"       // job queue schema migrations
	AuditExportLease           = "audit:export"          // audit archive exports
	HealthOutboxLease          = "health:outbox"         // health outbox drainer
	HealthSnapshotLease        = "health:snapshot"       // health fleet snapshots
	HealthSegmentSnapshotLease = "health:segment"        // health segment snapshot capture
)

// TestPackageLockID is the Postgres advisory lock pgtest holds for a whole
// test package run on TEST_DATABASE_URL. Tests run on Postgres only, so it
// stays an advisory lock.
const TestPackageLockID int64 = 823672942

// A lease is a row in distributed_locks that names its holder and when the
// claim lapses. It replaces Postgres advisory locks, which Aurora DSQL does
// not have, and is used on both databases so one code path is tested.
//
// Unlike a session lock, a lease does not end with its connection: a holder
// that dies keeps it until expires_at. The holder therefore renews it every
// leaseRenewEvery, and leaseTTL bounds how long a crashed holder blocks the
// others.
const (
	leaseTTL        = 60 * time.Second
	leaseRenewEvery = leaseTTL / 3
)

// leaseWaitTimeout caps waiting for a held lease: long enough for a slow
// holder to finish, short enough that a stuck one surfaces as an error
// instead of a silent hang.
const leaseWaitTimeout = 5 * time.Minute

const leasePollInterval = time.Second

// CreateLeaseTable creates distributed_locks when it does not exist. The
// migration lease is taken before any migration runs, so the table it lives
// in cannot come from a migration alone.
const createLeaseTableSQL = `CREATE TABLE IF NOT EXISTS distributed_locks (
    name TEXT PRIMARY KEY,
    owner TEXT NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL
)`

var (
	ownerOnce sync.Once
	ownerID   string
)

// leaseOwner identifies this process in distributed_locks, for an operator
// wondering who holds what.
func leaseOwner() string {
	ownerOnce.Do(func() {
		host, _ := os.Hostname()
		random := make([]byte, 6)
		_, _ = rand.Read(random)
		ownerID = fmt.Sprintf("%s:%d:%s", host, os.Getpid(), hex.EncodeToString(random))
	})
	return ownerID
}

// tryClaim claims the lease when nobody holds it or the holder's claim
// lapsed. Read-then-write inside one transaction is safe on both databases:
// on Postgres the FOR UPDATE makes a second claimer wait and then see the
// first one's row; on DSQL the second claimer's commit fails with a
// serialization failure. Two claimers inserting the first row collide on the
// primary key instead.
func tryClaim(ctx context.Context, pool *pgxpool.Pool, name, owner string) (bool, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var holder string
	var lapsed bool
	err = tx.QueryRow(ctx,
		`SELECT owner, expires_at < now() FROM distributed_locks WHERE name = $1 FOR UPDATE`, name,
	).Scan(&holder, &lapsed)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		_, err = tx.Exec(ctx,
			`INSERT INTO distributed_locks (name, owner, expires_at)
			 VALUES ($1, $2, now() + $3 * interval '1 millisecond')`,
			name, owner, leaseTTL.Milliseconds())
	case err != nil:
		return false, err
	case holder != owner && !lapsed:
		return false, nil
	default:
		_, err = tx.Exec(ctx,
			`UPDATE distributed_locks SET owner = $2, expires_at = now() + $3 * interval '1 millisecond'
			 WHERE name = $1`,
			name, owner, leaseTTL.Milliseconds())
	}
	if err == nil {
		err = tx.Commit(ctx)
	}
	if lostClaimRace(err) {
		return false, nil
	}
	return err == nil, err
}

// lostClaimRace reports an error that means another process claimed the
// lease first.
func lostClaimRace(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (pgErr.Code == "40001" || pgErr.Code == "23505")
}

// renew pushes the lease's expiry out; false means the lease was lost (it
// lapsed and someone else claimed it).
func renew(ctx context.Context, pool *pgxpool.Pool, name, owner string) (bool, error) {
	tag, err := pool.Exec(ctx,
		`UPDATE distributed_locks SET expires_at = now() + $3 * interval '1 millisecond'
		 WHERE name = $1 AND owner = $2`,
		name, owner, leaseTTL.Milliseconds())
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// hold renews the lease until release is called and returns that release.
// Release is safe to call twice: a helper handed to a caller should not turn
// a duplicated defer into an error.
func hold(pool *pgxpool.Pool, name, owner string, onRelease func()) func() {
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(leaseRenewEvery)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				ctx, cancel := context.WithTimeout(context.Background(), leaseRenewEvery)
				held, err := renew(ctx, pool, name, owner)
				cancel()
				switch {
				case err != nil:
					// A blip: the lease outlives a few missed renewals.
					log.Printf("⚠️  [LEASE] renewing %s failed: %v", name, err)
				case !held:
					log.Printf("⚠️  [LEASE] %s lapsed and was claimed elsewhere; the work may now run twice", name)
					return
				}
			}
		}
	}()

	var once sync.Once
	return func() {
		once.Do(func() {
			close(stop)
			<-done
			// Background context: the release must run even when the
			// caller's context is already cancelled. A failed delete only
			// leaves the lease to lapse on its own.
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if _, err := pool.Exec(ctx, `DELETE FROM distributed_locks WHERE name = $1 AND owner = $2`, name, owner); err != nil {
				log.Printf("⚠️  [LEASE] releasing %s failed, it lapses in %s: %v", name, leaseTTL, err)
			}
			if onRelease != nil {
				onRelease()
			}
		})
	}
}

// TryLease claims the named lease, or reports that another process holds it.
// It is how a background worker that must run on one replica at a time elects
// itself.
//
// pool is the engine's pool. A nil pool is the stateless and test wiring:
// the lease is then a no-op and the caller runs unclaimed. Every caller so
// far is safe that way, because what the lease spares is duplicated work,
// never correctness.
func TryLease(ctx context.Context, pool *pgxpool.Pool, name string) (release func(), claimed bool, err error) {
	if pool == nil {
		return func() {}, true, nil
	}
	owner := leaseOwner()
	claimed, err = tryClaim(ctx, pool, name, owner)
	if err != nil {
		return nil, false, fmt.Errorf("taking the %s lease: %w", name, err)
	}
	if !claimed {
		return nil, false, nil
	}
	return hold(pool, name, owner, nil), true, nil
}

// AcquireLease waits until the named lease is claimed, at most
// leaseWaitTimeout. It opens a small pool of its own from connStr, so it can
// run before the engine exists (the migrator) and so a caller working through
// a small pool cannot starve its own renewals.
func AcquireLease(ctx context.Context, connStr string, name string) (release func(), err error) {
	poolConfig, err := dbconn.ParsePoolConfig(ctx, connStr)
	if err != nil {
		return nil, fmt.Errorf("failed to parse the database URL for the %s lease: %w", name, err)
	}
	poolConfig.MaxConns = 2
	poolConfig.MinConns = 0
	dbconn.CapPoolLifetime(poolConfig, connStr)
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to open a connection for the %s lease: %w", name, err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, leaseWaitTimeout)
	defer cancel()
	if err := ensureLeaseTable(waitCtx, pool); err != nil {
		pool.Close()
		return nil, fmt.Errorf("failed to create the lease table: %w", err)
	}
	owner := leaseOwner()
	for {
		claimed, err := tryClaim(waitCtx, pool, name, owner)
		if err != nil {
			pool.Close()
			return nil, fmt.Errorf("failed to take the %s lease: %w", name, err)
		}
		if claimed {
			return hold(pool, name, owner, pool.Close), nil
		}
		select {
		case <-waitCtx.Done():
			pool.Close()
			return nil, fmt.Errorf("timed out waiting for the %s lease: %w", name, waitCtx.Err())
		case <-time.After(leasePollInterval):
		}
	}
}

// ensureLeaseTable creates the table, retrying the conflict two replicas
// booting together get on DSQL when both run the DDL at once.
func ensureLeaseTable(ctx context.Context, pool *pgxpool.Pool) error {
	var err error
	for attempt := 0; attempt < 5; attempt++ {
		if _, err = pool.Exec(ctx, createLeaseTableSQL); err == nil || !lostClaimRace(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Duration(attempt+1) * 200 * time.Millisecond):
		}
	}
	return err
}
