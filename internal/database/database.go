package database

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/url"
	"os"
	"strconv"
	"time"
	"xprem/config"
	"xprem/internal/database/dbconn"
	"xprem/internal/database/postgres/pgdb"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func IsValidDBURL(str string) bool {
	parsedURL, err := url.Parse(str)
	if err != nil {
		return false
	}
	// No helpers.IsValidURL check here because some DBs don't have a host
	return parsedURL.Scheme != ""
}

func IsUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "23505" // "unique_violation"
	}
	return false
}

func IsNoRows(err error) bool {
	return errors.Is(err, pgx.ErrNoRows)
}

// IsForeignKeyViolation covers both ways a foreign key can refuse a write.
// They are different SQLSTATEs and the distinction is easy to miss: pointing
// at a row that does not exist raises foreign_key_violation, while deleting a
// row something still points at raises restrict_violation when the constraint
// is ON DELETE RESTRICT. Checking only the first turns "this role is still
// assigned" into an opaque 500.
func IsForeignKeyViolation(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "23503" || // "foreign_key_violation"
			pgErr.Code == "23001" // "restrict_violation"
	}
	return false
}

type DBTX interface {
	pgdb.DBTX
	Begin(ctx context.Context) (pgx.Tx, error)
	BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error)
	Close()
}

type Engine struct {
	*pgdb.Queries
	DB DBTX
	// Pool is the pool behind DB, for what needs a connection of its own (the
	// job queue, leases); nil when DB is a test double.
	Pool *pgxpool.Pool
	// DSQL is true when the database is Aurora DSQL.
	DSQL bool
}

type Config struct {
	ConnStr         string
	MaxConns        int32
	MinConns        int32
	MaxConnLifetime time.Duration
	MaxConnIdleTime time.Duration
}

// lambdaPoolDefaults keeps a Lambda instance, which serves one request at a
// time, from holding the server pool's 25 connections; total connections are
// then bounded by the function's concurrency times DB_MAX_CONNS.
var lambdaPoolDefaults = map[string]string{
	"DB_MAX_CONNS":          "2",
	"DB_MIN_CONNS":          "0",
	"DB_MAX_CONN_IDLE_TIME": "1m",
}

func poolSetting(key string) string {
	if config.IsLambda() && os.Getenv(key) == "" {
		if value, ok := lambdaPoolDefaults[key]; ok {
			return value
		}
	}
	return config.GetEnv(key)
}

func LoadDBConfigFromEnv() Config {
	maxConnsStr := poolSetting("DB_MAX_CONNS")
	minConnsStr := poolSetting("DB_MIN_CONNS")
	maxLifetimeStr := config.GetEnv("DB_MAX_CONN_LIFETIME")
	maxIdleTimeStr := poolSetting("DB_MAX_CONN_IDLE_TIME")

	maxConns, _ := strconv.Atoi(maxConnsStr)
	minConns, _ := strconv.Atoi(minConnsStr)
	maxLifetime, _ := time.ParseDuration(maxLifetimeStr)
	maxIdleTime, _ := time.ParseDuration(maxIdleTimeStr)

	return Config{
		ConnStr:         config.GetEnv("DB_URL"),
		MaxConns:        int32(maxConns),
		MinConns:        int32(minConns),
		MaxConnLifetime: maxLifetime,
		MaxConnIdleTime: maxIdleTime,
	}
}

func NewPostgresEngine(ctx context.Context, dbConfig Config) (*Engine, error) {
	config, err := dbconn.ParsePoolConfig(ctx, dbConfig.ConnStr)
	if err != nil {
		return nil, fmt.Errorf("database configuration error: %w", err)
	}

	config.MaxConns = dbConfig.MaxConns
	config.MinConns = dbConfig.MinConns
	config.MaxConnLifetime = dbConfig.MaxConnLifetime
	config.MaxConnIdleTime = dbConfig.MaxConnIdleTime
	dbconn.CapPoolLifetime(config, dbConfig.ConnStr)
	dsql := dbconn.IsDSQL(dbConfig.ConnStr)

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("failed to spawn pgx connection pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("database system is unreachable: %w", err)
	}

	if dsql {
		log.Println("🔌 [DATABASE] Connection pool established successfully (Aurora DSQL)")
	} else {
		log.Println("🔌 [DATABASE] Connection pool established successfully")
	}

	db := RetryingPool{Pool: pool}
	return &Engine{
		Queries: pgdb.New(db),
		DB:      db,
		Pool:    pool,
		DSQL:    dsql,
	}, nil
}

func (e *Engine) Close() {
	if e.DB != nil {
		log.Println("🔌 [DATABASE] Shutting down database connection...")
		e.DB.Close()
	}
}

// WithTx executes a set of queries inside a single transaction. If the
// callback returns an error, the transaction is rolled back. Otherwise, it is
// committed.
//
// A transaction that loses a concurrency conflict (SQLSTATE 40001) is run
// again from the start, callback included, so fn must not have effects
// outside the transaction that cannot be repeated. Aurora DSQL reports every
// write-write conflict this way, at commit, instead of making the second
// writer wait; Postgres only does under SERIALIZABLE or REPEATABLE READ.
func (e *Engine) WithTx(ctx context.Context, fn func(q *pgdb.Queries) error) error {
	return RetryOnConflict(ctx, func() error {
		return e.withTxOnce(ctx, fn)
	})
}

// WithSnapshotTx is WithTx at REPEATABLE READ, the only isolation Aurora
// DSQL offers. Work that reads rows, decides, and writes based on what it
// read (an outbox diff) uses it so Postgres behaves as DSQL does: a
// concurrent writer of the same rows fails one of the two with a
// serialization failure, which is retried, instead of both acting on a stale
// read.
func (e *Engine) WithSnapshotTx(ctx context.Context, fn func(q *pgdb.Queries) error) error {
	return RetryOnConflict(ctx, func() error {
		return e.withTxOnce(ctx, fn, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	})
}

func (e *Engine) withTxOnce(ctx context.Context, fn func(q *pgdb.Queries) error, opts ...pgx.TxOptions) error {
	var txOptions pgx.TxOptions
	if len(opts) > 0 {
		txOptions = opts[0]
	}
	tx, err := e.DB.BeginTx(ctx, txOptions)
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()
	qtx := pgdb.New(tx)
	if err := fn(qtx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit transaction: %w", err)
	}
	return nil
}

// DiscardDeviceHealthOutbox empties the device health outbox, in batches. A
// deployment with no ClickHouse has no consumer for it.
func (e *Engine) DiscardDeviceHealthOutbox(ctx context.Context) error {
	_, err := DrainBatches(ctx, DeleteBatch, func(ctx context.Context, batch int32) (int64, error) {
		return e.Queries.DrainHealthOutbox(ctx, batch)
	})
	return err
}
