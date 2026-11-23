package postgres

import (
	"bytes"
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"xprem/internal/database/dbconn"

	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/database"
)

// Aurora DSQL cannot run this schema's history: the early migrations use
// triggers, PL/pgSQL, SERIAL, GIN indexes and several DDL statements per
// transaction. A fresh DSQL cluster therefore starts from dsql_baseline.sql,
// the schema as of DSQLBaselineVersion generated from a migrated Postgres
// (go run ./cmd/dsqlbaseline), and every SQL migration up to that version is
// recorded as applied without running.
//
// Go migrations are left unrecorded and run normally: they move data
// (seeding the first admin, importing env-configured apps), and they run
// against the schema the baseline created, which is the one they were
// written for. Migrations after the baseline run on both databases, so they
// must stay inside what DSQL supports (dsql_migrations_test.go checks them).

//go:embed dsql_baseline.sql
var dsqlBaseline string

// DSQLBaselineVersion is the last migration the baseline covers, read from
// its header.
var DSQLBaselineVersion = mustBaselineVersion(dsqlBaseline)

func mustBaselineVersion(baseline string) int64 {
	match := regexp.MustCompile(`(?m)^-- baseline-version: (\d+)$`).FindStringSubmatch(baseline)
	if match == nil {
		panic("dsql_baseline.sql has no baseline-version header")
	}
	version, err := strconv.ParseInt(match[1], 10, 64)
	if err != nil {
		panic(err)
	}
	return version
}

// baselineStatements splits the baseline into its statements; the generator
// writes each one followed by a line holding only ";".
func baselineStatements(baseline string) []string {
	var statements []string
	for _, part := range strings.Split(baseline, "\n;\n") {
		var lines []string
		for _, line := range strings.Split(part, "\n") {
			if trimmed := strings.TrimSpace(line); trimmed != "" && !strings.HasPrefix(trimmed, "--") {
				lines = append(lines, line)
			}
		}
		if len(lines) > 0 {
			statements = append(statements, strings.Join(lines, "\n"))
		}
	}
	return statements
}

const dsqlVersionTable = "goose_db_version"

// dsqlStore records versions without what goose's Postgres store uses and
// DSQL lacks (a SERIAL id): the version is the key, and the application time
// orders the history.
type dsqlStore struct{}

func (dsqlStore) Tablename() string { return dsqlVersionTable }

func (dsqlStore) CreateVersionTable(ctx context.Context, db database.DBTxConn) error {
	_, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS `+dsqlVersionTable+` (
		version_id BIGINT PRIMARY KEY,
		is_applied BOOLEAN NOT NULL,
		tstamp TIMESTAMPTZ NOT NULL DEFAULT now()
	)`)
	return err
}

func (dsqlStore) Insert(ctx context.Context, db database.DBTxConn, req database.InsertRequest) error {
	_, err := db.ExecContext(ctx, `INSERT INTO `+dsqlVersionTable+` (version_id, is_applied) VALUES ($1, TRUE)
		ON CONFLICT (version_id) DO UPDATE SET is_applied = TRUE, tstamp = now()`, req.Version)
	return err
}

func (dsqlStore) Delete(ctx context.Context, db database.DBTxConn, version int64) error {
	_, err := db.ExecContext(ctx, `DELETE FROM `+dsqlVersionTable+` WHERE version_id = $1`, version)
	return err
}

func (dsqlStore) GetMigration(ctx context.Context, db database.DBTxConn, version int64) (*database.GetMigrationResult, error) {
	var result database.GetMigrationResult
	err := db.QueryRowContext(ctx, `SELECT tstamp, is_applied FROM `+dsqlVersionTable+` WHERE version_id = $1`, version).
		Scan(&result.Timestamp, &result.IsApplied)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: %d", database.ErrVersionNotFound, version)
	}
	if err != nil {
		return nil, err
	}
	return &result, nil
}

func (dsqlStore) GetLatestVersion(ctx context.Context, db database.DBTxConn) (int64, error) {
	var version sql.NullInt64
	if err := db.QueryRowContext(ctx, `SELECT max(version_id) FROM `+dsqlVersionTable).Scan(&version); err != nil {
		return 0, err
	}
	if !version.Valid {
		return 0, database.ErrVersionNotFound
	}
	return version.Int64, nil
}

func (dsqlStore) ListMigrations(ctx context.Context, db database.DBTxConn) ([]*database.ListMigrationsResult, error) {
	rows, err := db.QueryContext(ctx, `SELECT version_id, is_applied FROM `+dsqlVersionTable+`
		ORDER BY tstamp DESC, version_id DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var results []*database.ListMigrationsResult
	for rows.Next() {
		var result database.ListMigrationsResult
		if err := rows.Scan(&result.Version, &result.IsApplied); err != nil {
			return nil, err
		}
		results = append(results, &result)
	}
	return results, rows.Err()
}

var concurrentIndex = regexp.MustCompile(`(?i)CREATE(\s+UNIQUE)?\s+INDEX\s+CONCURRENTLY`)

// dsqlSQL adapts a migration written for both databases to DSQL: no
// transaction around the file (DSQL allows one DDL statement per
// transaction, and none next to the version insert), and an index built
// CONCURRENTLY on Postgres is built ASYNC on DSQL.
func dsqlSQL(source []byte) []byte {
	adapted := concurrentIndex.ReplaceAll(source, []byte("CREATE${1} INDEX ASYNC"))
	if !bytes.Contains(adapted, []byte("+goose NO TRANSACTION")) {
		adapted = append([]byte("-- +goose NO TRANSACTION\n"), adapted...)
	}
	return adapted
}

// dsqlFS serves the migrations with dsqlSQL applied to every .sql file.
type dsqlFS struct{ fs.FS }

func (f dsqlFS) Open(name string) (fs.File, error) {
	file, err := f.FS.Open(name)
	if err != nil || path.Ext(name) != ".sql" {
		return file, err
	}
	defer file.Close()
	source, err := io.ReadAll(file)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	return &memFile{Reader: bytes.NewReader(dsqlSQL(source)), info: info}, nil
}

type memFile struct {
	*bytes.Reader
	info fs.FileInfo
}

func (m *memFile) Stat() (fs.FileInfo, error) { return m.info, nil }
func (m *memFile) Close() error               { return nil }

// sqlMigrationVersions lists the versions of the SQL migrations in fsys.
func sqlMigrationVersions(fsys fs.FS) ([]int64, error) {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, err
	}
	var versions []int64
	for _, entry := range entries {
		if path.Ext(entry.Name()) != ".sql" {
			continue
		}
		prefix, _, ok := strings.Cut(entry.Name(), "_")
		if !ok {
			continue
		}
		version, err := strconv.ParseInt(prefix, 10, 64)
		if err != nil {
			continue
		}
		versions = append(versions, version)
	}
	sort.Slice(versions, func(i, j int) bool { return versions[i] < versions[j] })
	return versions, nil
}

// runDSQLMigrations brings a DSQL cluster's schema up to date: the baseline
// on a fresh cluster, then goose for everything else.
func runDSQLMigrations(ctx context.Context, dbURL string) error {
	db, err := dbconn.OpenStdDB(ctx, dbURL)
	if err != nil {
		return fmt.Errorf("opening the migration connection: %w", err)
	}
	defer db.Close()
	migrationsFS, err := fs.Sub(embedMigrations, "migrations")
	if err != nil {
		return err
	}

	store := dsqlStore{}
	if err := store.CreateVersionTable(ctx, db); err != nil {
		return fmt.Errorf("creating the version table: %w", err)
	}
	latest, err := store.GetLatestVersion(ctx, db)
	fresh := errors.Is(err, database.ErrVersionNotFound) || (err == nil && latest == 0)
	if err != nil && !errors.Is(err, database.ErrVersionNotFound) {
		return fmt.Errorf("reading the schema version: %w", err)
	}
	if err := store.Insert(ctx, db, database.InsertRequest{Version: 0}); err != nil {
		return fmt.Errorf("recording version 0: %w", err)
	}

	if fresh {
		if err := applyDSQLBaseline(ctx, db, store, migrationsFS); err != nil {
			return err
		}
	}

	provider, err := goose.NewProvider(goose.DialectCustom, db, dsqlFS{migrationsFS},
		goose.WithStore(store),
		goose.WithAllowOutofOrder(true),
	)
	if err != nil {
		return fmt.Errorf("preparing the migrations: %w", err)
	}
	results, err := provider.Up(ctx)
	for _, result := range results {
		log.Printf("OK   %s (%s)", path.Base(result.Source.Path), result.Duration.Round(time.Microsecond))
	}
	return err
}

func applyDSQLBaseline(ctx context.Context, db *sql.DB, store dsqlStore, migrationsFS fs.FS) error {
	statements := baselineStatements(dsqlBaseline)
	log.Printf("🔧 [DATABASE] Fresh Aurora DSQL cluster: creating the schema as of %d (%d statements)...", DSQLBaselineVersion, len(statements))
	for i, statement := range statements {
		// One statement per transaction, which is all DSQL allows for DDL.
		// Every statement is IF NOT EXISTS, so a run cut short resumes.
		if _, err := db.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("baseline statement %d failed: %w\n%s", i+1, err, statement)
		}
	}
	versions, err := sqlMigrationVersions(migrationsFS)
	if err != nil {
		return err
	}
	for _, version := range versions {
		if version > DSQLBaselineVersion {
			break
		}
		if err := store.Insert(ctx, db, database.InsertRequest{Version: version}); err != nil {
			return fmt.Errorf("recording baseline version %d: %w", version, err)
		}
	}
	return nil
}
