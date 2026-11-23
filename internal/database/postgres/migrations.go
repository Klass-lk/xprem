package postgres

import (
	"context"
	"embed"
	"log"
	"xprem/internal/database/dbconn"
	_ "xprem/internal/database/postgres/migrations"

	"github.com/pressly/goose/v3"
)

//go:embed migrations/*
var embedMigrations embed.FS

// AcquireMigrationLock serializes migrators racing on the same lease:
// parallel test packages sharing one TEST_DATABASE_URL, or multiple server
// replicas booting simultaneously — the first applies, the rest wait then
// no-op. It exits the process when the lease cannot be taken; use
// AcquireLease to handle the error instead.
func AcquireMigrationLock(dbURL string, lease string) func() {
	release, err := AcquireLease(context.Background(), dbURL, lease)
	if err != nil {
		log.Fatalf("❌ [DATABASE] %v", err)
	}
	return release
}

func RunDBMigrations(dbURL string) {
	if dbconn.IsDSQL(dbURL) {
		log.Println("🔧 [DATABASE] Checking and running Aurora DSQL schema migrations...")
		release := AcquireMigrationLock(dbURL, MigrationLease)
		defer release()
		if err := runDSQLMigrations(context.Background(), dbURL); err != nil {
			log.Fatalf("🚨 [DATABASE] Aurora DSQL migration execution failed: %v", err)
		}
		log.Println("🎉 [DATABASE] Aurora DSQL schema up to date!")
		return
	}

	db, err := dbconn.OpenStdDB(context.Background(), dbURL)
	if err != nil {
		log.Fatalf("❌ [DATABASE] Failed to open SQL connection for schema migrations: %v", err)
	}
	defer db.Close()

	goose.SetBaseFS(embedMigrations)

	if err := goose.SetDialect("postgres"); err != nil {
		log.Fatalf("❌ [DATABASE] Failed to set goose dialect: %v", err)
	}

	log.Println("🔧 [DATABASE] Checking and running PostgreSQL schema migrations...")

	release := AcquireMigrationLock(dbURL, MigrationLease)
	defer release()

	// WithAllowMissing applies migrations whose version is lower than the one already
	// recorded in the database. Parallel PRs get merged out of timestamp order, so a
	// deployment can pick up a migration that predates one it already ran. Migrations
	// here are independent of each other, so applying them out of order is safe.
	if err := goose.Up(db, "migrations", goose.WithAllowMissing()); err != nil {
		log.Fatalf("🚨 [DATABASE] PostgreSQL migration execution failed: %v", err)
	}

	log.Println("🎉 [DATABASE] PostgreSQL schema up to date!")
}
