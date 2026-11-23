package repository

import (
	"context"
	"os"
	"testing"
	"time"
	"xprem/internal/database"

	"github.com/google/uuid"
)

// Touches only the apps it creates, so it needs no pgtest serialization
// (which this package could not import: the migrations import it).

func batchedDeleteEngine(t *testing.T) *database.Engine {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}
	engine, err := database.NewPostgresEngine(context.Background(), database.Config{
		ConnStr: url, MaxConns: 4, MaxConnLifetime: time.Hour, MaxConnIdleTime: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(engine.Close)
	return engine
}

// seedApp creates an app with one branch whose updates form a control
// chain (each update is the control of the next), plus devices with
// failures. Returns the app id and branch id.
func seedApp(t *testing.T, engine *database.Engine, updates, devices int) (uuid.UUID, int64) {
	t.Helper()
	ctx := context.Background()
	appID := uuid.New()
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := engine.Pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	exec(`INSERT INTO apps (id, name) VALUES ($1, $2)`, appID, "batched-"+appID.String())
	var branchID, runtimeID int64
	if err := engine.Pool.QueryRow(ctx, `INSERT INTO branches (app_id, name) VALUES ($1, 'main') RETURNING id`, appID).Scan(&branchID); err != nil {
		t.Fatal(err)
	}
	if err := engine.Pool.QueryRow(ctx, `INSERT INTO runtime_versions (app_id, version) VALUES ($1, '1') RETURNING id`, appID).Scan(&runtimeID); err != nil {
		t.Fatal(err)
	}
	// Seeded in chunks: Aurora DSQL refuses more than 3,000 rows per
	// transaction, which is the point of the code under test.
	const chunk = 500
	// Update i+1 names update i as its control, so only the newest is a leaf.
	for from := 1; from <= updates; from += chunk {
		exec(`INSERT INTO updates (id, branch_id, runtime_version_id, update_type, commit_hash, platform, update_uuid, control_update_id)
			SELECT g, $1, $2, 0, 'abc', 'ios', gen_random_uuid(), CASE WHEN g > 1 THEN g - 1 END
			FROM generate_series($3::int, $4::int) g`, branchID, runtimeID, from, min(from+chunk-1, updates))
	}
	for from := 1; from <= devices; from += chunk {
		n := min(chunk, devices-from+1)
		exec(`INSERT INTO device_identity (app_id, eas_client_id) SELECT $1, gen_random_uuid() FROM generate_series(1, $2::int)`, appID, n)
	}
	// Two failures and two outbox events per device, a chunk of devices at a time.
	for {
		var inserted int64
		tag, err := engine.Pool.Exec(ctx, `INSERT INTO device_update_failures (app_id, eas_client_id, update_id, failure_type)
			SELECT d.app_id, d.eas_client_id, gen_random_uuid(), k.kind
			FROM (SELECT app_id, eas_client_id FROM device_identity di
			      WHERE di.app_id = $1 AND NOT EXISTS (
			          SELECT 1 FROM device_update_failures f WHERE f.app_id = di.app_id AND f.eas_client_id = di.eas_client_id)
			      LIMIT $2::int) d,
			     (VALUES ('update_issue'), ('runtime_issue')) k(kind)`, appID, chunk)
		if err != nil {
			t.Fatal(err)
		}
		if inserted = tag.RowsAffected(); inserted == 0 {
			break
		}
	}
	for {
		tag, err := engine.Pool.Exec(ctx, `INSERT INTO device_health_outbox (event_type, app_id, eas_client_id, update_id)
			SELECT 'failure', f.app_id, f.eas_client_id, f.update_id FROM device_update_failures f
			WHERE f.app_id = $1 AND NOT EXISTS (
			    SELECT 1 FROM device_health_outbox o WHERE o.app_id = f.app_id AND o.update_id = f.update_id)
			LIMIT $2::int`, appID, 2*chunk)
		if err != nil {
			t.Fatal(err)
		}
		if tag.RowsAffected() == 0 {
			break
		}
	}
	return appID, branchID
}

func countRows(t *testing.T, engine *database.Engine, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := engine.Pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestDrainAppEmptiesEverythingUnderIt(t *testing.T) {
	engine := batchedDeleteEngine(t)
	appID, branchID := seedApp(t, engine, 450, 2500)
	other, _ := seedApp(t, engine, 3, 3)
	t.Cleanup(func() {
		repo := NewPostgresAppRepository(engine)
		_ = repo.DeleteAppByID(context.Background(), other.String())
	})

	if err := drainApp(context.Background(), engine, ToPgUUID(appID.String())); err != nil {
		t.Fatal(err)
	}
	for table, sql := range map[string]string{
		"devices":  `SELECT count(*) FROM device_identity WHERE app_id = $1`,
		"failures": `SELECT count(*) FROM device_update_failures WHERE app_id = $1`,
		"outbox":   `SELECT count(*) FROM device_health_outbox WHERE app_id = $1`,
	} {
		if n := countRows(t, engine, sql, appID); n != 0 {
			t.Errorf("%s left: %d", table, n)
		}
	}
	if n := countRows(t, engine, `SELECT count(*) FROM updates WHERE branch_id = $1`, branchID); n != 0 {
		t.Errorf("updates left: %d", n)
	}
	// The app row itself is the final DELETE's to remove.
	if err := NewPostgresAppRepository(engine).DeleteAppByID(context.Background(), appID.String()); err != nil {
		t.Fatal(err)
	}
	// Nothing of the other app was touched.
	if n := countRows(t, engine, `SELECT count(*) FROM device_identity WHERE app_id = $1`, other); n != 3 {
		t.Errorf("other app lost devices: %d left", n)
	}
}

// TestDeleteLargeApp deletes an app whose cascade far exceeds 3,000 rows
// through the repository: one statement on Postgres, the batched fallback on
// Aurora DSQL.
func TestDeleteLargeApp(t *testing.T) {
	engine := batchedDeleteEngine(t)
	appID, _ := seedApp(t, engine, 300, 1500)
	repo := NewPostgresAppRepository(engine)
	if err := repo.DeleteAppByID(context.Background(), appID.String()); err != nil {
		t.Fatalf("deleting a large app: %v", err)
	}
	if n := countRows(t, engine, `SELECT count(*) FROM apps WHERE id = $1`, appID); n != 0 {
		t.Fatal("app still there")
	}
	if n := countRows(t, engine, `SELECT count(*) FROM device_identity WHERE app_id = $1`, appID); n != 0 {
		t.Fatalf("%d devices left", n)
	}
	t.Logf("deleted on DSQL=%v", engine.DSQL)
}
