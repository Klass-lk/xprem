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
	// Update i+1 names update i as its control, so only the newest is a leaf.
	exec(`INSERT INTO updates (id, branch_id, runtime_version_id, update_type, commit_hash, platform, update_uuid, control_update_id)
		SELECT g, $1, $2, 0, 'abc', 'ios', gen_random_uuid(), CASE WHEN g > 1 THEN g - 1 END
		FROM generate_series(1, $3) g`, branchID, runtimeID, updates)
	exec(`INSERT INTO device_identity (app_id, eas_client_id) SELECT $1, gen_random_uuid() FROM generate_series(1, $2)`, appID, devices)
	exec(`INSERT INTO device_update_failures (app_id, eas_client_id, update_id, failure_type)
		SELECT d.app_id, d.eas_client_id, gen_random_uuid(), kind
		FROM device_identity d, (VALUES ('update_issue'), ('runtime_issue')) k(kind)
		WHERE d.app_id = $1`, appID)
	exec(`INSERT INTO device_health_outbox (event_type, app_id, eas_client_id, update_id)
		SELECT 'failure', app_id, eas_client_id, update_id FROM device_update_failures WHERE app_id = $1`, appID)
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
