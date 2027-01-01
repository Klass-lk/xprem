// Copyright (c) 2026 Axel Marciano (Mercure Technologies). All rights reserved.
// This file is governed by the Mercure Technologies Enterprise Edition License
// (see ee/LICENSE); it is NOT covered by the MIT license of this repository.

package identity

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"
	"xprem/internal/database"

	"github.com/google/uuid"
)

// TestDeviceLifecycleOutbox walks one device through the write paths that
// used to fire triggers and checks the outbox events each step enqueues. It
// runs against TEST_DATABASE_URL, Postgres or Aurora DSQL.
func TestDeviceLifecycleOutbox(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}
	ctx := context.Background()
	engine, err := database.NewPostgresEngine(ctx, database.Config{
		ConnStr: url, MaxConns: 4, MaxConnLifetime: time.Hour, MaxConnIdleTime: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := engine.Pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}

	appID, device := uuid.New(), uuid.New()
	u1, u2 := uuid.New(), uuid.New()
	exec(`INSERT INTO apps (id, name) VALUES ($1, $2)`, appID, "outbox-"+appID.String())
	defer func() { _, _ = engine.Pool.Exec(context.Background(), `DELETE FROM apps WHERE id = $1`, appID) }()
	var branchID, runtimeID int64
	if err := engine.Pool.QueryRow(ctx, `INSERT INTO branches (app_id, name) VALUES ($1, 'main') RETURNING id`, appID).Scan(&branchID); err != nil {
		t.Fatal(err)
	}
	if err := engine.Pool.QueryRow(ctx, `INSERT INTO runtime_versions (app_id, version) VALUES ($1, '1') RETURNING id`, appID).Scan(&runtimeID); err != nil {
		t.Fatal(err)
	}
	for i, u := range []uuid.UUID{u1, u2} {
		exec(`INSERT INTO updates (id, branch_id, runtime_version_id, update_type, commit_hash, platform, update_uuid, checked_at)
			VALUES ($1, $2, $3, 0, 'abc', 'ios', $4, now())`, i+1, branchID, runtimeID, u)
	}

	repo := NewPostgresIdentityRepository(engine)
	app, dev := appID.String(), device.String()
	name := map[uuid.UUID]string{u1: "u1", u2: "u2"}

	// events returns the step's events as sorted "type update [previous] [failure type]"
	// strings, then empties the outbox for the next step.
	events := func() []string {
		t.Helper()
		rows, err := engine.Pool.Query(ctx, `SELECT event_type, update_id, previous_update_id, COALESCE(failure_type, '')
			FROM device_health_outbox WHERE app_id = $1`, appID)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var kind, failureType string
			var update uuid.UUID
			var previous *uuid.UUID
			if err := rows.Scan(&kind, &update, &previous, &failureType); err != nil {
				t.Fatal(err)
			}
			event := kind + " " + name[update]
			if previous != nil {
				event += " from " + name[*previous]
			}
			if failureType != "" {
				event += " " + failureType
			}
			out = append(out, event)
		}
		sort.Strings(out)
		exec(`DELETE FROM device_health_outbox WHERE app_id = $1`, appID)
		return out
	}
	expect := func(step string, want ...string) {
		t.Helper()
		got := events()
		if strings.Join(got, "; ") != strings.Join(want, "; ") {
			t.Errorf("%s: events %q, want %q", step, got, want)
		}
	}
	checkIn := func(update uuid.UUID) {
		t.Helper()
		err := repo.TouchDevice(ctx, app, dev, nil, &CurrentUpdate{ID: update.String(), ObservedAt: time.Now()}, DeviceInfo{Model: "iPhone"})
		if err != nil {
			t.Fatalf("check-in on %s: %v", name[update], err)
		}
	}

	checkIn(u1)
	expect("first check-in", "first_seen u1")

	checkIn(u1)
	expect("seen again")

	if err := repo.RecordUpdateFailures(ctx, app, dev, []string{u2.String()}, "launch failed", FailureTypeUpdate); err != nil {
		t.Fatal(err)
	}
	expect("manifest failure", "failure u2 update_issue")

	time.Sleep(10 * time.Millisecond)
	checkIn(u2)
	expect("moved onto the failed update, which launched after all", "recovered u2 update_issue", "switched u2 from u1")

	if err := repo.RecordRuntimeFailure(ctx, app, dev, u2.String(), "js crash", time.Now()); err != nil {
		t.Fatalf("runtime failure: %v", err)
	}
	expect("runtime crash", "failure u2 runtime_issue")

	if err := repo.ResolveRuntimeFailure(ctx, app, dev, u2.String(), time.Now().Add(time.Second)); err != nil {
		t.Fatalf("runtime recovery: %v", err)
	}
	expect("successful startup", "recovered u2 runtime_issue")

	if err := repo.RecordRuntimeFailure(ctx, app, dev, u2.String(), "js crash again", time.Now().Add(2*time.Second)); err != nil {
		t.Fatalf("runtime failure: %v", err)
	}
	expect("crash after recovery reopens", "failure u2 runtime_issue")

	var state string
	if err := engine.Pool.QueryRow(ctx, `SELECT COALESCE(current_update_id::text, '') FROM device_identity
		WHERE app_id = $1 AND eas_client_id = $2`, appID, device).Scan(&state); err != nil {
		t.Fatal(err)
	}
	if state != u2.String() {
		t.Errorf("device on %s, want u2", state)
	}
	fmt.Fprintln(os.Stderr, "device lifecycle verified")
}
