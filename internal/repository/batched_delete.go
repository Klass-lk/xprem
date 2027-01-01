package repository

import (
	"context"
	"fmt"
	"xprem/internal/database"
	"xprem/internal/database/postgres/pgdb"

	"github.com/jackc/pgx/v5/pgtype"
)

// Deleting an app or a branch cascades to everything under it: devices,
// failures and their outbox for an app, every update with its patches and
// source map indexes for a branch. Aurora DSQL refuses a transaction that
// modifies more than 3,000 rows, cascades included, so when the single
// DELETE is refused (database.IsRowLimitExceeded) the bulky children are
// drained in batches first and the DELETE runs again on what is left.
//
// Postgres never refuses it, so there the delete stays one atomic statement.
// On DSQL a drain interrupted halfway leaves a partly emptied app or branch,
// which the next delete attempt finishes.

// updatesBatch is smaller than database.DeleteBatch: each update cascades to
// its bundle patches (as target and as source, up to maxPatchSources each)
// and its source map indexes.
const updatesBatch int32 = 100

func drainApp(ctx context.Context, engine *database.Engine, appID pgtype.UUID) error {
	q := engine.Queries
	steps := []struct {
		name  string
		drain func(ctx context.Context, batch int32) (int64, error)
	}{
		{"health outbox", func(ctx context.Context, batch int32) (int64, error) {
			return q.DrainAppHealthOutbox(ctx, pgdb.DrainAppHealthOutboxParams{AppID: appID, Batch: batch})
		}},
		{"device failures", func(ctx context.Context, batch int32) (int64, error) {
			return q.DrainAppDeviceFailures(ctx, pgdb.DrainAppDeviceFailuresParams{AppID: appID, Batch: batch})
		}},
		{"device runtime state", func(ctx context.Context, batch int32) (int64, error) {
			return q.DrainAppDeviceRuntimeState(ctx, pgdb.DrainAppDeviceRuntimeStateParams{AppID: appID, Batch: batch})
		}},
		{"devices", func(ctx context.Context, batch int32) (int64, error) {
			return q.DrainAppDevices(ctx, pgdb.DrainAppDevicesParams{AppID: appID, Batch: batch})
		}},
		{"identity value stats", func(ctx context.Context, batch int32) (int64, error) {
			return q.DrainAppIdentityValueStats(ctx, pgdb.DrainAppIdentityValueStatsParams{AppID: appID, Batch: batch})
		}},
		{"blobs", func(ctx context.Context, batch int32) (int64, error) {
			return q.DrainAppBlobs(ctx, pgdb.DrainAppBlobsParams{AppID: appID, Batch: batch})
		}},
	}
	for _, step := range steps {
		if _, err := database.DrainBatches(ctx, database.DeleteBatch, step.drain); err != nil {
			return fmt.Errorf("deleting the app's %s: %w", step.name, err)
		}
	}
	branchIDs, err := q.ListBranchIDsByApp(ctx, appID)
	if err != nil {
		return fmt.Errorf("listing the app's branches: %w", err)
	}
	for _, branchID := range branchIDs {
		if err := drainBranchUpdates(ctx, engine, branchID); err != nil {
			return err
		}
	}
	return nil
}

// drainBranchUpdates runs until a batch deletes nothing, not until one comes
// back short: a batch only takes updates no other update names as its
// control, so a chain of controls frees one update per batch, and a short
// batch does not mean the branch is empty.
func drainBranchUpdates(ctx context.Context, engine *database.Engine, branchID int64) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var deleted int64
		err := database.RetryOnConflict(ctx, func() error {
			var err error
			deleted, err = engine.Queries.DrainBranchUpdates(ctx, pgdb.DrainBranchUpdatesParams{BranchID: branchID, Batch: updatesBatch})
			return err
		})
		if err != nil {
			return fmt.Errorf("deleting the branch's updates: %w", err)
		}
		if deleted == 0 {
			return nil
		}
	}
}
