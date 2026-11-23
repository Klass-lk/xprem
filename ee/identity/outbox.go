// Copyright (c) 2026 Axel Marciano (Mercure Technologies). All rights reserved.
// This file is governed by the Mercure Technologies Enterprise Edition License
// (see ee/LICENSE); it is NOT covered by the MIT license of this repository.

package identity

import (
	"context"
	"errors"
	"fmt"
	"xprem/internal/database"
	"xprem/internal/database/postgres/pgdb"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// The device health outbox records every change of a device's current update
// and every opening and closing of a failure, for ClickHouse to replay as
// history. Row triggers used to write it; Aurora DSQL has none, so the
// application writes it in the transaction that makes the change, by
// comparing the device's rows before and after. The events are exactly the
// ones the triggers emitted (migration 20261123120000 keeps their source in
// its Down):
//
//   - a device row inserted with a current update: first_seen
//   - a device's current update changed to another non-NULL one: switched,
//     or first_seen when it had none
//   - a failure row inserted: failure
//   - a failure's resolved_at set: recovered; cleared: failure
//
// The comparison runs at REPEATABLE READ (Engine.WithSnapshotTx), so two
// concurrent check-ins of one device cannot both diff against the same
// "before": the second fails with a serialization failure and is retried
// against the first one's result, on Postgres and DSQL alike.

const (
	outboxFirstSeen = "first_seen"
	outboxSwitched  = "switched"
	outboxFailure   = "failure"
	outboxRecovered = "recovered"
)

// deviceUpdateState is the part of device_identity the outbox reacts to;
// exists is false when the device has no row.
type deviceUpdateState struct {
	exists    bool
	current   pgtype.UUID
	arrivedAt pgtype.Timestamptz
	lastSeen  pgtype.Timestamptz
}

type failureKey struct {
	update      [16]byte
	failureType string
}

type outboxTracking struct {
	device   bool
	failures bool
}

// withDeviceOutbox runs fn in a snapshot transaction and enqueues the outbox
// events its writes to one device's rows produced. track names which rows fn
// may change; the rest are not read.
func withDeviceOutbox(
	ctx context.Context,
	engine *database.Engine,
	appID, easClientID pgtype.UUID,
	track outboxTracking,
	fn func(q *pgdb.Queries) error,
) error {
	return engine.WithSnapshotTx(ctx, func(q *pgdb.Queries) error {
		return diffDeviceOutbox(ctx, q, appID, easClientID, track, func() error { return fn(q) })
	})
}

// diffDeviceOutbox snapshots, runs write, snapshots again and enqueues the
// difference, inside the caller's transaction.
func diffDeviceOutbox(
	ctx context.Context,
	q *pgdb.Queries,
	appID, easClientID pgtype.UUID,
	track outboxTracking,
	write func() error,
) error {
	var deviceBefore deviceUpdateState
	var failuresBefore map[failureKey]pgdb.SnapshotDeviceUpdateFailuresRow
	var err error
	if track.device {
		if deviceBefore, err = snapshotDevice(ctx, q, appID, easClientID); err != nil {
			return err
		}
	}
	if track.failures {
		if failuresBefore, err = snapshotFailures(ctx, q, appID, easClientID); err != nil {
			return err
		}
	}

	if err := write(); err != nil {
		return err
	}

	var events []pgdb.InsertDeviceHealthOutboxEventParams
	if track.device {
		deviceAfter, err := snapshotDevice(ctx, q, appID, easClientID)
		if err != nil {
			return err
		}
		if event, ok := deviceUpdateEvent(deviceBefore, deviceAfter); ok {
			events = append(events, event)
		}
	}
	if track.failures {
		failuresAfter, err := snapshotFailures(ctx, q, appID, easClientID)
		if err != nil {
			return err
		}
		events = append(events, failureEvents(failuresBefore, failuresAfter)...)
	}
	for _, event := range events {
		event.AppID = appID
		event.EasClientID = easClientID
		if err := q.InsertDeviceHealthOutboxEvent(ctx, event); err != nil {
			return fmt.Errorf("enqueueing device health event: %w", err)
		}
	}
	return nil
}

func snapshotDevice(ctx context.Context, q *pgdb.Queries, appID, easClientID pgtype.UUID) (deviceUpdateState, error) {
	row, err := q.SnapshotDeviceUpdateState(ctx, pgdb.SnapshotDeviceUpdateStateParams{AppID: appID, EasClientID: easClientID})
	if errors.Is(err, pgx.ErrNoRows) {
		return deviceUpdateState{}, nil
	}
	if err != nil {
		return deviceUpdateState{}, fmt.Errorf("reading device update state: %w", err)
	}
	return deviceUpdateState{
		exists:    true,
		current:   row.CurrentUpdateID,
		arrivedAt: row.CurrentUpdateArrivedAt,
		lastSeen:  row.LastSeenAt,
	}, nil
}

func snapshotFailures(ctx context.Context, q *pgdb.Queries, appID, easClientID pgtype.UUID) (map[failureKey]pgdb.SnapshotDeviceUpdateFailuresRow, error) {
	rows, err := q.SnapshotDeviceUpdateFailures(ctx, pgdb.SnapshotDeviceUpdateFailuresParams{AppID: appID, EasClientID: easClientID})
	if err != nil {
		return nil, fmt.Errorf("reading device failures: %w", err)
	}
	byKey := make(map[failureKey]pgdb.SnapshotDeviceUpdateFailuresRow, len(rows))
	for _, row := range rows {
		byKey[failureKey{update: row.UpdateID.Bytes, failureType: row.FailureType}] = row
	}
	return byKey, nil
}

// deviceUpdateEvent is the event a change of the device row produced, if any.
func deviceUpdateEvent(before, after deviceUpdateState) (pgdb.InsertDeviceHealthOutboxEventParams, bool) {
	if !after.exists || !after.current.Valid {
		return pgdb.InsertDeviceHealthOutboxEventParams{}, false
	}
	occurredAt := after.arrivedAt
	if !occurredAt.Valid {
		occurredAt = after.lastSeen
	}
	event := pgdb.InsertDeviceHealthOutboxEventParams{
		EventType:  outboxFirstSeen,
		UpdateID:   after.current,
		OccurredAt: occurredAt,
	}
	if !before.exists {
		return event, true
	}
	if before.current.Valid && before.current.Bytes == after.current.Bytes {
		return pgdb.InsertDeviceHealthOutboxEventParams{}, false
	}
	if before.current.Valid {
		event.EventType = outboxSwitched
		event.PreviousUpdateID = before.current
	}
	return event, true
}

// failureEvents are the events the changes to the device's failure rows
// produced. Rows are never deleted by the paths tracked here.
func failureEvents(before, after map[failureKey]pgdb.SnapshotDeviceUpdateFailuresRow) []pgdb.InsertDeviceHealthOutboxEventParams {
	var events []pgdb.InsertDeviceHealthOutboxEventParams
	for key, now := range after {
		failureType := now.FailureType
		event := pgdb.InsertDeviceHealthOutboxEventParams{
			UpdateID:    now.UpdateID,
			FailureType: &failureType,
			FatalError:  now.FatalError,
		}
		was, existed := before[key]
		switch {
		case !existed:
			event.EventType = outboxFailure
			event.OccurredAt = now.FirstSeenAt
		case !was.ResolvedAt.Valid && now.ResolvedAt.Valid:
			event.EventType = outboxRecovered
			event.OccurredAt = now.ResolvedAt
		case was.ResolvedAt.Valid && !now.ResolvedAt.Valid:
			event.EventType = outboxFailure
			event.OccurredAt = now.LastSeenAt
		default:
			continue
		}
		events = append(events, event)
	}
	return events
}
