// Copyright (c) 2026 Axel Marciano (Mercure Technologies). All rights reserved.
// This file is governed by the Mercure Technologies Enterprise Edition License
// (see ee/LICENSE); it is NOT covered by the MIT license of this repository.

package identity

import (
	"testing"
	"time"
	"xprem/internal/database/postgres/pgdb"

	"github.com/jackc/pgx/v5/pgtype"
)

func uuidOf(b byte) pgtype.UUID {
	return pgtype.UUID{Bytes: [16]byte{b}, Valid: true}
}

func ts(minute int) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: time.Date(2026, 11, 23, 12, minute, 0, 0, time.UTC), Valid: true}
}

func TestDeviceUpdateEvent(t *testing.T) {
	cases := []struct {
		name          string
		before, after deviceUpdateState
		wantType      string // "" = no event
		wantPrevious  pgtype.UUID
		wantOccurred  pgtype.Timestamptz
	}{
		{
			name:         "inserted with an update",
			after:        deviceUpdateState{exists: true, current: uuidOf(1), arrivedAt: ts(5), lastSeen: ts(6)},
			wantType:     outboxFirstSeen,
			wantOccurred: ts(5),
		},
		{
			name:  "inserted without an update",
			after: deviceUpdateState{exists: true, lastSeen: ts(6)},
		},
		{
			name:         "arrival unknown falls back to last seen",
			after:        deviceUpdateState{exists: true, current: uuidOf(1), lastSeen: ts(6)},
			wantType:     outboxFirstSeen,
			wantOccurred: ts(6),
		},
		{
			name:         "first update on a known device",
			before:       deviceUpdateState{exists: true, lastSeen: ts(1)},
			after:        deviceUpdateState{exists: true, current: uuidOf(1), arrivedAt: ts(5), lastSeen: ts(5)},
			wantType:     outboxFirstSeen,
			wantOccurred: ts(5),
		},
		{
			name:         "switched",
			before:       deviceUpdateState{exists: true, current: uuidOf(1), arrivedAt: ts(1), lastSeen: ts(1)},
			after:        deviceUpdateState{exists: true, current: uuidOf(2), arrivedAt: ts(7), lastSeen: ts(7)},
			wantType:     outboxSwitched,
			wantPrevious: uuidOf(1),
			wantOccurred: ts(7),
		},
		{
			name:   "seen again on the same update",
			before: deviceUpdateState{exists: true, current: uuidOf(1), lastSeen: ts(1)},
			after:  deviceUpdateState{exists: true, current: uuidOf(1), lastSeen: ts(9)},
		},
		{
			name:   "update cleared",
			before: deviceUpdateState{exists: true, current: uuidOf(1)},
			after:  deviceUpdateState{exists: true},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			event, ok := deviceUpdateEvent(tc.before, tc.after)
			if tc.wantType == "" {
				if ok {
					t.Fatalf("expected no event, got %+v", event)
				}
				return
			}
			if !ok {
				t.Fatalf("expected a %s event, got none", tc.wantType)
			}
			if event.EventType != tc.wantType || event.PreviousUpdateID != tc.wantPrevious || event.OccurredAt != tc.wantOccurred {
				t.Fatalf("got %+v", event)
			}
			if event.UpdateID != tc.after.current {
				t.Fatalf("event names update %v, want %v", event.UpdateID, tc.after.current)
			}
		})
	}
}

func failureRow(update byte, failureType string, firstSeen, lastSeen, resolved pgtype.Timestamptz) pgdb.SnapshotDeviceUpdateFailuresRow {
	return pgdb.SnapshotDeviceUpdateFailuresRow{
		UpdateID: uuidOf(update), FailureType: failureType, FatalError: "boom",
		FirstSeenAt: firstSeen, LastSeenAt: lastSeen, ResolvedAt: resolved,
	}
}

func keyed(rows ...pgdb.SnapshotDeviceUpdateFailuresRow) map[failureKey]pgdb.SnapshotDeviceUpdateFailuresRow {
	out := map[failureKey]pgdb.SnapshotDeviceUpdateFailuresRow{}
	for _, row := range rows {
		out[failureKey{update: row.UpdateID.Bytes, failureType: row.FailureType}] = row
	}
	return out
}

func TestFailureEvents(t *testing.T) {
	none := pgtype.Timestamptz{}
	open := failureRow(1, "update_issue", ts(1), ts(2), none)
	resolved := failureRow(1, "update_issue", ts(1), ts(2), ts(4))
	reopened := failureRow(1, "update_issue", ts(1), ts(6), none)
	repeated := failureRow(1, "update_issue", ts(1), ts(8), none)
	otherKind := failureRow(1, "runtime_issue", ts(3), ts(3), none)

	t.Run("new failure", func(t *testing.T) {
		events := failureEvents(keyed(), keyed(open))
		if len(events) != 1 || events[0].EventType != outboxFailure || events[0].OccurredAt != ts(1) || *events[0].FailureType != "update_issue" || events[0].FatalError != "boom" {
			t.Fatalf("got %+v", events)
		}
	})
	t.Run("same update, other kind is its own failure", func(t *testing.T) {
		events := failureEvents(keyed(open), keyed(open, otherKind))
		if len(events) != 1 || events[0].EventType != outboxFailure || *events[0].FailureType != "runtime_issue" {
			t.Fatalf("got %+v", events)
		}
	})
	t.Run("resolved", func(t *testing.T) {
		events := failureEvents(keyed(open), keyed(resolved))
		if len(events) != 1 || events[0].EventType != outboxRecovered || events[0].OccurredAt != ts(4) {
			t.Fatalf("got %+v", events)
		}
	})
	t.Run("reopened", func(t *testing.T) {
		events := failureEvents(keyed(resolved), keyed(reopened))
		if len(events) != 1 || events[0].EventType != outboxFailure || events[0].OccurredAt != ts(6) {
			t.Fatalf("got %+v", events)
		}
	})
	t.Run("repeat report changes nothing", func(t *testing.T) {
		if events := failureEvents(keyed(open), keyed(repeated)); len(events) != 0 {
			t.Fatalf("got %+v", events)
		}
	})
}
