-- The device health outbox is written by the application in the transaction
-- that changes the device (ee/identity/outbox.go): a snapshot of the rows
-- before and after the change says which events the change produced.

-- name: SnapshotDeviceUpdateState :one
SELECT current_update_id, current_update_arrived_at, last_seen_at
FROM device_identity
WHERE app_id = $1 AND eas_client_id = $2
FOR UPDATE;

-- name: SnapshotDeviceUpdateFailures :many
SELECT update_id, failure_type, fatal_error, first_seen_at, last_seen_at, resolved_at
FROM device_update_failures
WHERE app_id = $1 AND eas_client_id = $2
FOR UPDATE;

-- name: InsertDeviceHealthOutboxEvent :exec
INSERT INTO device_health_outbox (
    event_type, app_id, eas_client_id, update_id, previous_update_id,
    failure_type, fatal_error, occurred_at
) VALUES (
    sqlc.arg(event_type), sqlc.arg(app_id), sqlc.arg(eas_client_id), sqlc.arg(update_id),
    sqlc.narg(previous_update_id), sqlc.narg(failure_type), sqlc.arg(fatal_error),
    sqlc.arg(occurred_at)
);
