-- Deletes that can reach any number of rows, split into batches. Aurora
-- DSQL refuses a transaction that modifies more than 3,000 rows, cascades
-- included, so each statement takes at most a batch and the caller loops
-- until a batch comes back short (database.DrainBatches).

-- name: DrainAppHealthOutbox :execrows
DELETE FROM device_health_outbox
WHERE id IN (SELECT t.id FROM device_health_outbox t WHERE t.app_id = $1 LIMIT sqlc.arg(batch));

-- name: DrainAppDeviceFailures :execrows
DELETE FROM device_update_failures
WHERE (app_id, eas_client_id, update_id, failure_type) IN (
    SELECT t.app_id, t.eas_client_id, t.update_id, t.failure_type FROM device_update_failures t
    WHERE t.app_id = $1 LIMIT sqlc.arg(batch));

-- name: DrainAppDeviceRuntimeState :execrows
DELETE FROM device_update_runtime_state
WHERE (app_id, eas_client_id, update_id) IN (
    SELECT t.app_id, t.eas_client_id, t.update_id FROM device_update_runtime_state t
    WHERE t.app_id = $1 LIMIT sqlc.arg(batch));

-- name: DrainAppDevices :execrows
DELETE FROM device_identity
WHERE (app_id, eas_client_id) IN (
    SELECT t.app_id, t.eas_client_id FROM device_identity t
    WHERE t.app_id = $1 LIMIT sqlc.arg(batch));

-- name: DrainAppIdentityValueStats :execrows
DELETE FROM identity_value_stats
WHERE (app_id, key, value) IN (
    SELECT t.app_id, t.key, t.value FROM identity_value_stats t
    WHERE t.app_id = $1 LIMIT sqlc.arg(batch));

-- name: DrainIdentityValueStatsForKey :execrows
DELETE FROM identity_value_stats
WHERE (app_id, key, value) IN (
    SELECT t.app_id, t.key, t.value FROM identity_value_stats t
    WHERE t.app_id = $1 AND t.key = $2 LIMIT sqlc.arg(batch));

-- name: DrainAppBlobs :execrows
DELETE FROM blobs
WHERE (app_id, hash) IN (
    SELECT t.app_id, t.hash FROM blobs t WHERE t.app_id = $1 LIMIT sqlc.arg(batch));

-- An update can be the control of a rollout on another update of its branch
-- (fk_updates_control, NO ACTION), so a batch only takes updates nothing
-- points at; the next batch then finds the ones they pointed at free.
-- bundle_patches and sourcemap_indexes cascade from each update, so the
-- batch is sized for them too.
-- name: DrainBranchUpdates :execrows
DELETE FROM updates
WHERE (branch_id, id) IN (
    SELECT u.branch_id, u.id FROM updates u
    WHERE u.branch_id = $1
      AND NOT EXISTS (
          SELECT 1 FROM updates r
          WHERE r.branch_id = u.branch_id AND r.control_update_id = u.id
      )
    LIMIT sqlc.arg(batch));

-- name: ListBranchIDsByApp :many
SELECT id FROM branches WHERE app_id = $1;

-- name: GetBranchIDForDelete :one
SELECT id, protected FROM branches WHERE app_id = $1 AND name = $2;

-- name: DrainHealthOutbox :execrows
DELETE FROM device_health_outbox
WHERE id IN (SELECT t.id FROM device_health_outbox t LIMIT sqlc.arg(batch));
