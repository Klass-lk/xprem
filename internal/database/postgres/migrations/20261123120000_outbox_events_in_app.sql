-- +goose Up

-- The device health outbox is now written by the application, in the same
-- transaction as the state change it records (ee/identity/outbox.go), instead
-- of by row triggers. Aurora DSQL has no triggers, and keeping them on
-- Postgres while the application also wrote the events would enqueue every
-- event twice.
--
-- server_instance's immutability guard stays: it only refuses writes the
-- application never makes, and nothing replaces it on DSQL, where the table
-- is simply never updated.

DROP TRIGGER IF EXISTS trg_device_update_state_event ON device_identity;
DROP TRIGGER IF EXISTS trg_device_update_failure_event ON device_update_failures;
DROP TRIGGER IF EXISTS trg_device_runtime_health_transition ON device_update_failures;
DROP FUNCTION IF EXISTS enqueue_device_update_state_event();
DROP FUNCTION IF EXISTS enqueue_device_update_failure_event();
DROP FUNCTION IF EXISTS enqueue_device_runtime_health_transition();

-- +goose Down

-- +goose StatementBegin
CREATE FUNCTION enqueue_device_update_state_event() RETURNS trigger AS $$
BEGIN
    IF TG_OP = 'INSERT' AND NEW.current_update_id IS NOT NULL THEN
        INSERT INTO device_health_outbox (
            event_type, app_id, eas_client_id, update_id, occurred_at
        ) VALUES (
            'first_seen', NEW.app_id, NEW.eas_client_id, NEW.current_update_id,
            COALESCE(NEW.current_update_arrived_at, NEW.last_seen_at)
        );
    ELSIF TG_OP = 'UPDATE'
       AND NEW.current_update_id IS NOT NULL
       AND NEW.current_update_id IS DISTINCT FROM OLD.current_update_id THEN
        INSERT INTO device_health_outbox (
            event_type, app_id, eas_client_id, update_id, previous_update_id, occurred_at
        ) VALUES (
            CASE WHEN OLD.current_update_id IS NULL THEN 'first_seen' ELSE 'switched' END,
            NEW.app_id,
            NEW.eas_client_id,
            NEW.current_update_id,
            OLD.current_update_id,
            COALESCE(NEW.current_update_arrived_at, NEW.last_seen_at)
        );
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER trg_device_update_state_event
AFTER INSERT OR UPDATE OF current_update_id ON device_identity
FOR EACH ROW EXECUTE FUNCTION enqueue_device_update_state_event();

-- +goose StatementBegin
CREATE FUNCTION enqueue_device_update_failure_event() RETURNS trigger AS $$
BEGIN
    INSERT INTO device_health_outbox (
        event_type, app_id, eas_client_id, update_id,
        failure_type, fatal_error, occurred_at
    ) VALUES (
        'failure', NEW.app_id, NEW.eas_client_id, NEW.update_id,
        NEW.failure_type, NEW.fatal_error, NEW.first_seen_at
    );
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER trg_device_update_failure_event
AFTER INSERT ON device_update_failures
FOR EACH ROW EXECUTE FUNCTION enqueue_device_update_failure_event();

-- +goose StatementBegin
CREATE FUNCTION enqueue_device_runtime_health_transition() RETURNS trigger AS $$
BEGIN
    IF OLD.resolved_at IS NULL AND NEW.resolved_at IS NOT NULL THEN
        INSERT INTO device_health_outbox (
            event_type, app_id, eas_client_id, update_id,
            failure_type, fatal_error, occurred_at
        ) VALUES (
            'recovered', NEW.app_id, NEW.eas_client_id, NEW.update_id,
            NEW.failure_type, NEW.fatal_error, NEW.resolved_at
        );
    ELSIF OLD.resolved_at IS NOT NULL AND NEW.resolved_at IS NULL THEN
        INSERT INTO device_health_outbox (
            event_type, app_id, eas_client_id, update_id,
            failure_type, fatal_error, occurred_at
        ) VALUES (
            'failure', NEW.app_id, NEW.eas_client_id, NEW.update_id,
            NEW.failure_type, NEW.fatal_error, NEW.last_seen_at
        );
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER trg_device_runtime_health_transition
AFTER UPDATE OF resolved_at ON device_update_failures
FOR EACH ROW EXECUTE FUNCTION enqueue_device_runtime_health_transition();
