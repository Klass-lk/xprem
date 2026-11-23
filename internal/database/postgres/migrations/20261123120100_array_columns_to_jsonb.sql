-- +goose Up

-- Aurora DSQL stores no array types (arrays exist only while a query runs),
-- so every array column becomes a JSON array. The application reads and
-- writes them as Go slices either way (sqlc.yaml overrides), and no query
-- applies an array operator to them.

ALTER TABLE roles
    ALTER COLUMN permissions DROP DEFAULT,
    ALTER COLUMN permissions TYPE JSONB USING to_jsonb(permissions),
    ALTER COLUMN permissions SET DEFAULT '[]'::jsonb;

ALTER TABLE user_app_grants
    ALTER COLUMN extra_permissions DROP DEFAULT,
    ALTER COLUMN extra_permissions TYPE JSONB USING to_jsonb(extra_permissions),
    ALTER COLUMN extra_permissions SET DEFAULT '[]'::jsonb;

ALTER TABLE sso_config
    ALTER COLUMN allowed_email_domains DROP DEFAULT,
    ALTER COLUMN allowed_email_domains TYPE JSONB USING to_jsonb(allowed_email_domains),
    ALTER COLUMN allowed_email_domains SET DEFAULT '[]'::jsonb,
    ALTER COLUMN allowed_groups DROP DEFAULT,
    ALTER COLUMN allowed_groups TYPE JSONB USING to_jsonb(allowed_groups),
    ALTER COLUMN allowed_groups SET DEFAULT '[]'::jsonb;

ALTER TABLE api_key_branch_rules
    ALTER COLUMN actions TYPE JSONB USING to_jsonb(actions);

ALTER TABLE oauth_clients
    ALTER COLUMN redirect_uris TYPE JSONB USING to_jsonb(redirect_uris);

-- Stored as CIDR strings ("10.0.0.0/8"); NULL still means unrestricted.
ALTER TABLE api_keys
    ALTER COLUMN allowed_ips TYPE JSONB USING to_jsonb(allowed_ips);

-- +goose Down

ALTER TABLE api_keys
    ALTER COLUMN allowed_ips TYPE CIDR[]
    USING CASE WHEN allowed_ips IS NULL OR jsonb_typeof(allowed_ips) = 'null' THEN NULL
         ELSE ARRAY(SELECT jsonb_array_elements_text(allowed_ips))::CIDR[] END;

ALTER TABLE oauth_clients
    ALTER COLUMN redirect_uris TYPE TEXT[]
    USING ARRAY(SELECT jsonb_array_elements_text(COALESCE(NULLIF(redirect_uris, 'null'::jsonb), '[]'::jsonb)));

ALTER TABLE api_key_branch_rules
    ALTER COLUMN actions TYPE TEXT[]
    USING ARRAY(SELECT jsonb_array_elements_text(COALESCE(NULLIF(actions, 'null'::jsonb), '[]'::jsonb)));

ALTER TABLE sso_config
    ALTER COLUMN allowed_email_domains DROP DEFAULT,
    ALTER COLUMN allowed_email_domains TYPE TEXT[]
    USING ARRAY(SELECT jsonb_array_elements_text(COALESCE(NULLIF(allowed_email_domains, 'null'::jsonb), '[]'::jsonb))),
    ALTER COLUMN allowed_email_domains SET DEFAULT '{}',
    ALTER COLUMN allowed_groups DROP DEFAULT,
    ALTER COLUMN allowed_groups TYPE TEXT[]
    USING ARRAY(SELECT jsonb_array_elements_text(COALESCE(NULLIF(allowed_groups, 'null'::jsonb), '[]'::jsonb))),
    ALTER COLUMN allowed_groups SET DEFAULT '{}';

ALTER TABLE user_app_grants
    ALTER COLUMN extra_permissions DROP DEFAULT,
    ALTER COLUMN extra_permissions TYPE TEXT[]
    USING ARRAY(SELECT jsonb_array_elements_text(COALESCE(NULLIF(extra_permissions, 'null'::jsonb), '[]'::jsonb))),
    ALTER COLUMN extra_permissions SET DEFAULT '{}';

ALTER TABLE roles
    ALTER COLUMN permissions DROP DEFAULT,
    ALTER COLUMN permissions TYPE TEXT[]
    USING ARRAY(SELECT jsonb_array_elements_text(COALESCE(NULLIF(permissions, 'null'::jsonb), '[]'::jsonb))),
    ALTER COLUMN permissions SET DEFAULT '{}';
