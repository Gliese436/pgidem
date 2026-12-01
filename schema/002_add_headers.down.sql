-- Rollback for 002_add_headers.sql.
-- Ensure all application instances have been rolled back to a version that does not
-- reference the `headers` column before running this statement.
ALTER TABLE pgidem_keys DROP COLUMN IF EXISTS headers;
