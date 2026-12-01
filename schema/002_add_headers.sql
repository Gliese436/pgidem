-- Incremental migration: add response headers column to an existing pgidem_keys table.
-- Safe to run online in PostgreSQL 11+ (metadata-only operation, no table rewrite).
ALTER TABLE pgidem_keys ADD COLUMN IF NOT EXISTS headers jsonb;
