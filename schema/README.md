# Schema Migrations & Rollback Guide

[한국어](README.ko.md)

## Files

| File | Purpose |
| :--- | :--- |
| `001_init.sql` | Initial table and expiration index creation |
| `002_add_headers.sql` | Adds `headers jsonb` column for `Response.Headers` persistence |
| `002_add_headers.down.sql` | Drops `headers` column (rollback) |

## Zero-Downtime Upgrade (`001` → `002`)

1. **Apply `002_add_headers.sql` first** while the old application version is still running.
   - `ADD COLUMN IF NOT EXISTS headers jsonb` (nullable, no default) is a metadata-only operation in PostgreSQL and does not rewrite the table.
2. **Deploy the new application version** that reads/writes `headers`.

## Rollback

1. **Roll back the application** to the previous version first so no running instance queries `headers`.
2. **Run `002_add_headers.down.sql`** only if you need to revert the schema:
   ```sql
   ALTER TABLE pgidem_keys DROP COLUMN IF EXISTS headers;
   ```
   > Note: Dropping `headers` permanently discards stored response headers for existing keys.
