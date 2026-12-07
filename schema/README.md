# Schema Migrations & Rollback Guide

[한국어](README.ko.md)

## Files

| File | Purpose |
| :--- | :--- |
| `001_init.sql` | Initial table and expiration index creation |
| `002_add_headers.sql` | Adds `headers jsonb` column for `Response.Headers` persistence |
| `002_add_headers.down.sql` | Drops `headers` column (rollback) |

`001_init.sql` is a template: get the statements from `schema.SQL(table)`
(or `schema.DistributedSQL` for Citus), which fills in the quoted table and
index names. A table created that way already has the `headers` column;
`002` is only for tables created before it existed. The `002` files name the
default table `pgidem_keys`; replace it with your table's name.

## Tables in your own schema

An application that keeps its tables in its own schema and runs its own
migrations:

1. Generates the DDL once with a schema-qualified name, such as
   `schema.SQL("app.idempotency_keys")`, and adds it to its migrations (the
   statements use `IF NOT EXISTS`, so running them at every start also works).
   The schema itself must exist.
2. Sets `pgidem.Config.Table` to the same name.
3. Calls `Store.Check` at startup. It reports a missing table, a missing
   column or unique index on `(subject, key)`, and a column of the wrong type.
   Extra columns are allowed if they are nullable or have a default.

A schema tool that compares the database with its own model (an ORM's
auto-migration, for example) must leave this table alone: keep it out of the
model and make sure the tool does not drop tables it does not know.

If the application had an idempotency table of its own, create the pgidem
table under a new name instead of altering the old one. Keys stored in the old
table are not seen by pgidem, so a retry of such a key that arrives after the
switch runs again. To avoid that, have the application look a key up in the
old table before calling `Do` until the old keys have expired (one TTL), or
switch during a quiet period. Drop the old table afterwards.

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
