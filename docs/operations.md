# Operations Guide (High-Throughput Environments)

[한국어](operations.ko.md)

## 1. Cleanup Tuning (`batchSize` & `interval`)

`pgidem` deletes expired keys in batches to avoid long-held locks and WAL spikes.

- **Recommended starting point**:
  - `batchSize`: `500` – `2,000`
  - `interval`: `1m` – `5m`
- **Multi-instance deployments**: Use `Store.RunCleanupWithJitter` (or stagger cron schedules) so instances do not run `Cleanup` simultaneously.

## 2. Autovacuum & Bloat Management

Every idempotent request performs `INSERT` → `UPDATE` (save response) → `DELETE` (cleanup), which generates dead tuples quickly.

For high-traffic tables, tune per-table `autovacuum` settings so vacuum runs more frequently:

```sql
ALTER TABLE pgidem_keys SET (
  autovacuum_vacuum_scale_factor = 0.02,
  autovacuum_analyze_scale_factor = 0.02,
  autovacuum_vacuum_cost_limit = 1000
);
```

## 3. When to Partition

For most workloads, a single table with the `expires_at` index is sufficient. Consider `RANGE` partitioning (e.g., daily or weekly by `created_at`) only when:

- Daily volume reaches **millions of rows**, or
- `DELETE`-based cleanup cannot keep up with incoming writes and `autovacuum` falls behind.

With time-based partitioning, expired data can be reclaimed instantly via `DROP TABLE` on old partitions instead of `DELETE`.
