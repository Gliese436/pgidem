# Duplicate-request scenarios

[한국어](scenarios.ko.md) · [Design](design.md)

The situations in which one request can reach the server more than once, what
pgidem does in each, and the tests that check it. Test comments refer to
these numbers ("Scenario 11").

Unless marked *unit*, the tests are integration tests in `test/integration`
and run on a regular table and on a Citus distributed table (see
[design](design.md#citus)).

| # | Situation | Expected behavior | Tests |
|---|---|---|---|
| 1 | The request committed, but the response was lost on the way (dropped connection, client timeout), and the client retries. | The retry replays the stored response, including an empty body. | `TestReplayAfterCommit`, `TestEmptyBodyReplays` |
| 2 | The user presses the button repeatedly, or a retry loop fires many copies at once. | The operation runs once; every copy gets its response. | `TestConcurrentStormRunsOnce` |
| 3 | The first request is slow, and a retry arrives while it is still running. | The retry waits and replays. With `LockTimeout` it fails fast with `ErrInProgress` instead, and the caller's transaction and `lock_timeout` are left as they were. | `TestLockTimeoutReturnsInProgress`, `TestInProgressLeavesTransactionUsable`, `TestLockTimeoutIsRestored` |
| 4 | A load balancer or gateway sends the retry to another server. | Same as 2 and 3: the guarantees come from the database, not the process. The tests use separate connections, which is the same from the database's point of view. | `TestConcurrentStormRunsOnce` |
| 5 | The server crashes or loses its connection before committing. | PostgreSQL rolls the transaction back, and the key with it. A waiting retry runs the operation itself. | `TestConcurrentDuplicateRunsAfterRollback` (a rollback stands in for the crash) |
| 6 | The operation fails or panics, and the caller commits anyway by mistake. | Neither the key nor the operation's partial writes are stored, even if the operation aborted the transaction. A panic continues to the caller. A retry runs again from the start. | `TestCommitAfterFailureStoresNothing`, `TestCommitAfterPanicStoresNothing`, `TestDoFailureUndoesClaim`, `TestDoPanicUndoesClaim` (*unit*) |
| 7 | The transaction runs under REPEATABLE READ or SERIALIZABLE and a duplicate arrives. | The waiting duplicate gets `ErrRetry`, never a second run. A retry in a new transaction replays. | `TestRepeatableReadReturnsErrRetry`, `TestRepeatableReadDuplicateFailsSafely` |
| 8 | A request is routed to a read replica or runs in a READ ONLY transaction. | `ErrNotPrimary` from `Do`, through both adapters; `Check` reports a standby at startup. | `TestReadOnlyReturnsErrNotPrimary`, `TestCheck` |
| 9 | A batch request is resent, partly overlaps an earlier batch, or runs concurrently with batches over the same keys in other orders. | The batch runs once and replays in caller order. A partly completed group is `ErrConflict`. Overlapping batches never deadlock. Oversized batches are refused. | `TestDoManyRunsOnceAndReplays`, `TestDoManyRejectsBadGroups`, `TestDoManyOppositeOrderNoDeadlock`, `TestDoManyShuffledStorm`, `TestDoManyMaxKeys` (*unit*) |
| 10 | The fingerprint secret is rotated, and retries arrive during the rolling deploy. | Retries keep replaying when the rotation follows the three steps of `Config.AcceptedSecrets`. Skipping a step shows up as `ErrConflict`. | `TestSecretRotation` (*unit*) |
| 11 | Two requests with the same key arrive at the same time. | The second waits for the first, then replays its response. | `TestConcurrentDuplicateWaitsAndReplays` |
| 11 + 14 | As 11, but the first request fails. | The second runs the operation itself. | `TestConcurrentDuplicateRunsAfterRollback` |
| 12 | The same key is reused with a different request body or for a different operation (scope). | `ErrConflict`; nothing runs. | `TestConflict`, `TestDoConflict` (*unit*) |
| 13 | Two users happen to send the same key value. | Keys are separate per subject; neither sees the other's response. | `TestSubjectsAreIsolated` |
| 14 | A request fails and its transaction rolls back. | Nothing is left behind; a retry runs again. | `TestFailureIsNotRecorded` |
| 15 | A key is reused after its TTL. | It is treated as new, even with a different request. `Cleanup` removes expired keys in batches, and never a key that a new request has just taken over. | `TestExpiryAndCleanup`, `TestCitusCleanup` |
| 16 | A double tap or an automatic resend arrives with a new key, or none, and the same content. | With `Key.Dedup`, a repeat within `Window` replays the first response (`Duplicate` is set). The repeat's own key stores that response, so its retries replay it too. | `TestDedupNewKeyReplays`, `TestDedupWithoutKey` (*unit*) |
| 17 | Such repeats arrive while the first request is still running. | They wait and replay, as in 11. With `LockTimeout` they get `ErrInProgress`. | `TestDedupConcurrentRepeatsWait` |
| 18 | The same content is sent again after `Window`. | It runs as a new request. A retry of the first request's key still replays through the key. | `TestDedupWindowExpires` |
| 19 | The first request fails while a repeat waits. | Neither its key nor its content is recorded; the repeat runs. | `TestDedupRunsAfterRollback`, `TestDedupFailureUndoesBoth` (*unit*) |
| 20 | The same content comes from another subject or for another scope, or other content arrives. | Not a repeat. A key reused with other content is still `ErrConflict`. | `TestDedupDistinguishes`, `TestDedupKeyFirst` (*unit*) |
| 21 | The first request is slow, or waited for a lock, and a repeat arrives just after it finishes. | `Window` counts from when the response was saved, so the repeat is still caught. | `TestDedupWindowFromSave` |

## Not covered by tests

- **Multi-master replication**: not supported (see [design](design.md#not-supported)).
- **Side effects outside the database**, such as calls to an external API
  inside the operation: pgidem cannot undo them on rollback.
