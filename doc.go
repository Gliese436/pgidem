// Package pgidem makes API requests idempotent using a PostgreSQL table.
//
// A client attaches an idempotency key to a request that must not run twice,
// such as a payment, and sends the same key again when it retries. Do records
// the key, runs the request once, and stores its response in the caller's
// transaction. A retry with the same key and the same request receives the
// stored response instead of running again.
//
// Because the key and the response are written in the same transaction as the
// work itself, they commit or roll back together:
//
//   - If the work commits, the key and its response are committed with it.
//   - If the work fails and the transaction rolls back, the key disappears
//     too, and a retry runs the request again.
//
// Roll back whenever Do returns an error. Do also guards against a commit by
// mistake: it rolls back to a savepoint taken before the key was claimed, so
// neither the key nor any partial work from the failed request can commit.
//
// Do does not decide who may make a request. Check permissions before
// calling Do, in the same transaction: a retry then passes them again before
// it is answered with the stored response, while conditions checked inside
// fn apply only to the first execution, which a replay does not repeat.
//
// When two requests with the same key arrive at the same time, the second one
// waits on the row lock held by the first, then replays the first response
// once it commits, or runs itself if the first rolls back. Set
// Config.LockTimeout to bound that wait; Do then returns ErrInProgress.
//
// These guarantees come from PostgreSQL, not from the Go process, so they hold
// across goroutines, processes and servers that share one primary database.
// Do expects READ COMMITTED, PostgreSQL's default. Under REPEATABLE READ or
// SERIALIZABLE the waiting request fails with a serialization error (SQLSTATE
// 40001) instead of replaying; nothing runs twice, and a retry in a new
// transaction replays the stored response. Such failures, and deadlocks, are
// reported as ErrRetry.
//
// A client that makes a new key for every tap defeats the key on a double
// tap. Key.Dedup also catches such repeats: the same content from the same
// subject in the same scope within a short window replays the first response.
//
// DoMany guards one operation with several keys and claims them in a fixed
// order, so overlapping key sets never deadlock on each other.
//
// The table layout is provided by the schema package. Driver adapters live in
// pgxidem (pgx v5) and sqlidem (database/sql).
package pgidem
