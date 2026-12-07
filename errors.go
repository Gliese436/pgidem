package pgidem

import (
	"errors"
	"fmt"
)

var (
	// ErrConflict is returned when a key is reused with a different request,
	// or when DoMany receives keys that were completed in different groups.
	// HTTP APIs usually map it to 409 Conflict or 422 Unprocessable Entity.
	ErrConflict = errors.New("pgidem: idempotency key reused with a different request")

	// ErrInvalidKey is returned when a subject is empty, a key is empty
	// without Key.Dedup, a subject, key or scope is too long
	// (MaxSubjectLen, MaxKeyLen, MaxScopeLen) or malformed,
	// or when DoMany receives the same key twice or more than Config.MaxKeys,
	// or when Key.Dedup has a Window under 1ms or is passed to DoMany with
	// several keys.
	// HTTP APIs usually map it to 400 Bad Request.
	ErrInvalidKey = errors.New("pgidem: invalid idempotency key")

	// ErrInProgress is returned when another request holds the key for longer
	// than Config.LockTimeout. Roll back the transaction, as after any error
	// from Do. HTTP APIs usually map it to 409 Conflict with Retry-After.
	ErrInProgress = errors.New("pgidem: request with this key is still in progress")

	// ErrRetry is returned on a serialization failure or a deadlock. Nothing
	// ran twice; roll back and retry in a new transaction, which will replay
	// the stored response if the other request completed.
	ErrRetry = errors.New("pgidem: transaction must be retried")

	// ErrNotPrimary is returned when the database does not accept writes,
	// such as a read replica or a READ ONLY transaction.
	ErrNotPrimary = errors.New("pgidem: database is read-only")

	// ErrNoRows must be returned by Row.Scan when the query produced no row.
	// Adapters translate their driver's own "no rows" error into this value.
	ErrNoRows = errors.New("pgidem: no rows in result set")

	// ErrResponseTooLarge is returned when a response, its body and headers
	// together, exceeds Config.MaxResponseBytes.
	ErrResponseTooLarge = errors.New("pgidem: response exceeds MaxResponseBytes")
)

// sqlStater is implemented by driver errors that carry a SQLSTATE code,
// including *pgconn.PgError (pgx, pgx/stdlib) and *pq.Error (lib/pq).
type sqlStater interface{ SQLState() string }

// classify wraps a driver error with the matching sentinel, keeping the
// original error reachable through errors.As.
func classify(op string, err error) error {
	var s sqlStater
	if errors.As(err, &s) {
		switch s.SQLState() {
		case "55P03": // lock_not_available
			return fmt.Errorf("pgidem: %s: %w: %w", op, ErrInProgress, err)
		case "40001", "40P01": // serialization_failure, deadlock_detected
			return fmt.Errorf("pgidem: %s: %w: %w", op, ErrRetry, err)
		case "25006": // read_only_sql_transaction
			return fmt.Errorf("pgidem: %s: %w: %w", op, ErrNotPrimary, err)
		}
	}
	return fmt.Errorf("pgidem: %s: %w", op, err)
}
