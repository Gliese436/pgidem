package pgidem

import "errors"

var (
	// ErrConflict is returned when a key is reused with a different request.
	// HTTP APIs usually map it to 409 Conflict or 422 Unprocessable Entity.
	ErrConflict = errors.New("pgidem: idempotency key reused with a different request")

	// ErrInvalidKey is returned when the key or subject is empty or malformed.
	// HTTP APIs usually map it to 400 Bad Request.
	ErrInvalidKey = errors.New("pgidem: invalid idempotency key")

	// ErrNoRows must be returned by Row.Scan when the query produced no row.
	// Adapters translate their driver's own "no rows" error into this value.
	ErrNoRows = errors.New("pgidem: no rows in result set")
)
