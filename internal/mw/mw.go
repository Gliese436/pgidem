// Package mw holds what the HTTP middleware adapters (httpidem, fiberidem,
// fiberv3idem) have in common, so that they answer alike.
package mw

import (
	"errors"
	"net/http"

	"github.com/Gliese436/pgidem"
)

// DefaultHeader is the request header that carries the idempotency key.
const DefaultHeader = "Idempotency-Key"

// Status returns the HTTP status for an error from Store.Do.
func Status(err error) int {
	switch {
	case errors.Is(err, pgidem.ErrInvalidKey):
		return http.StatusBadRequest
	case errors.Is(err, pgidem.ErrConflict), errors.Is(err, pgidem.ErrInProgress):
		return http.StatusConflict
	case errors.Is(err, pgidem.ErrRetry), errors.Is(err, pgidem.ErrNotPrimary):
		// Nothing ran; the same request succeeds when sent again.
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}

// Message returns the response body for err answered with status. A client
// error says what is wrong with the request. A server error may quote the
// database, so only the status text is sent.
func Message(status int, err error) string {
	if status >= http.StatusInternalServerError {
		return http.StatusText(status)
	}
	return err.Error()
}

// Stored reports whether the response header with this lower-case name is
// stored and replayed. Hop-by-hop headers belong to one connection, and a
// cookie set for the first request must not be handed out again.
func Stored(lowerName string) bool {
	switch lowerName {
	case "set-cookie", "connection", "keep-alive", "proxy-authenticate",
		"proxy-authorization", "te", "trailers", "transfer-encoding", "upgrade":
		return false
	default:
		return true
	}
}
