// Package mw holds what the HTTP middleware adapters (httpidem, fiberidem,
// fiberv3idem) have in common, so that they answer alike.
package mw

import (
	"context"
	"errors"
	"fmt"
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

// ErrFailed is returned to Store.Do by an adapter whose handler answered
// with a status that is not kept, so that Do undoes the claim and the
// handler's work.
var ErrFailed = errors.New("pgidem: the handler's response is not kept")

// Failed reports whether a handler's status is a failure: its transaction
// is rolled back and its response is not stored, so a retry runs it again.
func Failed(status int) bool { return status >= http.StatusInternalServerError }

// Keep returns the adapters' Config.Keep, or the default when it is nil:
// every status that is not Failed.
func Keep(keep func(status int) bool) func(status int) bool {
	if keep != nil {
		return keep
	}
	return func(status int) bool { return !Failed(status) }
}

// MissingKey is the error for a request without a key when Config.Required
// is set. It wraps pgidem.ErrInvalidKey, so Status answers it with 400.
func MissingKey(header string) error {
	return fmt.Errorf("%w: the %s header is required", pgidem.ErrInvalidKey, header)
}

type txKey struct{}

// WithTx returns ctx carrying the request's transaction for the handler.
func WithTx(ctx context.Context, tx any) context.Context {
	return context.WithValue(ctx, txKey{}, tx)
}

// TxFrom returns the transaction stored by WithTx, or nil.
func TxFrom(ctx context.Context) any { return ctx.Value(txKey{}) }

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
