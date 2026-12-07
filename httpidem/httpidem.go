// Package httpidem provides a net/http middleware adapter for pgidem.
// Keeping this in a separate package ensures the core pgidem package remains
// free of HTTP framework dependencies.
package httpidem

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/Gliese436/pgidem"
	"github.com/Gliese436/pgidem/internal/mw"
)

// DefaultHeader is the HTTP header used for the idempotency key.
const DefaultHeader = mw.DefaultHeader

// DefaultMaxKeyLength is the default maximum length of an idempotency key header.
const DefaultMaxKeyLength = pgidem.MaxKeyLen

// DefaultMaxRequestBytes is the default maximum request body size read for hashing (10 MiB).
const DefaultMaxRequestBytes int64 = 10 << 20

// ErrRequestTooLarge is the error of a request whose body is larger than
// Config.MaxRequestBytes. It is answered with 413 Request Entity Too Large.
var ErrRequestTooLarge = errors.New("httpidem: request body too large")

// Tx represents a database transaction that can be committed or rolled back.
type Tx interface {
	pgidem.DB
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
}

// TxFromContext returns the transaction of the request, as BeginTx returned
// it, when the handler runs behind the middleware for a request with a key.
// Pass it the request's context, r.Context().
//
// Do the request's writes through it: they are committed together with the
// key and the stored response, or not at all. Do not commit it or roll it
// back; the middleware does. For a request without a key there is no
// transaction and ok is false.
func TxFromContext(ctx context.Context) (tx Tx, ok bool) {
	tx, ok = mw.TxFrom(ctx).(Tx)
	return tx, ok
}

// Config configures the HTTP idempotency middleware.
// Store, BeginTx and Subject are required.
type Config struct {
	Store   *pgidem.Store
	BeginTx func(ctx context.Context) (Tx, error)
	// Subject returns who sends the request, such as a user ID. An error
	// rejects the request with 401 Unauthorized.
	Subject func(r *http.Request) (string, error)
	// Header is the request header that carries the key. Defaults to
	// DefaultHeader. A request without it passes through untouched, unless
	// Required is set.
	Header string
	// Required rejects a request without a key with 400 Bad Request (an
	// error wrapping pgidem.ErrInvalidKey, passed to OnError if set),
	// instead of passing it through. Use it on routes that must not run
	// without a key, such as payments.
	Required bool
	// Keep reports whether a response with this status is stored and
	// replayed to retries of the key. A response it rejects is sent, but the
	// transaction is rolled back and nothing is stored, so a retry runs the
	// handler again. Defaults to every status below 500. To replay only
	// successes, use func(status int) bool { return status < 400 }.
	Keep func(status int) bool
	// MaxKeyLength bounds the key's length in bytes. Defaults to
	// DefaultMaxKeyLength, which is also the most pgidem accepts.
	MaxKeyLength int
	// MaxRequestBytes bounds the request body. Defaults to
	// DefaultMaxRequestBytes.
	MaxRequestBytes int64
	// OnError, if set, writes the response for a request the middleware
	// rejects or fails, in place of the default plain-text answer. Use
	// errors.Is with pgidem's errors to tell them apart.
	OnError func(w http.ResponseWriter, r *http.Request, err error)
}

// Middleware wraps an http.Handler with idempotency handling.
//
// The handler's response is buffered. It is sent, and stored for retries of
// the key, only after the transaction has committed. Retries get the stored
// status, body and headers, except Set-Cookie and hop-by-hop headers.
//
// The handler finds the transaction with TxFromContext. A response with a
// 5xx status (or any status Config.Keep rejects) counts as a failure: it is
// sent, but the transaction is rolled back and nothing is stored, so a retry
// of the key runs the handler again.
//
// A replay does not run the handler, so checks made inside it, such as
// authorization, are not repeated for retries. Run such checks before this
// middleware if a retry must pass them again.
//
// Middleware panics if a required Config field is missing.
func Middleware(cfg Config) func(http.Handler) http.Handler {
	if cfg.Store == nil || cfg.BeginTx == nil || cfg.Subject == nil {
		panic("httpidem: Config.Store, BeginTx and Subject are required")
	}
	header := cfg.Header
	if header == "" {
		header = DefaultHeader
	}
	maxKeyLen := cfg.MaxKeyLength
	if maxKeyLen <= 0 {
		maxKeyLen = DefaultMaxKeyLength
	}
	keep := mw.Keep(cfg.Keep)
	maxReqBytes := cfg.MaxRequestBytes
	if maxReqBytes <= 0 {
		maxReqBytes = DefaultMaxRequestBytes
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fail := func(err error, status int) {
				if cfg.OnError != nil {
					cfg.OnError(w, r, err)
					return
				}
				http.Error(w, mw.Message(status, err), status)
			}
			keyVal := r.Header.Get(header)
			if keyVal == "" {
				if cfg.Required {
					fail(mw.MissingKey(header), http.StatusBadRequest)
					return
				}
				next.ServeHTTP(w, r)
				return
			}
			if len(keyVal) > maxKeyLen {
				fail(fmt.Errorf("%w: longer than %d bytes", pgidem.ErrInvalidKey, maxKeyLen), http.StatusBadRequest)
				return
			}
			subject, err := cfg.Subject(r)
			if err != nil {
				fail(err, http.StatusUnauthorized)
				return
			}
			var reqBody []byte
			if r.Body != nil {
				reqBody, err = io.ReadAll(io.LimitReader(r.Body, maxReqBytes+1))
				if err != nil {
					fail(err, http.StatusBadRequest)
					return
				}
				if int64(len(reqBody)) > maxReqBytes {
					fail(ErrRequestTooLarge, http.StatusRequestEntityTooLarge)
					return
				}
				r.Body = io.NopCloser(bytes.NewReader(reqBody))
			}

			ctx := r.Context()
			tx, err := cfg.BeginTx(ctx)
			if err != nil {
				fail(err, http.StatusInternalServerError)
				return
			}
			defer func() { _ = tx.Rollback(ctx) }()

			key := pgidem.Key{
				Subject: subject,
				Value:   keyVal,
				Scope:   r.Method + " " + r.URL.RequestURI(),
				Request: reqBody,
			}
			var rec *responseRecorder // set when the handler ran for this request
			res, err := cfg.Store.Do(ctx, tx, key, func(ctx context.Context) (pgidem.Response, error) {
				rec = &responseRecorder{header: make(http.Header)}
				next.ServeHTTP(rec, r.WithContext(mw.WithTx(ctx, tx)))
				resp := rec.response()
				if !keep(resp.Status) {
					return resp, mw.ErrFailed
				}
				return resp, nil
			})
			if errors.Is(err, mw.ErrFailed) {
				// Do undid the claim; the deferred Rollback undoes the rest.
				rec.send(w)
				return
			}
			if err != nil {
				fail(err, mw.Status(err))
				return
			}
			if err := tx.Commit(ctx); err != nil {
				fail(err, http.StatusInternalServerError)
				return
			}
			if rec != nil {
				rec.send(w)
				return
			}
			h := w.Header()
			for k, vals := range res.Headers {
				for _, v := range vals {
					h.Add(k, v)
				}
			}
			w.WriteHeader(res.Status)
			_, _ = w.Write(res.Body)
		})
	}
}

// responseRecorder buffers the handler's response.
type responseRecorder struct {
	header http.Header
	status int // 0 until WriteHeader or Write
	body   bytes.Buffer
}

func (r *responseRecorder) Header() http.Header { return r.header }

// WriteHeader keeps the first status, as net/http does.
func (r *responseRecorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
}

func (r *responseRecorder) Write(b []byte) (int, error) {
	r.WriteHeader(http.StatusOK)
	return r.body.Write(b)
}

// send writes the handler's response to w with every header the handler
// set, including those that are not stored for retries.
func (r *responseRecorder) send(w http.ResponseWriter) {
	h := w.Header()
	for k, vals := range r.header {
		h[k] = vals
	}
	w.WriteHeader(r.status)
	_, _ = w.Write(r.body.Bytes())
}

// response returns what is stored for retries.
func (r *responseRecorder) response() pgidem.Response {
	r.WriteHeader(http.StatusOK) // a handler that wrote nothing
	headers := make(map[string][]string)
	for k, vals := range r.header {
		if lk := strings.ToLower(k); len(vals) > 0 && mw.Stored(lk) {
			headers[lk] = append([]string(nil), vals...)
		}
	}
	return pgidem.Response{Status: r.status, Body: r.body.Bytes(), Headers: headers}
}
