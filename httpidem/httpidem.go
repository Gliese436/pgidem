// Package httpidem provides a net/http middleware adapter for pgidem.
// Keeping this in a separate package ensures the core pgidem package remains
// free of HTTP framework dependencies.
package httpidem

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/Gliese436/pgidem"
)

// DefaultHeader is the HTTP header used for the idempotency key.
const DefaultHeader = "Idempotency-Key"

// DefaultMaxKeyLength is the default maximum length of an idempotency key header.
const DefaultMaxKeyLength = 256

// DefaultMaxRequestBytes is the default maximum request body size read for hashing (10 MiB).
const DefaultMaxRequestBytes int64 = 10 << 20

// Tx represents a database transaction that can be committed or rolled back.
type Tx interface {
	pgidem.DB
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
}

// Config configures the HTTP idempotency middleware.
type Config struct {
	Store           *pgidem.Store
	BeginTx         func(ctx context.Context) (Tx, error)
	Subject         func(r *http.Request) (string, error)
	Header          string
	MaxKeyLength    int
	MaxRequestBytes int64
	OnError         func(w http.ResponseWriter, r *http.Request, err error)
}

// Middleware wraps an http.Handler with idempotency handling.
func Middleware(cfg Config) func(http.Handler) http.Handler {
	header := cfg.Header
	if header == "" {
		header = DefaultHeader
	}
	maxKeyLen := cfg.MaxKeyLength
	if maxKeyLen <= 0 {
		maxKeyLen = DefaultMaxKeyLength
	}
	maxReqBytes := cfg.MaxRequestBytes
	if maxReqBytes <= 0 {
		maxReqBytes = DefaultMaxRequestBytes
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			keyVal := r.Header.Get(header)
			if keyVal == "" {
				next.ServeHTTP(w, r)
				return
			}
			if len(keyVal) > maxKeyLen || !isValidKey(keyVal) {
				http.Error(w, "invalid idempotency key", http.StatusBadRequest)
				return
			}
			subject, err := cfg.Subject(r)
			if err != nil {
				writeError(w, r, cfg.OnError, err, http.StatusUnauthorized)
				return
			}
			var reqBody []byte
			if r.Body != nil {
				reqBody, err = io.ReadAll(io.LimitReader(r.Body, maxReqBytes+1))
				if err != nil {
					writeError(w, r, cfg.OnError, err, http.StatusBadRequest)
					return
				}
				if int64(len(reqBody)) > maxReqBytes {
					http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
					return
				}
				r.Body = io.NopCloser(bytes.NewReader(reqBody))
			}

			tx, err := cfg.BeginTx(r.Context())
			if err != nil {
				writeError(w, r, cfg.OnError, err, http.StatusInternalServerError)
				return
			}
			defer func() { _ = tx.Rollback(r.Context()) }()

			key := pgidem.Key{
				Subject: subject,
				Value:   keyVal,
				Scope:   r.Method + " " + r.URL.RequestURI(),
				Request: reqBody,
			}
			res, err := cfg.Store.Do(r.Context(), tx, key, func(ctx context.Context) (pgidem.Response, error) {
				rec := &responseRecorder{header: make(http.Header), status: http.StatusOK}
				next.ServeHTTP(rec, r.WithContext(ctx))
				headers := make(map[string][]string)
				for k, vals := range rec.header {
					lk := strings.ToLower(k)
					if len(vals) > 0 && !isFilteredHeader(lk) {
						headers[lk] = append([]string(nil), vals...)
					}
				}
				return pgidem.Response{Status: rec.status, Body: rec.body.Bytes(), Headers: headers}, nil
			})
			if err != nil {
				status := http.StatusInternalServerError
				switch {
				case errors.Is(err, pgidem.ErrInvalidKey):
					status = http.StatusBadRequest
				case errors.Is(err, pgidem.ErrConflict), errors.Is(err, pgidem.ErrInProgress):
					status = http.StatusConflict
				}
				writeError(w, r, cfg.OnError, err, status)
				return
			}
			if err := tx.Commit(r.Context()); err != nil {
				writeError(w, r, cfg.OnError, err, http.StatusInternalServerError)
				return
			}
			for k, vals := range res.Headers {
				for _, v := range vals {
					w.Header().Add(k, v)
				}
			}
			w.WriteHeader(res.Status)
			_, _ = w.Write(res.Body)
		})
	}
}

func writeError(w http.ResponseWriter, r *http.Request, onErr func(http.ResponseWriter, *http.Request, error), err error, status int) {
	if onErr != nil {
		onErr(w, r, err)
		return
	}
	http.Error(w, err.Error(), status)
}

func isValidKey(s string) bool {
	if strings.TrimSpace(s) == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == 0x7f {
			return false
		}
	}
	return true
}

func isFilteredHeader(lowerName string) bool {
	switch lowerName {
	case "set-cookie", "connection", "keep-alive", "proxy-authenticate",
		"proxy-authorization", "te", "trailers", "transfer-encoding", "upgrade":
		return true
	default:
		return false
	}
}

type responseRecorder struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (r *responseRecorder) Header() http.Header         { return r.header }
func (r *responseRecorder) WriteHeader(status int)      { r.status = status }
func (r *responseRecorder) Write(b []byte) (int, error) { return r.body.Write(b) }
