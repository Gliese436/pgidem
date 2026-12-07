// Package fiberv3idem provides a Fiber v3 middleware adapter for pgidem.
// Keeping this in a separate Go module ensures the core pgidem module remains
// free of Fiber dependencies.
package fiberv3idem

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/Gliese436/pgidem"
	"github.com/Gliese436/pgidem/internal/mw"
	"github.com/gofiber/fiber/v3"
)

// DefaultHeader is the HTTP header used for the idempotency key.
const DefaultHeader = mw.DefaultHeader

// DefaultMaxKeyLength is the default maximum length of an idempotency key header.
const DefaultMaxKeyLength = pgidem.MaxKeyLen

// Tx is a database transaction that implements pgidem.DB and can be committed
// or rolled back.
type Tx interface {
	pgidem.DB
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
}

// TxFromContext returns the transaction of the request, as BeginTx returned
// it, when the handler runs behind the middleware for a request with a key.
// Pass it the handler's context, c.Context().
//
// Do the request's writes through it: they are committed together with the
// key and the stored response, or not at all. Do not commit it or roll it
// back; the middleware does. For a request without a key there is no
// transaction and ok is false.
func TxFromContext(ctx context.Context) (tx Tx, ok bool) {
	tx, ok = mw.TxFrom(ctx).(Tx)
	return tx, ok
}

// Config configures the Fiber v3 idempotency middleware.
// Store, BeginTx and Subject are required.
type Config struct {
	Store   *pgidem.Store
	BeginTx func(ctx context.Context) (Tx, error)
	// Subject returns who sends the request, such as a user ID. An error
	// rejects the request with 401 Unauthorized.
	Subject func(c fiber.Ctx) (string, error)
	// MaxKeyLength bounds the key's length in bytes. Defaults to
	// DefaultMaxKeyLength, which is also the most pgidem accepts.
	MaxKeyLength int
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
	// handlers again. Defaults to every status below 500. To replay only
	// successes, use func(status int) bool { return status < 400 }.
	Keep func(status int) bool
	// OnError, if set, writes the response for a request the middleware
	// rejects or fails, in place of the default plain-text answer. Use
	// errors.Is with pgidem's errors to tell them apart. An error returned
	// by a later handler is not passed to it.
	OnError func(c fiber.Ctx, err error) error
}

// Middleware returns a Fiber v3 middleware that enforces idempotency using pgidem.
//
// The response of the handlers after it is stored for retries of the key
// once they return without an error. Retries get the stored status, body and
// headers, except Set-Cookie and hop-by-hop headers. An error from a handler
// rolls the transaction back, stores nothing, and goes on to Fiber's error
// handler as it would without the middleware. So does a response with a 5xx
// status, or any status Config.Keep rejects: it is sent, but a retry of the
// key runs the handlers again.
//
// The handlers find the transaction with TxFromContext.
//
// A replay does not run the handlers, so checks made inside them, such as
// authorization, are not repeated for retries. Run such checks before this
// middleware if a retry must pass them again.
//
// Middleware panics if a required Config field is missing.
func Middleware(cfg Config) fiber.Handler {
	if cfg.Store == nil || cfg.BeginTx == nil || cfg.Subject == nil {
		panic("fiberv3idem: Config.Store, BeginTx and Subject are required")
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
	return func(c fiber.Ctx) error {
		fail := func(err error, status int) error {
			if cfg.OnError != nil {
				return cfg.OnError(c, err)
			}
			return c.Status(status).SendString(mw.Message(status, err))
		}
		keyVal := c.Get(header)
		if keyVal == "" {
			if cfg.Required {
				return fail(mw.MissingKey(header), fiber.StatusBadRequest)
			}
			return c.Next()
		}
		if len(keyVal) > maxKeyLen {
			return fail(fmt.Errorf("%w: longer than %d bytes", pgidem.ErrInvalidKey, maxKeyLen), fiber.StatusBadRequest)
		}
		subject, err := cfg.Subject(c)
		if err != nil {
			return fail(err, fiber.StatusUnauthorized)
		}

		ctx := c.Context()
		tx, err := cfg.BeginTx(ctx)
		if err != nil {
			return fail(err, fiber.StatusInternalServerError)
		}
		defer func() { _ = tx.Rollback(ctx) }()

		key := pgidem.Key{
			Subject: subject,
			Value:   keyVal,
			Scope:   c.Method() + " " + c.OriginalURL(),
			Request: c.Body(),
		}
		ran := false // the handlers ran for this request
		var handlerErr error
		res, err := cfg.Store.Do(ctx, tx, key, func(ctx context.Context) (pgidem.Response, error) {
			ran = true
			c.SetContext(mw.WithTx(ctx, tx))
			if handlerErr = c.Next(); handlerErr != nil {
				return pgidem.Response{}, handlerErr
			}
			if !keep(c.Response().StatusCode()) {
				return pgidem.Response{}, mw.ErrFailed
			}
			headers := make(map[string][]string)
			for k, vals := range c.GetRespHeaders() {
				if lk := strings.ToLower(k); len(vals) > 0 && mw.Stored(lk) {
					headers[lk] = append([]string(nil), vals...)
				}
			}
			return pgidem.Response{
				Status:  c.Response().StatusCode(),
				Body:    append([]byte(nil), c.Response().Body()...),
				Headers: headers,
			}, nil
		})
		if handlerErr != nil {
			return handlerErr
		}
		if errors.Is(err, mw.ErrFailed) {
			// Do undid the claim; the deferred Rollback undoes the rest.
			return nil // the handlers already wrote the response
		}
		if err == nil {
			err = tx.Commit(ctx)
			if err == nil && ran {
				return nil // the handlers already wrote the response
			}
		}
		if err != nil {
			if ran {
				// Nothing was committed: do not send what the handlers wrote.
				c.Response().Reset()
			}
			return fail(err, mw.Status(err))
		}
		for k, vals := range res.Headers {
			for i, v := range vals {
				if i == 0 {
					c.Response().Header.Set(k, v)
				} else {
					c.Response().Header.Add(k, v)
				}
			}
		}
		return c.Status(res.Status).Send(res.Body)
	}
}
