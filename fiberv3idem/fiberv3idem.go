// Package fiberv3idem provides a Fiber v3 middleware adapter for pgidem.
package fiberv3idem

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/Gliese436/pgidem"
	"github.com/gofiber/fiber/v3"
)

// Tx is a database transaction that implements pgidem.DB and can be committed
// or rolled back.
type Tx interface {
	pgidem.DB
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
}

// DefaultMaxKeyLength is the default maximum length of an idempotency key header.
const DefaultMaxKeyLength = 256

// Config configures the Fiber v3 idempotency middleware.
type Config struct {
	Store        *pgidem.Store
	BeginTx      func(ctx context.Context) (Tx, error)
	Subject      func(c fiber.Ctx) (string, error)
	MaxKeyLength int
	Header       string
	OnError      func(c fiber.Ctx, err error) error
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

// Middleware returns a Fiber v3 middleware that enforces idempotency using pgidem.
func Middleware(cfg Config) fiber.Handler {
	maxKeyLen := cfg.MaxKeyLength
	if maxKeyLen <= 0 {
		maxKeyLen = DefaultMaxKeyLength
	}
	header := cfg.Header
	if header == "" {
		header = "Idempotency-Key"
	}
	onErr := cfg.OnError
	return func(c fiber.Ctx) error {
		idemKey := c.Get(header)
		if idemKey == "" {
			return c.Next()
		}
		if len(idemKey) > maxKeyLen || !isValidKey(idemKey) {
			return c.Status(http.StatusBadRequest).SendString("invalid idempotency key")
		}

		ctx := c.Context()
		subject, err := cfg.Subject(c)
		if err != nil {
			if onErr != nil {
				return onErr(c, err)
			}
			return c.Status(http.StatusUnauthorized).SendString(err.Error())
		}

		tx, err := cfg.BeginTx(ctx)
		if err != nil {
			if onErr != nil {
				return onErr(c, err)
			}
			return c.Status(http.StatusInternalServerError).SendString(err.Error())
		}
		defer func() { _ = tx.Rollback(ctx) }()

		key := pgidem.Key{
			Subject: subject,
			Value:   idemKey,
			Scope:   c.Method() + " " + c.OriginalURL(),
			Request: c.Body(),
		}

		res, err := cfg.Store.Do(ctx, tx, key, func(ctx context.Context) (pgidem.Response, error) {
			if err := c.Next(); err != nil {
				return pgidem.Response{}, err
			}
			headers := make(map[string][]string)
			for k, vals := range c.GetRespHeaders() {
				lk := strings.ToLower(k)
				if len(vals) > 0 && !isFilteredHeader(lk) {
					headers[lk] = append([]string(nil), vals...)
				}
			}
			return pgidem.Response{
				Status:  c.Response().StatusCode(),
				Body:    append([]byte(nil), c.Response().Body()...),
				Headers: headers,
			}, nil
		})
		if err != nil {
			switch {
			case errors.Is(err, pgidem.ErrInvalidKey):
				return c.Status(http.StatusBadRequest).SendString(err.Error())
			case errors.Is(err, pgidem.ErrConflict), errors.Is(err, pgidem.ErrInProgress):
				return c.Status(http.StatusConflict).SendString(err.Error())
			default:
				return c.Status(http.StatusInternalServerError).SendString(err.Error())
			}
		}

		if err := tx.Commit(ctx); err != nil {
			return c.Status(http.StatusInternalServerError).SendString(err.Error())
		}

		for k, vals := range res.Headers {
			for _, v := range vals {
				c.Append(k, v)
			}
		}
		return c.Status(res.Status).Send(res.Body)
	}
}
