// Package fiberidem provides a Fiber middleware adapter for pgidem.
// Keeping this in a separate Go module ensures the core pgidem module remains
// free of Fiber dependencies.
package fiberidem

import (
	"context"
	"errors"
	"strings"

	"github.com/Gliese436/pgidem"
	"github.com/gofiber/fiber/v2"
)

// DefaultHeader is the HTTP header used for the idempotency key.
const DefaultHeader = "Idempotency-Key"

// DefaultMaxKeyLength is the default maximum length of an idempotency key header.
const DefaultMaxKeyLength = 256

// Tx represents a database transaction that can be committed or rolled back.
type Tx interface {
	pgidem.DB
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
}

// Config configures the Fiber idempotency middleware.
type Config struct {
	Store        *pgidem.Store
	BeginTx      func(ctx context.Context) (Tx, error)
	Subject      func(c *fiber.Ctx) (string, error)
	Header       string
	MaxKeyLength int
	OnError      func(c *fiber.Ctx, err error) error
}

// Middleware returns a Fiber middleware handler with idempotency handling.
func Middleware(cfg Config) fiber.Handler {
	header := cfg.Header
	if header == "" {
		header = DefaultHeader
	}
	maxKeyLen := cfg.MaxKeyLength
	if maxKeyLen <= 0 {
		maxKeyLen = DefaultMaxKeyLength
	}
	return func(c *fiber.Ctx) error {
		keyVal := c.Get(header)
		if keyVal == "" {
			return c.Next()
		}
		if len(keyVal) > maxKeyLen || !isValidKey(keyVal) {
			return c.Status(fiber.StatusBadRequest).SendString("invalid idempotency key")
		}
		subject, err := cfg.Subject(c)
		if err != nil {
			return writeError(c, cfg.OnError, err, fiber.StatusUnauthorized)
		}

		ctx := c.UserContext()
		tx, err := cfg.BeginTx(ctx)
		if err != nil {
			return writeError(c, cfg.OnError, err, fiber.StatusInternalServerError)
		}
		defer func() { _ = tx.Rollback(ctx) }()

		key := pgidem.Key{
			Subject: subject,
			Value:   keyVal,
			Scope:   c.Method() + " " + c.OriginalURL(),
			Request: c.Body(),
		}
		res, err := cfg.Store.Do(ctx, tx, key, func(ctx context.Context) (pgidem.Response, error) {
			c.SetUserContext(ctx)
			if err := c.Next(); err != nil {
				return pgidem.Response{}, err
			}
			headers := make(map[string][]string)
			c.Response().Header.VisitAll(func(k, v []byte) {
				lk := strings.ToLower(string(k))
				if !isFilteredHeader(lk) {
					headers[lk] = append(headers[lk], string(v))
				}
			})
			body := append([]byte(nil), c.Response().Body()...)
			return pgidem.Response{
				Status:  c.Response().StatusCode(),
				Body:    body,
				Headers: headers,
			}, nil
		})
		if err != nil {
			status := fiber.StatusInternalServerError
			switch {
			case errors.Is(err, pgidem.ErrInvalidKey):
				status = fiber.StatusBadRequest
			case errors.Is(err, pgidem.ErrConflict), errors.Is(err, pgidem.ErrInProgress):
				status = fiber.StatusConflict
			}
			return writeError(c, cfg.OnError, err, status)
		}
		if err := tx.Commit(ctx); err != nil {
			return writeError(c, cfg.OnError, err, fiber.StatusInternalServerError)
		}
		for k, vals := range res.Headers {
			for _, v := range vals {
				c.Set(k, v)
			}
		}
		return c.Status(res.Status).Send(res.Body)
	}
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

func writeError(c *fiber.Ctx, onErr func(*fiber.Ctx, error) error, err error, status int) error {
	if onErr != nil {
		return onErr(c, err)
	}
	return c.Status(status).SendString(err.Error())
}
