package pgidem

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Gliese436/pgidem/internal/fingerprint"
	"github.com/Gliese436/pgidem/internal/store"
)

// DefaultTable is the table name used when Config.Table is empty.
const DefaultTable = "pgidem_keys"

// DefaultTTL is how long a key is remembered when Config.TTL is zero.
const DefaultTTL = 24 * time.Hour

// MaxKeyLen is the maximum length of a key value in bytes.
const MaxKeyLen = 255

// DB is the minimal query interface pgidem needs. Use pgxidem or sqlidem to
// adapt a driver. For Do it must be bound to an open transaction.
//
// A DB value is used by one goroutine at a time, like the pgx.Tx or *sql.Tx it
// wraps. A Store, by contrast, is safe for concurrent use and is meant to be
// shared by every request.
type DB interface {
	QueryRow(ctx context.Context, sql string, args ...any) Row
	// Exec runs a statement and reports the number of affected rows.
	Exec(ctx context.Context, sql string, args ...any) (int64, error)
}

// Row is a single result row. Scan must return ErrNoRows when there is none.
type Row interface {
	Scan(dest ...any) error
}

// Config configures a Store.
type Config struct {
	// Table is the table name, optionally schema-qualified. Defaults to DefaultTable.
	Table string
	// TTL is how long a completed key is remembered, counted from when its
	// response is saved. Defaults to DefaultTTL. An in-progress key is never
	// taken over: a retry waits on its row lock regardless of TTL.
	TTL time.Duration
	// Secret keys the request fingerprint (HMAC-SHA256). Use at least 32 random
	// bytes shared by every instance. Without it, anyone who can read the table
	// can test guesses about the requests behind stored fingerprints.
	Secret []byte
}

// Key identifies one idempotent request.
type Key struct {
	// Subject is who owns the key, such as a user or account ID.
	// Keys are unique per subject, so two users never see each other's responses.
	Subject string
	// Value is the key sent by the client, such as the Idempotency-Key header.
	Value string
	// Scope names the operation, such as "orders.create". Reusing a key for a
	// different scope is a conflict.
	Scope string
	// Request is the canonical form of the request (for example, normalized
	// JSON). Reusing a key with different request bytes is a conflict.
	Request []byte
}

// Response is what the operation produced and what a retry will replay.
type Response struct {
	Status int
	Body   []byte
}

// Result is the response returned by Do.
type Result struct {
	Response
	// Replayed reports whether the response came from an earlier request.
	Replayed bool
}

// Store runs idempotent operations against one table.
type Store struct {
	stmt   store.Statements
	ttl    time.Duration
	secret []byte
}

// New validates cfg and returns a Store.
func New(cfg Config) (*Store, error) {
	if cfg.Table == "" {
		cfg.Table = DefaultTable
	}
	if cfg.TTL == 0 {
		cfg.TTL = DefaultTTL
	}
	if cfg.TTL < time.Millisecond {
		return nil, errors.New("pgidem: TTL must be at least 1ms")
	}
	stmt, err := store.New(cfg.Table)
	if err != nil {
		return nil, err
	}
	return &Store{stmt: stmt, ttl: cfg.TTL, secret: append([]byte(nil), cfg.Secret...)}, nil
}

// Do runs fn at most once per key and stores its response in tx.
//
// The caller owns tx and must commit it after Do returns successfully, or roll
// it back when Do or fn fails. A failed fn leaves nothing behind once the
// transaction rolls back, so the client may retry.
func (s *Store) Do(ctx context.Context, tx DB, key Key, fn func(ctx context.Context) (Response, error)) (Result, error) {
	if err := validate(key); err != nil {
		return Result{}, err
	}
	hash := fingerprint.Sum(s.secret, key.Scope, key.Request)

	stored, status, body, err := s.claim(ctx, tx, key, hash)
	if err != nil {
		return Result{}, err
	}
	if !fingerprint.Equal(hash, stored) {
		return Result{}, ErrConflict
	}
	if status != nil {
		return Result{Response: Response{Status: int(*status), Body: body}, Replayed: true}, nil
	}

	resp, err := fn(ctx)
	if err != nil {
		return Result{}, err
	}
	if resp.Body == nil {
		// A nil slice would be stored as NULL, which means "not completed".
		resp.Body = []byte{}
	}
	if _, err := tx.Exec(ctx, s.stmt.Save, key.Subject, key.Value, int32(resp.Status), resp.Body, s.ttl.Milliseconds()); err != nil {
		return Result{}, fmt.Errorf("pgidem: save response: %w", err)
	}
	return Result{Response: resp}, nil
}

// claim inserts or takes over the key, or reads it if another request holds it.
func (s *Store) claim(ctx context.Context, tx DB, key Key, hash []byte) (stored []byte, status *int32, body []byte, err error) {
	// Two attempts: the row can be removed by Cleanup between the two
	// statements if it expired in that instant.
	for range 2 {
		err = tx.QueryRow(ctx, s.stmt.Claim, key.Subject, key.Value, hash, s.ttl.Milliseconds()).
			Scan(&stored, &status, &body)
		if !errors.Is(err, ErrNoRows) {
			break
		}
		// An unexpired key exists. The claim statement waited for its lock;
		// a new statement sees the committed row.
		err = tx.QueryRow(ctx, s.stmt.Load, key.Subject, key.Value).Scan(&stored, &status, &body)
		if !errors.Is(err, ErrNoRows) {
			break
		}
	}
	if err != nil {
		return nil, nil, nil, fmt.Errorf("pgidem: claim key: %w", err)
	}
	return stored, status, body, nil
}

// Cleanup deletes up to limit expired keys and returns how many were removed.
// Rows locked by in-flight requests are skipped. Run it periodically; db does
// not need to be a transaction.
func (s *Store) Cleanup(ctx context.Context, db DB, limit int) (int64, error) {
	if limit < 1 {
		return 0, errors.New("pgidem: cleanup limit must be positive")
	}
	n, err := db.Exec(ctx, s.stmt.Cleanup, limit)
	if err != nil {
		return 0, fmt.Errorf("pgidem: cleanup: %w", err)
	}
	return n, nil
}

func validate(key Key) error {
	if key.Subject == "" || key.Value == "" || len(key.Value) > MaxKeyLen {
		return ErrInvalidKey
	}
	for i := 0; i < len(key.Value); i++ {
		// Printable ASCII only, so keys are safe to log and compare.
		if c := key.Value[i]; c < 0x21 || c > 0x7e {
			return ErrInvalidKey
		}
	}
	return nil
}
