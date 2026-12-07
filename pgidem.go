package pgidem

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Gliese436/pgidem/internal/fingerprint"
	"github.com/Gliese436/pgidem/internal/store"
)

// DefaultTable is the table name used when Config.Table is empty.
const DefaultTable = "pgidem_keys"

// DefaultTTL is how long a key is remembered when Config.TTL is zero.
const DefaultTTL = 24 * time.Hour

// MaxKeyLen is the maximum length of a key value in bytes.
const MaxKeyLen = 255

// MaxSubjectLen is the maximum length of a subject in bytes. Together with
// the key it must fit in one entry of the table's primary key index.
const MaxSubjectLen = 1024

// DefaultMaxKeys is the most keys one DoMany call accepts when
// Config.MaxKeys is zero.
const DefaultMaxKeys = 100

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
	// AcceptedSecrets lists other secrets whose fingerprints still match.
	// New fingerprints are always made with Secret. Use it to rotate Secret
	// without turning retries of stored keys into ErrConflict:
	//
	//  1. Add the new secret here on every instance and deploy.
	//  2. Make it Secret and move the old one here; deploy. Instances of
	//     both deploys now accept each other's fingerprints.
	//  3. Once TTL has passed since step 2 finished, remove the old secret.
	//
	// An empty entry accepts fingerprints made without a secret.
	AcceptedSecrets [][]byte
	// LockTimeout bounds how long a request waits for another request holding
	// the same key. When it expires, Do returns ErrInProgress. Zero keeps the
	// transaction's own lock_timeout setting. A small value such as 1ms makes
	// duplicates fail fast instead of holding a connection while they wait.
	// A value close to the operation's duration does not protect the pool:
	// duplicates still hold their connections for most of that time.
	// The setting applies only while keys are claimed and is restored after.
	LockTimeout time.Duration
	// MaxKeys is the most keys one DoMany call accepts; more is ErrInvalidKey.
	// Every key stays locked until the transaction ends, so a large batch can
	// hold many row locks for a long time. Defaults to DefaultMaxKeys.
	MaxKeys int
	// Distributed marks the table as a Citus distributed table (see
	// schema.DistributedSQL). Cleanup then uses a statement Citus supports;
	// see Cleanup for how it differs.
	Distributed bool
	// Hooks receives lifecycle events for metrics or logging.
	Hooks Hooks
	// MaxResponseBytes bounds the size of Response.Body in bytes. Zero means
	// no limit. If exceeded, Do returns ErrResponseTooLarge.
	MaxResponseBytes int
}

// Hooks receives lifecycle events from a Store for metrics or logging.
// Any nil callback is ignored.
type Hooks struct {
	OnHit        func(ctx context.Context, scope string)
	OnMiss       func(ctx context.Context, scope string)
	OnConflict   func(ctx context.Context, scope string)
	OnInProgress func(ctx context.Context, scope string)
	OnRetry      func(ctx context.Context, scope string)
	OnCleanup    func(ctx context.Context, deleted int64)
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
	// Dedup, when set, also treats the request as a repeat of an earlier one
	// with the same content, even if that one came with a different key.
	// Only Do accepts it. With Dedup set, Value may be empty.
	Dedup *Dedup
}

// Dedup catches repeats that a key cannot: a double tap or an automatic
// resend for which the client made a new key, or sent none.
//
// Two requests are repeats when they have the same Subject, Scope and
// Content, and the second arrives within Window of the first one's response
// being saved, or while the first is still in progress. A repeat does not run
// fn: Do waits for the first request like a retry with the same key would, and
// returns its response with Replayed and Duplicate set. The repeat's own key,
// if any, stores that response, so retries of it replay the same answer.
// Once Window has passed, the same content runs again as a new request.
//
// A key is checked before the content: a retry with a completed key replays
// that key's response, however much time has passed.
//
// Content is identified by its fingerprint under Config.Secret. Rotating the
// secret forgets the requests of the last Window, so a repeat sent across the
// rotation can run again.
type Dedup struct {
	// Content is what makes two requests the same, such as the text of a
	// chat message. Normalize it first (trim, collapse spaces, fold case...)
	// if requests that differ only in such details count as repeats.
	// Nil means Key.Request.
	Content []byte
	// Window is how long a completed request catches its repeats, counted
	// from when its response is saved, so a slow request or one that waited
	// for a lock still catches them for the full Window. At least 1ms.
	Window time.Duration
}

// Response is what the operation produced and what a retry will replay.
type Response struct {
	Status  int
	Body    []byte
	Headers map[string][]string
}

// Result is the response returned by Do.
type Result struct {
	Response
	// Replayed reports whether the response came from an earlier request.
	Replayed bool
	// Duplicate reports that the earlier request was found by Key.Dedup
	// rather than by the key. A later retry of the same key replays the
	// response through the key, with Duplicate false.
	Duplicate bool
}

// Store runs idempotent operations against one table.
type Store struct {
	stmt             store.Statements
	ttl              time.Duration
	secret           []byte
	accepted         [][]byte
	lockTimeout      string // "" when Config.LockTimeout is zero
	maxKeys          int
	maxResponseBytes int
	distributed      bool
	hooks            Hooks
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
	if cfg.LockTimeout < 0 || (cfg.LockTimeout > 0 && cfg.LockTimeout < time.Millisecond) {
		return nil, errors.New("pgidem: LockTimeout must be zero or at least 1ms")
	}
	if cfg.MaxKeys == 0 {
		cfg.MaxKeys = DefaultMaxKeys
	}
	if cfg.MaxKeys < 1 {
		return nil, errors.New("pgidem: MaxKeys must not be negative")
	}
	if cfg.MaxResponseBytes < 0 {
		return nil, errors.New("pgidem: MaxResponseBytes must not be negative")
	}
	stmt, err := store.New(cfg.Table)
	if err != nil {
		return nil, err
	}
	s := &Store{stmt: stmt, ttl: cfg.TTL, secret: append([]byte(nil), cfg.Secret...),
		maxKeys: cfg.MaxKeys, maxResponseBytes: cfg.MaxResponseBytes, distributed: cfg.Distributed, hooks: cfg.Hooks}
	for _, sec := range cfg.AcceptedSecrets {
		s.accepted = append(s.accepted, append([]byte{}, sec...))
	}
	if cfg.LockTimeout > 0 {
		s.lockTimeout = strconv.FormatInt(cfg.LockTimeout.Milliseconds(), 10) + "ms"
	}
	return s, nil
}

// Do runs fn at most once per key and stores its response in tx.
//
// The caller owns tx: commit it after Do returns successfully, and roll it
// back when Do returns an error, including fn's own error.
//
// Do takes a savepoint before claiming the key. On any error, or if fn
// panics, it rolls back to that savepoint, undoing the claim and everything
// fn wrote through tx, even if fn left the transaction aborted. A panic then
// continues to the caller. A transaction committed by mistake after
// an error therefore holds neither the key nor half of fn's work, and the
// client's retry runs fn again from the start. Work done in tx before Do is
// kept. tx must be an open transaction: savepoints fail outside one.
func (s *Store) Do(ctx context.Context, tx DB, key Key, fn func(ctx context.Context) (Response, error)) (Result, error) {
	results, err := s.DoMany(ctx, tx, []Key{key}, func(ctx context.Context) ([]Response, error) {
		resp, err := fn(ctx)
		return []Response{resp}, err
	})
	if err != nil {
		return Result{}, err
	}
	return results[0], nil
}

// DoMany is Do for an operation guarded by several keys, such as a batch
// request with one key per item. It claims the keys in a fixed order, so two
// transactions using overlapping keys never deadlock on each other's keys.
//
// fn runs at most once and must return one Response per key, in the order of
// keys. Either every key replays or fn runs for all of them: keys that were
// completed by different earlier calls are reported as ErrConflict. On error,
// DoMany undoes its work as Do does.
func (s *Store) DoMany(ctx context.Context, tx DB, keys []Key, fn func(ctx context.Context) ([]Response, error)) ([]Result, error) {
	if len(keys) == 0 {
		return nil, ErrInvalidKey
	}
	if len(keys) > s.maxKeys {
		return nil, fmt.Errorf("%w: %d keys, at most %d allowed", ErrInvalidKey, len(keys), s.maxKeys)
	}
	order := make([]int, len(keys))
	for i := range keys {
		if err := validate(keys[i]); err != nil {
			return nil, err
		}
		if keys[i].Dedup != nil && len(keys) > 1 {
			return nil, fmt.Errorf("%w: Dedup is only supported with a single key", ErrInvalidKey)
		}
		order[i] = i
	}
	sort.Slice(order, func(a, b int) bool {
		ka, kb := keys[order[a]], keys[order[b]]
		if ka.Subject != kb.Subject {
			return ka.Subject < kb.Subject
		}
		return ka.Value < kb.Value
	})
	for i := 1; i < len(order); i++ {
		if prev, cur := keys[order[i-1]], keys[order[i]]; prev.Subject == cur.Subject && prev.Value == cur.Value {
			return nil, ErrInvalidKey
		}
	}

	if _, err := tx.Exec(ctx, "SAVEPOINT "+savepoint); err != nil {
		return nil, classify("savepoint", err)
	}
	undo := func() {
		// Best effort: this fails only when the connection or the
		// transaction is already broken. A canceled ctx must not skip it.
		ctx := context.WithoutCancel(ctx)
		if _, err := tx.Exec(ctx, "ROLLBACK TO SAVEPOINT "+savepoint); err == nil {
			_, _ = tx.Exec(ctx, "RELEASE SAVEPOINT "+savepoint)
		}
	}
	returned := false
	defer func() {
		if !returned {
			// fn panicked. Undo as for an error, so that a caller who
			// recovers and commits stores nothing, and let the panic go on.
			undo()
		}
	}()
	results, err := s.run(ctx, tx, keys, order, fn)
	returned = true
	if err != nil {
		undo()
		return nil, err
	}
	if _, err := tx.Exec(ctx, "RELEASE SAVEPOINT "+savepoint); err != nil {
		return nil, classify("release savepoint", err)
	}
	return results, nil
}

// savepoint is taken by DoMany before claiming keys and rolled back on error.
const savepoint = "pgidem_do"

// run claims the keys, then replays them or runs fn and saves its responses.
func (s *Store) run(ctx context.Context, tx DB, keys []Key, order []int, fn func(ctx context.Context) ([]Response, error)) ([]Result, error) {
	replay, dup, err := s.claimPhase(ctx, tx, keys, order)
	if err != nil {
		if errors.Is(err, ErrInProgress) && s.hooks.OnInProgress != nil {
			s.hooks.OnInProgress(ctx, keys[0].Scope)
		} else if errors.Is(err, ErrRetry) && s.hooks.OnRetry != nil {
			s.hooks.OnRetry(ctx, keys[0].Scope)
		}
		return nil, err
	}
	if replay != nil {
		if s.hooks.OnHit != nil {
			s.hooks.OnHit(ctx, keys[0].Scope)
		}
		return replay, nil
	}
	results := make([]Result, len(keys))
	if dup != nil && dup.row.status != nil {
		// A repeat of a completed request: answer as it did, and remember
		// that answer under this request's own key as well.
		r := dup.row
		results[0] = Result{Response: Response{Status: int(*r.status), Body: nonNil(r.body), Headers: decodeHeaders(r.headers)},
			Replayed: true, Duplicate: true}
		if keys[0].Value != "" {
			if err := s.saveAll(ctx, tx, keys, order, results); err != nil {
				return nil, err
			}
		}
		if s.hooks.OnHit != nil {
			s.hooks.OnHit(ctx, keys[0].Scope)
		}
		return results, nil
	}

	resps, err := fn(ctx)
	if err != nil {
		return nil, err
	}
	if len(resps) != len(keys) {
		return nil, fmt.Errorf("pgidem: operation returned %d responses for %d keys", len(resps), len(keys))
	}
	for _, resp := range resps {
		// The status column is an integer; a larger value would be
		// truncated and replayed wrong.
		if resp.Status < math.MinInt32 || resp.Status > math.MaxInt32 {
			return nil, fmt.Errorf("pgidem: operation returned status %d, outside the range of a 32-bit integer", resp.Status)
		}
		if s.maxResponseBytes > 0 && responseSize(resp) > s.maxResponseBytes {
			return nil, ErrResponseTooLarge
		}
	}
	for i, resp := range resps {
		// A nil slice would be stored as NULL, which means "not completed".
		resp.Body = nonNil(resp.Body)
		results[i] = Result{Response: resp}
	}
	if keys[0].Value != "" {
		if err := s.saveAll(ctx, tx, keys, order, results); err != nil {
			return nil, err
		}
	}
	if dup != nil {
		r := results[0]
		hdrJSON, err := encodeHeaders(r.Headers)
		if err != nil {
			return nil, err
		}
		if _, err := tx.Exec(ctx, s.stmt.Save, dup.key.Subject, dup.key.Value, int32(r.Status), r.Body, dup.window.Milliseconds(), hdrJSON); err != nil {
			return nil, classify("save content", err)
		}
	}
	if s.hooks.OnMiss != nil {
		s.hooks.OnMiss(ctx, keys[0].Scope)
	}
	return results, nil
}

func nonNil(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

// encodeHeaders returns the headers column for h: NULL when there are none.
func encodeHeaders(h map[string][]string) ([]byte, error) {
	if len(h) == 0 {
		return nil, nil
	}
	return json.Marshal(h)
}

func decodeHeaders(b []byte) map[string][]string {
	var h map[string][]string
	if len(b) > 0 {
		_ = json.Unmarshal(b, &h)
	}
	return h
}

// dupClaim is the content key of a request with Key.Dedup, claimed by run.
type dupClaim struct {
	key    Key
	window time.Duration
	row    row
}

// claimPhase claims the keys, applying LockTimeout around it. It returns the
// results to replay when every key is completed. Otherwise, for a request
// with Key.Dedup, it also claims the content key and returns it.
func (s *Store) claimPhase(ctx context.Context, tx DB, keys []Key, order []int) ([]Result, *dupClaim, error) {
	if s.lockTimeout != "" {
		restore, err := s.setLockTimeout(ctx, tx)
		if err != nil {
			return nil, nil, err
		}
		// Best effort: if a claim failed, the transaction is aborted and
		// DoMany's rollback to its savepoint restores the settings.
		defer restore()
	}
	// validate allows an empty Value only with Dedup, which DoMany allows
	// only for a single key: such a request has no key to claim.
	if keys[0].Value != "" {
		replay, err := s.claimKeys(ctx, tx, keys, order)
		if err != nil || replay != nil {
			return replay, nil, err
		}
	}
	if keys[0].Dedup == nil {
		return nil, nil, nil
	}
	// The content key is claimed after the request's own key. Every request
	// takes its key first and then at most this one row, so two requests
	// never wait on each other in a cycle.
	dup := s.contentKey(keys[0])
	dup.row.want = fingerprint.Sum(s.secret, dup.key.Scope, dup.key.Request)
	if err := s.claim(ctx, tx, dup.key, dup.window, &dup.row); err != nil {
		return nil, nil, err
	}
	if !s.matches(dup.key, dup.row) {
		// The value is derived from the fingerprint, so this takes a client
		// that sent a content key's value as its own key.
		if s.hooks.OnConflict != nil {
			s.hooks.OnConflict(ctx, dup.key.Scope)
		}
		return nil, nil, ErrConflict
	}
	return nil, dup, nil
}

// contentKey returns the key under which a request with Key.Dedup records
// its content. It shares the request's subject, and so its Citus shard. The
// value is the content's fingerprint: it reveals nothing without Secret.
func (s *Store) contentKey(key Key) *dupClaim {
	content := key.Dedup.Content
	if content == nil {
		content = key.Request
	}
	value := contentKeyPrefix + hex.EncodeToString(fingerprint.Sum(s.secret, key.Scope, content))
	return &dupClaim{key: Key{Subject: key.Subject, Value: value, Scope: key.Scope, Request: content}, window: key.Dedup.Window}
}

// contentKeyPrefix starts the value of every content key.
const contentKeyPrefix = "pgidem-dedup:"

// claimKeys claims the keys and returns the results to replay when all of them
// are completed, or nil when fn must run.
func (s *Store) claimKeys(ctx context.Context, tx DB, keys []Key, order []int) ([]Result, error) {
	rows := make([]row, len(keys))
	if err := s.claimAll(ctx, tx, keys, order, rows); err != nil {
		return nil, err
	}
	completed := 0
	for i := range rows {
		if !s.matches(keys[i], rows[i]) {
			if s.hooks.OnConflict != nil {
				s.hooks.OnConflict(ctx, keys[i].Scope)
			}
			return nil, ErrConflict
		}
		if rows[i].status != nil {
			completed++
		}
	}
	switch completed {
	case 0:
		return nil, nil
	case len(keys):
		results := make([]Result, len(keys))
		for i, r := range rows {
			results[i] = Result{Response: Response{Status: int(*r.status), Body: r.body, Headers: decodeHeaders(r.headers)}, Replayed: true}
		}
		return results, nil
	}
	if s.hooks.OnConflict != nil {
		s.hooks.OnConflict(ctx, keys[0].Scope)
	}
	return nil, ErrConflict
}

// batched reports whether n keys are claimed and saved with one statement
// each instead of one per key. Citus does not support the batch statements'
// INSERT ... SELECT from unnest with ON CONFLICT on a distributed table in a
// way that keeps the lock order, so distributed tables use one per key.
func (s *Store) batched(n int) bool { return n > 1 && !s.distributed }

// saveAll stores the responses of a completed operation.
func (s *Store) saveAll(ctx context.Context, tx DB, keys []Key, order []int, results []Result) error {
	if !s.batched(len(keys)) {
		for _, i := range order {
			r := results[i]
			hdrJSON, err := encodeHeaders(r.Headers)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, s.stmt.Save, keys[i].Subject, keys[i].Value, int32(r.Status), r.Body, s.ttl.Milliseconds(), hdrJSON); err != nil {
				return classify("save response", err)
			}
		}
		return nil
	}
	subjects, values := keyArrays(keys, order)
	statuses, bodies := make([]string, len(order)), make([]string, len(order))
	for j, i := range order {
		statuses[j] = strconv.Itoa(int(int32(results[i].Status)))
		bodies[j] = base64.StdEncoding.EncodeToString(results[i].Body)
	}
	n, err := tx.Exec(ctx, s.stmt.SaveMany, subjects, values, store.TextArray(statuses), store.TextArray(bodies), s.ttl.Milliseconds())
	if err != nil {
		return classify("save responses", err)
	}
	if n != int64(len(keys)) {
		return fmt.Errorf("pgidem: save responses: updated %d of %d keys", n, len(keys))
	}
	return nil
}

// keyArrays returns the subjects and values of keys in the given order, as
// array literals.
func keyArrays(keys []Key, order []int) (subjects, values string) {
	ss, vs := make([]string, len(order)), make([]string, len(order))
	for j, i := range order {
		ss[j], vs[j] = keys[i].Subject, keys[i].Value
	}
	return store.TextArray(ss), store.TextArray(vs)
}

type row struct {
	want, stored []byte
	status       *int32
	body         []byte
	headers      []byte
}

// matches reports whether the stored fingerprint was made from key's request
// with Secret or one of AcceptedSecrets.
func (s *Store) matches(key Key, r row) bool {
	if fingerprint.Equal(r.want, r.stored) {
		return true
	}
	for _, sec := range s.accepted {
		if fingerprint.Equal(fingerprint.Sum(sec, key.Scope, key.Request), r.stored) {
			return true
		}
	}
	return false
}

// claimAll claims keys in the given order.
func (s *Store) claimAll(ctx context.Context, tx DB, keys []Key, order []int, rows []row) error {
	for _, i := range order {
		rows[i].want = fingerprint.Sum(s.secret, keys[i].Scope, keys[i].Request)
	}
	if s.batched(len(keys)) {
		return s.claimMany(ctx, tx, keys, order, rows)
	}
	for _, i := range order {
		if err := s.claim(ctx, tx, keys[i], s.ttl, &rows[i]); err != nil {
			return err
		}
	}
	return nil
}

// setLockTimeout applies LockTimeout to the transaction and returns a function
// that restores the caller's setting.
func (s *Store) setLockTimeout(ctx context.Context, tx DB) (restore func(), err error) {
	if !s.distributed {
		var prev, set string
		if err := tx.QueryRow(ctx, `SELECT current_setting('lock_timeout'), set_config('lock_timeout', $1, true)`,
			s.lockTimeout).Scan(&prev, &set); err != nil {
			return nil, classify("set lock_timeout", err)
		}
		return func() { _, _ = tx.Exec(ctx, `SELECT set_config('lock_timeout', $1, true)`, prev) }, nil
	}

	// On a multi-node Citus cluster the claim waits on a worker. Citus
	// forwards SET LOCAL commands to the workers in the transaction when
	// citus.propagate_set_commands is 'local', but never set_config calls.
	var prev, prevPropagate string
	if err := tx.QueryRow(ctx, `SELECT current_setting('lock_timeout'), current_setting('citus.propagate_set_commands')`).
		Scan(&prev, &prevPropagate); err != nil {
		return nil, classify("set lock_timeout", err)
	}
	for _, stmt := range []string{
		`SET LOCAL citus.propagate_set_commands = 'local'`,
		`SET LOCAL lock_timeout = ` + quoteLiteral(s.lockTimeout),
	} {
		if _, err := tx.Exec(ctx, stmt); err != nil {
			return nil, classify("set lock_timeout", err)
		}
	}
	return func() {
		_, _ = tx.Exec(ctx, `SET LOCAL lock_timeout = `+quoteLiteral(prev))
		_, _ = tx.Exec(ctx, `SET LOCAL citus.propagate_set_commands = `+quoteLiteral(prevPropagate))
	}, nil
}

// quoteLiteral quotes s as an SQL string literal, for SET, which takes no
// parameters.
func quoteLiteral(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// claimMany is claim for several keys, with one statement to claim them and
// one to read those another request holds.
func (s *Store) claimMany(ctx context.Context, tx DB, keys []Key, order []int, rows []row) error {
	id := func(subject, value string) string { return subject + "\x00" + value }
	pending := order
	// Two attempts, as in claim. A key retried in the second attempt is
	// locked after keys that sort later; the rare deadlock this allows is
	// detected by the server and reported as ErrRetry.
	for range 2 {
		subjects, values := keyArrays(keys, pending)
		hashes := make([]string, len(pending))
		for j, i := range pending {
			hashes[j] = hex.EncodeToString(rows[i].want)
		}
		var out string
		if err := tx.QueryRow(ctx, s.stmt.ClaimMany, subjects, values, store.TextArray(hashes), s.ttl.Milliseconds()).Scan(&out); err != nil {
			return classify("claim keys", err)
		}
		var claimed [][2]string
		if err := json.Unmarshal([]byte(out), &claimed); err != nil {
			return fmt.Errorf("pgidem: claim keys: %w", err)
		}
		mine := make(map[string]bool, len(claimed))
		for _, c := range claimed {
			mine[id(c[0], c[1])] = true
		}
		var held []int
		for _, i := range pending {
			if mine[id(keys[i].Subject, keys[i].Value)] {
				rows[i].stored = rows[i].want
			} else {
				held = append(held, i)
			}
		}
		if len(held) == 0 {
			return nil
		}

		// The claim statement waited for the locks of unexpired keys; a new
		// statement sees their committed rows.
		subjects, values = keyArrays(keys, held)
		if err := tx.QueryRow(ctx, s.stmt.LoadMany, subjects, values).Scan(&out); err != nil {
			return classify("load keys", err)
		}
		var loaded []struct {
			S, K, H string
			St      *int32
			R       *string
		}
		if err := json.Unmarshal([]byte(out), &loaded); err != nil {
			return fmt.Errorf("pgidem: load keys: %w", err)
		}
		found := make(map[string]int, len(loaded))
		for j, l := range loaded {
			found[id(l.S, l.K)] = j
		}
		pending = nil
		for _, i := range held {
			j, ok := found[id(keys[i].Subject, keys[i].Value)]
			if !ok {
				pending = append(pending, i) // removed by Cleanup in between
				continue
			}
			l, r := loaded[j], &rows[i]
			var err error
			if r.stored, err = hex.DecodeString(l.H); err != nil {
				return fmt.Errorf("pgidem: load keys: %w", err)
			}
			r.status = l.St
			if l.R != nil {
				// encode(..., 'base64') wraps lines every 76 characters.
				if r.body, err = base64.StdEncoding.DecodeString(strings.ReplaceAll(*l.R, "\n", "")); err != nil {
					return fmt.Errorf("pgidem: load keys: %w", err)
				}
			}
		}
		if len(pending) == 0 {
			return nil
		}
	}
	return classify("claim keys", ErrNoRows)
}

// claim inserts or takes over the key, or reads it if another request holds it.
// ttl is how long the claimed key lives until its response is saved.
func (s *Store) claim(ctx context.Context, tx DB, key Key, ttl time.Duration, r *row) error {
	var err error
	// Two attempts: the row can be removed by Cleanup between the two
	// statements if it expired in that instant.
	for range 2 {
		err = tx.QueryRow(ctx, s.stmt.Claim, key.Subject, key.Value, r.want, ttl.Milliseconds()).
			Scan(&r.stored, &r.status, &r.body, &r.headers)
		if !errors.Is(err, ErrNoRows) {
			break
		}
		// An unexpired key exists. The claim statement waited for its lock;
		// a new statement sees the committed row.
		err = tx.QueryRow(ctx, s.stmt.Load, key.Subject, key.Value).Scan(&r.stored, &r.status, &r.body, &r.headers)
		if !errors.Is(err, ErrNoRows) {
			break
		}
	}
	if err != nil {
		return classify("claim key", err)
	}
	return nil
}

// Cleanup deletes expired keys and returns how many were removed. Run it
// periodically; db does not need to be a transaction.
//
// It deletes at most limit keys, oldest first, so a backlog is worked off in
// batches instead of in one long transaction. Keys taken over by a new
// request are never deleted. On a regular table, rows locked by in-flight
// requests are skipped. On a distributed table (Config.Distributed) Citus
// cannot skip locked rows, so Cleanup waits for a request that takes over an
// expired key in the meantime. To bound that wait, pass a transaction with a
// short lock_timeout; Cleanup then returns ErrInProgress and the next run
// picks up where this one stopped. On a multi-node cluster, also SET LOCAL
// citus.propagate_set_commands = 'local' so the timeout reaches the workers.
func (s *Store) Cleanup(ctx context.Context, db DB, limit int) (int64, error) {
	if limit < 1 {
		return 0, errors.New("pgidem: cleanup limit must be positive")
	}
	var n int64
	var err error
	if s.distributed {
		n, err = db.Exec(ctx, s.stmt.CleanupDistributed, limit)
	} else {
		n, err = db.Exec(ctx, s.stmt.Cleanup, limit)
	}
	if err != nil {
		return 0, classify("cleanup", err)
	}
	return n, nil
}

// RunCleanup periodically calls Cleanup every interval with batchSize until ctx
// is canceled. If onError is non-nil, it is called whenever Cleanup returns an
// error.
func (s *Store) RunCleanup(ctx context.Context, db DB, interval time.Duration, batchSize int, onError func(error)) {
	if interval <= 0 {
		interval = time.Minute
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := s.Cleanup(ctx, db, batchSize); err != nil && onError != nil {
				onError(err)
			}
		}
	}
}

// KeyStatus describes the current stored state of an idempotency key.
type KeyStatus struct {
	Exists    bool
	Completed bool
	Status    int
	Body      []byte
}

// Inspect returns the current stored state of (subject, key) without
// modifying or claiming it.
func (s *Store) Inspect(ctx context.Context, db DB, subject, key string) (KeyStatus, error) {
	if subject == "" || key == "" {
		return KeyStatus{}, ErrInvalidKey
	}
	var stored []byte
	var status *int32
	var body []byte
	err := db.QueryRow(ctx, s.stmt.Load, subject, key).Scan(&stored, &status, &body)
	if errors.Is(err, ErrNoRows) {
		return KeyStatus{Exists: false}, nil
	}
	if err != nil {
		return KeyStatus{}, classify("inspect key", err)
	}
	if status == nil {
		return KeyStatus{Exists: true, Completed: false}, nil
	}
	return KeyStatus{
		Exists:    true,
		Completed: true,
		Status:    int(*status),
		Body:      body,
	}, nil
}

// ErrNoTable is returned by Check when the configured table does not exist.
var ErrNoTable = errors.New("pgidem: table does not exist")

// ErrBadSchema is returned by Check when the table does not have the layout
// created by schema.SQL. The error message lists what differs.
var ErrBadSchema = errors.New("pgidem: table does not match the expected schema")

// Check verifies that db accepts writes and that the table exists with the
// layout pgidem needs: the columns of schema.SQL with their types, and a unique
// index on (subject, key), without which duplicate requests can both run.
// Columns you add are allowed if they are nullable or have a default.
//
// Call it once at startup; Do does not repeat these checks.
func (s *Store) Check(ctx context.Context, db DB) error {
	var standby, exists bool
	var problems string
	if err := db.QueryRow(ctx, s.stmt.Check).Scan(&standby, &exists, &problems); err != nil {
		return classify("check", err)
	}
	if standby {
		return ErrNotPrimary
	}
	if !exists {
		return ErrNoTable
	}
	if problems != "" {
		return fmt.Errorf("%w: %s", ErrBadSchema, problems)
	}
	return nil
}

func validate(key Key) error {
	if key.Subject == "" || len(key.Value) > MaxKeyLen || len(key.Subject) > MaxSubjectLen {
		return ErrInvalidKey
	}
	if key.Dedup == nil && key.Value == "" {
		return ErrInvalidKey
	}
	if key.Dedup != nil && key.Dedup.Window < time.Millisecond {
		return fmt.Errorf("%w: Dedup.Window must be at least 1ms", ErrInvalidKey)
	}
	// PostgreSQL text holds valid UTF-8 without NUL bytes; anything else
	// would fail in the database with a less useful error.
	if !utf8.ValidString(key.Subject) || strings.IndexByte(key.Subject, 0) >= 0 {
		return ErrInvalidKey
	}
	for i := 0; i < len(key.Value); i++ {
		// Printable ASCII only, so keys are safe to log and compare.
		if c := key.Value[i]; c < 0x21 || c > 0x7e {
			return ErrInvalidKey
		}
	}
	if len(key.Scope) > 1024 {
		return ErrInvalidKey
	}
	return nil
}

func responseSize(resp Response) int {
	n := len(resp.Body)
	for k, vals := range resp.Headers {
		n += len(k)
		for _, v := range vals {
			n += len(v)
		}
	}
	return n
}
