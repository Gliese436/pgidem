package pgidem_test

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/Gliese436/pgidem"
)

// fakeDB emulates the pgidem table for one transaction, including a single
// savepoint. It does not model locking or expiry; those are covered by the
// integration tests.
type fakeDB struct {
	rows      map[string]*fakeRow
	savepoint map[string]fakeRow // copy taken by SAVEPOINT, nil when none
}

type fakeRow struct {
	hash   []byte
	status *int32
	body   []byte
}

func newFakeDB() *fakeDB { return &fakeDB{rows: map[string]*fakeRow{}} }

func id(args []any) string { return args[0].(string) + "\x00" + args[1].(string) }

// parseArray decodes the array literals pgidem sends for batch statements.
func parseArray(lit string) []string {
	var out []string
	for i := 1; i < len(lit)-1; i++ { // inside the braces; elements are quoted
		var b strings.Builder
		for i++; lit[i] != '"'; i++ {
			if lit[i] == '\\' {
				i++
			}
			b.WriteByte(lit[i])
		}
		out = append(out, b.String())
		i++ // the comma or closing brace
	}
	return out
}

func (f *fakeDB) QueryRow(_ context.Context, sql string, args ...any) pgidem.Row {
	switch {
	case strings.HasPrefix(sql, "WITH claimed"): // ClaimMany
		subjects, keys, hashes := parseArray(args[0].(string)), parseArray(args[1].(string)), parseArray(args[2].(string))
		claimed := [][2]string{}
		for j := range subjects {
			k := subjects[j] + "\x00" + keys[j]
			if _, ok := f.rows[k]; ok {
				continue
			}
			h, _ := hex.DecodeString(hashes[j])
			f.rows[k] = &fakeRow{hash: h}
			claimed = append(claimed, [2]string{subjects[j], keys[j]})
		}
		out, _ := json.Marshal(claimed)
		return scanner{json: string(out)}
	case strings.HasPrefix(sql, "SELECT coalesce"): // LoadMany
		subjects, keys := parseArray(args[0].(string)), parseArray(args[1].(string))
		loaded := []map[string]any{}
		for j := range subjects {
			if r, ok := f.rows[subjects[j]+"\x00"+keys[j]]; ok {
				l := map[string]any{"s": subjects[j], "k": keys[j], "h": hex.EncodeToString(r.hash), "st": r.status, "r": nil}
				if r.body != nil {
					l["r"] = base64.StdEncoding.EncodeToString(r.body)
				}
				loaded = append(loaded, l)
			}
		}
		out, _ := json.Marshal(loaded)
		return scanner{json: string(out)}
	case strings.HasPrefix(sql, "INSERT"):
		if _, ok := f.rows[id(args)]; ok {
			return scanner{err: pgidem.ErrNoRows}
		}
		r := &fakeRow{hash: args[2].([]byte)}
		f.rows[id(args)] = r
		return scanner{row: r}
	case strings.HasPrefix(sql, "SELECT"):
		if r, ok := f.rows[id(args)]; ok {
			return scanner{row: r}
		}
		return scanner{err: pgidem.ErrNoRows}
	}
	return scanner{err: errors.New("unexpected query")}
}

func (f *fakeDB) Exec(_ context.Context, sql string, args ...any) (int64, error) {
	switch {
	case strings.HasPrefix(sql, "SAVEPOINT"):
		f.savepoint = map[string]fakeRow{}
		for k, r := range f.rows {
			f.savepoint[k] = *r
		}
		return 0, nil
	case strings.HasPrefix(sql, "ROLLBACK TO SAVEPOINT"):
		f.rows = map[string]*fakeRow{}
		for k, r := range f.savepoint {
			f.rows[k] = &r
		}
		return 0, nil
	case strings.HasPrefix(sql, "RELEASE SAVEPOINT"):
		f.savepoint = nil
		return 0, nil
	case strings.HasPrefix(sql, "UPDATE") && strings.Contains(sql, "unnest"): // SaveMany
		subjects, keys := parseArray(args[0].(string)), parseArray(args[1].(string))
		statuses, bodies := parseArray(args[2].(string)), parseArray(args[3].(string))
		for j := range subjects {
			r := f.rows[subjects[j]+"\x00"+keys[j]]
			n, _ := strconv.Atoi(statuses[j])
			status := int32(n)
			r.status = &status
			r.body, _ = base64.StdEncoding.DecodeString(bodies[j])
		}
		return int64(len(subjects)), nil
	case !strings.HasPrefix(sql, "UPDATE"):
		return 0, errors.New("unexpected exec")
	}
	r := f.rows[id(args)]
	status := args[2].(int32)
	r.status, r.body = &status, args[3].([]byte)
	return 1, nil
}

type scanner struct {
	row  *fakeRow
	json string // result of a batch statement
	err  error
}

func (s scanner) Scan(dest ...any) error {
	if s.err != nil {
		return s.err
	}
	if s.row == nil {
		*dest[0].(*string) = s.json
		return nil
	}
	*dest[0].(*[]byte) = s.row.hash
	*dest[1].(**int32) = s.row.status
	*dest[2].(*[]byte) = s.row.body
	return nil
}

func newStore(t *testing.T) *pgidem.Store {
	t.Helper()
	s, err := pgidem.New(pgidem.Config{Secret: []byte("test-secret")})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestDoRunsOnceAndReplays(t *testing.T) {
	s, db, ctx := newStore(t), newFakeDB(), context.Background()
	key := pgidem.Key{Subject: "u1", Value: "k1", Scope: "orders.create", Request: []byte(`{"amount":100}`)}
	calls := 0
	fn := func(context.Context) (pgidem.Response, error) {
		calls++
		return pgidem.Response{Status: 201, Body: []byte(`{"id":1}`)}, nil
	}

	first, err := s.Do(ctx, db, key, fn)
	if err != nil || first.Replayed || first.Status != 201 {
		t.Fatalf("first: %+v %v", first, err)
	}
	second, err := s.Do(ctx, db, key, fn)
	if err != nil || !second.Replayed || second.Status != 201 || string(second.Body) != `{"id":1}` {
		t.Fatalf("second: %+v %v", second, err)
	}
	if calls != 1 {
		t.Fatalf("fn ran %d times, want 1", calls)
	}
}

func TestDoConflict(t *testing.T) {
	s, db, ctx := newStore(t), newFakeDB(), context.Background()
	ok := func(context.Context) (pgidem.Response, error) { return pgidem.Response{Status: 200}, nil }
	key := pgidem.Key{Subject: "u1", Value: "k1", Scope: "orders.create", Request: []byte("a")}
	if _, err := s.Do(ctx, db, key, ok); err != nil {
		t.Fatal(err)
	}

	changedBody := key
	changedBody.Request = []byte("b")
	if _, err := s.Do(ctx, db, changedBody, ok); !errors.Is(err, pgidem.ErrConflict) {
		t.Fatalf("different request: %v, want ErrConflict", err)
	}
	changedScope := key
	changedScope.Scope = "coupons.redeem"
	if _, err := s.Do(ctx, db, changedScope, ok); !errors.Is(err, pgidem.ErrConflict) {
		t.Fatalf("different scope: %v, want ErrConflict", err)
	}
	otherSubject := key
	otherSubject.Subject = "u2"
	if res, err := s.Do(ctx, db, otherSubject, ok); err != nil || res.Replayed {
		t.Fatalf("other subject must not share keys: %+v %v", res, err)
	}
}

// #13: rotating Secret through AcceptedSecrets keeps stored keys replayable
// in both directions of a rolling deploy.
func TestSecretRotation(t *testing.T) {
	ctx := context.Background()
	oldSecret, newSecret := []byte("old-secret"), []byte("new-secret")
	store := func(secret []byte, accepted ...[]byte) *pgidem.Store {
		t.Helper()
		s, err := pgidem.New(pgidem.Config{Secret: secret, AcceptedSecrets: accepted})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	var (
		before   = store(oldSecret)            // before the rotation
		prepared = store(oldSecret, newSecret) // step 1
		rotated  = store(newSecret, oldSecret) // step 2
		after    = store(newSecret)            // step 3
	)
	key := func(v string) pgidem.Key {
		return pgidem.Key{Subject: "u1", Value: v, Scope: "orders.create", Request: []byte("a")}
	}
	created := func(context.Context) (pgidem.Response, error) { return pgidem.Response{Status: 201}, nil }

	for _, tc := range []struct {
		name          string
		writer, retry *pgidem.Store
		want          error
	}{
		{"step 2 replays keys from before", before, rotated, nil},
		{"step 1 replays keys from step 2", rotated, prepared, nil},
		{"step 2 replays keys from step 1", prepared, rotated, nil},
		{"without step 1 old instances conflict", rotated, before, pgidem.ErrConflict},
		{"after step 3 old keys conflict", before, after, pgidem.ErrConflict},
	} {
		db := newFakeDB()
		if _, err := tc.writer.Do(ctx, db, key("k"), created); err != nil {
			t.Fatalf("%s: first: %v", tc.name, err)
		}
		res, err := tc.retry.Do(ctx, db, key("k"), created)
		if !errors.Is(err, tc.want) || (err == nil && !res.Replayed) {
			t.Errorf("%s: got %+v %v, want replay or %v", tc.name, res, err, tc.want)
		}
	}

	// An accepted secret never hides a real conflict.
	db := newFakeDB()
	if _, err := before.Do(ctx, db, key("k"), created); err != nil {
		t.Fatal(err)
	}
	changed := key("k")
	changed.Request = []byte("b")
	if _, err := rotated.Do(ctx, db, changed, created); !errors.Is(err, pgidem.ErrConflict) {
		t.Fatalf("different request: %v, want ErrConflict", err)
	}
}

func TestDoEmptyBodyIsCompleted(t *testing.T) {
	s, db, ctx := newStore(t), newFakeDB(), context.Background()
	key := pgidem.Key{Subject: "u1", Value: "k1"}
	noContent := func(context.Context) (pgidem.Response, error) { return pgidem.Response{Status: 204}, nil }
	if _, err := s.Do(ctx, db, key, noContent); err != nil {
		t.Fatal(err)
	}
	res, err := s.Do(ctx, db, key, func(context.Context) (pgidem.Response, error) {
		t.Fatal("fn must not run again")
		return pgidem.Response{}, nil
	})
	if err != nil || !res.Replayed || res.Status != 204 {
		t.Fatalf("replay: %+v %v", res, err)
	}
}

// #17: a failed operation leaves no key behind, even without a rollback.
func TestDoFailureUndoesClaim(t *testing.T) {
	s, db, ctx := newStore(t), newFakeDB(), context.Background()
	if _, err := s.Do(ctx, db, pgidem.Key{Subject: "u1", Value: "done"}, func(context.Context) (pgidem.Response, error) {
		return pgidem.Response{Status: 201}, nil
	}); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("boom")
	if _, err := s.Do(ctx, db, pgidem.Key{Subject: "u1", Value: "failed"}, func(context.Context) (pgidem.Response, error) {
		return pgidem.Response{}, boom
	}); !errors.Is(err, boom) {
		t.Fatalf("got %v, want the operation's error", err)
	}
	if _, err := s.DoMany(ctx, db, []pgidem.Key{{Subject: "u1", Value: "a"}, {Subject: "u1", Value: "b"}},
		func(context.Context) ([]pgidem.Response, error) { return []pgidem.Response{{Status: 201}}, nil }); err == nil {
		t.Fatal("wrong number of responses accepted")
	}
	if len(db.rows) != 1 || db.rows["u1\x00done"] == nil || db.savepoint != nil {
		t.Fatalf("rows after failures: %v, savepoint %v; want only the completed key", db.rows, db.savepoint)
	}
}

// A panicking operation is undone like a failed one, then the panic goes on.
func TestDoPanicUndoesClaim(t *testing.T) {
	s, db, ctx := newStore(t), newFakeDB(), context.Background()
	func() {
		defer func() {
			if r := recover(); r != "boom" {
				t.Fatalf("recovered %v, want the operation's panic", r)
			}
		}()
		_, _ = s.Do(ctx, db, pgidem.Key{Subject: "u1", Value: "k1"}, func(context.Context) (pgidem.Response, error) {
			panic("boom")
		})
	}()
	if len(db.rows) != 0 || db.savepoint != nil {
		t.Fatalf("rows after panic: %v, savepoint %v; want none", db.rows, db.savepoint)
	}
}

func TestDoInvalidKey(t *testing.T) {
	s, ctx := newStore(t), context.Background()
	for _, key := range []pgidem.Key{
		{Subject: "", Value: "k"},
		{Subject: "u", Value: ""},
		{Subject: "u", Value: "has space"},
		{Subject: "u", Value: strings.Repeat("k", pgidem.MaxKeyLen+1)},
		{Subject: strings.Repeat("s", pgidem.MaxSubjectLen+1), Value: "k"},
		{Subject: "nul\x00byte", Value: "k"},
		{Subject: "bad utf-8 \xff", Value: "k"},
	} {
		if _, err := s.Do(ctx, newFakeDB(), key, nil); !errors.Is(err, pgidem.ErrInvalidKey) {
			t.Errorf("%q/%q: %v, want ErrInvalidKey", key.Subject, key.Value, err)
		}
	}
}

// #16: DoMany refuses batches over MaxKeys before touching the database.
func TestDoManyMaxKeys(t *testing.T) {
	ctx := context.Background()
	keys := func(n int) []pgidem.Key {
		out := make([]pgidem.Key, n)
		for i := range out {
			out[i] = pgidem.Key{Subject: "u1", Value: "k" + strconv.Itoa(i)}
		}
		return out
	}
	responses := func(n int) func(context.Context) ([]pgidem.Response, error) {
		return func(context.Context) ([]pgidem.Response, error) { return make([]pgidem.Response, n), nil }
	}

	def := newStore(t)
	if _, err := def.DoMany(ctx, newFakeDB(), keys(pgidem.DefaultMaxKeys), responses(pgidem.DefaultMaxKeys)); err != nil {
		t.Fatalf("DefaultMaxKeys keys: %v", err)
	}
	db := newFakeDB()
	if _, err := def.DoMany(ctx, db, keys(pgidem.DefaultMaxKeys+1), responses(pgidem.DefaultMaxKeys+1)); !errors.Is(err, pgidem.ErrInvalidKey) {
		t.Fatalf("DefaultMaxKeys+1 keys: %v, want ErrInvalidKey", err)
	}
	if len(db.rows) != 0 {
		t.Fatalf("%d keys claimed by a rejected batch", len(db.rows))
	}

	small, err := pgidem.New(pgidem.Config{MaxKeys: 2})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := small.DoMany(ctx, newFakeDB(), keys(3), responses(3)); !errors.Is(err, pgidem.ErrInvalidKey) {
		t.Fatalf("MaxKeys 2, 3 keys: %v, want ErrInvalidKey", err)
	}
	if _, err := pgidem.New(pgidem.Config{MaxKeys: -1}); err == nil {
		t.Fatal("negative MaxKeys accepted")
	}
}

func TestDoLongestKeyAccepted(t *testing.T) {
	s, ctx := newStore(t), context.Background()
	key := pgidem.Key{Subject: strings.Repeat("주", pgidem.MaxSubjectLen/3), Value: strings.Repeat("k", pgidem.MaxKeyLen)}
	if _, err := s.Do(ctx, newFakeDB(), key, func(context.Context) (pgidem.Response, error) { return pgidem.Response{Status: 201}, nil }); err != nil {
		t.Fatal(err)
	}
}

// A status that does not fit the integer column is refused instead of being
// stored truncated, and nothing is left behind.
func TestDoStatusOutOfRange(t *testing.T) {
	s, db, ctx := newStore(t), newFakeDB(), context.Background()
	for _, status := range []int{math.MaxInt32 + 1, math.MinInt32 - 1} {
		_, err := s.Do(ctx, db, pgidem.Key{Subject: "u1", Value: "k" + strconv.Itoa(status)}, func(context.Context) (pgidem.Response, error) {
			return pgidem.Response{Status: status}, nil
		})
		if err == nil || !strings.Contains(err.Error(), "32-bit") {
			t.Errorf("status %d: %v, want a range error", status, err)
		}
	}
	if len(db.rows) != 0 {
		t.Fatalf("%d keys left behind", len(db.rows))
	}
}

func TestNewRejectsBadTable(t *testing.T) {
	for _, table := range []string{"a.b.c", ".x", "x."} {
		if _, err := pgidem.New(pgidem.Config{Table: table}); err == nil {
			t.Errorf("table %q accepted", table)
		}
	}
}
