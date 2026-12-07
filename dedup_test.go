package pgidem_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Gliese436/pgidem"
)

// fakeDB emulates the pgidem table for single-key calls in one transaction,
// including one savepoint. It does not model locking or expiry; the
// integration tests cover those.
type fakeDB struct {
	rows      map[string]*fakeRow
	savepoint map[string]fakeRow
}

type fakeRow struct {
	hash    []byte
	status  *int32
	body    []byte
	headers []byte
}

func newFakeDB() *fakeDB { return &fakeDB{rows: map[string]*fakeRow{}} }

func rowID(args []any) string { return args[0].(string) + "\x00" + args[1].(string) }

func (f *fakeDB) QueryRow(_ context.Context, sql string, args ...any) pgidem.Row {
	r, ok := f.rows[rowID(args)]
	switch {
	case strings.HasPrefix(sql, "INSERT"): // Claim
		if ok {
			return fakeScan{err: pgidem.ErrNoRows}
		}
		r = &fakeRow{hash: args[2].([]byte)}
		f.rows[rowID(args)] = r
		return fakeScan{row: r}
	case strings.HasPrefix(sql, "SELECT") && ok: // Load
		return fakeScan{row: r}
	case strings.HasPrefix(sql, "SELECT"):
		return fakeScan{err: pgidem.ErrNoRows}
	}
	return fakeScan{err: errors.New("unexpected query: " + sql)}
}

func (f *fakeDB) Exec(_ context.Context, sql string, args ...any) (int64, error) {
	switch {
	case strings.HasPrefix(sql, "SAVEPOINT"):
		f.savepoint = map[string]fakeRow{}
		for k, r := range f.rows {
			f.savepoint[k] = *r
		}
	case strings.HasPrefix(sql, "ROLLBACK TO SAVEPOINT"):
		f.rows = map[string]*fakeRow{}
		for k, r := range f.savepoint {
			f.rows[k] = &r
		}
	case strings.HasPrefix(sql, "RELEASE SAVEPOINT"):
		f.savepoint = nil
	case strings.HasPrefix(sql, "UPDATE"): // Save
		r := f.rows[rowID(args)]
		status := args[2].(int32)
		r.status, r.body = &status, args[3].([]byte)
		r.headers, _ = args[5].([]byte)
		return 1, nil
	default:
		return 0, errors.New("unexpected exec: " + sql)
	}
	return 0, nil
}

type fakeScan struct {
	row *fakeRow
	err error
}

func (s fakeScan) Scan(dest ...any) error {
	if s.err != nil {
		return s.err
	}
	*dest[0].(*[]byte) = s.row.hash
	*dest[1].(**int32) = s.row.status
	*dest[2].(*[]byte) = s.row.body
	*dest[3].(*[]byte) = s.row.headers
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

func message(value, text string) pgidem.Key {
	return pgidem.Key{Subject: "u1", Value: value, Scope: "messages.create", Request: []byte(`{"text":"` + text + `"}`),
		Dedup: &pgidem.Dedup{Content: []byte(text), Window: 3 * time.Second}}
}

// counter returns an operation that answers with its call count.
func counter(calls *int) func(context.Context) (pgidem.Response, error) {
	return func(context.Context) (pgidem.Response, error) {
		*calls++
		return pgidem.Response{Status: 201, Body: []byte{byte('0' + *calls)}}, nil
	}
}

// Scenario 16: a repeat under a new key replays the first response, and the
// new key keeps it for its own retries.
func TestDedupNewKeyReplays(t *testing.T) {
	s, db, ctx := newStore(t), newFakeDB(), context.Background()
	calls := 0
	first, err := s.Do(ctx, db, message("k1", "hello"), counter(&calls))
	if err != nil || first.Replayed || first.Duplicate {
		t.Fatalf("first: %+v %v", first, err)
	}
	second, err := s.Do(ctx, db, message("k2", "hello"), counter(&calls))
	if err != nil || !second.Replayed || !second.Duplicate || second.Status != 201 || string(second.Body) != "1" {
		t.Fatalf("second: %+v %v", second, err)
	}
	retry, err := s.Do(ctx, db, message("k2", "hello"), counter(&calls))
	if err != nil || !retry.Replayed || retry.Duplicate || string(retry.Body) != "1" {
		t.Fatalf("retry of the second key: %+v %v", retry, err)
	}
	if calls != 1 {
		t.Fatalf("fn ran %d times, want 1", calls)
	}
}

// Scenario 16 without keys: Dedup alone guards the request.
func TestDedupWithoutKey(t *testing.T) {
	s, db, ctx := newStore(t), newFakeDB(), context.Background()
	calls := 0
	for i := range 2 {
		res, err := s.Do(ctx, db, message("", "hello"), counter(&calls))
		if err != nil || res.Replayed != (i == 1) || string(res.Body) != "1" {
			t.Fatalf("request %d: %+v %v", i, res, err)
		}
	}
	if calls != 1 {
		t.Fatalf("fn ran %d times, want 1", calls)
	}
}

// Scenario 20: other content, scope or subject is not a repeat; nil Content
// falls back to Request.
func TestDedupDistinguishes(t *testing.T) {
	s, db, ctx := newStore(t), newFakeDB(), context.Background()
	calls := 0
	base := message("", "hello")
	otherText := message("", "bye")
	otherScope := base
	otherScope.Scope = "notes.create"
	otherSubject := base
	otherSubject.Subject = "u2"
	for _, key := range []pgidem.Key{base, otherText, otherScope, otherSubject} {
		if res, err := s.Do(ctx, db, key, counter(&calls)); err != nil || res.Replayed {
			t.Fatalf("%+v: %+v %v", key, res, err)
		}
	}

	byRequest := pgidem.Key{Subject: "u1", Scope: "messages.create", Request: []byte("raw"), Dedup: &pgidem.Dedup{Window: time.Second}}
	if _, err := s.Do(ctx, db, byRequest, counter(&calls)); err != nil {
		t.Fatal(err)
	}
	if res, err := s.Do(ctx, db, byRequest, counter(&calls)); err != nil || !res.Duplicate {
		t.Fatalf("same Request with nil Content: %+v %v", res, err)
	}
	if calls != 5 {
		t.Fatalf("fn ran %d times, want 5", calls)
	}
}

// The key is checked first: a completed key replays even when its content
// would not, and a reused key with other content is still a conflict.
func TestDedupKeyFirst(t *testing.T) {
	s, db, ctx := newStore(t), newFakeDB(), context.Background()
	calls := 0
	if _, err := s.Do(ctx, db, message("k1", "hello"), counter(&calls)); err != nil {
		t.Fatal(err)
	}
	res, err := s.Do(ctx, db, message("k1", "hello"), counter(&calls))
	if err != nil || !res.Replayed || res.Duplicate {
		t.Fatalf("retry: %+v %v", res, err)
	}
	if _, err := s.Do(ctx, db, message("k1", "bye"), counter(&calls)); !errors.Is(err, pgidem.ErrConflict) {
		t.Fatalf("key reused with other content: %v, want ErrConflict", err)
	}
}

// Scenario 19: a failed request records neither its key nor its content.
func TestDedupFailureUndoesBoth(t *testing.T) {
	s, db, ctx := newStore(t), newFakeDB(), context.Background()
	boom := errors.New("boom")
	if _, err := s.Do(ctx, db, message("k1", "hello"), func(context.Context) (pgidem.Response, error) {
		return pgidem.Response{}, boom
	}); !errors.Is(err, boom) {
		t.Fatalf("got %v, want the operation's error", err)
	}
	if len(db.rows) != 0 {
		t.Fatalf("rows after failure: %v, want none", db.rows)
	}
	calls := 0
	if res, err := s.Do(ctx, db, message("k2", "hello"), counter(&calls)); err != nil || res.Replayed {
		t.Fatalf("after failure: %+v %v", res, err)
	}
}

func TestDedupInvalid(t *testing.T) {
	s, ctx := newStore(t), context.Background()
	noWindow := message("k1", "hello")
	noWindow.Dedup = &pgidem.Dedup{Content: []byte("hello")}
	if _, err := s.Do(ctx, newFakeDB(), noWindow, nil); !errors.Is(err, pgidem.ErrInvalidKey) {
		t.Errorf("zero Window: %v, want ErrInvalidKey", err)
	}
	if _, err := s.DoMany(ctx, newFakeDB(), []pgidem.Key{message("k1", "a"), message("k2", "b")}, nil); !errors.Is(err, pgidem.ErrInvalidKey) {
		t.Errorf("DoMany with Dedup: %v, want ErrInvalidKey", err)
	}
	if _, err := s.DoMany(ctx, newFakeDB(), []pgidem.Key{message("", "a"), {Subject: "u1", Value: "k2"}}, nil); !errors.Is(err, pgidem.ErrInvalidKey) {
		t.Errorf("DoMany with an empty Value: %v, want ErrInvalidKey", err)
	}
}

// lostRowDB is a fakeDB whose claimed row disappears before the save.
type lostRowDB struct{ *fakeDB }

func (d lostRowDB) Exec(ctx context.Context, sql string, args ...any) (int64, error) {
	if strings.HasPrefix(sql, "UPDATE") {
		return 0, nil
	}
	return d.fakeDB.Exec(ctx, sql, args...)
}

// A save that updates no row is an error: reporting success would let a
// retry run the operation a second time.
func TestSaveOfLostRowFails(t *testing.T) {
	s, calls := newStore(t), 0
	_, err := s.Do(context.Background(), lostRowDB{newFakeDB()}, pgidem.Key{Subject: "u1", Value: "k1"}, counter(&calls))
	if err == nil || !strings.Contains(err.Error(), "updated 0 rows") {
		t.Fatalf("got %v, want an error about 0 updated rows", err)
	}
}
