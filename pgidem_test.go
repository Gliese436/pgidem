package pgidem

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

type unitMockRow struct {
	scan func(dest ...any) error
}

func (r unitMockRow) Scan(dest ...any) error { return r.scan(dest...) }

type unitMockDB struct {
	completed bool
	status    int32
	body      []byte
	hash      []byte
	deleted   int64
}

func (m *unitMockDB) Exec(_ context.Context, query string, args ...any) (int64, error) {
	if strings.Contains(query, "SET status") && len(args) >= 4 {
		switch s := args[2].(type) {
		case int:
			m.status = int32(s)
		case int32:
			m.status = s
		}
		if b, ok := args[3].([]byte); ok {
			m.body = append([]byte(nil), b...)
		}
		m.completed = true
		return 1, nil
	}
	d := m.deleted
	m.deleted = 0
	return d, nil
}

func (m *unitMockDB) QueryRow(_ context.Context, query string, args ...any) Row {
	return unitMockRow{scan: func(dest ...any) error {
		if strings.Contains(query, "INSERT INTO") && len(args) >= 3 && m.hash == nil {
			if h, ok := args[2].([]byte); ok {
				m.hash = append([]byte(nil), h...)
			}
		}
		*(dest[0].(*[]byte)) = append([]byte(nil), m.hash...)
		if m.completed {
			s := m.status
			*(dest[1].(**int32)) = &s
			*(dest[2].(*[]byte)) = append([]byte(nil), m.body...)
		} else {
			*(dest[1].(**int32)) = nil
			*(dest[2].(*[]byte)) = nil
		}
		if len(dest) > 3 {
			*(dest[3].(*[]byte)) = nil
		}
		return nil
	}}
}

func TestStore_MaxResponseBytesAndHooks(t *testing.T) {
	var hits, misses int
	s, err := New(Config{
		TTL:              time.Minute,
		Secret:           []byte("test-secret-0123456789abcdef0123"),
		MaxResponseBytes: 4,
		Hooks: Hooks{
			OnHit:  func(context.Context, string) { hits++ },
			OnMiss: func(context.Context, string) { misses++ },
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	db := &unitMockDB{}
	key := Key{Subject: "u1", Value: "k1", Scope: "POST /x", Request: []byte("a")}

	// Exceeds MaxResponseBytes (5 > 4).
	_, err = s.Do(context.Background(), db, key, func(context.Context) (Response, error) {
		return Response{Status: 200, Body: []byte("12345")}, nil
	})
	if !errors.Is(err, ErrResponseTooLarge) {
		t.Fatalf("expected ErrResponseTooLarge, got %v", err)
	}

	// Within MaxResponseBytes.
	db = &unitMockDB{}
	res, err := s.Do(context.Background(), db, key, func(context.Context) (Response, error) {
		return Response{Status: 201, Body: []byte("ok")}, nil
	})
	if err != nil || res.Status != 201 || misses != 1 {
		t.Fatalf("unexpected execute result: err=%v status=%d misses=%d", err, res.Status, misses)
	}

	// Replay.
	res, err = s.Do(context.Background(), db, key, func(context.Context) (Response, error) {
		t.Fatal("should not execute on replay")
		return Response{}, nil
	})
	if err != nil || res.Status != 201 || hits != 1 {
		t.Fatalf("unexpected replay result: err=%v status=%d hits=%d", err, res.Status, hits)
	}
}

func TestStore_RunCleanupStopsOnCancel(t *testing.T) {
	s, err := New(Config{
		TTL:    time.Minute,
		Secret: []byte("test-secret-0123456789abcdef0123"),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	db := &unitMockDB{deleted: 2}
	n, err := s.Cleanup(context.Background(), db, 100)
	if err != nil || n != 2 {
		t.Fatalf("expected Cleanup=2, nil; got %d, %v", n, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	s.RunCleanup(ctx, db, 10*time.Millisecond, 100, func(err error) {
		t.Errorf("unexpected cleanup err: %v", err)
	})
}
