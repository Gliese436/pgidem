package integration

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Gliese436/pgidem"
	"github.com/Gliese436/pgidem/internal/pgtest"
)

var benchSeq atomic.Int64

// benchKeys returns n keys never used before.
func benchKeys(n int) []pgidem.Key {
	base := benchSeq.Add(int64(n))
	keys := make([]pgidem.Key, n)
	for i := range keys {
		keys[i] = pgidem.Key{Subject: "s" + strconv.Itoa(i%7), Value: "k" + strconv.FormatInt(base+int64(i), 10)}
	}
	return keys
}

// BenchmarkDoMany measures one DoMany transaction (BEGIN to COMMIT) with new
// keys, and replaying them.
func BenchmarkDoMany(b *testing.B) {
	db, ctx := pgtest.New(b), context.Background()
	s, err := pgidem.New(pgidem.Config{Table: db.Table, TTL: time.Hour, MaxKeys: 1000})
	if err != nil {
		b.Fatal(err)
	}
	for _, n := range []int{1, 10, 100, 1000} {
		bodies := make([]string, n)
		b.Run("new/keys="+strconv.Itoa(n), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				if _, err := doMany(ctx, db, s, benchKeys(n), bodies, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
		keys := benchKeys(n)
		if _, err := doMany(ctx, db, s, keys, bodies, nil); err != nil {
			b.Fatal(err)
		}
		b.Run("replay/keys="+strconv.Itoa(n), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				if _, err := doMany(ctx, db, s, keys, bodies, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
