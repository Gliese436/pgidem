package integration

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/Gliese436/pgidem"
	"github.com/Gliese436/pgidem/internal/pgtest"
	"github.com/Gliese436/pgidem/pgxidem"
	"github.com/jackc/pgx/v5/pgxpool"
)

// BenchmarkDuplicateStorm measures how duplicates of one slow request affect
// requests for other keys when they share a small connection pool (#3).
//
// One request holds a key for holdFor. Meanwhile dups requests with the same
// key and others requests with distinct keys start. The benchmark reports the
// p95 and max latency of the other requests, and how many duplicates ended
// with ErrInProgress. Run it with:
//
//	go test -run x -bench DuplicateStorm -benchtime 3x ./test/integration/
func BenchmarkDuplicateStorm(b *testing.B) {
	const (
		poolSize = 10
		holdFor  = 300 * time.Millisecond
		others   = 20
	)
	db, ctx := pgtest.New(b), context.Background()
	cfg, err := pgxpool.ParseConfig(db.URL)
	if err != nil {
		b.Fatal(err)
	}
	cfg.MaxConns = poolSize
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer pool.Close()

	run := func(s *pgidem.Store, key pgidem.Key, hold time.Duration) error {
		tx, err := pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit
		if _, err := s.Do(ctx, pgxidem.Wrap(tx), key, func(context.Context) (pgidem.Response, error) {
			time.Sleep(hold)
			return ok(201, ""), nil
		}); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}

	for _, lockTimeout := range []time.Duration{0, 100 * time.Millisecond, time.Millisecond} {
		s, err := pgidem.New(pgidem.Config{Table: db.Table, TTL: time.Hour, LockTimeout: lockTimeout})
		if err != nil {
			b.Fatal(err)
		}
		for _, dups := range []int{5, 20, 50} {
			b.Run(fmt.Sprintf("lockTimeout=%v/dups=%d", lockTimeout, dups), func(b *testing.B) {
				var latencies []time.Duration
				inProgress := 0
				for i := 0; i < b.N; i++ {
					round := strconv.Itoa(i) + "-" + strconv.Itoa(dups) + "-" + lockTimeout.String()
					hot := pgidem.Key{Subject: "hot", Value: "k" + round}
					var wg sync.WaitGroup
					var mu sync.Mutex
					wg.Add(1)
					go func() { defer wg.Done(); _ = run(s, hot, holdFor) }()
					time.Sleep(20 * time.Millisecond) // the holder owns the key
					for range dups {
						wg.Add(1)
						go func() {
							defer wg.Done()
							if err := run(s, hot, 0); errors.Is(err, pgidem.ErrInProgress) {
								mu.Lock()
								inProgress++
								mu.Unlock()
							}
						}()
					}
					time.Sleep(20 * time.Millisecond) // duplicates are queued
					for j := range others {
						wg.Add(1)
						go func() {
							defer wg.Done()
							start := time.Now()
							key := pgidem.Key{Subject: "other", Value: "k" + round + "-" + strconv.Itoa(j)}
							if err := run(s, key, 0); err != nil {
								b.Error(err)
							}
							mu.Lock()
							latencies = append(latencies, time.Since(start))
							mu.Unlock()
						}()
					}
					wg.Wait()
				}
				slices.Sort(latencies)
				p95 := latencies[len(latencies)*95/100]
				b.ReportMetric(float64(p95.Microseconds())/1000, "other-p95-ms")
				b.ReportMetric(float64(latencies[len(latencies)-1].Microseconds())/1000, "other-max-ms")
				b.ReportMetric(float64(inProgress)/float64(b.N*dups), "dup-inprogress-ratio")
			})
		}
	}
}
