package pgidem_test

import (
	"context"
	"log"
	"time"

	"github.com/Gliese436/pgidem"
)

func ExampleHooks() {
	_, _ = pgidem.New(pgidem.Config{
		Secret: []byte("0123456789abcdef0123456789abcdef"),
		Hooks: pgidem.Hooks{
			OnHit:        func(_ context.Context, scope string) { log.Printf("hit: %s", scope) },
			OnMiss:       func(_ context.Context, scope string) { log.Printf("miss: %s", scope) },
			OnConflict:   func(_ context.Context, scope string) { log.Printf("conflict: %s", scope) },
			OnInProgress: func(_ context.Context, scope string) { log.Printf("in-progress: %s", scope) },
			OnRetry:      func(_ context.Context, scope string) { log.Printf("retry: %s", scope) },
			OnCleanup:    func(_ context.Context, deleted int64) { log.Printf("cleanup: %d", deleted) },
		},
	})
}

func ExampleStore_Inspect() {
	var store *pgidem.Store
	var db pgidem.DB
	ctx := context.Background()

	status, err := store.Inspect(ctx, db, "user-1", "pay-123")
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("exists=%v completed=%v status=%d", status.Exists, status.Completed, status.Status)
}

func ExampleStore_RunCleanup() {
	var store *pgidem.Store
	var db pgidem.DB
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go store.RunCleanup(ctx, db, time.Minute, 500, func(err error) {
		log.Printf("cleanup error: %v", err)
	})
}
