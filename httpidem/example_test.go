package httpidem_test

import (
	"context"
	"net/http"

	"github.com/Gliese436/pgidem"
	"github.com/Gliese436/pgidem/httpidem"
)

func ExampleMiddleware() {
	var store *pgidem.Store
	var beginTx func(context.Context) (httpidem.Tx, error)

	mw := httpidem.Middleware(httpidem.Config{
		Store:   store,
		BeginTx: beginTx,
		Subject: func(r *http.Request) (string, error) {
			return r.Header.Get("X-User-ID"), nil
		},
	})

	mux := http.NewServeMux()
	mux.Handle("POST /payments", mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
	})))
}
