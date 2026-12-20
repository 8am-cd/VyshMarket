// Package service initializes the storage and lifecycle shared by both processes.
package service

import (
	"context"
	"net/http"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"vyshmarket/internal/api"
	"vyshmarket/internal/messaging"
)

type Setup func(context.Context, *pgxpool.Pool, *http.ServeMux) messaging.Handler

func Run(ctx context.Context, schema, input, output string, setup Setup) error {
	db, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}
	defer db.Close()
	initCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if _, err = db.Exec(initCtx, messaging.Schema+schema); err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		check, stop := context.WithTimeout(r.Context(), time.Second)
		defer stop()
		if err := db.Ping(check); err != nil {
			api.Unavailable(w, err)
			return
		}
		api.JSON(w, 200, map[string]string{"status": "ok"})
	})
	jobs, stop := context.WithCancel(ctx)
	defer stop()
	handle := setup(jobs, db, mux)
	messaging.Run(jobs, os.Getenv("AMQP_URL"), db, input, output, handle)
	return api.Serve(ctx, mux)
}
