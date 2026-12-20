package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"syscall"
	"time"
)

var (
	UserID  = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)
	OrderID = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
)

const MaxAmount int64 = 1_000_000_000_000

func JSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		log.Print(err)
	}
}

func Error(w http.ResponseWriter, status int, msg string) {
	JSON(w, status, map[string]string{"error": msg})
}

func Unavailable(w http.ResponseWriter, err error) {
	log.Print(err)
	Error(w, 503, "service unavailable")
}

func Decode(w http.ResponseWriter, r *http.Request, target any) bool {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
	d.DisallowUnknownFields()
	if d.Decode(target) != nil || d.Decode(new(any)) != io.EOF {
		Error(w, 400, "expected one valid JSON object (max 8 KiB)")
		return false
	}
	return true
}

func WithUser(h func(http.ResponseWriter, *http.Request, string)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-User-ID")
		if len(r.Header.Values("X-User-ID")) != 1 || !UserID.MatchString(id) {
			Error(w, 400, "X-User-ID must match [a-zA-Z0-9_-]{1,64}")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		h(w, r.WithContext(ctx), id)
	}
}

// Process also serves as its own health probe in the scratch image.
func Process(run func(context.Context) error) {
	if len(os.Args) == 2 && os.Args[1] == "-health" {
		c := http.Client{Timeout: 2 * time.Second}
		resp, err := c.Get("http://127.0.0.1:8080/health")
		if err != nil || resp.StatusCode != 200 {
			os.Exit(1)
		}
		resp.Body.Close()
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func Serve(ctx context.Context, h http.Handler) error {
	s := http.Server{Addr: ":8080", Handler: h, ReadTimeout: 8 * time.Second, WriteTimeout: 12 * time.Second, IdleTimeout: 60 * time.Second, ReadHeaderTimeout: 4 * time.Second}
	done := make(chan error, 1)
	go func() { done <- s.ListenAndServe() }()
	select {
	case err := <-done:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	case <-ctx.Done():
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return s.Shutdown(stop)
	}
}
