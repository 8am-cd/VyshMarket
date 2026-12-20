package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"

	"vyshmarket/internal/api"
)

func main() { api.Process(run) }

func run(ctx context.Context) error {
	mux := http.NewServeMux()
	for prefix, key := range map[string]string{"/orders": "ORDERS_URL", "/accounts": "PAYMENTS_URL"} {
		target, err := url.Parse(os.Getenv(key))
		if err != nil || target.Scheme != "http" || target.Host == "" {
			return fmt.Errorf("invalid %s", key)
		}
		proxy := &httputil.ReverseProxy{
			Rewrite:      func(r *httputil.ProxyRequest) { r.SetURL(target) },
			ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) { api.Unavailable(w, err) },
		}
		mux.Handle(prefix, proxy)
		mux.Handle(prefix+"/", proxy)
	}
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) { api.JSON(w, 200, map[string]string{"status": "ok"}) })
	return api.Serve(ctx, mux)
}
