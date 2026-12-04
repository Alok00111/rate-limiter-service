// Package client is a small Go client for the rate limiter service, plus an
// HTTP middleware that protects any handler with one line.
//
//	rl := client.New("http://ratelimiter:8080")
//	mux.Handle("/api/", rl.Middleware("api", client.ByHeader("X-API-Key"), true)(apiHandler))
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"time"
)

type Client struct {
	BaseURL string
	HTTP    *http.Client
}

// New returns a client with a tuned HTTP transport: keep-alive connections
// are reused, and calls time out quickly so a slow limiter can't stall callers.
func New(baseURL string) *Client {
	return &Client{
		BaseURL: baseURL,
		HTTP: &http.Client{
			Timeout: 200 * time.Millisecond,
			Transport: &http.Transport{
				MaxIdleConns:        512,
				MaxIdleConnsPerHost: 512,
				IdleConnTimeout:     90 * time.Second,
				DialContext:         (&net.Dialer{Timeout: time.Second, KeepAlive: 30 * time.Second}).DialContext,
			},
		},
	}
}

// Result mirrors the service's response.
type Result struct {
	Allowed      bool   `json:"allowed"`
	Limit        int64  `json:"limit"`
	Remaining    int64  `json:"remaining"`
	RetryAfterMs int64  `json:"retry_after_ms"`
	ResetAfterMs int64  `json:"reset_after_ms"`
	Source       string `json:"source"`
}

// Check asks whether key may spend cost units under rule.
func (c *Client) Check(ctx context.Context, rule, key string, cost int64) (Result, error) {
	body, _ := json.Marshal(map[string]any{"rule": rule, "key": key, "cost": cost})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/v1/check", bytes.NewReader(body))
	if err != nil {
		return Result{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return Result{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusTooManyRequests {
		var e struct {
			Error string `json:"error"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&e)
		return Result{}, fmt.Errorf("rate limiter returned %d: %s", resp.StatusCode, e.Error)
	}
	var r Result
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return Result{}, err
	}
	return r, nil
}

// KeyFunc extracts the rate limit key from a request.
type KeyFunc func(*http.Request) string

// ByHeader keys requests by a header value (e.g. an API key), falling back to
// the client IP when the header is missing.
func ByHeader(name string) KeyFunc {
	return func(r *http.Request) string {
		if v := r.Header.Get(name); v != "" {
			return v
		}
		return ByIP(r)
	}
}

// ByIP keys requests by the remote IP address.
func ByIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// Middleware rejects requests over the limit with 429 and sets the standard
// RateLimit-* headers on every response. If the limiter itself can't be
// reached, failOpen decides whether requests go through (true) or get 503.
func (c *Client) Middleware(rule string, key KeyFunc, failOpen bool) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			res, err := c.Check(r.Context(), rule, key(r), 1)
			if err != nil {
				if failOpen {
					next.ServeHTTP(w, r)
				} else {
					http.Error(w, "rate limiter unavailable", http.StatusServiceUnavailable)
				}
				return
			}
			h := w.Header()
			h.Set("RateLimit-Limit", strconv.FormatInt(res.Limit, 10))
			h.Set("RateLimit-Remaining", strconv.FormatInt(res.Remaining, 10))
			if !res.Allowed {
				h.Set("Retry-After", strconv.FormatInt(max(1, (res.RetryAfterMs+999)/1000), 10))
				http.Error(w, "too many requests", http.StatusTooManyRequests)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
