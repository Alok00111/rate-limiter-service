// Package server exposes the rate limiter over HTTP.
//
//	POST /v1/check   {"rule": "api", "key": "user-42", "cost": 1}
//	GET  /v1/check?rule=api&key=user-42[&cost=1]
//
// Both return 200 when allowed and 429 when denied, with a JSON body and the
// standard RateLimit-* headers, so the service can sit behind a reverse proxy
// (e.g. nginx auth_request) as well as be called from application code.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"sort"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/Alok00111/rate-limiter-service/internal/limiter"
)

// Options configures a Server.
type Options struct {
	Rules   map[string]*limiter.Rule
	Limiter *limiter.Resilient
	// Ready reports whether dependencies (Redis) are reachable. Optional.
	Ready func(ctx context.Context) error
	// StrictReady makes /readyz fail while Ready fails. Leave it off unless
	// the failure policy is "closed": with "open" or "local" an instance can
	// still answer without Redis, and failing readiness would make the load
	// balancer drop every instance at once during a Redis outage.
	StrictReady bool
	Logger      *slog.Logger
	// Registry for metrics. A fresh one is created if nil.
	Registry *prometheus.Registry
}

type Server struct {
	opts    Options
	mux     *http.ServeMux
	metrics *metrics
}

type metrics struct {
	decisions *prometheus.CounterVec
	latency   prometheus.Histogram
	errors    *prometheus.CounterVec
}

func New(opts Options) *Server {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Registry == nil {
		opts.Registry = prometheus.NewRegistry()
		opts.Registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	}
	m := &metrics{
		decisions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ratelimiter_decisions_total",
			Help: "Rate limit decisions by rule, outcome and which limiter decided.",
		}, []string{"rule", "decision", "source"}),
		latency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "ratelimiter_check_duration_seconds",
			Help:    "Time to make a rate limit decision, excluding HTTP overhead.",
			Buckets: []float64{.00005, .0001, .00025, .0005, .001, .0025, .005, .01, .025, .05, .1},
		}),
		errors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ratelimiter_fallbacks_total",
			Help: "Checks answered by the failure policy because the primary limiter was unavailable.",
		}, []string{"reason"}),
	}
	circuit := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "ratelimiter_circuit_open",
		Help: "1 while the circuit breaker is skipping the primary (Redis) limiter.",
	}, func() float64 {
		if opts.Limiter.CircuitOpen() {
			return 1
		}
		return 0
	})
	opts.Registry.MustRegister(m.decisions, m.latency, m.errors, circuit)

	s := &Server{opts: opts, mux: http.NewServeMux(), metrics: m}
	s.mux.HandleFunc("POST /v1/check", s.handleCheck)
	s.mux.HandleFunc("GET /v1/check", s.handleCheck)
	s.mux.HandleFunc("GET /v1/rules", s.handleRules)
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	s.mux.HandleFunc("GET /readyz", s.handleReady)
	s.mux.Handle("GET /metrics", promhttp.HandlerFor(opts.Registry, promhttp.HandlerOpts{}))
	return s
}

// RecordFallback is meant to be passed as limiter.ResilientOptions.OnFallback.
func (s *Server) RecordFallback(reason error) {
	label := "error"
	if errors.Is(reason, limiter.ErrCircuitOpen) {
		label = "circuit_open"
	} else if errors.Is(reason, context.DeadlineExceeded) {
		label = "timeout"
	}
	s.metrics.errors.WithLabelValues(label).Inc()
}

func (s *Server) Handler() http.Handler { return s.mux }

type checkRequest struct {
	Rule string `json:"rule"`
	Key  string `json:"key"`
	Cost int64  `json:"cost"`
}

type checkResponse struct {
	Allowed      bool   `json:"allowed"`
	Limit        int64  `json:"limit"`
	Remaining    int64  `json:"remaining"`
	RetryAfterMs int64  `json:"retry_after_ms"`
	ResetAfterMs int64  `json:"reset_after_ms"`
	Source       string `json:"source"`
}

type errorResponse struct {
	Error string `json:"error"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func ceilSeconds(d time.Duration) int64 { return int64(math.Ceil(d.Seconds())) }

func (s *Server) handleCheck(w http.ResponseWriter, r *http.Request) {
	var req checkRequest
	if r.Method == http.MethodPost {
		r.Body = http.MaxBytesReader(w, r.Body, 4096)
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{"invalid JSON body: " + err.Error()})
			return
		}
	} else {
		q := r.URL.Query()
		req.Rule, req.Key = q.Get("rule"), q.Get("key")
		if c := q.Get("cost"); c != "" {
			var err error
			if req.Cost, err = strconv.ParseInt(c, 10, 64); err != nil {
				writeJSON(w, http.StatusBadRequest, errorResponse{"cost must be an integer"})
				return
			}
		}
	}
	if req.Cost == 0 {
		req.Cost = 1
	}
	if req.Key == "" || len(req.Key) > 256 {
		writeJSON(w, http.StatusBadRequest, errorResponse{"key is required (max 256 bytes)"})
		return
	}
	rule, ok := s.opts.Rules[req.Rule]
	if !ok {
		writeJSON(w, http.StatusNotFound, errorResponse{"unknown rule " + strconv.Quote(req.Rule)})
		return
	}

	start := time.Now()
	d, source, err := s.opts.Limiter.AllowWithSource(r.Context(), rule, req.Key, req.Cost)
	s.metrics.latency.Observe(time.Since(start).Seconds())
	if err != nil {
		if errors.Is(err, limiter.ErrCostTooHigh) || req.Cost < 0 {
			writeJSON(w, http.StatusBadRequest, errorResponse{err.Error()})
			return
		}
		// Only reachable with the "closed" failure policy.
		s.opts.Logger.Warn("rate limiter unavailable", "rule", rule.Name, "err", err)
		writeJSON(w, http.StatusServiceUnavailable, errorResponse{err.Error()})
		return
	}

	decision := "allowed"
	status := http.StatusOK
	h := w.Header()
	h.Set("RateLimit-Limit", strconv.FormatInt(d.Limit, 10))
	h.Set("RateLimit-Remaining", strconv.FormatInt(d.Remaining, 10))
	h.Set("RateLimit-Reset", strconv.FormatInt(ceilSeconds(d.ResetAfter), 10))
	if !d.Allowed {
		decision = "denied"
		status = http.StatusTooManyRequests
		h.Set("Retry-After", strconv.FormatInt(max(1, ceilSeconds(d.RetryAfter)), 10))
	}
	s.metrics.decisions.WithLabelValues(rule.Name, decision, string(source)).Inc()

	writeJSON(w, status, checkResponse{
		Allowed:      d.Allowed,
		Limit:        d.Limit,
		Remaining:    d.Remaining,
		RetryAfterMs: d.RetryAfter.Milliseconds(),
		ResetAfterMs: d.ResetAfter.Milliseconds(),
		Source:       string(source),
	})
}

func (s *Server) handleRules(w http.ResponseWriter, _ *http.Request) {
	rules := make([]*limiter.Rule, 0, len(s.opts.Rules))
	for _, r := range s.opts.Rules {
		rules = append(rules, r)
	}
	sort.Slice(rules, func(i, j int) bool { return rules[i].Name < rules[j].Name })
	writeJSON(w, http.StatusOK, map[string]any{"rules": rules})
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	if s.opts.Ready != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 500*time.Millisecond)
		defer cancel()
		if err := s.opts.Ready(ctx); err != nil {
			if s.opts.StrictReady {
				writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready", "redis": err.Error()})
				return
			}
			writeJSON(w, http.StatusOK, map[string]string{"status": "degraded", "redis": err.Error()})
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}
