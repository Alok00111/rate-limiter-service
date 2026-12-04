// Command ratelimiter runs the rate limiting HTTP service.
//
// Configuration is by environment variable; see the README for the list.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Alok00111/rate-limiter-service/internal/config"
	"github.com/Alok00111/rate-limiter-service/internal/limiter"
	"github.com/Alok00111/rate-limiter-service/internal/server"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	cfg, err := config.FromEnv()
	if err != nil {
		return err
	}
	rules, err := config.LoadRules(cfg.RulesFile)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var (
		primary limiter.Limiter
		ready   func(context.Context) error
	)
	if cfg.RedisAddr != "" {
		rdb := redis.NewClient(&redis.Options{
			Addr:         cfg.RedisAddr,
			Password:     cfg.RedisPassword,
			PoolSize:     cfg.RedisPoolSize,
			MinIdleConns: cfg.RedisPoolSize / 4,
			DialTimeout:  time.Second,
			ReadTimeout:  cfg.RedisTimeout,
			WriteTimeout: cfg.RedisTimeout,
			// Fail fast: the failure policy is the retry strategy.
			MaxRetries: -1,
		})
		defer rdb.Close()
		r := limiter.NewRedis(rdb, "rl", nil)
		primary, ready = r, r.Ping
		log.Info("using redis", "addr", cfg.RedisAddr, "pool", cfg.RedisPoolSize, "timeout", cfg.RedisTimeout.String())
	} else {
		mem := limiter.NewMemory(nil)
		go mem.RunJanitor(ctx, time.Minute)
		primary = mem
		log.Info("no REDIS_ADDR set: running in single-instance memory mode")
	}

	var srv *server.Server
	res := limiter.NewResilient(primary, limiter.ResilientOptions{
		Policy:       cfg.FailurePolicy,
		LocalDivisor: cfg.Instances,
		OnFallback: func(reason error) {
			srv.RecordFallback(reason)
		},
	})
	go res.Local().RunJanitor(ctx, time.Minute)

	srv = server.New(server.Options{
		Rules:       rules,
		Limiter:     res,
		Ready:       ready,
		StrictReady: cfg.FailurePolicy == limiter.FailClosed,
		Logger:      log,
	})

	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}
	errc := make(chan error, 1)
	go func() {
		log.Info("listening", "addr", cfg.ListenAddr, "rules", len(rules), "failure_policy", cfg.FailurePolicy)
		errc <- httpSrv.ListenAndServe()
	}()

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down: draining in-flight requests")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
