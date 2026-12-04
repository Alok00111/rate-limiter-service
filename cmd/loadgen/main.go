// Command loadgen drives load at one or more rate limiter instances and
// reports throughput and latency percentiles as a Markdown table.
//
//	go run ./cmd/loadgen -url http://localhost:8080 -c 64 -d 20s -keys 10000
package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	var (
		urls        = flag.String("url", "http://localhost:8080", "comma-separated instance URLs (requests are spread round-robin)")
		concurrency = flag.Int("c", 64, "concurrent workers (each keeps one request in flight)")
		duration    = flag.Duration("d", 15*time.Second, "test duration")
		warmup      = flag.Duration("warmup", 2*time.Second, "warm-up period excluded from results")
		keys        = flag.Int("keys", 10000, "number of distinct keys (users)")
		rule        = flag.String("rule", "api", "rule name to check")
	)
	flag.Parse()
	targets := strings.Split(*urls, ",")

	transport := &http.Transport{
		MaxIdleConns:        *concurrency * 2,
		MaxIdleConnsPerHost: *concurrency * 2,
		IdleConnTimeout:     90 * time.Second,
		DialContext:         (&net.Dialer{Timeout: time.Second, KeepAlive: 30 * time.Second}).DialContext,
	}
	httpClient := &http.Client{Transport: transport, Timeout: 5 * time.Second}

	ctx, cancel := context.WithTimeout(context.Background(), *warmup+*duration)
	defer cancel()
	measureFrom := time.Now().Add(*warmup)

	var (
		allowed, denied, failed atomic.Int64
		mu                      sync.Mutex
		latencies               []time.Duration
		wg                      sync.WaitGroup
	)
	for w := 0; w < *concurrency; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(worker)))
			local := make([]time.Duration, 0, 1<<16)
			body := new(bytes.Buffer)
			for i := 0; ctx.Err() == nil; i++ {
				target := targets[(worker+i)%len(targets)]
				body.Reset()
				fmt.Fprintf(body, `{"rule":%q,"key":"user-%d"}`, *rule, rng.Intn(*keys))
				start := time.Now()
				resp, err := httpClient.Post(target+"/v1/check", "application/json", body)
				if err != nil {
					if ctx.Err() == nil {
						failed.Add(1)
					}
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				elapsed := time.Since(start)
				if start.Before(measureFrom) {
					continue
				}
				local = append(local, elapsed)
				switch resp.StatusCode {
				case http.StatusOK:
					allowed.Add(1)
				case http.StatusTooManyRequests:
					denied.Add(1)
				default:
					failed.Add(1)
				}
			}
			mu.Lock()
			latencies = append(latencies, local...)
			mu.Unlock()
		}(w)
	}
	wg.Wait()

	if len(latencies) == 0 {
		fmt.Fprintln(os.Stderr, "no successful requests: is the service running?")
		os.Exit(1)
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	pct := func(p float64) string {
		d := latencies[int(float64(len(latencies)-1)*p)]
		return fmt.Sprintf("%.2f ms", float64(d.Microseconds())/1000)
	}
	total := allowed.Load() + denied.Load()
	rate := float64(total) / duration.Seconds()

	fmt.Printf("| Instances | Workers | Keys | Requests | Throughput | Allowed | Denied | Errors | p50 | p90 | p99 | p99.9 |\n")
	fmt.Printf("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	fmt.Printf("| %d | %d | %d | %d | **%.0f req/s** | %d | %d | %d | %s | %s | %s | %s |\n",
		len(targets), *concurrency, *keys, total, rate, allowed.Load(), denied.Load(), failed.Load(),
		pct(0.50), pct(0.90), pct(0.99), pct(0.999))
}
