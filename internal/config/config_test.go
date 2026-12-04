package config

import (
	"strings"
	"testing"
	"time"

	"github.com/Alok00111/rate-limiter-service/internal/limiter"
)

func TestParseRules(t *testing.T) {
	rules, err := ParseRules([]byte(`{"rules": [
		{"name": "api", "algorithm": "token_bucket", "limit": 100, "period": "1m", "burst": 20},
		{"name": "login", "algorithm": "sliding_window", "limit": 5, "period": "15m"}
	]}`))
	if err != nil {
		t.Fatal(err)
	}
	api := rules["api"]
	if api.Limit != 100 || api.Burst != 20 || time.Duration(api.Period) != time.Minute || api.Algorithm != limiter.TokenBucket {
		t.Fatalf("api rule parsed wrong: %+v", api)
	}
	if time.Duration(rules["login"].Period) != 15*time.Minute {
		t.Fatalf("login rule parsed wrong: %+v", rules["login"])
	}
}

func TestParseRulesErrors(t *testing.T) {
	for name, input := range map[string]string{
		"typo field": `{"rules":[{"name":"a","algorithm":"token_bucket","limt":1,"period":"1s"}]}`,
		"bad period": `{"rules":[{"name":"a","algorithm":"token_bucket","limit":1,"period":"soon"}]}`,
		"duplicate":  `{"rules":[{"name":"a","algorithm":"token_bucket","limit":1,"period":"1s"},{"name":"a","algorithm":"token_bucket","limit":1,"period":"1s"}]}`,
		"empty":      `{"rules":[]}`,
		"bad algo":   `{"rules":[{"name":"a","algorithm":"leaky_bucket","limit":1,"period":"1s"}]}`,
	} {
		if _, err := ParseRules([]byte(input)); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestFromEnv(t *testing.T) {
	t.Setenv("REDIS_ADDR", "redis:6379")
	t.Setenv("FAILURE_POLICY", "closed")
	t.Setenv("INSTANCES", "3")
	c, err := FromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if c.RedisAddr != "redis:6379" || c.FailurePolicy != limiter.FailClosed || c.Instances != 3 || c.ListenAddr != ":8080" {
		t.Fatalf("unexpected config %+v", c)
	}
	t.Setenv("FAILURE_POLICY", "sometimes")
	if _, err := FromEnv(); err == nil || !strings.Contains(err.Error(), "FAILURE_POLICY") {
		t.Fatalf("expected FAILURE_POLICY error, got %v", err)
	}
}
