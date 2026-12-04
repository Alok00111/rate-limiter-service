// Package config loads service settings from environment variables and rate
// limit rules from a JSON file.
package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/Alok00111/rate-limiter-service/internal/limiter"
)

type Config struct {
	ListenAddr string
	// RedisAddr empty means single-instance, in-memory mode.
	RedisAddr     string
	RedisPassword string
	RedisPoolSize int
	// RedisTimeout bounds each Redis call. Keep it small: a slow limiter is
	// worse than a briefly approximate one, and the failure policy covers it.
	RedisTimeout  time.Duration
	RulesFile     string
	FailurePolicy limiter.FailurePolicy
	// Instances is how many replicas run; used to scale limits for the
	// "local" failure policy.
	Instances int64
}

func getenv(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

// FromEnv reads configuration from the environment, applying defaults.
func FromEnv() (Config, error) {
	c := Config{
		ListenAddr:    getenv("LISTEN_ADDR", ":8080"),
		RedisAddr:     os.Getenv("REDIS_ADDR"),
		RedisPassword: os.Getenv("REDIS_PASSWORD"),
		RulesFile:     getenv("RULES_FILE", "rules.json"),
	}
	var err error
	if c.RedisPoolSize, err = strconv.Atoi(getenv("REDIS_POOL_SIZE", "64")); err != nil || c.RedisPoolSize < 1 {
		return c, fmt.Errorf("REDIS_POOL_SIZE: must be a positive integer")
	}
	if c.RedisTimeout, err = time.ParseDuration(getenv("REDIS_TIMEOUT", "50ms")); err != nil {
		return c, fmt.Errorf("REDIS_TIMEOUT: %w", err)
	}
	if c.FailurePolicy, err = limiter.ParseFailurePolicy(getenv("FAILURE_POLICY", "local")); err != nil {
		return c, fmt.Errorf("FAILURE_POLICY: %w", err)
	}
	if c.Instances, err = strconv.ParseInt(getenv("INSTANCES", "1"), 10, 64); err != nil || c.Instances < 1 {
		return c, fmt.Errorf("INSTANCES: must be a positive integer")
	}
	return c, nil
}

type rulesFile struct {
	Rules []limiter.Rule `json:"rules"`
}

// ParseRules validates rules from JSON and returns them by name.
func ParseRules(data []byte) (map[string]*limiter.Rule, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields() // catch typos like "limt" instead of ignoring them
	var f rulesFile
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("parse rules: %w", err)
	}
	if len(f.Rules) == 0 {
		return nil, fmt.Errorf("no rules defined")
	}
	rules := make(map[string]*limiter.Rule, len(f.Rules))
	for i := range f.Rules {
		r := f.Rules[i]
		if err := r.Validate(); err != nil {
			return nil, err
		}
		if _, dup := rules[r.Name]; dup {
			return nil, fmt.Errorf("duplicate rule %q", r.Name)
		}
		rules[r.Name] = &r
	}
	return rules, nil
}

// LoadRules reads and validates a rules file.
func LoadRules(path string) (map[string]*limiter.Rule, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseRules(data)
}
