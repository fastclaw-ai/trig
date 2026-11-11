// Package config reads trig's environment.
package config

import (
	"fmt"
	"os"
	"strconv"

	"github.com/thinkany-ai/trig/internal/secret"
)

// Config is trig's runtime configuration (all from TRIG_* env vars).
type Config struct {
	Addr        string // TRIG_ADDR, default ":8791"
	DatabaseURL string // TRIG_DATABASE_URL: postgres://… for several pods, else a SQLite path (default "trig.db")
	SecretKey   string // TRIG_SECRET_KEY: encrypts webhook secrets at rest
	PublicURL   string // TRIG_PUBLIC_URL: the console's public origin, e.g. https://trig.example.com (CSRF origin check, secure cookies)
	// TRIG_WEBHOOK_ALLOW_PRIVATE: let webhooks reach loopback / private
	// addresses (local development). Off by default: console users pick
	// webhook URLs, so they must not be able to probe the internal network.
	WebhookAllowPrivate bool
	PodID               string // TRIG_POD_ID: unique per pod, default hostname + random
	RunScheduler        bool   // TRIG_RUN_SCHEDULER, default true
	RunDelivery         bool   // TRIG_RUN_DELIVERY, default true
	MaxJobsPerApp       int    // TRIG_MAX_JOBS_PER_APP, default 100000
}

// FromEnv loads the config.
func FromEnv() (Config, error) {
	c := Config{
		Addr:        env("TRIG_ADDR", ":8791"),
		DatabaseURL: env("TRIG_DATABASE_URL", "trig.db"),
		SecretKey:   os.Getenv("TRIG_SECRET_KEY"),
		PublicURL:   os.Getenv("TRIG_PUBLIC_URL"),
		PodID:       os.Getenv("TRIG_POD_ID"),
	}
	var err error
	if c.RunScheduler, err = envBool("TRIG_RUN_SCHEDULER", true); err != nil {
		return c, err
	}
	if c.RunDelivery, err = envBool("TRIG_RUN_DELIVERY", true); err != nil {
		return c, err
	}
	if c.WebhookAllowPrivate, err = envBool("TRIG_WEBHOOK_ALLOW_PRIVATE", false); err != nil {
		return c, err
	}
	if c.MaxJobsPerApp, err = envInt("TRIG_MAX_JOBS_PER_APP", 100000); err != nil {
		return c, err
	}
	if c.PodID == "" {
		host, _ := os.Hostname()
		c.PodID = host + "-" + secret.RandomHex(3)
	}
	return c, nil
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) (int, error) {
	v := os.Getenv(k)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("%s must be a positive integer", k)
	}
	return n, nil
}

func envBool(k string, def bool) (bool, error) {
	v := os.Getenv(k)
	if v == "" {
		return def, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("%s must be true or false", k)
	}
	return b, nil
}
