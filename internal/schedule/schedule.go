// Package schedule parses job schedules and computes their fire times.
//
// Three kinds:
//   - cron:  a 5-field cron expression or a descriptor (@daily, @hourly,
//     @weekly, @monthly, @yearly), evaluated in the job's timezone (DST
//     transitions follow github.com/robfig/cron/v3).
//   - at:    one moment, RFC 3339 ("2026-11-20T09:00:00+08:00").
//   - every: a fixed interval (Go duration, at least 1m), counted from now.
package schedule

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
)

// Kinds.
const (
	Cron  = "cron"
	At    = "at"
	Every = "every"
)

// MinEvery is the shortest interval an every-job may use.
const MinEvery = time.Minute

var parser = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)

// Schedule computes fire times.
type Schedule struct {
	Kind     string
	Expr     string
	Timezone string

	loc   *time.Location
	cron  cron.Schedule
	at    time.Time
	every time.Duration
}

// Parse validates a schedule. timezone "" means UTC.
func Parse(kind, expr, timezone string) (*Schedule, error) {
	expr = strings.TrimSpace(expr)
	timezone = strings.TrimSpace(timezone)
	if timezone == "" {
		timezone = "UTC"
	}
	loc, err := time.LoadLocation(timezone)
	if err != nil || timezone == "Local" {
		return nil, fmt.Errorf("unknown timezone %q (use an IANA name like Asia/Shanghai)", timezone)
	}
	if expr == "" {
		return nil, errors.New("schedule expr is required")
	}
	if len(expr) > 200 {
		return nil, errors.New("schedule expr is too long")
	}
	s := &Schedule{Kind: kind, Expr: expr, Timezone: timezone, loc: loc}
	switch kind {
	case Cron:
		if strings.HasPrefix(expr, "@every") {
			return nil, errors.New(`use kind "every" for fixed intervals`)
		}
		if strings.Contains(expr, "TZ=") {
			return nil, errors.New("set the timezone field instead of CRON_TZ / TZ in the expression")
		}
		c, err := parser.Parse(expr)
		if err != nil {
			return nil, fmt.Errorf("invalid cron expression: %v", err)
		}
		s.cron = c
	case At:
		t, err := time.Parse(time.RFC3339, expr)
		if err != nil {
			return nil, errors.New(`"at" needs an RFC 3339 time like 2026-11-20T09:00:00+08:00`)
		}
		s.at = t
	case Every:
		d, err := time.ParseDuration(expr)
		if err != nil {
			return nil, errors.New(`"every" needs a duration like 30m, 6h or 168h`)
		}
		if d < MinEvery {
			return nil, fmt.Errorf(`"every" must be at least %s`, MinEvery)
		}
		s.every = d
	default:
		return nil, errors.New(`schedule kind must be "cron", "at" or "every"`)
	}
	return s, nil
}

// OneShot reports whether the schedule fires once (kind "at").
func (s *Schedule) OneShot() bool { return s.Kind == At }

// First is the first fire time for a job created (or resumed) at now. For
// "at" it is the moment itself, even when it has passed (the job then fires
// right away, or not at all, by its missed policy).
func (s *Schedule) First(now time.Time) time.Time {
	if s.Kind == At {
		return s.at
	}
	return s.Next(now)
}

// Next is the first fire time strictly after t; zero when there is none.
func (s *Schedule) Next(t time.Time) time.Time {
	switch s.Kind {
	case Cron:
		return s.cron.Next(t.In(s.loc))
	case Every:
		return t.Add(s.every)
	case At:
		if s.at.After(t) {
			return s.at
		}
	}
	return time.Time{}
}
