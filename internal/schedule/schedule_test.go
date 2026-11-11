package schedule

import (
	"testing"
	"time"
)

func mustTime(t *testing.T, s string) time.Time {
	t.Helper()
	v, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestCronInTimezone(t *testing.T) {
	s, err := Parse(Cron, "0 8 * * *", "Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	// 08:00 in Shanghai is 00:00 UTC.
	if got := s.Next(mustTime(t, "2026-11-10T23:59:00Z")); !got.Equal(mustTime(t, "2026-11-11T00:00:00Z")) {
		t.Fatalf("next = %s", got)
	}
	// Strictly after: at the fire time itself, the next day's.
	if got := s.Next(mustTime(t, "2026-11-11T00:00:00Z")); !got.Equal(mustTime(t, "2026-11-12T00:00:00Z")) {
		t.Fatalf("strictly after = %s", got)
	}
	if got := s.First(mustTime(t, "2026-11-10T23:59:00Z")); !got.Equal(mustTime(t, "2026-11-11T00:00:00Z")) {
		t.Fatalf("first = %s", got)
	}
}

// 09:00 New York stays 09:00 local across the March DST switch.
func TestCronAcrossDST(t *testing.T) {
	s, err := Parse(Cron, "0 9 * * *", "America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	if got := s.Next(mustTime(t, "2026-03-07T15:00:00Z")); !got.Equal(mustTime(t, "2026-03-08T13:00:00Z")) {
		t.Fatalf("after DST: %s", got.UTC())
	}
	if got := s.Next(mustTime(t, "2026-03-06T15:00:00Z")); !got.Equal(mustTime(t, "2026-03-07T14:00:00Z")) {
		t.Fatalf("before DST: %s", got.UTC())
	}
}

func TestDescriptorsAndRejections(t *testing.T) {
	if _, err := Parse(Cron, "@daily", ""); err != nil {
		t.Fatalf("@daily: %v", err)
	}
	for _, c := range []struct{ kind, expr, tz string }{
		{Cron, "@every 1h", ""},
		{Cron, "CRON_TZ=Asia/Tokyo 0 8 * * *", ""},
		{Cron, "61 * * * *", ""},
		{Cron, "* * * * * *", ""}, // seconds field not supported
		{Cron, "0 8 * * *", "Mars/Olympus"},
		{Cron, "0 8 * * *", "Local"},
		{Every, "30s", ""},
		{Every, "soon", ""},
		{At, "tomorrow", ""},
		{"weekly", "x", ""},
		{Cron, "", ""},
	} {
		if _, err := Parse(c.kind, c.expr, c.tz); err == nil {
			t.Errorf("%s %q %q accepted", c.kind, c.expr, c.tz)
		}
	}
}

func TestEveryAndAt(t *testing.T) {
	now := mustTime(t, "2026-11-11T10:00:00Z")
	e, err := Parse(Every, "90m", "")
	if err != nil {
		t.Fatal(err)
	}
	if got := e.First(now); !got.Equal(now.Add(90 * time.Minute)) {
		t.Fatalf("every first = %s", got)
	}
	a, err := Parse(At, "2026-11-11T09:00:00+08:00", "")
	if err != nil {
		t.Fatal(err)
	}
	if !a.OneShot() {
		t.Fatal("at is one-shot")
	}
	// Already passed: First still returns it (fires right away or is
	// skipped by policy); Next after it is none.
	if got := a.First(now); !got.Equal(mustTime(t, "2026-11-11T01:00:00Z")) {
		t.Fatalf("at first = %s", got)
	}
	if got := a.Next(now); !got.IsZero() {
		t.Fatalf("at next after = %s", got)
	}
}

func TestNeverFires(t *testing.T) {
	s, err := Parse(Cron, "0 0 30 2 *", "")
	if err != nil {
		t.Fatal(err)
	}
	if got := s.First(time.Now()); !got.IsZero() {
		t.Fatalf("Feb 30 fired at %s", got)
	}
}
