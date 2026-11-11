package scheduler

import (
	"testing"

	"github.com/thinkany-ai/trig/internal/store"
)

const minute = int64(60_000)

func every(next int64, missed string) *store.Job {
	return &store.Job{ID: "job_1", Kind: "every", Expr: "1m", Timezone: "UTC", NextRunAt: next, Missed: missed, Status: store.JobActive}
}

func TestDecideOnTime(t *testing.T) {
	t0 := int64(1_800_000_000_000)
	d := Decide(every(t0, store.MissedSkip), t0+500)
	if !d.Fire || d.ScheduledAt != t0 || d.Next != t0+500+minute || d.Done {
		t.Fatalf("%+v", d)
	}
}

func TestDecideMissed(t *testing.T) {
	t0 := int64(1_800_000_000_000)
	now := t0 + 10*minute
	d := Decide(every(t0, store.MissedOnce), now)
	if !d.Fire || d.ScheduledAt != t0 || d.Next <= now {
		t.Fatalf("once: %+v", d)
	}
	d = Decide(every(t0, store.MissedSkip), now)
	if d.Fire || d.Next <= now {
		t.Fatalf("skip: %+v", d)
	}
	// Within the grace a "skip" job still fires.
	if d := Decide(every(t0, store.MissedSkip), t0+Grace.Milliseconds()); !d.Fire {
		t.Fatalf("grace: %+v", d)
	}
}

func TestDecideAt(t *testing.T) {
	t0 := int64(1_800_000_000_000)
	j := &store.Job{ID: "job_2", Kind: "at", Expr: "2027-01-15T08:00:00Z", Timezone: "UTC", NextRunAt: t0, Missed: store.MissedOnce}
	d := Decide(j, t0+1000)
	if !d.Fire || !d.Done || d.ScheduledAt != t0 {
		t.Fatalf("at: %+v", d)
	}
	j.Missed = store.MissedSkip
	d = Decide(j, t0+10*minute)
	if d.Fire || !d.Done {
		t.Fatalf("at missed skip: %+v", d)
	}
}
