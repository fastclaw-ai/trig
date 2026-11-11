// Package scheduler fires due jobs: every pod runs it; the store makes
// sure each fire is queued once (see store.FireDue). Delivery is separate
// (package delivery).
package scheduler

import (
	"context"
	"log/slog"
	"time"

	"github.com/thinkany-ai/trig/internal/event"
	"github.com/thinkany-ai/trig/internal/schedule"
	"github.com/thinkany-ai/trig/internal/store"
)

// Grace is how late a fire may be and still count as on time. Later than
// that it was missed (trig was down or behind) and the job's missed policy
// decides.
const Grace = 60 * time.Second

// Config tunes the scheduler.
type Config struct {
	Pod      string        // unique per pod (heartbeat)
	Interval time.Duration // how often to look for due jobs, default 1s
	Batch    int           // jobs claimed per transaction, default 200
}

// Scheduler fires due jobs.
type Scheduler struct {
	st  *store.Store
	cfg Config
}

// New returns a scheduler.
func New(st *store.Store, cfg Config) *Scheduler {
	if cfg.Interval == 0 {
		cfg.Interval = time.Second
	}
	if cfg.Batch == 0 {
		cfg.Batch = 200
	}
	return &Scheduler{st: st, cfg: cfg}
}

// Run fires due jobs until ctx ends, and heartbeats the pod.
func (s *Scheduler) Run(ctx context.Context) {
	_ = s.st.Heartbeat(ctx, s.cfg.Pod)
	defer func() { _ = s.st.RemovePod(context.Background(), s.cfg.Pod) }()
	beat := time.NewTicker(10 * time.Second)
	defer beat.Stop()
	tick := time.NewTicker(s.cfg.Interval)
	defer tick.Stop()
	for {
		s.Tick(ctx)
		select {
		case <-ctx.Done():
			return
		case <-beat.C:
			if err := s.st.Heartbeat(ctx, s.cfg.Pod); err != nil {
				slog.Warn("heartbeat failed", "error", err)
			}
		case <-tick.C:
		}
	}
}

// Tick fires everything due now (in batches); returns the runs queued.
func (s *Scheduler) Tick(ctx context.Context) int {
	total := 0
	for ctx.Err() == nil {
		now := store.Now()
		claimed, fired, err := s.st.FireDue(ctx, now, s.cfg.Batch,
			func(j *store.Job) store.Decision { return Decide(j, now) },
			func(j *store.Job, at int64) (store.Fire, error) { return event.Build(j, at, false) })
		if err != nil {
			if ctx.Err() == nil {
				slog.Warn("fire due jobs failed", "error", err)
			}
			return total
		}
		total += fired
		if claimed < s.cfg.Batch {
			return total
		}
	}
	return total
}

// Decide is what happens to a job due at now (unix ms): fire it (or skip a
// missed fire, by policy) and move it to its next time strictly after now,
// or finish a one-shot job.
func Decide(j *store.Job, now int64) store.Decision {
	sch, err := schedule.Parse(j.Kind, j.Expr, j.Timezone)
	if err != nil {
		// Validated on write; only a timezone database change gets here.
		slog.Warn("job schedule no longer parses; finishing it", "job", j.ID, "error", err)
		return store.Decision{Done: true, Next: j.NextRunAt}
	}
	d := store.Decision{Fire: true, ScheduledAt: j.NextRunAt}
	if now-j.NextRunAt > Grace.Milliseconds() && j.Missed == store.MissedSkip {
		d.Fire = false
	}
	if sch.OneShot() {
		d.Done, d.Next = true, j.NextRunAt
		return d
	}
	next := sch.Next(time.UnixMilli(now))
	if next.IsZero() {
		d.Done, d.Next = true, j.NextRunAt
		return d
	}
	d.Next = next.UnixMilli()
	return d
}
