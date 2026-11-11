package store

import (
	"context"
	"database/sql"
	"strings"
)

// Event statuses.
const (
	EventPending   = "pending"
	EventDelivered = "delivered"
	EventFailed    = "failed" // gave up after the retry schedule
)

// Event is one outbox row: a run (one fire of a job) to deliver to its
// app's webhook. Events sharing a SeqKey are delivered in order; trig gives
// every run its own SeqKey, so one failing run never holds up another.
type Event struct {
	Seq           int64
	ID            string
	AppID         string
	Type          string
	SeqKey        string
	DedupeKey     string // "" = none; otherwise unique (job id + scheduled time)
	Payload       string
	Attempts      int
	NextAttemptAt int64
	CreatedAt     int64
	JobID         string
	ScheduledAt   int64
}

type execFn func(ctx context.Context, query string, args ...any) (sql.Result, error)

// insertEvent queues e. With a DedupeKey already queued it is a no-op and
// returns false.
func insertEvent(ctx context.Context, exec execFn, e *Event) (bool, error) {
	now := Now()
	e.CreatedAt, e.NextAttemptAt = now, now
	var dedupe any
	if e.DedupeKey != "" {
		dedupe = e.DedupeKey
	}
	res, err := exec(ctx, `INSERT INTO events (id, app_id, type, seq_key, dedupe_key, payload, status, next_attempt_at, created_at, job_id, scheduled_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (dedupe_key) DO NOTHING`,
		e.ID, e.AppID, e.Type, e.SeqKey, dedupe, e.Payload, EventPending, now, now, e.JobID, e.ScheduledAt)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n == 1, nil
}

// AddEvent queues an event (see insertEvent).
func (s *Store) AddEvent(ctx context.Context, e *Event) (bool, error) {
	return insertEvent(ctx, s.exec, e)
}

const eventCols = `seq, id, app_id, type, seq_key, COALESCE(dedupe_key, ''), payload, attempts, next_attempt_at, created_at, job_id, scheduled_at`

func scanEvent(row interface{ Scan(...any) error }, e *Event, extra ...any) error {
	return row.Scan(append([]any{&e.Seq, &e.ID, &e.AppID, &e.Type, &e.SeqKey, &e.DedupeKey, &e.Payload,
		&e.Attempts, &e.NextAttemptAt, &e.CreatedAt, &e.JobID, &e.ScheduledAt}, extra...)...)
}

// ClaimEvents claims up to limit due events for worker until untilMs: the
// oldest pending event of each sequence whose earlier events are all done.
// Concurrent claimers (other pods) never get the same row.
func (s *Store) ClaimEvents(ctx context.Context, worker string, untilMs int64, limit int) ([]Event, error) {
	now := Now()
	_, err := s.exec(ctx, `UPDATE events SET claimed_by = ?, claimed_until = ?
		WHERE seq IN (
			SELECT e.seq FROM events e
			WHERE e.status = ? AND e.next_attempt_at <= ? AND e.claimed_until < ?
			AND NOT EXISTS (
				SELECT 1 FROM events p WHERE p.seq_key = e.seq_key AND p.status = ? AND p.seq < e.seq
			)
			ORDER BY e.seq LIMIT ?
		) AND status = ? AND claimed_until < ?`,
		worker, untilMs, EventPending, now, now, EventPending, limit, EventPending, now)
	if err != nil {
		return nil, err
	}
	rows, err := s.query(ctx, `SELECT `+eventCols+`
		FROM events WHERE claimed_by = ? AND claimed_until = ? AND status = ? ORDER BY seq`, worker, untilMs, EventPending)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		var e Event
		if err := scanEvent(rows, &e); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// ReleaseEvents hands claimed events back untried, for the next round.
func (s *Store) ReleaseEvents(ctx context.Context, worker string, seqs []int64) error {
	if len(seqs) == 0 {
		return nil
	}
	ph := strings.TrimSuffix(strings.Repeat("?, ", len(seqs)), ", ")
	args := []any{worker}
	for _, q := range seqs {
		args = append(args, q)
	}
	_, err := s.exec(ctx, `UPDATE events SET claimed_until = 0 WHERE claimed_by = ? AND seq IN (`+ph+`)`, args...)
	return err
}

// MarkDelivered records a successful delivery.
func (s *Store) MarkDelivered(ctx context.Context, seq int64) error {
	_, err := s.exec(ctx, `UPDATE events SET status = ?, delivered_at = ?, attempts = attempts + 1, claimed_until = 0, last_error = ''
		WHERE seq = ?`, EventDelivered, Now(), seq)
	return err
}

// MarkRetry schedules another attempt at nextMs, or fails the event for good
// when nextMs is 0.
func (s *Store) MarkRetry(ctx context.Context, seq int64, nextMs int64, lastErr string) error {
	if len(lastErr) > 500 {
		lastErr = lastErr[:500]
	}
	status := EventPending
	if nextMs == 0 {
		status = EventFailed
	}
	_, err := s.exec(ctx, `UPDATE events SET status = ?, attempts = attempts + 1, next_attempt_at = ?, claimed_until = 0, last_error = ?
		WHERE seq = ?`, status, nextMs, lastErr, seq)
	return err
}

// PruneEvents deletes delivered/failed events older than beforeMs.
func (s *Store) PruneEvents(ctx context.Context, beforeMs int64) error {
	_, err := s.exec(ctx, `DELETE FROM events WHERE status <> ? AND created_at < ?`, EventPending, beforeMs)
	return err
}

// EventStats counts an app's events by status (ops visibility).
func (s *Store) EventStats(ctx context.Context, appID string) (map[string]int, error) {
	rows, err := s.query(ctx, `SELECT status, COUNT(*) FROM events WHERE app_id = ? GROUP BY status`, appID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var st string
		var n int
		if err := rows.Scan(&st, &n); err != nil {
			return nil, err
		}
		out[st] = n
	}
	return out, rows.Err()
}

// Run is a queued fire with its delivery state.
type Run struct {
	Event
	Status      string
	LastError   string
	DeliveredAt int64
}

// ListJobRuns lists a job's most recent runs, newest first.
func (s *Store) ListJobRuns(ctx context.Context, appID, jobID string, limit int) ([]Run, error) {
	rows, err := s.query(ctx, `SELECT `+eventCols+`, status, last_error, delivered_at
		FROM events WHERE app_id = ? AND job_id = ? ORDER BY seq DESC LIMIT ?`, appID, jobID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Run
	for rows.Next() {
		var r Run
		if err := scanEvent(rows, &r.Event, &r.Status, &r.LastError, &r.DeliveredAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
