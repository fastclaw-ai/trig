package store

import (
	"context"
	"errors"
	"strings"
	"unicode/utf8"
)

// Job statuses.
const (
	JobActive = "active"
	JobPaused = "paused"
	JobDone   = "done" // a one-shot job that fired (or was skipped)
)

// Missed-fire policies: what a job does when the service was down (or
// behind) past its fire time.
const (
	MissedOnce = "once" // fire once, then continue from now
	MissedSkip = "skip" // don't fire; continue from now
)

// Job is one schedule of an app, addressed by the app's own key.
type Job struct {
	ID          string `json:"id"`
	AppID       string `json:"-"`
	Key         string `json:"key"`
	Kind        string `json:"-"`
	Expr        string `json:"-"`
	Timezone    string `json:"-"`
	Payload     string `json:"-"` // JSON text, returned verbatim
	Missed      string `json:"missed"`
	Status      string `json:"status"`
	NextRunAt   int64  `json:"-"`
	LastFiredAt int64  `json:"-"`
	FireCount   int64  `json:"fireCount"`
	CreatedAt   int64  `json:"-"`
	UpdatedAt   int64  `json:"-"`
	AppName     string `json:"-"` // filled where joined (firing)
}

// ErrTooManyJobs: the app reached its job limit.
var ErrTooManyJobs = errors.New("too many jobs")

const jobCols = `id, app_id, job_key, kind, expr, timezone, payload, missed, status, next_run_at, last_fired_at, fire_count, created_at, updated_at`

// jobAppCols selects a job (j) with its app's name (a).
const jobAppCols = `j.id, j.app_id, j.job_key, j.kind, j.expr, j.timezone, j.payload, j.missed, j.status,
	j.next_run_at, j.last_fired_at, j.fire_count, j.created_at, j.updated_at, a.name`

func scanJobApp(row interface{ Scan(...any) error }) (*Job, error) {
	var j Job
	if err := row.Scan(&j.ID, &j.AppID, &j.Key, &j.Kind, &j.Expr, &j.Timezone, &j.Payload, &j.Missed, &j.Status,
		&j.NextRunAt, &j.LastFiredAt, &j.FireCount, &j.CreatedAt, &j.UpdatedAt, &j.AppName); err != nil {
		return nil, scanErr(err)
	}
	return &j, nil
}

func scanJob(row interface{ Scan(...any) error }) (*Job, error) {
	var j Job
	if err := row.Scan(&j.ID, &j.AppID, &j.Key, &j.Kind, &j.Expr, &j.Timezone, &j.Payload, &j.Missed, &j.Status,
		&j.NextRunAt, &j.LastFiredAt, &j.FireCount, &j.CreatedAt, &j.UpdatedAt); err != nil {
		return nil, scanErr(err)
	}
	return &j, nil
}

// PutJob creates the app's job j.Key, or replaces its schedule, payload,
// policy, status and next fire time (keeping its id, fire count and last
// fire). maxJobs caps how many jobs an app may have. Returns whether it was
// created.
func (s *Store) PutJob(ctx context.Context, j *Job, maxJobs int) (bool, error) {
	now := Now()
	j.UpdatedAt = now
	update := func() (bool, error) {
		res, err := s.exec(ctx, `UPDATE jobs SET kind = ?, expr = ?, timezone = ?, payload = ?, missed = ?, status = ?, next_run_at = ?, updated_at = ?
			WHERE app_id = ? AND job_key = ?`,
			j.Kind, j.Expr, j.Timezone, j.Payload, j.Missed, j.Status, j.NextRunAt, now, j.AppID, j.Key)
		if err != nil {
			return false, err
		}
		n, _ := res.RowsAffected()
		return n == 1, nil
	}
	if ok, err := update(); err != nil || ok {
		return false, err
	}
	n, err := s.CountJobs(ctx, j.AppID)
	if err != nil {
		return false, err
	}
	if n >= maxJobs {
		return false, ErrTooManyJobs
	}
	j.CreatedAt = now
	res, err := s.exec(ctx, `INSERT INTO jobs (`+jobCols+`) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?, ?)
		ON CONFLICT (app_id, job_key) DO NOTHING`,
		j.ID, j.AppID, j.Key, j.Kind, j.Expr, j.Timezone, j.Payload, j.Missed, j.Status, j.NextRunAt, now, now)
	if err != nil {
		return false, err
	}
	if n, _ := res.RowsAffected(); n == 1 {
		return true, nil
	}
	_, err = update() // another request created it meanwhile
	return false, err
}

// GetJob loads the app's job by key.
func (s *Store) GetJob(ctx context.Context, appID, key string) (*Job, error) {
	return scanJob(s.queryRow(ctx, `SELECT `+jobCols+` FROM jobs WHERE app_id = ? AND job_key = ?`, appID, key))
}

// GetJobByID loads a job by id (console; check ownership via its app).
func (s *Store) GetJobByID(ctx context.Context, id string) (*Job, error) {
	return scanJob(s.queryRow(ctx, `SELECT `+jobCols+` FROM jobs WHERE id = ?`, id))
}

// CountJobs counts an app's jobs.
func (s *Store) CountJobs(ctx context.Context, appID string) (int, error) {
	var n int
	err := s.queryRow(ctx, `SELECT COUNT(*) FROM jobs WHERE app_id = ?`, appID).Scan(&n)
	return n, err
}

// ListJobs lists an app's jobs by key: those starting with prefix, in
// status ("" = any), with key > after (pagination).
func (s *Store) ListJobs(ctx context.Context, appID, prefix, status, after string, limit int) ([]Job, error) {
	q := `SELECT ` + jobCols + ` FROM jobs WHERE app_id = ?`
	args := []any{appID}
	if prefix != "" {
		// Not LIKE (keys may contain % and _), not a range (Postgres
		// collations don't order bytes): compare the leading characters.
		q += ` AND SUBSTR(job_key, 1, ?) = ?`
		args = append(args, utf8.RuneCountInString(prefix), prefix)
	}
	if status != "" {
		q += ` AND status = ?`
		args = append(args, status)
	}
	if after != "" {
		q += ` AND job_key > ?`
		args = append(args, after)
	}
	q += ` ORDER BY job_key LIMIT ?`
	args = append(args, limit)
	return s.listJobs(ctx, q, args...)
}

func (s *Store) listJobs(ctx context.Context, q string, args ...any) ([]Job, error) {
	rows, err := s.query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *j)
	}
	return out, rows.Err()
}

// DeleteJob deletes the app's job by key. False when there was none.
// Fires already queued are still delivered.
func (s *Store) DeleteJob(ctx context.Context, appID, key string) (bool, error) {
	res, err := s.exec(ctx, `DELETE FROM jobs WHERE app_id = ? AND job_key = ?`, appID, key)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n == 1, nil
}

// SetJobState sets a job's status and next fire time (pause / resume).
func (s *Store) SetJobState(ctx context.Context, appID, key, status string, nextRunAt int64) error {
	res, err := s.exec(ctx, `UPDATE jobs SET status = ?, next_run_at = ?, updated_at = ? WHERE app_id = ? AND job_key = ?`,
		status, nextRunAt, Now(), appID, key)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// Decision is what the scheduler does with one due job.
type Decision struct {
	Fire        bool  // queue a run
	ScheduledAt int64 // the fire time the run is for
	Next        int64 // next fire time (when not Done)
	Done        bool  // one-shot job finished
}

// Fire is a run to queue for a job: the outbox event's id and body.
type Fire struct {
	EventID string
	Payload string
}

// FireDue claims up to limit active jobs due at now (of enabled apps),
// decides each with decide, and — per job, in one transaction — queues
// its run and advances its schedule. Pods running this concurrently never
// claim the same job (Postgres row locks, SKIP LOCKED); a run is queued at
// most once per (job, scheduled time) either way, by its dedupe key.
// Returns how many jobs it claimed and how many runs it queued.
func (s *Store) FireDue(ctx context.Context, now int64, limit int,
	decide func(*Job) Decision, build func(*Job, int64) (Fire, error)) (claimed, fired int, err error) {
	lock := ""
	if s.dialect == "postgres" {
		lock = ` FOR UPDATE OF j SKIP LOCKED`
	}
	err = s.inTx(ctx, func(t tx) error {
		claimed, fired = 0, 0
		rows, err := t.query(ctx, `SELECT `+jobAppCols+`
			FROM jobs j JOIN apps a ON a.id = j.app_id
			WHERE j.status = ? AND j.next_run_at <= ? AND a.disabled = 0
			ORDER BY j.next_run_at LIMIT ?`+lock, JobActive, now, limit)
		if err != nil {
			return err
		}
		var due []Job
		for rows.Next() {
			j, err := scanJobApp(rows)
			if err != nil {
				rows.Close()
				return err
			}
			due = append(due, *j)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		claimed = len(due)
		for i := range due {
			j := &due[i]
			d := decide(j)
			if d.Fire {
				f, err := build(j, d.ScheduledAt)
				if err != nil {
					return err
				}
				queued, err := insertEvent(ctx, t.exec, &Event{
					ID: f.EventID, AppID: j.AppID, Type: "job.fired", SeqKey: f.EventID,
					DedupeKey: j.ID + ":" + itoa64(d.ScheduledAt), Payload: f.Payload,
					JobID: j.ID, ScheduledAt: d.ScheduledAt,
				})
				if err != nil {
					return err
				}
				if !queued {
					d.Fire = false // another claimer queued this fire
				}
			}
			status, firedAt, count := JobActive, int64(0), 0
			if d.Done {
				status = JobDone
			}
			if d.Fire {
				firedAt, count = now, 1
				fired++
			}
			if _, err := t.exec(ctx, `UPDATE jobs SET status = ?, next_run_at = ?,
				last_fired_at = CASE WHEN CAST(? AS BIGINT) > 0 THEN CAST(? AS BIGINT) ELSE last_fired_at END, fire_count = fire_count + CAST(? AS BIGINT), updated_at = ?
				WHERE id = ? AND status = ? AND next_run_at = ?`,
				status, d.Next, firedAt, firedAt, count, now, j.ID, JobActive, j.NextRunAt); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return 0, 0, err
	}
	return claimed, fired, nil
}

// TriggerJob queues a run of the app's job now, outside its schedule
// (paused jobs too). Returns the event id.
func (s *Store) TriggerJob(ctx context.Context, appID, key string, build func(*Job, int64) (Fire, error)) (string, error) {
	var id string
	err := s.inTx(ctx, func(t tx) error {
		rows, err := t.query(ctx, `SELECT `+jobAppCols+` FROM jobs j JOIN apps a ON a.id = j.app_id
			WHERE j.app_id = ? AND j.job_key = ?`, appID, key)
		if err != nil {
			return err
		}
		var j *Job
		if rows.Next() {
			j, err = scanJobApp(rows)
		}
		rows.Close()
		if err != nil {
			return err
		}
		if j == nil {
			return ErrNotFound
		}
		now := Now()
		f, err := build(j, now)
		if err != nil {
			return err
		}
		if _, err := insertEvent(ctx, t.exec, &Event{
			ID: f.EventID, AppID: appID, Type: "job.fired", SeqKey: f.EventID, Payload: f.Payload,
			JobID: j.ID, ScheduledAt: now,
		}); err != nil {
			return err
		}
		id = f.EventID
		_, err = t.exec(ctx, `UPDATE jobs SET last_fired_at = ?, fire_count = fire_count + 1 WHERE id = ?`, now, j.ID)
		return err
	})
	return id, err
}

// JobStats counts an app's jobs by status.
func (s *Store) JobStats(ctx context.Context, appID string) (map[string]int, error) {
	rows, err := s.query(ctx, `SELECT status, COUNT(*) FROM jobs WHERE app_id = ? GROUP BY status`, appID)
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

// JobRow is a job as the console lists it.
type JobRow struct {
	Job
	AppName string
}

// ListOwnerJobs lists the jobs of ownerID's apps (console), by next fire.
func (s *Store) ListOwnerJobs(ctx context.Context, ownerID, appID, status, prefix string, limit int) ([]JobRow, error) {
	q := `SELECT j.id, j.app_id, j.job_key, j.kind, j.expr, j.timezone, j.payload, j.missed, j.status,
		j.next_run_at, j.last_fired_at, j.fire_count, j.created_at, j.updated_at, p.name
		FROM jobs j JOIN apps p ON p.id = j.app_id WHERE p.owner_id = ?`
	args := []any{ownerID}
	if appID != "" {
		q += ` AND j.app_id = ?`
		args = append(args, appID)
	}
	if status != "" {
		q += ` AND j.status = ?`
		args = append(args, status)
	}
	if prefix = strings.TrimSpace(prefix); prefix != "" {
		q += ` AND SUBSTR(j.job_key, 1, ?) = ?`
		args = append(args, utf8.RuneCountInString(prefix), prefix)
	}
	q += ` ORDER BY CASE WHEN j.status = 'active' THEN 0 ELSE 1 END, j.next_run_at, j.job_key LIMIT ?`
	args = append(args, limit)
	rows, err := s.query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []JobRow
	for rows.Next() {
		var r JobRow
		if err := rows.Scan(&r.ID, &r.AppID, &r.Key, &r.Kind, &r.Expr, &r.Timezone, &r.Payload, &r.Missed, &r.Status,
			&r.NextRunAt, &r.LastFiredAt, &r.FireCount, &r.CreatedAt, &r.UpdatedAt, &r.AppName); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func itoa64(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}
