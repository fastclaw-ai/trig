package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"github.com/thinkany-ai/trig/internal/event"
	"github.com/thinkany-ai/trig/internal/schedule"
	"github.com/thinkany-ai/trig/internal/secret"
	"github.com/thinkany-ai/trig/internal/store"
)

const (
	maxPayloadBytes = 16 << 10
	maxListLimit    = 500
)

var keyRe = regexp.MustCompile(`^[A-Za-z0-9._:@/-]{1,200}$`)

// ValidKey reports whether key is a usable job key.
func ValidKey(key string) bool { return keyRe.MatchString(key) }

// jobJSON is a job as the API returns it.
type jobJSON struct {
	ID          string          `json:"id"`
	Key         string          `json:"key"`
	Schedule    event.Schedule  `json:"schedule"`
	Payload     json.RawMessage `json:"payload"`
	Missed      string          `json:"missed"`
	Status      string          `json:"status"`
	NextRunAt   *string         `json:"nextRunAt"`
	LastFiredAt *string         `json:"lastFiredAt"`
	FireCount   int64           `json:"fireCount"`
	CreatedAt   string          `json:"createdAt"`
	UpdatedAt   string          `json:"updatedAt"`
}

func ts(ms int64) string { return time.UnixMilli(ms).UTC().Format(time.RFC3339Nano) }

func optTS(ms int64) *string {
	if ms == 0 {
		return nil
	}
	s := ts(ms)
	return &s
}

func toJSON(j *store.Job) jobJSON {
	out := jobJSON{
		ID: j.ID, Key: j.Key, Schedule: event.Schedule{Kind: j.Kind, Expr: j.Expr, Timezone: j.Timezone},
		Payload: json.RawMessage(j.Payload), Missed: j.Missed, Status: j.Status,
		LastFiredAt: optTS(j.LastFiredAt), FireCount: j.FireCount,
		CreatedAt: ts(j.CreatedAt), UpdatedAt: ts(j.UpdatedAt),
	}
	if j.Status == store.JobActive {
		out.NextRunAt = optTS(j.NextRunAt)
	}
	if len(out.Payload) == 0 {
		out.Payload = json.RawMessage("null")
	}
	return out
}

func (s *Server) key(w http.ResponseWriter, r *http.Request) (string, bool) {
	k := r.PathValue("key")
	if !ValidKey(k) {
		writeErr(w, http.StatusBadRequest, "invalid_request", `key must be 1–200 characters of A–Z a–z 0–9 . _ : @ / - (URL-encode "/" as %2F)`)
		return "", false
	}
	return k, true
}

// PUT /v1/jobs/{key}
//
//	{"schedule": {"kind": "cron"|"at"|"every", "expr", "timezone"?},
//	 "payload"?: any JSON, "missed"?: "once"|"skip", "paused"?: bool}
//
// Creates the job, or replaces it (its id, fire count and last fire stay).
func (s *Server) putJob(w http.ResponseWriter, r *http.Request, a *store.App) {
	key, ok := s.key(w, r)
	if !ok {
		return
	}
	var req struct {
		Schedule event.Schedule  `json:"schedule"`
		Payload  json.RawMessage `json:"payload"`
		Missed   string          `json:"missed"`
		Paused   bool            `json:"paused"`
	}
	if !decode(w, r, maxPayloadBytes+4096, &req) {
		return
	}
	sch, err := schedule.Parse(req.Schedule.Kind, req.Schedule.Expr, req.Schedule.Timezone)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_schedule", err.Error())
		return
	}
	now := time.UnixMilli(store.Now())
	first := sch.First(now)
	if first.IsZero() {
		writeErr(w, http.StatusBadRequest, "invalid_schedule", "the schedule never fires")
		return
	}
	switch req.Missed {
	case "":
		req.Missed = store.MissedOnce
	case store.MissedOnce, store.MissedSkip:
	default:
		writeErr(w, http.StatusBadRequest, "invalid_request", `missed must be "once" or "skip"`)
		return
	}
	payload := bytes.TrimSpace(req.Payload)
	if len(payload) == 0 {
		payload = []byte("null")
	}
	if len(payload) > maxPayloadBytes {
		writeErr(w, http.StatusBadRequest, "invalid_request", "payload is larger than 16 KB")
		return
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, payload); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_request", "payload must be JSON")
		return
	}
	status := store.JobActive
	if req.Paused {
		status = store.JobPaused
	}
	j := &store.Job{
		ID: secret.ID("job_"), AppID: a.ID, Key: key, Kind: sch.Kind, Expr: sch.Expr, Timezone: sch.Timezone,
		Payload: compact.String(), Missed: req.Missed, Status: status, NextRunAt: first.UnixMilli(),
	}
	created, err := s.st.PutJob(r.Context(), j, s.cfg.MaxJobsPerApp)
	if errors.Is(err, store.ErrTooManyJobs) {
		writeErr(w, http.StatusConflict, "job_limit", "this app reached its job limit ("+strconv.Itoa(s.cfg.MaxJobsPerApp)+"); delete jobs it no longer needs")
		return
	} else if err != nil {
		writeServerErr(w, err)
		return
	}
	saved, err := s.st.GetJob(r.Context(), a.ID, key)
	if err != nil {
		writeServerErr(w, err)
		return
	}
	status2 := http.StatusOK
	if created {
		status2 = http.StatusCreated
	}
	writeJSON(w, status2, map[string]any{"job": toJSON(saved), "created": created})
}

// GET /v1/jobs/{key}
func (s *Server) getJob(w http.ResponseWriter, r *http.Request, a *store.App) {
	key, ok := s.key(w, r)
	if !ok {
		return
	}
	j, err := s.st.GetJob(r.Context(), a.ID, key)
	if err != nil {
		writeServerErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"job": toJSON(j)})
}

// DELETE /v1/jobs/{key} — idempotent: {"deleted": false} when there was none.
func (s *Server) deleteJob(w http.ResponseWriter, r *http.Request, a *store.App) {
	key, ok := s.key(w, r)
	if !ok {
		return
	}
	deleted, err := s.st.DeleteJob(r.Context(), a.ID, key)
	if err != nil {
		writeServerErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": deleted})
}

// GET /v1/jobs?prefix=&status=&limit=&cursor=
func (s *Server) listJobs(w http.ResponseWriter, r *http.Request, a *store.App) {
	q := r.URL.Query()
	status := q.Get("status")
	switch status {
	case "", store.JobActive, store.JobPaused, store.JobDone:
	default:
		writeErr(w, http.StatusBadRequest, "invalid_request", "status must be active, paused or done")
		return
	}
	limit := 100
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > maxListLimit {
			writeErr(w, http.StatusBadRequest, "invalid_request", "limit must be 1–500")
			return
		}
		limit = n
	}
	jobs, err := s.st.ListJobs(r.Context(), a.ID, q.Get("prefix"), status, q.Get("cursor"), limit+1)
	if err != nil {
		writeServerErr(w, err)
		return
	}
	next := ""
	if len(jobs) > limit {
		jobs = jobs[:limit]
		next = jobs[limit-1].Key
	}
	out := make([]jobJSON, 0, len(jobs))
	for i := range jobs {
		out = append(out, toJSON(&jobs[i]))
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": out, "nextCursor": next})
}

// POST /v1/jobs/{key}/pause
func (s *Server) pauseJob(w http.ResponseWriter, r *http.Request, a *store.App) {
	s.setState(w, r, a, store.JobPaused)
}

// POST /v1/jobs/{key}/resume — continues from now (an "at" job keeps its time).
func (s *Server) resumeJob(w http.ResponseWriter, r *http.Request, a *store.App) {
	s.setState(w, r, a, store.JobActive)
}

func (s *Server) setState(w http.ResponseWriter, r *http.Request, a *store.App, status string) {
	key, ok := s.key(w, r)
	if !ok {
		return
	}
	j, err := s.st.GetJob(r.Context(), a.ID, key)
	if err != nil {
		writeServerErr(w, err)
		return
	}
	if j.Status == store.JobDone {
		writeErr(w, http.StatusConflict, "job_done", "this one-shot job already fired; PUT it again to reschedule")
		return
	}
	next := j.NextRunAt
	if status == store.JobActive && j.Status != store.JobActive {
		sch, err := schedule.Parse(j.Kind, j.Expr, j.Timezone)
		if err != nil {
			writeErr(w, http.StatusConflict, "invalid_schedule", err.Error())
			return
		}
		next = sch.First(time.UnixMilli(store.Now())).UnixMilli()
	}
	if err := s.st.SetJobState(r.Context(), a.ID, key, status, next); err != nil {
		writeServerErr(w, err)
		return
	}
	j, err = s.st.GetJob(r.Context(), a.ID, key)
	if err != nil {
		writeServerErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"job": toJSON(j)})
}

// POST /v1/jobs/{key}/trigger — fire once now, schedule unchanged.
func (s *Server) triggerJob(w http.ResponseWriter, r *http.Request, a *store.App) {
	key, ok := s.key(w, r)
	if !ok {
		return
	}
	id, err := s.st.TriggerJob(r.Context(), a.ID, key, func(j *store.Job, at int64) (store.Fire, error) {
		return event.Build(j, at, true)
	})
	if err != nil {
		writeServerErr(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"runId": id})
}

type runJSON struct {
	ID          string  `json:"id"`
	Status      string  `json:"status"`
	Attempts    int     `json:"attempts"`
	LastError   string  `json:"lastError,omitempty"`
	Manual      bool    `json:"manual"`
	ScheduledAt string  `json:"scheduledAt"`
	FiredAt     string  `json:"firedAt"`
	DeliveredAt *string `json:"deliveredAt"`
}

// GET /v1/jobs/{key}/runs?limit= — the job's recent runs (kept 7 days).
func (s *Server) jobRuns(w http.ResponseWriter, r *http.Request, a *store.App) {
	key, ok := s.key(w, r)
	if !ok {
		return
	}
	limit := 20
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 100 {
			writeErr(w, http.StatusBadRequest, "invalid_request", "limit must be 1–100")
			return
		}
		limit = n
	}
	j, err := s.st.GetJob(r.Context(), a.ID, key)
	if err != nil {
		writeServerErr(w, err)
		return
	}
	runs, err := s.st.ListJobRuns(r.Context(), a.ID, j.ID, limit)
	if err != nil {
		writeServerErr(w, err)
		return
	}
	out := make([]runJSON, 0, len(runs))
	for _, rn := range runs {
		out = append(out, runJSON{
			ID: rn.ID, Status: rn.Status, Attempts: rn.Attempts, LastError: rn.LastError,
			Manual: rn.DedupeKey == "", ScheduledAt: ts(rn.ScheduledAt), FiredAt: ts(rn.CreatedAt),
			DeliveredAt: optTS(rn.DeliveredAt),
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"runs": out})
}
