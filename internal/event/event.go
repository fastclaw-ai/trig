// Package event defines the webhook body trig sends when a job fires.
package event

import (
	"encoding/json"
	"time"

	"github.com/thinkany-ai/trig/internal/secret"
	"github.com/thinkany-ai/trig/internal/store"
)

// JobFired is the only event type besides the console's test "ping".
const JobFired = "job.fired"

// Payload is the webhook body.
type Payload struct {
	ID          string          `json:"id"`
	Type        string          `json:"type"`
	CreatedAt   string          `json:"createdAt"` // RFC3339, when the run was queued
	App         App             `json:"app"`
	Job         Job             `json:"job"`
	ScheduledAt string          `json:"scheduledAt"` // the fire time this run is for
	FiredAt     string          `json:"firedAt"`     // when trig queued it
	Manual      bool            `json:"manual,omitempty"`
	Payload     json.RawMessage `json:"payload"` // the job's payload, verbatim
}

// App identifies the app.
type App struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// Job identifies the job that fired.
type Job struct {
	ID       string   `json:"id"`
	Key      string   `json:"key"`
	Schedule Schedule `json:"schedule"`
}

// Schedule is the job's schedule as set.
type Schedule struct {
	Kind     string `json:"kind"`
	Expr     string `json:"expr"`
	Timezone string `json:"timezone"`
}

func rfc(ms int64) string { return time.UnixMilli(ms).UTC().Format(time.RFC3339Nano) }

// Build makes the run of job j for scheduledAt (unix ms). manual: fired by
// the trigger API rather than the schedule.
func Build(j *store.Job, scheduledAt int64, manual bool) (store.Fire, error) {
	now := store.Now()
	p := Payload{
		ID: secret.ID("evt_"), Type: JobFired, CreatedAt: rfc(now),
		App:         App{ID: j.AppID, Name: j.AppName},
		Job:         Job{ID: j.ID, Key: j.Key, Schedule: Schedule{Kind: j.Kind, Expr: j.Expr, Timezone: j.Timezone}},
		ScheduledAt: rfc(scheduledAt), FiredAt: rfc(now), Manual: manual,
		Payload: json.RawMessage(j.Payload),
	}
	if len(p.Payload) == 0 {
		p.Payload = json.RawMessage("null")
	}
	body, err := json.Marshal(p)
	if err != nil {
		return store.Fire{}, err
	}
	return store.Fire{EventID: p.ID, Payload: string(body)}, nil
}
