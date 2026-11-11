package e2e_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thinkany-ai/trig/internal/api"
	"github.com/thinkany-ai/trig/internal/apps"
	"github.com/thinkany-ai/trig/internal/delivery"
	"github.com/thinkany-ai/trig/internal/event"
	"github.com/thinkany-ai/trig/internal/scheduler"
	"github.com/thinkany-ai/trig/internal/secret"
	"github.com/thinkany-ai/trig/internal/store"
)

// --- harness ---------------------------------------------------------------

// testDSN is a fresh SQLite file, or — with TRIG_TEST_POSTGRES set to an
// admin URL (postgres://me@localhost:5432/postgres?sslmode=disable) — a fresh
// Postgres database dropped after the test.
func testDSN(t *testing.T) string {
	admin := os.Getenv("TRIG_TEST_POSTGRES")
	if admin == "" {
		return "file:" + filepath.Join(t.TempDir(), "trig.db")
	}
	db, err := sql.Open("postgres", admin)
	if err != nil {
		t.Fatal(err)
	}
	name := "trig_test_" + secret.RandomHex(6)
	if _, err := db.Exec("CREATE DATABASE " + name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = db.Exec("DROP DATABASE IF EXISTS " + name + " WITH (FORCE)")
		db.Close()
	})
	u, err := url.Parse(admin)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	return u.String()
}

// clock pins store.Now for the test.
type clock struct {
	mu sync.Mutex
	ms int64
}

func useClock(t *testing.T) *clock {
	// A round minute, so "every 1m" lands on clean times.
	c := &clock{ms: time.Date(2026, 11, 11, 10, 0, 0, 0, time.UTC).UnixMilli()}
	old := store.Now
	store.Now = func() int64 { c.mu.Lock(); defer c.mu.Unlock(); return c.ms }
	t.Cleanup(func() { store.Now = old })
	return c
}

func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	c.ms += d.Milliseconds()
	c.mu.Unlock()
}

type hook struct {
	t      *testing.T
	secret string
	srv    *httptest.Server

	mu       sync.Mutex
	got      []event.Payload
	attempts []string
	fail     int // answer this many 500s first
	badSig   int
}

func newHook(t *testing.T) *hook {
	h := &hook{t: t}
	h.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		h.mu.Lock()
		defer h.mu.Unlock()
		if !h.verify(r.Header.Get("X-Trig-Signature"), body) {
			h.badSig++
			w.WriteHeader(401)
			return
		}
		h.attempts = append(h.attempts, r.Header.Get("X-Trig-Attempt"))
		if h.fail > 0 {
			h.fail--
			w.WriteHeader(500)
			return
		}
		var p event.Payload
		if err := json.Unmarshal(body, &p); err != nil {
			t.Errorf("bad body: %v", err)
		}
		if p.ID != r.Header.Get("X-Trig-Event-Id") || r.Header.Get("X-Trig-Event-Type") != p.Type {
			t.Errorf("headers don't match body")
		}
		h.got = append(h.got, p)
		w.WriteHeader(204)
	}))
	t.Cleanup(h.srv.Close)
	return h
}

func (h *hook) verify(sig string, body []byte) bool {
	var ts, v1 string
	for _, part := range strings.Split(sig, ",") {
		k, v, _ := strings.Cut(part, "=")
		switch k {
		case "t":
			ts = v
		case "v1":
			v1 = v
		}
	}
	mac := hmac.New(sha256.New, []byte(h.secret))
	fmt.Fprintf(mac, "%s.", ts)
	mac.Write(body)
	return ts != "" && hmac.Equal([]byte(v1), []byte(hex.EncodeToString(mac.Sum(nil))))
}

func (h *hook) payloads() []event.Payload {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]event.Payload(nil), h.got...)
}

type env struct {
	t     *testing.T
	st    *store.Store
	box   *secret.Box
	api   *httptest.Server
	sched *scheduler.Scheduler
	dl    *delivery.Deliverer
}

func newEnv(t *testing.T, cfg api.Config) *env {
	t.Helper()
	st, err := store.Open(context.Background(), testDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	box, _ := secret.NewBox("test-key")
	srv := httptest.NewServer(api.New(st, box, cfg).Handler())
	t.Cleanup(srv.Close)
	return &env{t: t, st: st, box: box, api: srv,
		sched: scheduler.New(st, scheduler.Config{Pod: "pod-a", Batch: 7}),
		dl:    delivery.New(st, box, delivery.Config{Worker: "pod-a", AllowPrivate: true, PerApp: 2}),
	}
}

// app creates an app with webhook h (nil = none); returns its API key.
func (e *env) app(name string, h *hook) (string, *store.App) {
	e.t.Helper()
	u := ""
	if h != nil {
		u = h.srv.URL
	}
	a, key, err := apps.Create(context.Background(), e.st, e.box, "owner-1", name, u)
	if err != nil {
		e.t.Fatal(err)
	}
	if h != nil {
		h.secret, _ = apps.WebhookSecret(e.box, a)
	}
	return key, a
}

func (e *env) call(key, method, path string, body any) (int, map[string]any) {
	e.t.Helper()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, e.api.URL+path, rd)
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	out := map[string]any{}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func jobPath(key string) string { return "/v1/jobs/" + url.PathEscape(key) }

func job(out map[string]any) map[string]any { m, _ := out["job"].(map[string]any); return m }

func errCode(out map[string]any) string {
	e, _ := out["error"].(map[string]any)
	s, _ := e["code"].(string)
	return s
}

// drain delivers everything due now.
func (e *env) drain() {
	for e.dl.Round(context.Background()) > 0 {
	}
}

// --- tests -----------------------------------------------------------------

func TestJobsAPI(t *testing.T) {
	useClock(t)
	e := newEnv(t, api.Config{MaxJobsPerApp: 3})
	keyA, _ := e.app("A", nil)
	keyB, _ := e.app("B", nil)

	if code, _ := e.call("", "GET", "/v1/jobs", nil); code != 401 {
		t.Fatalf("no key: %d", code)
	}
	if code, _ := e.call("trig_nope", "GET", "/v1/jobs", nil); code != 401 {
		t.Fatalf("bad key: %d", code)
	}
	if code, out := e.call("", "GET", "/v1/health", nil); code != 200 || out["ok"] != true {
		t.Fatalf("health: %d %v", code, out)
	}

	body := map[string]any{"schedule": map[string]any{"kind": "cron", "expr": "0 8 * * *", "timezone": "Asia/Shanghai"}, "payload": map[string]any{"userId": 42}}
	code, out := e.call(keyA, "PUT", jobPath("digest:user/42"), body)
	if code != 201 || out["created"] != true {
		t.Fatalf("create: %d %v", code, out)
	}
	j := job(out)
	if j["key"] != "digest:user/42" || j["status"] != "active" || j["nextRunAt"] != "2026-11-12T00:00:00Z" || j["missed"] != "once" {
		t.Fatalf("job: %v", j)
	}
	id := j["id"]
	// Replace: same id, new schedule.
	body["schedule"] = map[string]any{"kind": "every", "expr": "1h"}
	code, out = e.call(keyA, "PUT", jobPath("digest:user/42"), body)
	if code != 200 || out["created"] != false || job(out)["id"] != id || job(out)["nextRunAt"] != "2026-11-11T11:00:00Z" {
		t.Fatalf("replace: %d %v", code, out)
	}
	if code, out := e.call(keyA, "GET", jobPath("digest:user/42"), nil); code != 200 || job(out)["payload"].(map[string]any)["userId"] != float64(42) {
		t.Fatalf("get: %d %v", code, out)
	}

	// Validation.
	for _, c := range []struct {
		key  string
		body any
		code string
	}{
		{"bad key!", body, "invalid_request"},
		{"k", map[string]any{"schedule": map[string]any{"kind": "cron", "expr": "nope"}}, "invalid_schedule"},
		{"k", map[string]any{"schedule": map[string]any{"kind": "every", "expr": "10s"}}, "invalid_schedule"},
		{"k", map[string]any{"schedule": map[string]any{"kind": "cron", "expr": "0 0 30 2 *"}}, "invalid_schedule"},
		{"k", map[string]any{"schedule": map[string]any{"kind": "at", "expr": "2027-01-01T00:00:00Z"}, "missed": "maybe"}, "invalid_request"},
		{"k", map[string]any{"schedule": map[string]any{"kind": "at", "expr": "2027-01-01T00:00:00Z"}, "payload": strings.Repeat("x", 17<<10)}, "invalid_request"},
	} {
		if code, out := e.call(keyA, "PUT", jobPath(c.key), c.body); code != 400 || errCode(out) != c.code {
			t.Errorf("%s %v: %d %v", c.key, c.body, code, out)
		}
	}

	// Isolation: B can't see A's job.
	if code, _ := e.call(keyB, "GET", jobPath("digest:user/42"), nil); code != 404 {
		t.Fatalf("B reads A's job: %d", code)
	}
	if code, out := e.call(keyB, "DELETE", jobPath("digest:user/42"), nil); code != 200 || out["deleted"] != false {
		t.Fatalf("B deletes A's job: %d %v", code, out)
	}
	if code, _ := e.call(keyB, "POST", jobPath("digest:user/42")+"/trigger", nil); code != 404 {
		t.Fatalf("B triggers A's job: %d", code)
	}

	// List: prefix, status, pagination; job limit.
	e.call(keyA, "PUT", jobPath("digest:user/43"), body)
	e.call(keyA, "PUT", jobPath("other"), body)
	if code, out := e.call(keyA, "PUT", jobPath("fourth"), body); code != 409 || errCode(out) != "job_limit" {
		t.Fatalf("limit: %d %v", code, out)
	}
	_, out = e.call(keyA, "GET", "/v1/jobs?prefix=digest:&limit=1", nil)
	if js := out["jobs"].([]any); len(js) != 1 || out["nextCursor"] != "digest:user/42" {
		t.Fatalf("page 1: %v", out)
	}
	_, out = e.call(keyA, "GET", "/v1/jobs?prefix=digest:&limit=1&cursor="+url.QueryEscape("digest:user/42"), nil)
	if js := out["jobs"].([]any); len(js) != 1 || js[0].(map[string]any)["key"] != "digest:user/43" || out["nextCursor"] != "" {
		t.Fatalf("page 2: %v", out)
	}
	if _, out := e.call(keyB, "GET", "/v1/jobs", nil); len(out["jobs"].([]any)) != 0 {
		t.Fatal("B lists A's jobs")
	}

	// Pause / resume.
	if code, out := e.call(keyA, "POST", jobPath("other")+"/pause", nil); code != 200 || job(out)["status"] != "paused" || job(out)["nextRunAt"] != nil {
		t.Fatalf("pause: %d %v", code, out)
	}
	if _, out := e.call(keyA, "GET", "/v1/jobs?status=paused", nil); len(out["jobs"].([]any)) != 1 {
		t.Fatalf("status filter: %v", out)
	}
	if code, out := e.call(keyA, "POST", jobPath("other")+"/resume", nil); code != 200 || job(out)["status"] != "active" {
		t.Fatalf("resume: %d %v", code, out)
	}
	if code, out := e.call(keyA, "DELETE", jobPath("other"), nil); code != 200 || out["deleted"] != true {
		t.Fatalf("delete: %d %v", code, out)
	}
	if code, _ := e.call(keyA, "GET", jobPath("other"), nil); code != 404 {
		t.Fatal("deleted job still there")
	}
}

func TestFiresOnScheduleAndDelivers(t *testing.T) {
	clk := useClock(t)
	e := newEnv(t, api.Config{})
	h := newHook(t)
	key, a := e.app("weclaw", h)
	e.call(key, "PUT", jobPath("ping:1"), map[string]any{"schedule": map[string]any{"kind": "every", "expr": "1m"}, "payload": map[string]any{"n": 1}})

	if n := e.sched.Tick(context.Background()); n != 0 {
		t.Fatalf("fired early: %d", n)
	}
	clk.add(time.Minute)
	if n := e.sched.Tick(context.Background()); n != 1 {
		t.Fatalf("due: fired %d", n)
	}
	if n := e.sched.Tick(context.Background()); n != 0 {
		t.Fatalf("fired twice: %d", n)
	}
	e.drain()
	got := h.payloads()
	if len(got) != 1 || h.badSig != 0 {
		t.Fatalf("delivered %d (bad sig %d)", len(got), h.badSig)
	}
	p := got[0]
	if p.Type != "job.fired" || p.Job.Key != "ping:1" || p.App.ID != a.ID || p.App.Name != "weclaw" ||
		p.ScheduledAt != "2026-11-11T10:01:00Z" || string(p.Payload) != `{"n":1}` || p.Manual {
		t.Fatalf("payload: %+v", p)
	}
	clk.add(time.Minute)
	e.sched.Tick(context.Background())
	e.drain()
	if got := h.payloads(); len(got) != 2 || got[1].ScheduledAt != "2026-11-11T10:02:00Z" {
		t.Fatalf("second fire: %+v", got)
	}
	_, out := e.call(key, "GET", jobPath("ping:1")+"/runs", nil)
	runs := out["runs"].([]any)
	if len(runs) != 2 || runs[0].(map[string]any)["status"] != "delivered" || runs[0].(map[string]any)["deliveredAt"] == nil {
		t.Fatalf("runs: %v", out)
	}
	if _, out := e.call(key, "GET", jobPath("ping:1"), nil); job(out)["fireCount"] != float64(2) || job(out)["lastFiredAt"] == nil {
		t.Fatalf("counters: %v", out)
	}

	// A disabled app's jobs don't fire.
	a.Disabled = true
	_ = e.st.UpdateApp(context.Background(), a)
	clk.add(time.Minute)
	if n := e.sched.Tick(context.Background()); n != 0 {
		t.Fatalf("disabled app fired: %d", n)
	}
}

func TestOneShotFinishes(t *testing.T) {
	clk := useClock(t)
	e := newEnv(t, api.Config{})
	h := newHook(t)
	key, _ := e.app("p", h)
	e.call(key, "PUT", jobPath("reengage:user:42"), map[string]any{"schedule": map[string]any{"kind": "at", "expr": "2026-11-18T10:00:00Z"}})
	clk.add(7 * 24 * time.Hour)
	if n := e.sched.Tick(context.Background()); n != 1 {
		t.Fatalf("fired %d", n)
	}
	e.drain()
	_, out := e.call(key, "GET", jobPath("reengage:user:42"), nil)
	if job(out)["status"] != "done" || job(out)["nextRunAt"] != nil {
		t.Fatalf("after fire: %v", out)
	}
	if code, out := e.call(key, "POST", jobPath("reengage:user:42")+"/resume", nil); code != 409 || errCode(out) != "job_done" {
		t.Fatalf("resume done: %d %v", code, out)
	}
	// PUT again reschedules (the "push back on every message" pattern).
	_, out = e.call(key, "PUT", jobPath("reengage:user:42"), map[string]any{"schedule": map[string]any{"kind": "at", "expr": "2026-11-25T10:00:00Z"}})
	if job(out)["status"] != "active" || job(out)["nextRunAt"] != "2026-11-25T10:00:00Z" {
		t.Fatalf("rescheduled: %v", out)
	}
	if len(h.payloads()) != 1 {
		t.Fatal("one delivery")
	}
}

func TestMissedPolicy(t *testing.T) {
	clk := useClock(t)
	e := newEnv(t, api.Config{})
	h := newHook(t)
	key, _ := e.app("p", h)
	e.call(key, "PUT", jobPath("once"), map[string]any{"schedule": map[string]any{"kind": "every", "expr": "1m"}})
	e.call(key, "PUT", jobPath("skip"), map[string]any{"schedule": map[string]any{"kind": "every", "expr": "1m"}, "missed": "skip"})
	clk.add(30 * time.Minute) // down for half an hour
	if n := e.sched.Tick(context.Background()); n != 1 {
		t.Fatalf("after downtime fired %d, want 1 (once)", n)
	}
	e.drain()
	got := h.payloads()
	if len(got) != 1 || got[0].Job.Key != "once" || got[0].ScheduledAt != "2026-11-11T10:01:00Z" {
		t.Fatalf("missed fire: %+v", got)
	}
	for _, k := range []string{"once", "skip"} {
		_, out := e.call(key, "GET", jobPath(k), nil)
		if job(out)["nextRunAt"] != "2026-11-11T10:31:00Z" {
			t.Fatalf("%s next: %v", k, job(out)["nextRunAt"])
		}
	}
}

func TestRetriesOn5xx(t *testing.T) {
	clk := useClock(t)
	e := newEnv(t, api.Config{})
	h := newHook(t)
	h.fail = 1
	key, _ := e.app("p", h)
	e.call(key, "PUT", jobPath("j"), map[string]any{"schedule": map[string]any{"kind": "every", "expr": "1m"}})
	clk.add(time.Minute)
	e.sched.Tick(context.Background())
	e.drain()
	_, out := e.call(key, "GET", jobPath("j")+"/runs", nil)
	r := out["runs"].([]any)[0].(map[string]any)
	if r["status"] != "pending" || r["attempts"] != float64(1) || !strings.Contains(r["lastError"].(string), "500") {
		t.Fatalf("after 500: %v", r)
	}
	clk.add(5 * time.Second)
	e.drain()
	_, out = e.call(key, "GET", jobPath("j")+"/runs", nil)
	if r := out["runs"].([]any)[0].(map[string]any); r["status"] != "delivered" {
		t.Fatalf("after retry: %v", r)
	}
	if len(h.payloads()) != 1 || strings.Join(h.attempts, ",") != "1,2" {
		t.Fatalf("attempts: %v", h.attempts)
	}
}

func TestTriggerAndPerAppCap(t *testing.T) {
	useClock(t)
	e := newEnv(t, api.Config{})
	h := newHook(t)
	key, _ := e.app("p", h)
	e.call(key, "PUT", jobPath("j"), map[string]any{"schedule": map[string]any{"kind": "cron", "expr": "@yearly"}, "paused": true})
	for i := 0; i < 5; i++ {
		if code, out := e.call(key, "POST", jobPath("j")+"/trigger", nil); code != 202 || out["runId"] == nil {
			t.Fatalf("trigger: %d %v", code, out)
		}
	}
	// PerApp is 2: a round sends at most 2 of this app's runs.
	if n := e.dl.Round(context.Background()); n != 2 {
		t.Fatalf("round 1 sent %d", n)
	}
	if n := e.dl.Round(context.Background()); n != 2 {
		t.Fatalf("round 2 sent %d (released runs must be claimable again)", n)
	}
	e.drain()
	got := h.payloads()
	if len(got) != 5 || !got[0].Manual {
		t.Fatalf("manual runs: %d %+v", len(got), got)
	}
	_, out := e.call(key, "GET", jobPath("j"), nil)
	if job(out)["status"] != "paused" || job(out)["fireCount"] != float64(5) {
		t.Fatalf("trigger leaves the schedule alone: %v", out)
	}
}

// Two schedulers on one database (two pods) queue each fire exactly once.
func TestConcurrentSchedulersFireOnce(t *testing.T) {
	clk := useClock(t)
	dsn := testDSN(t)
	open := func() *store.Store {
		st, err := store.Open(context.Background(), dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { st.Close() })
		return st
	}
	st1, st2 := open(), open()
	box, _ := secret.NewBox("k")
	a, key, err := apps.Create(context.Background(), st1, box, "o", "p", "")
	if err != nil {
		t.Fatal(err)
	}
	_ = key
	const jobs = 60
	for i := 0; i < jobs; i++ {
		if _, err := st1.PutJob(context.Background(), &store.Job{
			ID: secret.ID("job_"), AppID: a.ID, Key: fmt.Sprintf("k%02d", i), Kind: "every", Expr: "1m", Timezone: "UTC",
			Payload: "null", Missed: "once", Status: store.JobActive, NextRunAt: store.Now() + 60_000,
		}, 1000); err != nil {
			t.Fatal(err)
		}
	}
	clk.add(time.Minute)
	s1 := scheduler.New(st1, scheduler.Config{Pod: "a", Batch: 5})
	s2 := scheduler.New(st2, scheduler.Config{Pod: "b", Batch: 5})
	var wg sync.WaitGroup
	for _, s := range []*scheduler.Scheduler{s1, s2} {
		wg.Add(1)
		go func(s *scheduler.Scheduler) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				s.Tick(context.Background())
			}
		}(s)
	}
	wg.Wait()
	for _, s := range []*scheduler.Scheduler{s1, s2} {
		s.Tick(context.Background()) // anything a contended tick left behind
	}
	jl, err := st1.ListJobs(context.Background(), a.ID, "", "", "", 1000)
	if err != nil {
		t.Fatal(err)
	}
	for _, j := range jl {
		runs, err := st1.ListJobRuns(context.Background(), a.ID, j.ID, 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(runs) != 1 || j.FireCount != 1 {
			t.Fatalf("%s: %d runs, fire count %d", j.Key, len(runs), j.FireCount)
		}
	}
}
