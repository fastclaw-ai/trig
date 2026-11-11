// Package api is trig's app API: products call /v1/* with an app API key
// (Authorization: Bearer trig_…) to manage their jobs. Every pod serves it:
// state lives in the database. The console (/admin) is package console.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"

	"github.com/thinkany-ai/trig/internal/secret"
	"github.com/thinkany-ai/trig/internal/store"
)

// Config tunes the API.
type Config struct {
	Version string
	// MaxJobsPerApp caps an app's jobs, default 100000.
	MaxJobsPerApp int
}

// Server serves the API.
type Server struct {
	st  *store.Store
	box *secret.Box
	cfg Config
}

// New returns a server.
func New(st *store.Store, box *secret.Box, cfg Config) *Server {
	if cfg.MaxJobsPerApp == 0 {
		cfg.MaxJobsPerApp = 100000
	}
	return &Server{st: st, box: box, cfg: cfg}
}

// Handler returns the routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.health)
	mux.HandleFunc("GET /v1/health", s.health)

	app := func(h func(http.ResponseWriter, *http.Request, *store.App)) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			a, ok := s.authApp(w, r)
			if ok {
				h(w, r, a)
			}
		}
	}
	mux.HandleFunc("GET /v1/app", app(s.getApp))
	// Keys may contain "/": send them URL-encoded (%2F) so each stays one
	// path segment.
	mux.HandleFunc("GET /v1/jobs", app(s.listJobs))
	mux.HandleFunc("PUT /v1/jobs/{key}", app(s.putJob))
	mux.HandleFunc("GET /v1/jobs/{key}", app(s.getJob))
	mux.HandleFunc("DELETE /v1/jobs/{key}", app(s.deleteJob))
	mux.HandleFunc("POST /v1/jobs/{key}/pause", app(s.pauseJob))
	mux.HandleFunc("POST /v1/jobs/{key}/resume", app(s.resumeJob))
	mux.HandleFunc("POST /v1/jobs/{key}/trigger", app(s.triggerJob))
	mux.HandleFunc("GET /v1/jobs/{key}/runs", app(s.jobRuns))

	return mux
}

func (s *Server) authApp(w http.ResponseWriter, r *http.Request) (*store.App, bool) {
	tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || !strings.HasPrefix(tok, "trig_") {
		writeErr(w, http.StatusUnauthorized, "unauthorized", "Authorization: Bearer <trig app key> required")
		return nil, false
	}
	a, keyID, lastUsed, err := s.st.AppByKeyHash(r.Context(), secret.HashKey(tok))
	if err != nil {
		writeErr(w, http.StatusUnauthorized, "unauthorized", "invalid API key")
		return nil, false
	}
	if store.Now()-lastUsed > 60_000 { // "last used" to the minute, not a write per call
		_ = s.st.TouchAPIKey(r.Context(), keyID)
	}
	if a.Disabled {
		writeErr(w, http.StatusForbidden, "forbidden", "app disabled")
		return nil, false
	}
	return a, true
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "version": s.cfg.Version})
}

func (s *Server) getApp(w http.ResponseWriter, r *http.Request, a *store.App) {
	runs, err := s.st.EventStats(r.Context(), a.ID)
	if err != nil {
		writeServerErr(w, err)
		return
	}
	jobs, err := s.st.JobStats(r.Context(), a.ID)
	if err != nil {
		writeServerErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"app": a, "jobs": jobs, "runs": runs, "maxJobs": s.cfg.MaxJobsPerApp})
}

// --- helpers ---

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// writeErr writes {"error": {"code", "message"}}.
func writeErr(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": msg}})
}

func writeServerErr(w http.ResponseWriter, err error) {
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "not_found", "not found")
		return
	}
	if errors.Is(err, context.Canceled) {
		return
	}
	slog.Error("api error", "error", err)
	writeErr(w, http.StatusInternalServerError, "internal", "internal error")
}

func decode(w http.ResponseWriter, r *http.Request, max int64, v any) bool {
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, max)).Decode(v); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_request", "invalid JSON body: "+err.Error())
		return false
	}
	return true
}
