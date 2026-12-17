// Package ingest implements the HTTP API that accepts usage events.
package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/marisa-raj/meterline/internal/auth"
	"github.com/marisa-raj/meterline/internal/event"
)

const (
	maxBodyBytes = 1 << 20
	maxBatch     = 500
)

// Outcome is the result of storing one event.
type Outcome string

const (
	Accepted  Outcome = "accepted"
	Duplicate Outcome = "duplicate"
)

// Store persists events. Insert must be atomic for the whole batch: either every
// non-duplicate event and its outbox row are committed, or none are.
type Store interface {
	Insert(ctx context.Context, tenant string, evs []event.Event) ([]Outcome, error)
}

// Handler serves POST /v1/events.
type Handler struct {
	Auth  *auth.Authenticator
	Store Store
	Now   func() time.Time
	Log   *slog.Logger
}

type request struct {
	Events []event.Event `json:"events"`
}

type result struct {
	EventID string  `json:"event_id"`
	Status  Outcome `json:"status"`
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	token, ok := bearer(r)
	if !ok {
		writeError(w, http.StatusUnauthorized, "missing bearer token")
		return
	}
	tenant, ok := h.Auth.Tenant(token)
	if !ok {
		writeError(w, http.StatusUnauthorized, "invalid API key")
		return
	}

	req, err := decode(w, r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if len(req.Events) == 0 || len(req.Events) > maxBatch {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("events must contain 1-%d items", maxBatch))
		return
	}
	now := h.Now()
	for i := range req.Events {
		if err := req.Events[i].Validate(now); err != nil {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("events[%d]: %v", i, err))
			return
		}
	}

	outcomes, err := h.Store.Insert(r.Context(), tenant, req.Events)
	if err != nil {
		// Never leak database details to the client.
		h.Log.Error("insert failed", "tenant", tenant, "err", err)
		writeError(w, http.StatusInternalServerError, "internal error, safe to retry")
		return
	}

	out := make([]result, len(req.Events))
	for i, ev := range req.Events {
		out[i] = result{EventID: ev.EventID, Status: outcomes[i]}
	}
	writeJSON(w, http.StatusOK, map[string]any{"results": out})
}

func bearer(r *http.Request) (string, bool) {
	h := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if len(h) <= len(prefix) || !strings.EqualFold(h[:len(prefix)], prefix) {
		return "", false
	}
	return strings.TrimSpace(h[len(prefix):]), true
}

func decode(w http.ResponseWriter, r *http.Request) (*request, error) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields() // a client-supplied tenant_id is rejected, not ignored
	var req request
	if err := dec.Decode(&req); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			return nil, fmt.Errorf("body exceeds %d bytes", maxBodyBytes)
		}
		return nil, fmt.Errorf("invalid JSON: %v", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("unexpected data after JSON body")
	}
	return &req, nil
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
