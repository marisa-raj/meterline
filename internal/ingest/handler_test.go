package ingest

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/marisa-raj/meterline/internal/auth"
	"github.com/marisa-raj/meterline/internal/event"
)

// memStore is an in-memory Store that mimics the Postgres primary-key behaviour.
type memStore struct {
	seen    map[string]bool
	tenants []string
	fail    error
}

func (m *memStore) Insert(_ context.Context, tenant string, evs []event.Event) ([]Outcome, error) {
	if m.fail != nil {
		return nil, m.fail
	}
	m.tenants = append(m.tenants, tenant)
	out := make([]Outcome, len(evs))
	for i, e := range evs {
		k := tenant + "/" + e.EventID
		if m.seen[k] {
			out[i] = Duplicate
			continue
		}
		m.seen[k] = true
		out[i] = Accepted
	}
	return out, nil
}

var fixedNow = time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)

func newHandler(t *testing.T, store Store) *Handler {
	t.Helper()
	a, err := auth.Parse("key-aaaaaaaa:tenant-a,key-bbbbbbbb:tenant-b")
	if err != nil {
		t.Fatal(err)
	}
	return &Handler{
		Auth:  a,
		Store: store,
		Now:   func() time.Time { return fixedNow },
		Log:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func post(h http.Handler, key, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/events", strings.NewReader(body))
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

const oneEvent = `{"events":[{"event_id":"e1","meter":"api.calls","quantity":1,"occurred_at":"2026-12-17T11:59:00Z"}]}`

func TestRequiresAuth(t *testing.T) {
	h := newHandler(t, &memStore{seen: map[string]bool{}})
	if rec := post(h, "", oneEvent); rec.Code != http.StatusUnauthorized {
		t.Fatalf("no key: got %d", rec.Code)
	}
	if rec := post(h, "not-a-real-key", oneEvent); rec.Code != http.StatusUnauthorized {
		t.Fatalf("bad key: got %d", rec.Code)
	}
}

func TestAcceptThenDuplicate(t *testing.T) {
	h := newHandler(t, &memStore{seen: map[string]bool{}})
	first := post(h, "key-aaaaaaaa", oneEvent)
	if first.Code != 200 || !strings.Contains(first.Body.String(), `"accepted"`) {
		t.Fatalf("first: %d %s", first.Code, first.Body)
	}
	second := post(h, "key-aaaaaaaa", oneEvent)
	if second.Code != 200 || !strings.Contains(second.Body.String(), `"duplicate"`) {
		t.Fatalf("retry must be reported as duplicate: %d %s", second.Code, second.Body)
	}
}

// The same event_id from two tenants is two different events.
func TestDedupeIsPerTenant(t *testing.T) {
	h := newHandler(t, &memStore{seen: map[string]bool{}})
	post(h, "key-aaaaaaaa", oneEvent)
	rec := post(h, "key-bbbbbbbb", oneEvent)
	if !strings.Contains(rec.Body.String(), `"accepted"`) {
		t.Fatalf("tenant b should not collide with tenant a: %s", rec.Body)
	}
}

// A client must not be able to choose its tenant.
func TestRejectsClientSuppliedTenant(t *testing.T) {
	store := &memStore{seen: map[string]bool{}}
	h := newHandler(t, store)
	body := `{"events":[{"event_id":"e1","tenant_id":"tenant-b","meter":"api.calls","quantity":1,"occurred_at":"2026-12-17T11:59:00Z"}]}`
	if rec := post(h, "key-aaaaaaaa", body); rec.Code != http.StatusBadRequest {
		t.Fatalf("got %d, want 400", rec.Code)
	}
	if len(store.tenants) != 0 {
		t.Fatal("store must not be called for a rejected request")
	}
}

func TestTenantComesFromKey(t *testing.T) {
	store := &memStore{seen: map[string]bool{}}
	h := newHandler(t, store)
	post(h, "key-bbbbbbbb", oneEvent)
	if len(store.tenants) != 1 || store.tenants[0] != "tenant-b" {
		t.Fatalf("tenants = %v", store.tenants)
	}
}

func TestValidationAndLimits(t *testing.T) {
	h := newHandler(t, &memStore{seen: map[string]bool{}})
	cases := map[string]string{
		"empty batch":      `{"events":[]}`,
		"negative":         `{"events":[{"event_id":"e1","meter":"m","quantity":-1,"occurred_at":"2026-12-17T11:59:00Z"}]}`,
		"unknown field":    `{"events":[],"extra":1}`,
		"trailing garbage": oneEvent + `{}`,
		"not json":         `hello`,
	}
	for name, body := range cases {
		if rec := post(h, "key-aaaaaaaa", body); rec.Code != http.StatusBadRequest {
			t.Errorf("%s: got %d, want 400", name, rec.Code)
		}
	}
}

func TestStoreFailureIsOpaque(t *testing.T) {
	h := newHandler(t, &memStore{fail: errors.New("pq: password authentication failed for user meterline")})
	rec := post(h, "key-aaaaaaaa", oneEvent)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("got %d", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "password") {
		t.Fatal("internal error details leaked to client")
	}
}

func TestMethodNotAllowed(t *testing.T) {
	h := newHandler(t, &memStore{seen: map[string]bool{}})
	req := httptest.NewRequest(http.MethodGet, "/v1/events", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("got %d", rec.Code)
	}
}
