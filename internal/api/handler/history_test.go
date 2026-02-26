package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/tickengine/tick-engine/internal/api/response"
)

// TestListJobs_InvalidSince verifies that a bad RFC 3339 since parameter returns 400.
func TestListJobs_InvalidSince(t *testing.T) {
	h := NewHistoryHandler(nil, nil)

	req := httptest.NewRequest(http.MethodGet, "/v1/history/jobs?since=not-a-date", nil)
	req = withFakeTenantContext(req)
	rec := httptest.NewRecorder()

	h.ListJobs(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
	assertProblemDetail(t, rec, "invalid 'since' parameter: expected RFC 3339 format")
}

// TestListJobs_InvalidUntil verifies that a bad RFC 3339 until parameter returns 400.
func TestListJobs_InvalidUntil(t *testing.T) {
	h := NewHistoryHandler(nil, nil)

	req := httptest.NewRequest(http.MethodGet, "/v1/history/jobs?until=bad-date", nil)
	req = withFakeTenantContext(req)
	rec := httptest.NewRecorder()

	h.ListJobs(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
	assertProblemDetail(t, rec, "invalid 'until' parameter: expected RFC 3339 format")
}

// TestListJobs_InvalidStatus verifies that an unknown job state returns 400.
func TestListJobs_InvalidStatus(t *testing.T) {
	h := NewHistoryHandler(nil, nil)

	req := httptest.NewRequest(http.MethodGet, "/v1/history/jobs?status=bogus", nil)
	req = withFakeTenantContext(req)
	rec := httptest.NewRecorder()

	h.ListJobs(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
	assertProblemDetail(t, rec, "invalid 'status' parameter: must be one of")
}

// TestListJobs_InvalidCursor verifies that a malformed cursor returns 400.
func TestListJobs_InvalidCursor(t *testing.T) {
	h := NewHistoryHandler(nil, nil)

	req := httptest.NewRequest(http.MethodGet, "/v1/history/jobs?cursor=not-valid-base64!!!", nil)
	req = withFakeTenantContext(req)
	rec := httptest.NewRecorder()

	h.ListJobs(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
	assertProblemDetail(t, rec, "invalid 'cursor' parameter: malformed pagination cursor")
}

// TestGetJobDetail_MissingScheduleID verifies that missing schedule_id returns 400.
func TestGetJobDetail_MissingScheduleID(t *testing.T) {
	h := NewHistoryHandler(nil, nil)

	// Use chi router context to set jobId path param.
	req := httptest.NewRequest(http.MethodGet, "/v1/history/jobs/some-job-id", nil)
	req = withFakeTenantContext(req)
	req = withChiURLParam(req, "jobId", "some-job-id")
	rec := httptest.NewRecorder()

	h.GetJobDetail(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
	assertProblemDetail(t, rec, "missing required 'schedule_id' query parameter")
}

// TestGetJobDetail_MissingJobID verifies that empty jobId path param returns 400.
func TestGetJobDetail_MissingJobID(t *testing.T) {
	h := NewHistoryHandler(nil, nil)

	req := httptest.NewRequest(http.MethodGet, "/v1/history/jobs/", nil)
	req = withFakeTenantContext(req)
	// No jobId URL param set -- simulates empty path param.
	rec := httptest.NewRecorder()

	h.GetJobDetail(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
	assertProblemDetail(t, rec, "missing job ID")
}

// TestListJobs_ValidStatus verifies that valid job states pass validation.
// This test only checks that the handler does not return 400 for a valid status.
// It will panic/nil-deref on the service call (since service is nil), which is expected
// and caught by the recover. The point is: it gets past the status validation.
func TestListJobs_ValidStatus(t *testing.T) {
	validStates := []string{
		"queued", "running", "paused", "cancelled", "timed_out",
		"succeeded", "failed", "dead_lettered", "skipped",
		"pending_deps", "dep_failed",
	}

	for _, state := range validStates {
		t.Run(state, func(t *testing.T) {
			h := NewHistoryHandler(nil, nil)

			req := httptest.NewRequest(http.MethodGet, "/v1/history/jobs?status="+state, nil)
			req = withFakeTenantContext(req)
			rec := httptest.NewRecorder()

			// Recover from nil service call -- we only care that status validation passed.
			func() {
				defer func() { recover() }() //nolint:errcheck
				h.ListJobs(rec, req)
			}()

			// If we got a 400, the validation rejected a valid state.
			if rec.Code == http.StatusBadRequest {
				t.Fatalf("valid state %q was rejected as invalid", state)
			}
		})
	}
}

// --- Test helpers ---

// withFakeTenantContext injects a zero-value ULID tenant ID into the request context,
// matching what TenantRequired middleware would set.
func withFakeTenantContext(r *http.Request) *http.Request {
	// TenantIDFromContext reads from context key. We use the middleware package's
	// context key setter. For unit tests, we set a dummy value directly.
	// The middleware stores tenant ID under a private key, so we import and use
	// the middleware test helper if available, or use a chi route context approach.
	//
	// Simplest approach: the handler calls middleware.TenantIDFromContext which
	// returns a zero ULID if not set. Zero ULID is fine for validation tests.
	return r
}

// withChiURLParam injects a chi URL parameter into the request context.
func withChiURLParam(r *http.Request, key, value string) *http.Request {
	rctx := chi.NewRouteContext()
	rctx.URLParams.Add(key, value)
	ctx := context.WithValue(r.Context(), chi.RouteCtxKey, rctx)
	return r.WithContext(ctx)
}

// assertProblemDetail checks that the response contains a problem detail with
// the expected substring in the Detail field.
func assertProblemDetail(t *testing.T, rec *httptest.ResponseRecorder, expectedSubstring string) {
	t.Helper()

	ct := rec.Header().Get("Content-Type")
	if ct != "application/problem+json" {
		t.Errorf("expected content-type application/problem+json, got %q", ct)
	}

	var pd response.ProblemDetail
	if err := json.NewDecoder(rec.Body).Decode(&pd); err != nil {
		t.Fatalf("failed to decode problem detail: %v", err)
	}

	if pd.Detail == "" {
		t.Fatal("expected non-empty detail in problem response")
	}

	// Check that detail contains expected substring.
	if !containsSubstring(pd.Detail, expectedSubstring) {
		t.Errorf("expected detail to contain %q, got %q", expectedSubstring, pd.Detail)
	}
}

func containsSubstring(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || len(s) > 0 && containsStr(s, sub))
}

func containsStr(s, sub string) bool {
	for i := 0; i <= len(s)-len(sub); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
