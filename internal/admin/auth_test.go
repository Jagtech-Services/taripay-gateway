package admin

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// recordingLog is a FailedAuthLog whose clock and output the test controls.
type recordingLog struct {
	*FailedAuthLog
	mu    sync.Mutex
	clock time.Time
	lines []string
}

func newRecordingLog(prefix string) *recordingLog {
	r := &recordingLog{FailedAuthLog: NewFailedAuthLog(prefix), clock: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
	r.now = func() time.Time {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.clock
	}
	r.logf = func(format string, args ...any) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.lines = append(r.lines, fmt.Sprintf(format, args...))
	}
	return r
}

func (r *recordingLog) advance(d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.clock = r.clock.Add(d)
}

func (r *recordingLog) logged() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.lines...)
}

// useRecordingAdminLog swaps adminAuthFailures for a recordingLog for one test.
func useRecordingAdminLog(t *testing.T) *recordingLog {
	t.Helper()
	rec := newRecordingLog("admin")
	prev := adminAuthFailures
	adminAuthFailures = rec.FailedAuthLog
	t.Cleanup(func() { adminAuthFailures = prev })
	return rec
}

func TestRequireAuth_LogsRefusedRequests(t *testing.T) {
	rec := useRecordingAdminLog(t)
	h := requireAuth("the-admin-token", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))

	req := httptest.NewRequest(http.MethodGet, "/admin/invoices", nil)
	req.RemoteAddr = "203.0.113.7:51234"
	req.Header.Set("Authorization", "Bearer wrong-guess")
	h.ServeHTTP(httptest.NewRecorder(), req)

	lines := rec.logged()
	if len(lines) != 1 {
		t.Fatalf("logged %d lines, want 1: %q", len(lines), lines)
	}
	for _, want := range []string{"admin: authentication failed", `GET "/admin/invoices"`, "wrong credentials", "203.0.113.7:51234"} {
		if !strings.Contains(lines[0], want) {
			t.Errorf("log line %q does not contain %q", lines[0], want)
		}
	}
	if strings.Contains(lines[0], "wrong-guess") {
		t.Errorf("log line %q repeats the presented credentials", lines[0])
	}

	// A request with the right token is not logged.
	rec.advance(time.Minute)
	ok := httptest.NewRequest(http.MethodGet, "/admin", nil)
	ok.Header.Set("Authorization", "Bearer the-admin-token")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, ok)
	if w.Code != http.StatusNoContent {
		t.Fatalf("correct token: status = %d, want 204", w.Code)
	}
	if got := rec.logged(); len(got) != 1 {
		t.Errorf("an authorised request was logged: %q", got[1:])
	}
}

func TestFailedAuthLog_AtMostOneLinePerInterval(t *testing.T) {
	rec := newRecordingLog("gateway: invoice API")
	refused := func(path string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, path, nil)
		r.RemoteAddr = "198.51.100.2:4000"
		return r
	}

	// A burst: only the first is logged.
	for range 50 {
		rec.Record(refused("/invoice"))
	}
	if got := rec.logged(); len(got) != 1 || !strings.Contains(got[0], "(no credentials)") {
		t.Fatalf("after a burst of 50: logged %q, want exactly one line for the first", got)
	}

	// Still inside the quiet interval: nothing more.
	rec.advance(failedAuthLogInterval / 2)
	rec.Record(refused("/invoice"))
	if got := rec.logged(); len(got) != 1 {
		t.Fatalf("inside the quiet interval: logged %d lines, want 1", len(got))
	}

	// After the interval the next refusal is logged with the count held back.
	rec.advance(failedAuthLogInterval)
	rec.Record(refused("/invoice/abc/cancel"))
	got := rec.logged()
	if len(got) != 2 {
		t.Fatalf("after the interval: logged %d lines, want 2: %q", len(got), got)
	}
	if !strings.Contains(got[1], `POST "/invoice/abc/cancel"`) || !strings.Contains(got[1], "and 50 more time(s)") {
		t.Errorf("second line = %q, want the new request and the 50 held back", got[1])
	}

	// The count starts again after it has been reported.
	rec.advance(2 * failedAuthLogInterval)
	rec.Record(refused("/invoice"))
	if got := rec.logged(); len(got) != 3 || strings.Contains(got[2], "more time(s)") {
		t.Errorf("third line = %q, want no held-back count", got[len(got)-1])
	}
}

func TestFailedAuthLog_ClientTextIsQuotedAndCapped(t *testing.T) {
	rec := newRecordingLog("admin")
	r := httptest.NewRequest(http.MethodGet, "/admin/"+strings.Repeat("a", 1000), nil)
	r.Header.Set("X-Forwarded-For", "192.0.2.1, 10.0.0.1")
	rec.Record(r)

	line := rec.logged()[0]
	if strings.Contains(line, strings.Repeat("a", maxLoggedFieldLen+1)) {
		t.Errorf("path was not capped: line is %d bytes", len(line))
	}
	if !strings.Contains(line, `X-Forwarded-For "192.0.2.1, 10.0.0.1"`) {
		t.Errorf("line %q does not report X-Forwarded-For", line)
	}
}
