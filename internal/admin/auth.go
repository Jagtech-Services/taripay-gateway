package admin

import (
	"crypto/subtle"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"
)

// bearerPrefix is the standard HTTP Authorization scheme prefix this middleware
// expects: "Authorization: Bearer <token>".
const bearerPrefix = "Bearer "

// requireAuth wraps next with shared static bearer-token authentication — the S1/I19
// admin-auth fix (task brief "fix C2 and add auth", part 2). This is the
// simplest-correct fix for a self-hosted-per-merchant single-tenant service (per the
// brief's design decision): one shared secret gates every admin route
// (/admin, /admin/invoices, /admin/webhooks, /admin/webhooks/{id}/retry), NOT the merchant-facing
// /invoice API, which the cart plugin must keep calling without a shared secret
// (out of scope here, see the brief).
//
// The provided token is compared against the expected token via
// crypto/subtle.ConstantTimeCompare rather than a plain string == comparison,
// specifically to avoid a timing side-channel on a secret comparison. token being
// empty is treated as an always-reject configuration error rather than "anything
// matches" — RegisterRoutes's caller (cmd/gateway/main.go) is expected to never wire
// this middleware up with an empty token in the first place (an unset
// AdminAuthToken means the admin routes aren't registered at all, see that package's
// doc comment), but failing closed here costs nothing and removes the assumption.
//
// On a missing/malformed Authorization header or a token mismatch, responds 401 with
// a WWW-Authenticate header (per RFC 7235) and does not call next at all.
//
// Two ways to present the token are accepted:
//
//   - "Authorization: Bearer <token>", for scripts and API clients.
//   - HTTP Basic, with the token as the PASSWORD and any username. This is what
//     makes the admin UI usable from a browser: the 401 challenge below makes the
//     browser show its own sign-in prompt, and it then sends the credentials with
//     every request, including HTMX's.
//
// Because a browser attaches Basic credentials automatically, state-changing admin
// routes must also be wrapped in crossOriginProtection (see RegisterRoutes).
// Basic credentials are only as private as the connection: the admin UI must be
// reached over TLS or a trusted network.
//
// Every refused request is logged through adminAuthFailures (path and remote
// address, at most about one line per second), so guessing at the token leaves a
// trace.
func requireAuth(token string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !authorized(token, r) {
			adminAuthFailures.Record(r)
			// Basic first: it is the challenge a browser acts on.
			w.Header().Add("WWW-Authenticate", `Basic realm="taripay-admin", charset="UTF-8"`)
			w.Header().Add("WWW-Authenticate", `Bearer realm="taripay-admin"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// authorized reports whether r carries the admin token, as a bearer token or as an
// HTTP Basic password.
func authorized(token string, r *http.Request) bool {
	if validBearerToken(token, r.Header.Get("Authorization")) {
		return true
	}
	if _, password, ok := r.BasicAuth(); ok {
		return constantTimeEqual(token, password)
	}
	return false
}

// validBearerToken reports whether authHeader is "Bearer <expectedToken>". An empty
// expectedToken never matches.
func validBearerToken(expectedToken, authHeader string) bool {
	provided, ok := strings.CutPrefix(authHeader, bearerPrefix)
	if !ok {
		return false
	}
	return constantTimeEqual(expectedToken, provided)
}

// constantTimeEqual compares a provided secret with the expected one in constant
// time. An empty expected secret never matches anything, so an unset token cannot
// authenticate anyone.
func constantTimeEqual(expected, provided string) bool {
	if expected == "" {
		return false
	}
	return len(provided) == len(expected) &&
		subtle.ConstantTimeCompare([]byte(provided), []byte(expected)) == 1
}

// crossOriginProtection rejects state-changing requests that a browser reports as
// coming from another site (via Sec-Fetch-Site / Origin), which is what stops a
// page on some other origin from using the admin's saved Basic credentials to
// press the retry button. Requests with neither header (curl, scripts) pass.
func crossOriginProtection(next http.Handler) http.Handler {
	return http.NewCrossOriginProtection().Handler(next)
}

// failedAuthLogInterval is the least time between two lines from one
// FailedAuthLog. PROVISIONAL VALUE, not yet confirmed by the project owner (Alex):
// one second shows an attack, its rate and its source without letting an attacker
// flood the log.
const failedAuthLogInterval = time.Second

// maxLoggedFieldLen caps the client-supplied text (path, X-Forwarded-For) a
// failed-authentication line repeats, so one request cannot write a huge line.
const maxLoggedFieldLen = 200

// adminAuthFailures logs the requests requireAuth refuses, for every admin route.
var adminAuthFailures = NewFailedAuthLog("admin")

// FailedAuthLog logs requests refused for missing or wrong credentials, with their
// method, path and remote address, and never the credentials themselves. It writes
// at most one line per failedAuthLogInterval: refusals in the quiet interval after
// a line are only counted, and the count is added to the next line. A sustained
// attack therefore shows up as about one line per second, each with the number of
// attempts since the one before. Safe for concurrent use; it starts no goroutines.
//
// The admin UI uses adminAuthFailures; cmd/gateway uses its own for the invoice
// API.
type FailedAuthLog struct {
	prefix string

	// Replaced in tests.
	now  func() time.Time
	logf func(format string, args ...any)

	mu         sync.Mutex
	quietUntil time.Time // no line is written before this
	suppressed int       // refusals not logged since the last line
}

// NewFailedAuthLog returns a FailedAuthLog whose lines start with prefix (for
// example "admin").
func NewFailedAuthLog(prefix string) *FailedAuthLog {
	return &FailedAuthLog{prefix: prefix, now: time.Now, logf: log.Printf}
}

// Record notes that r was refused.
func (l *FailedAuthLog) Record(r *http.Request) {
	attempt := describeAttempt(r)

	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	if now.Before(l.quietUntil) {
		l.suppressed++
		return
	}
	l.quietUntil = now.Add(failedAuthLogInterval)
	if l.suppressed > 0 {
		l.logf("%s: authentication failed: %s (and %d more time(s) since the previous line)", l.prefix, attempt, l.suppressed)
		l.suppressed = 0
		return
	}
	l.logf("%s: authentication failed: %s", l.prefix, attempt)
}

// describeAttempt is how a refused request appears in the log. The Authorization
// header is only reported as present or absent, never repeated.
func describeAttempt(r *http.Request) string {
	credentials := "wrong credentials"
	if r.Header.Get("Authorization") == "" {
		credentials = "no credentials"
	}
	s := fmt.Sprintf("%s %q (%s) from %s", r.Method, truncate(r.URL.Path), credentials, r.RemoteAddr)
	if fwd := r.Header.Get("X-Forwarded-For"); fwd != "" {
		s += fmt.Sprintf(", X-Forwarded-For %q", truncate(fwd))
	}
	return s
}

// truncate shortens client-supplied text to maxLoggedFieldLen bytes.
func truncate(s string) string {
	if len(s) <= maxLoggedFieldLen {
		return s
	}
	return s[:maxLoggedFieldLen] + "..."
}
