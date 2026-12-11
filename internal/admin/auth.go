package admin

import (
	"crypto/subtle"
	"net/http"
	"strings"
)

// bearerPrefix is the standard HTTP Authorization scheme prefix this middleware
// expects: "Authorization: Bearer <token>".
const bearerPrefix = "Bearer "

// requireAuth wraps next with shared static bearer-token authentication — the S1/I19
// admin-auth fix (task brief "fix C2 and add auth", part 2). This is the
// simplest-correct fix for a self-hosted-per-merchant single-tenant service (per the
// brief's design decision): one shared secret gates every admin route
// (/admin, /admin/invoices, /admin/webhooks/{id}/retry), NOT the merchant-facing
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
func requireAuth(token string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !authorized(token, r) {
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
