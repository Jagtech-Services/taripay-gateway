// Package httpauth holds the shared-secret bearer-token check used by the gateway's
// machine-facing HTTP API.
package httpauth

import (
	"crypto/subtle"
	"net/http"
	"strings"
)

const bearerPrefix = "Bearer "

// ValidBearerToken reports whether authHeader is "Bearer <expectedToken>". An empty
// expectedToken never matches: an unset secret must not authenticate anyone. The
// comparison is constant-time.
func ValidBearerToken(expectedToken, authHeader string) bool {
	if expectedToken == "" {
		return false
	}
	provided, ok := strings.CutPrefix(authHeader, bearerPrefix)
	if !ok {
		return false
	}
	return len(provided) == len(expectedToken) &&
		subtle.ConstantTimeCompare([]byte(provided), []byte(expectedToken)) == 1
}

// RequireBearer wraps next so it only runs for requests carrying the expected bearer
// token; anything else gets 401 with a WWW-Authenticate challenge for realm.
func RequireBearer(token, realm string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !ValidBearerToken(token, r.Header.Get("Authorization")) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="`+realm+`"`)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"unauthorized"}` + "\n"))
			return
		}
		next.ServeHTTP(w, r)
	})
}
