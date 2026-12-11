package httpauth

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestValidBearerToken(t *testing.T) {
	for _, tc := range []struct {
		name     string
		expected string
		header   string
		want     bool
	}{
		{"correct token", "s3cret", "Bearer s3cret", true},
		{"wrong token", "s3cret", "Bearer other!", false},
		{"prefix of token", "s3cret", "Bearer s3cre", false},
		{"token with suffix", "s3cret", "Bearer s3cretX", false},
		{"missing header", "s3cret", "", false},
		{"wrong scheme", "s3cret", "Basic s3cret", false},
		{"lowercase scheme", "s3cret", "bearer s3cret", false},
		{"unset secret never matches", "", "Bearer ", false},
		{"unset secret and no header", "", "", false},
	} {
		if got := ValidBearerToken(tc.expected, tc.header); got != tc.want {
			t.Errorf("%s: ValidBearerToken() = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestRequireBearer(t *testing.T) {
	reached := false
	h := RequireBearer("s3cret", "taripay-api", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached = true
		w.WriteHeader(http.StatusNoContent)
	}))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/invoice", nil))
	if rec.Code != http.StatusUnauthorized || reached {
		t.Errorf("no header: code = %d, reached = %v; want 401, false", rec.Code, reached)
	}
	if got := rec.Header().Get("WWW-Authenticate"); got != `Bearer realm="taripay-api"` {
		t.Errorf("WWW-Authenticate = %q", got)
	}

	req := httptest.NewRequest(http.MethodPost, "/invoice", nil)
	req.Header.Set("Authorization", "Bearer s3cret")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent || !reached {
		t.Errorf("correct token: code = %d, reached = %v; want 204, true", rec.Code, reached)
	}
}
