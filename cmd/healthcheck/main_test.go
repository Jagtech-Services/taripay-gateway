package main

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// runMainEnv, set to 1 in a child process's environment, makes
// TestHealthcheckMainChild run main there.
const runMainEnv = "HEALTHCHECK_TEST_RUN_MAIN"

// TestHealthcheckMainChild runs main in the child process runHealthcheck starts,
// and does nothing anywhere else.
func TestHealthcheckMainChild(t *testing.T) {
	if os.Getenv(runMainEnv) != "1" {
		return
	}
	os.Args = []string{"healthcheck"}
	main()
}

// runHealthcheck runs main in a child process (this test binary, running
// TestHealthcheckMainChild) with TARIPAY_HEALTHCHECK_URL set to url, and returns
// what it wrote to stderr and its exit code.
func runHealthcheck(t *testing.T, url string) (stderr string, exitCode int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestHealthcheckMainChild$")
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "TARIPAY_") && !strings.HasPrefix(kv, runMainEnv+"=") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	cmd.Env = append(cmd.Env, runMainEnv+"=1", "TARIPAY_HEALTHCHECK_URL="+url)
	var errOut bytes.Buffer
	cmd.Stderr = &errOut
	err := cmd.Run()
	var exitErr *exec.ExitError
	switch {
	case err == nil:
		return errOut.String(), 0
	case errors.As(err, &exitErr):
		return errOut.String(), exitErr.ExitCode()
	default:
		t.Fatalf("run healthcheck: %v", err)
		return "", 0
	}
}

// TestHealthcheck_ReportsAnUnhealthyGatewayUnchanged checks that a one-line
// message reaches stderr exactly as main formats it.
func TestHealthcheck_ReportsAnUnhealthyGatewayUnchanged(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	stderr, code := runHealthcheck(t, srv.URL+"/health")
	if code != 1 {
		t.Errorf("exit code = %d, want 1", code)
	}
	if want := "healthcheck: GET " + srv.URL + "/health: status = 503, want 200\n"; stderr != want {
		t.Errorf("stderr = %q, want %q", stderr, want)
	}
}

// TestHealthcheck_KeepsAMultiLineMessageOnOneLine sets TARIPAY_HEALTHCHECK_URL with
// a newline at the end, as a YAML block scalar in a compose file leaves it. The
// message main writes repeats the URL, so it has a line break inside; main must
// write it as one line, with the break shown as logline.Separator.
func TestHealthcheck_KeepsAMultiLineMessageOnOneLine(t *testing.T) {
	stderr, code := runHealthcheck(t, "http://127.0.0.1:1/health\n")
	if code != 1 {
		t.Errorf("exit code = %d, want 1", code)
	}
	if strings.Contains(strings.TrimSuffix(stderr, "\n"), "\n") || !strings.HasSuffix(stderr, "\n") {
		t.Errorf("stderr is not one line ending in a newline: %q", stderr)
	}
	for _, want := range []string{"healthcheck: GET http://127.0.0.1:1/health | : parse ", "invalid control character in URL"} {
		if !strings.Contains(stderr, want) {
			t.Errorf("stderr = %q, want it to contain %q", stderr, want)
		}
	}
}
