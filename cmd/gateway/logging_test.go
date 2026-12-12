package main

import (
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-lib/v3/address"

	"github.com/Jagtech-Services/taripay-gateway/internal/logline"
)

// setUpTestLogging does the standard logger's half of setUpLogging, with a buffer
// standing in for stderr, and puts the standard logger's previous output back when
// the test ends. It leaves out the other half, gRPC's logger: grpclog.SetLoggerV2
// replaces a process-wide value that gRPC reads without a lock (goroutines an
// earlier test's stand-in wallet left behind may still be reading it) and that
// cannot be read back to be put back. TestGatewayMain_LogsEveryEntryOnOneLine runs
// setUpLogging whole, in main, in a child process.
func setUpTestLogging(t *testing.T) *syncBuffer {
	t.Helper()
	stderr := &syncBuffer{}
	prev := log.Writer()
	t.Cleanup(func() { log.SetOutput(prev) })
	log.SetOutput(logline.NewWriter(stderr))
	return stderr
}

// TestStandardLogger_KeepsEachEntryOnOneLine checks the standard logger with the
// writer setUpLogging installs: an entry with line breaks inside it, such as pgx's
// connection error, comes out as one line that still starts with its timestamp and
// keeps all its text, and a normal entry comes out exactly as the standard logger
// wrote it.
func TestStandardLogger_KeepsEachEntryOnOneLine(t *testing.T) {
	stderr := setUpTestLogging(t)
	pgxErr := errors.New("failed to connect to `user=taripay database=taripay_e2e`:\n\t127.0.0.1:55434 (127.0.0.1): dial error: dial tcp 127.0.0.1:55434: connect: connection refused")
	log.Printf("gateway: wallet check: %v", pgxErr)
	log.Printf("gateway: shutting down")

	lines := logLines(stderr.String())
	if len(lines) != 2 {
		t.Fatalf("two entries were logged as %d lines, want 2:\n%s", len(lines), stderr.String())
	}
	const joined = " gateway: wallet check: failed to connect to `user=taripay database=taripay_e2e`: | 127.0.0.1:55434 (127.0.0.1): dial error: dial tcp 127.0.0.1:55434: connect: connection refused"
	if !logTimestamp.MatchString(lines[0]) || !strings.HasSuffix(lines[0], joined) {
		t.Errorf("multi-line entry logged as %q, want a timestamp then%s", lines[0], joined)
	}
	if !logTimestamp.MatchString(lines[1]) || !strings.HasSuffix(lines[1], " gateway: shutting down") {
		t.Errorf("one-line entry logged as %q, want a timestamp then gateway: shutting down", lines[1])
	}
}

// logTimestamp matches the date and time the standard logger puts at the start
// of every line (log.LstdFlags), as gRPC's logger does too.
var logTimestamp = regexp.MustCompile(`^\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2} `)

// TestGRPCLogger_FollowsGRPCsOwnSettings checks that the logger setUpLogging gives
// gRPC logs exactly what gRPC's own would under the same GRPC_GO_LOG_* variables:
// errors only by default, warnings and information as well when asked for, nothing
// for a level gRPC does not recognise, and the verbosity given if it is an integer.
// With the JSON formatter asked for, gRPC's own logger is kept.
func TestGRPCLogger_FollowsGRPCsOwnSettings(t *testing.T) {
	for _, tc := range []struct {
		name               string
		env                map[string]string
		wantLogged         []string // of "ERROR", "WARNING", "INFO"
		wantV, wantNotV    int
		wantGRPCsOwnLogger bool
	}{
		{name: "nothing set", wantLogged: []string{"ERROR"}, wantV: 0, wantNotV: 1},
		{name: "error", env: map[string]string{"GRPC_GO_LOG_SEVERITY_LEVEL": "ERROR"}, wantLogged: []string{"ERROR"}, wantNotV: 1},
		{name: "warning", env: map[string]string{"GRPC_GO_LOG_SEVERITY_LEVEL": "warning"}, wantLogged: []string{"ERROR", "WARNING"}, wantNotV: 1},
		{name: "info", env: map[string]string{"GRPC_GO_LOG_SEVERITY_LEVEL": "INFO"}, wantLogged: []string{"ERROR", "WARNING", "INFO"}, wantNotV: 1},
		{name: "a level gRPC does not recognise", env: map[string]string{"GRPC_GO_LOG_SEVERITY_LEVEL": "Info"}, wantNotV: 1},
		{name: "verbosity", env: map[string]string{"GRPC_GO_LOG_SEVERITY_LEVEL": "info", "GRPC_GO_LOG_VERBOSITY_LEVEL": "99"}, wantLogged: []string{"ERROR", "WARNING", "INFO"}, wantV: 99, wantNotV: 100},
		{name: "verbosity that is not an integer", env: map[string]string{"GRPC_GO_LOG_VERBOSITY_LEVEL": "2x"}, wantLogged: []string{"ERROR"}, wantNotV: 1},
		{name: "verbosity out of range", env: map[string]string{"GRPC_GO_LOG_VERBOSITY_LEVEL": "99999999999999999999"}, wantLogged: []string{"ERROR"}, wantNotV: 1},
		{name: "JSON", env: map[string]string{"GRPC_GO_LOG_SEVERITY_LEVEL": "info", "GRPC_GO_LOG_FORMATTER": "Json"}, wantGRPCsOwnLogger: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := &syncBuffer{}
			l, ok := grpcLogger(logline.NewWriter(out), func(name string) string { return tc.env[name] })
			if ok == tc.wantGRPCsOwnLogger {
				t.Fatalf("grpcLogger() ok = %v, want %v", ok, !tc.wantGRPCsOwnLogger)
			}
			if !ok {
				return
			}
			l.Errorf("test %s", "ERROR")
			l.Warningf("test %s", "WARNING")
			l.Infof("test %s", "INFO")

			var logged []string
			for _, line := range logLines(out.String()) {
				if !logTimestamp.MatchString(line) {
					t.Errorf("line %q does not start with a timestamp", line)
				}
				_, severity, _ := strings.Cut(line, ": test ")
				logged = append(logged, severity)
			}
			if strings.Join(logged, ",") != strings.Join(tc.wantLogged, ",") {
				t.Errorf("logged %q, want %q:\n%s", logged, tc.wantLogged, out.String())
			}
			if !l.V(tc.wantV) || l.V(tc.wantNotV) {
				t.Errorf("V(%d), V(%d) = %v, %v, want true, false", tc.wantV, tc.wantNotV, l.V(tc.wantV), l.V(tc.wantNotV))
			}
		})
	}
}

// TestGRPCLogger_KeepsEachEntryOnOneLine logs, through the logger setUpLogging gives
// gRPC, an entry like the resolver state gRPC logs at info level, which is indented
// JSON over many lines. It must come out as one line that starts with a timestamp
// and gRPC's severity, and keeps all its text.
func TestGRPCLogger_KeepsEachEntryOnOneLine(t *testing.T) {
	out := &syncBuffer{}
	l, ok := grpcLogger(logline.NewWriter(out), func(name string) string {
		return map[string]string{"GRPC_GO_LOG_SEVERITY_LEVEL": "info"}[name]
	})
	if !ok {
		t.Fatal("grpcLogger() ok = false, want true")
	}
	l.Infof("[core] [Channel #1] Resolver state updated: %s", "{\n  \"Addresses\": [\n    {\n      \"Addr\": \"127.0.0.1:1\"\n    }\n  ]\n} (resolver returned new addresses)")

	lines := logLines(out.String())
	const want = ` INFO: [core] [Channel #1] Resolver state updated: { | "Addresses": [ | { | "Addr": "127.0.0.1:1" | } | ] | } (resolver returned new addresses)`
	if len(lines) != 1 || !logTimestamp.MatchString(lines[0]) || !strings.HasSuffix(lines[0], want) {
		t.Errorf("logged %q, want one line: a timestamp then%s", lines, want)
	}
}

// TestNewHTTPServer_LogsAHandlerPanicOnOneLine serves a handler that panics with
// the server main uses. net/http recovers the panic and logs it with its stack
// trace, dozens of lines, through the server's ErrorLog; with the writer main
// installs, that is one line.
func TestNewHTTPServer_LogsAHandlerPanicOnOneLine(t *testing.T) {
	stderr := setUpTestLogging(t)
	srv := newHTTPServer("127.0.0.1:0", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("test handler panic")
	}))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() { _ = srv.Close() })

	// The panic closes the connection, so the request itself fails.
	if resp, err := http.Get("http://" + lis.Addr().String() + "/"); err == nil {
		_ = resp.Body.Close()
	}
	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(stderr.String(), "test handler panic") && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	out := stderr.String()
	lines := logLines(out)
	if len(lines) != 1 {
		t.Fatalf("the panic was logged as %d lines, want 1:\n%s", len(lines), out)
	}
	for _, want := range []string{"http: panic serving 127.0.0.1:", ": test handler panic | goroutine ", " | net/http.(*conn).serve"} {
		if !strings.Contains(lines[0], want) {
			t.Errorf("the panic's line does not contain %q:\n%s", want, lines[0])
		}
	}
	if !logTimestamp.MatchString(lines[0]) {
		t.Errorf("the panic's line does not start with a timestamp:\n%s", lines[0])
	}
}

// TestGatewayMain_LogsEveryEntryOnOneLine runs main itself, as the Esmeralda test
// rig did when Postgres was down: against a stand-in wallet it passes the wallet
// checks, then fails to reach a database at either of two addresses where nothing
// listens. pgx reports that on three lines (one per address it tried); main must
// log it, and every other entry, as one line that starts with its timestamp.
//
// It does so with gRPC's logging at its default, and at the info level and high
// verbosity an operator would set to see why the wallet cannot be reached, where
// gRPC logs a channel's resolver state as indented JSON over many lines. With
// gRPC's JSON formatter asked for, gRPC keeps its own logger, whose entries are
// JSON objects, one line each, with no timestamp in front.
func TestGatewayMain_LogsEveryEntryOnOneLine(t *testing.T) {
	srv, caFile := startTestTLSWallet(t, address.MainNet)

	for _, tc := range []struct {
		name    string
		grpcLog []string
		// wantGRPC is text one of gRPC's entries must contain, so the test is known
		// to have had gRPC's multi-line entries to keep together; "" for none. It
		// leaves out the "[core] [Channel #1]" prefix, whose spacing changed
		// between gRPC releases.
		wantGRPC string
		json     bool
	}{
		{name: "gRPC logging at its default"},
		{
			name:     "gRPC logging at info",
			grpcLog:  []string{"GRPC_GO_LOG_SEVERITY_LEVEL=info", "GRPC_GO_LOG_VERBOSITY_LEVEL=99"},
			wantGRPC: `Resolver state updated: { | "Addresses": [ | { | "Addr": "` + srv.Addr + `",`,
		},
		{
			name:     "gRPC logging at info as JSON",
			grpcLog:  []string{"GRPC_GO_LOG_SEVERITY_LEVEL=info", "GRPC_GO_LOG_VERBOSITY_LEVEL=99", "GRPC_GO_LOG_FORMATTER=json"},
			wantGRPC: "Resolver state updated: {\n  \"Addresses\": [",
			json:     true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first, second := unusedLocalAddr(t), unusedLocalAddr(t)
			out, err := runGatewayMain(t, append([]string{
				"TARIPAY_NETWORK=mainnet",
				"TARIPAY_WALLET_GRPC_ADDR=" + srv.Addr,
				"TARIPAY_WALLET_GRPC_USERNAME=" + testWalletUser,
				"TARIPAY_WALLET_GRPC_PASSWORD=" + testWalletPassword,
				"TARIPAY_WALLET_GRPC_TLS_CA_FILE=" + caFile,
				"TARIPAY_WALLET_GRPC_TLS_SERVER_NAME=localhost",
				"TARIPAY_HTTP_LISTEN_ADDR=127.0.0.1:0",
				"TARIPAY_POSTGRES_DSN=postgres://taripay@" + first + "," + second + "/taripay?sslmode=disable&connect_timeout=5",
			}, tc.grpcLog...)...)
			if err == nil {
				t.Errorf("main exited cleanly, want it to stop at the missing database")
			}

			var dbLine string
			sawGRPC := false
			for _, line := range logLines(out) {
				text := line
				if !logTimestamp.MatchString(line) {
					msg, ok := grpcJSONMessage(line)
					if !tc.json || !ok {
						t.Errorf("line does not start with a timestamp, so it is part of a split entry: %q\nfull output:\n%s", line, out)
						continue
					}
					text = msg
				}
				if tc.wantGRPC != "" && strings.Contains(text, tc.wantGRPC) {
					sawGRPC = true
				}
				if strings.Contains(line, "gateway: db: ") {
					dbLine = line
				}
			}
			for _, want := range []string{
				"gateway: db: ping: failed to connect to `user=taripay database=taripay`: | " + first + " (127.0.0.1): dial error: ",
				" | " + second + " (127.0.0.1): dial error: ",
			} {
				if !strings.Contains(dbLine, want) {
					t.Errorf("the database error's line does not contain %q:\n%s\nfull output:\n%s", want, dbLine, out)
				}
			}
			if tc.wantGRPC != "" && !sawGRPC {
				t.Errorf("no line of gRPC's contains %q, so its multi-line entries were not tested\nfull output:\n%s", tc.wantGRPC, out)
			}
		})
	}
}

// TestGatewayMain_LogsABadFlagOnOneLine runs main with a flag it does not have, and
// with a flag value it cannot parse, as a container whose command has a typo would
// on every restart. Each must be logged as one entry, with a timestamp and main's
// prefix and without the usage text, and main must exit with status 2, as it did
// when the flag package handled the error.
func TestGatewayMain_LogsABadFlagOnOneLine(t *testing.T) {
	for _, tc := range []struct{ args, want string }{
		{"-bogus", "gateway: flag provided but not defined: -bogus; run with -h to list the flags"},
		{"-confirmation-depth=x", `gateway: invalid value "x" for flag -confirmation-depth: parse error; run with -h to list the flags`},
	} {
		t.Run(tc.args, func(t *testing.T) {
			out, err := runGatewayMain(t, runMainArgsEnv+"="+tc.args)
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || exitErr.ExitCode() != 2 {
				t.Errorf("main exited with %v, want exit status 2", err)
			}
			lines := logLines(out)
			if len(lines) != 1 || !logTimestamp.MatchString(lines[0]) || !strings.HasSuffix(lines[0], " "+tc.want) {
				t.Errorf("main wrote:\n%s\nwant one line: a timestamp then %s", out, tc.want)
			}
		})
	}
}

// TestGatewayMain_PrintsTheUsageWhenAsked runs main with -h and with -help. The
// usage text, with every flag, is printed as it was asked for, and main exits
// successfully.
func TestGatewayMain_PrintsTheUsageWhenAsked(t *testing.T) {
	for _, arg := range []string{"-h", "-help"} {
		t.Run(arg, func(t *testing.T) {
			out, err := runGatewayMain(t, runMainArgsEnv+"="+arg)
			if err != nil {
				t.Errorf("main exited with %v, want success", err)
			}
			for _, want := range []string{"Usage of gateway:\n", "\n  -wallet-grpc-addr string\n", "\n  -version\n"} {
				if !strings.Contains(out, want) {
					t.Errorf("main's output does not contain %q:\n%s", want, out)
				}
			}
		})
	}
}

// grpcJSONMessage returns the message of line if line is a whole entry from gRPC's
// own logger with GRPC_GO_LOG_FORMATTER=json: a JSON object with a severity and a
// message.
func grpcJSONMessage(line string) (string, bool) {
	var entry map[string]string
	if json.Unmarshal([]byte(line), &entry) != nil || entry["severity"] == "" || entry["message"] == "" {
		return "", false
	}
	return entry["message"], true
}
