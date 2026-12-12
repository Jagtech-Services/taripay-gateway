package logline

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// writeEntry writes entry through a new Writer and returns what reached the
// underlying writer, failing the test if Write does not report all of entry
// written.
func writeEntry(t *testing.T, entry string) string {
	t.Helper()
	var out bytes.Buffer
	n, err := NewWriter(&out).Write([]byte(entry))
	if err != nil || n != len(entry) {
		t.Fatalf("Write(%q) = %d, %v; want %d, nil", entry, n, err, len(entry))
	}
	return out.String()
}

// TestWriter_JoinsAMultiLineEntryIntoOneLine checks that an entry with line breaks
// inside it comes out as one line, with every piece of its text kept, starting
// with the pgx error seen on the Esmeralda test rig while Postgres was down.
func TestWriter_JoinsAMultiLineEntryIntoOneLine(t *testing.T) {
	for _, tc := range []struct {
		name, entry, want string
	}{
		{
			name:  "pgx connection error",
			entry: "2026/12/11 09:15:02 gateway: wallet check: failed to connect to `user=taripay database=taripay_e2e`:\n\t127.0.0.1:55434 (127.0.0.1): dial error: dial tcp 127.0.0.1:55434: connect: connection refused\n",
			want:  "2026/12/11 09:15:02 gateway: wallet check: failed to connect to `user=taripay database=taripay_e2e`: | 127.0.0.1:55434 (127.0.0.1): dial error: dial tcp 127.0.0.1:55434: connect: connection refused\n",
		},
		{
			name:  "pgx connection error with two addresses",
			entry: "gateway: db: ping: failed to connect to `user=taripay database=taripay`:\n\t[::1]:5432 (localhost): dial error: connection refused\n\t127.0.0.1:5432 (localhost): dial error: connection refused\n",
			want:  "gateway: db: ping: failed to connect to `user=taripay database=taripay`: | [::1]:5432 (localhost): dial error: connection refused | 127.0.0.1:5432 (localhost): dial error: connection refused\n",
		},
		{
			name:  "stack trace",
			entry: "http: panic serving 127.0.0.1:50000: boom\ngoroutine 7 [running]:\nnet/http.(*conn).serve.func1()\n\t/usr/local/go/src/net/http/server.go:1947 +0xbe\n",
			want:  "http: panic serving 127.0.0.1:50000: boom | goroutine 7 [running]: | net/http.(*conn).serve.func1() | /usr/local/go/src/net/http/server.go:1947 +0xbe\n",
		},
		{
			name:  "indented with spaces",
			entry: "a:\n    b\n",
			want:  "a: | b\n",
		},
		{
			name:  "blank lines inside",
			entry: "a\n\n\t\nb\n",
			want:  "a | b\n",
		},
		{
			name:  "CRLF",
			entry: "a\r\nb\r\n",
			want:  "a | b\n",
		},
		{
			name:  "several line breaks at the end",
			entry: "a\nb\n\n\n",
			want:  "a | b\n",
		},
		{
			name:  "no line break at the end",
			entry: "a\nb",
			want:  "a | b",
		},
		{
			name:  "line break at the start",
			entry: "\nb\n",
			want:  " | b\n",
		},
		{
			name:  "spaces before a line break are kept",
			entry: "a \nb\n",
			want:  "a  | b\n",
		},
		{
			name:  "multi-byte text around the break",
			entry: "naïve —\n\tcafé\n",
			want:  "naïve — | café\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := writeEntry(t, tc.entry)
			if got != tc.want {
				t.Errorf("Write(%q) wrote %q, want %q", tc.entry, got, tc.want)
			}
			if strings.Contains(strings.TrimSuffix(got, "\n"), "\n") {
				t.Errorf("Write(%q) wrote %q, which is more than one line", tc.entry, got)
			}
		})
	}
}

// TestWriter_LeavesASingleLineUnchanged checks that an entry with no line break
// before its end reaches the underlying writer byte for byte as it was written,
// trailing newline and all.
func TestWriter_LeavesASingleLineUnchanged(t *testing.T) {
	for _, entry := range []string{
		"2026/12/11 09:15:02 gateway: version dev, listening on :8090 (wallet grpc: wallet:18143)\n",
		"gateway: WARNING: no webhook callback URL or HMAC secret configured\n",
		"healthcheck: GET http://127.0.0.1:8090/health: status = 503, want 200\n",
		"no newline at the end",
		"a\tb\r\n",
		"\n",
		"",
	} {
		if got := writeEntry(t, entry); got != entry {
			t.Errorf("Write(%q) wrote %q, want it unchanged", entry, got)
		}
	}
}

// TestWriter_ThroughTheStandardLogger checks the Writer under a log.Logger, as
// cmd/gateway uses it: the logger's timestamp and prefix stay at the front of the
// one line, and the trailing newline the logger adds is kept.
func TestWriter_ThroughTheStandardLogger(t *testing.T) {
	var out bytes.Buffer
	logger := log.New(NewWriter(&out), "", log.LstdFlags)
	logger.Printf("gateway: db: ping: %v", errors.New("failed to connect to `user=taripay database=taripay`:\n\t127.0.0.1:55434 (127.0.0.1): dial error: connection refused"))
	logger.Printf("gateway: shutting down")

	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("two entries wrote %d lines, want 2:\n%s", len(lines), out.String())
	}
	const want = "gateway: db: ping: failed to connect to `user=taripay database=taripay`: | 127.0.0.1:55434 (127.0.0.1): dial error: connection refused"
	if !strings.HasSuffix(lines[0], " "+want) || !strings.HasSuffix(lines[1], " gateway: shutting down") {
		t.Errorf("lines = %q, want a timestamp then %q, and a timestamp then %q", lines, want, "gateway: shutting down")
	}
}

// overlapWriter is an underlying writer that copies a Write one byte at a time,
// yielding between bytes, so that two Writes in progress at once interleave their
// bytes, and it records whether that ever happened.
type overlapWriter struct {
	active  atomic.Int32
	overlap atomic.Bool
	mu      sync.Mutex
	buf     bytes.Buffer
}

func (o *overlapWriter) Write(p []byte) (int, error) {
	if o.active.Add(1) > 1 {
		o.overlap.Store(true)
	}
	defer o.active.Add(-1)
	for _, b := range p {
		o.mu.Lock()
		o.buf.WriteByte(b)
		o.mu.Unlock()
		runtime.Gosched()
	}
	return len(p), nil
}

// TestWriter_ConcurrentWritersNeverInterleave has several loggers, each with its
// own log.Logger as the standard logger and an http.Server's ErrorLog have, write
// at once through one Writer to an underlying writer that interleaves concurrent
// Writes. Every entry must come out as exactly one whole line of its own.
func TestWriter_ConcurrentWritersNeverInterleave(t *testing.T) {
	const loggers, entries = 8, 50
	out := &overlapWriter{}
	w := NewWriter(out)

	want := map[string]bool{}
	var wg sync.WaitGroup
	for g := range loggers {
		logger := log.New(w, fmt.Sprintf("logger %d: ", g), 0)
		for i := range entries {
			if i%2 == 0 {
				want[fmt.Sprintf("logger %d: entry %d | detail %d-%d | more %d-%d", g, i, g, i, g, i)] = true
			} else {
				want[fmt.Sprintf("logger %d: entry %d", g, i)] = true
			}
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range entries {
				if i%2 == 0 {
					logger.Printf("entry %d\n\tdetail %d-%d\n\tmore %d-%d", i, g, i, g, i)
				} else {
					logger.Printf("entry %d", i)
				}
			}
		}()
	}
	wg.Wait()

	if out.overlap.Load() {
		t.Error("two Writes reached the underlying writer at the same time")
	}
	got := strings.Split(strings.TrimSuffix(out.buf.String(), "\n"), "\n")
	if len(got) != loggers*entries {
		t.Errorf("%d entries wrote %d lines, want one line each", loggers*entries, len(got))
	}
	for _, line := range got {
		if !want[line] {
			t.Errorf("line %q is not one whole entry, or repeats one", line)
			continue
		}
		delete(want, line)
	}
	for line := range want {
		t.Errorf("entry %q is missing from the output", line)
	}
}

// errWriter fails every Write after writing n bytes of it.
type errWriter struct {
	n   int
	err error
}

func (e errWriter) Write(p []byte) (int, error) {
	return min(e.n, len(p)), e.err
}

// TestWriter_ReportsAFailedWrite checks that Write reports an underlying error,
// and a short write, instead of claiming the entry was written.
func TestWriter_ReportsAFailedWrite(t *testing.T) {
	broken := errors.New("broken pipe")
	for _, tc := range []struct {
		name    string
		out     io.Writer
		entry   string
		wantErr error
	}{
		{"error, one line", errWriter{n: 0, err: broken}, "a\n", broken},
		{"error, joined entry", errWriter{n: 3, err: broken}, "a\n\tb\n", broken},
		{"short write", errWriter{n: 1}, "a\n\tb\n", io.ErrShortWrite},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, err := NewWriter(tc.out).Write([]byte(tc.entry))
			if n != 0 || !errors.Is(err, tc.wantErr) {
				t.Errorf("Write(%q) = %d, %v; want 0, %v", tc.entry, n, err, tc.wantErr)
			}
		})
	}
}
