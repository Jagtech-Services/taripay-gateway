// Package logline keeps every log entry the gateway writes on one physical line.
//
// Log shippers such as journald, and Docker's json-file driver and the Loki
// pipelines built on them, take each physical line of a process's output as an
// entry of its own. An entry with a line break inside it is split there, and the
// lines after the first lose the entry's timestamp and its "gateway: ..." prefix,
// so a search for a component misses them. pgx's connection error is one such
// entry: it puts each address it tried on a tab-indented line of its own. A
// handler panic that net/http recovers is another: the stack trace it logs runs
// to dozens of lines. On the Esmeralda test rig, with Postgres down, 136 physical
// lines held about 55 entries in 6 minutes.
//
// Writer is the one place this is handled: cmd/gateway installs one as the output
// of the standard logger, which net/http's server errors go through too, and of
// gRPC's logger, and cmd/healthcheck writes its messages through it.
package logline

import (
	"bytes"
	"io"
	"sync"
)

// Separator stands in for each line break inside an entry, so none of the
// entry's text is lost and the breaks stay visible.
const Separator = " | "

// Writer writes each entry it is given to an underlying writer as one physical
// line. It is safe for concurrent use, and is meant to be shared by every logger
// that writes to the same output.
type Writer struct {
	mu  sync.Mutex
	out io.Writer
}

// NewWriter returns a Writer that writes to out.
func NewWriter(out io.Writer) *Writer {
	return &Writer{out: out}
}

// Write takes p to be one whole log entry, as a log.Logger writes them, and
// writes it to the underlying writer as one line. An entry with no line break
// before its last byte is written unchanged. In any other entry, each line break
// ("\n", with any "\r" just before it), together with the spaces, tabs and
// further line breaks after it, becomes Separator inside the entry and a single
// "\n" at its end; nothing else changes.
//
// The line goes to the underlying writer in one Write call, made while w's lock
// is held, so entries from loggers sharing w never interleave. Write returns
// len(p) once the whole line is written, and 0 with the error otherwise.
func (w *Writer) Write(p []byte) (int, error) {
	line := p
	if i := bytes.IndexByte(p, '\n'); i >= 0 && i < len(p)-1 {
		line = appendOneLine(make([]byte, 0, len(p)+8*len(Separator)), p)
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	n, err := w.out.Write(line)
	if err != nil {
		return 0, err
	}
	if n < len(line) {
		return 0, io.ErrShortWrite
	}
	return len(p), nil
}

// appendOneLine appends entry to dst with its line breaks replaced as Write
// describes.
func appendOneLine(dst, entry []byte) []byte {
	for {
		i := bytes.IndexByte(entry, '\n')
		if i < 0 {
			return append(dst, entry...)
		}
		dst = append(dst, bytes.TrimSuffix(entry[:i], []byte("\r"))...)
		entry = bytes.TrimLeft(entry[i+1:], " \t\r\n")
		if len(entry) == 0 {
			return append(dst, '\n')
		}
		dst = append(dst, Separator...)
	}
}
