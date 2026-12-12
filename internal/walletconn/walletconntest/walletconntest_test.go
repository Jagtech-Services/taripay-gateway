package walletconntest_test

import (
	"context"
	"io"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/taripay-gateway/internal/walletconn/walletconntest"
)

// TestEndStreams_ReportsTheStreamsItEnded: EndStreams ends the streams the server
// has open, cleanly, and says which; called before the server has the stream a
// client is opening, or again after it ended one, it reports none. Tests that must
// end a stream rely on this to call it until the stream was open.
func TestEndStreams_ReportsTheStreamsItEnded(t *testing.T) {
	srv := walletconntest.Start(t, walletconntest.Options{})
	if ended := srv.EndStreams(); len(ended) != 0 {
		t.Errorf("EndStreams() with no stream open = %v, want none", ended)
	}

	conn, err := grpc.NewClient(srv.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient() error = %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := tari_generated.NewWalletClient(conn).StreamTransactionEvents(ctx, &tari_generated.TransactionEventRequest{})
	if err != nil {
		t.Fatalf("StreamTransactionEvents() error = %v", err)
	}

	var ended []string
	for len(ended) == 0 {
		if ctx.Err() != nil {
			t.Fatal("EndStreams() never found the stream open")
		}
		ended = srv.EndStreams()
		time.Sleep(time.Millisecond)
	}
	if !slices.Equal(ended, []string{"stream_transaction_events"}) {
		t.Errorf("EndStreams() = %v, want [stream_transaction_events]", ended)
	}
	if _, err := stream.Recv(); err != io.EOF {
		t.Errorf("Recv() after EndStreams = %v, want io.EOF (a clean end)", err)
	}
	if ended := srv.EndStreams(); len(ended) != 0 {
		t.Errorf("EndStreams() again = %v, want none: the stream had already ended", ended)
	}
}
