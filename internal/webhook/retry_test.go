package webhook

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
)

// payloadSender records every payload it is asked to send and answers status.
type payloadSender struct {
	status   int
	payloads [][]byte
}

func (p *payloadSender) Send(_ context.Context, _ string, payload []byte) (int, error) {
	p.payloads = append(p.payloads, append([]byte(nil), payload...))
	return p.status, nil
}

// queueLate queues a payment.late webhook for invoiceID the way the watcher does:
// merged into the invoice's latest delivery if that is one for the same event that
// has not been attempted.
func queueLate(t *testing.T, s *Store, invoiceID uuid.UUID, txID string, received uint64) *Delivery {
	t.Helper()
	ctx := context.Background()
	tx, err := s.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	d, err := s.MergeOrCreateEventTx(ctx, tx, invoiceID, testCallbackURL, Payload{InvoiceID: invoiceID.String(), Event: "payment.late", TxID: txID, AmountReceivedUTari: received})
	if err != nil {
		t.Fatalf("MergeOrCreateEventTx() error = %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return d
}

// The admin UI loads a delivery, then retries it; a webhook queued for the same
// invoice in between is merged into that delivery (it had not been attempted),
// replacing its payload under the same delivery_id. The retry must send the merged
// payload: the store drops a delivery_id it has already accepted, so had it been
// sent the payload the admin UI loaded, it would never hear of the second payment,
// and the row would say delivered with a payload that was never sent.
func TestAttempt_SendsWhatWasMergedAfterTheDeliveryWasLoaded(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		wantLog string
	}{
		{"delivered", 200, "delivered on attempt 1 (manual retry)"},
		{"failed", 503, "attempt 1 failed (manual retry): non-2xx response: 503; next retry at"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, invoiceID := setupStore(t)
			ctx := context.Background()
			logs := captureLog(t)

			first := queueLate(t, s, invoiceID, "tx-1", 1)
			loaded, err := s.GetByID(ctx, first.ID)
			if err != nil {
				t.Fatal(err)
			}
			if merged := queueLate(t, s, invoiceID, "tx-2", 2); merged.ID != first.ID {
				t.Fatalf("the second webhook was queued as %s, want it merged into %s", merged.ID, first.ID)
			}

			sender := &payloadSender{status: tc.status}
			if err := Attempt(ctx, s, sender, loaded, testCallbackURL); err != nil {
				t.Fatalf("Attempt() error = %v", err)
			}
			if len(sender.payloads) != 1 {
				t.Fatalf("sent %d payloads, want 1", len(sender.payloads))
			}
			var sent Payload
			if err := json.Unmarshal(sender.payloads[0], &sent); err != nil {
				t.Fatal(err)
			}
			if sent.DeliveryID != first.ID.String() || sent.TxID != "tx-2" || sent.AmountReceivedUTari != 2 {
				t.Errorf("sent delivery_id %s, tx_id %s, amount_received_utari %d; want %s, tx-2, 2 (the merged payload)", sent.DeliveryID, sent.TxID, sent.AmountReceivedUTari, first.ID)
			}
			stored, err := s.GetByID(ctx, first.ID)
			if err != nil {
				t.Fatal(err)
			}
			var held Payload
			if err := json.Unmarshal(stored.Payload, &held); err != nil {
				t.Fatal(err)
			}
			if held != sent {
				t.Errorf("the row holds %+v, but %+v was sent", held, sent)
			}
			if stored.Attempts != 1 {
				t.Errorf("Attempts = %d, want 1", stored.Attempts)
			}
			assertLogContains(t, logs.String(), tc.wantLog)

			// Attempted now, so the next webhook is queued on its own.
			if third := queueLate(t, s, invoiceID, "tx-3", 3); third.ID == first.ID {
				t.Errorf("a webhook was merged into a delivery already attempted")
			}
		})
	}
}
