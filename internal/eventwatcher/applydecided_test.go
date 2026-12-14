package eventwatcher

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
)

// ledgerRowOf reads txID's ledger row of invoiceID, nil if the ledger has none.
func ledgerRowOf(t *testing.T, s *invoice.Store, invoiceID uuid.UUID, txID string) *invoice.LedgerRow {
	t.Helper()
	ctx := context.Background()
	tx, err := s.Pool().Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	row, err := s.LedgerRowTx(ctx, tx, invoiceID, txID)
	if err != nil {
		t.Fatalf("LedgerRowTx(%s) error = %v", txID, err)
	}
	return row
}

// decideCall is one call of a decideFunc: the invoice and ledger row it was given.
type decideCall struct {
	inv *invoice.Invoice
	row *invoice.LedgerRow
}

// recordingDecider hands out decideFuncs that return a fixed decision and record
// what they were given.
type recordingDecider struct {
	calls []decideCall
}

func (r *recordingDecider) to(d ledgerDecision) decideFunc {
	return func(inv *invoice.Invoice, row *invoice.LedgerRow) ledgerDecision {
		var rowCopy *invoice.LedgerRow
		if row != nil {
			c := *row
			rowCopy = &c
		}
		r.calls = append(r.calls, decideCall{inv: inv, row: rowCopy})
		return d
	}
}

// A chain that decides each transaction against the ledger (applyDecided with a
// decide function): decide is given the locked invoice and the transaction's
// ledger row (none at first sight), what it decides goes through the ledger and
// the lifecycle rules in place of the status given, and a decision to skip leaves
// everything as it was.
func TestApplyDecided_DecidesAgainstTheLedgerRow(t *testing.T) {
	s, w, wantWebhooks := ootleStores(t)
	ctx := context.Background()
	inv := ootleInvoice(t, s, "order-decided", 1000)
	var d recordingDecider
	// What a nil decide would record. With decide set it is never recorded.
	given := ledgerDecision{txStatus: invoice.StatusConfirmed, walletStatus: "given, not decided"}

	// First sight: no ledger row. Seen is recorded.
	seen := ledgerDecision{txStatus: invoice.StatusSeen, walletStatus: "decided: seen"}
	_, got, err := w.applyDecided(ctx, invoice.ChainOotle, inv.PaymentID, "out-1", 1000, time.Time{}, given, d.to(seen))
	if err != nil {
		t.Fatalf("applyDecided(first sight) error = %v", err)
	}
	if got != seen {
		t.Errorf("applyDecided(first sight) applied %+v, want %+v", got, seen)
	}
	if len(d.calls) != 1 {
		t.Fatalf("decide called %d time(s) at first sight, want 1", len(d.calls))
	}
	if c := d.calls[0]; c.inv == nil || c.inv.ID != inv.ID || c.row != nil {
		t.Errorf("decide at first sight got invoice %v and row %+v, want invoice %s and no row", c.inv, c.row, inv.ID)
	}
	wantRow := invoice.LedgerRow{Status: invoice.StatusSeen, WalletStatus: "decided: seen"}
	if row := ledgerRowOf(t, s, inv.ID, "out-1"); row == nil || *row != wantRow {
		t.Errorf("ledger row after first sight = %+v, want %+v", row, wantRow)
	}
	if st := mustInvoice(t, s, inv.ID).Status; st != invoice.StatusSeen {
		t.Errorf("invoice status after first sight = %q, want %q", st, invoice.StatusSeen)
	}

	// Skip: decide sees the row, and nothing changes.
	deliveries, got, err := w.applyDecided(ctx, invoice.ChainOotle, inv.PaymentID, "out-1", 1000, time.Time{}, given, d.to(ledgerDecision{skip: true}))
	if err != nil || deliveries != nil || !got.skip {
		t.Errorf("applyDecided(skip) = %v, %+v, %v; want no deliveries, the skip, no error", deliveries, got, err)
	}
	if len(d.calls) != 2 || d.calls[1].row == nil || *d.calls[1].row != wantRow {
		t.Fatalf("decide calls = %+v, want a second one given the row %+v", d.calls, wantRow)
	}
	if row := ledgerRowOf(t, s, inv.ID, "out-1"); row == nil || *row != wantRow {
		t.Errorf("ledger row after a skip = %+v, want it unchanged (%+v)", row, wantRow)
	}
	if got := mustInvoice(t, s, inv.ID); got.Status != invoice.StatusSeen || got.AmountReceivedUTari != 0 {
		t.Errorf("invoice after a skip: status %q, received %d; want %q, 0", got.Status, got.AmountReceivedUTari, invoice.StatusSeen)
	}

	// A decision that names no ledger status fails, and nothing is recorded.
	if _, _, err := w.applyDecided(ctx, invoice.ChainOotle, inv.PaymentID, "out-2", 1000, time.Time{}, given, d.to(ledgerDecision{walletStatus: "no status"})); err == nil {
		t.Error("applyDecided(no status decided) error = nil, want an error")
	}
	if row := ledgerRowOf(t, s, inv.ID, "out-2"); row != nil {
		t.Errorf("ledger row after a decision with no status = %+v, want none", row)
	}

	// Confirmed: the invoice is paid.
	confirmed := ledgerDecision{txStatus: invoice.StatusConfirmed, walletStatus: "decided: confirmed"}
	if _, got, err = w.applyDecided(ctx, invoice.ChainOotle, inv.PaymentID, "out-1", 1000, time.Time{}, given, d.to(confirmed)); err != nil || got != confirmed {
		t.Fatalf("applyDecided(confirmed) = %+v, %v; want %+v, no error", got, err, confirmed)
	}
	if len(d.calls) != 4 || d.calls[3].row == nil || *d.calls[3].row != wantRow {
		t.Errorf("decide calls = %+v, want a fourth one given the row %+v", d.calls, wantRow)
	}
	wantRow = invoice.LedgerRow{Status: invoice.StatusConfirmed, WalletStatus: "decided: confirmed"}
	if row := ledgerRowOf(t, s, inv.ID, "out-1"); row == nil || *row != wantRow {
		t.Errorf("ledger row after confirmation = %+v, want %+v", row, wantRow)
	}
	if got := mustInvoice(t, s, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Errorf("invoice after confirmation: status %q, received %d; want %q, 1000", got.Status, got.AmountReceivedUTari, invoice.StatusConfirmed)
	}

	// Nothing to decide: decide is not called for a payment ID that matches no
	// invoice (which is noted, with its amount in decimal, for the unknown-payment
	// log) or for an invoice on another chain.
	calls := len(d.calls)
	stranger := uuid.NewString()
	if _, got, err := w.applyDecided(ctx, invoice.ChainOotle, stranger, "out-3", 1234, time.Time{}, given, d.to(seen)); err != nil || got != (ledgerDecision{}) {
		t.Errorf("applyDecided(unknown payment ID) = %+v, %v; want nothing decided, no error", got, err)
	}
	w.unknown.mu.Lock()
	pending := append([]unknownPayment(nil), w.unknown.pending[invoice.ChainOotle]...)
	w.unknown.mu.Unlock()
	if want := (unknownPayment{paymentID: stranger, txID: "out-3", amount: "1234"}); len(pending) != 1 || pending[0] != want {
		t.Errorf("unknown payments noted = %+v, want [%+v]", pending, want)
	}
	if _, got, err := w.applyDecided(ctx, invoice.ChainL1, inv.PaymentID, "tx-4", 1000, time.Time{}, given, d.to(seen)); err != nil || got != (ledgerDecision{}) {
		t.Errorf("applyDecided(another chain) = %+v, %v; want nothing decided, no error", got, err)
	}
	if len(d.calls) != calls {
		t.Errorf("decide called %d more time(s) with nothing to decide, want none", len(d.calls)-calls)
	}
	if row := ledgerRowOf(t, s, inv.ID, "tx-4"); row != nil {
		t.Errorf("ledger row for a payment on another chain = %+v, want none", row)
	}

	wantWebhooks(EventPaymentSeen, EventPaymentConfirmed)
}

// Without a decide function applyDecided records the status it is given, which is
// what applyChainTransaction does, and returns it.
func TestApplyDecided_NilDecideRecordsTheGivenStatus(t *testing.T) {
	s, w, wantWebhooks := ootleStores(t)
	ctx := context.Background()
	inv := ootleInvoice(t, s, "order-given", 1000)

	given := ledgerDecision{txStatus: invoice.StatusConfirmed, walletStatus: "wallet says confirmed"}
	_, got, err := w.applyDecided(ctx, invoice.ChainOotle, inv.PaymentID, "out-1", 1000, time.Time{}, given, nil)
	if err != nil || got != given {
		t.Fatalf("applyDecided(nil decide) = %+v, %v; want %+v, no error", got, err, given)
	}
	want := invoice.LedgerRow{Status: invoice.StatusConfirmed, WalletStatus: "wallet says confirmed"}
	if row := ledgerRowOf(t, s, inv.ID, "out-1"); row == nil || *row != want {
		t.Errorf("ledger row = %+v, want %+v", row, want)
	}
	if got := mustInvoice(t, s, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Errorf("invoice: status %q, received %d; want %q, 1000", got.Status, got.AmountReceivedUTari, invoice.StatusConfirmed)
	}
	wantWebhooks(EventPaymentConfirmed)
}

// A ledger row that cannot be read fails the call before anything is decided or
// recorded: a failed read is never taken for a transaction the ledger has not
// seen.
func TestApplyDecided_UnreadableLedgerRowFailsTheCall(t *testing.T) {
	s, w, wantWebhooks := ootleStores(t)
	ctx := context.Background()
	inv := ootleInvoice(t, s, "order-unreadable", 1000)
	// The invoice is still readable; the ledger row is not.
	if _, err := s.Pool().Exec(ctx, `ALTER TABLE invoice_transactions RENAME COLUMN wallet_status TO wallet_status_renamed`); err != nil {
		t.Fatalf("rename column: %v", err)
	}

	var d recordingDecider
	given := ledgerDecision{txStatus: invoice.StatusConfirmed, walletStatus: "given"}
	deliveries, got, err := w.applyDecided(ctx, invoice.ChainOotle, inv.PaymentID, "out-1", 1000, time.Time{}, given, d.to(ledgerDecision{txStatus: invoice.StatusSeen, walletStatus: "decided"}))
	if err == nil || deliveries != nil || got != (ledgerDecision{}) {
		t.Errorf("applyDecided(unreadable ledger row) = %v, %+v, %v; want no deliveries, nothing decided, an error", deliveries, got, err)
	}
	if len(d.calls) != 0 {
		t.Errorf("decide called %d time(s), want none", len(d.calls))
	}
	var rows int
	if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM invoice_transactions`).Scan(&rows); err != nil {
		t.Fatalf("count ledger rows: %v", err)
	}
	if rows != 0 {
		t.Errorf("ledger rows = %d, want none", rows)
	}
	if got := mustInvoice(t, s, inv.ID); got.Status != invoice.StatusPending || got.AmountReceivedUTari != 0 {
		t.Errorf("invoice: status %q, received %d; want %q, 0", got.Status, got.AmountReceivedUTari, invoice.StatusPending)
	}
	wantWebhooks()
}
