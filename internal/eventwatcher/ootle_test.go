package eventwatcher

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/walletd"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
)

// ootleStores is setupStores with Ootle invoices enabled (the address resolver is
// a stand-in; these tests are about payments, not addresses).
func ootleStores(t *testing.T) (*invoice.Store, *Watcher, func(...string)) {
	t.Helper()
	invoiceStore, webhookStore := setupStores(t)
	invoiceStore.WithChainResolver(invoice.ChainOotle, func(paymentID string) (string, error) {
		return "otl-address-for-" + paymentID, nil
	})
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil)
	return invoiceStore, w, func(want ...string) {
		t.Helper()
		wantEvents(t, webhookStore, want...)
	}
}

func ootleInvoice(t *testing.T, s *invoice.Store, orderRef string, amount uint64) *invoice.Invoice {
	t.Helper()
	inv, _, err := s.CreateOrGetOn(context.Background(), invoice.ChainOotle, orderRef, amount, time.Hour)
	if err != nil {
		t.Fatalf("create ootle invoice: %v", err)
	}
	return inv
}

// testNativeTari is the native Tari resource, which Ootle invoices are paid in
// unless the gateway is configured otherwise.
var testNativeTari = mustResourceAddress(ootle.NativeTariResourceAddress)

// testOtherResource is a resource Ootle invoices are not paid in.
var testOtherResource = mustResourceAddress("resource_" + strings.Repeat("ab", 32))

// testSpendKey is the one-time spend key of the output in go-tari-grpc-lib's golden
// stealth_utxos.list answer (ootle/walletd/testdata/golden), and testConditionRoot
// a condition-tree root: what a Key, Script or KeyAndScript output carries.
var (
	testSpendKey      = mustKey("26c6ca8d553ebf5633cad2f5becd608acb99bfade1005254aa59bc4fc372985a")
	testConditionRoot = sha256.Sum256([]byte("a condition tree naming the payer's own key"))
)

func mustResourceAddress(s string) ootle.ResourceAddress {
	r, err := ootle.ParseResourceAddress(s)
	if err != nil {
		panic(err)
	}
	return r
}

func mustKey(s string) [32]byte {
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != 32 {
		panic(fmt.Sprintf("bad key %q", s))
	}
	return [32]byte(b)
}

// testAuth is a spend authorization of the given kind, as the wallet daemon lists
// it. Only ootle.SpendAuthKey leaves the output to the merchant's key alone.
func testAuth(kind ootle.SpendAuthKind) ootle.SpendAuthorization {
	auth := ootle.SpendAuthorization{Kind: kind}
	switch kind {
	case ootle.SpendAuthKey:
		auth.SpendKey = testSpendKey
	case ootle.SpendAuthScript:
		auth.ConditionRoot = testConditionRoot
	case ootle.SpendAuthKeyAndScript:
		auth.SpendKey, auth.ConditionRoot = testSpendKey, testConditionRoot
	}
	return auth
}

// utxoID is the output ID of the output a test calls label.
func utxoID(label string) walletd.UTXOID {
	return walletd.UTXOID(sha256.Sum256([]byte(label)))
}

// txID is the ledger transaction ID of the output a test calls label: its output
// ID as the wallet daemon writes it (64 lower-case hex digits).
func txID(label string) string {
	return utxoID(label).String()
}

// out is an output of native Tari that only the merchant's key can spend, as the
// wallet daemon lists it, carrying tag (any bytes; "" for no memo) as its
// destination tag. The output a test calls label has ID utxoID(label).
func out(label string, value uint64, tag string, status walletd.OutputStatus, onChain bool) walletd.UTXO {
	u := walletd.UTXO{
		Address:   walletd.UTXOAddress{ResourceAddress: testNativeTari, ID: utxoID(label)},
		Value:     ootle.AmountFromUint64(value),
		Status:    status,
		Auth:      testAuth(ootle.SpendAuthKey),
		IsOnChain: onChain,
	}
	if tag != "" {
		memo, err := ootle.NewDestinationTagMemo([]byte(tag), nil)
		if err != nil {
			panic(fmt.Sprintf("destination tag %q: %v", tag, err))
		}
		u.Memo = &memo
	}
	return u
}

// walletOutputs is a ListOotleOutputsFunc over a slice the test edits between
// polls.
type walletOutputs struct {
	outputs []walletd.UTXO
	err     error
}

// list applies keep as the real list function does, so the tests also check what
// the poller asks to keep. Like walletd.Client.ListStealthUTXOs it hands keep a
// pointer to its own copy of each output; it then wipes that copy, so a keep that
// held on to the pointer would see nothing.
func (w *walletOutputs) list(_ context.Context, keep func(*walletd.UTXO) bool) ([]walletd.UTXO, error) {
	if w.err != nil {
		return nil, w.err
	}
	var kept []walletd.UTXO
	for _, o := range w.outputs {
		u := new(walletd.UTXO)
		*u = o
		if keep == nil || keep(u) {
			kept = append(kept, *u)
		}
		*u = walletd.UTXO{}
	}
	return kept, nil
}

// lockedBuffer is a bytes.Buffer the logger and a test can share.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *lockedBuffer) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Len()
}

// captureLog sends the standard logger's output to a buffer for the rest of the
// test.
func captureLog(t *testing.T) *lockedBuffer {
	t.Helper()
	buf := &lockedBuffer{}
	prev := log.Writer()
	log.SetOutput(buf)
	t.Cleanup(func() { log.SetOutput(prev) })
	return buf
}

func mustPoll(t *testing.T, p *OotlePoller, wantApplied int) {
	t.Helper()
	n, err := p.Poll(context.Background())
	if err != nil {
		t.Fatalf("Poll() error = %v", err)
	}
	if n != wantApplied {
		t.Errorf("Poll() applied %d output(s), want %d", n, wantApplied)
	}
}

func TestOotlePoll_PaymentConfirmsInvoiceOnce(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	inv := ootleInvoice(t, store, "order-ootle-1", 1000)
	wallet := &walletOutputs{outputs: []walletd.UTXO{
		out("utxo-untagged", 5000, "", walletd.OutputUnspent, true),
		out("utxo-1", 1000, inv.PaymentID, walletd.OutputUnspent, true),
	}}
	p := w.NewOotlePoller(wallet.list)

	mustPoll(t, p, 1)
	got := mustInvoice(t, store, inv.ID)
	if got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 || got.ConfirmedAt == nil {
		t.Fatalf("after payment: Status = %q, received = %d, ConfirmedAt = %v", got.Status, got.AmountReceivedUTari, got.ConfirmedAt)
	}
	wantWebhooks(EventPaymentConfirmed)

	// Later polls list the same output again; nothing more happens.
	mustPoll(t, p, 0)
	// The merchant spends the output: still the same payment. (Marking an output
	// Spent leaves its on-chain flag as it was.)
	wallet.outputs[1] = out("utxo-1", 1000, inv.PaymentID, walletd.OutputSpent, true)
	mustPoll(t, p, 1)
	// A restarted gateway (fresh poller, empty cache) feeds everything through
	// again, and the ledger still counts the output once.
	mustPoll(t, w.NewOotlePoller(wallet.list), 1)

	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Errorf("after repeats: Status = %q, received = %d; want confirmed, 1000", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventPaymentConfirmed)
}

func TestOotlePoll_PartPaymentThenTopUp(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	inv := ootleInvoice(t, store, "order-ootle-parts", 1000)
	wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-a", 400, inv.PaymentID, walletd.OutputUnspent, true)}}
	p := w.NewOotlePoller(wallet.list)

	mustPoll(t, p, 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusUnderpaid || got.AmountReceivedUTari != 400 {
		t.Fatalf("after part payment: Status = %q, received = %d", got.Status, got.AmountReceivedUTari)
	}

	// The top-up is known to the wallet before it is on chain, then lands.
	// (Synthetic: the wallet daemon stores the outputs it receives as on chain;
	// LockedUnconfirmed, off chain, is how it lists an output of a transaction of
	// its own that is still pending. The gateway treats any output that is not
	// yet on chain the same way.)
	wallet.outputs = append(wallet.outputs, out("utxo-b", 700, inv.PaymentID, walletd.OutputLockedUnconfirmed, false))
	mustPoll(t, p, 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusUnderpaid || got.AmountReceivedUTari != 400 {
		t.Errorf("top-up not on chain yet: Status = %q, received = %d; want underpaid, 400", got.Status, got.AmountReceivedUTari)
	}
	wallet.outputs[1].Status, wallet.outputs[1].IsOnChain = walletd.OutputUnspent, true
	mustPoll(t, p, 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1100 {
		t.Errorf("after top-up: Status = %q, received = %d; want confirmed, 1100", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventPaymentUnderpaid, EventPaymentConfirmed)
}

// An output the wallet marks Invalid is recorded as rejected with the reason in
// its wallet status, and reported for review: its spend key may be the payer's.
func TestOotlePoll_SeenThenConfirmedAndInvalid(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	logs := captureLog(t)
	inv := ootleInvoice(t, store, "order-ootle-seen", 1000)
	// Not on chain yet (synthetic: see TestOotlePoll_PartPaymentThenTopUp).
	wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-1", 1000, inv.PaymentID, walletd.OutputLockedUnconfirmed, false)}}
	p := w.NewOotlePoller(wallet.list)

	mustPoll(t, p, 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusSeen {
		t.Fatalf("not on chain yet: Status = %q, want seen", got.Status)
	}
	// It never makes it: the invoice is payable again.
	wallet.outputs[0].Status = walletd.OutputInvalid
	mustPoll(t, p, 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusPending || got.AmountReceivedUTari != 0 {
		t.Errorf("after invalid output: Status = %q, received = %d; want pending, 0", got.Status, got.AmountReceivedUTari)
	}
	if row := mustLedgerRow(t, store, inv, txID("utxo-1")); row.Status != invoice.StatusRejected || !strings.Contains(row.WalletStatus, ", NOT COUNTED: the wallet marked it Invalid") {
		t.Errorf("ledger row = %+v, want rejected with the reason in its wallet status", row)
	}
	if text := logs.String(); strings.Count(text, "PAYMENT NOT COUNTED: invoice "+inv.ID.String()) != 1 || !strings.Contains(text, "the wallet marked it Invalid") {
		t.Errorf("the invalid output was not reported once for review:\n%s", text)
	}
	wantWebhooks(EventPaymentSeen, EventPaymentRejected)
}

func TestOotlePoll_LatePaymentIsRecordedNotConfirmed(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	inv := ootleInvoice(t, store, "order-ootle-late", 1000)
	makeOverdue(t, store, inv)
	wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-late", 1000, inv.PaymentID, walletd.OutputUnspent, true)}}

	mustPoll(t, w.NewOotlePoller(wallet.list), 1)
	got := mustInvoice(t, store, inv.ID)
	if got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 1000 {
		t.Errorf("late payment: Status = %q, received = %d; want expired, 1000", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventInvoiceExpired, EventPaymentLate)
}

// The two chains carry different assets, so a payment on one must never settle an
// invoice issued on the other, even when it quotes that invoice's payment ID.
func TestOotlePoll_PaymentsNeverCrossChains(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	ctx := context.Background()
	l1Inv, err := store.Create(ctx, "order-l1", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create l1 invoice: %v", err)
	}
	ootleInv := ootleInvoice(t, store, "order-ootle", 1000)

	// An Ootle output tagged with the layer-1 invoice's payment ID.
	wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-x", 1000, l1Inv.PaymentID, walletd.OutputUnspent, true)}}
	mustPoll(t, w.NewOotlePoller(wallet.list), 1)
	if got := mustInvoice(t, store, l1Inv.ID); got.Status != invoice.StatusPending || got.AmountReceivedUTari != 0 {
		t.Errorf("l1 invoice after an ootle payment: Status = %q, received = %d; want untouched", got.Status, got.AmountReceivedUTari)
	}

	// A layer-1 transaction carrying the Ootle invoice's payment ID.
	w.handleEvent(ctx, inboundEventWithAmount(ootleInv.PaymentID, "One-Sided Confirmed", "l1-tx-1", 1000))
	if got := mustInvoice(t, store, ootleInv.ID); got.Status != invoice.StatusPending || got.AmountReceivedUTari != 0 {
		t.Errorf("ootle invoice after an l1 payment: Status = %q, received = %d; want untouched", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks()

	// Reconcile does not ask the layer-1 wallet about Ootle invoices.
	asked := map[string]bool{}
	if _, err := w.Reconcile(ctx, func(paymentID string) ([]*tari_generated.TransactionInfo, error) {
		asked[paymentID] = true
		return nil, nil
	}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if asked[ootleInv.PaymentID] || !asked[l1Inv.PaymentID] {
		t.Errorf("Reconcile asked the l1 wallet about %v; want only the l1 invoice", asked)
	}
}

func TestOotlePoll_IgnoresWhatIsNotAnInvoicePayment(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	inv := ootleInvoice(t, store, "order-ootle-ignore", 1000)
	wallet := &walletOutputs{outputs: []walletd.UTXO{
		out("utxo-untagged", 1000, "", walletd.OutputUnspent, true),
		out("utxo-unknown", 1000, "6f1c2a4e-9b7d-4c3a-8e2f-1a2b3c4d5e6f", walletd.OutputUnspent, true),
		out("utxo-not-a-uuid", 1000, "no-such-payment-id", walletd.OutputUnspent, true),
		out("utxo-zero", 0, inv.PaymentID, walletd.OutputUnspent, true),
		out("utxo-binary", 1000, "\xff\xfe\x00", walletd.OutputUnspent, true),
		// A NUL byte is valid UTF-8 but Postgres rejects it in text: before
		// the tag check, such an output failed (and was logged) on every pass.
		out("utxo-nul", 1000, "\x00", walletd.OutputUnspent, true),
		out("utxo-nul-suffix", 1000, inv.PaymentID+"\x00", walletd.OutputUnspent, true),
		// Other spellings of the invoice's own UUID are not its payment ID.
		out("utxo-upper", 1000, strings.ToUpper(inv.PaymentID), walletd.OutputUnspent, true),
		out("utxo-braces", 1000, "{"+inv.PaymentID+"}", walletd.OutputUnspent, true),
		out("utxo-urn", 1000, "urn:uuid:"+inv.PaymentID, walletd.OutputUnspent, true),
	}}
	p := w.NewOotlePoller(wallet.list)
	// Only the well-formed but unknown payment ID reaches the database, in the
	// poll's batched lookup, and finds nothing: nothing is fed through the
	// ledger. Every pass completes: nothing is retried.
	mustPoll(t, p, 0)
	mustPoll(t, p, 0)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusPending || got.AmountReceivedUTari != 0 {
		t.Errorf("Status = %q, received = %d; want pending, 0", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks()
}

// An output the ledger can never record (here its value, or the invoice's total with
// it, is beyond the BIGINT column: possible with a high-decimal resource, since
// Ootle outputs are 64-bit) is logged and skipped. It must not leave every later
// poll incomplete, which would hold every overdue Ootle invoice open, refuse new
// ones and report Ootle down for ever.
func TestOotlePoll_OutputThatCanNeverBeRecordedDoesNotBlockPolls(t *testing.T) {
	for _, tc := range []struct {
		name    string
		outputs func(paymentID string) []walletd.UTXO
	}{
		{"value beyond BIGINT", func(paymentID string) []walletd.UTXO {
			return []walletd.UTXO{out("utxo-huge", uint64(math.MaxInt64)+1, paymentID, walletd.OutputUnspent, true)}
		}},
		{"total beyond BIGINT", func(paymentID string) []walletd.UTXO {
			half := uint64(math.MaxInt64)/2 + 1
			return []walletd.UTXO{
				out("utxo-half-1", half, paymentID, walletd.OutputUnspent, true),
				out("utxo-half-2", half, paymentID, walletd.OutputUnspent, true),
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, w, _ := ootleStores(t)
			w.WithExpiryGate(nil, 0, 0, 0)
			target := ootleInvoice(t, store, "order-poison-target", 1000)
			other := ootleInvoice(t, store, "order-poison-other", 1000)
			makeOverdue(t, store, other)
			wallet := &walletOutputs{outputs: tc.outputs(target.PaymentID)}
			p := w.NewOotlePoller(wallet.list)
			logBuf := captureLog(t)

			for i := 0; i < 2; i++ {
				if _, err := p.Poll(context.Background()); err != nil {
					t.Fatalf("Poll() #%d error = %v, want a complete poll", i+1, err)
				}
			}
			if w.WalletCheckedAt(invoice.ChainOotle).IsZero() {
				t.Fatalf("the polls did not count as complete")
			}
			if !strings.Contains(logBuf.String(), "NEEDS MANUAL REVIEW") || !strings.Contains(logBuf.String(), target.PaymentID) {
				t.Errorf("log %q does not flag the output for manual review", logBuf.String())
			}
			if n := strings.Count(logBuf.String(), "NEEDS MANUAL REVIEW"); n != 1 {
				t.Errorf("the output was reported %d times over two polls, want once", n)
			}
			// Other Ootle invoices are not held because of it.
			mustExpire(t, w, 1)
			if got := mustInvoice(t, store, other.ID); got.Status != invoice.StatusExpired {
				t.Errorf("other invoice status %q, want expired", got.Status)
			}
		})
	}
}

// A database that refuses a write is not a poisoned output: the poll is incomplete,
// does not count as a look at the wallet for the expiry sweep, and does not move the
// date new outputs are given, so the on-time payment confirms once the write works.
func TestOotlePoll_RecordFailureIsNotACompletePoll(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	w.WithExpiryGate(nil, 0, 0, 0)
	inv := ootleInvoice(t, store, "order-ootle-db-refused", 1000)
	wallet := &walletOutputs{}
	p := w.NewOotlePoller(wallet.list)
	ctx := context.Background()

	mustPoll(t, p, 0) // complete, before the deadline
	before := w.WalletCheckedAt(invoice.ChainOotle)
	if before.IsZero() {
		t.Fatalf("a complete poll was not recorded")
	}
	// The deadline falls just after that poll started; the next poll starts after
	// it. Both times come from this process's clock.
	setExpiresAt(t, store, inv, before.Add(time.Millisecond))
	time.Sleep(5 * time.Millisecond)

	pool := store.Pool()
	if _, err := pool.Exec(ctx, `ALTER TABLE invoice_transactions RENAME TO invoice_transactions_away`); err != nil {
		t.Fatalf("hide ledger table: %v", err)
	}
	restored := false
	restore := func() {
		if !restored {
			restored = true
			if _, err := pool.Exec(ctx, `ALTER TABLE invoice_transactions_away RENAME TO invoice_transactions`); err != nil {
				t.Fatalf("restore ledger table: %v", err)
			}
		}
	}
	t.Cleanup(restore)

	// The customer's on-time payment is listed by a poll that cannot record it.
	// The poll says so in one error naming the output (the gateway's poll loop
	// rate-limits it), not in a log line of its own per output and poll.
	wallet.outputs = []walletd.UTXO{out("utxo-1", 1000, inv.PaymentID, walletd.OutputUnspent, true)}
	logged := captureLog(t)
	_, err := p.Poll(ctx)
	if err == nil {
		t.Errorf("Poll() while the ledger is unavailable: error = nil, want an incomplete poll")
	} else if msg := err.Error(); !strings.Contains(msg, "1 output(s) could not be recorded") || !strings.Contains(msg, txID("utxo-1")) || !strings.Contains(msg, inv.PaymentID) {
		t.Errorf("Poll() error = %q, want the number of outputs that failed and the first one", msg)
	}
	if strings.Contains(logged.String(), txID("utxo-1")) {
		t.Errorf("the poll logged the failed output itself:\n%s", logged.String())
	}
	if got := w.WalletCheckedAt(invoice.ChainOotle); !got.Equal(before) {
		t.Errorf("WalletCheckedAt = %v after a poll that could not record an output, want %v", got, before)
	}
	restore()

	mustExpire(t, w, 0)
	mustPoll(t, p, 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed {
		t.Errorf("status %q, want confirmed (the payment may have been on time)", got.Status)
	}
	wantWebhooks(EventPaymentConfirmed)
}

func TestNeverRecordable(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"invalid transaction", fmt.Errorf("record: %w", invoice.ErrInvalidTransaction), true},
		{"numeric value out of range", fmt.Errorf("record: %w", &pgconn.PgError{Code: "22003"}), true},
		{"text the database cannot store", fmt.Errorf("record: %w", &pgconn.PgError{Code: "22021"}), true},
		{"missing table", fmt.Errorf("record: %w", &pgconn.PgError{Code: "42P01"}), false},
		{"connection failure", fmt.Errorf("record: %w", &pgconn.PgError{Code: "08006"}), false},
		{"serialization failure", fmt.Errorf("record: %w", &pgconn.PgError{Code: "40001"}), false},
		{"timeout", context.DeadlineExceeded, false},
		{"other", errors.New("begin tx: connection refused"), false},
	} {
		if got := neverRecordable(tc.err); got != tc.want {
			t.Errorf("%s: neverRecordable() = %t, want %t", tc.name, got, tc.want)
		}
	}
}

func TestOotlePoll_ListFailureIsReported(t *testing.T) {
	_, w, _ := ootleStores(t)
	wallet := &walletOutputs{err: errors.New("wallet daemon down")}
	if n, err := w.NewOotlePoller(wallet.list).Poll(context.Background()); err == nil || n != 0 {
		t.Errorf("Poll() = %d, %v; want an error", n, err)
	}
}

// A payer can pay an Ootle invoice with an output the merchant cannot spend alone:
// one locked by a condition tree (TIP-0006 pay_to AccessRule, an HTLC) whose
// conditions name the payer, or one with a key path and such a tree. The merchant's
// wallet lists it as Unspent and on chain, and once the payer spends it back, as
// Spent. Neither must pay the invoice; nor must an output whose authorization is
// unknown, one that is frozen or one in another resource. Each is recorded as
// rejected and reported for review once. A key-path output still pays. A frozen
// one stays rejected once it is unfrozen, and is reported for review again: a
// refusal is never reversed (decideOotle): after a freeze and an unfreeze, a wallet
// that verifies what its indexer reports can list as Unspent again an output it
// held as Invalid, whose spend key is the payer's.
func TestOotlePoll_OutputTheMerchantCannotSpendDoesNotPay(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	logBuf := captureLog(t)
	type tc struct {
		name string
		edit func(o *walletd.UTXO)
	}
	cases := []tc{
		{"script", func(o *walletd.UTXO) { o.Auth = testAuth(ootle.SpendAuthScript) }},
		{"key-and-script", func(o *walletd.UTXO) { o.Auth = testAuth(ootle.SpendAuthKeyAndScript) }},
		{"unknown-auth", func(o *walletd.UTXO) { o.Auth = testAuth(ootle.SpendAuthUnknown) }},
		{"frozen", func(o *walletd.UTXO) { o.IsFrozen = true }},
		{"other-resource", func(o *walletd.UTXO) { o.Address.ResourceAddress = testOtherResource }},
	}
	wallet := &walletOutputs{}
	invoices := map[string]*invoice.Invoice{}
	for _, c := range cases {
		inv := ootleInvoice(t, store, "order-unspendable-"+c.name, 1000)
		invoices[c.name] = inv
		o := out("utxo-"+c.name, 1000, inv.PaymentID, walletd.OutputUnspent, true)
		c.edit(&o)
		wallet.outputs = append(wallet.outputs, o)
	}
	control := ootleInvoice(t, store, "order-unspendable-control", 1000)
	wallet.outputs = append(wallet.outputs, out("utxo-control", 1000, control.PaymentID, walletd.OutputUnspent, true))
	p := w.NewOotlePoller(wallet.list).WithResource(ootle.NativeTariResourceAddress)

	mustPoll(t, p, len(cases)+1)
	mustPoll(t, p, 0)
	for _, c := range cases {
		inv := invoices[c.name]
		if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusPending || got.AmountReceivedUTari != 0 {
			t.Errorf("%s: Status = %q, received = %d; want pending, 0", c.name, got.Status, got.AmountReceivedUTari)
		}
		if n := strings.Count(logBuf.String(), txID("utxo-"+c.name)+" "); n != 1 {
			t.Errorf("%s: logged %d time(s) over two polls, want once: %s", c.name, n, logBuf.String())
		}
	}
	if got := mustInvoice(t, store, control.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Errorf("key-path control: Status = %q, received = %d; want confirmed, 1000", got.Status, got.AmountReceivedUTari)
	}
	if n := strings.Count(logBuf.String(), "PAYMENT NOT COUNTED"); n != len(cases) {
		t.Errorf("PAYMENT NOT COUNTED logged %d time(s), want %d: %s", n, len(cases), logBuf.String())
	}
	if !strings.Contains(logBuf.String(), "NEEDS MANUAL REVIEW") {
		t.Errorf("log %q does not flag the outputs for review", logBuf.String())
	}
	wantWebhooks(EventPaymentConfirmed)

	// The payer spends the condition-tree outputs back: the wallet lists them as
	// Spent, which is not the merchant having moved them.
	for i := range wallet.outputs {
		switch wallet.outputs[i].Address.ID {
		case utxoID("utxo-script"), utxoID("utxo-key-and-script"):
			wallet.outputs[i].Status = walletd.OutputSpent
		case utxoID("utxo-frozen"):
			wallet.outputs[i].IsFrozen = false
		}
	}
	mustPoll(t, p, 3)
	for _, name := range []string{"script", "key-and-script", "frozen"} {
		if got := mustInvoice(t, store, invoices[name].ID); got.Status != invoice.StatusPending || got.AmountReceivedUTari != 0 {
			t.Errorf("%s after its change: Status = %q, received = %d; want pending, 0", name, got.Status, got.AmountReceivedUTari)
		}
	}
	if row := mustLedgerRow(t, store, invoices["frozen"], txID("utxo-frozen")); row.Status != invoice.StatusRejected || !strings.Contains(row.WalletStatus, "it is frozen") {
		t.Errorf("unfrozen output's ledger row = %+v, want rejected, still reading frozen", row)
	}
	if n := strings.Count(logBuf.String(), "that the gateway refused when it first saw it"); n != 1 {
		t.Errorf("the unfrozen output was reported %d time(s) as refused when first seen, want 1:\n%s", n, logBuf.String())
	}
	mustPoll(t, p, 0)
	wantWebhooks(EventPaymentConfirmed)
}

// The poller takes from the list only the outputs a pass has something to do
// with: ones that carry an invoice payment ID and a value and are new or changed
// since it last fed them through the ledger. Anyone can add outputs to the wallet's
// list, so a poll must not hold all of them; and the list function is asked to hold
// none (keep returns false), as the poller collects what it needs itself
// (outputSieve).
func TestOotlePoll_ListKeepsOnlyWhatThePollNeeds(t *testing.T) {
	store, w, _ := ootleStores(t)
	inv := ootleInvoice(t, store, "order-ootle-keep", 1000)
	listed := []walletd.UTXO{
		out("utxo-untagged", 5, "", walletd.OutputUnspent, true),
		out("utxo-not-a-uuid", 5, "dust", walletd.OutputUnspent, true),
		out("utxo-zero", 0, inv.PaymentID, walletd.OutputUnspent, true),
		out("utxo-1", 1000, inv.PaymentID, walletd.OutputLockedUnconfirmed, false),
	}
	list := func(_ context.Context, keep func(*walletd.UTXO) bool) ([]walletd.UTXO, error) {
		if keep == nil {
			t.Fatal("the poller passed no keep function")
		}
		for _, o := range listed {
			if keep(&o) {
				t.Errorf("the list function was asked to hold %s", o.Address.ID)
			}
		}
		return nil, nil
	}
	p := w.NewOotlePoller(list)

	mustPoll(t, p, 1)
	if len(p.applied) != 1 || p.applied[txID("utxo-1")] == "" {
		t.Errorf("first poll took %v, want only the invoice's output", p.applied)
	}
	mustPoll(t, p, 0) // the output has not changed
	listed[3] = out("utxo-1", 1000, inv.PaymentID, walletd.OutputUnspent, true)
	mustPoll(t, p, 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed {
		t.Errorf("Status = %q, want confirmed", got.Status)
	}
	if len(p.applied) != 1 {
		t.Errorf("the poller took %v, want only the invoice's output", p.applied)
	}
}
