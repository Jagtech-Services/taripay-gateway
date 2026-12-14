package invoice

import (
	"context"
	"errors"
	"math"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jagtech-Services/taripay-gateway/internal/db"
)

// setupStore connects to TARIPAY_TEST_POSTGRES_DSN, migrates a clean schema, and
// returns a Store wired to a fake resolveAddress (never touches a real wallet gRPC
// connection or global walletGRPC package state, per the brief's explicit
// requirement). Skips the calling test if no live Postgres DSN is configured.
func setupStore(t *testing.T, resolveAddress ResolveAddressFunc) *Store {
	t.Helper()
	dsn := os.Getenv("TARIPAY_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("SKIP: TARIPAY_TEST_POSTGRES_DSN not set, no live Postgres to test against")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)

	database := &db.DB{Pool: pool}
	if _, err := pool.Exec(ctx, `DROP TABLE IF EXISTS schema_migrations, invoice_transactions, webhook_deliveries, invoices, ootle_poll_state CASCADE`); err != nil {
		t.Fatalf("cleanup before test: %v", err)
	}
	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}

	if resolveAddress == nil {
		resolveAddress = func(paymentID string) (string, error) {
			return "fake-address-for-" + paymentID, nil
		}
	}
	return NewStore(pool, resolveAddress)
}

func TestCreate_InsertsRowWithResolvedAddress(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	inv, err := s.Create(ctx, "order-123", 5_000_000, 30*time.Minute)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	if inv.OrderRef != "order-123" {
		t.Errorf("OrderRef = %q, want %q", inv.OrderRef, "order-123")
	}
	if inv.AmountUTari != 5_000_000 {
		t.Errorf("AmountUTari = %d, want 5000000", inv.AmountUTari)
	}
	if inv.PaymentID != inv.ID.String() {
		t.Errorf("PaymentID = %q, want it to equal ID.String() (%q)", inv.PaymentID, inv.ID.String())
	}
	if inv.Address != "fake-address-for-"+inv.PaymentID {
		t.Errorf("Address = %q, want the resolved fake address", inv.Address)
	}
	if inv.Status != StatusPending {
		t.Errorf("Status = %q, want %q", inv.Status, StatusPending)
	}
	if !inv.ExpiresAt.After(inv.CreatedAt) {
		t.Errorf("ExpiresAt (%v) should be after CreatedAt (%v)", inv.ExpiresAt, inv.CreatedAt)
	}

	// Round-trip through the DB confirms the row was actually inserted.
	got, err := s.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.PaymentID != inv.PaymentID {
		t.Errorf("GetByID().PaymentID = %q, want %q", got.PaymentID, inv.PaymentID)
	}
}

func TestCreate_WalletResolutionFailureInsertsNoRow(t *testing.T) {
	wantErr := errors.New("wallet: connection refused")
	s := setupStore(t, func(paymentID string) (string, error) {
		return "", wantErr
	})
	ctx := context.Background()

	_, err := s.Create(ctx, "order-456", 1000, time.Minute)
	if err == nil {
		t.Fatal("Create() error = nil, want an error when address resolution fails")
	}
	if !errors.Is(err, wantErr) {
		t.Errorf("Create() error = %v, want it to wrap %v", err, wantErr)
	}
	if !errors.Is(err, ErrAddressUnavailable) {
		t.Errorf("Create() error = %v, want it to wrap ErrAddressUnavailable", err)
	}

	// No orphan row should exist for order-456.
	var count int
	if err := s.db.QueryRow(ctx, `SELECT count(*) FROM invoices WHERE order_ref = $1`, "order-456").Scan(&count); err != nil {
		t.Fatalf("count query: %v", err)
	}
	if count != 0 {
		t.Errorf("invoices with order_ref=order-456 = %d, want 0 (no orphan row on wallet failure)", count)
	}
}

// TestCreate_IdempotentWhileNonTerminal covers the idempotent-invoice-creation fix
// (task brief part 1, I5/AI-16): two Create calls with the same order_ref while the
// first invoice is still non-terminal (pending, here) must return the SAME invoice
// (same ID), not create a second row for the same order_ref.
func TestCreate_IdempotentWhileNonTerminal(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	first, err := s.Create(ctx, "order-idempotent", 1000, time.Hour)
	if err != nil {
		t.Fatalf("Create() #1 error = %v", err)
	}
	if first.Status != StatusPending {
		t.Fatalf("Create() #1 Status = %q, want %q", first.Status, StatusPending)
	}

	second, err := s.Create(ctx, "order-idempotent", 1000, time.Hour)
	if err != nil {
		t.Fatalf("Create() #2 error = %v", err)
	}
	if second.ID != first.ID {
		t.Errorf("Create() #2 ID = %v, want it to equal Create() #1's ID %v (idempotent retry must return the same invoice)", second.ID, first.ID)
	}
	// The existing invoice's own amount/address are returned unchanged. (A retry
	// with a DIFFERENT amount is a conflict: see TestCreateOrGet.)
	if second.AmountUTari != first.AmountUTari {
		t.Errorf("Create() #2 AmountUTari = %d, want %d (unchanged from the original invoice)", second.AmountUTari, first.AmountUTari)
	}
	if second.Address != first.Address {
		t.Errorf("Create() #2 Address = %q, want %q (unchanged from the original invoice)", second.Address, first.Address)
	}

	var count int
	if err := s.db.QueryRow(ctx, `SELECT count(*) FROM invoices WHERE order_ref = $1`, "order-idempotent").Scan(&count); err != nil {
		t.Fatalf("count query: %v", err)
	}
	if count != 1 {
		t.Errorf("invoices with order_ref=order-idempotent = %d, want 1 (no second row created)", count)
	}

	// A third call after the invoice transitions underpaid (still
	// non-terminal) must still be idempotent.
	if err := s.UpdateStatus(ctx, first.ID, StatusUnderpaid, nil); err != nil {
		t.Fatalf("UpdateStatus(underpaid): %v", err)
	}
	third, err := s.Create(ctx, "order-idempotent", 1000, time.Hour)
	if err != nil {
		t.Fatalf("Create() #3 error = %v", err)
	}
	if third.ID != first.ID {
		t.Errorf("Create() #3 ID = %v, want it to equal the original ID %v (still non-terminal)", third.ID, first.ID)
	}
}

// TestCreate_TerminalOrderRefAllowsNewInvoice covers the other half of the
// idempotent-invoice-creation fix's scoping: a Create call with an order_ref
// matching an invoice that's already terminal (confirmed/rejected/expired/
// cancelled) must create a genuinely NEW invoice, proving old completed orders
// don't block reuse of the reference (e.g. a recycled WooCommerce order number).
func TestCreate_TerminalOrderRefAllowsNewInvoice(t *testing.T) {
	for _, terminalStatus := range []string{StatusConfirmed, StatusRejected, StatusExpired, StatusCancelled} {
		t.Run(terminalStatus, func(t *testing.T) {
			s := setupStore(t, nil)
			ctx := context.Background()

			orderRef := "order-terminal-" + terminalStatus
			first, err := s.Create(ctx, orderRef, 1000, time.Hour)
			if err != nil {
				t.Fatalf("Create() #1 error = %v", err)
			}
			if err := s.UpdateStatus(ctx, first.ID, terminalStatus, nil); err != nil {
				t.Fatalf("UpdateStatus(%s): %v", terminalStatus, err)
			}

			second, err := s.Create(ctx, orderRef, 2000, time.Hour)
			if err != nil {
				t.Fatalf("Create() #2 error = %v", err)
			}
			if second.ID == first.ID {
				t.Errorf("Create() #2 ID = %v, want a NEW id distinct from the terminal invoice's %v", second.ID, first.ID)
			}
			if second.AmountUTari != 2000 {
				t.Errorf("Create() #2 AmountUTari = %d, want 2000 (a genuinely new invoice)", second.AmountUTari)
			}

			var count int
			if err := s.db.QueryRow(ctx, `SELECT count(*) FROM invoices WHERE order_ref = $1`, orderRef).Scan(&count); err != nil {
				t.Fatalf("count query: %v", err)
			}
			if count != 2 {
				t.Errorf("invoices with order_ref=%s = %d, want 2 (old terminal + new)", orderRef, count)
			}
		})
	}
}

// TestGetActiveByOrderRef covers GetActiveByOrderRef directly: not-found for an
// unused order_ref, found for a non-terminal one, and not-found again once that
// invoice becomes terminal.
func TestGetActiveByOrderRef(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	if _, err := s.GetActiveByOrderRef(ctx, "order-never-used"); !errors.Is(err, ErrNotFound) {
		t.Errorf("GetActiveByOrderRef(never used) error = %v, want ErrNotFound", err)
	}

	inv, err := s.Create(ctx, "order-active-lookup", 500, time.Hour)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	got, err := s.GetActiveByOrderRef(ctx, "order-active-lookup")
	if err != nil {
		t.Fatalf("GetActiveByOrderRef() error = %v", err)
	}
	if got.ID != inv.ID {
		t.Errorf("GetActiveByOrderRef().ID = %v, want %v", got.ID, inv.ID)
	}

	if err := s.UpdateStatus(ctx, inv.ID, StatusConfirmed, nil); err != nil {
		t.Fatalf("UpdateStatus(confirmed): %v", err)
	}
	if _, err := s.GetActiveByOrderRef(ctx, "order-active-lookup"); !errors.Is(err, ErrNotFound) {
		t.Errorf("GetActiveByOrderRef(now terminal) error = %v, want ErrNotFound", err)
	}
}

func TestGetByID_NotFound(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	_, err := s.GetByID(ctx, uuid.New())
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("GetByID() error = %v, want ErrNotFound", err)
	}
}

func TestGetByPaymentID_RoundTrip(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	inv, err := s.Create(ctx, "order-789", 42, time.Hour)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	got, err := s.GetByPaymentID(ctx, inv.PaymentID)
	if err != nil {
		t.Fatalf("GetByPaymentID() error = %v", err)
	}
	if got.ID != inv.ID {
		t.Errorf("GetByPaymentID().ID = %v, want %v", got.ID, inv.ID)
	}

	_, err = s.GetByPaymentID(ctx, "does-not-exist")
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("GetByPaymentID(unknown) error = %v, want ErrNotFound", err)
	}
}

// KnownPaymentIDs answers, in one query, which of a batch of payment IDs belong to
// an invoice: on either chain and in any status.
func TestKnownPaymentIDs(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	open, err := s.Create(ctx, "order-known-1", 42, time.Hour)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	closed, err := s.Create(ctx, "order-known-2", 42, time.Hour)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if err := s.UpdateStatus(ctx, closed.ID, StatusExpired, nil); err != nil {
		t.Fatalf("UpdateStatus() error = %v", err)
	}
	unknown := uuid.NewString()

	known, err := s.KnownPaymentIDs(ctx, []string{open.PaymentID, unknown, closed.PaymentID, open.PaymentID})
	if err != nil {
		t.Fatalf("KnownPaymentIDs() error = %v", err)
	}
	if !known[open.PaymentID] || !known[closed.PaymentID] || known[unknown] || len(known) != 2 {
		t.Errorf("KnownPaymentIDs() = %v, want the two invoices' payment IDs only", known)
	}
	if known, err := s.KnownPaymentIDs(ctx, nil); err != nil || len(known) != 0 {
		t.Errorf("KnownPaymentIDs(nil) = %v, %v; want empty, nil", known, err)
	}
}

func TestUpdateStatus(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	inv, err := s.Create(ctx, "order-status", 100, time.Hour)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	confirmedAt := time.Now().UTC().Truncate(time.Second)
	if err := s.UpdateStatus(ctx, inv.ID, StatusConfirmed, &confirmedAt); err != nil {
		t.Fatalf("UpdateStatus() error = %v", err)
	}

	got, err := s.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != StatusConfirmed {
		t.Errorf("Status = %q, want %q", got.Status, StatusConfirmed)
	}
	if got.ConfirmedAt == nil || !got.ConfirmedAt.Equal(confirmedAt) {
		t.Errorf("ConfirmedAt = %v, want %v", got.ConfirmedAt, confirmedAt)
	}

	if err := s.UpdateStatus(ctx, uuid.New(), StatusCancelled, nil); !errors.Is(err, ErrNotFound) {
		t.Errorf("UpdateStatus(unknown id) error = %v, want ErrNotFound", err)
	}
}

// recordTx runs RecordTransactionTx the way internal/eventwatcher does: inside its
// own database transaction, holding the invoice's row lock.
func recordTx(t *testing.T, s *Store, paymentID, txID string, amount uint64, status string) (total uint64, alreadyConfirmed bool, err error) {
	t.Helper()
	ctx := context.Background()
	tx, err := s.Pool().Begin(ctx)
	if err != nil {
		t.Fatalf("Begin() error = %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	inv, err := s.GetByPaymentIDForUpdateTx(ctx, tx, paymentID)
	if err != nil {
		t.Fatalf("GetByPaymentIDForUpdateTx() error = %v", err)
	}
	total, alreadyConfirmed, err = s.RecordTransactionTx(ctx, tx, inv.ID, txID, amount, status, "wallet-status-text", time.Time{})
	if err != nil {
		return 0, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit() error = %v", err)
	}
	return total, alreadyConfirmed, nil
}

// TestRecordTransactionTx_CountsEachTransactionOnce is the ledger's core guarantee:
// the received total is the sum of distinct confirmed transactions, however many
// times each one is recorded.
func TestRecordTransactionTx_CountsEachTransactionOnce(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	inv, err := s.Create(ctx, "order-ledger", 5000, time.Hour)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if inv.AmountReceivedUTari != 0 {
		t.Errorf("AmountReceivedUTari on creation = %d, want 0", inv.AmountReceivedUTari)
	}

	steps := []struct {
		name                 string
		txID                 string
		amount               uint64
		status               string
		wantTotal            uint64
		wantAlreadyConfirmed bool
	}{
		{"unconfirmed tx does not count", "tx-1", 3000, StatusSeen, 0, false},
		{"same tx confirms", "tx-1", 3000, StatusConfirmed, 3000, false},
		{"same tx confirmed again is not double-counted", "tx-1", 3000, StatusConfirmed, 3000, true},
		{"stale seen for a confirmed tx does not un-count it", "tx-1", 3000, StatusSeen, 3000, true},
		{"stale rejected for a confirmed tx does not un-count it", "tx-1", 3000, StatusRejected, 3000, true},
		{"second tx adds", "tx-2", 2500, StatusConfirmed, 5500, false},
		{"rejected tx does not count", "tx-3", 9999, StatusRejected, 5500, false},
		{"second tx confirmed again", "tx-2", 2500, StatusConfirmed, 5500, true},
	}
	for _, step := range steps {
		total, alreadyConfirmed, err := recordTx(t, s, inv.PaymentID, step.txID, step.amount, step.status)
		if err != nil {
			t.Fatalf("%s: RecordTransactionTx() error = %v", step.name, err)
		}
		if total != step.wantTotal {
			t.Errorf("%s: total = %d, want %d", step.name, total, step.wantTotal)
		}
		if alreadyConfirmed != step.wantAlreadyConfirmed {
			t.Errorf("%s: alreadyConfirmed = %v, want %v", step.name, alreadyConfirmed, step.wantAlreadyConfirmed)
		}
	}

	// Round-trip through the DB: the cached column matches the ledger total.
	got, err := s.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.AmountReceivedUTari != 5500 {
		t.Errorf("GetByID().AmountReceivedUTari = %d, want 5500", got.AmountReceivedUTari)
	}

	var rows int
	if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM invoice_transactions WHERE invoice_id = $1`, inv.ID).Scan(&rows); err != nil {
		t.Fatalf("count ledger rows: %v", err)
	}
	if rows != 3 {
		t.Errorf("ledger rows = %d, want 3 (one per distinct tx_id)", rows)
	}
}

// TestRecordTransactionTx_SameTxIDOnDifferentInvoicesIsIndependent: the ledger key
// is (invoice_id, tx_id), so one invoice's transactions never affect another's total.
func TestRecordTransactionTx_SameTxIDOnDifferentInvoicesIsIndependent(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	a, err := s.Create(ctx, "order-ledger-a", 1000, time.Hour)
	if err != nil {
		t.Fatalf("Create(a) error = %v", err)
	}
	b, err := s.Create(ctx, "order-ledger-b", 1000, time.Hour)
	if err != nil {
		t.Fatalf("Create(b) error = %v", err)
	}

	if total, _, err := recordTx(t, s, a.PaymentID, "tx-1", 700, StatusConfirmed); err != nil || total != 700 {
		t.Errorf("invoice a: total = %d, err = %v, want 700, nil", total, err)
	}
	if total, _, err := recordTx(t, s, b.PaymentID, "tx-1", 400, StatusConfirmed); err != nil || total != 400 {
		t.Errorf("invoice b: total = %d, err = %v, want 400, nil", total, err)
	}
}

// TestRecordTransactionTx_RejectsUnrecordableTransactions: an empty tx_id (nothing
// to deduplicate on) or an amount outside BIGINT range must be refused rather than
// recorded wrongly.
func TestRecordTransactionTx_RejectsUnrecordableTransactions(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	inv, err := s.Create(ctx, "order-ledger-invalid", 1000, time.Hour)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	if _, _, err := recordTx(t, s, inv.PaymentID, "", 1000, StatusConfirmed); !errors.Is(err, ErrInvalidTransaction) {
		t.Errorf("empty tx_id: error = %v, want ErrInvalidTransaction", err)
	}
	if _, _, err := recordTx(t, s, inv.PaymentID, "tx-1", math.MaxInt64+1, StatusConfirmed); !errors.Is(err, ErrInvalidTransaction) {
		t.Errorf("oversized amount: error = %v, want ErrInvalidTransaction", err)
	}

	got, err := s.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.AmountReceivedUTari != 0 {
		t.Errorf("AmountReceivedUTari = %d, want 0", got.AmountReceivedUTari)
	}
}

// TestListNonTerminal covers the reconciliation-after-downtime fix's prerequisite
// (task brief part 1, S2/I7): seeds an invoice for every status value this package
// defines and confirms ListNonTerminal returns exactly the non-terminal ones
// (pending, seen, underpaid), excluding every status in TerminalStatuses (confirmed,
// rejected, expired, cancelled).
func TestListNonTerminal(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	seed := func(orderRef, status string) *Invoice {
		inv, err := s.Create(ctx, orderRef, 100, time.Hour)
		if err != nil {
			t.Fatalf("Create(%s) error = %v", orderRef, err)
		}
		if status != StatusPending {
			if err := s.UpdateStatus(ctx, inv.ID, status, nil); err != nil {
				t.Fatalf("UpdateStatus(%s, %s) error = %v", orderRef, status, err)
			}
		}
		return inv
	}

	pending := seed("order-nonterm-pending", StatusPending)
	seen := seed("order-nonterm-seen", StatusSeen)
	underpaid := seed("order-nonterm-underpaid", StatusUnderpaid)
	confirmed := seed("order-nonterm-confirmed", StatusConfirmed)
	rejected := seed("order-nonterm-rejected", StatusRejected)
	expired := seed("order-nonterm-expired", StatusExpired)
	cancelled := seed("order-nonterm-cancelled", StatusCancelled)

	got, err := s.ListNonTerminal(ctx)
	if err != nil {
		t.Fatalf("ListNonTerminal() error = %v", err)
	}

	gotIDs := map[uuid.UUID]bool{}
	for _, inv := range got {
		gotIDs[inv.ID] = true
	}

	for _, tc := range []struct {
		name   string
		id     uuid.UUID
		wantIn bool
	}{
		{"pending", pending.ID, true},
		{"seen", seen.ID, true},
		{"underpaid", underpaid.ID, true},
		{"confirmed", confirmed.ID, false},
		{"rejected", rejected.ID, false},
		{"expired", expired.ID, false},
		{"cancelled", cancelled.ID, false},
	} {
		if gotIDs[tc.id] != tc.wantIn {
			t.Errorf("%s: present in ListNonTerminal() = %v, want %v", tc.name, gotIDs[tc.id], tc.wantIn)
		}
	}
}

func TestListExpiryCandidates(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	backdate := func(id uuid.UUID) {
		t.Helper()
		if _, err := s.db.Exec(ctx, `UPDATE invoices SET expires_at = now() - interval '1 minute' WHERE id = $1`, id); err != nil {
			t.Fatalf("backdate expires_at: %v", err)
		}
	}
	create := func(orderRef, status string, overdue bool) uuid.UUID {
		t.Helper()
		inv, err := s.Create(ctx, orderRef, 10, time.Hour)
		if err != nil {
			t.Fatalf("Create(%s) error = %v", orderRef, err)
		}
		if status != StatusPending {
			if err := s.UpdateStatus(ctx, inv.ID, status, nil); err != nil {
				t.Fatalf("UpdateStatus(%s): %v", orderRef, err)
			}
		}
		if overdue {
			backdate(inv.ID)
		}
		return inv.ID
	}

	want := map[uuid.UUID]bool{
		create("pending-overdue", StatusPending, true):     true,
		create("seen-overdue", StatusSeen, true):           true,
		create("underpaid-overdue", StatusUnderpaid, true): true,
	}
	create("pending-fresh", StatusPending, false)
	create("confirmed-overdue", StatusConfirmed, true)
	create("expired-overdue", StatusExpired, true)
	create("cancelled-overdue", StatusCancelled, true)

	got, err := s.ListExpiryCandidates(ctx)
	if err != nil {
		t.Fatalf("ListExpiryCandidates() error = %v", err)
	}
	if len(got) != len(want) {
		t.Errorf("ListExpiryCandidates() returned %d invoices, want %d", len(got), len(want))
	}
	for _, id := range got {
		if !want[id] {
			t.Errorf("ListExpiryCandidates() returned unexpected invoice %s", id)
		}
	}
}

func TestLedgerSummaryTx(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()
	inv, err := s.Create(ctx, "order-summary", 1000, time.Hour)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	tx, err := s.Pool().Begin(ctx)
	if err != nil {
		t.Fatalf("Begin() error = %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Postgres timestamps have microsecond precision; truncate so the values
	// read back compare equal on platforms whose clock is finer than that.
	before := inv.ExpiresAt.Add(-time.Minute).Truncate(time.Microsecond)
	after := inv.ExpiresAt.Add(time.Minute).Truncate(time.Microsecond)
	record := func(txID, status string, observedAt time.Time) {
		t.Helper()
		if _, _, err := s.RecordTransactionTx(ctx, tx, inv.ID, txID, 100, status, "wallet", observedAt); err != nil {
			t.Fatalf("RecordTransactionTx(%s) error = %v", txID, err)
		}
	}

	summary, err := s.LedgerSummaryTx(ctx, tx, inv.ID, "missing", inv.ExpiresAt)
	if err != nil {
		t.Fatalf("LedgerSummaryTx() error = %v", err)
	}
	if summary.SeenCount != 0 || summary.OnTimeInFlight || !summary.TxFirstSeenAt.IsZero() {
		t.Errorf("empty ledger summary = %+v, want zero value", summary)
	}

	record("late-seen", StatusSeen, after)
	record("confirmed", StatusConfirmed, before)
	record("rejected", StatusRejected, before)
	summary, err = s.LedgerSummaryTx(ctx, tx, inv.ID, "late-seen", inv.ExpiresAt)
	if err != nil {
		t.Fatalf("LedgerSummaryTx() error = %v", err)
	}
	if summary.SeenCount != 1 || summary.OnTimeInFlight {
		t.Errorf("summary = %+v, want SeenCount 1 and no on-time payment in flight (confirmed and rejected rows are not in flight)", summary)
	}
	if !summary.TxFirstSeenAt.Equal(after) {
		t.Errorf("TxFirstSeenAt = %v, want %v", summary.TxFirstSeenAt, after)
	}

	record("on-time-seen", StatusSeen, before)
	// A later event for the same transaction must not move its first_seen_at.
	record("on-time-seen", StatusSeen, after)
	summary, err = s.LedgerSummaryTx(ctx, tx, inv.ID, "on-time-seen", inv.ExpiresAt)
	if err != nil {
		t.Fatalf("LedgerSummaryTx() error = %v", err)
	}
	if summary.SeenCount != 2 || !summary.OnTimeInFlight {
		t.Errorf("summary = %+v, want SeenCount 2 with an on-time payment in flight", summary)
	}
	if !summary.TxFirstSeenAt.Equal(before) {
		t.Errorf("TxFirstSeenAt = %v, want %v (first_seen_at is set once)", summary.TxFirstSeenAt, before)
	}
}

// No payment to an invoice can have been made before the invoice existed, so a
// date before its created_at (an Ootle output dated from a poll before a restart,
// a block's timestamp) is stored as created_at. That never changes whether the
// payment is on time: a date at or before expires_at stays so, and a later one is
// unchanged, even for an invoice whose expires_at is before its created_at.
func TestRecordTransactionTx_FirstSeenIsNeverBeforeTheInvoice(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()
	inv, err := s.Create(ctx, "order-first-seen-floor", 1000, time.Hour)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	stored, err := s.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	created, expires := stored.CreatedAt, stored.ExpiresAt

	tx, err := s.Pool().Begin(ctx)
	if err != nil {
		t.Fatalf("Begin() error = %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	firstSeen := func(invoiceID uuid.UUID, txID string, observedAt time.Time) time.Time {
		t.Helper()
		if _, _, err := s.RecordTransactionTx(ctx, tx, invoiceID, txID, 100, StatusSeen, "wallet", observedAt); err != nil {
			t.Fatalf("RecordTransactionTx(%s) error = %v", txID, err)
		}
		var at time.Time
		if err := tx.QueryRow(ctx, `SELECT first_seen_at FROM invoice_transactions WHERE invoice_id = $1 AND tx_id = $2`, invoiceID, txID).Scan(&at); err != nil {
			t.Fatalf("read first_seen_at: %v", err)
		}
		return at
	}

	if got := firstSeen(inv.ID, "before", created.Add(-12*time.Minute)); !got.Equal(created) {
		t.Errorf("dated 12 minutes before the invoice: first_seen_at = %v, want created_at %v", got, created)
	}
	later := created.Add(time.Minute).Truncate(time.Microsecond)
	if got := firstSeen(inv.ID, "after", later); !got.Equal(later) {
		t.Errorf("dated after the invoice: first_seen_at = %v, want %v unchanged", got, later)
	}
	if got := firstSeen(inv.ID, "now", time.Time{}); got.Before(created) {
		t.Errorf("dated now: first_seen_at = %v, before created_at %v", got, created)
	}
	summary, err := s.LedgerSummaryTx(ctx, tx, inv.ID, "before", expires)
	if err != nil || !summary.OnTimeInFlight || !summary.TxFirstSeenAt.Equal(created) {
		t.Errorf("summary = %+v, %v; want the clamped payment on time", summary, err)
	}

	// An invoice whose expires_at is before its created_at (only a test or a hand
	// edit makes one): the floor is the earlier of the two, so a payment dated
	// before both stays on time.
	odd, err := s.Create(ctx, "order-first-seen-odd", 1000, time.Hour)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	var oddExpires time.Time
	if err := tx.QueryRow(ctx, `UPDATE invoices SET expires_at = created_at - interval '1 minute' WHERE id = $1 RETURNING expires_at`, odd.ID).Scan(&oddExpires); err != nil {
		t.Fatalf("backdate expires_at: %v", err)
	}
	if got := firstSeen(odd.ID, "early", oddExpires.Add(-time.Hour)); !got.Equal(oddExpires) {
		t.Errorf("dated before both: first_seen_at = %v, want expires_at %v", got, oddExpires)
	}
	between := oddExpires.Add(30 * time.Second).Truncate(time.Microsecond)
	if got := firstSeen(odd.ID, "between", between); !got.Equal(between) {
		t.Errorf("dated after expires_at: first_seen_at = %v, want %v unchanged (late stays late)", got, between)
	}
}

// TestLedgerRowTx: what is recorded for a transaction can be decided from its
// ledger row, read with LedgerRowTx. A transaction the ledger has not seen has no
// row (nil, nil); one it has gives the status and wallet status last recorded for
// it, which a confirmed row keeps whatever is recorded later. A read that fails is
// an error, never taken for a transaction the ledger has not seen.
func TestLedgerRowTx(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()
	inv, err := s.Create(ctx, "order-ledger-row", 5000, time.Hour)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	other, err := s.Create(ctx, "order-ledger-row-other", 5000, time.Hour)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	tx, err := s.Pool().Begin(ctx)
	if err != nil {
		t.Fatalf("Begin() error = %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	row := func(invoiceID uuid.UUID, txID string) *LedgerRow {
		t.Helper()
		got, err := s.LedgerRowTx(ctx, tx, invoiceID, txID)
		if err != nil {
			t.Fatalf("LedgerRowTx(%s) error = %v", txID, err)
		}
		return got
	}

	if got := row(inv.ID, "tx-1"); got != nil {
		t.Errorf("a transaction the ledger has not seen: row = %+v, want nil", *got)
	}
	for _, step := range []struct {
		status, walletStatus string
		want                 LedgerRow
	}{
		{StatusSeen, "wallet says seen", LedgerRow{StatusSeen, "wallet says seen"}},
		{StatusRejected, "wallet says rejected", LedgerRow{StatusRejected, "wallet says rejected"}},
		{StatusConfirmed, "wallet says confirmed", LedgerRow{StatusConfirmed, "wallet says confirmed"}},
		// A confirmed row is never changed (RecordTransactionTx).
		{StatusRejected, "wallet now says rejected", LedgerRow{StatusConfirmed, "wallet says confirmed"}},
	} {
		if _, _, err := s.RecordTransactionTx(ctx, tx, inv.ID, "tx-1", 1000, step.status, step.walletStatus, time.Time{}); err != nil {
			t.Fatalf("RecordTransactionTx(%s, %q) error = %v", step.status, step.walletStatus, err)
		}
		if got := row(inv.ID, "tx-1"); got == nil || *got != step.want {
			t.Errorf("after recording %s (%q): row = %+v, want %+v", step.status, step.walletStatus, got, step.want)
		}
	}
	// The ledger is keyed on invoice and tx_id: another invoice has no row for
	// this invoice's transaction.
	if got := row(other.ID, "tx-1"); got != nil {
		t.Errorf("another invoice's row for tx-1 = %+v, want nil", *got)
	}

	// A read that fails gives an error and no row, here for a transaction the
	// ledger has not seen: in a database transaction a failed statement has
	// aborted, and in one that has ended.
	if _, err := tx.Exec(ctx, `SELECT 1/0`); err == nil {
		t.Fatal("SELECT 1/0 succeeded; it was meant to abort the database transaction")
	}
	if got, err := s.LedgerRowTx(ctx, tx, inv.ID, "tx-2"); err == nil || got != nil {
		t.Errorf("in an aborted database transaction: LedgerRowTx() = %+v, %v; want no row and an error", got, err)
	}
	_ = tx.Rollback(ctx)
	if got, err := s.LedgerRowTx(ctx, tx, inv.ID, "tx-2"); err == nil || got != nil {
		t.Errorf("in an ended database transaction: LedgerRowTx() = %+v, %v; want no row and an error", got, err)
	}
}

func TestCreateOrGet(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	first, created, err := s.CreateOrGet(ctx, "order-cog", 1000, time.Hour)
	if err != nil || !created {
		t.Fatalf("first CreateOrGet() = created %v, err %v; want created, nil", created, err)
	}

	again, created, err := s.CreateOrGet(ctx, "order-cog", 1000, time.Hour)
	if err != nil || created {
		t.Fatalf("repeat CreateOrGet() = created %v, err %v; want not created, nil", created, err)
	}
	if again.ID != first.ID {
		t.Errorf("repeat CreateOrGet() returned %s, want the existing %s", again.ID, first.ID)
	}

	// A conflict returns the open invoice it conflicts with.
	conflicting, created, err := s.CreateOrGet(ctx, "order-cog", 999, time.Hour)
	if !errors.Is(err, ErrOrderRefConflict) {
		t.Errorf("CreateOrGet() with a different amount: error = %v, want ErrOrderRefConflict", err)
	}
	if conflicting == nil || conflicting.ID != first.ID || created {
		t.Errorf("CreateOrGet() with a different amount = %+v, created %v; want the existing invoice %s, not created", conflicting, created, first.ID)
	}

	// A pending invoice past its expires_at is not closed yet: the expiry sweep
	// waits for a wallet check, and a payment made on time may still confirm it.
	// It is a conflict whatever is asked for, so the order is not billed twice and
	// its address is not handed out again.
	if _, err := s.db.Exec(ctx, `UPDATE invoices SET expires_at = now() - interval '1 minute' WHERE id = $1`, first.ID); err != nil {
		t.Fatalf("backdate expires_at: %v", err)
	}
	for _, amount := range []uint64{1000, 999} {
		held, created, err := s.CreateOrGet(ctx, "order-cog", amount, time.Hour)
		if !errors.Is(err, ErrOrderRefOverdue) || !errors.Is(err, ErrOrderRefConflict) {
			t.Errorf("CreateOrGet(%d) over an overdue pending invoice: error = %v, want ErrOrderRefOverdue (an ErrOrderRefConflict)", amount, err)
		}
		if held == nil || held.ID != first.ID || created {
			t.Errorf("CreateOrGet(%d) over an overdue pending invoice = %+v, created %v; want the overdue invoice %s, not created", amount, held, created, first.ID)
		}
	}

	// Once it is expired, the order can be billed again.
	if err := s.UpdateStatus(ctx, first.ID, StatusExpired, nil); err != nil {
		t.Fatalf("UpdateStatus() error = %v", err)
	}
	fresh, created, err := s.CreateOrGet(ctx, "order-cog", 999, time.Hour)
	if err != nil || !created || fresh.ID == first.ID {
		t.Fatalf("CreateOrGet() after the invoice expired = %+v, created %v, err %v; want a new invoice", fresh, created, err)
	}
}

// An overdue invoice that has a payment in flight is still alive (it may be within
// its settlement grace period) and must be reused, not replaced.
func TestCreateOrGet_OverdueSeenInvoiceIsReused(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	inv, err := s.Create(ctx, "order-cog-seen", 1000, time.Hour)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if err := s.UpdateStatus(ctx, inv.ID, StatusSeen, nil); err != nil {
		t.Fatalf("UpdateStatus() error = %v", err)
	}
	if _, err := s.db.Exec(ctx, `UPDATE invoices SET expires_at = now() - interval '1 minute' WHERE id = $1`, inv.ID); err != nil {
		t.Fatalf("backdate expires_at: %v", err)
	}

	got, created, err := s.CreateOrGet(ctx, "order-cog-seen", 1000, time.Hour)
	if err != nil || created {
		t.Fatalf("CreateOrGet() = created %v, err %v; want not created, nil", created, err)
	}
	if got.ID != inv.ID {
		t.Errorf("CreateOrGet() returned %s, want %s", got.ID, inv.ID)
	}
}

// Concurrent requests for the same order must end up with exactly one invoice.
func TestCreateOrGet_ConcurrentRequestsCreateOneInvoice(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	const n = 8
	ids := make(chan uuid.UUID, n)
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		go func() {
			inv, _, err := s.CreateOrGet(ctx, "order-cog-race", 1000, time.Hour)
			if err != nil {
				errs <- err
				return
			}
			ids <- inv.ID
		}()
	}
	seen := map[uuid.UUID]bool{}
	for i := 0; i < n; i++ {
		select {
		case err := <-errs:
			t.Fatalf("CreateOrGet() error = %v", err)
		case id := <-ids:
			seen[id] = true
		}
	}
	if len(seen) != 1 {
		t.Errorf("concurrent CreateOrGet() produced %d distinct invoices, want 1", len(seen))
	}
	var rows int
	if err := s.db.QueryRow(ctx, `SELECT count(*) FROM invoices WHERE order_ref = 'order-cog-race'`).Scan(&rows); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	if rows != 1 {
		t.Errorf("invoice rows for the order = %d, want 1", rows)
	}
}

func TestCreateOrGetOn_Chains(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	if s.HasChain(ChainOotle) {
		t.Fatal("HasChain(ootle) = true before a resolver is set")
	}
	if _, _, err := s.CreateOrGetOn(ctx, ChainOotle, "order-ootle", 1000, time.Hour); !errors.Is(err, ErrChainUnavailable) {
		t.Fatalf("CreateOrGetOn(ootle) without a resolver: error = %v, want ErrChainUnavailable", err)
	}

	s.WithChainResolver(ChainOotle, func(paymentID string) (string, error) { return "otl-" + paymentID, nil })
	if !s.HasChain(ChainOotle) || !s.HasChain(ChainL1) {
		t.Fatal("HasChain() = false for a configured chain")
	}

	inv, created, err := s.CreateOrGetOn(ctx, ChainOotle, "order-ootle", 1000, time.Hour)
	if err != nil || !created {
		t.Fatalf("CreateOrGetOn(ootle) = created %t, error %v", created, err)
	}
	if inv.Chain != ChainOotle || inv.Address != "otl-"+inv.PaymentID {
		t.Errorf("Chain = %q, Address = %q", inv.Chain, inv.Address)
	}
	got, err := s.GetByID(ctx, inv.ID)
	if err != nil || got.Chain != ChainOotle {
		t.Errorf("stored Chain = %q (error %v), want ootle", got.Chain, err)
	}

	// Same order, same chain and amount: the same invoice.
	again, created, err := s.CreateOrGetOn(ctx, ChainOotle, "order-ootle", 1000, time.Hour)
	if err != nil || created || again.ID != inv.ID {
		t.Errorf("retry = id %v, created %t, error %v; want the first invoice", again, created, err)
	}
	// Same order on the other chain: a conflict while the first is open.
	if _, _, err := s.CreateOrGetOn(ctx, ChainL1, "order-ootle", 1000, time.Hour); !errors.Is(err, ErrOrderRefConflict) {
		t.Errorf("same order on l1: error = %v, want ErrOrderRefConflict", err)
	}

	// CreateOrGet and Create are layer 1.
	l1, _, err := s.CreateOrGet(ctx, "order-l1", 1000, time.Hour)
	if err != nil || l1.Chain != ChainL1 {
		t.Errorf("CreateOrGet() chain = %q, error %v; want l1", l1.Chain, err)
	}

	// The database refuses a chain it does not know.
	if _, err := s.Pool().Exec(ctx, `UPDATE invoices SET chain = 'bitcoin' WHERE id = $1`, l1.ID); err == nil {
		t.Error("an unknown chain value was accepted by the database")
	}
}

// With Ootle switched off (no resolver for it) while an Ootle invoice is open, a
// request for that invoice's order is answered from the database like any other:
// the same request gets the invoice back, a different one a conflict carrying it,
// and an overdue one ErrOrderRefOverdue. ErrChainUnavailable is only for a request
// that would need a new invoice on the chain, so a store that lost the first
// response can still find its invoice by sending the request it sent.
func TestCreateOrGetOn_ChainOffStillAnswersFromTheOpenInvoice(t *testing.T) {
	on := setupStore(t, nil)
	ctx := context.Background()
	on.WithChainResolver(ChainOotle, func(paymentID string) (string, error) { return "otl-" + paymentID, nil })
	open, _, err := on.CreateOrGetOn(ctx, ChainOotle, "order-ootle-off", 1000, time.Hour)
	if err != nil {
		t.Fatalf("CreateOrGetOn(ootle) error = %v", err)
	}
	l1, _, err := on.CreateOrGetOn(ctx, ChainL1, "order-l1-open", 1000, time.Hour)
	if err != nil {
		t.Fatalf("CreateOrGetOn(l1) error = %v", err)
	}
	off := NewStore(on.Pool(), func(paymentID string) (string, error) { return "fake-address-for-" + paymentID, nil })

	got, created, err := off.CreateOrGetOn(ctx, ChainOotle, "order-ootle-off", 1000, time.Hour)
	if err != nil || created || got == nil || got.ID != open.ID {
		t.Errorf("same request with Ootle off = %v, created %t, error %v; want the open invoice", got, created, err)
	}
	got, created, err = off.CreateOrGetOn(ctx, ChainOotle, "order-ootle-off", 2000, time.Hour)
	if !errors.Is(err, ErrOrderRefConflict) || errors.Is(err, ErrOrderRefOverdue) || created || got == nil || got.ID != open.ID {
		t.Errorf("different amount with Ootle off = %v, created %t, error %v; want ErrOrderRefConflict with the open invoice", got, created, err)
	}
	got, created, err = off.CreateOrGetOn(ctx, ChainOotle, "order-l1-open", 1000, time.Hour)
	if !errors.Is(err, ErrOrderRefConflict) || created || got == nil || got.ID != l1.ID {
		t.Errorf("ootle request for an order with an open l1 invoice = %v, created %t, error %v; want ErrOrderRefConflict with that invoice", got, created, err)
	}
	if _, err := on.Pool().Exec(ctx, `UPDATE invoices SET expires_at = now() - interval '1 minute' WHERE id = $1`, open.ID); err != nil {
		t.Fatalf("backdate expires_at: %v", err)
	}
	got, created, err = off.CreateOrGetOn(ctx, ChainOotle, "order-ootle-off", 1000, time.Hour)
	if !errors.Is(err, ErrOrderRefOverdue) || created || got == nil || got.ID != open.ID {
		t.Errorf("overdue invoice with Ootle off = %v, created %t, error %v; want ErrOrderRefOverdue with the open invoice", got, created, err)
	}
	if _, _, err := off.CreateOrGetOn(ctx, ChainOotle, "order-ootle-new", 1000, time.Hour); !errors.Is(err, ErrChainUnavailable) {
		t.Errorf("new order with Ootle off: error = %v, want ErrChainUnavailable", err)
	}
	var rows int
	if err := on.Pool().QueryRow(ctx, `SELECT count(*) FROM invoices`).Scan(&rows); err != nil || rows != 2 {
		t.Errorf("invoice rows = %d (%v), want 2: nothing created", rows, err)
	}
}

// countingResolver is a resolveAddress that counts its calls and runs before (if
// set) first, so a test can act while the wallet call is in progress.
type countingResolver struct {
	calls  int
	before func(call int)
}

func (r *countingResolver) resolve(paymentID string) (string, error) {
	r.calls++
	if r.before != nil {
		r.before(r.calls)
	}
	return "fake-address-for-" + paymentID, nil
}

// A retry for an order that already has an open invoice, and a request that
// conflicts with it, are answered from the database without asking the wallet.
func TestCreateOrGetSnapshot_ExistingInvoiceNeedsNoWalletCall(t *testing.T) {
	resolver := &countingResolver{}
	s := setupStore(t, resolver.resolve)
	ctx := context.Background()

	first, created, err := s.CreateOrGetSnapshot(ctx, ChainL1, "order-no-wallet", 1000, time.Hour)
	if err != nil || !created {
		t.Fatalf("first CreateOrGetSnapshot() = created %v, err %v; want created, nil", created, err)
	}
	if first.AmountSeenUTari != 0 {
		t.Errorf("new invoice AmountSeenUTari = %d, want 0", first.AmountSeenUTari)
	}
	if resolver.calls != 1 {
		t.Fatalf("wallet calls after creating = %d, want 1", resolver.calls)
	}

	again, created, err := s.CreateOrGetSnapshot(ctx, ChainL1, "order-no-wallet", 1000, time.Hour)
	if err != nil || created || again.Invoice.ID != first.Invoice.ID {
		t.Errorf("retry = %+v, created %v, err %v; want the first invoice", again, created, err)
	}
	conflict, created, err := s.CreateOrGetSnapshot(ctx, ChainL1, "order-no-wallet", 2000, time.Hour)
	if !errors.Is(err, ErrOrderRefConflict) || created || conflict == nil || conflict.Invoice.ID != first.Invoice.ID {
		t.Errorf("different amount = %+v, created %v, err %v; want ErrOrderRefConflict with the first invoice", conflict, created, err)
	}
	if resolver.calls != 1 {
		t.Errorf("wallet calls after a retry and a conflict = %d, want still 1", resolver.calls)
	}
}

// The wallet call that resolves a new invoice's address runs with no database
// connection checked out and without the order's advisory lock, so a slow wallet
// can neither exhaust the pool nor block anyone else.
func TestCreateOrGetSnapshot_WalletCallHoldsNoConnectionOrLock(t *testing.T) {
	const orderRef = "order-wallet-outside-tx"
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var s *Store
	resolver := &countingResolver{before: func(int) {
		if n := s.Pool().Stat().AcquiredConns(); n != 0 {
			t.Errorf("database connections checked out during the wallet call = %d, want 0", n)
		}
		tx, err := s.Pool().Begin(ctx)
		if err != nil {
			t.Errorf("Begin() error = %v", err)
			return
		}
		defer func() { _ = tx.Rollback(ctx) }()
		var locked bool
		if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))`, orderRef).Scan(&locked); err != nil {
			t.Errorf("try advisory lock: %v", err)
			return
		}
		if !locked {
			t.Error("the order's advisory lock is held during the wallet call")
		}
	}}
	s = setupStore(t, resolver.resolve)

	if _, created, err := s.CreateOrGetSnapshot(ctx, ChainL1, orderRef, 1000, time.Hour); err != nil || !created {
		t.Fatalf("CreateOrGetSnapshot() = created %v, err %v; want created, nil", created, err)
	}
	if resolver.calls != 1 {
		t.Errorf("wallet calls = %d, want 1", resolver.calls)
	}
}

// When another request creates the order's invoice while this one is waiting for
// the wallet, this one returns that invoice (or conflicts with it) instead of
// creating a second one.
func TestCreateOrGetSnapshot_InvoiceCreatedDuringWalletCallWins(t *testing.T) {
	for _, tc := range []struct {
		name         string
		otherAmount  uint64
		wantConflict bool
	}{
		{"same amount", 1000, false},
		{"different amount", 2000, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const orderRef = "order-race-during-wallet-call"
			// Bounded so that a regression that holds the lock during the
			// wallet call fails here instead of hanging.
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			var (
				s     *Store
				other *Snapshot
			)
			resolver := &countingResolver{before: func(call int) {
				if call != 1 {
					return
				}
				var err error
				other, _, err = s.CreateOrGetSnapshot(ctx, ChainL1, orderRef, tc.otherAmount, time.Hour)
				if err != nil {
					t.Errorf("concurrent CreateOrGetSnapshot() error = %v", err)
				}
			}}
			s = setupStore(t, resolver.resolve)

			got, created, err := s.CreateOrGetSnapshot(ctx, ChainL1, orderRef, 1000, time.Hour)
			if other == nil {
				t.Fatal("the concurrent request created no invoice")
			}
			if created {
				t.Error("created = true, want false: the concurrent request's invoice must win")
			}
			if gotConflict := errors.Is(err, ErrOrderRefConflict); gotConflict != tc.wantConflict || (!gotConflict && err != nil) {
				t.Errorf("error = %v, want conflict %v", err, tc.wantConflict)
			}
			if got == nil || got.Invoice.ID != other.Invoice.ID {
				t.Errorf("returned %+v, want the concurrent request's invoice %s", got, other.Invoice.ID)
			}

			var rows int
			if err := s.db.QueryRow(ctx, `SELECT count(*) FROM invoices WHERE order_ref = $1`, orderRef).Scan(&rows); err != nil {
				t.Fatalf("count rows: %v", err)
			}
			if rows != 1 {
				t.Errorf("invoice rows for the order = %d, want 1", rows)
			}
		})
	}
}

// AmountSeenUTari is the sum of the invoice's ledger rows still "seen": not
// confirmed ones, not rejected ones, and not another invoice's.
func TestGetSnapshot_AmountSeen(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	if _, err := s.GetSnapshot(ctx, uuid.New()); !errors.Is(err, ErrNotFound) {
		t.Errorf("GetSnapshot(unknown id) error = %v, want ErrNotFound", err)
	}

	inv, err := s.Create(ctx, "order-seen-total", 1000, time.Hour)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	other, err := s.Create(ctx, "order-seen-other", 1000, time.Hour)
	if err != nil {
		t.Fatalf("Create(other) error = %v", err)
	}

	check := func(step string, wantSeen, wantReceived uint64) {
		t.Helper()
		snap, err := s.GetSnapshot(ctx, inv.ID)
		if err != nil {
			t.Fatalf("%s: GetSnapshot() error = %v", step, err)
		}
		if snap.Invoice.ID != inv.ID || snap.Invoice.OrderRef != "order-seen-total" {
			t.Errorf("%s: GetSnapshot() returned invoice %s (%s)", step, snap.Invoice.ID, snap.Invoice.OrderRef)
		}
		if snap.AmountSeenUTari != wantSeen || snap.Invoice.AmountReceivedUTari != wantReceived {
			t.Errorf("%s: seen %d, received %d; want seen %d, received %d", step, snap.AmountSeenUTari, snap.Invoice.AmountReceivedUTari, wantSeen, wantReceived)
		}
	}

	check("no payments", 0, 0)
	for _, r := range []struct {
		paymentID, txID, status string
		amount                  uint64
	}{
		{inv.PaymentID, "tx-seen-1", StatusSeen, 300},
		{inv.PaymentID, "tx-seen-2", StatusSeen, 200},
		{inv.PaymentID, "tx-confirmed", StatusConfirmed, 100},
		{inv.PaymentID, "tx-rejected", StatusRejected, 50},
		{other.PaymentID, "tx-other", StatusSeen, 7000},
	} {
		if _, _, err := recordTx(t, s, r.paymentID, r.txID, r.amount, r.status); err != nil {
			t.Fatalf("record %s: %v", r.txID, err)
		}
	}
	check("two seen, one confirmed, one rejected", 500, 100)

	// The same total is reported when the open invoice is returned for a retry
	// and when it is returned with a conflict.
	retry, _, err := s.CreateOrGetSnapshot(ctx, ChainL1, "order-seen-total", 1000, time.Hour)
	if err != nil || retry.AmountSeenUTari != 500 {
		t.Errorf("retry: snapshot %+v, err %v; want AmountSeenUTari 500", retry, err)
	}
	conflict, _, err := s.CreateOrGetSnapshot(ctx, ChainL1, "order-seen-total", 1, time.Hour)
	if !errors.Is(err, ErrOrderRefConflict) || conflict == nil || conflict.AmountSeenUTari != 500 {
		t.Errorf("conflict: snapshot %+v, err %v; want ErrOrderRefConflict with AmountSeenUTari 500", conflict, err)
	}

	// A payment that confirms moves from the seen total to the received total.
	if _, _, err := recordTx(t, s, inv.PaymentID, "tx-seen-1", 300, StatusConfirmed); err != nil {
		t.Fatalf("confirm tx-seen-1: %v", err)
	}
	check("one seen payment confirmed", 200, 400)
	// A payment the wallet rejects drops out of the seen total.
	if _, _, err := recordTx(t, s, inv.PaymentID, "tx-seen-2", 200, StatusRejected); err != nil {
		t.Fatalf("reject tx-seen-2: %v", err)
	}
	check("the other seen payment rejected", 0, 400)
}

// closedAt reads an invoice's closed_at; nil while it is NULL.
func closedAt(t *testing.T, s *Store, id uuid.UUID) *time.Time {
	t.Helper()
	var at *time.Time
	if err := s.db.QueryRow(context.Background(), `SELECT closed_at FROM invoices WHERE id = $1`, id).Scan(&at); err != nil {
		t.Fatalf("read closed_at: %v", err)
	}
	return at
}

// An invoice records when it closed: the first time it reaches a terminal status,
// kept after that, and NULL while it is open.
func TestUpdateStatus_RecordsWhenTheInvoiceClosed(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()
	inv, err := s.Create(ctx, "order-closed-at", 1000, time.Hour)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if at := closedAt(t, s, inv.ID); at != nil {
		t.Errorf("a new invoice has closed_at %v, want NULL", *at)
	}
	if err := s.UpdateStatus(ctx, inv.ID, StatusSeen, nil); err != nil {
		t.Fatalf("UpdateStatus(seen) error = %v", err)
	}
	if at := closedAt(t, s, inv.ID); at != nil {
		t.Errorf("a seen invoice has closed_at %v, want NULL", *at)
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if err := s.UpdateStatusTx(ctx, tx, inv.ID, StatusExpired, nil); err != nil {
		t.Fatalf("UpdateStatusTx(expired) error = %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if at := closedAt(t, s, inv.ID); at == nil {
		t.Fatal("an expired invoice has no closed_at")
	}

	// A later write of a terminal status keeps the first close time.
	if _, err := s.db.Exec(ctx, `UPDATE invoices SET closed_at = now() - interval '2 days' WHERE id = $1`, inv.ID); err != nil {
		t.Fatalf("backdate closed_at: %v", err)
	}
	first := closedAt(t, s, inv.ID)
	if err := s.UpdateStatus(ctx, inv.ID, StatusExpired, nil); err != nil {
		t.Fatalf("UpdateStatus(expired again) error = %v", err)
	}
	if at := closedAt(t, s, inv.ID); at == nil || !at.Equal(*first) {
		t.Errorf("closed_at after a second terminal write = %v, want the first close, %v", at, *first)
	}

	// The column follows the status if an invoice were ever reopened.
	if err := s.UpdateStatus(ctx, inv.ID, StatusPending, nil); err != nil {
		t.Fatalf("UpdateStatus(pending) error = %v", err)
	}
	if at := closedAt(t, s, inv.ID); at != nil {
		t.Errorf("a reopened invoice has closed_at %v, want NULL", *at)
	}
}

// The look-back lists closed invoices whose close or deadline, whichever is later,
// falls in the window. An invoice held open long past its deadline and closed just
// now is in it; one that closed and expired before the window is not; one cancelled
// before the window but still payable until a deadline inside it is in it; and one
// closed before closed_at was recorded goes by its deadline, as before.
func TestListClosedPaymentIDsSince_KeysOnTheLaterOfDeadlineAndClose(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()
	now := time.Now()
	since := now.Add(-24 * time.Hour)
	at := func(d time.Duration) *time.Time {
		x := now.Add(d)
		return &x
	}
	invoices := map[string]*Invoice{}
	mk := func(name, chain, status string, expiresAt time.Time, closed *time.Time) {
		t.Helper()
		inv, err := s.Create(ctx, "order-"+name, 1000, time.Hour)
		if err != nil {
			t.Fatalf("Create(%s) error = %v", name, err)
		}
		if _, err := s.db.Exec(ctx, `UPDATE invoices SET chain = $2, status = $3, expires_at = $4, closed_at = $5 WHERE id = $1`, inv.ID, chain, status, expiresAt, closed); err != nil {
			t.Fatalf("set up %s: %v", name, err)
		}
		invoices[name] = inv
	}
	// Hours apart, so neither clock skew nor the test's own run time matters.
	mk("held-then-expired", ChainL1, StatusExpired, now.Add(-25*time.Hour), at(-time.Minute))
	mk("expired-long-ago", ChainL1, StatusExpired, now.Add(-26*time.Hour), at(-25*time.Hour))
	mk("cancelled-early", ChainL1, StatusCancelled, now.Add(-20*time.Hour), at(-26*time.Hour))
	mk("closed-before-closed-at", ChainL1, StatusConfirmed, now.Add(-2*time.Hour), nil)
	mk("closed-before-closed-at-long-ago", ChainL1, StatusExpired, now.Add(-30*time.Hour), nil)
	mk("still-open", ChainL1, StatusPending, now.Add(-25*time.Hour), nil)
	mk("other-chain", ChainOotle, StatusExpired, now.Add(-25*time.Hour), at(-time.Minute))

	got, err := s.ListClosedPaymentIDsSince(ctx, ChainL1, since)
	if err != nil {
		t.Fatalf("ListClosedPaymentIDsSince() error = %v", err)
	}
	// Oldest first, by the later of the two times.
	want := []string{invoices["cancelled-early"].PaymentID, invoices["closed-before-closed-at"].PaymentID, invoices["held-then-expired"].PaymentID}
	if len(got) != len(want) {
		t.Fatalf("ListClosedPaymentIDsSince() = %v, want %v (cancelled-early, closed-before-closed-at, held-then-expired)", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("ListClosedPaymentIDsSince() = %v, want %v (cancelled-early, closed-before-closed-at, held-then-expired)", got, want)
		}
	}
}

// The start of the last counted Ootle poll is kept across restarts: none until one
// is stored, then the latest stored, never an earlier one.
func TestLastCountedOotlePoll(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()
	if got, err := s.LastCountedOotlePoll(ctx); err != nil || !got.IsZero() {
		t.Fatalf("LastCountedOotlePoll() before any is stored = %v, %v; want the zero time", got, err)
	}
	t0 := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	for _, at := range []time.Time{t0, t0.Add(time.Minute), t0.Add(30 * time.Second)} {
		if err := s.SetLastCountedOotlePoll(ctx, at); err != nil {
			t.Fatalf("SetLastCountedOotlePoll(%v) error = %v", at, err)
		}
	}
	// The last value stored wins, even an earlier one: a counted poll after the
	// clock was set back replaces a start the wrong clock put in the future.
	if got, err := s.LastCountedOotlePoll(ctx); err != nil || !got.Equal(t0.Add(30*time.Second)) {
		t.Errorf("LastCountedOotlePoll() = %v, %v; want %v (the last stored)", got, err, t0.Add(30*time.Second))
	}
}

// OldestOpenCreatedAt is the creation of the oldest invoice on the chain that is
// still open; closed invoices and other chains do not count.
func TestOldestOpenCreatedAt(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()
	s.WithChainResolver(ChainOotle, func(paymentID string) (string, error) { return "otl-address-for-" + paymentID, nil })
	if got, err := s.OldestOpenCreatedAt(ctx, ChainOotle); err != nil || !got.IsZero() {
		t.Fatalf("OldestOpenCreatedAt() with no invoice = %v, %v; want the zero time", got, err)
	}
	created := map[string]time.Duration{"closed": -3 * time.Hour, "l1": -2 * time.Hour, "oldest": -20 * time.Minute, "newer": -10 * time.Minute}
	want := time.Time{}
	for name, age := range created {
		chain := ChainOotle
		if name == "l1" {
			chain = ChainL1
		}
		inv, _, err := s.CreateOrGetOn(ctx, chain, "order-oldest-"+name, 1000, time.Hour)
		if err != nil {
			t.Fatalf("CreateOrGetOn(%s) error = %v", name, err)
		}
		var at time.Time
		if err := s.Pool().QueryRow(ctx, `UPDATE invoices SET created_at = now() + $2::interval WHERE id = $1 RETURNING created_at`, inv.ID, age.String()).Scan(&at); err != nil {
			t.Fatalf("backdate %s: %v", name, err)
		}
		if name == "closed" {
			if err := s.UpdateStatus(ctx, inv.ID, StatusExpired, nil); err != nil {
				t.Fatalf("close %s: %v", name, err)
			}
		}
		if name == "oldest" {
			want = at
		}
	}
	if got, err := s.OldestOpenCreatedAt(ctx, ChainOotle); err != nil || !got.Equal(want) {
		t.Errorf("OldestOpenCreatedAt() = %v, %v; want %v", got, err, want)
	}
}

// An Ootle invoice records the resource it is paid in, so a later run configured
// with another resource can tell; a layer-1 invoice records none, and neither does
// an Ootle invoice created before the resource was recorded (NULL reads as "").
func TestCreateOrGetOn_RecordsTheOotleResource(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()
	const resource = "resource_abababababababababababababababababababababababababababababababab"
	s.WithChainResolver(ChainOotle, func(paymentID string) (string, error) { return "otl-address-for-" + paymentID, nil }).WithOotleResource(resource)

	ootleInv, _, err := s.CreateOrGetOn(ctx, ChainOotle, "order-resource-ootle", 1000, time.Hour)
	if err != nil {
		t.Fatalf("CreateOrGetOn(ootle) error = %v", err)
	}
	l1Inv, _, err := s.CreateOrGetOn(ctx, ChainL1, "order-resource-l1", 1000, time.Hour)
	if err != nil {
		t.Fatalf("CreateOrGetOn(l1) error = %v", err)
	}
	if ootleInv.OotleResource != resource || l1Inv.OotleResource != "" {
		t.Errorf("created: ootle resource %q, l1 resource %q; want %q and none", ootleInv.OotleResource, l1Inv.OotleResource, resource)
	}
	open, err := s.ListNonTerminal(ctx)
	if err != nil {
		t.Fatalf("ListNonTerminal() error = %v", err)
	}
	for _, inv := range open {
		want := ""
		if inv.ID == ootleInv.ID {
			want = resource
		}
		if inv.OotleResource != want {
			t.Errorf("read back invoice %s (%s): resource %q, want %q", inv.ID, inv.Chain, inv.OotleResource, want)
		}
	}

	if _, err := s.db.Exec(ctx, `UPDATE invoices SET ootle_resource_address = NULL WHERE id = $1`, ootleInv.ID); err != nil {
		t.Fatalf("clear the resource: %v", err)
	}
	if got, err := s.GetByID(ctx, ootleInv.ID); err != nil || got.OotleResource != "" {
		t.Errorf("Ootle invoice from before the resource was recorded: resource %q, err %v; want none", got.OotleResource, err)
	}
}
