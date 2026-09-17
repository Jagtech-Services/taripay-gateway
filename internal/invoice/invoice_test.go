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
	if _, err := pool.Exec(ctx, `DROP TABLE IF EXISTS schema_migrations, invoice_transactions, webhook_deliveries, invoices CASCADE`); err != nil {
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

	if _, _, err := s.CreateOrGet(ctx, "order-cog", 999, time.Hour); !errors.Is(err, ErrOrderRefConflict) {
		t.Errorf("CreateOrGet() with a different amount: error = %v, want ErrOrderRefConflict", err)
	}

	// A pending invoice past its expires_at is about to be swept: it must not
	// be handed back, and a different amount is then not a conflict either.
	if _, err := s.db.Exec(ctx, `UPDATE invoices SET expires_at = now() - interval '1 minute' WHERE id = $1`, first.ID); err != nil {
		t.Fatalf("backdate expires_at: %v", err)
	}
	fresh, created, err := s.CreateOrGet(ctx, "order-cog", 999, time.Hour)
	if err != nil || !created {
		t.Fatalf("CreateOrGet() over an overdue pending invoice = created %v, err %v; want created, nil", created, err)
	}
	if fresh.ID == first.ID {
		t.Error("CreateOrGet() returned the overdue pending invoice, want a new one")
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

// ---- Ootle L2 support tests (task brief "Ootle L2 stablecoin/native-resource
// payment support in taripay-gateway") ----

// TestCreateOotle_InsertsRowWithInstantiatedComponent covers CreateOotle's happy path
// and the new columns' round-trip through the DB (task brief section 6: "new column
// scan round-trip"): Chain/OotleComponentAddress/OotleResourceAddress/
// OotleTrapdoorFlagged must all come back exactly as inserted via GetByID (which goes
// through the same shared scanInvoice/invoiceColumns every other Store method uses).
func TestCreateOotle_InsertsRowWithInstantiatedComponent(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	wantComponent := "component_deadbeef00000000000000000000000000000000000000000000000000000000"
	wantResource := "resource_0102030000000000000000000000000000000000000000000000000000000000"
	var gotPaymentID, gotResourceAddress string
	var gotAmount uint64
	instantiate := func(ctx context.Context, paymentID string, resourceAddress string, expectedAmount uint64) (string, error) {
		gotPaymentID = paymentID
		gotResourceAddress = resourceAddress
		gotAmount = expectedAmount
		return wantComponent, nil
	}

	inv, err := s.CreateOotle(ctx, "order-ootle-1", wantResource, 750_000, 30*time.Minute, instantiate)
	if err != nil {
		t.Fatalf("CreateOotle() error = %v", err)
	}

	if gotPaymentID != inv.PaymentID {
		t.Errorf("instantiate called with paymentID = %q, want %q", gotPaymentID, inv.PaymentID)
	}
	if gotResourceAddress != wantResource {
		t.Errorf("instantiate called with resourceAddress = %q, want %q", gotResourceAddress, wantResource)
	}
	if gotAmount != 750_000 {
		t.Errorf("instantiate called with expectedAmount = %d, want 750000", gotAmount)
	}

	if inv.Chain != ChainOotle {
		t.Errorf("Chain = %q, want %q", inv.Chain, ChainOotle)
	}
	if inv.OotleComponentAddress == nil || *inv.OotleComponentAddress != wantComponent {
		t.Errorf("OotleComponentAddress = %v, want %q", inv.OotleComponentAddress, wantComponent)
	}
	if inv.OotleResourceAddress == nil || *inv.OotleResourceAddress != wantResource {
		t.Errorf("OotleResourceAddress = %v, want %q", inv.OotleResourceAddress, wantResource)
	}
	if inv.OotleTrapdoorFlagged {
		t.Errorf("OotleTrapdoorFlagged = true on creation, want false")
	}
	if inv.Status != StatusPending {
		t.Errorf("Status = %q, want %q", inv.Status, StatusPending)
	}

	// Round-trip through the DB via GetByID confirms the new columns were
	// actually persisted (not just returned in-memory from CreateOotle itself).
	got, err := s.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Chain != ChainOotle {
		t.Errorf("GetByID().Chain = %q, want %q", got.Chain, ChainOotle)
	}
	if got.OotleComponentAddress == nil || *got.OotleComponentAddress != wantComponent {
		t.Errorf("GetByID().OotleComponentAddress = %v, want %q", got.OotleComponentAddress, wantComponent)
	}
	if got.OotleResourceAddress == nil || *got.OotleResourceAddress != wantResource {
		t.Errorf("GetByID().OotleResourceAddress = %v, want %q", got.OotleResourceAddress, wantResource)
	}
	if got.OotleTrapdoorFlagged {
		t.Errorf("GetByID().OotleTrapdoorFlagged = true, want false")
	}
}

// TestCreateOotle_InstantiationFailureInsertsNoRow mirrors
// TestCreate_WalletResolutionFailureInsertsNoRow's L1 precedent: if the injected
// instantiate func fails, no row is inserted at all — no orphan Ootle invoices with
// no on-chain component.
func TestCreateOotle_InstantiationFailureInsertsNoRow(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	wantErr := errors.New("ootlepay: indexer unreachable")
	instantiate := func(ctx context.Context, paymentID string, resourceAddress string, expectedAmount uint64) (string, error) {
		return "", wantErr
	}

	_, err := s.CreateOotle(ctx, "order-ootle-fail", "resource_00", 1000, time.Minute, instantiate)
	if err == nil {
		t.Fatal("CreateOotle() error = nil, want an error when instantiation fails")
	}
	if !errors.Is(err, wantErr) {
		t.Errorf("CreateOotle() error = %v, want it to wrap %v", err, wantErr)
	}

	var count int
	if err := s.db.QueryRow(ctx, `SELECT count(*) FROM invoices WHERE order_ref = $1`, "order-ootle-fail").Scan(&count); err != nil {
		t.Fatalf("count query: %v", err)
	}
	if count != 0 {
		t.Errorf("invoices with order_ref=order-ootle-fail = %d, want 0 (no orphan row on instantiation failure)", count)
	}
}

// TestCreateOotle_IdempotentWhileNonTerminal mirrors
// TestCreate_IdempotentWhileNonTerminal's L1 precedent for CreateOotle: two calls with
// the same order_ref while the first invoice is still non-terminal must return the
// SAME invoice, without calling instantiate a second time (no second on-chain
// component minted for the same order).
func TestCreateOotle_IdempotentWhileNonTerminal(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	calls := 0
	instantiate := func(ctx context.Context, paymentID string, resourceAddress string, expectedAmount uint64) (string, error) {
		calls++
		return "component_" + paymentID, nil
	}

	first, err := s.CreateOotle(ctx, "order-ootle-idempotent", "resource_00", 1000, time.Hour, instantiate)
	if err != nil {
		t.Fatalf("CreateOotle() #1 error = %v", err)
	}

	second, err := s.CreateOotle(ctx, "order-ootle-idempotent", "resource_11", 9999, time.Hour, instantiate)
	if err != nil {
		t.Fatalf("CreateOotle() #2 error = %v", err)
	}
	if second.ID != first.ID {
		t.Errorf("CreateOotle() #2 ID = %v, want it to equal CreateOotle() #1's ID %v (idempotent retry must return the same invoice)", second.ID, first.ID)
	}
	if calls != 1 {
		t.Errorf("instantiate called %d time(s), want 1 (idempotent retry must not instantiate a second on-chain component)", calls)
	}

	var count int
	if err := s.db.QueryRow(ctx, `SELECT count(*) FROM invoices WHERE order_ref = $1`, "order-ootle-idempotent").Scan(&count); err != nil {
		t.Fatalf("count query: %v", err)
	}
	if count != 1 {
		t.Errorf("invoices with order_ref=order-ootle-idempotent = %d, want 1 (no second row created)", count)
	}
}

// TestFlagTrapdoor_And_ClearTrapdoor covers both new methods (task brief section 6):
// FlagTrapdoor sets the column true (and is idempotent), ClearTrapdoor sets it back
// false, and both return ErrNotFound for an unknown id.
func TestFlagTrapdoor_And_ClearTrapdoor(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	instantiate := func(ctx context.Context, paymentID string, resourceAddress string, expectedAmount uint64) (string, error) {
		return "component_" + paymentID, nil
	}
	inv, err := s.CreateOotle(ctx, "order-trapdoor", "resource_00", 1000, time.Hour, instantiate)
	if err != nil {
		t.Fatalf("CreateOotle() error = %v", err)
	}
	if inv.OotleTrapdoorFlagged {
		t.Fatalf("OotleTrapdoorFlagged on creation = true, want false")
	}

	if err := s.FlagTrapdoor(ctx, inv.ID); err != nil {
		t.Fatalf("FlagTrapdoor() error = %v", err)
	}
	got, err := s.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if !got.OotleTrapdoorFlagged {
		t.Errorf("OotleTrapdoorFlagged after FlagTrapdoor() = false, want true")
	}

	// Idempotent: flagging an already-flagged invoice again is a harmless no-op.
	if err := s.FlagTrapdoor(ctx, inv.ID); err != nil {
		t.Fatalf("FlagTrapdoor() (second call) error = %v", err)
	}

	if err := s.ClearTrapdoor(ctx, inv.ID); err != nil {
		t.Fatalf("ClearTrapdoor() error = %v", err)
	}
	got, err = s.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.OotleTrapdoorFlagged {
		t.Errorf("OotleTrapdoorFlagged after ClearTrapdoor() = true, want false")
	}

	if err := s.FlagTrapdoor(ctx, uuid.New()); !errors.Is(err, ErrNotFound) {
		t.Errorf("FlagTrapdoor(unknown id) error = %v, want ErrNotFound", err)
	}
	if err := s.ClearTrapdoor(ctx, uuid.New()); !errors.Is(err, ErrNotFound) {
		t.Errorf("ClearTrapdoor(unknown id) error = %v, want ErrNotFound", err)
	}
}

// TestListNonTerminalOotle covers the Ootle-scoped ListNonTerminalOotle: it must
// return only chain='ootle' non-terminal invoices, excluding both L1 invoices AND
// terminal Ootle invoices.
func TestListNonTerminalOotle(t *testing.T) {
	s := setupStore(t, nil)
	ctx := context.Background()

	instantiate := func(ctx context.Context, paymentID string, resourceAddress string, expectedAmount uint64) (string, error) {
		return "component_" + paymentID, nil
	}

	ootlePending, err := s.CreateOotle(ctx, "order-ootle-list-pending", "resource_00", 100, time.Hour, instantiate)
	if err != nil {
		t.Fatalf("CreateOotle(pending) error = %v", err)
	}
	ootleConfirmed, err := s.CreateOotle(ctx, "order-ootle-list-confirmed", "resource_00", 100, time.Hour, instantiate)
	if err != nil {
		t.Fatalf("CreateOotle(confirmed) error = %v", err)
	}
	if err := s.UpdateStatus(ctx, ootleConfirmed.ID, StatusConfirmed, nil); err != nil {
		t.Fatalf("UpdateStatus(confirmed): %v", err)
	}
	l1Pending, err := s.Create(ctx, "order-l1-list-pending", 100, time.Hour)
	if err != nil {
		t.Fatalf("Create(l1 pending) error = %v", err)
	}

	got, err := s.ListNonTerminalOotle(ctx)
	if err != nil {
		t.Fatalf("ListNonTerminalOotle() error = %v", err)
	}

	gotIDs := map[uuid.UUID]bool{}
	for _, inv := range got {
		if inv.Chain != ChainOotle {
			t.Errorf("ListNonTerminalOotle() returned a non-ootle invoice %s (chain=%q)", inv.ID, inv.Chain)
		}
		gotIDs[inv.ID] = true
	}

	if !gotIDs[ootlePending.ID] {
		t.Errorf("ListNonTerminalOotle() missing non-terminal ootle invoice %s", ootlePending.ID)
	}
	if gotIDs[ootleConfirmed.ID] {
		t.Errorf("ListNonTerminalOotle() should not include terminal ootle invoice %s", ootleConfirmed.ID)
	}
	if gotIDs[l1Pending.ID] {
		t.Errorf("ListNonTerminalOotle() should not include L1 invoice %s", l1Pending.ID)
	}
}
