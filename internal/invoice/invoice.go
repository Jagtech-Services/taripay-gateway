// Package invoice implements Phase 1a's invoice creation, lookup, status update, and
// expiry-sweep logic against Postgres, plus the wallet-address resolution needed to
// create a new invoice.
//
// Phase 1b (a separate, later dispatch — the event-watcher/webhook delivery loop and
// the HTMX admin UI) imports this package's Store without full context of how it was
// built, so its public surface was kept intentionally narrow through Phase 1a: Create,
// GetByID, GetByPaymentID, UpdateStatus. Phase 1b (this dispatch) adds
// exactly two small, additive things on top, each cited at its own definition rather
// than expanding the surface speculatively: the StatusRejected constant, and a List
// method for the admin UI's invoice-listing views.
//
// A later fix (the C2 readiness-review finding, task brief "fix C2 and add auth")
// adds one more small, additive thing: the StatusUnderpaid constant and received-amount
// tracking, so internal/eventwatcher can compare the amount actually received against
// the invoiced amount before confirming an invoice instead of trusting the
// chain-level status alone. Received amounts are tracked per wallet transaction in
// the invoice_transactions ledger (RecordTransactionTx), so each transaction is
// counted exactly once however many times it is observed.
//
// The 2026-09-13 reconciliation-and-TTL-enforcement fix adds one more: the
// ListNonTerminal method, so internal/eventwatcher's startup/reconnect
// reconciliation sweep (task brief part 1, S2/I7) has exactly the set of invoices
// that could still need a status transition from wallet state missed during
// downtime.
//
// The 2026-09-13 idempotent-invoice-creation fix (task brief part 1, I5/AI-16) adds
// one more: the GetActiveByOrderRef method, which Create now calls internally to
// make invoice creation idempotent on order_ref for the lifetime of a non-terminal
// invoice — see both methods' doc comments for the exact contract.
//
// The Ootle L2 support dispatch ("Ootle L2 stablecoin/native-resource payment support
// in taripay-gateway") adds this package's next narrow, additive slice, per this same
// doc comment's own precedent of keeping the surface deliberately small: the Chain/
// OotleComponentAddress/OotleResourceAddress/OotleTrapdoorFlagged Invoice fields, the
// Chain constants, CreateOotle (parallel to Create, but for a chain='ootle' invoice —
// see its own doc comment), FlagTrapdoor/ClearTrapdoor (mirroring UpdateStatus's
// shape), and ListNonTerminalOotle (mirroring ListNonTerminal's shape, scoped to
// chain='ootle' rows only, for internal/eventwatcher's PollOotleInvoices).
package invoice

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrNotFound is returned by GetByID/GetByPaymentID when no matching invoice exists.
var ErrNotFound = errors.New("invoice: not found")

// Invoice mirrors the `invoices` table (see internal/db/migrations/0001_init.up.sql,
// extended by 0003_amount_received.up.sql).
type Invoice struct {
	ID          uuid.UUID
	PaymentID   string
	OrderRef    string
	AmountUTari uint64
	Address     string
	Status      string
	CreatedAt   time.Time
	ExpiresAt   time.Time
	ConfirmedAt *time.Time

	// AmountReceivedUTari is the sum of every CONFIRMED wallet transaction recorded
	// for this invoice in the invoice_transactions ledger — a cached value,
	// recomputed by RecordTransactionTx whenever a transaction is recorded.
	// internal/eventwatcher compares it against AmountUTari to decide confirmed
	// vs. underpaid.
	AmountReceivedUTari uint64

	// Chain is either ChainL1 (the default, for every existing/pre-Ootle invoice —
	// see that const's doc comment) or ChainOotle. Added by the Ootle L2 support
	// dispatch.
	Chain string
	// OotleComponentAddress is the instantiated per-invoice Ootle Invoice-template
	// component's on-chain address (component_<hex>), set by CreateOotle once the
	// instantiation transaction commits. Always nil for a ChainL1 invoice; nil for
	// a ChainOotle invoice only in the (should-not-normally-happen) case that
	// CreateOotle's own insert somehow raced a schema change — CreateOotle itself
	// never inserts a chain='ootle' row without one.
	OotleComponentAddress *string
	// OotleResourceAddress is the resource this invoice expects to be paid in
	// (the Invoice template's own expected_resource — see migration
	// 0007_ootle_invoices' doc comment). Always nil for a ChainL1 invoice.
	OotleResourceAddress *string
	// OotleTrapdoorFlagged is set true by internal/eventwatcher's
	// PollOotleInvoices when it observes the Invoice component's
	// held_resources() non-empty while is_paid() is still false (money landed
	// on-chain but could not be auto-forwarded) — see FlagTrapdoor/ClearTrapdoor
	// and migration 0007_ootle_invoices' doc comment. Always false for a ChainL1
	// invoice.
	OotleTrapdoorFlagged bool
}

// Chain values for the invoices.chain column. Added by the Ootle L2 support dispatch
// ("Ootle L2 stablecoin/native-resource payment support in taripay-gateway").
const (
	// ChainL1 is the existing per-invoice wallet-address + StreamTransactionEvents
	// flow (internal/eventwatcher.Watcher.Run/Reconcile) — the column's DEFAULT,
	// so every pre-existing and every future L1-only invoice is completely
	// unaffected by this dispatch (see migration 0007_ootle_invoices' doc
	// comment).
	ChainL1 = "l1"
	// ChainOotle is a per-invoice instantiation of the Snipa22/tari-ootle-invoice
	// template's Invoice component, created via CreateOotle and polled via
	// internal/eventwatcher.Watcher.PollOotleInvoices.
	ChainOotle = "ootle"
)

// Status values for the invoices.status column.
const (
	StatusPending   = "pending"
	StatusSeen      = "seen"
	StatusConfirmed = "confirmed"
	StatusExpired   = "expired"
	StatusCancelled = "cancelled"

	// StatusRejected is used in two places. In the invoice_transactions ledger
	// it marks a single transaction the wallet rejected. As an INVOICE status it
	// is legacy: earlier versions closed an invoice as rejected when its payment
	// was rejected (or the wallet reported a status they did not recognise). The
	// gateway no longer does that — a rejected transaction leaves the invoice
	// payable (see internal/eventwatcher's applyTransaction) — but invoices
	// already in this status stay terminal.
	StatusRejected = "rejected"

	// StatusUnderpaid is a C2-fix addition (task brief part 1, same "narrow,
	// additive extension" precedent as StatusRejected above): it means the
	// wallet's transaction-event stream reported a status that mapStatus maps to
	// invoice.StatusConfirmed (i.e. the chain considers the transaction
	// mined/confirmed), but the cumulative amount actually received
	// (AmountReceivedUTari) is still less than the invoiced amount (AmountUTari)
	// — see internal/eventwatcher's handleEvent. Design decision (per the task
	// brief, not reopened here): received >= invoiced is the pass condition;
	// overpayment confirms normally, underpayment lands here instead. A later
	// event that brings the cumulative total up to/past AmountUTari transitions
	// the invoice from StatusUnderpaid to StatusConfirmed.
	StatusUnderpaid = "underpaid"
)

// TerminalStatuses is the single source of truth for which invoice statuses are
// terminal: once an invoice reaches any of these, no later wallet event may change
// its status again, regardless of what a subsequent event's mapped status would
// otherwise be — see internal/eventwatcher's isTerminalStatus/handleEvent for the
// actual enforcement point (the fix-transitions-and-webhook-retry task brief's part
// 1, S2/AI-05: without this guard, a stray re-broadcast status echo or a
// reorg-driven re-emit of an unconfirmed status for an already-mined tx could move a
// confirmed/rejected/expired/cancelled invoice backwards, nulling confirmed_at and
// firing a webhook for a payment that already succeeded/failed/lapsed).
//
// Defined here, package-level, rather than only inside internal/eventwatcher, so any
// other package that ever needs the same notion (e.g. a future reconciliation sweep)
// has one place to reference instead of redefining its own list.
//
// StatusPending, StatusSeen, StatusUnderpaid are deliberately NOT included: an
// invoice must still be able to transition normally between these — including the
// existing StatusUnderpaid -> StatusConfirmed top-up path (the C2 fix, see
// RecordTransactionTx's doc comment) — until it reaches one of the terminal statuses
// below.
var TerminalStatuses = map[string]bool{
	StatusConfirmed: true,
	StatusRejected:  true,
	StatusExpired:   true,
	StatusCancelled: true,
}

// ResolveAddressFunc resolves a payment ID to a wallet payment address. In production
// this is wired to walletGRPC.GetPaymentIdAddress (see cmd/gateway/main.go); tests
// inject a fake so they never touch a real wallet gRPC connection or global
// walletGRPC package state.
type ResolveAddressFunc func(paymentID string) (string, error)

// InstantiateOotleInvoiceFunc instantiates a new per-invoice Ootle Invoice-template
// component (Snipa22/tari-ootle-invoice's `Invoice::new_with_address`) and returns its
// resulting on-chain component address. paymentID/resourceAddress/expectedAmount vary
// per invoice (see CreateOotle, which supplies them); the merchant account address and
// operator public key the template's constructor also needs are constant for this
// single-tenant gateway deployment (per AGENTS.md's deployment model) and are captured
// by the closure the real implementation is built from in cmd/gateway/main.go —
// mirroring ResolveAddressFunc's own precedent above (the wallet gRPC address is
// likewise closure-captured via walletGRPC.InitWalletGRPC, not passed per call). The
// real implementation lives in internal/ootlepay.Client.InstantiateInvoice — see that
// method's doc comment for the exact ootle-go API this calls (and, currently, the one
// confirmed SDK gap that blocks it from actually committing a transaction yet).
//
// CreateOotle is the only caller in this dispatch; tests inject a fake so they never
// touch a real Ootle indexer.
type InstantiateOotleInvoiceFunc func(ctx context.Context, paymentID string, resourceAddress string, expectedAmount uint64) (componentAddress string, err error)

// invoiceColumns is the exact column list (and order) every SELECT against `invoices`
// in this file uses, and the order scanInvoice's Scan call expects — a single shared
// constant so the Ootle L2 support dispatch's four new columns (chain,
// ootle_component_address, ootle_resource_address, ootle_trapdoor_flagged) only need
// to be added in ONE place rather than risking drift across GetByID/GetByPaymentID/
// GetActiveByOrderRef/List/ListNonTerminal/ListNonTerminalOotle (six call sites as of
// this dispatch).
const invoiceColumns = `id, payment_id, order_ref, amount_utari, address, status, created_at, expires_at, confirmed_at, amount_received_utari, chain, ootle_component_address, ootle_resource_address, ootle_trapdoor_flagged`

// Store wraps a *pgxpool.Pool with this package's invoice persistence operations.
type Store struct {
	db             *pgxpool.Pool
	resolveAddress ResolveAddressFunc
}

// NewStore builds a Store backed by db, resolving wallet addresses via resolveAddress.
func NewStore(db *pgxpool.Pool, resolveAddress ResolveAddressFunc) *Store {
	return &Store{db: db, resolveAddress: resolveAddress}
}

// Pool returns the underlying *pgxpool.Pool this Store is backed by. Exposed so
// callers that need to compose a single atomic transaction spanning this Store and
// another package's Store (concretely: internal/eventwatcher's
// updateStatusAndCreateDelivery, spanning this package's UpdateStatusTx and
// internal/webhook's Store.CreateTx — task brief part 2, item 1) can Begin a
// transaction directly, rather than this package growing a bespoke
// "transaction-spanning-two-Stores" API of its own. This only actually produces a
// transaction spanning both Stores' writes if both were constructed against the same
// underlying pool — true for every production and test call site in this repo (see
// cmd/gateway/main.go and every setupStores-style test helper, which always pass the
// same *pgxpool.Pool to both invoice.NewStore and webhook.NewStore).
func (s *Store) Pool() *pgxpool.Pool {
	return s.db
}

// Create creates an invoice for orderRef, or returns the open one that already
// exists for the same orderRef and amount. See CreateOrGet for the exact rules
// (including ErrOrderRefConflict) and for telling the two outcomes apart.
//
// A new invoice gets a UUID that is used as both the row's id and, as its string
// form, the wallet payment_id, so the two can never drift apart. Its address is
// resolved via the injected resolveAddress func; if that fails no row is inserted.
func (s *Store) Create(ctx context.Context, orderRef string, amountUTari uint64, ttl time.Duration) (*Invoice, error) {
	inv, _, err := s.CreateOrGet(ctx, orderRef, amountUTari, ttl)
	return inv, err
}

// ErrOrderRefConflict is returned by CreateOrGet when orderRef already has an open
// invoice for a DIFFERENT amount. Returning that invoice would hand the caller an
// address for the wrong amount; creating a second one would leave two open invoices
// for one order.
var ErrOrderRefConflict = errors.New("invoice: order_ref has an open invoice for a different amount")

// CreateOrGet is Create, additionally reporting whether a new invoice was created
// (true) or an existing open one for the same orderRef and amount was returned
// (false).
//
// Rules:
//   - An open (non-terminal) invoice for orderRef with the same amount is returned
//     as-is, so a retried request gets the same invoice and address.
//   - An open invoice for orderRef with a different amount is ErrOrderRefConflict.
//   - An invoice that is still "pending" but already past its expires_at is about to
//     be closed by the expiry sweep; it is not reused, and a new invoice is created.
//
// The check and the insert run in one database transaction holding an advisory lock
// on orderRef, so two concurrent requests for the same order cannot both create an
// invoice. The wallet call that resolves the address happens while that lock is
// held; it only ever blocks another request for the same orderRef.
func (s *Store) CreateOrGet(ctx context.Context, orderRef string, amountUTari uint64, ttl time.Duration) (*Invoice, bool, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("invoice: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, orderRef); err != nil {
		return nil, false, fmt.Errorf("invoice: lock order_ref %s: %w", orderRef, err)
	}

	existing, err := getActiveByOrderRef(ctx, tx, orderRef)
	switch {
	case err == nil:
		aboutToExpire := existing.Status == StatusPending && time.Now().After(existing.ExpiresAt)
		if !aboutToExpire {
			if existing.AmountUTari != amountUTari {
				return nil, false, fmt.Errorf("%w: order_ref %s, existing invoice %s is for %d utari, requested %d", ErrOrderRefConflict, orderRef, existing.ID, existing.AmountUTari, amountUTari)
			}
			return existing, false, nil
		}
	case !errors.Is(err, ErrNotFound):
		return nil, false, fmt.Errorf("invoice: check active order_ref %s: %w", orderRef, err)
	}

	id := uuid.New()
	paymentID := id.String()

	address, err := s.resolveAddress(paymentID)
	if err != nil {
		return nil, false, fmt.Errorf("invoice: resolve address for payment_id %s: %w", paymentID, err)
	}

	now := time.Now().UTC()
	inv := &Invoice{
		ID:          id,
		PaymentID:   paymentID,
		OrderRef:    orderRef,
		AmountUTari: amountUTari,
		Address:     address,
		Status:      StatusPending,
		CreatedAt:   now,
		ExpiresAt:   now.Add(ttl),
		Chain:       ChainL1,
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO invoices (id, payment_id, order_ref, amount_utari, address, status, created_at, expires_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`, inv.ID, inv.PaymentID, inv.OrderRef, int64(inv.AmountUTari), inv.Address, inv.Status, inv.CreatedAt, inv.ExpiresAt)
	if err != nil {
		return nil, false, fmt.Errorf("invoice: insert: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, false, fmt.Errorf("invoice: commit: %w", err)
	}

	return inv, true, nil
}

// CreateOotle is Create's L2 twin — parallel to Create above, but for a
// chain='ootle' invoice (task brief "Ootle L2 stablecoin/native-resource payment
// support in taripay-gateway", section 2). Idempotent on orderRef via the exact same
// GetActiveByOrderRef check-then-insert Create uses (see Create's own doc comment for
// the full "create or return existing" contract, which applies here unchanged); a
// lost-response retry from whatever eventually calls CreateOotle returns the SAME
// invoice rather than instantiating a second on-chain component for the same order.
//
// If no active invoice exists for orderRef, generates a UUID (id/payment_id, exactly
// as Create does), calls the injected instantiate func to actually create the
// on-chain Invoice component (instead of Create's resolveAddress — see
// InstantiateOotleInvoiceFunc's doc comment for why the merchant account/operator
// pubkey are NOT parameters here), and inserts a row with Chain=ChainOotle,
// OotleComponentAddress/OotleResourceAddress set, and Address set to the SAME
// component address (there is no separate L1 wallet address for an Ootle invoice; the
// component address doubles as the one thing the admin UI's existing {{.Address}}
// column has to show — see internal/admin/templates/invoices_list.html). If
// instantiation fails, no row is inserted (same "no orphan invoices" guarantee
// Create's own doc comment describes for a resolveAddress failure).
func (s *Store) CreateOotle(ctx context.Context, orderRef string, resourceAddress string, expectedAmount uint64, ttl time.Duration, instantiate InstantiateOotleInvoiceFunc) (*Invoice, error) {
	existing, err := s.GetActiveByOrderRef(ctx, orderRef)
	if err == nil {
		return existing, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return nil, fmt.Errorf("invoice: check active order_ref %s: %w", orderRef, err)
	}

	id := uuid.New()
	paymentID := id.String()

	componentAddress, err := instantiate(ctx, paymentID, resourceAddress, expectedAmount)
	if err != nil {
		return nil, fmt.Errorf("invoice: instantiate ootle invoice for payment_id %s: %w", paymentID, err)
	}

	now := time.Now().UTC()
	inv := &Invoice{
		ID:                    id,
		PaymentID:             paymentID,
		OrderRef:              orderRef,
		AmountUTari:           expectedAmount,
		Address:               componentAddress,
		Status:                StatusPending,
		CreatedAt:             now,
		ExpiresAt:             now.Add(ttl),
		Chain:                 ChainOotle,
		OotleComponentAddress: &componentAddress,
		OotleResourceAddress:  &resourceAddress,
	}

	_, err = s.db.Exec(ctx, `
		INSERT INTO invoices (id, payment_id, order_ref, amount_utari, address, status, created_at, expires_at, chain, ootle_component_address, ootle_resource_address)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
	`, inv.ID, inv.PaymentID, inv.OrderRef, int64(inv.AmountUTari), inv.Address, inv.Status, inv.CreatedAt, inv.ExpiresAt, inv.Chain, inv.OotleComponentAddress, inv.OotleResourceAddress)
	if err != nil {
		return nil, fmt.Errorf("invoice: insert ootle invoice: %w", err)
	}

	return inv, nil
}

// GetByID looks up an invoice by its primary key. Returns ErrNotFound if no such
// invoice exists.
func (s *Store) GetByID(ctx context.Context, id uuid.UUID) (*Invoice, error) {
	row := s.db.QueryRow(ctx, `
		SELECT `+invoiceColumns+`
		FROM invoices WHERE id = $1
	`, id)
	return scanInvoice(row)
}

// GetByPaymentID looks up an invoice by its wallet payment_id. Returns ErrNotFound if
// no such invoice exists.
func (s *Store) GetByPaymentID(ctx context.Context, paymentID string) (*Invoice, error) {
	row := s.db.QueryRow(ctx, `
		SELECT `+invoiceColumns+`
		FROM invoices WHERE payment_id = $1
	`, paymentID)
	return scanInvoice(row)
}

// GetActiveByOrderRef looks up the most recent NON-TERMINAL invoice for orderRef —
// i.e. one whose current status is not in TerminalStatuses (see that var's doc
// comment). Returns ErrNotFound if no such invoice exists, either because orderRef
// has never been used, or because every invoice ever created for it has since
// reached a terminal status (in which case a new invoice for the same orderRef is
// fine to create — see Create's doc comment).
//
// Added for the idempotent-invoice-creation fix (task brief part 1, I5/AI-16):
// Create calls this first so a lost-response retry from the cart plugin doesn't
// mint a second invoice/address for the same order. "Most recent" (ORDER BY
// created_at DESC LIMIT 1) matters only in the pathological case of more than one
// non-terminal row somehow existing for the same orderRef (e.g. a race between two
// concurrent Create calls before either transitions to terminal — see this
// package's migrations/0004_order_ref_active_index.up.sql doc comment for why that
// race is accepted rather than closed with a DB-level uniqueness constraint); the
// normal case is at most one non-terminal row per orderRef.
func (s *Store) GetActiveByOrderRef(ctx context.Context, orderRef string) (*Invoice, error) {
	return getActiveByOrderRef(ctx, s.db, orderRef)
}

type queryRower interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func getActiveByOrderRef(ctx context.Context, db queryRower, orderRef string) (*Invoice, error) {
	terminal := make([]string, 0, len(TerminalStatuses))
	for status := range TerminalStatuses {
		terminal = append(terminal, status)
	}

	row := db.QueryRow(ctx, `
		SELECT `+invoiceColumns+`
		FROM invoices
		WHERE order_ref = $1 AND status != ALL($2)
		ORDER BY created_at DESC
		LIMIT 1
	`, orderRef, terminal)
	return scanInvoice(row)
}

// execer is the subset of *pgxpool.Pool's and pgx.Tx's identical Exec signature this
// package needs — satisfied by both, so updateStatus below can run either as a
// standalone statement against the pool (UpdateStatus) or as one statement inside a
// caller-managed transaction (UpdateStatusTx), sharing the exact same SQL/error
// handling either way.
type execer interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
}

func updateStatus(ctx context.Context, db execer, id uuid.UUID, status string, confirmedAt *time.Time) error {
	tag, err := db.Exec(ctx, `
		UPDATE invoices SET status = $2, confirmed_at = $3 WHERE id = $1
	`, id, status, confirmedAt)
	if err != nil {
		return fmt.Errorf("invoice: update status: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// UpdateStatus sets an invoice's status (and, if non-nil, its confirmed_at) by id.
// Returns ErrNotFound if no such invoice exists.
func (s *Store) UpdateStatus(ctx context.Context, id uuid.UUID, status string, confirmedAt *time.Time) error {
	return updateStatus(ctx, s.db, id, status, confirmedAt)
}

// UpdateStatusTx is UpdateStatus run inside a caller-managed transaction tx instead of
// against this Store's own pool directly. Added for the webhook-delivery-reliability
// fix (task brief part 2, item 1): internal/eventwatcher's
// updateStatusAndCreateDelivery composes this with webhook.Store.CreateTx inside one
// pgx.Tx so the invoice status transition and its corresponding webhook delivery row
// commit together or not at all — see that function's doc comment for the full
// rationale. tx must have been started against the same underlying database this
// Store's pool points at (true for every call site in this repo; see Store.Pool's doc
// comment).
func (s *Store) UpdateStatusTx(ctx context.Context, tx pgx.Tx, id uuid.UUID, status string, confirmedAt *time.Time) error {
	return updateStatus(ctx, tx, id, status, confirmedAt)
}

// ErrInvalidTransaction is returned by RecordTransactionTx for a transaction that
// cannot be recorded in the ledger at all: an empty tx_id (nothing to deduplicate
// on) or an amount that does not fit the BIGINT column.
var ErrInvalidTransaction = errors.New("invoice: invalid transaction")

// GetByPaymentIDForUpdateTx is GetByPaymentID inside tx, taking a row lock (SELECT
// ... FOR UPDATE) on the invoice until tx ends. internal/eventwatcher holds this lock
// across "record the transaction, recompute the received total, decide and write the
// new status" so two events for the same invoice can never interleave, and so the
// expiry sweep cannot change the status underneath that decision.
func (s *Store) GetByPaymentIDForUpdateTx(ctx context.Context, tx pgx.Tx, paymentID string) (*Invoice, error) {
	row := tx.QueryRow(ctx, `
		SELECT `+invoiceColumns+`
		FROM invoices WHERE payment_id = $1
		FOR UPDATE
	`, paymentID)
	return scanInvoice(row)
}

// RecordTransactionTx upserts one wallet transaction into the invoice's ledger
// (invoice_transactions, keyed on invoice_id + tx_id) and recomputes the invoice's
// amount_received_utari as the sum of its confirmed ledger rows, all inside tx.
// Returns that recomputed total.
//
// This is what makes received-amount accounting idempotent: processing the same
// transaction any number of times (duplicate stream events, a Reconcile pass
// re-reading wallet history) leaves exactly one ledger row and the same total.
//
// status is the gateway's mapped status for the transaction (StatusSeen,
// StatusConfirmed or StatusRejected); walletStatus is the wallet's own status text,
// stored for diagnosis only.
//
// A ledger row that is already confirmed is never changed by a later call: in that
// case alreadyConfirmed is true and the row keeps its confirmed status and amount.
// This means a wallet event that reports a previously-confirmed transaction as
// something else (which would indicate a chain reorg) does NOT reduce the received
// total — reorg handling is not built yet, and silently un-counting funds here
// without it would be worse. Callers should log that case.
//
// Callers must hold the invoice's row lock (GetByPaymentIDForUpdateTx) in tx.
//
// observedAt is when the transaction was first observed, and is stored as the row's
// first_seen_at only when the row is created (a later event never moves it). The
// zero time means "now". It is what decides whether a payment arrived before the
// invoice's expires_at (see LedgerSummaryTx).
func (s *Store) RecordTransactionTx(ctx context.Context, tx pgx.Tx, invoiceID uuid.UUID, txID string, amount uint64, status, walletStatus string, observedAt time.Time) (confirmedTotal uint64, alreadyConfirmed bool, err error) {
	if txID == "" {
		return 0, false, fmt.Errorf("%w: empty tx_id", ErrInvalidTransaction)
	}
	if amount > math.MaxInt64 {
		return 0, false, fmt.Errorf("%w: amount %d exceeds BIGINT range", ErrInvalidTransaction, amount)
	}

	var firstSeen *time.Time
	if !observedAt.IsZero() {
		firstSeen = &observedAt
	}

	tag, err := tx.Exec(ctx, `
		INSERT INTO invoice_transactions (invoice_id, tx_id, amount_utari, status, wallet_status, confirmed_at, first_seen_at)
		VALUES ($1, $2, $3, $4::text, $5, CASE WHEN $4::text = $6 THEN now() END, COALESCE($7::timestamptz, now()))
		ON CONFLICT (invoice_id, tx_id) DO UPDATE
		SET amount_utari = EXCLUDED.amount_utari,
		    status = EXCLUDED.status,
		    wallet_status = EXCLUDED.wallet_status,
		    updated_at = now(),
		    confirmed_at = EXCLUDED.confirmed_at
		WHERE invoice_transactions.status <> $6
	`, invoiceID, txID, int64(amount), status, walletStatus, StatusConfirmed, firstSeen)
	if err != nil {
		return 0, false, fmt.Errorf("invoice: record transaction: %w", err)
	}
	alreadyConfirmed = tag.RowsAffected() == 0

	var total int64
	err = tx.QueryRow(ctx, `
		UPDATE invoices
		SET amount_received_utari = (
			SELECT COALESCE(SUM(amount_utari), 0)::bigint
			FROM invoice_transactions
			WHERE invoice_id = $1 AND status = $2
		)
		WHERE id = $1
		RETURNING amount_received_utari
	`, invoiceID, StatusConfirmed).Scan(&total)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, false, ErrNotFound
		}
		return 0, false, fmt.Errorf("invoice: recompute received amount: %w", err)
	}
	return uint64(total), alreadyConfirmed, nil
}

// LedgerSummary is what the lifecycle rules need to know about an invoice's ledger
// beyond the confirmed total (which RecordTransactionTx already returns).
type LedgerSummary struct {
	// SeenCount is the number of transactions seen by the wallet but not yet
	// confirmed (and not rejected).
	SeenCount int
	// OnTimeInFlight reports whether at least one of those unconfirmed transactions
	// was first seen at or before the invoice's expires_at — i.e. the customer paid
	// in time and the invoice is only waiting on the chain.
	OnTimeInFlight bool
	// TxFirstSeenAt is the first_seen_at of the transaction named in the call, or
	// the zero time if there is no such row (or no transaction was named).
	TxFirstSeenAt time.Time
}

// LedgerSummaryTx summarises invoiceID's ledger inside tx. txID may be empty.
// Callers must hold the invoice's row lock in tx.
func (s *Store) LedgerSummaryTx(ctx context.Context, tx pgx.Tx, invoiceID uuid.UUID, txID string, expiresAt time.Time) (LedgerSummary, error) {
	var (
		summary   LedgerSummary
		onTime    int
		firstSeen *time.Time
	)
	err := tx.QueryRow(ctx, `
		SELECT
			COUNT(*) FILTER (WHERE status = $2),
			COUNT(*) FILTER (WHERE status = $2 AND first_seen_at <= $3),
			MIN(first_seen_at) FILTER (WHERE tx_id = $4)
		FROM invoice_transactions
		WHERE invoice_id = $1
	`, invoiceID, StatusSeen, expiresAt, txID).Scan(&summary.SeenCount, &onTime, &firstSeen)
	if err != nil {
		return LedgerSummary{}, fmt.Errorf("invoice: ledger summary: %w", err)
	}
	summary.OnTimeInFlight = onTime > 0
	if firstSeen != nil {
		summary.TxFirstSeenAt = *firstSeen
	}
	return summary, nil
}

// GetByIDForUpdateTx is GetByID inside tx, taking a row lock (SELECT ... FOR
// UPDATE), for the expiry sweep.
func (s *Store) GetByIDForUpdateTx(ctx context.Context, tx pgx.Tx, id uuid.UUID) (*Invoice, error) {
	row := tx.QueryRow(ctx, `
		SELECT `+invoiceColumns+`
		FROM invoices WHERE id = $1
		FOR UPDATE
	`, id)
	return scanInvoice(row)
}

// ListExpiryCandidates returns the IDs of every non-terminal invoice whose
// expires_at has passed. Being a candidate does not mean the invoice expires: an
// invoice with an on-time payment still in flight gets a settlement grace period,
// which internal/eventwatcher decides under the invoice's row lock.
func (s *Store) ListExpiryCandidates(ctx context.Context) ([]uuid.UUID, error) {
	terminal := make([]string, 0, len(TerminalStatuses))
	for status := range TerminalStatuses {
		terminal = append(terminal, status)
	}

	rows, err := s.db.Query(ctx, `
		SELECT id FROM invoices
		WHERE status != ALL($1) AND expires_at < now()
		ORDER BY expires_at ASC
	`, terminal)
	if err != nil {
		return nil, fmt.Errorf("invoice: list expiry candidates: %w", err)
	}
	defer rows.Close()

	var out []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("invoice: list expiry candidates: scan: %w", err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("invoice: list expiry candidates: rows: %w", err)
	}
	return out, nil
}

// List returns invoices ordered newest-first, optionally filtered to a single status
// (status == "" means no filter) and optionally capped to the most recent limit rows
// (limit <= 0 means no LIMIT clause). Added in Phase 1b for the HTMX admin UI's
// dashboard ("recent invoices, last 20") and /admin/invoices ("full invoice list,
// filterable by status") views — the only two Phase 1b callers, per this package's own
// doc comment about not growing its surface ahead of actual need.
func (s *Store) List(ctx context.Context, status string, limit int) ([]*Invoice, error) {
	return s.ListPage(ctx, status, limit, 0)
}

// ListPage is List with an offset, for paging through invoices newest-first. The
// order is made total with id as a tie-break so pages do not overlap or skip rows.
func (s *Store) ListPage(ctx context.Context, status string, limit, offset int) ([]*Invoice, error) {
	query := `
		SELECT ` + invoiceColumns + `
		FROM invoices
	`
	var args []any
	if status != "" {
		args = append(args, status)
		query += fmt.Sprintf(" WHERE status = $%d", len(args))
	}
	query += " ORDER BY created_at DESC, id DESC"
	if limit > 0 {
		args = append(args, limit)
		query += fmt.Sprintf(" LIMIT $%d", len(args))
	}
	if offset > 0 {
		args = append(args, offset)
		query += fmt.Sprintf(" OFFSET $%d", len(args))
	}

	rows, err := s.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("invoice: list: %w", err)
	}
	defer rows.Close()

	var out []*Invoice
	for rows.Next() {
		inv, err := scanInvoice(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, inv)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("invoice: list: rows: %w", err)
	}
	return out, nil
}

// ListNonTerminal returns every invoice whose current status is NOT one of
// TerminalStatuses. Added for the reconciliation-after-downtime fix (task brief part
// 1, S2/I7): internal/eventwatcher's Reconcile calls this on event-watcher
// startup/reconnect to find exactly the invoices that could still possibly need a
// status transition from wallet state this gateway missed while the live event
// stream wasn't running (a deploy, crash-restart, or a backoff window). Reuses
// TerminalStatuses — this package's existing single source of truth for "which
// statuses are terminal" — rather than hand-writing a second "which statuses count
// as non-terminal" list elsewhere in the codebase, per the task brief's explicit
// instruction.
func (s *Store) ListNonTerminal(ctx context.Context) ([]*Invoice, error) {
	terminal := make([]string, 0, len(TerminalStatuses))
	for status := range TerminalStatuses {
		terminal = append(terminal, status)
	}

	rows, err := s.db.Query(ctx, `
		SELECT `+invoiceColumns+`
		FROM invoices
		WHERE status != ALL($1)
		ORDER BY created_at ASC
	`, terminal)
	if err != nil {
		return nil, fmt.Errorf("invoice: list non-terminal: %w", err)
	}
	defer rows.Close()

	var out []*Invoice
	for rows.Next() {
		inv, err := scanInvoice(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, inv)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("invoice: list non-terminal: rows: %w", err)
	}
	return out, nil
}

// ListNonTerminalOotle is ListNonTerminal's Ootle-scoped twin, added by the Ootle L2
// support dispatch (task brief section 4): every invoice whose current status is NOT
// one of TerminalStatuses AND whose chain is ChainOotle. internal/eventwatcher's
// PollOotleInvoices calls this to find exactly the Ootle invoices that could still
// need a poll — additive, per the task brief's explicit instruction not to change
// ListNonTerminal's existing (chain-agnostic) contract.
func (s *Store) ListNonTerminalOotle(ctx context.Context) ([]*Invoice, error) {
	terminal := make([]string, 0, len(TerminalStatuses))
	for status := range TerminalStatuses {
		terminal = append(terminal, status)
	}

	rows, err := s.db.Query(ctx, `
		SELECT `+invoiceColumns+`
		FROM invoices
		WHERE chain = $1 AND status != ALL($2)
		ORDER BY created_at ASC
	`, ChainOotle, terminal)
	if err != nil {
		return nil, fmt.Errorf("invoice: list non-terminal ootle: %w", err)
	}
	defer rows.Close()

	var out []*Invoice
	for rows.Next() {
		inv, err := scanInvoice(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, inv)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("invoice: list non-terminal ootle: rows: %w", err)
	}
	return out, nil
}

// FlagTrapdoor sets an invoice's ootle_trapdoor_flagged column true — called by
// internal/eventwatcher's PollOotleInvoices when it observes the Invoice component's
// held_resources() non-empty while is_paid() is still false (see migration
// 0007_ootle_invoices' doc comment). Mirrors UpdateStatus's shape: returns
// ErrNotFound if no such invoice exists. Idempotent (setting an already-true flag
// true again is a harmless no-op).
func (s *Store) FlagTrapdoor(ctx context.Context, id uuid.UUID) error {
	tag, err := s.db.Exec(ctx, `UPDATE invoices SET ootle_trapdoor_flagged = true WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("invoice: flag trapdoor: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// ClearTrapdoor sets an invoice's ootle_trapdoor_flagged column false — called by
// internal/admin's sweep handler after a successful internal/ootlepay.Client.Sweep
// call has forwarded the held funds to the operator's configured recovery account.
// Mirrors UpdateStatus's shape: returns ErrNotFound if no such invoice exists.
func (s *Store) ClearTrapdoor(ctx context.Context, id uuid.UUID) error {
	tag, err := s.db.Exec(ctx, `UPDATE invoices SET ootle_trapdoor_flagged = false WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("invoice: clear trapdoor: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// rowScanner is the subset of pgx.Row's interface scanInvoice needs — satisfied by
// both pgxpool.Pool.QueryRow's return value, letting this helper serve both GetByID
// and GetByPaymentID above without duplicating the scan logic.
type rowScanner interface {
	Scan(dest ...any) error
}

func scanInvoice(row rowScanner) (*Invoice, error) {
	var inv Invoice
	var amountUTari, amountReceivedUTari int64
	err := row.Scan(
		&inv.ID, &inv.PaymentID, &inv.OrderRef, &amountUTari, &inv.Address, &inv.Status,
		&inv.CreatedAt, &inv.ExpiresAt, &inv.ConfirmedAt, &amountReceivedUTari,
		&inv.Chain, &inv.OotleComponentAddress, &inv.OotleResourceAddress, &inv.OotleTrapdoorFlagged,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("invoice: scan: %w", err)
	}
	inv.AmountUTari = uint64(amountUTari)
	inv.AmountReceivedUTari = uint64(amountReceivedUTari)
	return &inv, nil
}
