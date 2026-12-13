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
// one more: the GetActiveByOrderRef method, whose lookup Create runs internally to
// make invoice creation idempotent on order_ref for the lifetime of a non-terminal
// invoice — see both methods' doc comments for the exact contract.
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

	// Chain is the network the invoice is paid on: ChainL1 or ChainOotle. For an
	// Ootle invoice AmountUTari and AmountReceivedUTari are in the smallest unit of
	// the Ootle resource the gateway is configured to accept (microtari for the
	// native Tari resource), Address is the merchant's Ootle address carrying
	// PaymentID as its destination tag.
	Chain string

	// OotleResource is the Ootle resource an Ootle invoice is paid in (see
	// Store.WithOotleResource; migration 0010). It is "" for a layer-1 invoice, and
	// for an Ootle invoice created before the resource was recorded.
	OotleResource string
}

// Chains an invoice can be paid on (the invoices.chain column, migration 0007).
const (
	ChainL1    = "l1"
	ChainOotle = "ootle"
)

// invoiceColumns is the column list every query that feeds scanInvoice selects.
const invoiceColumns = `id, payment_id, order_ref, amount_utari, address, status, created_at, expires_at, confirmed_at, amount_received_utari, chain, COALESCE(ootle_resource_address, '')`

// ErrChainUnavailable is returned by CreateOrGetOn when a new invoice is needed on
// a chain the gateway has no wallet configured for.
var ErrChainUnavailable = errors.New("invoice: chain not available")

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
// this is wired to the wallet client's (*walletGRPC.Client).GetPaymentIdAddress,
// bounded by a timeout (see cmd/gateway/main.go's newL1AddressResolver); tests
// inject a fake so they never touch a real wallet gRPC connection.
type ResolveAddressFunc func(paymentID string) (string, error)

// Store wraps a *pgxpool.Pool with this package's invoice persistence operations.
type Store struct {
	db             *pgxpool.Pool
	resolveAddress ResolveAddressFunc
	// chainResolvers holds the address resolver of every chain other than layer 1
	// (see WithChainResolver).
	chainResolvers map[string]ResolveAddressFunc
	// ootleResource is the resource new Ootle invoices are paid in
	// (WithOotleResource); "" records none.
	ootleResource string
}

// WithOotleResource records resource as the Ootle resource new Ootle invoices are
// paid in (Invoice.OotleResource), so a later run of the gateway configured with
// another resource can tell that payments to them would not be listed. Call it
// before the Store is used.
func (s *Store) WithOotleResource(resource string) *Store {
	s.ootleResource = resource
	return s
}

// WithChainResolver makes invoices on chain available, with resolve producing the
// address for a new invoice's payment ID. Call it before the Store is used.
func (s *Store) WithChainResolver(chain string, resolve ResolveAddressFunc) *Store {
	if s.chainResolvers == nil {
		s.chainResolvers = map[string]ResolveAddressFunc{}
	}
	s.chainResolvers[chain] = resolve
	return s
}

// HasChain reports whether invoices can be created on chain.
func (s *Store) HasChain(chain string) bool {
	if chain == ChainL1 {
		return s.resolveAddress != nil
	}
	return s.chainResolvers[chain] != nil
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
// invoice for a DIFFERENT amount or chain, or one that is past its expires_at but
// not closed yet (ErrOrderRefOverdue). Returning that invoice would hand the caller
// an address for the wrong amount; creating a second one would leave two open
// invoices for one order.
//
// The conflicting invoice is returned alongside this error (as the invoice result,
// not inside the error), so the caller can show it, read it later or cancel it.
var ErrOrderRefConflict = errors.New("invoice: order_ref has an open invoice for a different amount or chain")

// ErrOrderRefOverdue, an ErrOrderRefConflict, is returned by CreateOrGet when
// orderRef's open invoice is still "pending" but past its expires_at, whatever
// amount and chain are asked for. Such an invoice is not closed yet: the expiry
// sweep waits until the gateway has checked the wallet since the deadline
// (internal/eventwatcher's expiry gate), and a payment made on time may still
// confirm it. A new invoice now could bill the order twice, and handing the old
// address out again would invite a payment that is late. The invoice is returned
// alongside this error, like any conflict.
var ErrOrderRefOverdue = fmt.Errorf("%w: its pending invoice is past its expires_at but not closed yet", ErrOrderRefConflict)

// ErrAddressUnavailable (wrapped) means the wallet could not supply an address for a
// new invoice, so none was created. Any other error from CreateOrGet is a failure of
// the gateway's own database.
var ErrAddressUnavailable = errors.New("invoice: wallet could not supply an address")

// Snapshot is an invoice together with the total of its payments that the wallet has
// seen but that are not confirmed yet, both read by one SQL statement so they agree
// with each other. It is what the store-facing invoice API reports.
type Snapshot struct {
	Invoice *Invoice

	// AmountSeenUTari is the sum of the invoice's ledger rows whose status is still
	// "seen": payments the wallet knows about that have not reached the
	// confirmation depth yet (layer 1) or have not been committed (Ootle). This is
	// UNCONFIRMED money: it can go down again (a payment the wallet rejects drops
	// out), it moves into Invoice.AmountReceivedUTari when a payment confirms, and
	// it must never be used to release goods. Payments that arrive after the
	// invoice has closed are included while they wait to confirm.
	AmountSeenUTari uint64
}

// snapshotColumns is invoiceColumns followed by the invoice's unconfirmed ("seen")
// ledger total, for queries that select FROM invoices and feed scanSnapshot. The
// subquery runs in the same statement as the invoice read, so both come from one
// view of the database.
const snapshotColumns = invoiceColumns + `,
	(SELECT COALESCE(SUM(t.amount_utari), 0)::bigint
	 FROM invoice_transactions t
	 WHERE t.invoice_id = invoices.id AND t.status = '` + StatusSeen + `')`

// GetSnapshot is GetByID plus the invoice's unconfirmed total (see Snapshot).
// Returns ErrNotFound if no such invoice exists.
func (s *Store) GetSnapshot(ctx context.Context, id uuid.UUID) (*Snapshot, error) {
	row := s.db.QueryRow(ctx, `
		SELECT `+snapshotColumns+`
		FROM invoices WHERE id = $1
	`, id)
	return scanSnapshot(row)
}

// CreateOrGet is Create, additionally reporting whether a new invoice was created
// (true) or an existing open one for the same orderRef and amount was returned
// (false).
//
// Rules:
//   - An open (non-terminal) invoice for orderRef with the same amount is returned
//     as-is, so a retried request gets the same invoice and address.
//   - An open invoice for orderRef with a different amount is ErrOrderRefConflict,
//     returned together with that invoice.
//   - An invoice that is still "pending" but already past its expires_at is
//     ErrOrderRefOverdue (an ErrOrderRefConflict), returned together with that
//     invoice, whatever the amount and chain: it stays open until the expiry sweep
//     closes it, which waits for a wallet check, and a payment made on time may
//     still confirm it. Once it is expired, a new invoice is created.
//
// See CreateOrGetSnapshot for how concurrent requests and the wallet call are
// handled.
func (s *Store) CreateOrGet(ctx context.Context, orderRef string, amountUTari uint64, ttl time.Duration) (*Invoice, bool, error) {
	return s.CreateOrGetOn(ctx, ChainL1, orderRef, amountUTari, ttl)
}

// CreateOrGetOn is CreateOrGet for an invoice on the given chain. An open invoice
// for the same order on a different chain is a conflict, like a different amount:
// the customer may already be paying it. ErrChainUnavailable (wrapped) means a new
// invoice would be needed but the gateway has no wallet configured for the chain;
// an order whose open invoice answers the request (or conflicts with it) is
// answered from the database whether or not the chain is configured.
func (s *Store) CreateOrGetOn(ctx context.Context, chain, orderRef string, amountUTari uint64, ttl time.Duration) (*Invoice, bool, error) {
	snap, created, err := s.CreateOrGetSnapshot(ctx, chain, orderRef, amountUTari, ttl)
	if snap == nil {
		return nil, created, err
	}
	return snap.Invoice, created, err
}

// CreateOrGetSnapshot is CreateOrGetOn returning a Snapshot, so the caller also
// learns how much has been paid towards an existing invoice but not confirmed yet.
// A new invoice's AmountSeenUTari is always 0.
//
// The wallet is only asked for an address when no usable open invoice exists, and
// never while a database transaction or lock is held:
//
//  1. A lock-free lookup answers a retry for an order that already has an open
//     invoice (or conflicts with one) from the database alone.
//  2. Otherwise the address for a new payment ID is resolved, with no transaction
//     open, so a slow wallet holds no pooled connection and blocks nobody.
//  3. Then, in one transaction holding an advisory lock on orderRef, the lookup is
//     repeated and the invoice inserted only if there is still no usable open
//     invoice. Two concurrent requests for the same order therefore never both
//     create one. A request that loses that race returns the winner's invoice, and
//     the address it resolved is never handed out. That is harmless: the address
//     is derived from a payment ID that no invoice row, and so no payment, will
//     ever refer to.
func (s *Store) CreateOrGetSnapshot(ctx context.Context, chain, orderRef string, amountUTari uint64, ttl time.Duration) (*Snapshot, bool, error) {
	if existing, err := openInvoiceFor(ctx, s.db, chain, orderRef, amountUTari); existing != nil || err != nil {
		return existing, false, err
	}

	// Only now, with a new invoice to create, does the chain need a wallet: an
	// order whose open invoice is on a chain switched off since (Ootle, while
	// its invoices are held) is still answered above.
	resolveAddress := s.resolveAddress
	if chain != ChainL1 {
		resolveAddress = s.chainResolvers[chain]
	}
	if resolveAddress == nil {
		return nil, false, fmt.Errorf("%w: %q", ErrChainUnavailable, chain)
	}

	id := uuid.New()
	paymentID := id.String()

	address, err := resolveAddress(paymentID)
	if err != nil {
		return nil, false, fmt.Errorf("%w: payment_id %s: %w", ErrAddressUnavailable, paymentID, err)
	}

	tx, err := s.db.Begin(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("invoice: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, orderRef); err != nil {
		return nil, false, fmt.Errorf("invoice: lock order_ref %q: %w", orderRef, err)
	}
	if existing, err := openInvoiceFor(ctx, tx, chain, orderRef, amountUTari); existing != nil || err != nil {
		// Another request created an invoice for this order while the address
		// was being resolved; its invoice is the answer.
		return existing, false, err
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
		Chain:       chain,
	}
	var resource *string // NULL unless an Ootle invoice's resource is known
	if chain == ChainOotle && s.ootleResource != "" {
		inv.OotleResource = s.ootleResource
		resource = &inv.OotleResource
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO invoices (id, payment_id, order_ref, amount_utari, address, status, created_at, expires_at, chain, ootle_resource_address)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
	`, inv.ID, inv.PaymentID, inv.OrderRef, int64(inv.AmountUTari), inv.Address, inv.Status, inv.CreatedAt, inv.ExpiresAt, inv.Chain, resource)
	if err != nil {
		return nil, false, fmt.Errorf("invoice: insert: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, false, fmt.Errorf("invoice: commit: %w", err)
	}

	return &Snapshot{Invoice: inv}, true, nil
}

// openInvoiceFor looks up orderRef's open invoice through db (the pool, or a
// transaction) and decides what it means for a request for amountUTari on chain:
//
//   - (invoice, nil): the request is answered by this invoice;
//   - (invoice, ErrOrderRefConflict): this invoice conflicts with the request.
//     A "pending" invoice already past its expires_at always does
//     (ErrOrderRefOverdue): it is still open, and may yet be confirmed by a payment
//     made on time;
//   - (nil, nil): there is no open invoice, so a new one is to be created;
//   - (nil, other error): the lookup failed.
func openInvoiceFor(ctx context.Context, db queryRower, chain, orderRef string, amountUTari uint64) (*Snapshot, error) {
	existing, err := getActiveSnapshotByOrderRef(ctx, db, orderRef)
	switch {
	case errors.Is(err, ErrNotFound):
		return nil, nil
	case err != nil:
		return nil, fmt.Errorf("invoice: check active order_ref %q: %w", orderRef, err)
	}

	inv := existing.Invoice
	switch {
	case inv.Status == StatusPending && time.Now().After(inv.ExpiresAt):
		return existing, fmt.Errorf("%w: order_ref %q, invoice %s expired at %s and is waiting to be closed", ErrOrderRefOverdue, orderRef, inv.ID, inv.ExpiresAt.UTC().Format(time.RFC3339))
	case inv.Chain != chain:
		return existing, fmt.Errorf("%w: order_ref %q, existing invoice %s is on chain %q, requested %q", ErrOrderRefConflict, orderRef, inv.ID, inv.Chain, chain)
	case inv.AmountUTari != amountUTari:
		return existing, fmt.Errorf("%w: order_ref %q, existing invoice %s is for %d utari, requested %d", ErrOrderRefConflict, orderRef, inv.ID, inv.AmountUTari, amountUTari)
	}
	return existing, nil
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
// Create runs the same lookup first so a lost-response retry from the cart plugin doesn't
// mint a second invoice/address for the same order. "Most recent" (ORDER BY
// created_at DESC LIMIT 1) matters only in the pathological case of more than one
// non-terminal row somehow existing for the same orderRef (e.g. a race between two
// concurrent Create calls before either transitions to terminal — see this
// package's migrations/0004_order_ref_active_index.up.sql doc comment for why that
// race is accepted rather than closed with a DB-level uniqueness constraint); the
// normal case is at most one non-terminal row per orderRef.
func (s *Store) GetActiveByOrderRef(ctx context.Context, orderRef string) (*Invoice, error) {
	snap, err := getActiveSnapshotByOrderRef(ctx, s.db, orderRef)
	if err != nil {
		return nil, err
	}
	return snap.Invoice, nil
}

type queryRower interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func getActiveSnapshotByOrderRef(ctx context.Context, db queryRower, orderRef string) (*Snapshot, error) {
	terminal := make([]string, 0, len(TerminalStatuses))
	for status := range TerminalStatuses {
		terminal = append(terminal, status)
	}

	row := db.QueryRow(ctx, `
		SELECT `+snapshotColumns+`
		FROM invoices
		WHERE order_ref = $1 AND status != ALL($2)
		ORDER BY created_at DESC
		LIMIT 1
	`, orderRef, terminal)
	return scanSnapshot(row)
}

// execer is the subset of *pgxpool.Pool's and pgx.Tx's identical Exec signature this
// package needs — satisfied by both, so updateStatus below can run either as a
// standalone statement against the pool (UpdateStatus) or as one statement inside a
// caller-managed transaction (UpdateStatusTx), sharing the exact same SQL/error
// handling either way.
type execer interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
}

// updateStatus also records when the invoice closed: closed_at is set the first
// time it reaches a terminal status and kept after that, and is NULL while it is
// open. ListClosedPaymentIDsSince keys on it.
func updateStatus(ctx context.Context, db execer, id uuid.UUID, status string, confirmedAt *time.Time) error {
	tag, err := db.Exec(ctx, `
		UPDATE invoices
		SET status = $2, confirmed_at = $3,
		    closed_at = CASE WHEN $4::boolean THEN COALESCE(closed_at, now()) END
		WHERE id = $1
	`, id, status, confirmedAt, TerminalStatuses[status])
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
//
// first_seen_at is never stored earlier than the invoice's created_at: no payment
// to an invoice can have been made before the invoice, and its payment ID, existed.
// The date a caller has can be earlier all the same. An Ootle output the gateway
// finds after a restart is dated from the stored start of the last poll that
// counted, minus the daemon's list lag, which can be before an invoice created
// just before the restart (seen on Esmeralda); a layer-1 payment is dated by the
// wallet's record of it, which is the block's timestamp (a miner may set it
// before the time it mines the block) or the wallet's clock (which may differ from
// the gateway's). This does not change whether a payment is on time: in the gateway
// created_at is always before expires_at (expires_at is created_at plus a TTL of at
// least a minute, config.Load), and even an invoice whose expires_at came first
// (only a test, or a hand edit, can make one) is safe, because the floor is the
// earlier of the two. A date at or before expires_at therefore stays at or before
// it, and a later one is unchanged; and since nothing changes an invoice's
// created_at or expires_at after it is created, that holds whenever it is judged.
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

	// first_seen_at's floor: the earlier of the invoice's created_at and
	// expires_at (see above).
	tag, err := tx.Exec(ctx, `
		INSERT INTO invoice_transactions (invoice_id, tx_id, amount_utari, status, wallet_status, confirmed_at, first_seen_at)
		VALUES ($1, $2, $3, $4::text, $5, CASE WHEN $4::text = $6 THEN now() END,
		        GREATEST(COALESCE($7::timestamptz, now()), (SELECT LEAST(created_at, expires_at) FROM invoices WHERE id = $1)))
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

// ListUnsettledPaymentIDs returns the payment IDs of invoices on chain that have
// at least one recorded transaction still "seen" (known to the wallet but not yet
// counted as confirmed), whatever the invoice's own status — including closed
// invoices, where such a transaction is a late payment or an overpayment waiting to
// confirm.
func (s *Store) ListUnsettledPaymentIDs(ctx context.Context, chain string) ([]string, error) {
	rows, err := s.db.Query(ctx, `
		SELECT DISTINCT i.payment_id
		FROM invoices i
		JOIN invoice_transactions t ON t.invoice_id = i.id
		WHERE i.chain = $1 AND t.status = $2
		ORDER BY i.payment_id
	`, chain, StatusSeen)
	if err != nil {
		return nil, fmt.Errorf("invoice: list unsettled payment ids: %w", err)
	}
	defer rows.Close()

	var out []string
	for rows.Next() {
		var paymentID string
		if err := rows.Scan(&paymentID); err != nil {
			return nil, fmt.Errorf("invoice: list unsettled payment ids: scan: %w", err)
		}
		out = append(out, paymentID)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("invoice: list unsettled payment ids: rows: %w", err)
	}
	return out, nil
}

// TransactionStatus returns the status the ledger holds for transaction txID of
// invoiceID, or ErrNotFound if it has none. A confirmed transaction keeps that
// status whatever is recorded for it later (RecordTransactionTx), so this says
// whether a transaction now recorded as rejected was counted before.
func (s *Store) TransactionStatus(ctx context.Context, invoiceID uuid.UUID, txID string) (string, error) {
	var status string
	err := s.db.QueryRow(ctx, `SELECT status FROM invoice_transactions WHERE invoice_id = $1 AND tx_id = $2`, invoiceID, txID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("invoice: transaction status: %w", err)
	}
	return status, nil
}

// LedgerRow is what the ledger (invoice_transactions) holds for one transaction of
// an invoice: the gateway's status for it (StatusSeen, StatusConfirmed or
// StatusRejected) and the wallet's status text recorded beside it.
type LedgerRow struct {
	Status       string
	WalletStatus string
}

// LedgerRowTx returns the ledger row of transaction txID of invoiceID, read inside
// tx, or nil if the ledger has none. Only a missing row gives nil: any other
// failure is an error, so a caller deciding what to record for a transaction from
// its row never takes a read that failed for a transaction the ledger has not seen.
// Callers must hold the invoice's row lock in tx (GetByPaymentIDForUpdateTx), so
// the row cannot change before they record what they decide.
func (s *Store) LedgerRowTx(ctx context.Context, tx pgx.Tx, invoiceID uuid.UUID, txID string) (*LedgerRow, error) {
	var row LedgerRow
	err := tx.QueryRow(ctx, `SELECT status, wallet_status FROM invoice_transactions WHERE invoice_id = $1 AND tx_id = $2`, invoiceID, txID).Scan(&row.Status, &row.WalletStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("invoice: read ledger row: %w", err)
	}
	return &row, nil
}

// KnownPaymentIDs reports which of paymentIDs are the payment ID of an invoice in
// this database, on either chain, in one query: the Ootle poller asks it for a
// batch of listed outputs at a time, so that an output whose payment ID matches no
// invoice (anyone can tag outputs to the merchant's account with made-up IDs)
// costs no database transaction of its own.
func (s *Store) KnownPaymentIDs(ctx context.Context, paymentIDs []string) (map[string]bool, error) {
	known := make(map[string]bool, len(paymentIDs))
	if len(paymentIDs) == 0 {
		return known, nil
	}
	rows, err := s.db.Query(ctx, `SELECT payment_id FROM invoices WHERE payment_id = ANY($1::text[])`, paymentIDs)
	if err != nil {
		return nil, fmt.Errorf("invoice: look up payment ids: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var paymentID string
		if err := rows.Scan(&paymentID); err != nil {
			return nil, fmt.Errorf("invoice: look up payment ids: scan: %w", err)
		}
		known[paymentID] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("invoice: look up payment ids: rows: %w", err)
	}
	return known, nil
}

// ListClosedPaymentIDsSince returns the payment IDs of closed (terminal) invoices
// on chain that closed, or whose expires_at passed, after since: the later of
// closed_at and expires_at is after since. Oldest first. It feeds the look-back
// that catches payments to recently closed invoices that the live event stream
// missed. closed_at matters because expiry waits for the wallet: an unpaid invoice
// can be closed long after its expires_at (for as long as the wallet is down,
// stuck or catching up), and a payment to it from a stale checkout page must
// still be looked for. expires_at matters for one cancelled or confirmed early,
// which a customer can still pay until its deadline, and for invoices closed
// before closed_at was recorded (NULL, which GREATEST ignores).
func (s *Store) ListClosedPaymentIDsSince(ctx context.Context, chain string, since time.Time) ([]string, error) {
	terminal := make([]string, 0, len(TerminalStatuses))
	for status := range TerminalStatuses {
		terminal = append(terminal, status)
	}
	rows, err := s.db.Query(ctx, `
		SELECT payment_id
		FROM invoices
		WHERE chain = $1 AND status = ANY($2) AND GREATEST(expires_at, closed_at) > $3
		ORDER BY GREATEST(expires_at, closed_at) ASC
	`, chain, terminal, since)
	if err != nil {
		return nil, fmt.Errorf("invoice: list closed payment ids: %w", err)
	}
	defer rows.Close()

	var out []string
	for rows.Next() {
		var paymentID string
		if err := rows.Scan(&paymentID); err != nil {
			return nil, fmt.Errorf("invoice: list closed payment ids: scan: %w", err)
		}
		out = append(out, paymentID)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("invoice: list closed payment ids: rows: %w", err)
	}
	return out, nil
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
	err := row.Scan(&inv.ID, &inv.PaymentID, &inv.OrderRef, &amountUTari, &inv.Address, &inv.Status, &inv.CreatedAt, &inv.ExpiresAt, &inv.ConfirmedAt, &amountReceivedUTari, &inv.Chain, &inv.OotleResource)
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

// scanSnapshot scans a row selected with snapshotColumns.
func scanSnapshot(row rowScanner) (*Snapshot, error) {
	var seen int64
	inv, err := scanInvoice(scanAlso{row: row, extra: []any{&seen}})
	if err != nil {
		return nil, err
	}
	return &Snapshot{Invoice: inv, AmountSeenUTari: uint64(seen)}, nil
}

// scanAlso adds extra destinations after the ones each Scan call passes, so
// scanInvoice can read a row that has more columns than invoiceColumns.
type scanAlso struct {
	row   rowScanner
	extra []any
}

func (s scanAlso) Scan(dest ...any) error {
	all := make([]any, 0, len(dest)+len(s.extra))
	all = append(all, dest...)
	all = append(all, s.extra...)
	return s.row.Scan(all...)
}
