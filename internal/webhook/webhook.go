// Package webhook implements Phase 1b's webhook delivery log (Store, backed by the
// webhook_deliveries table — see internal/db/migrations/0002_webhook_deliveries.up.sql)
// and outbound delivery (Sender, an HMAC-signed HTTP POST to a merchant-configured
// callback URL).
//
// Store and Sender are deliberately separate: Store is pure persistence (no network
// calls), Sender is pure network (no persistence) — the Worker and the admin UI's
// retry route (through the Attempt helper) compose the two rather than either type
// reaching into the other.
package webhook

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jagtech-Services/taripay-gateway/internal/safeurl"
)

// ErrNotFound is returned by GetByID when no matching delivery row exists.
var ErrNotFound = errors.New("webhook: not found")

// ErrNoCallbackURL is returned by Attempt when no callback URL is configured:
// webhook delivery is switched off, so nothing is sent and nothing is recorded.
var ErrNoCallbackURL = errors.New("webhook: no callback URL is configured")

// Status values for the webhook_deliveries.status column.
const (
	StatusPending   = "pending"
	StatusDelivered = "delivered"
	StatusFailed    = "failed"
)

// Delivery mirrors the `webhook_deliveries` table (see
// internal/db/migrations/0002_webhook_deliveries.up.sql and
// 0006_webhook_delivery_queue.up.sql).
type Delivery struct {
	ID        uuid.UUID
	InvoiceID uuid.UUID
	// CallbackURL describes the callback URL that was configured when the webhook
	// was queued: its scheme, host and port and a fingerprint
	// (safeurl.Describe), never the URL itself, which may carry credentials in
	// its path, query or user information. Rows queued before migration 0011 hold
	// a fingerprint alone. It is history only: every attempt goes to the callback
	// URL configured at the time of the attempt (see Worker.WithCallbackURL and
	// Attempt).
	CallbackURL  string
	Payload      []byte
	Status       string
	Attempts     int
	LastError    *string
	ResponseCode *int
	CreatedAt    time.Time
	DeliveredAt  *time.Time
	// NextAttemptAt is when the delivery may next be attempted: the end of its
	// retry backoff, or of the lease of an attempt in flight.
	NextAttemptAt time.Time
}

// Event returns the payload's "event" value (for example "payment.confirmed"), or
// "" if the payload has none.
func (d *Delivery) Event() string {
	var p struct {
		Event string `json:"event"`
	}
	if err := json.Unmarshal(d.Payload, &p); err != nil {
		return ""
	}
	return p.Event
}

// PastRetryWindow reports whether the delivery is older than the retry window
// (DefaultRetryMaxAge) at now.
func (d *Delivery) PastRetryWindow(now time.Time) bool {
	return !now.Before(d.CreatedAt.Add(DefaultRetryMaxAge))
}

// RetriesExhausted reports whether the worker has given up on the delivery: it has
// not been delivered, it has been attempted, and it will not be attempted again
// automatically, because it has used DefaultRetryMaxAttempts or because its next
// attempt is scheduled at or after the end of its retry window. Such a delivery can
// still be retried by hand from the admin UI. A delivery that has never been
// attempted is never exhausted: it always gets a first attempt (see ClaimNext).
//
// It depends only on the row, not on the time it is asked: a retry scheduled inside
// the window is still owed, and still made by the worker, even if it falls due when
// the worker is busy or not running and is only made after the window has closed.
// So a delivery only becomes exhausted when an attempt fails (or the lease of a
// claimed attempt that never reported back runs past the window, after a crash),
// and the worker logs a warning at the failed attempt that makes it true.
//
// This is the same rule as ListPage's FilterAbandoned and the negation of what
// ClaimNext treats as retryable for an attempted delivery; keep the three in step.
func (d *Delivery) RetriesExhausted() bool {
	if (d.Status != StatusPending && d.Status != StatusFailed) || d.Attempts == 0 {
		return false
	}
	return d.Attempts >= DefaultRetryMaxAttempts || !d.NextAttemptAt.Before(d.CreatedAt.Add(DefaultRetryMaxAge))
}

// ValidateCallbackURL checks that raw is usable as a webhook callback URL: an
// absolute http:// or https:// URL with a host, without a fragment or an "@" after
// the host (safeurl.ParseHTTP). A value such as "shop.example/webhook" (no scheme)
// would make every send fail. The error is one of a few fixed texts and never
// repeats raw or any part of it: the URL may carry credentials, and net/url's own
// parse errors quote the text they stumbled on, which for a password holding an
// unencoded special character is the password.
func ValidateCallbackURL(raw string) error {
	_, err := safeurl.ParseHTTP(raw)
	return err
}

// Payload is the JSON body POSTed to the merchant's webhook callback URL. Event
// distinguishes what triggered this particular delivery (the Event* constants in
// internal/eventwatcher, e.g. "payment.seen", "payment.confirmed",
// "invoice.expired") since a merchant receives several webhooks for one invoice
// over its life.
//
// No field has omitempty, so every webhook has the same shape: a field that does
// not apply to an event is an empty string or zero. The field names are part of
// the contract with store plugins and are documented in the README;
// TestPayload_FieldNames pins them.
type Payload struct {
	InvoiceID   string `json:"invoice_id"`
	PaymentID   string `json:"payment_id"`
	OrderRef    string `json:"order_ref"`
	Status      string `json:"status"`
	AmountUTari uint64 `json:"amount_utari"`
	// TxID is the transaction that caused the event; empty for events not caused
	// by a transaction ("invoice.expired", "invoice.cancelled").
	TxID string `json:"tx_id"`
	// ConfirmedAt is when the invoice was confirmed (RFC 3339). It is set on the
	// event that confirmed the invoice and empty on every other event.
	ConfirmedAt string `json:"confirmed_at"`
	Event       string `json:"event"`

	// Chain is the network the invoice is paid on: "l1" or "ootle".
	Chain string `json:"chain"`

	// AmountReceivedUTari is the cumulative confirmed amount received so far for
	// this invoice (invoice.Invoice.AmountReceivedUTari when the webhook was
	// queued), alongside AmountUTari above, which remains the *invoiced* amount.
	// It is 0, and still present, until a confirmed payment has been received.
	AmountReceivedUTari uint64 `json:"amount_received_utari"`

	// DeliveryID identifies this webhook. It is the same on every retry of the
	// same webhook, and it is inside the signed body, so a receiver can use it to
	// ignore a webhook it has already processed (retries, or a replayed request).
	DeliveryID string `json:"delivery_id"`
	// CreatedAt is when the event happened (RFC 3339, UTC) — not when this
	// particular attempt was sent.
	CreatedAt string `json:"created_at"`
}

// Store wraps a *pgxpool.Pool with this package's webhook-delivery persistence
// operations.
type Store struct {
	db *pgxpool.Pool
}

// NewStore builds a Store backed by db.
func NewStore(db *pgxpool.Pool) *Store {
	return &Store{db: db}
}

// Create inserts a new pending delivery row for invoiceID and returns the resulting
// Delivery (id/status/attempts/created_at all populated as inserted).
func (s *Store) Create(ctx context.Context, invoiceID uuid.UUID, callbackURL string, payload []byte) (*Delivery, error) {
	return createDelivery(ctx, s.db, invoiceID, callbackURL, payload)
}

// CreateTx is Create run inside a caller-managed transaction tx instead of against
// this Store's own pool directly. Added for the webhook-delivery-reliability fix
// (task brief part 2, item 1): internal/eventwatcher's updateStatusAndCreateDelivery
// composes this with invoice.Store.UpdateStatusTx inside one pgx.Tx so the invoice
// status transition and its corresponding webhook delivery row commit together or
// not at all — it must be impossible for the invoice to transition without a
// corresponding delivery row existing (even a never-attempted one, for
// the delivery worker to eventually find). tx must have been started against the
// same underlying database this Store's pool points at (true for every call site in
// this repo; see invoice.Store.Pool's doc comment).
func (s *Store) CreateTx(ctx context.Context, tx pgx.Tx, invoiceID uuid.UUID, callbackURL string, payload []byte) (*Delivery, error) {
	return createDelivery(ctx, tx, invoiceID, callbackURL, payload)
}

// execer is the subset of *pgxpool.Pool's and pgx.Tx's identical Exec signature this
// package needs — satisfied by both, so createDelivery below can run either as a
// standalone statement against the pool (Create) or as one statement inside a
// caller-managed transaction (CreateTx), sharing the exact same SQL/error handling
// either way.
// CreateEventTx is CreateTx for a Payload: it assigns the delivery's ID, stamps
// payload.DeliveryID and payload.CreatedAt with it, and stores the marshalled result.
// This is how every real webhook is queued; Create/CreateTx take raw bytes for tests
// and tools that need to store an exact body.
func (s *Store) CreateEventTx(ctx context.Context, tx pgx.Tx, invoiceID uuid.UUID, callbackURL string, payload Payload) (*Delivery, error) {
	d := &Delivery{
		ID:          uuid.New(),
		InvoiceID:   invoiceID,
		CallbackURL: callbackURL,
		Status:      StatusPending,
		CreatedAt:   time.Now().UTC(),
	}
	payload.DeliveryID = d.ID.String()
	payload.CreatedAt = d.CreatedAt.Format(time.RFC3339)
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("webhook: marshal payload: %w", err)
	}
	d.Payload = body
	if err := insertDelivery(ctx, tx, d); err != nil {
		return nil, err
	}
	return d, nil
}

// MergeOrCreateEventTx is CreateEventTx for an event that reports a further payment
// and nothing else (payment.underpaid without a change of status, payment.late,
// payment.overpaid), whose payload carries the invoice's running received total. If
// the invoice's most recent delivery is the same event and has not been attempted
// yet, that delivery is brought up to date instead: it gets payload, keeping its own
// delivery_id, and created_at becomes now. Otherwise a delivery is queued as
// CreateEventTx does.
//
// Without it, every confirmed transaction on such an invoice queued a webhook of its
// own, and the single worker sends deliveries in order across all invoices: anyone
// holding an invoice address (any shopper) could queue thousands of dust payments'
// webhooks ahead of every other customer's payment.confirmed. Merged, an invoice has
// at most one such delivery waiting behind one in flight, however many payments
// arrive. Only the most recent delivery is merged into, so an invoice's webhooks keep
// their order; and a delivery already claimed for sending (attempts > 0) is never
// changed, since the store may have received it.
//
// The caller must hold the invoice's row lock in tx (as every caller that queues a
// webhook does), so deliveries for one invoice are never queued concurrently. The
// delivery found is locked FOR UPDATE: ClaimNext skips it while tx is open, and if a
// claim already holds it, this waits and then sees it attempted.
func (s *Store) MergeOrCreateEventTx(ctx context.Context, tx pgx.Tx, invoiceID uuid.UUID, callbackURL string, payload Payload) (*Delivery, error) {
	var (
		id       uuid.UUID
		status   string
		attempts int
		event    *string
	)
	err := tx.QueryRow(ctx, `
		SELECT id, status, attempts, payload->>'event'
		FROM webhook_deliveries
		WHERE invoice_id = $1
		ORDER BY seq DESC
		LIMIT 1
		FOR UPDATE
	`, invoiceID).Scan(&id, &status, &attempts, &event)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return nil, fmt.Errorf("webhook: find a delivery to merge into: %w", err)
	case status == StatusPending && attempts == 0 && event != nil && *event == payload.Event:
		now := time.Now().UTC()
		payload.DeliveryID = id.String()
		payload.CreatedAt = now.Format(time.RFC3339)
		body, err := json.Marshal(payload)
		if err != nil {
			return nil, fmt.Errorf("webhook: marshal payload: %w", err)
		}
		d, err := scanDelivery(tx.QueryRow(ctx, `
			UPDATE webhook_deliveries
			SET payload = $2::jsonb, created_at = $3
			WHERE id = $1 AND status = $4 AND attempts = 0
			RETURNING `+deliveryColumns+`
		`, id, string(body), now, StatusPending))
		if !errors.Is(err, ErrNotFound) {
			if err != nil {
				return nil, fmt.Errorf("webhook: merge into delivery %s: %w", id, err)
			}
			return d, nil
		}
	}
	return s.CreateEventTx(ctx, tx, invoiceID, callbackURL, payload)
}

type execer interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
}

func createDelivery(ctx context.Context, db execer, invoiceID uuid.UUID, callbackURL string, payload []byte) (*Delivery, error) {
	d := &Delivery{
		ID:          uuid.New(),
		InvoiceID:   invoiceID,
		CallbackURL: callbackURL,
		Payload:     payload,
		Status:      StatusPending,
		Attempts:    0,
		CreatedAt:   time.Now().UTC(),
	}

	// payload is inserted via an explicit ::jsonb cast on the placeholder rather
	// than relying on pgx's driver-level type inference for a []byte parameter
	// against a jsonb column (which otherwise risks being sent as bytea and
	// rejected by Postgres) — string(payload) is safe here since payload is
	// always valid UTF-8 JSON produced by json.Marshal in this package's callers.
	if err := insertDelivery(ctx, db, d); err != nil {
		return nil, err
	}
	return d, nil
}

// insertDelivery stores d, with d.CallbackURL replaced by its description
// (safeurl.Describe): the database, its backups and anyone who can read them must
// not get the callback URL's credentials.
func insertDelivery(ctx context.Context, db execer, d *Delivery) error {
	d.CallbackURL = safeurl.Describe(d.CallbackURL)
	_, err := db.Exec(ctx, `
		INSERT INTO webhook_deliveries (id, invoice_id, callback_url, payload, status, attempts, created_at)
		VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7)
	`, d.ID, d.InvoiceID, d.CallbackURL, string(d.Payload), d.Status, d.Attempts, d.CreatedAt)
	if err != nil {
		return fmt.Errorf("webhook: insert: %w", err)
	}
	return nil
}

// deliveryColumns is the column list scanDelivery expects, in its order.
const deliveryColumns = `id, invoice_id, callback_url, payload, status, attempts, last_error, response_code, created_at, delivered_at, next_attempt_at`

// GetByID looks up a delivery by its primary key. Returns ErrNotFound if no such row
// exists.
func (s *Store) GetByID(ctx context.Context, id uuid.UUID) (*Delivery, error) {
	row := s.db.QueryRow(ctx, `
		SELECT `+deliveryColumns+`
		FROM webhook_deliveries WHERE id = $1
	`, id)
	return scanDelivery(row)
}

// ListRecent returns the most recently created deliveries, newest first, capped at
// limit rows.
func (s *Store) ListRecent(ctx context.Context, limit int) ([]*Delivery, error) {
	rows, err := s.db.Query(ctx, `
		SELECT `+deliveryColumns+`
		FROM webhook_deliveries
		ORDER BY created_at DESC
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, fmt.Errorf("webhook: list recent: %w", err)
	}
	return collectDeliveries(rows, "list recent")
}

// FilterAbandoned is a ListPage filter, alongside the Status values: deliveries
// the worker has given up on (see Delivery.RetriesExhausted).
const FilterAbandoned = "abandoned"

// abandonedWhere is the SQL condition that selects abandoned deliveries, the same
// rule as Delivery.RetriesExhausted and the negation of ClaimNext's retryable
// condition for an attempted delivery (keep the three in step). Its placeholders
// are $1 to $4, filled by abandonedArgs.
const abandonedWhere = `status IN ($1, $2) AND attempts > 0 AND (
	attempts >= $3
	OR next_attempt_at >= created_at + make_interval(secs => $4::float8))`

func abandonedArgs() []any {
	return []any{StatusPending, StatusFailed, DefaultRetryMaxAttempts, DefaultRetryMaxAge.Seconds()}
}

// CountAbandoned returns how many deliveries have been abandoned (see
// FilterAbandoned).
func (s *Store) CountAbandoned(ctx context.Context) (int, error) {
	var n int
	if err := s.db.QueryRow(ctx, `SELECT count(*) FROM webhook_deliveries WHERE `+abandonedWhere, abandonedArgs()...).Scan(&n); err != nil {
		return 0, fmt.Errorf("webhook: count abandoned: %w", err)
	}
	return n, nil
}

// ListPage returns one page of deliveries, newest first. filter is "" (every
// delivery), one of the Status values, or FilterAbandoned. Any other filter value
// matches nothing, like invoice.Store.ListPage's status filter. limit <= 0 means
// no limit.
func (s *Store) ListPage(ctx context.Context, filter string, limit, offset int) ([]*Delivery, error) {
	query := `SELECT ` + deliveryColumns + ` FROM webhook_deliveries`
	var args []any
	switch filter {
	case "":
	case FilterAbandoned:
		args = abandonedArgs()
		query += ` WHERE ` + abandonedWhere
	default:
		args = append(args, filter)
		query += ` WHERE status = $1`
	}
	query += ` ORDER BY created_at DESC, seq DESC`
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
		return nil, fmt.Errorf("webhook: list page: %w", err)
	}
	return collectDeliveries(rows, "list page")
}

func collectDeliveries(rows pgx.Rows, what string) ([]*Delivery, error) {
	defer rows.Close()
	var out []*Delivery
	for rows.Next() {
		d, err := scanDelivery(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("webhook: %s: rows: %w", what, err)
	}
	return out, nil
}

// MarkDelivered records a successful delivery: status -> delivered, response_code set,
// delivered_at set to now(). Returns ErrNotFound if no such row exists.
func (s *Store) MarkDelivered(ctx context.Context, id uuid.UUID, responseCode int) error {
	tag, err := s.db.Exec(ctx, `
		UPDATE webhook_deliveries
		SET status = $2, response_code = $3, delivered_at = now()
		WHERE id = $1
	`, id, StatusDelivered, responseCode)
	if err != nil {
		return fmt.Errorf("webhook: mark delivered: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// MarkFailed records a failed delivery attempt: status -> failed, last_error set, and
// response_code set if statusCode is non-nil (nil for a transport-level failure that
// never got a response at all, e.g. connection refused). delivered_at is left NULL.
// Returns ErrNotFound if no such row exists.
func (s *Store) MarkFailed(ctx context.Context, id uuid.UUID, statusCode *int, errMsg string) error {
	_, err := s.markFailed(ctx, id, statusCode, errMsg)
	return err
}

// markFailed is MarkFailed, also returning the delivery's new next_attempt_at (when
// its retry backoff ends).
func (s *Store) markFailed(ctx context.Context, id uuid.UUID, statusCode *int, errMsg string) (time.Time, error) {
	var nextAttemptAt time.Time
	err := s.db.QueryRow(ctx, `
		UPDATE webhook_deliveries
		SET status = $2, response_code = $3, last_error = $4,
		    next_attempt_at = now() + make_interval(secs => LEAST($6::float8, $5::float8 * power(2, GREATEST(attempts - 1, 0))))
		WHERE id = $1
		RETURNING next_attempt_at
	`, id, StatusFailed, statusCode, errMsg, RetryBackoffBase.Seconds(), RetryBackoffMax.Seconds()).Scan(&nextAttemptAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return time.Time{}, ErrNotFound
		}
		return time.Time{}, fmt.Errorf("webhook: mark failed: %w", err)
	}
	return nextAttemptAt, nil
}

// IncrementAttempts bumps a delivery's attempts counter by one. Called once per send
// attempt (initial delivery and every manual retry), independent of the outcome.
// Returns ErrNotFound if no such row exists.
func (s *Store) IncrementAttempts(ctx context.Context, id uuid.UUID) error {
	_, err := s.incrementAttempts(ctx, id)
	return err
}

// incrementAttempts is IncrementAttempts, also returning the row as the increment
// left it. A delivery that has never been attempted can still have a newer event
// merged into it (MergeOrCreateEventTx: its payload and created_at replaced, its
// delivery_id kept) until the increment commits, and none after; so the returned
// payload is the one this attempt must send, whatever the caller loaded earlier.
func (s *Store) incrementAttempts(ctx context.Context, id uuid.UUID) (*Delivery, error) {
	d, err := scanDelivery(s.db.QueryRow(ctx, `
		UPDATE webhook_deliveries SET attempts = attempts + 1 WHERE id = $1 RETURNING `+deliveryColumns, id))
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("webhook: increment attempts: %w", err)
	}
	return d, nil
}

// ClaimNext picks the next delivery that is due, marks it as being attempted, and
// returns it; ErrNotFound means nothing is due.
//
// Claiming increments attempts and pushes next_attempt_at out by lease, so the row
// is not picked again (by this or any other process) while the send is in flight. A
// send that never reports back (a crash mid-send) becomes due again when the lease
// runs out.
//
// A delivery is retryable when it is pending or failed, has attempts left
// (maxAttempts), and either has never been attempted or has its next attempt
// scheduled before the end of its retry window (created_at + maxAge). It is due
// when it is retryable and its next_attempt_at has passed.
//
// A delivery that has never been attempted always gets a first attempt, however old
// it is: otherwise a webhook held back behind an earlier one for the whole of its
// own window (see below), or queued just before a long outage, would be dropped
// without ever being sent.
//
// For an attempted delivery the window is checked against the retry that was
// scheduled, not against the time of the claim. A retry scheduled inside the window
// is still made if it is only claimed after the window has closed (the worker was
// busy with other sends, between polls, or not running). Its failure then schedules
// the next retry past the window, and sendAndRecord logs the delivery as abandoned.
// So the worker never gives up on an attempted delivery without a failed attempt
// that says so; with a claim-time cutoff it would have stopped claiming such a
// delivery silently.
//
// Deliveries for one invoice go out in the order they were created: a delivery is
// held back while an earlier one for the same invoice is still retryable, so a
// store never sees "confirmed" before the "seen" that preceded it. An earlier
// delivery that has run out of attempts or retry window no longer holds anything
// back.
//
// The retryable condition here, for an attempted delivery, is the negation of
// Delivery.RetriesExhausted and abandonedWhere; keep the three in step.
func (s *Store) ClaimNext(ctx context.Context, maxAge time.Duration, maxAttempts int, lease time.Duration) (*Delivery, error) {
	row := s.db.QueryRow(ctx, `
		UPDATE webhook_deliveries
		SET attempts = attempts + 1,
		    next_attempt_at = now() + make_interval(secs => $5::float8)
		WHERE id = (
			SELECT c.id
			FROM webhook_deliveries c
			WHERE c.status IN ($1, $2)
			  AND c.next_attempt_at <= now()
			  AND c.attempts < $3
			  AND (c.attempts = 0 OR c.next_attempt_at < c.created_at + make_interval(secs => $4::float8))
			  AND NOT EXISTS (
				SELECT 1 FROM webhook_deliveries e
				WHERE e.invoice_id = c.invoice_id
				  AND e.seq < c.seq
				  AND e.status IN ($1, $2)
				  AND e.attempts < $3
				  AND (e.attempts = 0 OR e.next_attempt_at < e.created_at + make_interval(secs => $4::float8))
			  )
			ORDER BY c.seq
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		)
		RETURNING `+deliveryColumns+`
	`, StatusPending, StatusFailed, maxAttempts, maxAge.Seconds(), lease.Seconds())
	return scanDelivery(row)
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanDelivery(row rowScanner) (*Delivery, error) {
	var d Delivery
	err := row.Scan(&d.ID, &d.InvoiceID, &d.CallbackURL, &d.Payload, &d.Status, &d.Attempts, &d.LastError, &d.ResponseCode, &d.CreatedAt, &d.DeliveredAt, &d.NextAttemptAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("webhook: scan: %w", err)
	}
	return &d, nil
}

// SenderInterface is the subset of *Sender's behavior internal/eventwatcher and
// cmd/gateway's admin retry route need. Defined here (rather than those packages
// depending on the concrete *Sender directly) so tests can inject a spy that records
// calls without performing real HTTP requests — *Sender satisfies this trivially,
// since its Send method already matches this exact signature.
type SenderInterface interface {
	Send(ctx context.Context, callbackURL string, payload []byte) (statusCode int, err error)
}

// Sender POSTs webhook payloads to merchant callback URLs, HMAC-signing each one.
type Sender struct {
	httpClient *http.Client
	hmacSecret string
}

// NewSender builds a Sender that signs outgoing payloads with hmacSecret and uses a
// 10s request timeout — long enough for a merchant's plugin to do its own signature
// verification and a small amount of work, short enough that one slow/unreachable
// merchant endpoint can't stall the event-watcher loop indefinitely.
//
// The Sender never follows redirects. Go's client would repeat a POST answered
// with 301, 302 or 303 as a GET without the body, so the store would receive an
// empty request that could still be answered 2xx and recorded as delivered, and a
// 307 or 308 would re-send the signed body to whatever host the Location header
// names. Instead the 3xx itself is the result: a failed attempt, retried and shown
// in the admin UI, until the callback URL is set to the address the store answers
// on directly.
func NewSender(hmacSecret string) *Sender {
	return &Sender{
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		hmacSecret: hmacSecret,
	}
}

// Send POSTs payload to callbackURL with an X-TariPay-Signature header
// ("sha256=<hex HMAC-SHA256 of payload using hmacSecret>") and
// Content-Type: application/json. Returns the response status code on any completed
// HTTP round trip (2xx or not, including a redirect, which is not followed —
// deciding what to do with a non-2xx is the caller's job, see sendAndRecord below)
// and a non-nil error only on a transport-level failure (DNS, connection refused,
// timeout) where no status code was ever obtained. The error does not include
// callbackURL, because it is stored on the delivery row and logged, and the URL may
// carry credentials.
//
// Constant-time comparison of the signature is the RECEIVING side's job (the WooCommerce
// plugin, built separately) — this method only needs to compute the HMAC correctly on
// the sending side, which crypto/hmac + crypto/sha256 already does safely.
func (s *Sender) Send(ctx context.Context, callbackURL string, payload []byte) (int, error) {
	mac := hmac.New(sha256.New, []byte(s.hmacSecret))
	mac.Write(payload)
	signature := hex.EncodeToString(mac.Sum(nil))

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, callbackURL, bytes.NewReader(payload))
	if err != nil {
		// Not err: net/url's parse errors quote part of the URL (see
		// ValidateCallbackURL, which the gateway checks it with at startup).
		return 0, errors.New("webhook: build request: the callback URL is not a valid URL")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-TariPay-Signature", "sha256="+signature)

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return 0, fmt.Errorf("webhook: send: %w", withoutURL(err))
	}
	defer resp.Body.Close() //nolint:errcheck // best-effort close on an already-completed response; failure here is inconsequential.
	// Drain and discard the response body so the connection can be reused by the
	// underlying transport; we don't care about the merchant endpoint's response
	// content, only its status code.
	_, _ = io.Copy(io.Discard, resp.Body)

	return resp.StatusCode, nil
}

// withoutURL drops the request URL that net/http and net/url put in front of their
// errors (`Post "https://...": dial tcp ...`). The URL is the configured callback
// URL, which the operator already knows, and it may carry credentials that must not
// end up in the log or in the admin UI.
func withoutURL(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return urlErr.Err
	}
	return err
}

// Attempt performs one manual delivery attempt (the admin UI's retry button): it
// increments the delivery's attempt counter, sends it to callbackURL, and records the
// outcome (MarkDelivered on any 2xx response, MarkFailed otherwise — including on a
// transport-level Send error, which is recorded in the store but NOT returned by
// Attempt, since a failed delivery is an expected, fully-handled outcome, not a
// caller bug). Every attempt is logged, as the worker's are.
//
// callbackURL must be the currently configured callback URL, not the one stored on
// the delivery row: a retry has to follow a change of URL rather than re-deliver
// signed payment data to a stale destination. If it is empty, webhook delivery is
// off: Attempt returns ErrNoCallbackURL and neither sends nor records anything.
//
// What is sent is the delivery as the attempt counter's increment returns it, not
// delivery as the caller loaded it (only its ID is used): a webhook queued for the
// same invoice in between may have been merged into a delivery that had never been
// attempted (MergeOrCreateEventTx), replacing its payload under the same
// delivery_id, and the store, which drops a delivery_id it has already accepted,
// would then never see the newer event.
//
// Attempt's other non-nil return values are infra-level failures — the Store writes
// themselves failing — which callers should log and treat as this attempt's
// bookkeeping being unreliable, not just "the webhook failed".
func Attempt(ctx context.Context, store *Store, sender SenderInterface, delivery *Delivery, callbackURL string) error {
	if callbackURL == "" {
		return ErrNoCallbackURL
	}
	current, err := store.incrementAttempts(ctx, delivery.ID)
	if err != nil {
		return fmt.Errorf("webhook: attempt: increment attempts: %w", err)
	}
	before := *current
	before.Attempts--
	return sendAndRecord(ctx, store, sender, current, callbackURL, current.Attempts, before.RetriesExhausted(), " (manual retry)")
}

// sendAndRecord sends delivery once to callbackURL, records the outcome, and logs
// it. The attempt must already have been counted (incrementAttempts or ClaimNext);
// attempt is its number. A send failure or non-2xx response is not an error here: it
// is recorded on the row, which then becomes due again after its retry backoff.
//
// When a failed attempt leaves the delivery with no automatic retry ahead of it
// (Delivery.RetriesExhausted), the worker has given up on it, and that is logged as
// a warning — once: alreadyAbandoned says whether that was already the case before
// this attempt (a manual retry of an abandoned delivery), so it is not repeated.
// via is appended to the log lines to say who made the attempt.
func sendAndRecord(ctx context.Context, store *Store, sender SenderInterface, delivery *Delivery, callbackURL string, attempt int, alreadyAbandoned bool, via string) error {
	statusCode, sendErr := sender.Send(ctx, callbackURL, delivery.Payload)
	if sendErr == nil && statusCode >= 200 && statusCode < 300 {
		if err := store.MarkDelivered(ctx, delivery.ID, statusCode); err != nil {
			return fmt.Errorf("webhook: attempt: mark delivered: %w", err)
		}
		log.Printf("webhook: %s: delivered on attempt %d%s (HTTP %d)", describe(delivery), attempt, via, statusCode)
		return nil
	}

	var code *int
	var errMsg string
	if sendErr != nil {
		errMsg = sendErr.Error()
	} else {
		code = &statusCode
		errMsg = fmt.Sprintf("non-2xx response: %d", statusCode)
		if statusCode >= 300 && statusCode < 400 {
			errMsg += " (the callback URL redirects; redirects are not followed, so set the callback URL to the address that answers directly)"
		}
	}
	nextAttemptAt, err := store.markFailed(ctx, delivery.ID, code, errMsg)
	if err != nil {
		return fmt.Errorf("webhook: attempt: mark failed after %q: %w", errMsg, err)
	}

	after := *delivery
	after.Status = StatusFailed
	after.Attempts = attempt
	after.NextAttemptAt = nextAttemptAt
	switch {
	case !after.RetriesExhausted():
		log.Printf("webhook: %s: attempt %d failed%s: %s; next retry at %s", describe(delivery), attempt, via, errMsg, nextAttemptAt.UTC().Format(time.RFC3339))
	case alreadyAbandoned:
		log.Printf("webhook: %s: attempt %d failed%s: %s; no automatic retries left", describe(delivery), attempt, via, errMsg)
	default:
		log.Printf("webhook: WARNING: ABANDONED %s after attempt %d%s failed: %s. It will not be retried automatically, because %s. The store has not received this webhook: fix the store's endpoint or the callback URL, then retry it from the admin UI (/admin/webhooks?status=%s)",
			describe(delivery), attempt, via, errMsg, abandonReason(&after, time.Now()), FilterAbandoned)
	}
	return nil
}

// abandonReason says why d, for which RetriesExhausted is true, will not be retried
// automatically; now is when the attempt that made it so failed.
func abandonReason(d *Delivery, now time.Time) string {
	window := fmt.Sprintf("%g-hour retry window", DefaultRetryMaxAge.Hours())
	switch {
	case d.Attempts >= DefaultRetryMaxAttempts:
		return fmt.Sprintf("it has used all %d attempts", DefaultRetryMaxAttempts)
	case d.PastRetryWindow(now):
		return fmt.Sprintf("its %s (counted from when it was queued) has closed", window)
	default:
		return fmt.Sprintf("its %s (counted from when it was queued) closes at %s, before its next retry would be due", window, d.CreatedAt.Add(DefaultRetryMaxAge).UTC().Format(time.RFC3339))
	}
}

// describe names a delivery for log lines.
func describe(d *Delivery) string {
	event := d.Event()
	if event == "" {
		event = "unknown"
	}
	return fmt.Sprintf("delivery %s (invoice %s, event %s)", d.ID, d.InvoiceID, event)
}

// Retry policy. ALL FOUR VALUES ARE PLACEHOLDERS, UNCONFIRMED by the project owner:
// reasonable-sounding guesses, not settled policy.
//
// A failed delivery is retried with exponential backoff: RetryBackoffBase after the
// first failure, doubling each time, capped at RetryBackoffMax. Retrying stops when
// a failure would schedule the next retry DefaultRetryMaxAge or more after the
// delivery was queued, or when it has used DefaultRetryMaxAttempts, whichever comes
// first. With these values that is roughly 30 attempts over 24 hours (the age limit
// is what normally ends it), so a store that is down for an evening still gets its
// webhooks. A retry scheduled inside the 24 hours is made even if the worker only
// gets to it after they have passed (see ClaimNext), and a delivery that has never
// been attempted (one held back behind an earlier delivery for the same invoice)
// still gets its first attempt after its 24 hours. When the worker gives up on a
// delivery it logs a warning; the delivery stays "failed", is listed under
// "abandoned" on the admin UI's webhook page, and can be retried by hand from there.
const (
	RetryBackoffBase        = 30 * time.Second
	RetryBackoffMax         = time.Hour
	DefaultRetryMaxAge      = 24 * time.Hour
	DefaultRetryMaxAttempts = 40
)

// claimLease is how long a claimed delivery is hidden from other claims while its
// send is in flight. It only needs to exceed the sender's HTTP timeout (10s).
const claimLease = 2 * time.Minute

// DefaultPollInterval is how often a Worker looks for due deliveries when nothing
// has nudged it. New webhooks are sent immediately via Nudge; this interval only
// bounds how late a RETRY can be. PLACEHOLDER, UNCONFIRMED.
const DefaultPollInterval = 15 * time.Second

// Worker sends queued webhook deliveries. It is the only thing that sends webhooks
// (apart from the admin UI's manual retry button): the code that decides a webhook
// is due just writes a delivery row, in the same database transaction as the invoice
// change it reports, and nudges the worker. That keeps slow or failing store
// endpoints from blocking payment processing, and means a webhook cannot be lost
// between the invoice update and the send.
type Worker struct {
	store  *Store
	sender SenderInterface
	nudge  chan struct{}

	// callbackURL is where every delivery is sent; see WithCallbackURL.
	callbackURL string

	// passFailed and passOK are told how each of Run's passes ended; see
	// WithPassReport.
	passFailed func(err error)
	passOK     func()
}

// NewWorker builds a Worker. Call WithCallbackURL on it with the configured callback
// URL: until then delivery is off, and the worker sends nothing.
func NewWorker(store *Store, sender SenderInterface) *Worker {
	return &Worker{store: store, sender: sender, nudge: make(chan struct{}, 1)}
}

// WithCallbackURL makes the worker send every delivery to callbackURL, the callback
// URL configured now, rather than to the URL stored on the delivery row when it was
// queued. Correcting or rotating the callback URL therefore applies to deliveries
// already queued or being retried, and signed payment data is never sent on to an
// address the operator has stopped using.
//
// An empty callbackURL means webhook delivery is off: the worker sends nothing and
// leaves queued deliveries untouched (they are neither attempted nor aged out early;
// once a URL is configured again, a delivery that has never been attempted still
// gets its first attempt, and one with a retry scheduled inside its window still
// gets that retry, see ClaimNext).
//
// There is no fallback to the URL a delivery was queued with: rows hold only a
// description of it (see Delivery.CallbackURL).
func (w *Worker) WithCallbackURL(callbackURL string) *Worker {
	w.callbackURL = callbackURL
	return w
}

// deliveryOff reports whether the worker has no callback URL to send to.
func (w *Worker) deliveryOff() bool {
	return w.callbackURL == ""
}

// WithPassReport makes Run tell failed (with the error) or succeeded how each of
// its passes over the queue ended, instead of logging every failed pass. A pass
// runs every interval and on every nudge, so while the database is down Run would
// otherwise log the same error several times a minute; the gateway passes a log
// that reports a failure when it starts, when it changes and now and then while
// it lasts, and once more when passes succeed again. Each delivery's own attempts
// are still logged one by one (see sendAndRecord). Either function may be nil.
func (w *Worker) WithPassReport(failed func(err error), succeeded func()) *Worker {
	w.passFailed = failed
	w.passOK = succeeded
	return w
}

// reportPass records how one of Run's passes ended: through WithPassReport's
// functions when they are set, otherwise by logging a failure.
func (w *Worker) reportPass(err error) {
	switch {
	case err == nil:
		if w.passOK != nil {
			w.passOK()
		}
	case w.passFailed != nil:
		w.passFailed(err)
	default:
		log.Printf("webhook: worker: %v", err)
	}
}

// Nudge asks the worker to look for due deliveries now. It never blocks; nudges
// that arrive while one is already pending are coalesced.
func (w *Worker) Nudge() {
	select {
	case w.nudge <- struct{}{}:
	default:
	}
}

// Run sends due deliveries until ctx is cancelled: once at start (catching up on
// anything queued while the gateway was down), then on every Nudge and every
// interval. A pass that fails (the queue cannot be read) is logged, or reported
// to WithPassReport's functions when they are set.
//
// At start it logs a warning if any deliveries have been abandoned (see
// Delivery.RetriesExhausted). That repeats the count of deliveries already reported
// one by one, and also covers a delivery whose claimed attempt never reported back
// (the gateway stopped mid-send) with the claim's lease running past the end of its
// retry window, which no attempt has logged. If webhook delivery is off
// (WithCallbackURL with an empty URL), it logs that and returns at once.
func (w *Worker) Run(ctx context.Context, interval time.Duration) {
	if w.deliveryOff() {
		log.Printf("webhook: worker: no callback URL is configured, so webhook delivery is off: queued deliveries are kept and not sent")
		return
	}
	if n, err := w.store.CountAbandoned(ctx); err != nil {
		if ctx.Err() == nil {
			log.Printf("webhook: worker: count abandoned deliveries: %v", err)
		}
	} else if n > 0 {
		log.Printf("webhook: WARNING: abandoned webhook deliveries: %d. The store has not received them and they will not be retried automatically. Review them in the admin UI (/admin/webhooks?status=%s) and retry the ones the store still needs", n, FilterAbandoned)
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		if _, err := w.DeliverDue(ctx); ctx.Err() == nil {
			w.reportPass(err)
		}
		select {
		case <-ctx.Done():
			return
		case <-w.nudge:
		case <-ticker.C:
		}
	}
}

// maxDeliveriesPerPass bounds one DeliverDue call so a large backlog cannot keep it
// from returning; the remainder is picked up on the next pass.
const maxDeliveriesPerPass = 500

// DeliverDue sends every delivery that is currently due, one at a time, and returns
// how many it attempted. Every attempt is logged (see sendAndRecord). It sends and
// claims nothing when webhook delivery is off (see WithCallbackURL).
func (w *Worker) DeliverDue(ctx context.Context) (int, error) {
	if w.deliveryOff() {
		return 0, nil
	}
	attempted := 0
	for attempted < maxDeliveriesPerPass {
		if ctx.Err() != nil {
			return attempted, ctx.Err()
		}
		delivery, err := w.store.ClaimNext(ctx, DefaultRetryMaxAge, DefaultRetryMaxAttempts, claimLease)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				return attempted, nil
			}
			return attempted, fmt.Errorf("claim next delivery: %w", err)
		}
		attempted++
		// ClaimNext has counted this attempt: delivery.Attempts is its number. Only
		// retryable deliveries are claimed, so it was not abandoned before.
		if err := sendAndRecord(ctx, w.store, w.sender, delivery, w.callbackURL, delivery.Attempts, false, ""); err != nil {
			log.Printf("webhook: worker: %s: %v", describe(delivery), err)
		}
	}
	return attempted, nil
}
