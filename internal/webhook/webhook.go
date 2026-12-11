// Package webhook implements Phase 1b's webhook delivery log (Store, backed by the
// webhook_deliveries table — see internal/db/migrations/0002_webhook_deliveries.up.sql)
// and outbound delivery (Sender, an HMAC-signed HTTP POST to a merchant-configured
// callback URL).
//
// Store and Sender are deliberately separate: Store is pure persistence (no network
// calls), Sender is pure network (no persistence) — internal/eventwatcher and
// cmd/gateway's admin retry route both compose the two via the Attempt helper below
// rather than either type reaching into the other.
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
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrNotFound is returned by GetByID when no matching delivery row exists.
var ErrNotFound = errors.New("webhook: not found")

// Status values for the webhook_deliveries.status column.
const (
	StatusPending   = "pending"
	StatusDelivered = "delivered"
	StatusFailed    = "failed"
)

// Delivery mirrors the `webhook_deliveries` table (see
// internal/db/migrations/0002_webhook_deliveries.up.sql).
type Delivery struct {
	ID           uuid.UUID
	InvoiceID    uuid.UUID
	CallbackURL  string
	Payload      []byte
	Status       string
	Attempts     int
	LastError    *string
	ResponseCode *int
	CreatedAt    time.Time
	DeliveredAt  *time.Time
}

// Payload is the JSON body shape POSTed to a merchant's webhook callback URL, per the
// task brief's "Webhook payload JSON shape" spec. Event distinguishes what triggered
// this particular delivery (the Event* constants in internal/eventwatcher, e.g.
// "payment.seen", "payment.confirmed", "invoice.expired") since a merchant receives
// several webhooks for one invoice over its life. TxID is empty for events not
// caused by a transaction ("invoice.expired").
type Payload struct {
	InvoiceID   string `json:"invoice_id"`
	PaymentID   string `json:"payment_id"`
	OrderRef    string `json:"order_ref"`
	Status      string `json:"status"`
	AmountUTari uint64 `json:"amount_utari"`
	TxID        string `json:"tx_id"`
	ConfirmedAt string `json:"confirmed_at,omitempty"`
	Event       string `json:"event"`

	// Chain is the network the invoice is paid on: "l1" or "ootle".
	Chain string `json:"chain,omitempty"`

	// AmountReceivedUTari is a C2-fix addition (task brief "fix C2 and add
	// auth", part 1): the cumulative amount actually received so far for this
	// invoice (invoice.Invoice.AmountReceivedUTari at the time this webhook
	// fired), alongside AmountUTari above which remains the *invoiced* amount.
	// Only meaningfully populated for "payment.underpaid" (and any subsequent
	// "payment.confirmed" that followed an underpayment) — it lets the
	// merchant's plugin show both numbers (invoiced vs. received) rather than
	// just "something went wrong".
	AmountReceivedUTari uint64 `json:"amount_received_utari,omitempty"`

	// DeliveryID identifies this webhook. It is the same on every retry of the
	// same webhook, and it is inside the signed body, so a receiver can use it to
	// ignore a webhook it has already processed (retries, or a replayed request).
	DeliveryID string `json:"delivery_id,omitempty"`
	// CreatedAt is when the event happened (RFC 3339, UTC) — not when this
	// particular attempt was sent.
	CreatedAt string `json:"created_at,omitempty"`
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

func insertDelivery(ctx context.Context, db execer, d *Delivery) error {
	_, err := db.Exec(ctx, `
		INSERT INTO webhook_deliveries (id, invoice_id, callback_url, payload, status, attempts, created_at)
		VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7)
	`, d.ID, d.InvoiceID, d.CallbackURL, string(d.Payload), d.Status, d.Attempts, d.CreatedAt)
	if err != nil {
		return fmt.Errorf("webhook: insert: %w", err)
	}
	return nil
}

// GetByID looks up a delivery by its primary key. Returns ErrNotFound if no such row
// exists.
func (s *Store) GetByID(ctx context.Context, id uuid.UUID) (*Delivery, error) {
	row := s.db.QueryRow(ctx, `
		SELECT id, invoice_id, callback_url, payload, status, attempts, last_error, response_code, created_at, delivered_at
		FROM webhook_deliveries WHERE id = $1
	`, id)
	return scanDelivery(row)
}

// ListRecent returns the most recently created deliveries, newest first, capped at
// limit rows.
func (s *Store) ListRecent(ctx context.Context, limit int) ([]*Delivery, error) {
	rows, err := s.db.Query(ctx, `
		SELECT id, invoice_id, callback_url, payload, status, attempts, last_error, response_code, created_at, delivered_at
		FROM webhook_deliveries
		ORDER BY created_at DESC
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, fmt.Errorf("webhook: list recent: %w", err)
	}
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
		return nil, fmt.Errorf("webhook: list recent: rows: %w", err)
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
	tag, err := s.db.Exec(ctx, `
		UPDATE webhook_deliveries
		SET status = $2, response_code = $3, last_error = $4,
		    next_attempt_at = now() + make_interval(secs => LEAST($6::float8, $5::float8 * power(2, GREATEST(attempts - 1, 0))))
		WHERE id = $1
	`, id, StatusFailed, statusCode, errMsg, RetryBackoffBase.Seconds(), RetryBackoffMax.Seconds())
	if err != nil {
		return fmt.Errorf("webhook: mark failed: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// IncrementAttempts bumps a delivery's attempts counter by one. Called once per send
// attempt (initial delivery and every manual retry), independent of the outcome.
// Returns ErrNotFound if no such row exists.
func (s *Store) IncrementAttempts(ctx context.Context, id uuid.UUID) error {
	tag, err := s.db.Exec(ctx, `
		UPDATE webhook_deliveries SET attempts = attempts + 1 WHERE id = $1
	`, id)
	if err != nil {
		return fmt.Errorf("webhook: increment attempts: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// ClaimNext picks the next delivery that is due, marks it as being attempted, and
// returns it; ErrNotFound means nothing is due.
//
// Claiming increments attempts and pushes next_attempt_at out by lease, so the row
// is not picked again (by this or any other process) while the send is in flight. A
// send that never reports back (a crash mid-send) becomes due again when the lease
// runs out.
//
// A delivery is due when it is pending or failed, its next_attempt_at has passed, it
// has attempts left (maxAttempts) and it is younger than maxAge. Deliveries for one
// invoice go out in the order they were created: a delivery is held back while an
// earlier one for the same invoice is still retryable, so a store never sees
// "confirmed" before the "seen" that preceded it. An earlier delivery that has run
// out of attempts or age no longer holds anything back.
func (s *Store) ClaimNext(ctx context.Context, maxAge time.Duration, maxAttempts int, lease time.Duration) (*Delivery, error) {
	cutoff := time.Now().UTC().Add(-maxAge)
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
			  AND c.created_at > $4
			  AND NOT EXISTS (
				SELECT 1 FROM webhook_deliveries e
				WHERE e.invoice_id = c.invoice_id
				  AND e.seq < c.seq
				  AND e.status IN ($1, $2)
				  AND e.attempts < $3
				  AND e.created_at > $4
			  )
			ORDER BY c.seq
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		)
		RETURNING id, invoice_id, callback_url, payload, status, attempts, last_error, response_code, created_at, delivered_at
	`, StatusPending, StatusFailed, maxAttempts, cutoff, lease.Seconds())
	return scanDelivery(row)
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanDelivery(row rowScanner) (*Delivery, error) {
	var d Delivery
	err := row.Scan(&d.ID, &d.InvoiceID, &d.CallbackURL, &d.Payload, &d.Status, &d.Attempts, &d.LastError, &d.ResponseCode, &d.CreatedAt, &d.DeliveredAt)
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
func NewSender(hmacSecret string) *Sender {
	return &Sender{
		httpClient: &http.Client{Timeout: 10 * time.Second},
		hmacSecret: hmacSecret,
	}
}

// Send POSTs payload to callbackURL with an X-TariPay-Signature header
// ("sha256=<hex HMAC-SHA256 of payload using hmacSecret>") and
// Content-Type: application/json. Returns the response status code on any completed
// HTTP round trip (2xx or not — deciding what to do with a non-2xx is the caller's
// job, see the Attempt helper below) and a non-nil error only on a transport-level
// failure (DNS, connection refused, timeout) where no status code was ever obtained.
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
		return 0, fmt.Errorf("webhook: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-TariPay-Signature", "sha256="+signature)

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return 0, fmt.Errorf("webhook: send: %w", err)
	}
	defer resp.Body.Close() //nolint:errcheck // best-effort close on an already-completed response; failure here is inconsequential.
	// Drain and discard the response body so the connection can be reused by the
	// underlying transport; we don't care about the merchant endpoint's response
	// content, only its status code.
	_, _ = io.Copy(io.Discard, resp.Body)

	return resp.StatusCode, nil
}

// Attempt performs one delivery attempt for delivery: increments its attempt counter,
// sends it via sender, and records the outcome (MarkDelivered on any 2xx response,
// MarkFailed otherwise — including on a transport-level Send error, which is recorded
// in the store but NOT returned by Attempt, since a failed delivery is an expected,
// fully-handled outcome, not a caller bug). Attempt's own (non-nil) return value is
// reserved for infra-level failures — the Store writes themselves failing — which
// callers (internal/eventwatcher, cmd/gateway's admin retry route) should log and treat
// as this attempt's bookkeeping being unreliable, not just "the webhook failed".
//
// This is shared by both the event-watcher's initial delivery attempt and the admin
// UI's manual retry route so the increment/send/mark sequence lives in exactly one
// place.
func Attempt(ctx context.Context, store *Store, sender SenderInterface, delivery *Delivery) error {
	if err := store.IncrementAttempts(ctx, delivery.ID); err != nil {
		return fmt.Errorf("webhook: attempt: increment attempts: %w", err)
	}
	return sendAndRecord(ctx, store, sender, delivery)
}

// sendAndRecord sends delivery once and records the outcome. The attempt must
// already have been counted (IncrementAttempts or ClaimNext). A send failure or
// non-2xx response is not an error here: it is recorded on the row, which then
// becomes due again after its retry backoff.
func sendAndRecord(ctx context.Context, store *Store, sender SenderInterface, delivery *Delivery) error {
	statusCode, err := sender.Send(ctx, delivery.CallbackURL, delivery.Payload)
	if err != nil {
		if markErr := store.MarkFailed(ctx, delivery.ID, nil, err.Error()); markErr != nil {
			return fmt.Errorf("webhook: attempt: mark failed after send error (%v): %w", err, markErr)
		}
		return nil
	}

	if statusCode >= 200 && statusCode < 300 {
		if markErr := store.MarkDelivered(ctx, delivery.ID, statusCode); markErr != nil {
			return fmt.Errorf("webhook: attempt: mark delivered: %w", markErr)
		}
		return nil
	}

	errMsg := fmt.Sprintf("non-2xx response: %d", statusCode)
	if markErr := store.MarkFailed(ctx, delivery.ID, &statusCode, errMsg); markErr != nil {
		return fmt.Errorf("webhook: attempt: mark failed after non-2xx response: %w", markErr)
	}
	return nil
}

// Retry policy. ALL FOUR VALUES ARE PLACEHOLDERS, UNCONFIRMED by the project owner:
// reasonable-sounding guesses, not settled policy.
//
// A failed delivery is retried with exponential backoff: RetryBackoffBase after the
// first failure, doubling each time, capped at RetryBackoffMax. Retrying stops when
// the delivery is older than DefaultRetryMaxAge or has used DefaultRetryMaxAttempts,
// whichever comes first. With these values that is roughly 30 attempts over 24
// hours (the age limit is what normally ends it), so a store that is down for an
// evening still gets its webhooks. After that the delivery stays "failed" and can
// only be retried by hand from the admin UI.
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
}

func NewWorker(store *Store, sender SenderInterface) *Worker {
	return &Worker{store: store, sender: sender, nudge: make(chan struct{}, 1)}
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
// interval.
func (w *Worker) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		if _, err := w.DeliverDue(ctx); err != nil && ctx.Err() == nil {
			log.Printf("webhook: worker: %v", err)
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
// how many it attempted.
func (w *Worker) DeliverDue(ctx context.Context) (int, error) {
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
		if err := sendAndRecord(ctx, w.store, w.sender, delivery); err != nil {
			log.Printf("webhook: worker: delivery %s: %v", delivery.ID, err)
		}
	}
	return attempted, nil
}
