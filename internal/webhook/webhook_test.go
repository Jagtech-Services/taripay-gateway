package webhook

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jagtech-Services/taripay-gateway/internal/db"
	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/safeurl"
)

// testCallbackURL is the callback URL the tests configure, and store on the rows
// they create.
const testCallbackURL = "https://merchant.example/webhook"

// setupStore connects to TARIPAY_TEST_POSTGRES_DSN, migrates a clean schema, creates
// one invoice row (webhook_deliveries.invoice_id has a NOT NULL FK to invoices), and
// returns a webhook Store plus that invoice's ID for tests to reference. Skips the
// calling test if no live Postgres DSN is configured — same convention as
// internal/invoice/invoice_test.go's setupStore.
func setupStore(t *testing.T) (*Store, uuid.UUID) {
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

	invoiceStore := invoice.NewStore(pool, func(paymentID string) (string, error) {
		return "fake-address-for-" + paymentID, nil
	})
	inv, err := invoiceStore.Create(ctx, "order-webhook-test", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create fixture invoice: %v", err)
	}

	return NewStore(pool), inv.ID
}

func TestStore_CreateAndGetByID(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()

	payload := []byte(`{"event":"payment.seen"}`)
	d, err := s.Create(ctx, invoiceID, "https://merchant.example/webhook", payload)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if d.Status != StatusPending {
		t.Errorf("Status = %q, want %q", d.Status, StatusPending)
	}
	if d.Attempts != 0 {
		t.Errorf("Attempts = %d, want 0", d.Attempts)
	}

	got, err := s.GetByID(ctx, d.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.InvoiceID != invoiceID {
		t.Errorf("InvoiceID = %v, want %v", got.InvoiceID, invoiceID)
	}
	if want := safeurl.Describe("https://merchant.example/webhook"); got.CallbackURL != want {
		t.Errorf("CallbackURL = %q, want %q", got.CallbackURL, want)
	}
	// Postgres's jsonb column normalizes whitespace on round-trip (e.g. adds a
	// space after ":"), so compare semantically rather than as exact bytes.
	var gotParsed, wantParsed any
	if err := json.Unmarshal(got.Payload, &gotParsed); err != nil {
		t.Fatalf("unmarshal got.Payload: %v", err)
	}
	if err := json.Unmarshal(payload, &wantParsed); err != nil {
		t.Fatalf("unmarshal want payload: %v", err)
	}
	if !reflect.DeepEqual(gotParsed, wantParsed) {
		t.Errorf("Payload = %s, want (semantically) %s", got.Payload, payload)
	}
}

func TestStore_GetByID_NotFound(t *testing.T) {
	s, _ := setupStore(t)
	ctx := context.Background()

	_, err := s.GetByID(ctx, uuid.New())
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("GetByID() error = %v, want ErrNotFound", err)
	}
}

func TestStore_ListRecent(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()

	var ids []uuid.UUID
	for i := 0; i < 3; i++ {
		d, err := s.Create(ctx, invoiceID, "https://merchant.example/webhook", []byte(`{}`))
		if err != nil {
			t.Fatalf("Create() error = %v", err)
		}
		ids = append(ids, d.ID)
		time.Sleep(time.Millisecond) // ensure distinct created_at ordering
	}

	got, err := s.ListRecent(ctx, 2)
	if err != nil {
		t.Fatalf("ListRecent() error = %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("ListRecent() len = %d, want 2", len(got))
	}
	// Newest first.
	if got[0].ID != ids[2] {
		t.Errorf("ListRecent()[0].ID = %v, want %v (newest)", got[0].ID, ids[2])
	}
	if got[1].ID != ids[1] {
		t.Errorf("ListRecent()[1].ID = %v, want %v", got[1].ID, ids[1])
	}
}

func TestStore_MarkDelivered(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()

	d, err := s.Create(ctx, invoiceID, "https://merchant.example/webhook", []byte(`{}`))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	if err := s.MarkDelivered(ctx, d.ID, 200); err != nil {
		t.Fatalf("MarkDelivered() error = %v", err)
	}

	got, err := s.GetByID(ctx, d.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != StatusDelivered {
		t.Errorf("Status = %q, want %q", got.Status, StatusDelivered)
	}
	if got.ResponseCode == nil || *got.ResponseCode != 200 {
		t.Errorf("ResponseCode = %v, want 200", got.ResponseCode)
	}
	if got.DeliveredAt == nil {
		t.Error("DeliveredAt is nil, want a timestamp")
	}

	if err := s.MarkDelivered(ctx, uuid.New(), 200); !errors.Is(err, ErrNotFound) {
		t.Errorf("MarkDelivered(unknown id) error = %v, want ErrNotFound", err)
	}
}

func TestStore_MarkFailed(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()

	d, err := s.Create(ctx, invoiceID, "https://merchant.example/webhook", []byte(`{}`))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	code := 500
	if err := s.MarkFailed(ctx, d.ID, &code, "server error"); err != nil {
		t.Fatalf("MarkFailed() error = %v", err)
	}

	got, err := s.GetByID(ctx, d.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != StatusFailed {
		t.Errorf("Status = %q, want %q", got.Status, StatusFailed)
	}
	if got.ResponseCode == nil || *got.ResponseCode != 500 {
		t.Errorf("ResponseCode = %v, want 500", got.ResponseCode)
	}
	if got.LastError == nil || *got.LastError != "server error" {
		t.Errorf("LastError = %v, want %q", got.LastError, "server error")
	}
	if got.DeliveredAt != nil {
		t.Errorf("DeliveredAt = %v, want nil (never delivered)", got.DeliveredAt)
	}

	// A transport-level failure (no status code at all).
	d2, err := s.Create(ctx, invoiceID, "https://merchant.example/webhook", []byte(`{}`))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if err := s.MarkFailed(ctx, d2.ID, nil, "connection refused"); err != nil {
		t.Fatalf("MarkFailed() error = %v", err)
	}
	got2, err := s.GetByID(ctx, d2.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got2.ResponseCode != nil {
		t.Errorf("ResponseCode = %v, want nil", got2.ResponseCode)
	}
}

func TestStore_IncrementAttempts(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()

	d, err := s.Create(ctx, invoiceID, "https://merchant.example/webhook", []byte(`{}`))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	for i := 1; i <= 3; i++ {
		if err := s.IncrementAttempts(ctx, d.ID); err != nil {
			t.Fatalf("IncrementAttempts() error = %v", err)
		}
		got, err := s.GetByID(ctx, d.ID)
		if err != nil {
			t.Fatalf("GetByID() error = %v", err)
		}
		if got.Attempts != i {
			t.Errorf("Attempts = %d, want %d", got.Attempts, i)
		}
	}

	if err := s.IncrementAttempts(ctx, uuid.New()); !errors.Is(err, ErrNotFound) {
		t.Errorf("IncrementAttempts(unknown id) error = %v, want ErrNotFound", err)
	}
}

// TestSender_Send_SignsPayloadCorrectly verifies Sender.Send computes the
// X-TariPay-Signature header correctly, using an httptest.NewServer to capture the
// actual outgoing request rather than mocking the HTTP client.
func TestSender_Send_SignsPayloadCorrectly(t *testing.T) {
	const secret = "test-hmac-secret"
	payload := []byte(`{"event":"payment.confirmed","invoice_id":"abc-123"}`)

	var gotSignature, gotContentType string
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotSignature = r.Header.Get("X-TariPay-Signature")
		gotContentType = r.Header.Get("Content-Type")
		buf := make([]byte, len(payload)+16)
		n, _ := r.Body.Read(buf)
		gotBody = buf[:n]
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	sender := NewSender(secret)
	statusCode, err := sender.Send(context.Background(), srv.URL, payload)
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	if statusCode != http.StatusOK {
		t.Errorf("statusCode = %d, want %d", statusCode, http.StatusOK)
	}

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(payload)
	wantSignature := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	if gotSignature != wantSignature {
		t.Errorf("X-TariPay-Signature = %q, want %q", gotSignature, wantSignature)
	}
	if gotContentType != "application/json" {
		t.Errorf("Content-Type = %q, want %q", gotContentType, "application/json")
	}
	if string(gotBody) != string(payload) {
		t.Errorf("request body = %s, want %s", gotBody, payload)
	}
}

// TestSender_Send_NonTransportErrorReturnsStatusCode verifies a non-2xx response is
// surfaced as a status code, not an error — deciding what to do with it is the
// caller's job (see Attempt).
func TestSender_Send_NonTransportErrorReturnsStatusCode(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	sender := NewSender("secret")
	statusCode, err := sender.Send(context.Background(), srv.URL, []byte(`{}`))
	if err != nil {
		t.Fatalf("Send() error = %v, want nil (a 500 response is not a transport error)", err)
	}
	if statusCode != http.StatusInternalServerError {
		t.Errorf("statusCode = %d, want %d", statusCode, http.StatusInternalServerError)
	}
}

// TestSender_Send_TransportFailureReturnsError verifies an unreachable callback URL
// (nothing listening) surfaces as a non-nil error with a zero status code.
func TestSender_Send_TransportFailureReturnsError(t *testing.T) {
	sender := NewSender("secret")
	_, err := sender.Send(context.Background(), "http://127.0.0.1:1", []byte(`{}`))
	if err == nil {
		t.Fatal("Send() error = nil, want a transport-level error for an unreachable URL")
	}
}

// spySender is a fake SenderInterface implementation used by TestAttempt_* below to
// verify Attempt's increment/send/mark sequence without any real HTTP calls.
type spySender struct {
	statusCode int
	err        error
	calls      int
	urls       []string // the callbackURL of every call, in order
}

func (s *spySender) Send(ctx context.Context, callbackURL string, payload []byte) (int, error) {
	s.calls++
	s.urls = append(s.urls, callbackURL)
	return s.statusCode, s.err
}

func TestAttempt_SuccessMarksDelivered(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()

	d, err := s.Create(ctx, invoiceID, "https://merchant.example/webhook", []byte(`{}`))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	spy := &spySender{statusCode: 200}
	if err := Attempt(ctx, s, spy, d, testCallbackURL); err != nil {
		t.Fatalf("Attempt() error = %v", err)
	}
	if spy.calls != 1 {
		t.Errorf("spy.calls = %d, want 1", spy.calls)
	}

	got, err := s.GetByID(ctx, d.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != StatusDelivered {
		t.Errorf("Status = %q, want %q", got.Status, StatusDelivered)
	}
	if got.Attempts != 1 {
		t.Errorf("Attempts = %d, want 1", got.Attempts)
	}
}

func TestAttempt_TransportFailureMarksFailed(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()

	d, err := s.Create(ctx, invoiceID, "https://merchant.example/webhook", []byte(`{}`))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	spy := &spySender{err: errors.New("connection refused")}
	if err := Attempt(ctx, s, spy, d, testCallbackURL); err != nil {
		t.Fatalf("Attempt() error = %v, want nil (a failed delivery is a handled outcome)", err)
	}

	got, err := s.GetByID(ctx, d.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != StatusFailed {
		t.Errorf("Status = %q, want %q", got.Status, StatusFailed)
	}
	if got.LastError == nil || *got.LastError != "connection refused" {
		t.Errorf("LastError = %v, want %q", got.LastError, "connection refused")
	}
	if got.ResponseCode != nil {
		t.Errorf("ResponseCode = %v, want nil", got.ResponseCode)
	}
}

func TestAttempt_NonSuccessStatusMarksFailed(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()

	d, err := s.Create(ctx, invoiceID, "https://merchant.example/webhook", []byte(`{}`))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	spy := &spySender{statusCode: 503}
	if err := Attempt(ctx, s, spy, d, testCallbackURL); err != nil {
		t.Fatalf("Attempt() error = %v", err)
	}

	got, err := s.GetByID(ctx, d.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != StatusFailed {
		t.Errorf("Status = %q, want %q", got.Status, StatusFailed)
	}
	if got.ResponseCode == nil || *got.ResponseCode != 503 {
		t.Errorf("ResponseCode = %v, want 503", got.ResponseCode)
	}
}

// seedDelivery inserts a webhook_deliveries row with a fully-controlled
// status/attempts/created_at, bypassing Store.Create (which always sets attempts=0,
// created_at=now()) — needed for the delivery-worker tests below to construct rows
// that are/aren't due along every axis (status, age, attempts count).
func seedDelivery(t *testing.T, s *Store, invoiceID uuid.UUID, status string, attempts int, createdAt time.Time) uuid.UUID {
	t.Helper()
	return seedDeliveryWith(t, s, invoiceID, status, attempts, createdAt, testCallbackURL, `{}`)
}

// seedDeliveryWith is seedDelivery with a chosen stored callback URL and payload.
func seedDeliveryWith(t *testing.T, s *Store, invoiceID uuid.UUID, status string, attempts int, createdAt time.Time, callbackURL, payload string) uuid.UUID {
	t.Helper()
	id := uuid.New()
	_, err := s.db.Exec(context.Background(), `
		INSERT INTO webhook_deliveries (id, invoice_id, callback_url, payload, status, attempts, created_at)
		VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7)
	`, id, invoiceID, callbackURL, payload, status, attempts, createdAt)
	if err != nil {
		t.Fatalf("seedDelivery: %v", err)
	}
	return id
}

// secondInvoice creates another invoice row for tests that need deliveries for two
// different invoices.
func secondInvoice(t *testing.T, s *Store) uuid.UUID {
	t.Helper()
	invoiceStore := invoice.NewStore(s.db, func(paymentID string) (string, error) {
		return "fake-address-for-" + paymentID, nil
	})
	inv, err := invoiceStore.Create(context.Background(), "order-webhook-test-2", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create second invoice: %v", err)
	}
	return inv.ID
}

func mustGet(t *testing.T, s *Store, id uuid.UUID) *Delivery {
	t.Helper()
	got, err := s.GetByID(context.Background(), id)
	if err != nil {
		t.Fatalf("GetByID(%s) error = %v", id, err)
	}
	return got
}

// makeDue clears a delivery's retry backoff / claim lease.
func makeDue(t *testing.T, s *Store, id uuid.UUID) {
	t.Helper()
	if _, err := s.db.Exec(context.Background(), `UPDATE webhook_deliveries SET next_attempt_at = now() - interval '1 second' WHERE id = $1`, id); err != nil {
		t.Fatalf("makeDue: %v", err)
	}
}

// TestWorker_DeliverDue_OnlySendsDueDeliveries seeds a mix of pending/failed/delivered
// rows — some within the age limit, some older, some out of attempts — and confirms
// only the due ones are sent and every other row is left completely untouched.
func TestWorker_DeliverDue_OnlySendsDueDeliveries(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()
	now := time.Now().UTC()

	dueFailed := seedDelivery(t, s, invoiceID, StatusFailed, 1, now.Add(-time.Hour))
	duePending := seedDelivery(t, s, invoiceID, StatusPending, 0, now.Add(-time.Minute))
	tooOld := seedDelivery(t, s, invoiceID, StatusFailed, 1, now.Add(-DefaultRetryMaxAge-time.Hour))
	outOfAttempts := seedDelivery(t, s, invoiceID, StatusFailed, DefaultRetryMaxAttempts, now.Add(-time.Hour))
	delivered := seedDelivery(t, s, invoiceID, StatusDelivered, 1, now.Add(-time.Hour))

	spy := &spySender{statusCode: 200}
	count, err := NewWorker(s, spy).WithCallbackURL(testCallbackURL).DeliverDue(ctx)
	if err != nil {
		t.Fatalf("DeliverDue() error = %v", err)
	}
	if count != 2 || spy.calls != 2 {
		t.Errorf("DeliverDue() = %d, spy.calls = %d; want 2, 2", count, spy.calls)
	}

	for _, id := range []uuid.UUID{dueFailed, duePending} {
		if got := mustGet(t, s, id); got.Status != StatusDelivered {
			t.Errorf("delivery %s Status = %q, want %q", id, got.Status, StatusDelivered)
		}
	}
	for _, tc := range []struct {
		name         string
		id           uuid.UUID
		wantStatus   string
		wantAttempts int
	}{
		{"tooOld", tooOld, StatusFailed, 1},
		{"outOfAttempts", outOfAttempts, StatusFailed, DefaultRetryMaxAttempts},
		{"delivered", delivered, StatusDelivered, 1},
	} {
		got := mustGet(t, s, tc.id)
		if got.Status != tc.wantStatus || got.Attempts != tc.wantAttempts {
			t.Errorf("%s: Status = %q, Attempts = %d; want %q, %d (must be untouched)", tc.name, got.Status, got.Attempts, tc.wantStatus, tc.wantAttempts)
		}
	}
}

// A failed delivery is not retried until its backoff has passed, and the backoff
// grows with each failure.
func TestWorker_DeliverDue_FailedDeliveryBacksOff(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()

	d, err := s.Create(ctx, invoiceID, "https://merchant.example/webhook", []byte(`{}`))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	spy := &spySender{statusCode: 503}
	worker := NewWorker(s, spy).WithCallbackURL(testCallbackURL)

	backoff := func() time.Duration {
		t.Helper()
		var secs float64
		if err := s.db.QueryRow(ctx, `SELECT EXTRACT(EPOCH FROM (next_attempt_at - now())) FROM webhook_deliveries WHERE id = $1`, d.ID).Scan(&secs); err != nil {
			t.Fatalf("read next_attempt_at: %v", err)
		}
		return time.Duration(secs * float64(time.Second))
	}
	near := func(got, want time.Duration) bool {
		return got > want-5*time.Second && got <= want
	}

	if n, err := worker.DeliverDue(ctx); err != nil || n != 1 {
		t.Fatalf("first DeliverDue() = %d, %v; want 1, nil", n, err)
	}
	if got := mustGet(t, s, d.ID); got.Status != StatusFailed || got.Attempts != 1 {
		t.Fatalf("after first failure: Status = %q, Attempts = %d; want %q, 1", got.Status, got.Attempts, StatusFailed)
	}
	if got := backoff(); !near(got, RetryBackoffBase) {
		t.Errorf("backoff after 1 failure = %v, want about %v", got, RetryBackoffBase)
	}

	// Still backing off: nothing is sent.
	if n, err := worker.DeliverDue(ctx); err != nil || n != 0 {
		t.Errorf("DeliverDue() during backoff = %d, %v; want 0, nil", n, err)
	}
	if spy.calls != 1 {
		t.Errorf("spy.calls = %d, want 1", spy.calls)
	}

	makeDue(t, s, d.ID)
	if n, err := worker.DeliverDue(ctx); err != nil || n != 1 {
		t.Fatalf("DeliverDue() after backoff = %d, %v; want 1, nil", n, err)
	}
	if got := backoff(); !near(got, 2*RetryBackoffBase) {
		t.Errorf("backoff after 2 failures = %v, want about %v", got, 2*RetryBackoffBase)
	}

	// The backoff is capped.
	if _, err := s.db.Exec(ctx, `UPDATE webhook_deliveries SET attempts = 30, next_attempt_at = now() - interval '1 second' WHERE id = $1`, d.ID); err != nil {
		t.Fatalf("set attempts: %v", err)
	}
	if n, err := worker.DeliverDue(ctx); err != nil || n != 1 {
		t.Fatalf("DeliverDue() at high attempt count = %d, %v; want 1, nil", n, err)
	}
	if got := backoff(); !near(got, RetryBackoffMax) {
		t.Errorf("backoff after many failures = %v, want about %v (capped)", got, RetryBackoffMax)
	}

	// Once the endpoint recovers, the retry delivers.
	spy.statusCode = 200
	makeDue(t, s, d.ID)
	if n, err := worker.DeliverDue(ctx); err != nil || n != 1 {
		t.Fatalf("DeliverDue() after recovery = %d, %v; want 1, nil", n, err)
	}
	if got := mustGet(t, s, d.ID); got.Status != StatusDelivered {
		t.Errorf("Status after recovery = %q, want %q", got.Status, StatusDelivered)
	}
}

// One invoice's webhooks go out in order: a later one waits while an earlier one is
// still being retried. Another invoice's webhooks are not held up by it.
func TestWorker_DeliverDue_KeepsPerInvoiceOrder(t *testing.T) {
	s, invoiceA := setupStore(t)
	invoiceB := secondInvoice(t, s)
	ctx := context.Background()

	create := func(invoiceID uuid.UUID, body string) *Delivery {
		t.Helper()
		d, err := s.Create(ctx, invoiceID, "https://merchant.example/webhook", []byte(body))
		if err != nil {
			t.Fatalf("Create() error = %v", err)
		}
		return d
	}
	firstA := create(invoiceA, `{"n":1}`)
	secondA := create(invoiceA, `{"n":2}`)
	onlyB := create(invoiceB, `{"n":3}`)

	spy := &recordingSender{fail: map[string]bool{`{"n": 1}`: true}}
	worker := NewWorker(s, spy).WithCallbackURL(testCallbackURL)

	if n, err := worker.DeliverDue(ctx); err != nil || n != 2 {
		t.Fatalf("DeliverDue() = %d, %v; want 2, nil (first of A, and B)", n, err)
	}
	if got := mustGet(t, s, firstA.ID); got.Status != StatusFailed {
		t.Errorf("first A Status = %q, want %q", got.Status, StatusFailed)
	}
	if got := mustGet(t, s, secondA.ID); got.Status != StatusPending || got.Attempts != 0 {
		t.Errorf("second A Status = %q, Attempts = %d; want %q, 0 (held back behind the first)", got.Status, got.Attempts, StatusPending)
	}
	if got := mustGet(t, s, onlyB.ID); got.Status != StatusDelivered {
		t.Errorf("B Status = %q, want %q (another invoice is not held up)", got.Status, StatusDelivered)
	}

	// The first recovers: both of A's go out, first then second.
	spy.fail = nil
	makeDue(t, s, firstA.ID)
	if n, err := worker.DeliverDue(ctx); err != nil || n != 2 {
		t.Fatalf("DeliverDue() after recovery = %d, %v; want 2, nil", n, err)
	}
	want := []string{`{"n": 1}`, `{"n": 3}`, `{"n": 1}`, `{"n": 2}`}
	if strings.Join(spy.bodies, "|") != strings.Join(want, "|") {
		t.Errorf("send order = %v, want %v", spy.bodies, want)
	}
}

// An earlier delivery that has run out of attempts no longer holds later ones back.
func TestWorker_DeliverDue_ExhaustedDeliveryDoesNotBlockLaterOnes(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()
	now := time.Now().UTC()

	exhausted := seedDelivery(t, s, invoiceID, StatusFailed, DefaultRetryMaxAttempts, now.Add(-time.Hour))
	expired := seedDelivery(t, s, invoiceID, StatusFailed, 3, now.Add(-DefaultRetryMaxAge-time.Hour))
	later := seedDelivery(t, s, invoiceID, StatusPending, 0, now)

	spy := &spySender{statusCode: 200}
	if n, err := NewWorker(s, spy).WithCallbackURL(testCallbackURL).DeliverDue(ctx); err != nil || n != 1 {
		t.Fatalf("DeliverDue() = %d, %v; want 1, nil", n, err)
	}
	if got := mustGet(t, s, later); got.Status != StatusDelivered {
		t.Errorf("later delivery Status = %q, want %q", got.Status, StatusDelivered)
	}
	for _, id := range []uuid.UUID{exhausted, expired} {
		if got := mustGet(t, s, id); got.Status != StatusFailed {
			t.Errorf("delivery %s Status = %q, want %q (untouched)", id, got.Status, StatusFailed)
		}
	}
}

// A claimed delivery is hidden until its lease runs out, so it cannot be sent twice
// at once; if the sender never reports back, it becomes due again.
func TestStore_ClaimNext_LeasesTheDelivery(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()

	d, err := s.Create(ctx, invoiceID, "https://merchant.example/webhook", []byte(`{}`))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	claimed, err := s.ClaimNext(ctx, DefaultRetryMaxAge, DefaultRetryMaxAttempts, time.Minute)
	if err != nil {
		t.Fatalf("ClaimNext() error = %v", err)
	}
	if claimed.ID != d.ID || claimed.Attempts != 1 {
		t.Errorf("ClaimNext() = %s with Attempts %d, want %s with Attempts 1", claimed.ID, claimed.Attempts, d.ID)
	}
	if _, err := s.ClaimNext(ctx, DefaultRetryMaxAge, DefaultRetryMaxAttempts, time.Minute); !errors.Is(err, ErrNotFound) {
		t.Errorf("second ClaimNext() error = %v, want ErrNotFound (delivery is leased)", err)
	}

	makeDue(t, s, d.ID)
	again, err := s.ClaimNext(ctx, DefaultRetryMaxAge, DefaultRetryMaxAttempts, time.Minute)
	if err != nil {
		t.Fatalf("ClaimNext() after lease expiry error = %v", err)
	}
	if again.ID != d.ID || again.Attempts != 2 {
		t.Errorf("ClaimNext() after lease expiry = %s with Attempts %d, want %s with Attempts 2", again.ID, again.Attempts, d.ID)
	}
}

func TestStore_CreateEventTx_StampsDeliveryIDAndCreatedAt(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()

	tx, err := s.db.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin() error = %v", err)
	}
	d, err := s.CreateEventTx(ctx, tx, invoiceID, "https://merchant.example/webhook", Payload{
		InvoiceID: invoiceID.String(),
		Event:     "payment.confirmed",
		Status:    "confirmed",
	})
	if err != nil {
		t.Fatalf("CreateEventTx() error = %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit() error = %v", err)
	}

	var got Payload
	if err := json.Unmarshal(mustGet(t, s, d.ID).Payload, &got); err != nil {
		t.Fatalf("unmarshal stored payload: %v", err)
	}
	if got.DeliveryID != d.ID.String() {
		t.Errorf("payload delivery_id = %q, want the delivery's own ID %q", got.DeliveryID, d.ID)
	}
	createdAt, err := time.Parse(time.RFC3339, got.CreatedAt)
	if err != nil {
		t.Fatalf("payload created_at = %q is not RFC 3339: %v", got.CreatedAt, err)
	}
	if age := time.Since(createdAt); age < 0 || age > time.Minute {
		t.Errorf("payload created_at = %v, want about now", createdAt)
	}
	if got.Event != "payment.confirmed" || got.Status != "confirmed" {
		t.Errorf("payload event/status = %q/%q, want the values passed in", got.Event, got.Status)
	}
}

// Run sends what is already queued at start, sends again when nudged, and stops when
// its context is cancelled.
func TestWorker_Run(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()

	create := func() *Delivery {
		t.Helper()
		d, err := s.Create(ctx, invoiceID, "https://merchant.example/webhook", []byte(`{}`))
		if err != nil {
			t.Fatalf("Create() error = %v", err)
		}
		return d
	}
	waitDelivered := func(id uuid.UUID) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if mustGet(t, s, id).Status == StatusDelivered {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("delivery %s was not delivered within 5s", id)
	}

	queuedBeforeStart := create()

	worker := NewWorker(s, &recordingSender{}).WithCallbackURL(testCallbackURL)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		// A long interval: only the start-up pass and nudges can trigger sends.
		worker.Run(runCtx, time.Hour)
		close(done)
	}()

	waitDelivered(queuedBeforeStart.ID)

	queuedLater := create()
	worker.Nudge()
	waitDelivered(queuedLater.ID)

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return within 2s of context cancellation")
	}
}

// recordingSender records every body it is asked to send, in order, and fails the
// ones listed in fail. Safe for use from the worker's goroutine.
type recordingSender struct {
	mu     sync.Mutex
	bodies []string
	fail   map[string]bool
}

func (r *recordingSender) Send(ctx context.Context, callbackURL string, payload []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.bodies = append(r.bodies, string(payload))
	if r.fail[string(payload)] {
		return 503, nil
	}
	return 200, nil
}

// MergeOrCreateEventTx brings the invoice's most recent delivery up to date when it
// is the same event and has not been attempted, keeping its delivery_id, and
// otherwise queues a new one: after a delivery of another event, after one already
// claimed for sending, and never into an older delivery than the most recent.
func TestStore_MergeOrCreateEventTx(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()
	queue := func(event, txID string, received uint64) *Delivery {
		t.Helper()
		tx, err := s.db.Begin(ctx)
		if err != nil {
			t.Fatalf("Begin() error = %v", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		d, err := s.MergeOrCreateEventTx(ctx, tx, invoiceID, testCallbackURL, Payload{InvoiceID: invoiceID.String(), Event: event, TxID: txID, AmountReceivedUTari: received})
		if err != nil {
			t.Fatalf("MergeOrCreateEventTx(%s) error = %v", event, err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("Commit() error = %v", err)
		}
		return d
	}
	payloadOf := func(id uuid.UUID) Payload {
		t.Helper()
		var p Payload
		if err := json.Unmarshal(mustGet(t, s, id).Payload, &p); err != nil {
			t.Fatalf("unmarshal payload: %v", err)
		}
		return p
	}
	count := func() int {
		t.Helper()
		var n int
		if err := s.db.QueryRow(ctx, `SELECT count(*) FROM webhook_deliveries WHERE invoice_id = $1`, invoiceID).Scan(&n); err != nil {
			t.Fatalf("count: %v", err)
		}
		return n
	}

	first := queue("payment.late", "tx-1", 1)
	for i := 2; i <= 50; i++ {
		if d := queue("payment.late", fmt.Sprintf("tx-%d", i), uint64(i)); d.ID != first.ID {
			t.Fatalf("payment %d queued delivery %s, want it merged into %s", i, d.ID, first.ID)
		}
	}
	if n := count(); n != 1 {
		t.Fatalf("%d deliveries queued for 50 payments, want 1", n)
	}
	if p := payloadOf(first.ID); p.DeliveryID != first.ID.String() || p.TxID != "tx-50" || p.AmountReceivedUTari != 50 || p.Event != "payment.late" {
		t.Errorf("merged payload = %+v, want delivery_id %s, the latest tx and total", p, first.ID)
	}

	// Another event is never merged into, and a later one of the first kind is not
	// merged past it.
	other := queue("payment.overpaid", "tx-51", 51)
	if other.ID == first.ID {
		t.Fatal("payment.overpaid was merged into payment.late")
	}
	if d := queue("payment.late", "tx-52", 52); d.ID == first.ID || d.ID == other.ID {
		t.Errorf("payment.late after payment.overpaid was merged into %s, want a new delivery", d.ID)
	}

	// A delivery claimed for sending is never changed.
	for {
		d, err := s.ClaimNext(ctx, DefaultRetryMaxAge, DefaultRetryMaxAttempts, time.Minute)
		if errors.Is(err, ErrNotFound) {
			break
		}
		if err != nil {
			t.Fatalf("ClaimNext() error = %v", err)
		}
		if err := s.MarkDelivered(ctx, d.ID, 200); err != nil {
			t.Fatalf("MarkDelivered() error = %v", err)
		}
	}
	claimedBefore := count()
	inFlight := queue("payment.late", "tx-53", 53)
	if count() != claimedBefore+1 {
		t.Fatalf("payment.late after every delivery was sent did not queue a new delivery")
	}
	if _, err := s.ClaimNext(ctx, DefaultRetryMaxAge, DefaultRetryMaxAttempts, time.Minute); err != nil {
		t.Fatalf("ClaimNext() error = %v", err)
	}
	next := queue("payment.late", "tx-54", 54)
	if next.ID == inFlight.ID {
		t.Fatal("a payment was merged into a delivery already claimed for sending")
	}
	if p := payloadOf(inFlight.ID); p.TxID != "tx-53" {
		t.Errorf("the claimed delivery's payload changed to tx %s", p.TxID)
	}
	if d := queue("payment.late", "tx-55", 55); d.ID != next.ID {
		t.Errorf("payment after the claimed one queued %s, want it merged into %s", d.ID, next.ID)
	}
}
