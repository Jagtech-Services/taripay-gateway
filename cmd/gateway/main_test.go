package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"github.com/Jagtech-Services/go-tari-lib/v3/address"

	"github.com/Jagtech-Services/taripay-gateway/internal/admin"
	"github.com/Jagtech-Services/taripay-gateway/internal/config"
	"github.com/Jagtech-Services/taripay-gateway/internal/db"
	"github.com/Jagtech-Services/taripay-gateway/internal/eventwatcher"
	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/webhook"
)

// setupTestServer connects to TARIPAY_TEST_POSTGRES_DSN, migrates a clean schema, and
// returns an httptest.Server wired to a fake wallet-address resolver (per resolveErr:
// nil for success, non-nil to exercise the "wallet address resolution failed" error
// path). Skips the calling test if no live Postgres DSN is configured.
const testAPIToken = "test-api-token"

// postInvoice POSTs body to /invoice with the test API bearer token.
func postInvoice(baseURL string, body []byte) (*http.Response, error) {
	req, err := http.NewRequest(http.MethodPost, baseURL+"/invoice", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+testAPIToken)
	return http.DefaultClient.Do(req)
}

func setupTestServer(t *testing.T, resolveErr error) *httptest.Server {
	t.Helper()
	return setupTestServerWithStore(t, resolveErr, nil)
}

// setupTestServerAndStore is setupTestServer that also returns the server's invoice
// store, for tests that change invoice state directly. Ootle invoices are enabled
// with a fake resolver.
func setupTestServerAndStore(t *testing.T) (*httptest.Server, *invoice.Store) {
	t.Helper()
	var store *invoice.Store
	srv := setupTestServerWithStore(t, nil, func(s *invoice.Store) {
		s.WithChainResolver(invoice.ChainOotle, func(paymentID string) (string, error) {
			return "fake-ootle-address-for-" + paymentID, nil
		})
		store = s
	})
	return srv, store
}

// doAPI sends body (nil for none) to url with the test API bearer token and returns
// the response status and body.
func doAPI(t *testing.T, method, url string, body []byte) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+testAPIToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	return resp.StatusCode, respBody
}

// recordSeenPayment records an unconfirmed payment of amount against invoice id
// and marks the invoice "seen", as the event watcher does when the wallet first
// reports a payment.
func recordSeenPayment(t *testing.T, store *invoice.Store, id, txID string, amount uint64) {
	t.Helper()
	ctx := context.Background()
	if _, err := store.Pool().Exec(ctx, `
		INSERT INTO invoice_transactions (invoice_id, tx_id, amount_utari, status, wallet_status)
		VALUES ($1, $2, $3, $4, 'test')
	`, id, txID, int64(amount), invoice.StatusSeen); err != nil {
		t.Fatalf("insert seen transaction: %v", err)
	}
	if _, err := store.Pool().Exec(ctx, `UPDATE invoices SET status = $2 WHERE id = $1`, id, invoice.StatusSeen); err != nil {
		t.Fatalf("mark invoice seen: %v", err)
	}
}

// setupTestServerWithStore is setupTestServer with a hook to configure the invoice
// store (for example to enable Ootle invoices) before the server starts.
func setupTestServerWithStore(t *testing.T, resolveErr error, configure func(*invoice.Store)) *httptest.Server {
	t.Helper()
	resolveAddress := func(paymentID string) (string, error) {
		if resolveErr != nil {
			return "", resolveErr
		}
		return "fake-address-for-" + paymentID, nil
	}
	return setupTestServerWithResolver(t, resolveAddress, configure)
}

// setupTestServerWithResolver is setupTestServerWithStore with the layer-1 address
// resolver supplied by the caller, for example the real one from
// newL1AddressResolver in front of a fake wallet.
func setupTestServerWithResolver(t *testing.T, resolveAddress invoice.ResolveAddressFunc, configure func(*invoice.Store)) *httptest.Server {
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

	store := invoice.NewStore(pool, resolveAddress)
	if configure != nil {
		configure(store)
	}
	// A real watcher (no callback URL, so it queues no webhooks) backs the
	// cancel endpoint, so these tests exercise the production cancel rules.
	watcher := eventwatcher.NewWatcher(store, webhook.NewStore(pool), nil, "", nil)
	handler := newHandler(store, 30*time.Minute, pool, fakeWalletConnectivityOnline, nil, nil, "test", testAPIToken, watcher.Cancel)

	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv
}

// fakeWalletConnectivityOnline is a getWalletConnectivityFunc stub reporting the
// wallet as always online — the default used by setupTestServer above for tests
// that don't care about GET /health's wallet-connectivity branch specifically.
func fakeWalletConnectivityOnline() (*tari_generated.CheckConnectivityResponse, error) {
	return &tari_generated.CheckConnectivityResponse{Status: tari_generated.CheckConnectivityResponse_Online}, nil
}

func TestPostInvoice_Success(t *testing.T) {
	srv := setupTestServer(t, nil)

	body, _ := json.Marshal(createInvoiceRequest{OrderRef: "order-abc", AmountUTari: 1000})
	resp, err := postInvoice(srv.URL, body)
	if err != nil {
		t.Fatalf("POST /invoice: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusCreated)
	}

	var got invoiceResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if got.OrderRef != "order-abc" {
		t.Errorf("OrderRef = %q, want %q", got.OrderRef, "order-abc")
	}
	if got.AmountUTari != 1000 {
		t.Errorf("AmountUTari = %d, want 1000", got.AmountUTari)
	}
	if got.Status != invoice.StatusPending {
		t.Errorf("Status = %q, want %q", got.Status, invoice.StatusPending)
	}
	if got.Address == "" {
		t.Error("Address is empty, want the resolved fake address")
	}
	if _, err := uuid.Parse(got.ID); err != nil {
		t.Errorf("ID = %q is not a valid UUID: %v", got.ID, err)
	}
}

func TestPostInvoice_MissingOrderRef(t *testing.T) {
	srv := setupTestServer(t, nil)

	body, _ := json.Marshal(createInvoiceRequest{AmountUTari: 1000})
	resp, err := postInvoice(srv.URL, body)
	if err != nil {
		t.Fatalf("POST /invoice: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusBadRequest)
	}
}

func TestPostInvoice_ZeroAmount(t *testing.T) {
	srv := setupTestServer(t, nil)

	body, _ := json.Marshal(createInvoiceRequest{OrderRef: "order-x", AmountUTari: 0})
	resp, err := postInvoice(srv.URL, body)
	if err != nil {
		t.Fatalf("POST /invoice: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusBadRequest)
	}
}

func TestPostInvoice_WalletAddressResolutionFailure(t *testing.T) {
	srv := setupTestServer(t, errors.New("wallet: connection refused"))

	body, _ := json.Marshal(createInvoiceRequest{OrderRef: "order-fail", AmountUTari: 1000})
	resp, err := postInvoice(srv.URL, body)
	if err != nil {
		t.Fatalf("POST /invoice: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusBadGateway)
	}

	var got errorResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	if got.Error == "" {
		t.Error("Error message is empty, want a description of the wallet failure")
	}
}

func TestGetInvoice_Success(t *testing.T) {
	srv := setupTestServer(t, nil)

	body, _ := json.Marshal(createInvoiceRequest{OrderRef: "order-get", AmountUTari: 2500})
	resp, err := postInvoice(srv.URL, body)
	if err != nil {
		t.Fatalf("POST /invoice: %v", err)
	}
	var created invoiceResponse
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	resp.Body.Close()

	getResp, err := http.Get(srv.URL + "/invoice/" + created.ID)
	if err != nil {
		t.Fatalf("GET /invoice/%s: %v", created.ID, err)
	}
	defer getResp.Body.Close()

	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", getResp.StatusCode, http.StatusOK)
	}

	var got invoiceResponse
	if err := json.NewDecoder(getResp.Body).Decode(&got); err != nil {
		t.Fatalf("decode get response: %v", err)
	}
	if got.ID != created.ID {
		t.Errorf("ID = %q, want %q", got.ID, created.ID)
	}
	if got.OrderRef != "order-get" {
		t.Errorf("OrderRef = %q, want %q", got.OrderRef, "order-get")
	}
}

func TestGetInvoice_NotFound(t *testing.T) {
	srv := setupTestServer(t, nil)

	resp, err := http.Get(srv.URL + "/invoice/" + uuid.New().String())
	if err != nil {
		t.Fatalf("GET /invoice/{id}: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusNotFound)
	}
}

func TestGetInvoice_InvalidID(t *testing.T) {
	srv := setupTestServer(t, nil)

	resp, err := http.Get(srv.URL + "/invoice/not-a-uuid")
	if err != nil {
		t.Fatalf("GET /invoice/{id}: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusBadRequest)
	}
}

// ---- request-hardening tests (task brief part 2, security-boundaries persona I5)
// ----

// captureLog redirects the standard logger's output to an in-memory buffer for the
// duration of the calling test (restored via t.Cleanup) — used by the part 3
// no-leak tests below to assert that a generic-error path still logs the real
// error detail server-side, per the task brief's explicit "assert on the log
// output in the test, not just the response body" requirement.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prevOutput := log.Writer()
	log.SetOutput(&buf)
	t.Cleanup(func() {
		log.SetOutput(prevOutput)
	})
	return &buf
}

// verifyNoRowForOrderRef opens its own short-lived connection to
// TARIPAY_TEST_POSTGRES_DSN (deliberately separate from setupTestServer's
// internal pool, which isn't exposed to callers) and asserts no invoices row
// exists for orderRef — used to confirm a rejected create request never reached
// store.Create/the INSERT at all.
func verifyNoRowForOrderRef(t *testing.T, orderRef string) {
	t.Helper()
	dsn := os.Getenv("TARIPAY_TEST_POSTGRES_DSN")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pool.Close()

	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM invoices WHERE order_ref = $1`, orderRef).Scan(&count); err != nil {
		t.Fatalf("count query: %v", err)
	}
	if count != 0 {
		t.Errorf("invoices with order_ref=%s = %d, want 0 (rejected request must not insert a row)", orderRef, count)
	}
}

// TestPostInvoice_AmountExceedsMaxInt64 covers the amount_utari upper-bound check
// (task brief part 2): a value one past math.MaxInt64 must be rejected with a
// clean 400, and — critically — must never reach store.Create/the underlying
// int64 BIGINT column, where it would otherwise silently wrap around to a
// negative number.
func TestPostInvoice_AmountExceedsMaxInt64(t *testing.T) {
	srv := setupTestServer(t, nil)

	overflowAmount := uint64(math.MaxInt64) + 1
	body, _ := json.Marshal(createInvoiceRequest{OrderRef: "order-overflow", AmountUTari: overflowAmount})
	resp, err := postInvoice(srv.URL, body)
	if err != nil {
		t.Fatalf("POST /invoice: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d (amount_utari > math.MaxInt64 must be rejected, not silently wrapped)", resp.StatusCode, http.StatusBadRequest)
	}

	verifyNoRowForOrderRef(t, "order-overflow")
}

// TestPostInvoice_AmountAtMaxInt64IsAccepted confirms the boundary itself
// (math.MaxInt64 exactly) is NOT rejected — only values strictly greater than it,
// per the task brief's exact "amount_utari > math.MaxInt64" check.
func TestPostInvoice_AmountAtMaxInt64IsAccepted(t *testing.T) {
	srv := setupTestServer(t, nil)

	body, _ := json.Marshal(createInvoiceRequest{OrderRef: "order-boundary", AmountUTari: uint64(math.MaxInt64)})
	resp, err := postInvoice(srv.URL, body)
	if err != nil {
		t.Fatalf("POST /invoice: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("status = %d, want %d (amount_utari == math.MaxInt64 must be accepted)", resp.StatusCode, http.StatusCreated)
	}
}

// TestPostInvoice_OversizedBodyReturns400 covers the http.MaxBytesReader body-size
// cap: a request body over maxInvoiceBodyBytes must get a clean 400 that says the
// body is too large, and create nothing.
//
// The padding goes in a field the handler ignores, so the body is otherwise valid:
// without the cap the same request would create an invoice (the control request
// below shows a padded body is accepted when it is small enough), so only the cap
// can make this test pass.
func TestPostInvoice_OversizedBodyReturns400(t *testing.T) {
	srv := setupTestServer(t, nil)

	padded := func(orderRef string, padding int) []byte {
		body, err := json.Marshal(map[string]any{
			"order_ref":    orderRef,
			"amount_utari": 1000,
			"padding":      strings.Repeat("a", padding),
		})
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		return body
	}

	status, body := doAPI(t, http.MethodPost, srv.URL+"/invoice", padded("order-padded-small", 100))
	if status != http.StatusCreated {
		t.Fatalf("small padded body: status = %d, want %d (the padding field must be ignored), body: %s", status, http.StatusCreated, body)
	}

	status, body = doAPI(t, http.MethodPost, srv.URL+"/invoice", padded("order-oversized", maxInvoiceBodyBytes))
	if status != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d (oversized body must be a clean 400, not a panic/500), body: %s", status, http.StatusBadRequest, body)
	}
	var got errorResponse
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decode error response: %v (body %s)", err, body)
	}
	if !strings.Contains(got.Error, "request body too large") {
		t.Errorf("error = %q, want it to say the request body is too large", got.Error)
	}
	verifyNoRowForOrderRef(t, "order-oversized")
}

// TestPostInvoice_BodyMustBeOneJSONObject covers what comes after the JSON object.
// The whole body counts toward the size cap, and nothing but whitespace may follow
// the object: a body whose object ends early but which carries more than
// maxInvoiceBodyBytes in total is too large, and trailing garbage or a second JSON
// value is not a valid body. Neither may create an invoice. A trailing newline,
// which many HTTP clients add, is still accepted.
func TestPostInvoice_BodyMustBeOneJSONObject(t *testing.T) {
	srv := setupTestServer(t, nil)

	object := func(orderRef string) string {
		return `{"order_ref":"` + orderRef + `","amount_utari":1000}`
	}

	tests := []struct {
		name       string
		orderRef   string
		trailer    string
		wantStatus int
		wantError  string
	}{
		{
			name:       "whitespace after the object pushes the body over the cap",
			orderRef:   "order-trailing-space-oversized",
			trailer:    strings.Repeat(" ", maxInvoiceBodyBytes),
			wantStatus: http.StatusBadRequest,
			wantError:  "request body too large",
		},
		{
			name:       "garbage after the object",
			orderRef:   "order-trailing-garbage",
			trailer:    "garbage",
			wantStatus: http.StatusBadRequest,
			wantError:  "invalid JSON body",
		},
		{
			name:       "a second JSON object after the first",
			orderRef:   "order-trailing-object",
			trailer:    `{"order_ref":"other","amount_utari":1}`,
			wantStatus: http.StatusBadRequest,
			wantError:  "invalid JSON body",
		},
		{
			name:       "a trailing newline is accepted",
			orderRef:   "order-trailing-newline",
			trailer:    "\n",
			wantStatus: http.StatusCreated,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			status, body := doAPI(t, http.MethodPost, srv.URL+"/invoice", []byte(object(tc.orderRef)+tc.trailer))
			if status != tc.wantStatus {
				t.Fatalf("status = %d, want %d, body: %s", status, tc.wantStatus, body)
			}
			if tc.wantStatus == http.StatusCreated {
				return
			}
			var got errorResponse
			if err := json.Unmarshal(body, &got); err != nil {
				t.Fatalf("decode error response: %v (body %s)", err, body)
			}
			if !strings.Contains(got.Error, tc.wantError) {
				t.Errorf("error = %q, want it to contain %q", got.Error, tc.wantError)
			}
			verifyNoRowForOrderRef(t, tc.orderRef)
		})
	}
}

// ---- generic-error-response tests (task brief part 3, I4 security-boundaries
// persona) ----

// TestPostInvoice_WalletFailureDoesNotLeakDetail confirms the wallet-unreachable
// 502 path no longer returns err.Error()'s content verbatim (specifically: no
// substring of a fake-but-realistic wallet gRPC dial address appears in the
// response body), while the full detail is still logged server-side alongside a
// correlation id that also appears in the response body.
func TestPostInvoice_WalletFailureDoesNotLeakDetail(t *testing.T) {
	sensitiveDetail := "rpc error: code = Unavailable desc = connection error: dial tcp 10.0.0.5:18143: connect: connection refused"
	srv := setupTestServer(t, errors.New(sensitiveDetail))
	logBuf := captureLog(t)

	body, _ := json.Marshal(createInvoiceRequest{OrderRef: "order-leak-check", AmountUTari: 1000})
	resp, err := postInvoice(srv.URL, body)
	if err != nil {
		t.Fatalf("POST /invoice: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusBadGateway)
	}

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	if strings.Contains(string(respBody), "10.0.0.5") || strings.Contains(string(respBody), "dial tcp") {
		t.Errorf("response body leaks internal wallet gRPC dial detail: %s", respBody)
	}

	var got errorResponse
	if err := json.Unmarshal(respBody, &got); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	if got.Error == "" {
		t.Error("Error is empty, want a generic description of the failure")
	}
	if got.CorrelationID == "" {
		t.Error("CorrelationID is empty, want a correlation id linking this response to the server-side log line")
	}

	if !strings.Contains(logBuf.String(), sensitiveDetail) {
		t.Errorf("server log missing the full wallet error detail, log:\n%s", logBuf.String())
	}
	if !strings.Contains(logBuf.String(), got.CorrelationID) {
		t.Errorf("server log missing the correlation id %q returned to the client, log:\n%s", got.CorrelationID, logBuf.String())
	}
}

// TestGetInvoice_DBErrorDoesNotLeakDetail confirms the DB-error 500 path no
// longer returns err.Error()'s content verbatim (specifically: no SQL error text
// naming the missing relation appears in the response body), while the full
// detail is still logged server-side alongside a correlation id that also
// appears in the response body. A genuine internal DB error (as opposed to
// ErrNotFound) is forced by dropping the invoices table out from under a running
// server before the request.
func TestGetInvoice_DBErrorDoesNotLeakDetail(t *testing.T) {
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

	store := invoice.NewStore(pool, func(paymentID string) (string, error) {
		return "fake-address-for-" + paymentID, nil
	})
	handler := newHandler(store, 30*time.Minute, pool, fakeWalletConnectivityOnline, nil, nil, "test", testAPIToken, nil)
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	// Force a genuine internal DB-level error (not ErrNotFound): GetByID's
	// query will fail with a real Postgres error naming the missing relation
	// — exactly the kind of "SQL error detail" this fix must not leak.
	if _, err := pool.Exec(ctx, `DROP TABLE invoices CASCADE`); err != nil {
		t.Fatalf("drop invoices table: %v", err)
	}

	logBuf := captureLog(t)

	resp, err := http.Get(srv.URL + "/invoice/" + uuid.New().String())
	if err != nil {
		t.Fatalf("GET /invoice/{id}: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusInternalServerError)
	}

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	// Checking for "relation" alone would false-positive against this
	// response's own "correlation_id" field name, so this checks for the
	// more specific leaked details instead: the missing-table SQL phrasing
	// and the literal (plural) table name, neither of which the generic
	// message includes.
	lowerBody := strings.ToLower(string(respBody))
	if strings.Contains(lowerBody, "does not exist") || strings.Contains(lowerBody, "invoices\"") {
		t.Errorf("response body leaks internal SQL error detail: %s", respBody)
	}

	var got errorResponse
	if err := json.Unmarshal(respBody, &got); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	if got.Error == "" {
		t.Error("Error is empty, want a generic description of the failure")
	}
	if got.CorrelationID == "" {
		t.Error("CorrelationID is empty, want a correlation id linking this response to the server-side log line")
	}

	if !strings.Contains(strings.ToLower(logBuf.String()), "does not exist") {
		t.Errorf("server log missing the full SQL error detail, log:\n%s", logBuf.String())
	}
	if !strings.Contains(logBuf.String(), got.CorrelationID) {
		t.Errorf("server log missing the correlation id %q returned to the client, log:\n%s", got.CorrelationID, logBuf.String())
	}
}

// ---- /health tests (task brief part 4, I13/I27) ----

// TestHealth_AllReachableReturns200 confirms GET /health returns 200 with
// wallet_connected/db_connected both true when both dependencies are reachable —
// setupTestServer's default fakeWalletConnectivityOnline plus a real, live test
// Postgres connection.
func TestHealth_AllReachableReturns200(t *testing.T) {
	srv := setupTestServer(t, nil)

	resp, err := http.Get(srv.URL + "/health")
	if err != nil {
		t.Fatalf("GET /health: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}

	var got healthResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode /health response: %v", err)
	}
	if got.Status != "ok" {
		t.Errorf("Status = %q, want %q", got.Status, "ok")
	}
	if !got.WalletConnected {
		t.Error("WalletConnected = false, want true (mocked wallet connectivity reports online)")
	}
	if !got.DBConnected {
		t.Error("DBConnected = false, want true (live test Postgres is reachable)")
	}
	if got.Version == "" {
		t.Error("Version is empty, want the version string passed to newHandler")
	}
}

// TestHealth_WalletUnreachableReturns503 confirms GET /health returns 503 (not
// 200) when the wallet-connectivity check fails, even though the DB is reachable
// — an orchestrator's readiness probe must reflect actual readiness, not just
// "the HTTP listener answered".
func TestHealth_WalletUnreachableReturns503(t *testing.T) {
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

	store := invoice.NewStore(pool, func(paymentID string) (string, error) {
		return "fake-address-for-" + paymentID, nil
	})
	fakeOffline := func() (*tari_generated.CheckConnectivityResponse, error) {
		return nil, errors.New("wallet: connection refused")
	}
	handler := newHandler(store, 30*time.Minute, pool, fakeOffline, nil, nil, "test", testAPIToken, nil)
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	resp, err := http.Get(srv.URL + "/health")
	if err != nil {
		t.Fatalf("GET /health: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusServiceUnavailable)
	}

	var got healthResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode /health response: %v", err)
	}
	if got.WalletConnected {
		t.Error("WalletConnected = true, want false")
	}
	if !got.DBConnected {
		t.Error("DBConnected = false, want true (DB is actually reachable in this test)")
	}
	if got.Status != "unavailable" {
		t.Errorf("Status = %q, want %q", got.Status, "unavailable")
	}
}

// TestHealth_DBUnreachableReturns503 confirms GET /health returns 503 (not 200)
// when the DB-ping check fails, even though the wallet check succeeds.
func TestHealth_DBUnreachableReturns503(t *testing.T) {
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

	database := &db.DB{Pool: pool}
	if _, err := pool.Exec(ctx, `DROP TABLE IF EXISTS schema_migrations, invoice_transactions, webhook_deliveries, invoices, ootle_poll_state CASCADE`); err != nil {
		t.Fatalf("cleanup before test: %v", err)
	}
	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}

	store := invoice.NewStore(pool, func(paymentID string) (string, error) {
		return "fake-address-for-" + paymentID, nil
	})
	handler := newHandler(store, 30*time.Minute, pool, fakeWalletConnectivityOnline, nil, nil, "test", testAPIToken, nil)
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	// Close the pool out from under the running server to simulate the DB
	// becoming unreachable — pool.Ping inside the /health handler must then
	// fail.
	pool.Close()

	resp, err := http.Get(srv.URL + "/health")
	if err != nil {
		t.Fatalf("GET /health: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusServiceUnavailable)
	}

	var got healthResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode /health response: %v", err)
	}
	if got.DBConnected {
		t.Error("DBConnected = true, want false (pool was closed)")
	}
	if got.Status != "unavailable" {
		t.Errorf("Status = %q, want %q", got.Status, "unavailable")
	}
}

// The Ootle wallet daemon is part of health when Ootle invoices are enabled, and
// absent from the response when they are not.
func TestHealth_OotleWalletCheck(t *testing.T) {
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

	get := func(t *testing.T, ootleHealth ootleHealthFunc) (int, healthResponse, map[string]any) {
		t.Helper()
		srv := httptest.NewServer(newHandler(nil, 30*time.Minute, pool, fakeWalletConnectivityOnline, ootleHealth, nil, "test", testAPIToken, nil))
		defer srv.Close()
		resp, err := http.Get(srv.URL + "/health")
		if err != nil {
			t.Fatalf("GET /health: %v", err)
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read /health response: %v", err)
		}
		var got healthResponse
		var fields map[string]any
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("decode /health response: %v", err)
		}
		_ = json.Unmarshal(raw, &fields)
		return resp.StatusCode, got, fields
	}

	t.Run("ootle disabled", func(t *testing.T) {
		status, _, fields := get(t, nil)
		if status != http.StatusOK {
			t.Errorf("status = %d, want 200", status)
		}
		if _, present := fields["ootle_connected"]; present {
			t.Error("ootle_connected is present although Ootle is not enabled")
		}
	})
	t.Run("ootle reachable", func(t *testing.T) {
		status, got, _ := get(t, func(context.Context) error { return nil })
		if status != http.StatusOK || got.OotleConnected == nil || !*got.OotleConnected {
			t.Errorf("status = %d, ootle_connected = %v; want 200 and true", status, got.OotleConnected)
		}
	})
	t.Run("ootle unreachable", func(t *testing.T) {
		status, got, _ := get(t, func(context.Context) error { return errors.New("connection refused") })
		if status != http.StatusServiceUnavailable || got.Status != "unavailable" || got.OotleConnected == nil || *got.OotleConnected {
			t.Errorf("status = %d (%q), ootle_connected = %v; want 503 unavailable and false", status, got.Status, got.OotleConnected)
		}
	})
}

// Layer-1 wallet checks that have stopped counting for expiry (a stuck or
// catching-up wallet that still answers) fail GET /health, and the log says why
// once, not on every probe.
func TestHealth_Layer1WalletChecks(t *testing.T) {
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

	get := func(t *testing.T, srvURL string) (int, healthResponse, map[string]any) {
		t.Helper()
		resp, err := http.Get(srvURL + "/health")
		if err != nil {
			t.Fatalf("GET /health: %v", err)
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read /health response: %v", err)
		}
		var got healthResponse
		var fields map[string]any
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("decode /health response: %v", err)
		}
		_ = json.Unmarshal(raw, &fields)
		return resp.StatusCode, got, fields
	}
	serve := func(t *testing.T, walletChecked walletCheckedFunc) string {
		srv := httptest.NewServer(newHandler(nil, 30*time.Minute, pool, fakeWalletConnectivityOnline, nil, walletChecked, "test", testAPIToken, nil))
		t.Cleanup(srv.Close)
		return srv.URL
	}

	t.Run("not watched", func(t *testing.T) {
		status, _, fields := get(t, serve(t, nil))
		if status != http.StatusOK {
			t.Errorf("status = %d, want 200", status)
		}
		if _, present := fields["wallet_checked"]; present {
			t.Error("wallet_checked is present although expiry does not wait for the wallet")
		}
	})
	t.Run("checks count", func(t *testing.T) {
		status, got, _ := get(t, serve(t, func() error { return nil }))
		if status != http.StatusOK || got.WalletChecked == nil || !*got.WalletChecked {
			t.Errorf("status = %d, wallet_checked = %v; want 200 and true", status, got.WalletChecked)
		}
	})
	t.Run("checks overdue", func(t *testing.T) {
		logged := captureLog(t)
		probes := 0
		url := serve(t, func() error {
			probes++
			return fmt.Errorf("no layer-1 wallet check has counted for expiry since 2026-12-12T10:00:00Z (%dm0s ago): stuck", 40+probes)
		})
		for i := 0; i < 3; i++ {
			status, got, _ := get(t, url)
			if status != http.StatusServiceUnavailable || got.Status != "unavailable" || got.WalletChecked == nil || *got.WalletChecked {
				t.Fatalf("status = %d (%q), wallet_checked = %v; want 503 unavailable and false", status, got.Status, got.WalletChecked)
			}
		}
		if n := strings.Count(logged.String(), "layer-1 wallet checks"); n != 1 {
			t.Errorf("%d log line(s) about layer-1 wallet checks over three probes, want 1:\n%s", n, logged.String())
		}
	})
}

// A database failure while creating an invoice is the gateway's own failure (500),
// not a wallet failure (502), and the response does not blame the wallet.
func TestPostInvoice_DatabaseFailureIsNotBlamedOnTheWallet(t *testing.T) {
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
	store := invoice.NewStore(pool, func(paymentID string) (string, error) {
		return "fake-address-for-" + paymentID, nil
	})
	srv := httptest.NewServer(newHandler(store, 30*time.Minute, pool, fakeWalletConnectivityOnline, nil, nil, "test", testAPIToken, nil))
	t.Cleanup(srv.Close)
	pool.Close()

	body, _ := json.Marshal(createInvoiceRequest{OrderRef: "order-db-down", AmountUTari: 1000})
	resp, err := postInvoice(srv.URL, body)
	if err != nil {
		t.Fatalf("POST /invoice: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusInternalServerError)
	}
	var got errorResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	if strings.Contains(got.Error, "wallet") {
		t.Errorf("error %q blames the wallet for a database failure", got.Error)
	}
}

// ---- registerAdminRoutes tests (S1/I19 admin-auth fix, task brief "fix C2 and add
// auth", part 2) ----

// setupAdminServer connects to TARIPAY_TEST_POSTGRES_DSN, migrates a clean schema,
// and returns a fully-wired *admin.Server backed by fake wallet identify/balance
// funcs and a fake webhook sender — same DI convention as internal/admin's own test
// helper. Skips the calling test if no live Postgres DSN is configured.
func setupAdminServer(t *testing.T) *admin.Server {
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
	webhookStore := webhook.NewStore(pool)
	fakeSender := &fakeWebhookSender{}
	identify := func() (*tari_generated.GetIdentityResponse, error) {
		return &tari_generated.GetIdentityResponse{PublicAddress: "fake-wallet-address"}, nil
	}
	getBalances := func() (*tari_generated.GetBalanceResponse, error) {
		return &tari_generated.GetBalanceResponse{AvailableBalance: 0}, nil
	}

	adminServer, err := admin.New(invoiceStore, webhookStore, fakeSender, identify, getBalances, "https://merchant.example/webhook")
	if err != nil {
		t.Fatalf("admin.New() error = %v", err)
	}
	return adminServer
}

// fakeWebhookSender never performs real HTTP requests — these tests only exercise
// route registration/auth-gating, never actual webhook delivery.
type fakeWebhookSender struct{}

func (f *fakeWebhookSender) Send(ctx context.Context, callbackURL string, payload []byte) (int, error) {
	return 200, nil
}

// TestRegisterAdminRoutes_UnsetTokenDoesNotRegisterRoutes confirms that
// registerAdminRoutes, called with an empty authToken (i.e. TARIPAY_ADMIN_AUTH_TOKEN
// unset per config.Config.AdminAuthToken's doc comment), does not register the admin
// routes on the mux AT ALL — a request to /admin must 404 (route not found), NOT 401
// (which would imply the route exists but auth failed). This is the meaningfully
// different, intentional signal the task brief calls for when the operator forgot to
// configure admin auth.
func TestRegisterAdminRoutes_UnsetTokenDoesNotRegisterRoutes(t *testing.T) {
	adminServer := setupAdminServer(t)

	mux := http.NewServeMux()
	registerAdminRoutes(mux, adminServer, "")

	for _, tc := range []struct {
		method string
		target string
	}{
		{http.MethodGet, "/admin"},
		{http.MethodGet, "/admin/invoices"},
		{http.MethodPost, "/admin/webhooks/00000000-0000-0000-0000-000000000000/retry"},
	} {
		req := httptest.NewRequest(tc.method, tc.target, nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)

		if rec.Code != http.StatusNotFound {
			t.Errorf("%s %s: status = %d, want %d (route must not be registered at all when AdminAuthToken is unset)", tc.method, tc.target, rec.Code, http.StatusNotFound)
		}
	}
}

// TestRegisterAdminRoutes_SetTokenRegistersProtectedRoutes confirms the opposite:
// when authToken is non-empty, the admin routes ARE registered, and reachable
// (behind auth) — a request with no Authorization header gets 401 (route exists,
// auth required), not 404.
func TestRegisterAdminRoutes_SetTokenRegistersProtectedRoutes(t *testing.T) {
	adminServer := setupAdminServer(t)

	mux := http.NewServeMux()
	registerAdminRoutes(mux, adminServer, "some-admin-token")

	req := httptest.NewRequest(http.MethodGet, "/admin", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d (route must be registered and auth-gated when AdminAuthToken is set)", rec.Code, http.StatusUnauthorized)
	}

	req = httptest.NewRequest(http.MethodGet, "/admin", nil)
	req.Header.Set("Authorization", "Bearer some-admin-token")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d with the correct token, body: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
}

// ---- runTTLSweepLoop tests (TTL enforcement fix, task brief part 2, item 1) ----

// TestRunTTLSweepLoop_StopsOnContextCancellation confirms runTTLSweepLoop's
// goroutine is actually wired to, and respects, its shutdown context — same
// "goroutine started, cancellation respected" shape as
// TestRunWebhookRetryLoop_StopsOnContextCancellation above, which this test's
// structure mirrors per the task brief's explicit precedent.
func TestRunTTLSweepLoop_StopsOnContextCancellation(t *testing.T) {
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

	runCtx, runCancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		runTTLSweepLoop(runCtx, func(ctx context.Context) (int, error) {
			ids, err := invoiceStore.ListExpiryCandidates(ctx)
			return len(ids), err
		}, 5*time.Millisecond)
		close(done)
	}()

	// Give it a moment to actually start ticking (an empty invoices table means
	// each tick's sweep is a fast, harmless no-op) before cancelling.
	time.Sleep(20 * time.Millisecond)
	runCancel()

	select {
	case <-done:
		// runTTLSweepLoop returned promptly after cancellation, as expected.
	case <-time.After(2 * time.Second):
		t.Fatal("runTTLSweepLoop did not return within 2s of context cancellation")
	}
}

// ---- checkWebhookConfig tests (S3 fail-open-HMAC-secret fix, task brief part 3)
// ----

// TestCheckWebhookConfig_CallbackURLSetSecretUnsetIsFatal confirms the exact
// combination the review flagged (S3): a webhook callback URL configured WITHOUT an
// HMAC secret must cause a fatal startup error (checkWebhookConfig returns a
// non-nil error, which main() turns into log.Fatalf) — sending webhooks signed with
// an empty, anyone-computable key is worse than sending no signature at all.
func TestCheckWebhookConfig_CallbackURLSetSecretUnsetIsFatal(t *testing.T) {
	err := checkWebhookConfig("https://merchant.example/webhook", "")
	if err == nil {
		t.Fatal("checkWebhookConfig(callbackURL set, secret unset) error = nil, want a non-nil fatal-startup error")
	}
}

// TestCheckWebhookConfig_BothUnsetIsNotFatal confirms the unchanged "warn and skip"
// precedent: both fields unset must NOT be fatal — invoice creation/lookup must keep
// working standalone with webhook delivery simply disabled.
func TestCheckWebhookConfig_BothUnsetIsNotFatal(t *testing.T) {
	if err := checkWebhookConfig("", ""); err != nil {
		t.Errorf("checkWebhookConfig(both unset) error = %v, want nil", err)
	}
}

// TestCheckWebhookConfig_OnlyCallbackURLUnsetIsNotFatal confirms the other
// unchanged "warn and skip" precedent: only the callback URL unset (secret set) must
// NOT be fatal — a secret with no callback URL to sign anything for is harmless.
func TestCheckWebhookConfig_OnlyCallbackURLUnsetIsNotFatal(t *testing.T) {
	if err := checkWebhookConfig("", "some-secret"); err != nil {
		t.Errorf("checkWebhookConfig(callback URL unset, secret set) error = %v, want nil", err)
	}
}

// TestCheckWebhookConfig_BothSetIsNotFatal confirms normal operation (both
// configured) is unaffected by this fix.
func TestCheckWebhookConfig_BothSetIsNotFatal(t *testing.T) {
	if err := checkWebhookConfig("https://merchant.example/webhook", "some-secret"); err != nil {
		t.Errorf("checkWebhookConfig(both set) error = %v, want nil", err)
	}
}

// ---- parseFlags tests (I3 security-boundaries fix, task brief part 3: no CLI flag
// for postgres DSN or the webhook HMAC secret) ----

// newTestFlagSet builds a *flag.FlagSet with flag.ContinueOnError (rather than the
// package-level flag.CommandLine's flag.ExitOnError, which would os.Exit the test
// binary on a parse error) so parseFlags' returned error can be asserted on
// directly.
func newTestFlagSet() *flag.FlagSet {
	return flag.NewFlagSet("test", flag.ContinueOnError)
}

// TestParseFlags_PostgresDSNIsNotARegisteredFlag confirms -postgres-dsn is rejected
// as an unknown flag — the core of the I3 fix: this value must not be settable via
// the command line at all (a CLI flag's value is visible in /proc/<pid>/cmdline,
// `ps`, and shell history).
func TestParseFlags_PostgresDSNIsNotARegisteredFlag(t *testing.T) {
	_, _, err := parseFlags(newTestFlagSet(), []string{"-postgres-dsn=postgres://user:pass@host/db"})
	if err == nil {
		t.Fatal("parseFlags() error = nil, want an error: -postgres-dsn must not be a registered CLI flag")
	}
	if !strings.Contains(err.Error(), "postgres-dsn") {
		t.Errorf("parseFlags() error = %v, want it to reference the unrecognized flag name", err)
	}
}

// TestParseFlags_WebhookHMACSecretIsNotARegisteredFlag is
// TestParseFlags_PostgresDSNIsNotARegisteredFlag's sibling for the other secret
// value this fix covers.
func TestParseFlags_WebhookHMACSecretIsNotARegisteredFlag(t *testing.T) {
	_, _, err := parseFlags(newTestFlagSet(), []string{"-webhook-hmac-secret=super-secret-value"})
	if err == nil {
		t.Fatal("parseFlags() error = nil, want an error: -webhook-hmac-secret must not be a registered CLI flag")
	}
	if !strings.Contains(err.Error(), "webhook-hmac-secret") {
		t.Errorf("parseFlags() error = %v, want it to reference the unrecognized flag name", err)
	}
}

// TestParseFlags_RemainingFlagsStillWork is a regression guard confirming this
// fix's flag.FlagSet extraction didn't drop or break any of the CLI flags that ARE
// still meant to be settable on the command line (task brief's explicit exception:
// -admin-auth-token stays a CLI flag, and every other pre-existing non-secret flag
// is unaffected by this fix).
func TestParseFlags_RemainingFlagsStillWork(t *testing.T) {
	flags, printVersion, err := parseFlags(newTestFlagSet(), []string{
		"-config=/etc/taripay/config.toml",
		"-network=esmeralda",
		"-wallet-grpc-addr=127.0.0.1:9999",
		"-http-addr=:9090",
		"-confirmation-depth=20",
		"-invoice-ttl-minutes=45",
		"-webhook-callback-url=https://merchant.example/webhook",
		"-admin-auth-token=some-admin-token",
		"-ootle-walletd-url=http://127.0.0.1:5100",
	})
	if err != nil {
		t.Fatalf("parseFlags() error = %v", err)
	}
	if printVersion {
		t.Error("printVersion = true, want false (-version was not passed)")
	}
	if flags.ConfigFile != "/etc/taripay/config.toml" {
		t.Errorf("ConfigFile = %q, want the -config flag value", flags.ConfigFile)
	}
	if flags.WalletGRPCAddress != "127.0.0.1:9999" {
		t.Errorf("WalletGRPCAddress = %q, want the -wallet-grpc-addr flag value", flags.WalletGRPCAddress)
	}
	if flags.HTTPListenAddr != ":9090" {
		t.Errorf("HTTPListenAddr = %q, want the -http-addr flag value", flags.HTTPListenAddr)
	}
	if flags.WebhookCallbackURL != "https://merchant.example/webhook" {
		t.Errorf("WebhookCallbackURL = %q, want the -webhook-callback-url flag value", flags.WebhookCallbackURL)
	}
	if flags.AdminAuthToken != "some-admin-token" {
		t.Errorf("AdminAuthToken = %q, want the -admin-auth-token flag value", flags.AdminAuthToken)
	}
	if flags.Network != "esmeralda" {
		t.Errorf("Network = %q, want the -network flag value", flags.Network)
	}
	if flags.OotleWalletdURL != "http://127.0.0.1:5100" {
		t.Errorf("OotleWalletdURL = %q, want the -ootle-walletd-url flag value", flags.OotleWalletdURL)
	}
	if flags.ConfirmationDepth == nil || *flags.ConfirmationDepth != 20 {
		t.Errorf("ConfirmationDepth = %v, want a pointer to 20 (the -confirmation-depth flag value)", flags.ConfirmationDepth)
	}
	if flags.InvoiceTTLMinutes == nil || *flags.InvoiceTTLMinutes != 45 {
		t.Errorf("InvoiceTTLMinutes = %v, want a pointer to 45 (the -invoice-ttl-minutes flag value)", flags.InvoiceTTLMinutes)
	}
	// PostgresDSN/WebhookHMACSecret must remain unset by parseFlags itself (no
	// flag populates them) — config.Load is still responsible for resolving
	// them from env var/config file, which parseFlags has no part in.
	if flags.PostgresDSN != "" {
		t.Errorf("PostgresDSN = %q, want empty (parseFlags never populates this field)", flags.PostgresDSN)
	}
	if flags.WebhookHMACSecret != "" {
		t.Errorf("WebhookHMACSecret = %q, want empty (parseFlags never populates this field)", flags.WebhookHMACSecret)
	}
}

// TestParseFlags_IntFlagsOnlyOverrideWhenGiven: an absent -confirmation-depth or
// -invoice-ttl-minutes must leave its pointer nil so config.Load falls through to
// the env var, config file and default; an explicit 0 must still arrive as 0 so
// config.Load can reject it rather than silently using the default.
func TestParseFlags_IntFlagsOnlyOverrideWhenGiven(t *testing.T) {
	flags, _, err := parseFlags(newTestFlagSet(), nil)
	if err != nil {
		t.Fatalf("parseFlags() error = %v", err)
	}
	if flags.ConfirmationDepth != nil || flags.InvoiceTTLMinutes != nil {
		t.Errorf("no flags given: ConfirmationDepth = %v, InvoiceTTLMinutes = %v; want both nil", flags.ConfirmationDepth, flags.InvoiceTTLMinutes)
	}
	if flags.Network != "" {
		t.Errorf("no flags given: Network = %q, want empty", flags.Network)
	}

	flags, _, err = parseFlags(newTestFlagSet(), []string{"-confirmation-depth=0", "-invoice-ttl-minutes=0"})
	if err != nil {
		t.Fatalf("parseFlags() error = %v", err)
	}
	if flags.ConfirmationDepth == nil || *flags.ConfirmationDepth != 0 {
		t.Errorf("-confirmation-depth=0: ConfirmationDepth = %v, want a pointer to 0", flags.ConfirmationDepth)
	}
	if flags.InvoiceTTLMinutes == nil || *flags.InvoiceTTLMinutes != 0 {
		t.Errorf("-invoice-ttl-minutes=0: InvoiceTTLMinutes = %v, want a pointer to 0", flags.InvoiceTTLMinutes)
	}

	if _, _, err := parseFlags(newTestFlagSet(), []string{"-confirmation-depth=ten"}); err == nil {
		t.Error("parseFlags(-confirmation-depth=ten) error = nil, want an error")
	}
}

// TestParseFlags_VersionFlag confirms -version is still parsed correctly through
// this fix's extraction.
func TestParseFlags_VersionFlag(t *testing.T) {
	_, printVersion, err := parseFlags(newTestFlagSet(), []string{"-version"})
	if err != nil {
		t.Fatalf("parseFlags() error = %v", err)
	}
	if !printVersion {
		t.Error("printVersion = false, want true (-version was passed)")
	}
}

// TestInvoiceAddress_UsesOneSidedAddress pins which of GetPaymentIdAddress's address
// forms an invoice hands out: the one-sided (integrated) base58 address, never the
// interactive one.
func TestInvoiceAddress_UsesOneSidedAddress(t *testing.T) {
	resp := &tari_generated.GetCompleteAddressResponse{
		InteractiveAddressBase58: "interactive-address",
		OneSidedAddressBase58:    "one-sided-address",
	}
	got, err := invoiceAddress(resp, "pid")
	if err != nil {
		t.Fatalf("invoiceAddress() error = %v", err)
	}
	if got != "one-sided-address" {
		t.Errorf("invoiceAddress() = %q, want %q", got, "one-sided-address")
	}
}

// TestInvoiceAddress_EmptyOneSidedAddressIsAnError: an interactive address alone is
// not an acceptable fallback, and a nil response must not panic.
func TestInvoiceAddress_EmptyOneSidedAddressIsAnError(t *testing.T) {
	onlyInteractive := &tari_generated.GetCompleteAddressResponse{InteractiveAddressBase58: "interactive-address"}
	if got, err := invoiceAddress(onlyInteractive, "pid"); err == nil {
		t.Errorf("invoiceAddress(only interactive) = %q, nil; want an error", got)
	}
	if got, err := invoiceAddress(nil, "pid"); err == nil {
		t.Errorf("invoiceAddress(nil) = %q, nil; want an error", got)
	}
}

// ---- POST /invoice auth and idempotency ----

func TestPostInvoice_RequiresAPIToken(t *testing.T) {
	srv := setupTestServer(t, nil)
	body, _ := json.Marshal(createInvoiceRequest{OrderRef: "order-no-auth", AmountUTari: 1000})

	for _, tc := range []struct {
		name   string
		header string
	}{
		{"no Authorization header", ""},
		{"wrong token", "Bearer not-the-token"},
		{"wrong scheme", "Basic " + testAPIToken},
	} {
		req, err := http.NewRequest(http.MethodPost, srv.URL+"/invoice", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		if tc.header != "" {
			req.Header.Set("Authorization", tc.header)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s: POST /invoice: %v", tc.name, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("%s: status = %d, want %d", tc.name, resp.StatusCode, http.StatusUnauthorized)
		}
	}
	verifyNoRowForOrderRef(t, "order-no-auth")
}

// With no API token configured, invoice creation is disabled, not left open — even
// for a request that sends some bearer token.
func TestPostInvoice_DisabledWhenNoAPITokenConfigured(t *testing.T) {
	handler := newHandler(nil, 30*time.Minute, nil, nil, nil, nil, "test", "", nil)
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	body, _ := json.Marshal(createInvoiceRequest{OrderRef: "order-disabled", AmountUTari: 1000})
	for _, header := range []string{"", "Bearer ", "Bearer anything"} {
		req, err := http.NewRequest(http.MethodPost, srv.URL+"/invoice", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		if header != "" {
			req.Header.Set("Authorization", header)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST /invoice: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Errorf("Authorization %q: status = %d, want %d", header, resp.StatusCode, http.StatusServiceUnavailable)
		}
	}
}

// TestAPIAuth_FailuresAreLogged: a request refused for a missing or wrong API token
// is logged with its path and remote address, never with the token it presented,
// and a burst is logged as one line rather than one per request. No database is
// needed: a refused request never reaches the store.
func TestAPIAuth_FailuresAreLogged(t *testing.T) {
	srv := httptest.NewServer(newHandler(nil, 30*time.Minute, nil, nil, nil, nil, "test", testAPIToken, nil))
	t.Cleanup(srv.Close)
	logBuf := captureLog(t)

	send := func(path, header string) {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, srv.URL+path, strings.NewReader(`{}`))
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		if header != "" {
			req.Header.Set("Authorization", header)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("POST %s with %q: status = %d, want 401", path, header, resp.StatusCode)
		}
	}

	start := time.Now()
	send("/invoice", "Bearer guessed-token-1")
	logged := logBuf.String()
	for _, want := range []string{"invoice API: authentication failed", `POST "/invoice"`, "wrong credentials", "127.0.0.1:"} {
		if !strings.Contains(logged, want) {
			t.Errorf("log %q does not contain %q", logged, want)
		}
	}

	// A burst straight after: at most about one line per second, so far fewer
	// lines than requests (the bound allows for a slow test machine).
	for range 20 {
		send("/invoice/"+uuid.NewString()+"/cancel", "")
	}
	logged = logBuf.String()
	maxLines := int(time.Since(start)/time.Second) + 2
	if lines := strings.Count(logged, "authentication failed"); lines > maxLines {
		t.Errorf("21 refused requests produced %d log lines, want at most %d (about one per second):\n%s", lines, maxLines, logged)
	}
	if strings.Contains(logged, "guessed-token") {
		t.Errorf("log repeats a presented token:\n%s", logged)
	}
}

// TestAPIAuth_AuthorisedRequestsAreNotLoggedAsFailures: the right token passes the
// middleware without an authentication-failure line.
func TestAPIAuth_AuthorisedRequestsAreNotLoggedAsFailures(t *testing.T) {
	srv := setupTestServer(t, nil)
	logBuf := captureLog(t)

	body, _ := json.Marshal(createInvoiceRequest{OrderRef: "order-authorised", AmountUTari: 1000})
	resp, err := postInvoice(srv.URL, body)
	if err != nil {
		t.Fatalf("POST /invoice: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("status = %d, want 201", resp.StatusCode)
	}
	if strings.Contains(logBuf.String(), "authentication failed") {
		t.Errorf("an authorised request was logged as a failure: %s", logBuf.String())
	}
}

// Public keys for test layer-1 addresses: the Ristretto255 generator and its
// double, from RFC 9496 appendix A.1. They are valid points, not anyone's wallet.
const (
	testL1ViewKeyHex  = "e2f2ae0a6abc4e71a884a961c500515f58e30b6aa582dd8db6a65945e08d2d76"
	testL1SpendKeyHex = "6a493210f7499cd17fecb510ae0cea23a110e8d5b901f8acadd3095c73a3b919"
)

// testL1Address builds a one-sided base58 layer-1 address on network carrying
// paymentID (none if empty), the shape the wallet's GetPaymentIdAddress and
// GetAddresses return.
func testL1Address(t *testing.T, network address.Network, paymentID string) string {
	t.Helper()
	key := func(h string) address.CompressedPublicKey {
		raw, err := hex.DecodeString(h)
		if err != nil {
			t.Fatalf("decode test key: %v", err)
		}
		k, err := address.PublicKeyFromCanonicalBytes(raw)
		if err != nil {
			t.Fatalf("test key: %v", err)
		}
		return k
	}
	addr, err := address.NewDual(key(testL1ViewKeyHex), key(testL1SpendKeyHex), network, address.FeaturesOneSidedOnly(), []byte(paymentID))
	if err != nil {
		t.Fatalf("build test address: %v", err)
	}
	return addr.Base58()
}

// fakeL1WalletOn stands in for walletGRPC.Client.GetPaymentIdAddress on a wallet
// on network. It fails the test if the call has no deadline: every wallet call the
// resolver makes must be bounded by walletRPCTimeout.
func fakeL1WalletOn(t *testing.T, network address.Network) paymentIDAddressFunc {
	return func(ctx context.Context, paymentID string) (*tari_generated.GetCompleteAddressResponse, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("GetPaymentIdAddress called without a deadline")
		}
		return &tari_generated.GetCompleteAddressResponse{
			InteractiveAddressBase58: "interactive-address-not-used",
			OneSidedAddressBase58:    testL1Address(t, network, paymentID),
		}, nil
	}
}

// TestNewL1AddressResolver_RefusesAnAddressOnAnotherNetwork exercises the resolver
// main wires into invoice.Store: an address from a wallet on another network than
// the configured one is refused with ErrWrongNetwork, naming both networks, and an
// address on the configured network is handed out unchanged.
func TestNewL1AddressResolver_RefusesAnAddressOnAnotherNetwork(t *testing.T) {
	const paymentID = "0d8f7a0e-6f0b-4c53-9d0e-2f1f5f7f1a11"
	ctx := context.Background()

	got, err := newL1AddressResolver(ctx, fakeL1WalletOn(t, address.Esmeralda), "mainnet")(paymentID)
	if !errors.Is(err, config.ErrWrongNetwork) {
		t.Fatalf("esmeralda wallet, mainnet gateway: address %q, error = %v; want ErrWrongNetwork", got, err)
	}
	if got != "" {
		t.Errorf("esmeralda wallet, mainnet gateway: address = %q, want none", got)
	}
	for _, want := range []string{"esmeralda", "mainnet"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err, want)
		}
	}

	got, err = newL1AddressResolver(ctx, fakeL1WalletOn(t, address.MainNet), "esmeralda")(paymentID)
	if !errors.Is(err, config.ErrWrongNetwork) {
		t.Errorf("mainnet wallet, esmeralda gateway: address %q, error = %v; want ErrWrongNetwork", got, err)
	}

	for _, network := range []address.Network{address.Esmeralda, address.MainNet} {
		got, err = newL1AddressResolver(ctx, fakeL1WalletOn(t, network), network.String())(paymentID)
		if err != nil {
			t.Errorf("%s wallet, %s gateway: error = %v", network, network, err)
		}
		if want := testL1Address(t, network, paymentID); got != want {
			t.Errorf("%s wallet, %s gateway: address = %q, want the wallet's one-sided address %q", network, network, got, want)
		}
	}
}

// TestNewL1AddressResolver_RefusesUncheckableAddresses: an address whose network
// cannot be read is refused (but is not reported as a network mismatch), and so are
// a missing address and a wallet error.
func TestNewL1AddressResolver_RefusesUncheckableAddresses(t *testing.T) {
	ctx := context.Background()
	answer := func(resp *tari_generated.GetCompleteAddressResponse, err error) paymentIDAddressFunc {
		return func(context.Context, string) (*tari_generated.GetCompleteAddressResponse, error) { return resp, err }
	}

	got, err := newL1AddressResolver(ctx, answer(&tari_generated.GetCompleteAddressResponse{OneSidedAddressBase58: "not-a-tari-address"}, nil), "mainnet")("pid")
	if err == nil || errors.Is(err, config.ErrWrongNetwork) {
		t.Errorf("undecodable address: address %q, error = %v; want a non-network error", got, err)
	}

	if got, err := newL1AddressResolver(ctx, answer(&tari_generated.GetCompleteAddressResponse{}, nil), "mainnet")("pid"); err == nil {
		t.Errorf("no one-sided address: address %q, error = nil; want an error", got)
	}

	walletDown := errors.New("connection refused")
	if got, err := newL1AddressResolver(ctx, answer(nil, walletDown), "mainnet")("pid"); !errors.Is(err, walletDown) {
		t.Errorf("wallet error: address %q, error = %v; want it to wrap the wallet's error", got, err)
	}
}

// TestCheckL1WalletNetwork covers the startup check: a wallet on another network
// stops the gateway with an error naming both networks; a wallet on the configured
// network is logged; a wallet that is down, or whose address cannot be decoded, is
// only warned about, since every invoice address is checked again later.
func TestCheckL1WalletNetwork(t *testing.T) {
	ctx := context.Background()
	walletOn := func(base58 string, err error) walletAddressesFunc {
		return func(ctx context.Context) (*tari_generated.GetCompleteAddressResponse, error) {
			if _, ok := ctx.Deadline(); !ok {
				t.Error("GetAddresses called without a deadline")
			}
			if err != nil {
				return nil, err
			}
			return &tari_generated.GetCompleteAddressResponse{OneSidedAddressBase58: base58}, nil
		}
	}
	esmeraldaWallet := walletOn(testL1Address(t, address.Esmeralda, ""), nil)

	logBuf := captureLog(t)
	err := checkL1WalletNetwork(ctx, esmeraldaWallet, "mainnet")
	if !errors.Is(err, config.ErrWrongNetwork) {
		t.Fatalf("esmeralda wallet, mainnet gateway: error = %v, want ErrWrongNetwork", err)
	}
	for _, want := range []string{"esmeralda", "mainnet"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err, want)
		}
	}

	logBuf.Reset()
	if err := checkL1WalletNetwork(ctx, esmeraldaWallet, "esmeralda"); err != nil {
		t.Errorf("esmeralda wallet, esmeralda gateway: error = %v", err)
	}
	if !strings.Contains(logBuf.String(), "layer-1 wallet is on esmeralda") {
		t.Errorf("log %q does not report the wallet's network", logBuf.String())
	}

	for name, wallet := range map[string]walletAddressesFunc{
		"not reachable":      walletOn("", errors.New("connection refused")),
		"could not tell":     walletOn("not-a-tari-address", nil),
		"could not tell (2)": walletOn("", nil),
	} {
		logBuf.Reset()
		if err := checkL1WalletNetwork(ctx, wallet, "mainnet"); err != nil {
			t.Errorf("%s: error = %v, want only a warning", name, err)
		}
		want := strings.TrimSuffix(name, " (2)")
		if logged := logBuf.String(); !strings.Contains(logged, "WARNING") || !strings.Contains(logged, want) || !strings.Contains(logged, "mainnet") {
			t.Errorf("%s: log %q, want a WARNING saying %q and naming the configured network", name, logged, want)
		}
	}
}

// TestPostInvoice_L1WalletOnWrongNetworkIs502 runs POST /invoice through the real
// layer-1 resolver (newL1AddressResolver) in front of a wallet on esmeralda while the
// gateway is configured for mainnet: no invoice is created, the store sees 502
// without detail, and the log names both networks.
func TestPostInvoice_L1WalletOnWrongNetworkIs502(t *testing.T) {
	srv := setupTestServerWithResolver(t, newL1AddressResolver(context.Background(), fakeL1WalletOn(t, address.Esmeralda), "mainnet"), nil)
	logBuf := captureLog(t)

	body, _ := json.Marshal(createInvoiceRequest{OrderRef: "order-l1-wrong-network", AmountUTari: 1000})
	resp, err := postInvoice(srv.URL, body)
	if err != nil {
		t.Fatalf("POST /invoice: %v", err)
	}
	respBody, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Errorf("status = %d, want 502", resp.StatusCode)
	}
	if strings.Contains(string(respBody), "esmeralda") {
		t.Errorf("response %s reveals the wallet's network to the caller", respBody)
	}
	for _, want := range []string{"esmeralda", "mainnet"} {
		if !strings.Contains(logBuf.String(), want) {
			t.Errorf("log %q does not name %q", logBuf.String(), want)
		}
	}
	verifyNoRowForOrderRef(t, "order-l1-wrong-network")
}

// TestPostInvoice_L1WalletOnConfiguredNetworkIsAccepted is the other half: through
// the same real resolver, a wallet on the configured network gets its invoice, with
// the wallet's one-sided address for the invoice's payment ID.
func TestPostInvoice_L1WalletOnConfiguredNetworkIsAccepted(t *testing.T) {
	srv := setupTestServerWithResolver(t, newL1AddressResolver(context.Background(), fakeL1WalletOn(t, address.Esmeralda), "esmeralda"), nil)

	body, _ := json.Marshal(createInvoiceRequest{OrderRef: "order-l1-right-network", AmountUTari: 1000})
	resp, err := postInvoice(srv.URL, body)
	if err != nil {
		t.Fatalf("POST /invoice: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("status = %d, want 201", resp.StatusCode)
	}
	var got invoiceResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if want := testL1Address(t, address.Esmeralda, got.PaymentID); got.Address != want {
		t.Errorf("Address = %q, want the wallet's esmeralda address for payment ID %s, %q", got.Address, got.PaymentID, want)
	}
}

func TestPostInvoice_RetryReturnsSameInvoiceWith200(t *testing.T) {
	srv := setupTestServer(t, nil)
	body, _ := json.Marshal(createInvoiceRequest{OrderRef: "order-retry", AmountUTari: 1000})

	post := func(wantStatus int) invoiceResponse {
		t.Helper()
		resp, err := postInvoice(srv.URL, body)
		if err != nil {
			t.Fatalf("POST /invoice: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != wantStatus {
			t.Fatalf("status = %d, want %d", resp.StatusCode, wantStatus)
		}
		var got invoiceResponse
		if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		return got
	}

	first := post(http.StatusCreated)
	second := post(http.StatusOK)
	if second.ID != first.ID || second.Address != first.Address {
		t.Errorf("retry returned invoice %s / %s, want the original %s / %s", second.ID, second.Address, first.ID, first.Address)
	}
	if second.CreatedAt != first.CreatedAt || second.ExpiresAt != first.ExpiresAt {
		t.Errorf("retry timestamps = %s / %s, want %s / %s (same instant, same UTC rendering)", second.CreatedAt, second.ExpiresAt, first.CreatedAt, first.ExpiresAt)
	}
	if !strings.HasSuffix(second.CreatedAt, "Z") || !strings.HasSuffix(second.ExpiresAt, "Z") {
		t.Errorf("timestamps = %s / %s, want UTC (Z suffix)", second.CreatedAt, second.ExpiresAt)
	}
}

// A 409 from POST /invoice carries the order's open invoice, so a store that lost
// the first response (and so never learned the invoice's id) can still find it.
func TestPostInvoice_ConflictReturnsTheOpenInvoice(t *testing.T) {
	srv, store := setupTestServerAndStore(t)

	first := createTestInvoice(t, srv.URL, "order-conflict")
	recordSeenPayment(t, store, first.ID, "tx-1", 400)

	for _, tc := range []struct {
		name string
		req  createInvoiceRequest
	}{
		{"different amount", createInvoiceRequest{OrderRef: "order-conflict", AmountUTari: 1}},
		{"different chain", createInvoiceRequest{OrderRef: "order-conflict", AmountUTari: 1000, Chain: invoice.ChainOotle}},
	} {
		body, _ := json.Marshal(tc.req)
		status, respBody := doAPI(t, http.MethodPost, srv.URL+"/invoice", body)
		if status != http.StatusConflict {
			t.Errorf("%s: status = %d, want %d", tc.name, status, http.StatusConflict)
			continue
		}
		var got conflictResponse
		if err := json.Unmarshal(respBody, &got); err != nil {
			t.Fatalf("%s: decode 409 body: %v (body %s)", tc.name, err, respBody)
		}
		if got.Error == "" {
			t.Errorf("%s: error is empty", tc.name)
		}
		if got.Reason != conflictAmountOrChain {
			t.Errorf("%s: reason = %q, want %q", tc.name, got.Reason, conflictAmountOrChain)
		}
		inv := got.Invoice
		if inv.ID != first.ID || inv.Address != first.Address || inv.AmountUTari != 1000 || inv.Chain != invoice.ChainL1 {
			t.Errorf("%s: invoice = %+v, want the open invoice %s for 1000 on l1", tc.name, inv, first.ID)
		}
		if inv.Status != invoice.StatusSeen || inv.AmountSeenUTari != 400 {
			t.Errorf("%s: invoice status %q, amount_seen_utari %d; want seen, 400", tc.name, inv.Status, inv.AmountSeenUTari)
		}
	}

	var rows int
	if err := store.Pool().QueryRow(context.Background(), `SELECT count(*) FROM invoices WHERE order_ref = 'order-conflict'`).Scan(&rows); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	if rows != 1 {
		t.Errorf("invoices for the order = %d, want 1 (a conflict creates nothing)", rows)
	}
}

// A pending invoice past its expires_at is not closed until the expiry sweep marks
// it expired, which waits for a wallet check: a payment made on time may still
// confirm it. Until then POST /invoice for its order is a 409 carrying that
// invoice, whatever the amount or chain, so the store neither bills the order
// again nor shows the old address; once it is expired, the order can be billed
// again.
func TestPostInvoice_OverduePendingInvoiceIsAConflictUntilExpired(t *testing.T) {
	srv, store := setupTestServerAndStore(t)
	first := createTestInvoice(t, srv.URL, "order-overdue")
	if _, err := store.Pool().Exec(context.Background(), `UPDATE invoices SET expires_at = now() - interval '1 minute' WHERE id = $1`, first.ID); err != nil {
		t.Fatalf("backdate expires_at: %v", err)
	}

	for _, req := range []createInvoiceRequest{
		{OrderRef: "order-overdue", AmountUTari: 1000},
		{OrderRef: "order-overdue", AmountUTari: 1},
		{OrderRef: "order-overdue", AmountUTari: 1000, Chain: invoice.ChainOotle},
	} {
		body, _ := json.Marshal(req)
		status, respBody := doAPI(t, http.MethodPost, srv.URL+"/invoice", body)
		if status != http.StatusConflict {
			t.Errorf("%+v: status = %d, want 409 (body %s)", req, status, respBody)
			continue
		}
		var got conflictResponse
		if err := json.Unmarshal(respBody, &got); err != nil {
			t.Fatalf("decode 409 body: %v (body %s)", err, respBody)
		}
		if got.Invoice.ID != first.ID || got.Invoice.Status != invoice.StatusPending {
			t.Errorf("%+v: invoice = %+v, want the overdue invoice %s, pending", req, got.Invoice, first.ID)
		}
		if !strings.Contains(got.Error, "expires_at") {
			t.Errorf("%+v: error = %q, want it to say the invoice is past its expires_at", req, got.Error)
		}
		// The invoice may close as confirmed as well as expired: the store must
		// read it before billing again, not retry until POST succeeds.
		for _, want := range []string{"confirmed", "GET /invoice/{id}", "nothing received or seen"} {
			if !strings.Contains(got.Error, want) {
				t.Errorf("%+v: error = %q, want it to mention %q", req, got.Error, want)
			}
		}
		if got.Reason != conflictOverdue {
			t.Errorf("%+v: reason = %q, want %q", req, got.Reason, conflictOverdue)
		}
	}
	var rows int
	if err := store.Pool().QueryRow(context.Background(), `SELECT count(*) FROM invoices WHERE order_ref = 'order-overdue'`).Scan(&rows); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	if rows != 1 {
		t.Errorf("invoices for the order = %d, want 1", rows)
	}

	if err := store.UpdateStatus(context.Background(), uuid.MustParse(first.ID), invoice.StatusExpired, nil); err != nil {
		t.Fatalf("expire the invoice: %v", err)
	}
	if again := createTestInvoice(t, srv.URL, "order-overdue"); again.ID == first.ID {
		t.Error("creating an invoice once the overdue one expired returned it again")
	}
}

// A failure of the gateway's own database is a 500, not the wallet's 502, and its
// detail stays in the log.
// With Ootle switched off while an Ootle invoice is open, POST /invoice for that
// invoice's order still answers from the database, as the README documents: 200
// for the same request, 409 with the invoice for a different amount or once it is
// overdue. Only an order with no open invoice gets the 400 for a chain the gateway
// has not enabled.
func TestPostInvoice_OotleOffStillReturnsTheOrdersOpenOotleInvoice(t *testing.T) {
	var store *invoice.Store
	srv := setupTestServerWithStore(t, nil, func(s *invoice.Store) { store = s })
	ctx := context.Background()
	// Issued by an earlier run that had Ootle on.
	earlier := invoice.NewStore(store.Pool(), func(string) (string, error) { return "unused", nil }).
		WithChainResolver(invoice.ChainOotle, func(paymentID string) (string, error) { return "otl-" + paymentID, nil })
	open, _, err := earlier.CreateOrGetOn(ctx, invoice.ChainOotle, "order-ootle-off", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create the Ootle invoice: %v", err)
	}

	post := func(orderRef string, amount uint64) (int, []byte) {
		t.Helper()
		body, _ := json.Marshal(createInvoiceRequest{OrderRef: orderRef, AmountUTari: amount, Chain: invoice.ChainOotle})
		return doAPI(t, http.MethodPost, srv.URL+"/invoice", body)
	}
	wantInvoice := func(step string, wantStatus, status int, body []byte) {
		t.Helper()
		if status != wantStatus {
			t.Fatalf("%s: status %d, want %d (body %s)", step, status, wantStatus, body)
		}
		var got struct {
			ID      string          `json:"id"`
			Invoice invoiceResponse `json:"invoice"`
		}
		if err := json.Unmarshal(body, &got); err != nil {
			t.Fatalf("%s: decode body: %v (%s)", step, err, body)
		}
		id := got.ID
		if wantStatus == http.StatusConflict {
			id = got.Invoice.ID
		}
		if id != open.ID.String() {
			t.Errorf("%s: invoice %q, want the open Ootle invoice %s (body %s)", step, id, open.ID, body)
		}
	}

	status, body := post("order-ootle-off", 1000)
	wantInvoice("same request", http.StatusOK, status, body)
	status, body = post("order-ootle-off", 2000)
	wantInvoice("different amount", http.StatusConflict, status, body)
	if _, err := store.Pool().Exec(ctx, `UPDATE invoices SET expires_at = now() - interval '1 minute' WHERE id = $1`, open.ID); err != nil {
		t.Fatalf("backdate expires_at: %v", err)
	}
	status, body = post("order-ootle-off", 1000)
	wantInvoice("overdue", http.StatusConflict, status, body)
	if status, body := post("order-ootle-new", 1000); status != http.StatusBadRequest {
		t.Errorf("new order on ootle: status %d, want 400 (body %s)", status, body)
	}
}

func TestPostInvoice_DatabaseFailureIs500(t *testing.T) {
	srv, store := setupTestServerAndStore(t)
	if _, err := store.Pool().Exec(context.Background(), `DROP TABLE invoices CASCADE`); err != nil {
		t.Fatalf("drop invoices table: %v", err)
	}
	logBuf := captureLog(t)

	body, _ := json.Marshal(createInvoiceRequest{OrderRef: "order-db-down", AmountUTari: 1000})
	status, respBody := doAPI(t, http.MethodPost, srv.URL+"/invoice", body)
	if status != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d, body: %s", status, http.StatusInternalServerError, respBody)
	}
	var got errorResponse
	if err := json.Unmarshal(respBody, &got); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	if got.CorrelationID == "" || strings.Contains(strings.ToLower(got.Error), "does not exist") || strings.Contains(got.Error, "wallet") {
		t.Errorf("error response = %+v, want a generic, correlatable message that does not blame the wallet", got)
	}
	if !strings.Contains(logBuf.String(), got.CorrelationID) || !strings.Contains(strings.ToLower(logBuf.String()), "does not exist") {
		t.Errorf("server log missing the correlation id or the SQL error, log:\n%s", logBuf.String())
	}
}

func TestPostInvoice_OrderRefTooLong(t *testing.T) {
	srv := setupTestServer(t, nil)
	body, _ := json.Marshal(createInvoiceRequest{OrderRef: strings.Repeat("x", maxOrderRefBytes+1), AmountUTari: 1000})
	resp, err := postInvoice(srv.URL, body)
	if err != nil {
		t.Fatalf("POST /invoice: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status = %d, want %d", resp.StatusCode, http.StatusBadRequest)
	}
}

// order_ref goes into log lines, the admin UI and every webhook. A control
// character (CR or LF forging a log line, ESC or the one-byte CSI U+009B rewriting
// an operator's terminal, NUL) or a bidirectional override (making one order's
// reference display as another's) is refused with a 400 that names the field and
// the character, before the wallet is asked for an address. Ordinary references,
// non-ASCII letters included, are accepted.
func TestPostInvoice_OrderRefControlCharactersAreRefused(t *testing.T) {
	var resolves atomic.Int32
	srv := setupTestServerWithResolver(t, func(paymentID string) (string, error) {
		resolves.Add(1)
		return "fake-address-for-" + paymentID, nil
	}, nil)
	for name, ref := range map[string]string{
		"NUL":    "order-\x00-1",
		"ESC":    "order-\x1b[2J-1",
		"CR":     "order-1\r",
		"LF":     "order-1\neventwatcher: PAYMENT forged",
		"TAB":    "order\t1",
		"DEL":    "order-\x7f1",
		"C1 CSI": "order-\u009b31m-1",
		"RLO":    "order-\u202e1-redro",
		"LRI":    "order-\u2066-1",
		"ALM":    "order-\u061c-1",
	} {
		body, _ := json.Marshal(createInvoiceRequest{OrderRef: ref, AmountUTari: 1000})
		status, respBody := doAPI(t, http.MethodPost, srv.URL+"/invoice", body)
		if status != http.StatusBadRequest {
			t.Errorf("%s: status = %d, want 400, body: %s", name, status, respBody)
			continue
		}
		var got errorResponse
		if err := json.Unmarshal(respBody, &got); err != nil || !strings.Contains(got.Error, "order_ref") || !strings.Contains(got.Error, "U+") {
			t.Errorf("%s: error = %q (%v), want it to name order_ref and the character", name, got.Error, err)
		}
	}
	if n := resolves.Load(); n != 0 {
		t.Errorf("the wallet was asked for %d address(es), want none", n)
	}

	for _, ref := range []string{"1042", "wc_order_ABC-123", "Bestellung-Nr. 7 (Müller)", "注文-55", "order with spaces"} {
		body, _ := json.Marshal(createInvoiceRequest{OrderRef: ref, AmountUTari: 1000})
		if status, respBody := doAPI(t, http.MethodPost, srv.URL+"/invoice", body); status != http.StatusCreated {
			t.Errorf("order_ref %q: status = %d, want 201, body: %s", ref, status, respBody)
		}
	}
}

// ---- POST /invoice/{id}/cancel ----

func cancelInvoiceRequest(t *testing.T, baseURL, id, token string) (int, invoiceResponse) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, baseURL+"/invoice/"+id+"/cancel", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /invoice/%s/cancel: %v", id, err)
	}
	defer resp.Body.Close()
	var got invoiceResponse
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
			t.Fatalf("decode response: %v", err)
		}
	}
	return resp.StatusCode, got
}

func createTestInvoice(t *testing.T, baseURL, orderRef string) invoiceResponse {
	t.Helper()
	body, _ := json.Marshal(createInvoiceRequest{OrderRef: orderRef, AmountUTari: 1000})
	resp, err := postInvoice(baseURL, body)
	if err != nil {
		t.Fatalf("POST /invoice: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status = %d, want %d", resp.StatusCode, http.StatusCreated)
	}
	var got invoiceResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	return got
}

func TestCancelInvoice(t *testing.T) {
	srv := setupTestServer(t, nil)
	inv := createTestInvoice(t, srv.URL, "order-cancel")

	if status, _ := cancelInvoiceRequest(t, srv.URL, inv.ID, ""); status != http.StatusUnauthorized {
		t.Errorf("cancel without a token: status = %d, want %d", status, http.StatusUnauthorized)
	}

	status, got := cancelInvoiceRequest(t, srv.URL, inv.ID, testAPIToken)
	if status != http.StatusOK || got.Status != invoice.StatusCancelled {
		t.Fatalf("cancel: status = %d, invoice status = %q; want 200, %q", status, got.Status, invoice.StatusCancelled)
	}

	// Cancelling again is a no-op success, so the call is safe to retry.
	status, got = cancelInvoiceRequest(t, srv.URL, inv.ID, testAPIToken)
	if status != http.StatusOK || got.Status != invoice.StatusCancelled {
		t.Errorf("repeat cancel: status = %d, invoice status = %q; want 200, %q", status, got.Status, invoice.StatusCancelled)
	}

	// A cancelled invoice is closed: the same order_ref now gets a new invoice.
	again := createTestInvoice(t, srv.URL, "order-cancel")
	if again.ID == inv.ID {
		t.Error("creating an invoice for a cancelled order returned the cancelled invoice")
	}

	if status, _ := cancelInvoiceRequest(t, srv.URL, uuid.New().String(), testAPIToken); status != http.StatusNotFound {
		t.Errorf("cancel of an unknown invoice: status = %d, want %d", status, http.StatusNotFound)
	}
	if status, _ := cancelInvoiceRequest(t, srv.URL, "not-a-uuid", testAPIToken); status != http.StatusBadRequest {
		t.Errorf("cancel with a malformed id: status = %d, want %d", status, http.StatusBadRequest)
	}
}

// A 409 from cancel carries the invoice in its current status, with the payment
// that blocks the cancel visible in amount_seen_utari.
func TestCancelInvoice_ConflictReturnsTheInvoice(t *testing.T) {
	srv, store := setupTestServerAndStore(t)
	inv := createTestInvoice(t, srv.URL, "order-cancel-paid")
	recordSeenPayment(t, store, inv.ID, "tx-1", 250)

	status, body := doAPI(t, http.MethodPost, srv.URL+"/invoice/"+inv.ID+"/cancel", nil)
	if status != http.StatusConflict {
		t.Fatalf("status = %d, want %d, body: %s", status, http.StatusConflict, body)
	}
	var got conflictResponse
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decode 409 body: %v (body %s)", err, body)
	}
	if !strings.Contains(got.Error, `"seen"`) {
		t.Errorf("error = %q, want it to name the invoice's status", got.Error)
	}
	if got.Invoice.ID != inv.ID || got.Invoice.Status != invoice.StatusSeen || got.Invoice.AmountSeenUTari != 250 {
		t.Errorf("invoice = %+v, want %s, seen, amount_seen_utari 250", got.Invoice, inv.ID)
	}

	// Nothing was cancelled.
	snap, err := store.GetSnapshot(context.Background(), uuid.MustParse(inv.ID))
	if err != nil || snap.Invoice.Status != invoice.StatusSeen {
		t.Errorf("stored invoice = %+v, err %v; want it still seen", snap, err)
	}
}

// Every invoice response (POST /invoice 201 and 200, GET /invoice/{id}, cancel)
// has exactly the documented fields, amount_seen_utari always among them.
func TestInvoiceResponse_Fields(t *testing.T) {
	srv, store := setupTestServerAndStore(t)

	wantKeys := []string{
		"id", "payment_id", "order_ref", "amount_utari", "amount_received_utari",
		"amount_seen_utari", "address", "chain", "status", "created_at", "expires_at",
	}
	fields := func(name string, status, wantStatus int, body []byte) map[string]any {
		t.Helper()
		if status != wantStatus {
			t.Fatalf("%s: status = %d, want %d, body: %s", name, status, wantStatus, body)
		}
		var got map[string]any
		if err := json.Unmarshal(body, &got); err != nil {
			t.Fatalf("%s: decode: %v", name, err)
		}
		for _, key := range wantKeys {
			if _, ok := got[key]; !ok {
				t.Errorf("%s: field %q missing from %s", name, key, body)
			}
		}
		for key := range got {
			if !slices.Contains(wantKeys, key) && key != "confirmed_at" {
				t.Errorf("%s: undocumented field %q in %s", name, key, body)
			}
		}
		return got
	}

	reqBody, _ := json.Marshal(createInvoiceRequest{OrderRef: "order-fields", AmountUTari: 1000})
	status, body := doAPI(t, http.MethodPost, srv.URL+"/invoice", reqBody)
	created := fields("POST /invoice (new)", status, http.StatusCreated, body)
	if created["amount_seen_utari"] != float64(0) {
		t.Errorf("new invoice amount_seen_utari = %v, want 0", created["amount_seen_utari"])
	}
	id := created["id"].(string)

	recordSeenPayment(t, store, id, "tx-1", 600)
	status, body = doAPI(t, http.MethodPost, srv.URL+"/invoice", reqBody)
	if got := fields("POST /invoice (retry)", status, http.StatusOK, body); got["amount_seen_utari"] != float64(600) {
		t.Errorf("retry amount_seen_utari = %v, want 600", got["amount_seen_utari"])
	}
	status, body = doAPI(t, http.MethodGet, srv.URL+"/invoice/"+id, nil)
	if got := fields("GET /invoice/{id}", status, http.StatusOK, body); got["amount_seen_utari"] != float64(600) || got["amount_received_utari"] != float64(0) {
		t.Errorf("GET amount_seen_utari = %v, amount_received_utari = %v; want 600, 0", got["amount_seen_utari"], got["amount_received_utari"])
	}

	other := createTestInvoice(t, srv.URL, "order-fields-cancel")
	status, body = doAPI(t, http.MethodPost, srv.URL+"/invoice/"+other.ID+"/cancel", nil)
	if got := fields("POST /invoice/{id}/cancel", status, http.StatusOK, body); got["status"] != invoice.StatusCancelled {
		t.Errorf("cancel status = %v, want cancelled", got["status"])
	}
}

func TestListensOnEveryInterface(t *testing.T) {
	for addr, want := range map[string]bool{
		":8090": true, "0.0.0.0:8090": true, "[::]:8090": true,
		"127.0.0.1:8090": false, "[::1]:8090": false, "10.0.0.5:8090": false, "localhost:8090": false, "gateway:8090": false, "8090": false,
	} {
		if got := listensOnEveryInterface(addr); got != want {
			t.Errorf("listensOnEveryInterface(%q) = %v, want %v", addr, got, want)
		}
	}
}
