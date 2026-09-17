package admin

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/taripay-gateway/internal/db"
	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/webhook"
)

// testDeliveryCallbackURL is the callback URL every test fixture in this file
// stores on a webhook_deliveries row it creates (via webhookStore.Create). It's
// deliberately the SAME value setupServer wires in as the "currently configured"
// callback URL for most tests (see setupServer's currentCallbackURL param), so
// every pre-existing retry test keeps asserting against an unchanged URL —
// TestHandleWebhookRetry_UsesCurrentlyConfiguredCallbackURL below is the one test
// that deliberately configures a DIFFERENT current URL to exercise the I2 fix.
const testDeliveryCallbackURL = "https://merchant.example/webhook"

// setupServer connects to TARIPAY_TEST_POSTGRES_DSN, migrates a clean schema, and
// returns a fully-wired *Server plus its underlying invoice/webhook stores for test
// fixtures. Skips the calling test if no live Postgres DSN is configured — same
// convention as every other package's setup helper in this repo.
//
// currentCallbackURL is threaded straight into New's callbackURL parameter (the I2
// fix, task brief part 2: the retry route must send to the CURRENTLY configured
// callback URL, not the one frozen on the delivery row at creation time).
//
// Every test in this file that doesn't specifically exercise the sweep route gets a
// default sweep func that always fails loudly (never silently "succeeds") — see
// defaultUnconfiguredSweep's own doc comment — and an empty recovery account;
// TestHandleSweep_* below use setupServerWithSweep instead to inject a real fake.
func setupServer(t *testing.T, sender webhook.SenderInterface, identify IdentifyFunc, getBalances GetBalancesFunc, currentCallbackURL string) (*Server, *invoice.Store, *webhook.Store) {
	t.Helper()
	srv, invoiceStore, webhookStore, _ := setupServerWithSweep(t, sender, identify, getBalances, currentCallbackURL, nil, "")
	return srv, invoiceStore, webhookStore
}

// defaultUnconfiguredSweep is the sweep func setupServer wires in when the calling
// test doesn't care about sweep behavior — it always returns a clear error rather
// than silently succeeding, so a test that accidentally exercises the sweep route
// without meaning to fails loudly instead of masking a bug.
func defaultUnconfiguredSweep(ctx context.Context, componentAddress, recoveryAccount string) error {
	return errors.New("admin_test: sweep func not configured for this test")
}

// setupServerWithSweep is setupServer's superset: it also lets the caller inject a
// custom SweepFunc + recovery account (task brief section 6's sweep-specific tests
// need this; every other test in this file uses the plain setupServer helper above,
// which fills in a safe default). sweep == nil uses defaultUnconfiguredSweep.
func setupServerWithSweep(t *testing.T, sender webhook.SenderInterface, identify IdentifyFunc, getBalances GetBalancesFunc, currentCallbackURL string, sweep SweepFunc, ootleRecoveryAccount string) (*Server, *invoice.Store, *webhook.Store, *pgxpool.Pool) {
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

	invoiceStore := invoice.NewStore(pool, func(paymentID string) (string, error) {
		return "fake-address-for-" + paymentID, nil
	})
	webhookStore := webhook.NewStore(pool)

	if identify == nil {
		identify = func() (*tari_generated.GetIdentityResponse, error) {
			return &tari_generated.GetIdentityResponse{PublicAddress: "fake-wallet-address"}, nil
		}
	}
	if getBalances == nil {
		getBalances = func() (*tari_generated.GetBalanceResponse, error) {
			return &tari_generated.GetBalanceResponse{AvailableBalance: 1234}, nil
		}
	}
	if sweep == nil {
		sweep = defaultUnconfiguredSweep
	}

	srv, err := New(invoiceStore, webhookStore, sender, identify, getBalances, currentCallbackURL, sweep, ootleRecoveryAccount)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return srv, invoiceStore, webhookStore, pool
}

// fakeSender never performs real HTTP requests — used throughout this test file per
// the same "don't hit real HTTP" requirement webhook/eventwatcher tests follow.
type fakeSender struct {
	statusCode int
	err        error
	calls      int

	// lastCallbackURL records the callbackURL argument Send was most recently
	// invoked with — used by TestHandleWebhookRetry_UsesCurrentlyConfiguredCallbackURL
	// below (the I2 fix, task brief part 2) to assert the retry route actually
	// sent to the currently-configured URL, not the one stored on the delivery
	// row.
	lastCallbackURL string
}

func (f *fakeSender) Send(ctx context.Context, callbackURL string, payload []byte) (int, error) {
	f.calls++
	f.lastCallbackURL = callbackURL
	return f.statusCode, f.err
}

// testAdminAuthToken is the shared bearer token used throughout this test file's
// RegisterRoutes calls — arbitrary, but non-empty (an empty token is itself covered
// separately, see requireAuth's fail-closed behavior tested in auth_test.go... no,
// actually tested below in this file via TestRequireAuth_*).
const testAdminAuthToken = "test-admin-token-do-not-use-in-prod"

// authedRequest builds an httptest.Request with a valid Authorization: Bearer header
// for testAdminAuthToken, for tests exercising handler behavior rather than the auth
// middleware itself.
func authedRequest(method, target string, body io.Reader) *http.Request {
	req := httptest.NewRequest(method, target, body)
	req.Header.Set("Authorization", "Bearer "+testAdminAuthToken)
	return req
}

func TestHandleDashboard_RendersExpectedContent(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	srv, invoiceStore, webhookStore := setupServer(t, sender, nil, nil, testDeliveryCallbackURL)

	ctx := context.Background()
	inv, err := invoiceStore.Create(ctx, "order-dash", 5000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	if _, err := webhookStore.Create(ctx, inv.ID, "https://merchant.example/webhook", []byte(`{"event":"payment.seen"}`)); err != nil {
		t.Fatalf("create delivery: %v", err)
	}

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)

	req := authedRequest(http.MethodGet, "/admin", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d, body: %s", rec.Code, http.StatusOK, rec.Body.String())
	}

	body := rec.Body.String()
	for _, want := range []string{"fake-wallet-address", "order-dash", "1234", inv.PaymentID} {
		if !strings.Contains(body, want) {
			t.Errorf("dashboard body missing %q\nbody:\n%s", want, body)
		}
	}
}

func TestHandleDashboard_WalletErrorDegradesGracefully(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	identify := func() (*tari_generated.GetIdentityResponse, error) {
		return nil, errors.New("wallet: connection refused")
	}
	srv, _, _ := setupServer(t, sender, identify, nil, testDeliveryCallbackURL)

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)

	req := authedRequest(http.MethodGet, "/admin", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d (wallet error should degrade, not 500)", rec.Code, http.StatusOK)
	}
	if !strings.Contains(rec.Body.String(), "unable to reach wallet") {
		t.Errorf("dashboard body missing wallet error note, body:\n%s", rec.Body.String())
	}
}

// captureLog redirects the standard logger's output to an in-memory buffer for the
// duration of the calling test (restored via t.Cleanup) — used by
// TestHandleDashboard_WalletErrorDoesNotLeakDetail below to assert that the
// degraded-dashboard path still logs the real wallet error detail server-side, per
// the task brief's explicit "assert on the log output in the test, not just the
// response body" requirement.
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

// TestHandleDashboard_WalletErrorDoesNotLeakDetail covers the dashboard-
// degradation path's generic-error fix (task brief part 3, I4 security-
// boundaries persona): the rendered page must not contain a fake-but-realistic
// wallet gRPC dial address from the underlying error, while the full detail is
// still logged server-side alongside a correlation id that also appears on the
// rendered page.
func TestHandleDashboard_WalletErrorDoesNotLeakDetail(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	sensitiveDetail := "rpc error: code = Unavailable desc = connection error: dial tcp 10.0.0.5:18143: connect: connection refused"
	identify := func() (*tari_generated.GetIdentityResponse, error) {
		return nil, errors.New(sensitiveDetail)
	}
	srv, _, _ := setupServer(t, sender, identify, nil, testDeliveryCallbackURL)
	logBuf := captureLog(t)

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)

	req := authedRequest(http.MethodGet, "/admin", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d (wallet error should degrade, not 500)", rec.Code, http.StatusOK)
	}

	body := rec.Body.String()
	if strings.Contains(body, "10.0.0.5") || strings.Contains(body, "dial tcp") {
		t.Errorf("dashboard body leaks internal wallet gRPC dial detail:\n%s", body)
	}
	if !strings.Contains(body, "unable to reach wallet") {
		t.Errorf("dashboard body missing the generic wallet error note, body:\n%s", body)
	}

	// Extract the correlation id the generic message embeds (format:
	// "correlation_id: <uuid>)") to confirm it also appears in the server log
	// alongside the real error detail.
	const marker = "correlation_id: "
	idx := strings.Index(body, marker)
	if idx == -1 {
		t.Fatalf("dashboard body missing a correlation_id, body:\n%s", body)
	}
	rest := body[idx+len(marker):]
	end := strings.IndexAny(rest, ")<")
	if end == -1 {
		t.Fatalf("could not find end of correlation_id in body:\n%s", body)
	}
	correlationID := rest[:end]

	if !strings.Contains(logBuf.String(), sensitiveDetail) {
		t.Errorf("server log missing the full wallet error detail, log:\n%s", logBuf.String())
	}
	if !strings.Contains(logBuf.String(), correlationID) {
		t.Errorf("server log missing the correlation id %q rendered on the dashboard, log:\n%s", correlationID, logBuf.String())
	}
}

func TestHandleInvoices_FiltersByStatus(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	srv, invoiceStore, _ := setupServer(t, sender, nil, nil, testDeliveryCallbackURL)
	ctx := context.Background()

	pending, err := invoiceStore.Create(ctx, "order-pending", 100, time.Hour)
	if err != nil {
		t.Fatalf("create pending invoice: %v", err)
	}
	confirmed, err := invoiceStore.Create(ctx, "order-confirmed", 200, time.Hour)
	if err != nil {
		t.Fatalf("create confirmed invoice: %v", err)
	}
	now := time.Now().UTC()
	if err := invoiceStore.UpdateStatus(ctx, confirmed.ID, invoice.StatusConfirmed, &now); err != nil {
		t.Fatalf("update status: %v", err)
	}

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)

	req := authedRequest(http.MethodGet, "/admin/invoices?status=confirmed", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "order-confirmed") {
		t.Errorf("body missing order-confirmed:\n%s", body)
	}
	if strings.Contains(body, "order-pending") {
		t.Errorf("body should NOT contain order-pending when filtered to status=confirmed:\n%s", body)
	}
	_ = pending
}

func TestHandleWebhookRetry_CallsSenderAndUpdatesRecord(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	srv, invoiceStore, webhookStore := setupServer(t, sender, nil, nil, testDeliveryCallbackURL)
	ctx := context.Background()

	inv, err := invoiceStore.Create(ctx, "order-retry", 100, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	delivery, err := webhookStore.Create(ctx, inv.ID, "https://merchant.example/webhook", []byte(`{}`))
	if err != nil {
		t.Fatalf("create delivery: %v", err)
	}
	// Seed it as already-failed, as if a prior automatic attempt had failed.
	if err := webhookStore.MarkFailed(ctx, delivery.ID, nil, "initial failure"); err != nil {
		t.Fatalf("seed failed delivery: %v", err)
	}

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)

	req := authedRequest(http.MethodPost, "/admin/webhooks/"+delivery.ID.String()+"/retry", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d, body: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	if sender.calls != 1 {
		t.Errorf("sender.calls = %d, want 1 (retry route must call through to the sender)", sender.calls)
	}

	got, err := webhookStore.GetByID(ctx, delivery.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != webhook.StatusDelivered {
		t.Errorf("Status = %q, want %q after successful retry", got.Status, webhook.StatusDelivered)
	}
	if got.Attempts != 1 {
		t.Errorf("Attempts = %d, want 1", got.Attempts)
	}

	if !strings.Contains(rec.Body.String(), "retried successfully") {
		t.Errorf("retry response body missing success flash message:\n%s", rec.Body.String())
	}
}

// TestHandleWebhookRetry_UsesCurrentlyConfiguredCallbackURL is the I2
// security-boundaries regression test (task brief part 2): a delivery row's stored
// CallbackURL is deliberately set to one value at creation time, then the Server
// under test is configured (via setupServer's currentCallbackURL param, i.e. New's
// callbackURL argument) with a DIFFERENT "currently configured" URL. The retry route
// must send to the CURRENT url, not the one frozen on the row — asserted directly on
// what URL the spy sender actually received, not merely that the row's stored
// CallbackURL column is unchanged (it must remain unchanged too: this fix only
// changes where THIS attempt's HTTP POST goes, never what's persisted).
func TestHandleWebhookRetry_UsesCurrentlyConfiguredCallbackURL(t *testing.T) {
	const (
		staleStoredURL       = "https://old-staging.example/webhook"
		currentConfiguredURL = "https://current.example/webhook"
	)

	sender := &fakeSender{statusCode: 200}
	srv, invoiceStore, webhookStore := setupServer(t, sender, nil, nil, currentConfiguredURL)
	ctx := context.Background()

	inv, err := invoiceStore.Create(ctx, "order-stale-url", 100, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	// Delivery row is created with the STALE URL, as if it had been created back
	// when that was the configured callback URL.
	delivery, err := webhookStore.Create(ctx, inv.ID, staleStoredURL, []byte(`{}`))
	if err != nil {
		t.Fatalf("create delivery: %v", err)
	}
	if err := webhookStore.MarkFailed(ctx, delivery.ID, nil, "initial failure"); err != nil {
		t.Fatalf("seed failed delivery: %v", err)
	}

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)

	req := authedRequest(http.MethodPost, "/admin/webhooks/"+delivery.ID.String()+"/retry", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d, body: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	if sender.calls != 1 {
		t.Fatalf("sender.calls = %d, want 1", sender.calls)
	}
	if sender.lastCallbackURL != currentConfiguredURL {
		t.Errorf("sender received callbackURL = %q, want the CURRENTLY configured URL %q (not the stale stored URL %q)", sender.lastCallbackURL, currentConfiguredURL, staleStoredURL)
	}

	// The stored row's own CallbackURL column must remain exactly what it was
	// created with — this fix only changes where the retry attempt's HTTP POST
	// goes, never what's persisted on the delivery row.
	got, err := webhookStore.GetByID(ctx, delivery.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.CallbackURL != staleStoredURL {
		t.Errorf("stored CallbackURL = %q, want unchanged %q", got.CallbackURL, staleStoredURL)
	}
}

// TestHandleWebhookRetry_AlreadyDeliveredReturns409 is the I2 security-boundaries
// regression test's other half (task brief part 2): a retry on a row whose status is
// already `delivered` must be rejected with 409 Conflict and must NOT reach the
// sender at all (i.e. the status check happens before any side effect).
func TestHandleWebhookRetry_AlreadyDeliveredReturns409(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	srv, invoiceStore, webhookStore := setupServer(t, sender, nil, nil, testDeliveryCallbackURL)
	ctx := context.Background()

	inv, err := invoiceStore.Create(ctx, "order-already-delivered", 100, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	delivery, err := webhookStore.Create(ctx, inv.ID, testDeliveryCallbackURL, []byte(`{}`))
	if err != nil {
		t.Fatalf("create delivery: %v", err)
	}
	if err := webhookStore.MarkDelivered(ctx, delivery.ID, 200); err != nil {
		t.Fatalf("seed delivered delivery: %v", err)
	}

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)

	req := authedRequest(http.MethodPost, "/admin/webhooks/"+delivery.ID.String()+"/retry", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d, body: %s", rec.Code, http.StatusConflict, rec.Body.String())
	}
	if sender.calls != 0 {
		t.Errorf("sender.calls = %d, want 0 (retry on an already-delivered row must not call the sender)", sender.calls)
	}

	got, err := webhookStore.GetByID(ctx, delivery.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Attempts != 0 {
		t.Errorf("Attempts = %d, want 0 (rejected retry must not increment attempts)", got.Attempts)
	}
	if got.Status != webhook.StatusDelivered {
		t.Errorf("Status = %q, want unchanged %q", got.Status, webhook.StatusDelivered)
	}
}

// ---- static asset tests (task brief part 5, I11/I15: self-host HTMX) ----

// TestHandleHTMXStatic_ReturnsEmbeddedFile confirms GET /admin/static/htmx.min.js
// returns 200 with a JS content-type and a non-empty body — and, per this route's
// documented "not privileged data" call (see RegisterRoutes' doc comment),
// succeeds with NO Authorization header at all, unlike every other /admin* route.
func TestHandleHTMXStatic_ReturnsEmbeddedFile(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	srv, _, _ := setupServer(t, sender, nil, nil, testDeliveryCallbackURL)

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)

	// Deliberately unauthenticated request — httptest.NewRequest, not
	// authedRequest — see this test's doc comment above.
	req := httptest.NewRequest(http.MethodGet, "/admin/static/htmx.min.js", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}

	contentType := rec.Header().Get("Content-Type")
	if !strings.Contains(contentType, "javascript") {
		t.Errorf("Content-Type = %q, want it to contain %q", contentType, "javascript")
	}

	body := rec.Body.Bytes()
	if len(body) == 0 {
		t.Fatal("body is empty, want the embedded htmx.min.js contents")
	}
	// A light sanity check that this is actually htmx (not an empty/
	// placeholder stand-in file) without pinning to its exact minified
	// bytes, which would make this test brittle across htmx version bumps.
	if !strings.Contains(string(body), "htmx") {
		t.Errorf("body does not contain the string %q, does not look like htmx.min.js", "htmx")
	}
}

func TestHandleWebhookRetry_UnknownIDReturns404(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	srv, _, _ := setupServer(t, sender, nil, nil, testDeliveryCallbackURL)

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)

	req := authedRequest(http.MethodPost, "/admin/webhooks/00000000-0000-0000-0000-000000000000/retry", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusNotFound)
	}
}

// ---- auth tests (S1/I19 admin-auth fix, task brief "fix C2 and add auth", part 2)
// ----

// adminRouteTestCases enumerates every admin route this fix must protect, per the
// brief's explicit "confirm the retry route specifically still requires auth" and
// "EACH admin route" instructions.
func adminRouteTestCases() []struct {
	name   string
	method string
	target string
} {
	return []struct {
		name   string
		method string
		target string
	}{
		{"dashboard", http.MethodGet, "/admin"},
		{"invoices list", http.MethodGet, "/admin/invoices"},
		{"webhook retry", http.MethodPost, "/admin/webhooks/00000000-0000-0000-0000-000000000000/retry"},
		{"invoice sweep", http.MethodPost, "/admin/invoices/00000000-0000-0000-0000-000000000000/sweep"},
	}
}

// TestRequireAuth_MissingHeaderReturns401 covers every admin route with no
// Authorization header at all.
func TestRequireAuth_MissingHeaderReturns401(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	srv, _, _ := setupServer(t, sender, nil, nil, testDeliveryCallbackURL)

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)

	for _, tc := range adminRouteTestCases() {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.target, nil)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			if rec.Code != http.StatusUnauthorized {
				t.Errorf("status = %d, want %d (no Authorization header)", rec.Code, http.StatusUnauthorized)
			}
			if rec.Header().Get("WWW-Authenticate") == "" {
				t.Errorf("WWW-Authenticate header missing on 401 response")
			}
		})
	}
}

// TestRequireAuth_WrongTokenReturns401 covers every admin route with a
// well-formed but incorrect bearer token.
func TestRequireAuth_WrongTokenReturns401(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	srv, _, _ := setupServer(t, sender, nil, nil, testDeliveryCallbackURL)

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)

	for _, tc := range adminRouteTestCases() {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.target, nil)
			req.Header.Set("Authorization", "Bearer wrong-token")
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			if rec.Code != http.StatusUnauthorized {
				t.Errorf("status = %d, want %d (wrong token)", rec.Code, http.StatusUnauthorized)
			}
			if rec.Header().Get("WWW-Authenticate") == "" {
				t.Errorf("WWW-Authenticate header missing on 401 response")
			}
		})
	}
}

// TestRequireAuth_CorrectTokenReachesHandler covers every admin route with the
// correct bearer token, confirming the request reaches the real handler (i.e. never
// a 401) — for the retry route specifically this also confirms the sender was
// actually invoked, not just that some 2xx/404 status was returned.
func TestRequireAuth_CorrectTokenReachesHandler(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	srv, invoiceStore, webhookStore := setupServer(t, sender, nil, nil, testDeliveryCallbackURL)
	ctx := context.Background()

	inv, err := invoiceStore.Create(ctx, "order-auth-retry", 100, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	delivery, err := webhookStore.Create(ctx, inv.ID, "https://merchant.example/webhook", []byte(`{}`))
	if err != nil {
		t.Fatalf("create delivery: %v", err)
	}
	if err := webhookStore.MarkFailed(ctx, delivery.ID, nil, "initial failure"); err != nil {
		t.Fatalf("seed failed delivery: %v", err)
	}

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)

	for _, tc := range []struct {
		name       string
		method     string
		target     string
		wantStatus int
	}{
		{"dashboard", http.MethodGet, "/admin", http.StatusOK},
		{"invoices list", http.MethodGet, "/admin/invoices", http.StatusOK},
		{"webhook retry", http.MethodPost, "/admin/webhooks/" + delivery.ID.String() + "/retry", http.StatusOK},
		// Unknown invoice id: confirms this route reaches the real handler (404,
		// not 401) with the correct token — the sweep-specific happy/failure
		// paths are covered in TestHandleSweep_* below.
		{"invoice sweep", http.MethodPost, "/admin/invoices/00000000-0000-0000-0000-000000000000/sweep", http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := authedRequest(tc.method, tc.target, nil)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Errorf("status = %d, want %d (correct token must reach the real handler), body: %s", rec.Code, tc.wantStatus, rec.Body.String())
			}
		})
	}

	if sender.calls != 1 {
		t.Errorf("sender.calls = %d, want 1 (retry route with correct token must call through to the sender)", sender.calls)
	}
}

// TestRequireAuth_RetryRouteSpecificallyRequiresAuth is a dedicated, narrowly-scoped
// regression test for the retry POST route per the brief's explicit callout: "this
// was the one people most likely to bypass in a quick fix". Verifies both that an
// unauthenticated retry attempt is rejected AND that it never reaches the sender
// (i.e. the auth check happens before any side effect, not just before the response
// is written).
func TestRequireAuth_RetryRouteSpecificallyRequiresAuth(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	srv, invoiceStore, webhookStore := setupServer(t, sender, nil, nil, testDeliveryCallbackURL)
	ctx := context.Background()

	inv, err := invoiceStore.Create(ctx, "order-retry-noauth", 100, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	delivery, err := webhookStore.Create(ctx, inv.ID, "https://merchant.example/webhook", []byte(`{}`))
	if err != nil {
		t.Fatalf("create delivery: %v", err)
	}
	if err := webhookStore.MarkFailed(ctx, delivery.ID, nil, "initial failure"); err != nil {
		t.Fatalf("seed failed delivery: %v", err)
	}

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)

	req := httptest.NewRequest(http.MethodPost, "/admin/webhooks/"+delivery.ID.String()+"/retry", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d (retry route without auth must be rejected)", rec.Code, http.StatusUnauthorized)
	}
	if sender.calls != 0 {
		t.Errorf("sender.calls = %d, want 0 (retry must not reach the sender without valid auth)", sender.calls)
	}

	got, err := webhookStore.GetByID(ctx, delivery.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Attempts != 0 {
		t.Errorf("Attempts = %d, want 0 (retry without auth must not increment attempts)", got.Attempts)
	}
}

// TestRequireAuth_EmptyTokenAlwaysRejects covers requireAuth's fail-closed behavior:
// an empty configured token must reject every request, even one with an empty
// Authorization header/token, rather than treating "" == "" as a match. This is
// defense-in-depth for a caller bug — cmd/gateway/main.go is expected to never call
// RegisterRoutes with an empty token in the first place (see that function's own
// "don't register admin routes at all if unset" logic), but this test ensures the
// middleware itself doesn't silently open up if that invariant is ever violated.
func TestRequireAuth_EmptyTokenAlwaysRejects(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	srv, _, _ := setupServer(t, sender, nil, nil, testDeliveryCallbackURL)

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, "")

	req := httptest.NewRequest(http.MethodGet, "/admin", nil)
	req.Header.Set("Authorization", "Bearer ")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want %d (empty configured token must always reject)", rec.Code, http.StatusUnauthorized)
	}
}

// ---- browser sign-in (HTTP Basic), cross-site protection, paging ----

func TestRequireAuth_BasicPasswordIsAccepted(t *testing.T) {
	srv, _, _ := setupServer(t, &fakeSender{}, nil, nil, testDeliveryCallbackURL)
	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)

	for _, tc := range []struct {
		name     string
		username string
		password string
		want     int
	}{
		{"token as password, any username", "admin", testAdminAuthToken, http.StatusOK},
		{"token as password, empty username", "", testAdminAuthToken, http.StatusOK},
		{"wrong password", "admin", "not-the-token", http.StatusUnauthorized},
		{"token as username only", testAdminAuthToken, "", http.StatusUnauthorized},
	} {
		req := httptest.NewRequest(http.MethodGet, "/admin/invoices", nil)
		req.SetBasicAuth(tc.username, tc.password)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != tc.want {
			t.Errorf("%s: status = %d, want %d", tc.name, rec.Code, tc.want)
		}
	}
}

// The 401 must carry a Basic challenge, or a browser never shows a sign-in prompt.
func TestRequireAuth_ChallengeOffersBasic(t *testing.T) {
	srv, _, _ := setupServer(t, &fakeSender{}, nil, nil, testDeliveryCallbackURL)
	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}
	challenges := rec.Header().Values("WWW-Authenticate")
	if len(challenges) == 0 || !strings.HasPrefix(challenges[0], "Basic ") {
		t.Errorf("WWW-Authenticate = %v, want a Basic challenge first", challenges)
	}
}

// A browser that holds the admin's Basic credentials attaches them to any request
// to the gateway, including one triggered by another site. The retry button must
// refuse those.
func TestWebhookRetry_CrossSiteRequestIsRefused(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	srv, _, _ := setupServer(t, sender, nil, nil, testDeliveryCallbackURL)
	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)

	post := func(setHeaders func(*http.Request)) int {
		req := httptest.NewRequest(http.MethodPost, "/admin/webhooks/"+uuid.New().String()+"/retry", nil)
		req.SetBasicAuth("admin", testAdminAuthToken)
		setHeaders(req)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Code
	}

	if got := post(func(r *http.Request) { r.Header.Set("Sec-Fetch-Site", "cross-site") }); got != http.StatusForbidden {
		t.Errorf("cross-site (Sec-Fetch-Site): status = %d, want %d", got, http.StatusForbidden)
	}
	if got := post(func(r *http.Request) { r.Header.Set("Origin", "https://evil.example") }); got != http.StatusForbidden {
		t.Errorf("cross-site (Origin): status = %d, want %d", got, http.StatusForbidden)
	}
	// Same-origin and non-browser requests reach the handler (404: unknown delivery).
	if got := post(func(r *http.Request) { r.Header.Set("Sec-Fetch-Site", "same-origin") }); got != http.StatusNotFound {
		t.Errorf("same-origin: status = %d, want %d", got, http.StatusNotFound)
	}
	if got := post(func(r *http.Request) {}); got != http.StatusNotFound {
		t.Errorf("no browser headers: status = %d, want %d", got, http.StatusNotFound)
	}
	if sender.calls != 0 {
		t.Errorf("sender.calls = %d, want 0", sender.calls)
	}
}

func TestHandleInvoices_Pages(t *testing.T) {
	srv, _, _ := setupServer(t, &fakeSender{}, nil, nil, testDeliveryCallbackURL)
	ctx := context.Background()
	total := InvoicesPageSize + 3
	for i := 0; i < total; i++ {
		if _, err := srv.invoiceStore.Create(ctx, fmt.Sprintf("order-page-%03d", i), 1000, time.Hour); err != nil {
			t.Fatalf("create invoice %d: %v", i, err)
		}
	}

	get := func(target string) string {
		t.Helper()
		rec := httptest.NewRecorder()
		srv.handleInvoices(rec, authedRequest(http.MethodGet, target, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s: status = %d, want 200", target, rec.Code)
		}
		return rec.Body.String()
	}

	first := get("/admin/invoices")
	if got := strings.Count(first, "order-page-"); got != InvoicesPageSize {
		t.Errorf("page 1 shows %d invoices, want %d", got, InvoicesPageSize)
	}
	if !strings.Contains(first, `href="/admin/invoices?page=2"`) {
		t.Error("page 1 has no link to page 2")
	}
	if strings.Contains(first, "Newer") {
		t.Error("page 1 has a link to a newer page")
	}

	second := get("/admin/invoices?page=2")
	if got := strings.Count(second, "order-page-"); got != 3 {
		t.Errorf("page 2 shows %d invoices, want 3", got)
	}
	if strings.Contains(second, "Older") {
		t.Error("the last page has a link to an older page")
	}
	if !strings.Contains(second, `href="/admin/invoices"`) {
		t.Error("page 2 has no link back to page 1")
	}

	// A nonsense page number falls back to the first page.
	if got := strings.Count(get("/admin/invoices?page=abc"), "order-page-"); got != InvoicesPageSize {
		t.Errorf("page=abc shows %d invoices, want %d", got, InvoicesPageSize)
	}
}

// ---- sweep route tests (task brief "Ootle L2 stablecoin/native-resource payment
// support in taripay-gateway", section 5/6) ----

const testRecoveryAccount = "component_recovery0000000000000000000000000000000000000000000000000000"

// createFlaggedOotleInvoice seeds an Ootle invoice with OotleTrapdoorFlagged already
// set true, for the sweep tests below.
func createFlaggedOotleInvoice(t *testing.T, invoiceStore *invoice.Store, orderRef, componentAddress string) *invoice.Invoice {
	t.Helper()
	ctx := context.Background()
	instantiate := func(ctx context.Context, paymentID string, resourceAddress string, expectedAmount uint64) (string, error) {
		return componentAddress, nil
	}
	inv, err := invoiceStore.CreateOotle(ctx, orderRef, "resource_00", 1000, time.Hour, instantiate)
	if err != nil {
		t.Fatalf("CreateOotle() error = %v", err)
	}
	if err := invoiceStore.FlagTrapdoor(ctx, inv.ID); err != nil {
		t.Fatalf("FlagTrapdoor() error = %v", err)
	}
	got, err := invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	return got
}

// TestHandleSweep_SuccessCallsSweepThenClearsTrapdoor covers the happy path (task
// brief section 6): a successful sweep must call the injected SweepFunc with the
// invoice's component address and the configured recovery account, THEN clear the
// trapdoor flag, and render a success flash message.
func TestHandleSweep_SuccessCallsSweepThenClearsTrapdoor(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	var gotComponent, gotRecovery string
	sweepCalls := 0
	sweep := func(ctx context.Context, componentAddress, recoveryAccount string) error {
		sweepCalls++
		gotComponent = componentAddress
		gotRecovery = recoveryAccount
		return nil
	}
	srv, invoiceStore, _, _ := setupServerWithSweep(t, sender, nil, nil, testDeliveryCallbackURL, sweep, testRecoveryAccount)

	inv := createFlaggedOotleInvoice(t, invoiceStore, "order-sweep-success", "component_sweep_success")

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)

	req := authedRequest(http.MethodPost, "/admin/invoices/"+inv.ID.String()+"/sweep", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d, body: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	if sweepCalls != 1 {
		t.Fatalf("sweep called %d times, want 1", sweepCalls)
	}
	if gotComponent != *inv.OotleComponentAddress {
		t.Errorf("sweep called with componentAddress = %q, want %q", gotComponent, *inv.OotleComponentAddress)
	}
	if gotRecovery != testRecoveryAccount {
		t.Errorf("sweep called with recoveryAccount = %q, want %q", gotRecovery, testRecoveryAccount)
	}
	if !strings.Contains(rec.Body.String(), "swept successfully") {
		t.Errorf("response body missing success flash message:\n%s", rec.Body.String())
	}

	got, err := invoiceStore.GetByID(context.Background(), inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.OotleTrapdoorFlagged {
		t.Errorf("OotleTrapdoorFlagged after successful sweep = true, want false (ClearTrapdoor must run after a successful sweep)")
	}
}

// TestHandleSweep_FailureLeavesTrapdoorFlagged confirms a failing SweepFunc call
// does NOT clear the trapdoor flag — the flag must stay set (visible, retryable)
// when the funds were never actually recovered.
func TestHandleSweep_FailureLeavesTrapdoorFlagged(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	wantErr := errors.New("ootlepay: sweep component_sweep_fail: tx rejected: Only the operator may sweep this invoice")
	sweep := func(ctx context.Context, componentAddress, recoveryAccount string) error {
		return wantErr
	}
	srv, invoiceStore, _, _ := setupServerWithSweep(t, sender, nil, nil, testDeliveryCallbackURL, sweep, testRecoveryAccount)

	inv := createFlaggedOotleInvoice(t, invoiceStore, "order-sweep-fail", "component_sweep_fail")

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)

	req := authedRequest(http.MethodPost, "/admin/invoices/"+inv.ID.String()+"/sweep", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d, body: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "Sweep failed") {
		t.Errorf("response body missing failure flash message:\n%s", rec.Body.String())
	}

	got, err := invoiceStore.GetByID(context.Background(), inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if !got.OotleTrapdoorFlagged {
		t.Errorf("OotleTrapdoorFlagged after failed sweep = false, want true (ClearTrapdoor must not run when the sweep itself failed)")
	}
}

// TestHandleSweep_NotTrapdoorFlaggedReturns409 confirms an invoice with no
// trapdoor-flagged funds is rejected with 409 Conflict, and never reaches the
// SweepFunc at all (same "reject before any side effect" precedent as
// TestHandleWebhookRetry_AlreadyDeliveredReturns409).
func TestHandleSweep_NotTrapdoorFlaggedReturns409(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	sweepCalls := 0
	sweep := func(ctx context.Context, componentAddress, recoveryAccount string) error {
		sweepCalls++
		return nil
	}
	srv, invoiceStore, _, _ := setupServerWithSweep(t, sender, nil, nil, testDeliveryCallbackURL, sweep, testRecoveryAccount)

	ctx := context.Background()
	instantiate := func(ctx context.Context, paymentID string, resourceAddress string, expectedAmount uint64) (string, error) {
		return "component_not_flagged", nil
	}
	inv, err := invoiceStore.CreateOotle(ctx, "order-sweep-not-flagged", "resource_00", 1000, time.Hour, instantiate)
	if err != nil {
		t.Fatalf("CreateOotle() error = %v", err)
	}

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)

	req := authedRequest(http.MethodPost, "/admin/invoices/"+inv.ID.String()+"/sweep", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d, body: %s", rec.Code, http.StatusConflict, rec.Body.String())
	}
	if sweepCalls != 0 {
		t.Errorf("sweep called %d times, want 0 (must not sweep an invoice with no trapdoor-flagged funds)", sweepCalls)
	}
}

// TestHandleSweep_UnknownIDReturns404 mirrors
// TestHandleWebhookRetry_UnknownIDReturns404's precedent for the sweep route.
func TestHandleSweep_UnknownIDReturns404(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	srv, _, _ := setupServer(t, sender, nil, nil, testDeliveryCallbackURL)

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)

	req := authedRequest(http.MethodPost, "/admin/invoices/00000000-0000-0000-0000-000000000000/sweep", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusNotFound)
	}
}

// TestRequireAuth_SweepRouteSpecificallyRequiresAuth is the sweep route's own
// dedicated auth-required test (task brief section 6's explicit requirement: "same
// pattern as this package's existing auth tests for the webhook-retry route" — see
// TestRequireAuth_RetryRouteSpecificallyRequiresAuth above). Verifies both that an
// unauthenticated sweep attempt is rejected AND that it never reaches the SweepFunc
// (i.e. the auth check happens before any side effect).
func TestRequireAuth_SweepRouteSpecificallyRequiresAuth(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	sweepCalls := 0
	sweep := func(ctx context.Context, componentAddress, recoveryAccount string) error {
		sweepCalls++
		return nil
	}
	srv, invoiceStore, _, _ := setupServerWithSweep(t, sender, nil, nil, testDeliveryCallbackURL, sweep, testRecoveryAccount)

	inv := createFlaggedOotleInvoice(t, invoiceStore, "order-sweep-noauth", "component_sweep_noauth")

	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)

	req := httptest.NewRequest(http.MethodPost, "/admin/invoices/"+inv.ID.String()+"/sweep", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d (sweep route without auth must be rejected)", rec.Code, http.StatusUnauthorized)
	}
	if sweepCalls != 0 {
		t.Errorf("sweep called %d times, want 0 (sweep must not reach the SweepFunc without valid auth)", sweepCalls)
	}

	got, err := invoiceStore.GetByID(context.Background(), inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if !got.OotleTrapdoorFlagged {
		t.Errorf("OotleTrapdoorFlagged = false, want unchanged true (unauthenticated request must have no effect)")
	}
}
