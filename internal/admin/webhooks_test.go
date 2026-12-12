package admin

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/webhook"
)

// seedDelivery inserts a webhook_deliveries row with a chosen event, status, attempt
// count and age, which webhook.Store's own methods cannot set directly.
func seedDelivery(t *testing.T, invoiceStore *invoice.Store, invoiceID uuid.UUID, event, status string, attempts int, createdAt time.Time) uuid.UUID {
	t.Helper()
	id := uuid.New()
	_, err := invoiceStore.Pool().Exec(context.Background(), `
		INSERT INTO webhook_deliveries (id, invoice_id, callback_url, payload, status, attempts, created_at)
		VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7)
	`, id, invoiceID, testDeliveryCallbackURL, fmt.Sprintf(`{"event": %q}`, event), status, attempts, createdAt)
	if err != nil {
		t.Fatalf("seed delivery: %v", err)
	}
	return id
}

func newInvoice(t *testing.T, invoiceStore *invoice.Store, orderRef string) uuid.UUID {
	t.Helper()
	inv, err := invoiceStore.Create(context.Background(), orderRef, 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	return inv.ID
}

func serve(t *testing.T, srv *Server, req *http.Request) *httptest.ResponseRecorder {
	t.Helper()
	mux := http.NewServeMux()
	srv.RegisterRoutes(mux, testAdminAuthToken)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func retryURL(id uuid.UUID) string {
	return "/admin/webhooks/" + id.String() + "/retry"
}

// The deliveries a test seeds, one of each kind the webhook list distinguishes.
type seededDeliveries struct {
	pending, failed, delivered, abandoned, heldPastWindow uuid.UUID
}

func seedEveryKind(t *testing.T, invoiceStore *invoice.Store) seededDeliveries {
	t.Helper()
	now := time.Now().UTC()
	inv := newInvoice(t, invoiceStore, "order-webhooks")
	return seededDeliveries{
		// Waiting behind an earlier delivery for longer than its own retry window;
		// never attempted.
		heldPastWindow: seedDelivery(t, invoiceStore, inv, "test.held", webhook.StatusPending, 0, now.Add(-webhook.DefaultRetryMaxAge-time.Hour)),
		abandoned:      seedDelivery(t, invoiceStore, inv, "test.abandoned", webhook.StatusFailed, 5, now.Add(-webhook.DefaultRetryMaxAge-time.Minute)),
		failed:         seedDelivery(t, invoiceStore, inv, "test.failed", webhook.StatusFailed, 2, now.Add(-3*time.Minute)),
		delivered:      seedDelivery(t, invoiceStore, inv, "test.delivered", webhook.StatusDelivered, 1, now.Add(-2*time.Minute)),
		pending:        seedDelivery(t, invoiceStore, inv, "test.pending", webhook.StatusPending, 0, now.Add(-time.Minute)),
	}
}

func TestHandleWebhooks_FiltersByStatus(t *testing.T) {
	srv, invoiceStore, _ := setupServer(t, &fakeSender{statusCode: 200}, nil, nil, testDeliveryCallbackURL)
	seedEveryKind(t, invoiceStore)

	for _, tc := range []struct {
		filter string
		want   []string
	}{
		{"", []string{"test.pending", "test.failed", "test.delivered", "test.abandoned", "test.held"}},
		{"pending", []string{"test.pending", "test.held"}},
		{"failed", []string{"test.failed", "test.abandoned"}},
		{"delivered", []string{"test.delivered"}},
		{"abandoned", []string{"test.abandoned"}},
		{"no-such-status", nil},
	} {
		target := "/admin/webhooks"
		if tc.filter != "" {
			target += "?status=" + tc.filter
		}
		rec := serve(t, srv, authedRequest(http.MethodGet, target, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s: status = %d, want 200", target, rec.Code)
		}
		body := rec.Body.String()
		for _, event := range []string{"test.pending", "test.failed", "test.delivered", "test.abandoned", "test.held"} {
			want := false
			for _, w := range tc.want {
				want = want || w == event
			}
			if got := strings.Contains(body, event); got != want {
				t.Errorf("GET %s: shows %s = %v, want %v", target, event, got, want)
			}
		}
	}
}

// Retry is offered for every failed delivery and for a pending one past its retry
// window, and not for a delivered one or a pending one the worker is about to send.
func TestHandleWebhooks_RetryButtons(t *testing.T) {
	srv, invoiceStore, _ := setupServer(t, &fakeSender{statusCode: 200}, nil, nil, testDeliveryCallbackURL)
	seeded := seedEveryKind(t, invoiceStore)

	rec := serve(t, srv, authedRequest(http.MethodGet, "/admin/webhooks", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, tc := range []struct {
		name string
		id   uuid.UUID
		want bool
	}{
		{"failed", seeded.failed, true},
		{"abandoned", seeded.abandoned, true},
		{"pending past its window", seeded.heldPastWindow, true},
		{"pending", seeded.pending, false},
		{"delivered", seeded.delivered, false},
	} {
		if got := strings.Contains(body, retryURL(tc.id)); got != tc.want {
			t.Errorf("%s: Retry shown = %v, want %v", tc.name, got, tc.want)
		}
	}
	if !strings.Contains(body, "failed (abandoned)") {
		t.Errorf("the abandoned delivery is not marked as abandoned:\n%s", body)
	}
	// The buttons re-render this page's list.
	if !strings.Contains(body, `hx-target="#webhook-list"`) || !strings.Contains(body, retryURL(seeded.failed)+"?view=list") {
		t.Errorf("Retry buttons do not target the list:\n%s", body)
	}
}

func TestHandleWebhooks_Pages(t *testing.T) {
	srv, invoiceStore, _ := setupServer(t, &fakeSender{}, nil, nil, testDeliveryCallbackURL)
	inv := newInvoice(t, invoiceStore, "order-webhook-pages")
	now := time.Now().UTC()
	total := WebhooksPageSize + 3
	for i := 0; i < total; i++ {
		seedDelivery(t, invoiceStore, inv, "test.page", webhook.StatusPending, 0, now.Add(-time.Duration(i)*time.Second))
	}

	get := func(target string) string {
		t.Helper()
		rec := serve(t, srv, authedRequest(http.MethodGet, target, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s: status = %d, want 200", target, rec.Code)
		}
		return rec.Body.String()
	}

	first := get("/admin/webhooks?status=pending")
	if got := strings.Count(first, "test.page"); got != WebhooksPageSize {
		t.Errorf("page 1 shows %d deliveries, want %d", got, WebhooksPageSize)
	}
	if !strings.Contains(first, `href="/admin/webhooks?page=2&amp;status=pending"`) {
		t.Errorf("page 1 has no link to page 2 that keeps the filter:\n%s", first)
	}
	if strings.Contains(first, "Newer") {
		t.Error("page 1 has a link to a newer page")
	}

	second := get("/admin/webhooks?status=pending&page=2")
	if got := strings.Count(second, "test.page"); got != 3 {
		t.Errorf("page 2 shows %d deliveries, want 3", got)
	}
	if strings.Contains(second, "Older") {
		t.Error("the last page has a link to an older page")
	}
	if !strings.Contains(second, `href="/admin/webhooks?status=pending"`) {
		t.Error("page 2 has no link back to page 1")
	}
}

// A retry pressed on the list page re-renders that page of the list, with the
// outcome, rather than the dashboard's panel.
func TestHandleWebhookRetry_FromTheListReRendersTheList(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	srv, invoiceStore, webhookStore := setupServer(t, sender, nil, nil, testDeliveryCallbackURL)
	seeded := seedEveryKind(t, invoiceStore)

	rec := serve(t, srv, authedRequest(http.MethodPost, retryURL(seeded.abandoned)+"?view=list&status=failed", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200, body: %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, `id="webhook-list"`) || strings.Contains(body, `id="webhook-deliveries"`) {
		t.Errorf("response is not the webhook list fragment:\n%s", body)
	}
	if !strings.Contains(body, "retried successfully") {
		t.Errorf("response has no success message:\n%s", body)
	}
	// Still filtered to failed: the retried delivery is now delivered and gone from
	// it, the other failed one is still there.
	if strings.Contains(body, "test.abandoned") || !strings.Contains(body, "test.failed") {
		t.Errorf("response is not the failed list after the retry:\n%s", body)
	}
	if got, err := webhookStore.GetByID(context.Background(), seeded.abandoned); err != nil || got.Status != webhook.StatusDelivered {
		t.Errorf("retried delivery: %v, %v; want it delivered", got, err)
	}
	if sender.lastCallbackURL != testDeliveryCallbackURL {
		t.Errorf("sent to %q, want %q", sender.lastCallbackURL, testDeliveryCallbackURL)
	}
}

// A pending delivery past its retry window (held back behind another, never
// attempted) can be sent by hand.
func TestHandleWebhookRetry_PendingPastItsWindow(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	srv, invoiceStore, webhookStore := setupServer(t, sender, nil, nil, testDeliveryCallbackURL)
	seeded := seedEveryKind(t, invoiceStore)

	rec := serve(t, srv, authedRequest(http.MethodPost, retryURL(seeded.heldPastWindow), nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200, body: %s", rec.Code, rec.Body.String())
	}
	if sender.calls != 1 {
		t.Errorf("sender.calls = %d, want 1", sender.calls)
	}
	if got, err := webhookStore.GetByID(context.Background(), seeded.heldPastWindow); err != nil || got.Status != webhook.StatusDelivered || got.Attempts != 1 {
		t.Errorf("delivery after retry: %+v, %v; want delivered after 1 attempt", got, err)
	}
}

// With no callback URL configured, Retry sends nothing, records nothing, and says
// why; the list page says delivery is off.
func TestHandleWebhookRetry_NoCallbackURLSendsNothing(t *testing.T) {
	sender := &fakeSender{statusCode: 200}
	srv, invoiceStore, webhookStore := setupServer(t, sender, nil, nil, "")
	seeded := seedEveryKind(t, invoiceStore)

	rec := serve(t, srv, authedRequest(http.MethodPost, retryURL(seeded.failed), nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200, body: %s", rec.Code, rec.Body.String())
	}
	if sender.calls != 0 {
		t.Errorf("sender.calls = %d, want 0", sender.calls)
	}
	if !strings.Contains(rec.Body.String(), "webhook delivery is off") {
		t.Errorf("response does not say webhook delivery is off:\n%s", rec.Body.String())
	}
	if got, err := webhookStore.GetByID(context.Background(), seeded.failed); err != nil || got.Attempts != 2 {
		t.Errorf("delivery after retry: %+v, %v; want it untouched (2 attempts)", got, err)
	}

	list := serve(t, srv, authedRequest(http.MethodGet, "/admin/webhooks", nil)).Body.String()
	if !strings.Contains(list, "Webhook delivery is off") {
		t.Errorf("webhook list does not say delivery is off:\n%s", list)
	}
}

// The dashboard says how many deliveries have been abandoned, links to them, and
// offers Retry on the ones among its recent deliveries.
func TestHandleDashboard_ShowsAbandonedDeliveries(t *testing.T) {
	srv, invoiceStore, _ := setupServer(t, &fakeSender{statusCode: 200}, nil, nil, testDeliveryCallbackURL)
	seeded := seedEveryKind(t, invoiceStore)

	rec := serve(t, srv, authedRequest(http.MethodGet, "/admin", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"Abandoned webhook deliveries: 1.",
		`href="/admin/webhooks?status=abandoned"`,
		`href="/admin/webhooks"`,
		retryURL(seeded.abandoned) + `"`,
		`hx-target="#webhook-deliveries"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("dashboard missing %q:\n%s", want, body)
		}
	}
	if strings.Contains(body, retryURL(seeded.pending)) {
		t.Error("dashboard offers Retry for a pending delivery the worker is about to send")
	}
}
