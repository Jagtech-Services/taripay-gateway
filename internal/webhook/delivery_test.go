package webhook

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jagtech-Services/taripay-gateway/internal/safeurl"
)

// ---- redirects ----

// redirectServer answers a POST to the returned hook URL with code, pointing at
// another path on the same server, and counts the requests that path receives.
func redirectServer(t *testing.T, code int) (hookURL string, landingRequests *atomic.Int32) {
	t.Helper()
	landingRequests = &atomic.Int32{}
	mux := http.NewServeMux()
	mux.HandleFunc("/hook", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/landing", code)
	})
	mux.HandleFunc("/landing", func(w http.ResponseWriter, r *http.Request) {
		landingRequests.Add(1)
		w.WriteHeader(http.StatusOK)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv.URL + "/hook", landingRequests
}

// Go's client would follow a 301, 302 or 303 with a GET that has no body, and a 307
// or 308 by re-sending the signed body to wherever Location points. The sender
// follows none of them: the 3xx itself is the result.
func TestSender_Send_DoesNotFollowRedirects(t *testing.T) {
	for _, code := range []int{
		http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther,
		http.StatusTemporaryRedirect, http.StatusPermanentRedirect,
	} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			hookURL, landing := redirectServer(t, code)
			got, err := NewSender("secret").Send(context.Background(), hookURL, []byte(`{"event":"payment.confirmed"}`))
			if err != nil {
				t.Fatalf("Send() error = %v, want nil (a redirect is a response, not a transport error)", err)
			}
			if got != code {
				t.Errorf("Send() status = %d, want %d", got, code)
			}
			if n := landing.Load(); n != 0 {
				t.Errorf("the redirect target received %d requests, want 0 (redirects must not be followed)", n)
			}
		})
	}
}

// A callback URL that redirects is a failed attempt, retried like any other, with an
// error that says what to fix. It is never recorded as delivered.
func TestWorker_RedirectIsAFailedAttempt(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()
	hookURL, landing := redirectServer(t, http.StatusFound)

	d, err := s.Create(ctx, invoiceID, hookURL, []byte(`{"event":"payment.confirmed"}`))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if n, err := NewWorker(s, NewSender("secret")).WithCallbackURL(hookURL).DeliverDue(ctx); err != nil || n != 1 {
		t.Fatalf("DeliverDue() = %d, %v; want 1, nil", n, err)
	}

	got := mustGet(t, s, d.ID)
	if got.Status != StatusFailed {
		t.Errorf("Status = %q, want %q", got.Status, StatusFailed)
	}
	if got.ResponseCode == nil || *got.ResponseCode != http.StatusFound {
		t.Errorf("ResponseCode = %v, want %d", got.ResponseCode, http.StatusFound)
	}
	if got.LastError == nil || !strings.Contains(*got.LastError, "redirect") {
		t.Errorf("LastError = %v, want it to say the callback URL redirects", got.LastError)
	}
	if got.RetriesExhausted() {
		t.Error("RetriesExhausted() = true, want false: a redirect is retried")
	}
	if n := landing.Load(); n != 0 {
		t.Errorf("the redirect target received %d requests, want 0", n)
	}
}

// The callback URL can carry credentials (user:password@, or a token in the query),
// and send errors end up in the log and the admin UI, so they must not repeat it.
func TestSender_Send_ErrorDoesNotRevealTheCallbackURL(t *testing.T) {
	for _, callbackURL := range []string{
		"http://merchant:s3cret-token@127.0.0.1:1/hook?key=s3cret-token", // nothing listening
		"http://merchant:s3cret-token@[::1/hook",                         // does not parse
		// A "/" in the password ends the host: net/url's error quotes
		// `invalid port ":s3cret-token" after host`.
		"http://merchant:s3cret-token/x@127.0.0.1:1/hook",
		"http://merchant:s3cret-token?x@127.0.0.1:1/hook",
		"http://127.0.0.1:1/hook/%zzs3cret-token",
	} {
		_, err := NewSender("secret").Send(context.Background(), callbackURL, []byte(`{}`))
		if err == nil {
			t.Fatalf("Send(%q) error = nil, want an error", callbackURL)
		}
		if strings.Contains(err.Error(), "s3cret-token") {
			t.Errorf("Send() error = %q, must not contain the callback URL's credentials", err)
		}
	}
}

func TestValidateCallbackURL(t *testing.T) {
	for _, raw := range []string{
		"https://shop.example/webhook",
		"http://127.0.0.1:8080/?wc-api=taripay",
		"HTTPS://Shop.Example/webhook",
	} {
		if err := ValidateCallbackURL(raw); err != nil {
			t.Errorf("ValidateCallbackURL(%q) = %v, want nil", raw, err)
		}
	}
	for _, raw := range []string{
		"shop.example/webhook", // no scheme: every send would fail
		"/webhook",
		"ftp://shop.example/webhook",
		"https://",
		"https:///webhook",
		"http://[::1/webhook",
		"mailto:shop@shop.example",
	} {
		if err := ValidateCallbackURL(raw); err == nil {
			t.Errorf("ValidateCallbackURL(%q) = nil, want an error", raw)
		}
	}
	// None of these errors may repeat any part of the URL: net/url's own parse
	// errors quote the text after a password's unencoded special character. A
	// fragment, or an "@" after the host, only comes from such a password too, and
	// would send its tail to DNS or to the store.
	for _, raw := range []string{
		"ftp://merchant:s3cret-token@shop.example/",
		"https://merchant:s3cret-token/x@shop.example/webhook",
		"https://merchant:s3cret-token?x@shop.example/webhook",
		"https://merchant:s3cret-token#x@shop.example/webhook",
		"https://merchant:s3cret-token%@shop.example/webhook",
		"https://shop.example/webhook/%zzs3cret-token",
		"https://merchant:1234/s3cret-token@shop.example/webhook",
		"https://shop.example/webhook?key=a@s3cret-token",
		"https://shop.example/webhook#s3cret-token",
		"merchant:s3cret-token@shop.example/webhook",
	} {
		err := ValidateCallbackURL(raw)
		if err == nil {
			t.Errorf("ValidateCallbackURL(%q) = nil, want an error", raw)
			continue
		}
		for _, part := range []string{"s3cret", "merchant", "shop.example"} {
			if strings.Contains(err.Error(), part) {
				t.Errorf("ValidateCallbackURL(%q) error = %q repeats %q", raw, err, part)
			}
		}
	}
}

// ---- payload shape ----

// wantPayloadFields is every field of a webhook body, by its literal JSON name, as
// documented in the README. Every webhook carries all of them.
var wantPayloadFields = []string{
	"amount_received_utari",
	"amount_utari",
	"chain",
	"confirmed_at",
	"created_at",
	"delivery_id",
	"event",
	"invoice_id",
	"order_ref",
	"payment_id",
	"status",
	"tx_id",
}

func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// The field names are the contract with store plugins. A field that does not apply
// to an event is still present, as "" or 0, so every webhook has the same shape (a
// payment.seen used to arrive without amount_received_utari).
func TestPayload_FieldNames(t *testing.T) {
	body, err := json.Marshal(Payload{
		InvoiceID:   "7d1c0a52-0000-4000-8000-000000000001",
		PaymentID:   "7d1c0a52-0000-4000-8000-000000000001",
		OrderRef:    "order-1001",
		Status:      "seen",
		AmountUTari: 1000000,
		Event:       "payment.seen",
		Chain:       "l1",
	})
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	want := map[string]any{
		"invoice_id":            "7d1c0a52-0000-4000-8000-000000000001",
		"payment_id":            "7d1c0a52-0000-4000-8000-000000000001",
		"order_ref":             "order-1001",
		"status":                "seen",
		"amount_utari":          float64(1000000),
		"amount_received_utari": float64(0),
		"tx_id":                 "",
		"confirmed_at":          "",
		"event":                 "payment.seen",
		"chain":                 "l1",
		"delivery_id":           "",
		"created_at":            "",
	}
	if keys := sortedKeys(got); !reflect.DeepEqual(keys, wantPayloadFields) {
		t.Errorf("payload fields = %v, want %v", keys, wantPayloadFields)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("payload = %v, want %v", got, want)
	}
}

// What is stored (and so sent) for a queued webhook has every field too, including a
// zero amount_received_utari and an empty tx_id.
func TestStore_CreateEventTx_StoresEveryField(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()

	tx, err := s.db.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin() error = %v", err)
	}
	d, err := s.CreateEventTx(ctx, tx, invoiceID, testCallbackURL, Payload{
		InvoiceID: invoiceID.String(),
		Status:    "cancelled",
		Event:     "invoice.cancelled",
		Chain:     "l1",
	})
	if err != nil {
		t.Fatalf("CreateEventTx() error = %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit() error = %v", err)
	}

	var got map[string]any
	if err := json.Unmarshal(mustGet(t, s, d.ID).Payload, &got); err != nil {
		t.Fatalf("unmarshal stored payload: %v", err)
	}
	if keys := sortedKeys(got); !reflect.DeepEqual(keys, wantPayloadFields) {
		t.Errorf("stored payload fields = %v, want %v", keys, wantPayloadFields)
	}
	if got["amount_received_utari"] != float64(0) || got["tx_id"] != "" {
		t.Errorf("amount_received_utari = %v, tx_id = %v; want 0 and \"\"", got["amount_received_utari"], got["tx_id"])
	}
}

// ---- which callback URL ----

func TestAttempt_SendsToTheGivenCallbackURL(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()
	const staleURL, currentURL = "https://old-staging.example/webhook", "https://current.example/webhook"

	d, err := s.Create(ctx, invoiceID, staleURL, []byte(`{}`))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	spy := &spySender{statusCode: 200}
	if err := Attempt(ctx, s, spy, d, currentURL); err != nil {
		t.Fatalf("Attempt() error = %v", err)
	}
	if !reflect.DeepEqual(spy.urls, []string{currentURL}) {
		t.Errorf("sent to %v, want [%s]", spy.urls, currentURL)
	}
	if got := mustGet(t, s, d.ID); got.CallbackURL != safeurl.Describe(staleURL) {
		t.Errorf("stored CallbackURL = %q, want it unchanged (%q)", got.CallbackURL, safeurl.Describe(staleURL))
	}
}

// With no callback URL configured, webhook delivery is off: a manual retry sends
// nothing and records nothing.
func TestAttempt_NoCallbackURLSendsNothing(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()

	d, err := s.Create(ctx, invoiceID, testCallbackURL, []byte(`{}`))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	spy := &spySender{statusCode: 200}
	if err := Attempt(ctx, s, spy, d, ""); !errors.Is(err, ErrNoCallbackURL) {
		t.Fatalf("Attempt() error = %v, want ErrNoCallbackURL", err)
	}
	if spy.calls != 0 {
		t.Errorf("spy.calls = %d, want 0", spy.calls)
	}
	if got := mustGet(t, s, d.ID); got.Status != StatusPending || got.Attempts != 0 {
		t.Errorf("Status = %q, Attempts = %d; want %q, 0 (untouched)", got.Status, got.Attempts, StatusPending)
	}
}

// The worker sends every delivery to the callback URL configured now, including
// ones queued, or already failing, while an old URL was configured. The URL stored
// on the row is history and stays as it was. (The admin UI's retry button does the
// same: see internal/admin's TestHandleWebhookRetry_UsesCurrentlyConfiguredCallbackURL.)
func TestWorker_DeliverDue_SendsToTheConfiguredCallbackURL(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()
	const staleURL, currentURL = "https://old-staging.example/webhook", "https://current.example/webhook"

	failing := seedDeliveryWith(t, s, invoiceID, StatusFailed, 3, time.Now().UTC().Add(-time.Hour), staleURL, `{"event":"payment.seen"}`)
	queued, err := s.Create(ctx, invoiceID, staleURL, []byte(`{"event":"payment.confirmed"}`))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	stored := map[uuid.UUID]string{failing: mustGet(t, s, failing).CallbackURL, queued.ID: queued.CallbackURL}

	spy := &spySender{statusCode: 200}
	if n, err := NewWorker(s, spy).WithCallbackURL(currentURL).DeliverDue(ctx); err != nil || n != 2 {
		t.Fatalf("DeliverDue() = %d, %v; want 2, nil", n, err)
	}
	if !reflect.DeepEqual(spy.urls, []string{currentURL, currentURL}) {
		t.Errorf("sent to %v, want both to %s", spy.urls, currentURL)
	}
	for _, id := range []uuid.UUID{failing, queued.ID} {
		got := mustGet(t, s, id)
		if got.Status != StatusDelivered {
			t.Errorf("delivery %s Status = %q, want %q", id, got.Status, StatusDelivered)
		}
		if got.CallbackURL != stored[id] {
			t.Errorf("delivery %s stored CallbackURL = %q, want it unchanged (%q)", id, got.CallbackURL, stored[id])
		}
	}
}

// With no callback URL configured, the worker sends nothing and leaves the queue as
// it is, and Run returns at once.
func TestWorker_NoCallbackURLSendsNothing(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()

	queued, err := s.Create(ctx, invoiceID, testCallbackURL, []byte(`{}`))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	failed := seedDelivery(t, s, invoiceID, StatusFailed, 2, time.Now().UTC().Add(-time.Hour))

	spy := &spySender{statusCode: 200}
	worker := NewWorker(s, spy).WithCallbackURL("")
	if n, err := worker.DeliverDue(ctx); err != nil || n != 0 {
		t.Errorf("DeliverDue() = %d, %v; want 0, nil", n, err)
	}
	if spy.calls != 0 {
		t.Errorf("spy.calls = %d, want 0", spy.calls)
	}
	if got := mustGet(t, s, queued.ID); got.Status != StatusPending || got.Attempts != 0 {
		t.Errorf("queued: Status = %q, Attempts = %d; want %q, 0 (untouched)", got.Status, got.Attempts, StatusPending)
	}
	if got := mustGet(t, s, failed); got.Status != StatusFailed || got.Attempts != 2 {
		t.Errorf("failed: Status = %q, Attempts = %d; want %q, 2 (untouched)", got.Status, got.Attempts, StatusFailed)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() {
		worker.Run(runCtx, time.Hour)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return although webhook delivery is off")
	}
}

// A worker that has not been given a callback URL sends nothing. It used to send to
// the URL stored on the row, which the rows no longer hold (see
// TestStore_StoresOnlyADescriptionOfTheCallbackURL).
func TestWorker_WithoutCallbackURLSendsNothing(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()

	d, err := s.Create(ctx, invoiceID, "https://stored.example/webhook", []byte(`{}`))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	spy := &spySender{statusCode: 200}
	if n, err := NewWorker(s, spy).DeliverDue(ctx); err != nil || n != 0 {
		t.Fatalf("DeliverDue() = %d, %v; want 0, nil", n, err)
	}
	if len(spy.urls) != 0 {
		t.Errorf("sent to %v, want nothing sent", spy.urls)
	}
	if got := mustGet(t, s, d.ID); got.Status != StatusPending || got.Attempts != 0 {
		t.Errorf("Status = %q, Attempts = %d; want pending, 0 (untouched)", got.Status, got.Attempts)
	}
}

// The callback URL can carry credentials in its user information, its path or its
// query. Delivery rows used to store it whole, so the database, its backups and
// anyone with read access to them held the store's webhook credential. Rows now
// hold only its scheme, host and port and a fingerprint.
func TestStore_StoresOnlyADescriptionOfTheCallbackURL(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()
	const callbackURL = "https://hook-user:hook-pass@shop.example:8443/wc-api/path-token?key=query-token"

	created, err := s.Create(ctx, invoiceID, callbackURL, []byte(`{}`))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	tx, err := s.db.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin() error = %v", err)
	}
	event, err := s.CreateEventTx(ctx, tx, invoiceID, callbackURL, Payload{Event: "payment.seen"})
	if err != nil {
		t.Fatalf("CreateEventTx() error = %v", err)
	}
	merged, err := s.MergeOrCreateEventTx(ctx, tx, invoiceID, callbackURL, Payload{Event: "payment.late"})
	if err != nil {
		t.Fatalf("MergeOrCreateEventTx() error = %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit() error = %v", err)
	}
	want := "https://shop.example:8443 (sha256:" + safeurl.Fingerprint(callbackURL) + ")"
	for _, d := range []*Delivery{created, event, merged} {
		if d.CallbackURL != want {
			t.Errorf("returned CallbackURL = %q, want %q", d.CallbackURL, want)
		}
		if got := mustGet(t, s, d.ID); got.CallbackURL != want {
			t.Errorf("stored CallbackURL = %q, want %q", got.CallbackURL, want)
		}
	}
	var leaked int
	if err := s.db.QueryRow(ctx, `SELECT count(*) FROM webhook_deliveries WHERE callback_url LIKE '%token%' OR callback_url LIKE '%hook-%' OR callback_url LIKE '%wc-api%'`).Scan(&leaked); err != nil {
		t.Fatalf("count: %v", err)
	}
	if leaked != 0 {
		t.Errorf("%d row(s) hold part of the callback URL's path, query or user information", leaked)
	}
}

// ---- first attempts whatever the age ----

// invoice.expired and payment.late are queued in one transaction, microseconds
// apart. If the store keeps rejecting invoice.expired until it ages out,
// payment.late has waited behind it for its whole retry window; it must still be
// sent, not dropped without ever being attempted. The same goes for anything queued
// just before an outage longer than the window. Per-invoice order still holds: an old
// never-attempted delivery goes before the later ones for its invoice.
func TestWorker_DeliverDue_NeverAttemptedDeliveryIsSentWhateverItsAge(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()
	now := time.Now().UTC()
	queuedAt := now.Add(-DefaultRetryMaxAge - time.Minute)

	expired := seedDeliveryWith(t, s, invoiceID, StatusFailed, 30, queuedAt, testCallbackURL, `{"event": "invoice.expired"}`)
	late := seedDeliveryWith(t, s, invoiceID, StatusPending, 0, queuedAt.Add(time.Microsecond), testCallbackURL, `{"event": "payment.late"}`)
	newer := seedDeliveryWith(t, s, invoiceID, StatusPending, 0, now.Add(-time.Minute), testCallbackURL, `{"event": "payment.overpaid"}`)

	spy := &recordingSender{}
	worker := NewWorker(s, spy).WithCallbackURL(testCallbackURL)
	if n, err := worker.DeliverDue(ctx); err != nil || n != 2 {
		t.Fatalf("DeliverDue() = %d, %v; want 2, nil", n, err)
	}
	want := []string{`{"event": "payment.late"}`, `{"event": "payment.overpaid"}`}
	if !reflect.DeepEqual(spy.bodies, want) {
		t.Errorf("sent %v, want %v (in order)", spy.bodies, want)
	}
	for _, id := range []uuid.UUID{late, newer} {
		if got := mustGet(t, s, id); got.Status != StatusDelivered || got.Attempts != 1 {
			t.Errorf("delivery %s: Status = %q, Attempts = %d; want %q, 1", id, got.Status, got.Attempts, StatusDelivered)
		}
	}
	if got := mustGet(t, s, expired); got.Status != StatusFailed || got.Attempts != 30 {
		t.Errorf("aged-out delivery: Status = %q, Attempts = %d; want %q, 30 (untouched)", got.Status, got.Attempts, StatusFailed)
	}

	// An old delivery whose one attempt fails is abandoned at once: it gets a first
	// attempt, not a fresh retry window.
	other := secondInvoice(t, s)
	old := seedDeliveryWith(t, s, other, StatusPending, 0, queuedAt, testCallbackURL, `{"event": "payment.seen"}`)
	spy.fail = map[string]bool{`{"event": "payment.seen"}`: true}
	if n, err := worker.DeliverDue(ctx); err != nil || n != 1 {
		t.Fatalf("DeliverDue() = %d, %v; want 1, nil", n, err)
	}
	makeDue(t, s, old)
	if n, err := worker.DeliverDue(ctx); err != nil || n != 0 {
		t.Errorf("DeliverDue() after the failed first attempt = %d, %v; want 0, nil", n, err)
	}
	got := mustGet(t, s, old)
	if got.Status != StatusFailed || got.Attempts != 1 || !got.RetriesExhausted() {
		t.Errorf("Status = %q, Attempts = %d, RetriesExhausted = %v; want %q, 1, true", got.Status, got.Attempts, got.RetriesExhausted(), StatusFailed)
	}
}

// ---- abandoned deliveries ----

func TestDelivery_RetriesExhausted(t *testing.T) {
	now := time.Now()
	window := DefaultRetryMaxAge
	for _, tc := range []struct {
		name string
		d    Delivery
		want bool
	}{
		{"failed, next retry inside the window", Delivery{Status: StatusFailed, Attempts: 3, CreatedAt: now.Add(-time.Hour), NextAttemptAt: now.Add(time.Minute)}, false},
		{"never attempted, however old", Delivery{Status: StatusPending, CreatedAt: now.Add(-2 * window), NextAttemptAt: now.Add(-2 * window)}, false},
		{"delivered", Delivery{Status: StatusDelivered, Attempts: 1, CreatedAt: now.Add(-2 * window)}, false},
		{"out of attempts", Delivery{Status: StatusFailed, Attempts: DefaultRetryMaxAttempts, CreatedAt: now.Add(-time.Hour), NextAttemptAt: now.Add(time.Minute)}, true},
		// The worker owes it the retry it scheduled inside the window, and makes it
		// late (see TestWorker_DeliverDue_MakesARetryScheduledInsideTheWindowLate).
		{"past its window, retry scheduled inside it not made yet", Delivery{Status: StatusFailed, Attempts: 3, CreatedAt: now.Add(-window - time.Hour), NextAttemptAt: now.Add(-time.Hour - time.Minute)}, false},
		{"past its window, next retry scheduled after it closed", Delivery{Status: StatusFailed, Attempts: 3, CreatedAt: now.Add(-window - time.Hour), NextAttemptAt: now.Add(-time.Minute)}, true},
		{"next retry would come after the window closes", Delivery{Status: StatusFailed, Attempts: 3, CreatedAt: now.Add(-window + time.Minute), NextAttemptAt: now.Add(2 * time.Minute)}, true},
		{"claimed and never reported back, lease ended inside the window", Delivery{Status: StatusPending, Attempts: 1, CreatedAt: now.Add(-window - time.Hour), NextAttemptAt: now.Add(-time.Hour - time.Minute)}, false},
		{"claimed and never reported back, lease ended after the window", Delivery{Status: StatusPending, Attempts: 1, CreatedAt: now.Add(-window - time.Hour), NextAttemptAt: now.Add(-time.Hour + time.Minute)}, true},
	} {
		if got := tc.d.RetriesExhausted(); got != tc.want {
			t.Errorf("%s: RetriesExhausted() = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func deliveryIDs(ds []*Delivery) []uuid.UUID {
	ids := make([]uuid.UUID, len(ds))
	for i, d := range ds {
		ids[i] = d.ID
	}
	return ids
}

func TestStore_ListPage_FiltersAndPages(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()
	now := time.Now().UTC()

	oldNeverAttempted := seedDelivery(t, s, invoiceID, StatusPending, 0, now.Add(-DefaultRetryMaxAge-2*time.Hour))
	agedOut := seedDelivery(t, s, invoiceID, StatusFailed, 3, now.Add(-DefaultRetryMaxAge-time.Hour))
	pending := seedDelivery(t, s, invoiceID, StatusPending, 0, now.Add(-5*time.Minute))
	failed := seedDelivery(t, s, invoiceID, StatusFailed, 2, now.Add(-4*time.Minute))
	delivered := seedDelivery(t, s, invoiceID, StatusDelivered, 1, now.Add(-3*time.Minute))
	outOfAttempts := seedDelivery(t, s, invoiceID, StatusFailed, DefaultRetryMaxAttempts, now.Add(-2*time.Minute))

	for _, tc := range []struct {
		filter string
		want   []uuid.UUID
	}{
		{"", []uuid.UUID{outOfAttempts, delivered, failed, pending, agedOut, oldNeverAttempted}},
		{StatusPending, []uuid.UUID{pending, oldNeverAttempted}},
		{StatusFailed, []uuid.UUID{outOfAttempts, failed, agedOut}},
		{StatusDelivered, []uuid.UUID{delivered}},
		{FilterAbandoned, []uuid.UUID{outOfAttempts, agedOut}},
		{"no-such-status", []uuid.UUID{}},
	} {
		got, err := s.ListPage(ctx, tc.filter, 0, 0)
		if err != nil {
			t.Fatalf("ListPage(%q) error = %v", tc.filter, err)
		}
		if ids := deliveryIDs(got); !reflect.DeepEqual(ids, tc.want) {
			t.Errorf("ListPage(%q) = %v, want %v", tc.filter, ids, tc.want)
		}
	}

	page, err := s.ListPage(ctx, "", 2, 2)
	if err != nil {
		t.Fatalf("ListPage(limit 2, offset 2) error = %v", err)
	}
	if ids := deliveryIDs(page); !reflect.DeepEqual(ids, []uuid.UUID{failed, pending}) {
		t.Errorf("ListPage(limit 2, offset 2) = %v, want %v", ids, []uuid.UUID{failed, pending})
	}

	if n, err := s.CountAbandoned(ctx); err != nil || n != 2 {
		t.Errorf("CountAbandoned() = %d, %v; want 2, nil", n, err)
	}
}

// lockedBuffer is a bytes.Buffer safe to read while another goroutine logs to it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *lockedBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

// captureLog sends the standard logger's output to a buffer until the test ends.
func captureLog(t *testing.T) *lockedBuffer {
	t.Helper()
	var buf lockedBuffer
	prev := log.Writer()
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(prev) })
	return &buf
}

func assertLogContains(t *testing.T, logs string, wants ...string) {
	t.Helper()
	for _, want := range wants {
		if !strings.Contains(logs, want) {
			t.Errorf("log does not contain %q; log:\n%s", want, logs)
		}
	}
}

// Every failed attempt and every success is logged, naming the delivery, invoice,
// event and attempt number, with the status code or error.
func TestWorker_LogsEveryAttempt(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()
	d, err := s.Create(ctx, invoiceID, testCallbackURL, []byte(`{"event":"payment.confirmed"}`))
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	logs := captureLog(t)
	spy := &spySender{statusCode: 503}
	worker := NewWorker(s, spy).WithCallbackURL(testCallbackURL)

	if n, err := worker.DeliverDue(ctx); err != nil || n != 1 {
		t.Fatalf("DeliverDue() = %d, %v; want 1, nil", n, err)
	}
	assertLogContains(t, logs.String(), d.ID.String(), invoiceID.String(), "event payment.confirmed", "attempt 1 failed", "non-2xx response: 503", "next retry at")
	if strings.Contains(logs.String(), "ABANDONED") {
		t.Errorf("a first failure was logged as abandoned:\n%s", logs)
	}

	logs.Reset()
	spy.statusCode, spy.err = 0, errors.New("connection refused")
	makeDue(t, s, d.ID)
	if n, err := worker.DeliverDue(ctx); err != nil || n != 1 {
		t.Fatalf("DeliverDue() = %d, %v; want 1, nil", n, err)
	}
	assertLogContains(t, logs.String(), d.ID.String(), "attempt 2 failed", "connection refused")

	logs.Reset()
	spy.statusCode, spy.err = 200, nil
	makeDue(t, s, d.ID)
	if n, err := worker.DeliverDue(ctx); err != nil || n != 1 {
		t.Fatalf("DeliverDue() = %d, %v; want 1, nil", n, err)
	}
	assertLogContains(t, logs.String(), d.ID.String(), invoiceID.String(), "event payment.confirmed", "delivered on attempt 3", "HTTP 200")
}

// When the worker gives up on a delivery it says so once, loudly, at the attempt
// that used up its retries; a later manual retry that fails does not repeat it.
func TestWorker_LogsAbandonmentOnce(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()
	id := seedDeliveryWith(t, s, invoiceID, StatusFailed, DefaultRetryMaxAttempts-1, time.Now().UTC().Add(-time.Hour), testCallbackURL, `{"event":"payment.seen"}`)
	logs := captureLog(t)
	spy := &spySender{statusCode: 500}
	worker := NewWorker(s, spy).WithCallbackURL(testCallbackURL)

	if n, err := worker.DeliverDue(ctx); err != nil || n != 1 {
		t.Fatalf("DeliverDue() = %d, %v; want 1, nil", n, err)
	}
	if got := strings.Count(logs.String(), "ABANDONED"); got != 1 {
		t.Errorf("ABANDONED logged %d times, want 1; log:\n%s", got, logs)
	}
	assertLogContains(t, logs.String(), "WARNING", id.String(), invoiceID.String(), "event payment.seen",
		fmt.Sprintf("it has used all %d attempts", DefaultRetryMaxAttempts), "/admin/webhooks?status=abandoned")

	// The worker leaves it alone from now on.
	logs.Reset()
	makeDue(t, s, id)
	if n, err := worker.DeliverDue(ctx); err != nil || n != 0 {
		t.Errorf("DeliverDue() after abandonment = %d, %v; want 0, nil", n, err)
	}

	if err := Attempt(ctx, s, spy, mustGet(t, s, id), testCallbackURL); err != nil {
		t.Fatalf("Attempt() error = %v", err)
	}
	if strings.Contains(logs.String(), "ABANDONED") {
		t.Errorf("a manual retry of an abandoned delivery logged ABANDONED again:\n%s", logs)
	}
	assertLogContains(t, logs.String(), fmt.Sprintf("attempt %d failed (manual retry)", DefaultRetryMaxAttempts+1), "no automatic retries left")
}

// A failure whose retry would only be due after the retry window closes is the
// last one: the warning comes then, not silently later.
func TestWorker_LogsAbandonmentWhenTheWindowWillHaveClosed(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()
	// Three earlier failures: the next backoff is 4 x RetryBackoffBase, longer than
	// the 10 seconds the window has left.
	id := seedDeliveryWith(t, s, invoiceID, StatusFailed, 3, time.Now().UTC().Add(-DefaultRetryMaxAge+10*time.Second), testCallbackURL, `{"event":"payment.seen"}`)
	logs := captureLog(t)

	if n, err := NewWorker(s, &spySender{statusCode: 500}).WithCallbackURL(testCallbackURL).DeliverDue(ctx); err != nil || n != 1 {
		t.Fatalf("DeliverDue() = %d, %v; want 1, nil", n, err)
	}
	assertLogContains(t, logs.String(), "ABANDONED", id.String(), "retry window", "before its next retry would be due")
	if got := mustGet(t, s, id); !got.RetriesExhausted() {
		t.Error("RetriesExhausted() = false, want true")
	}
}

// setNextAttemptAt schedules a delivery's next attempt at a chosen time.
func setNextAttemptAt(t *testing.T, s *Store, id uuid.UUID, at time.Time) {
	t.Helper()
	if _, err := s.db.Exec(context.Background(), `UPDATE webhook_deliveries SET next_attempt_at = $2 WHERE id = $1`, id, at); err != nil {
		t.Fatalf("setNextAttemptAt: %v", err)
	}
}

// A retry scheduled inside the retry window that the worker only gets to after the
// window has closed (it was busy with other sends, between polls, or not running)
// is still made. Its failure is the one that abandons the delivery, so the warning
// is logged then. Judging the window at claim time instead would stop claiming the
// delivery without a word: abandoned, and nothing in the log until the next restart.
// Until that retry is made, the delivery is not abandoned and still holds back the
// later webhooks for its invoice.
func TestWorker_DeliverDue_MakesARetryScheduledInsideTheWindowLate(t *testing.T) {
	s, invoiceID := setupStore(t)
	ctx := context.Background()
	now := time.Now().UTC()
	queuedAt := now.Add(-DefaultRetryMaxAge - time.Hour) // its window closed an hour ago

	id := seedDeliveryWith(t, s, invoiceID, StatusFailed, 5, queuedAt, testCallbackURL, `{"event":"payment.seen"}`)
	setNextAttemptAt(t, s, id, queuedAt.Add(DefaultRetryMaxAge-time.Minute)) // due a minute before it closed
	later := seedDeliveryWith(t, s, invoiceID, StatusPending, 0, now.Add(-time.Minute), testCallbackURL, `{"event":"payment.confirmed"}`)

	if got := mustGet(t, s, id); got.RetriesExhausted() {
		t.Error("before the owed retry: RetriesExhausted() = true, want false")
	}
	if n, err := s.CountAbandoned(ctx); err != nil || n != 0 {
		t.Errorf("before the owed retry: CountAbandoned() = %d, %v; want 0, nil", n, err)
	}

	logs := captureLog(t)
	spy := &recordingSender{fail: map[string]bool{`{"event": "payment.seen"}`: true}}
	worker := NewWorker(s, spy).WithCallbackURL(testCallbackURL)
	if n, err := worker.DeliverDue(ctx); err != nil || n != 2 {
		t.Fatalf("DeliverDue() = %d, %v; want 2, nil (the owed retry, then the webhook held back behind it)", n, err)
	}
	want := []string{`{"event": "payment.seen"}`, `{"event": "payment.confirmed"}`}
	if !reflect.DeepEqual(spy.bodies, want) {
		t.Errorf("sent %v, want %v (in order)", spy.bodies, want)
	}

	got := mustGet(t, s, id)
	if got.Status != StatusFailed || got.Attempts != 6 || !got.RetriesExhausted() {
		t.Errorf("Status = %q, Attempts = %d, RetriesExhausted = %v; want %q, 6, true", got.Status, got.Attempts, got.RetriesExhausted(), StatusFailed)
	}
	if n, err := s.CountAbandoned(ctx); err != nil || n != 1 {
		t.Errorf("CountAbandoned() = %d, %v; want 1, nil", n, err)
	}
	if got := strings.Count(logs.String(), "ABANDONED"); got != 1 {
		t.Errorf("ABANDONED logged %d times, want 1; log:\n%s", got, logs)
	}
	assertLogContains(t, logs.String(), "WARNING", id.String(), invoiceID.String(), "event payment.seen", "after attempt 6", "retry window (counted from when it was queued) has closed")
	if got := mustGet(t, s, later); got.Status != StatusDelivered {
		t.Errorf("later delivery Status = %q, want %q", got.Status, StatusDelivered)
	}

	// That was its last automatic attempt.
	makeDue(t, s, id)
	if n, err := worker.DeliverDue(ctx); err != nil || n != 0 {
		t.Errorf("DeliverDue() after abandonment = %d, %v; want 0, nil", n, err)
	}
}

// At start the worker warns about deliveries already abandoned: ones it gave up on
// before the restart, and ones whose claimed attempt never reported back with the
// claim's lease running past the end of the retry window.
func TestWorker_Run_WarnsAboutAbandonedDeliveries(t *testing.T) {
	s, invoiceID := setupStore(t)
	seedDelivery(t, s, invoiceID, StatusFailed, 2, time.Now().UTC().Add(-DefaultRetryMaxAge-time.Hour))
	logs := captureLog(t)

	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		NewWorker(s, &spySender{statusCode: 200}).WithCallbackURL(testCallbackURL).Run(runCtx, time.Hour)
		close(done)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(logs.String(), "abandoned") && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	assertLogContains(t, logs.String(), "WARNING: abandoned webhook deliveries: 1.", "/admin/webhooks?status=abandoned")
}

// ---- reporting Run's passes ----

// unreachableStore returns a Store whose database refuses every connection.
func unreachableStore(t *testing.T) *Store {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	pool, err := pgxpool.New(context.Background(), "postgres://u:p@"+addr+"/db?sslmode=disable&connect_timeout=2")
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)
	return NewStore(pool)
}

// runWorkerUntil runs worker with a 1ms interval until done reports true, then
// stops it.
func runWorkerUntil(t *testing.T, worker *Worker, done func() bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		worker.Run(ctx, time.Millisecond)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for !done() {
		if time.Now().After(deadline) {
			cancel()
			<-stopped
			t.Fatal("timed out")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-stopped
}

// While the database is down, every pass fails the same way, every interval and
// on every nudge. With WithPassReport each failure goes to the report, and the
// worker does not log it itself; the gateway's report does not repeat it.
func TestWorker_Run_ReportsFailedPassesInsteadOfLoggingThem(t *testing.T) {
	logs := captureLog(t)
	var failed atomic.Int32
	var lastErr atomic.Value
	worker := NewWorker(unreachableStore(t), &spySender{statusCode: 200}).WithCallbackURL(testCallbackURL).
		WithPassReport(func(err error) {
			failed.Add(1)
			lastErr.Store(err.Error())
		}, func() { t.Error("a pass against an unreachable database was reported as succeeding") })
	runWorkerUntil(t, worker, func() bool { return failed.Load() >= 3 })

	if got, _ := lastErr.Load().(string); !strings.Contains(got, "claim next delivery") {
		t.Errorf("reported error = %q, want the failed claim", got)
	}
	if strings.Contains(logs.String(), "claim next delivery") {
		t.Errorf("the worker logged a failed pass itself:\n%s", logs)
	}
}

// Without WithPassReport (tests, simple tools), a failed pass is logged.
func TestWorker_Run_LogsFailedPassesWithoutAReport(t *testing.T) {
	logs := captureLog(t)
	worker := NewWorker(unreachableStore(t), &spySender{statusCode: 200}).WithCallbackURL(testCallbackURL)
	runWorkerUntil(t, worker, func() bool { return strings.Contains(logs.String(), "webhook: worker: claim next delivery") })
}

// A pass that reads the queue is reported as succeeding, so a report that had a
// failure can say it is over.
func TestWorker_Run_ReportsSucceedingPasses(t *testing.T) {
	s, _ := setupStore(t)
	var ok atomic.Int32
	worker := NewWorker(s, &spySender{statusCode: 200}).WithCallbackURL(testCallbackURL).
		WithPassReport(func(err error) { t.Errorf("pass reported failed: %v", err) }, func() { ok.Add(1) })
	runWorkerUntil(t, worker, func() bool { return ok.Load() >= 2 })
}
