// Package admin implements Phase 1b's HTMX admin UI: a wallet-health + recent-
// activity dashboard, a filterable invoice list, and a filterable, paged
// webhook-delivery log with a manual retry action.
//
// Same net/http + html/template + HTMX-via-CDN-script conventions as
// go-tari-ootle-explorer's internal/server (see that package's server.go/
// templates/layout.html) and go-crypto-pool-web's real-POST-action/flash-message
// pattern (see that repo's templates/layout.html and its .flash-message CSS class),
// per AGENTS.md's admin-panel convention.
package admin

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"html/template"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/webhook"
)

//go:embed templates/*.html
var templateFS embed.FS

// staticFS embeds this package's vendored static assets (task brief part 5,
// I11/I15: self-host HTMX instead of loading it from unpkg.com) — same
// //go:embed mechanism as templateFS above. See static/htmx.min.js's own
// provenance note (below, on the route that serves it) for exactly what version
// this is and where it came from.
//
//go:embed static/*.js
var staticFS embed.FS

// DashboardInvoiceLimit/DashboardDeliveryLimit are how many rows GET /admin's
// "recent" panels show — per the task brief's "recent invoices (last 20, any
// status)" / "recent webhook deliveries (last 20)" spec.
const (
	DashboardInvoiceLimit  = 20
	DashboardDeliveryLimit = 20
)

// IdentifyFunc/GetBalancesFunc are the dashboard's wallet reads: in production the
// wallet client's (*walletGRPC.Client).Identify and GetBalances, each bounded by
// cmd/gateway's walletRPCTimeout. Tests inject fakes instead so they never touch a
// real wallet gRPC connection — same DI pattern Phase 1a used for invoice.Store's
// ResolveAddressFunc, and Phase 1b's own eventwatcher.EventSourceFunc.
type IdentifyFunc func() (*tari_generated.GetIdentityResponse, error)
type GetBalancesFunc func() (*tari_generated.GetBalanceResponse, error)

// Server holds every dependency this package's HTTP handlers need.
type Server struct {
	invoiceStore *invoice.Store
	webhookStore *webhook.Store
	sender       webhook.SenderInterface
	identify     IdentifyFunc
	getBalances  GetBalancesFunc

	// callbackURL is the CURRENTLY configured webhook callback URL (cfg.WebhookCallbackURL
	// at the time this Server was constructed — see cmd/gateway/main.go's admin.New
	// call site). The I2 security-boundaries fix (task brief part 2): handleWebhookRetry
	// below sends every manual retry to THIS url, not the one frozen in the delivery
	// row's own CallbackURL column at the time it was first created. If an operator
	// rotates TARIPAY_WEBHOOK_CALLBACK_URL (domain decommissioned, staging URL
	// misconfigured, etc.), a retry on an old row must follow the rotation, not
	// silently re-deliver signed payment data to a stale destination. The webhook
	// worker does the same (webhook.Worker.WithCallbackURL). Empty means webhook
	// delivery is off, and a retry sends nothing.
	callbackURL string

	dashboardTmpl  *template.Template
	invoicesTmpl   *template.Template
	deliveriesTmpl *template.Template
	webhooksTmpl   *template.Template
}

// New parses the embedded templates and constructs a Server. Returns an error if the
// templates fail to parse (a build-time programming error, not a runtime/request
// error).
//
// callbackURL is the currently-configured webhook callback URL (cfg.WebhookCallbackURL)
// — see Server.callbackURL's doc comment for why the retry route needs it threaded in
// here rather than reading it off the delivery row being retried.
func New(invoiceStore *invoice.Store, webhookStore *webhook.Store, sender webhook.SenderInterface, identify IdentifyFunc, getBalances GetBalancesFunc, callbackURL string) (*Server, error) {
	dashboardTmpl, err := template.New("layout.html").ParseFS(templateFS, "templates/layout.html", "templates/dashboard.html", "templates/deliveries_panel.html", "templates/delivery_table.html")
	if err != nil {
		return nil, fmt.Errorf("admin: parse dashboard templates: %w", err)
	}
	invoicesTmpl, err := template.New("layout.html").ParseFS(templateFS, "templates/layout.html", "templates/invoices_list.html")
	if err != nil {
		return nil, fmt.Errorf("admin: parse invoices templates: %w", err)
	}
	deliveriesTmpl, err := template.New("deliveries-only").ParseFS(templateFS, "templates/deliveries_panel.html", "templates/delivery_table.html")
	if err != nil {
		return nil, fmt.Errorf("admin: parse deliveries panel template: %w", err)
	}
	webhooksTmpl, err := template.New("layout.html").ParseFS(templateFS, "templates/layout.html", "templates/webhooks_list.html", "templates/delivery_table.html")
	if err != nil {
		return nil, fmt.Errorf("admin: parse webhooks templates: %w", err)
	}

	return &Server{
		invoiceStore:   invoiceStore,
		webhookStore:   webhookStore,
		sender:         sender,
		identify:       identify,
		getBalances:    getBalances,
		callbackURL:    callbackURL,
		dashboardTmpl:  dashboardTmpl,
		invoicesTmpl:   invoicesTmpl,
		deliveriesTmpl: deliveriesTmpl,
		webhooksTmpl:   webhooksTmpl,
	}, nil
}

// RegisterRoutes registers every admin route (GET /admin, GET /admin/invoices, GET
// /admin/webhooks, POST /admin/webhooks/{id}/retry) onto mux, each wrapped in
// requireAuth(authToken, ...) —
// the S1/I19 admin-auth fix (task brief "fix C2 and add auth", part 2). Every admin
// route goes through this same wrapping, with no exceptions (including the retry
// POST route, which is the one most likely to get missed in a quick fix).
//
// Taking an existing *http.ServeMux (rather than this package owning/returning its
// own top-level http.Handler, like go-tari-ootle-explorer's Server.Handler does) lets
// cmd/gateway/main.go compose this package's routes with its existing POST /invoice
// and GET /invoice/{id} routes on one mux, without either package needing to know
// about the other's route set.
//
// Callers are responsible for the "don't register admin routes at all if authToken is
// unconfigured" decision (per this repo's internal/config.Config.AdminAuthToken doc
// comment) — RegisterRoutes itself has no opinion on whether it should have been
// called; cmd/gateway/main.go is where that check lives, since that's where the
// resolved config (and thus the loud startup warning) is available.
func (s *Server) RegisterRoutes(mux *http.ServeMux, authToken string) {
	mux.Handle("GET /admin", requireAuth(authToken, http.HandlerFunc(s.handleDashboard)))
	mux.Handle("GET /admin/invoices", requireAuth(authToken, http.HandlerFunc(s.handleInvoices)))
	mux.Handle("GET /admin/webhooks", requireAuth(authToken, http.HandlerFunc(s.handleWebhooks)))
	mux.Handle("POST /admin/webhooks/{id}/retry", crossOriginProtection(requireAuth(authToken, http.HandlerFunc(s.handleWebhookRetry))))

	// GET /admin/static/htmx.min.js is deliberately NOT wrapped in
	// requireAuth (task brief part 5, I11/I15): it's a static asset (this
	// package's own vendored copy of htmx.org, not privileged merchant/order
	// data), so gating it behind the admin bearer token would only make the
	// dashboard itself harder to load for no confidentiality benefit — the
	// same reasoning go-tari-ootle-explorer and go-crypto-pool-web apply to
	// their own static assets. It's still only registered when RegisterRoutes
	// itself is called (i.e. only when AdminAuthToken is configured — see
	// cmd/gateway/main.go's registerAdminRoutes), consistent with "no admin
	// routes at all, including this one, when admin auth is unconfigured" —
	// though note this route serves no privileged data even when reachable,
	// so that consistency is a minor/cosmetic call, not a security necessity.
	mux.HandleFunc("GET /admin/static/htmx.min.js", s.handleHTMXStatic)
}

// handleHTMXStatic serves this package's vendored copy of htmx.org (task brief
// part 5, I11/I15): the admin UI used to load HTMX from unpkg.com with no
// Subresource Integrity hash and no fallback, so the one write action (webhook
// retry) silently did nothing if that CDN was ever unreachable. Vendoring it here
// removes that third-party runtime dependency entirely.
//
// static/htmx.min.js is htmx.org@1.9.12's dist/htmx.min.js, fetched directly from
// https://unpkg.com/htmx.org@1.9.12/dist/htmx.min.js (the exact version
// layout.html's <script> tag previously pointed at) at the time of this fix —
// verbatim, unmodified. Bump both this file and layout.html's cache-busting
// comment together if htmx is ever upgraded.
func (s *Server) handleHTMXStatic(w http.ResponseWriter, r *http.Request) {
	data, err := staticFS.ReadFile("static/htmx.min.js")
	if err != nil {
		// A missing embedded file here is a build-time packaging error, not
		// a request-time/user-facing one — still logged, but there's no
		// internal detail worth hiding from the client in this specific
		// case (this route serves no privileged data, per its own doc
		// comment above).
		log.Printf("admin: read embedded static/htmx.min.js: %v", err)
		http.Error(w, "static asset unavailable", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
	if _, err := w.Write(data); err != nil {
		log.Printf("admin: write static/htmx.min.js response: %v", err)
	}
}

// ---- view adapters (presentation-only, keep invoice/webhook packages free of display
// concerns) ----

type invoiceView struct {
	*invoice.Invoice
}

func (v invoiceView) CreatedAtDisplay() string {
	return v.CreatedAt.UTC().Format("2006-01-02 15:04:05 UTC")
}

func (v invoiceView) ExpiresAtDisplay() string {
	return v.ExpiresAt.UTC().Format("2006-01-02 15:04:05 UTC")
}

func (v invoiceView) ConfirmedAtDisplay() string {
	if v.ConfirmedAt == nil {
		return "-"
	}
	return v.ConfirmedAt.UTC().Format("2006-01-02 15:04:05 UTC")
}

func toInvoiceViews(invoices []*invoice.Invoice) []invoiceView {
	out := make([]invoiceView, len(invoices))
	for i, inv := range invoices {
		out[i] = invoiceView{inv}
	}
	return out
}

type deliveryView struct {
	*webhook.Delivery
	now time.Time

	// RetryURL is where the row's Retry button posts, and RetryTarget the element
	// the response replaces: the dashboard panel, or the webhook list page's list.
	RetryURL    string
	RetryTarget string
}

func (d deliveryView) CreatedAtDisplay() string {
	return d.CreatedAt.UTC().Format("2006-01-02 15:04:05 UTC")
}

// EventDisplay is the payload's event, e.g. "payment.confirmed".
func (d deliveryView) EventDisplay() string {
	if event := d.Event(); event != "" {
		return event
	}
	return "-"
}

// StatusDisplay is the status, marked when the worker has given up on the delivery.
func (d deliveryView) StatusDisplay() string {
	if d.RetriesExhausted() {
		return d.Status + " (abandoned)"
	}
	return d.Status
}

// NextAttemptDisplay says when the worker will next try the delivery, if it will.
// "due" means as soon as no earlier delivery for the same invoice is waiting.
func (d deliveryView) NextAttemptDisplay() string {
	switch {
	case d.Status != webhook.StatusPending && d.Status != webhook.StatusFailed:
		return "-"
	case d.RetriesExhausted():
		return "none (retry by hand)"
	case !d.NextAttemptAt.After(d.now):
		return "due"
	default:
		return d.NextAttemptAt.UTC().Format("2006-01-02 15:04:05 UTC")
	}
}

func (d deliveryView) ResponseCodeDisplay() string {
	if d.ResponseCode == nil {
		return "-"
	}
	return fmt.Sprintf("%d", *d.ResponseCode)
}

func (d deliveryView) LastErrorDisplay() string {
	if d.LastError == nil || *d.LastError == "" {
		return "-"
	}
	return *d.LastError
}

// CanRetry controls whether the retry button is shown for this row: every failed
// delivery, and a pending one the worker will not get to by itself in time — past
// its retry window (for example one held back behind an earlier delivery for the
// same invoice) or abandoned. A delivered row, or a pending one the worker is about
// to send, has no action.
func (d deliveryView) CanRetry() bool {
	switch d.Status {
	case webhook.StatusFailed:
		return true
	case webhook.StatusPending:
		return d.PastRetryWindow(d.now) || d.RetriesExhausted()
	default:
		return false
	}
}

// toDeliveryViews adapts deliveries for display. retryQuery is added to each Retry
// button's URL, and retryTarget is the element its response replaces.
func toDeliveryViews(deliveries []*webhook.Delivery, now time.Time, retryTarget, retryQuery string) []deliveryView {
	out := make([]deliveryView, len(deliveries))
	for i, d := range deliveries {
		retryURL := "/admin/webhooks/" + d.ID.String() + "/retry"
		if retryQuery != "" {
			retryURL += "?" + retryQuery
		}
		out[i] = deliveryView{Delivery: d, now: now, RetryURL: retryURL, RetryTarget: retryTarget}
	}
	return out
}

// Retry targets: the dashboard's deliveries panel and the webhook list page's list.
// Each is the id of the element the matching template renders.
const (
	panelRetryTarget = "#webhook-deliveries"
	listRetryTarget  = "#webhook-list"
)

// identityView/balanceView adapt the raw wallet gRPC response types for template
// display (hex-encoding the raw public-key/node-id byte slices).
type identityView struct {
	PublicAddress string
}

type balanceView struct {
	AvailableBalance       uint64
	PendingIncomingBalance uint64
	PendingOutgoingBalance uint64
	TimelockedBalance      uint64
}

// ---- handlers ----

// dashboardData is the template context for GET /admin. Deliveries/Flash/
// FlashIsError match deliveriesPanelData's field names exactly (see that struct's own
// doc comment) so the shared "deliveries" template block renders identically whether
// invoked as part of the full dashboard or standalone from the retry route.
type dashboardData struct {
	WalletError    string
	Identity       identityView
	Balance        balanceView
	Invoices       []invoiceView
	Deliveries     []deliveryView
	AbandonedCount int
	Flash          string
	FlashIsError   bool
}

// logAndCorrelate logs the full detail of a server-side failure (context describes
// where it happened, err is the real error — e.g. a wallet gRPC dial address)
// alongside a freshly generated correlation ID, and returns that ID. Callers embed
// the returned ID in a generic, detail-free message rendered on the admin page —
// task brief part 3 (I4 security-boundaries persona): internal error text (a
// wallet gRPC dial address, in this package's case) must not be rendered in HTML
// verbatim, but an operator debugging a report still needs a way to find the
// matching full-detail log line. Same pattern, independently duplicated rather
// than shared, as cmd/gateway/main.go's identical helper of the same name — this
// package and that one don't currently share a common internal dependency this
// would be worth factoring into, and both are small enough that the duplication
// costs less than introducing one.
func logAndCorrelate(context string, err error) string {
	id := uuid.New().String()
	log.Printf("admin: %s: [correlation_id=%s] %v", context, id, err)
	return id
}

// handleDashboard serves GET /admin: wallet identity + balance, recent invoices (last
// DashboardInvoiceLimit, any status), recent webhook deliveries (last
// DashboardDeliveryLimit) with a retry button per failed row.
//
// Each panel degrades independently on its own query failure (matching
// go-tari-ootle-explorer's handleHome precedent) rather than failing the whole page.
func (s *Server) handleDashboard(w http.ResponseWriter, r *http.Request) {
	data := dashboardData{}

	identity, err := s.identify()
	if err != nil {
		// Generic message + correlation id (task brief part 3, I4 security-
		// boundaries persona): the real error here can contain the wallet
		// gRPC dial address, which must not be rendered on this admin page
		// verbatim — the full detail is still logged server-side via
		// logAndCorrelate above.
		cid := logAndCorrelate("dashboard: identify", err)
		data.WalletError = fmt.Sprintf("unable to reach wallet (identify failed) — see server logs (correlation_id: %s)", cid)
	} else {
		balance, err := s.getBalances()
		if err != nil {
			cid := logAndCorrelate("dashboard: get balances", err)
			data.WalletError = fmt.Sprintf("unable to reach wallet (get balances failed) — see server logs (correlation_id: %s)", cid)
		} else {
			data.Identity = identityView{PublicAddress: identity.GetPublicAddress()}
			data.Balance = balanceView{
				AvailableBalance:       balance.GetAvailableBalance(),
				PendingIncomingBalance: balance.GetPendingIncomingBalance(),
				PendingOutgoingBalance: balance.GetPendingOutgoingBalance(),
				TimelockedBalance:      balance.GetTimelockedBalance(),
			}
		}
	}

	invoices, err := s.invoiceStore.List(r.Context(), "", DashboardInvoiceLimit)
	if err != nil {
		log.Printf("admin: dashboard: list invoices: %v", err)
	} else {
		data.Invoices = toInvoiceViews(invoices)
	}

	panel, err := s.loadDeliveriesPanel(r.Context())
	if err != nil {
		log.Printf("admin: dashboard: list deliveries: %v", err)
	}
	data.Deliveries, data.AbandonedCount = panel.Deliveries, panel.AbandonedCount

	if err := s.dashboardTmpl.Execute(w, data); err != nil {
		log.Printf("admin: render dashboard: %v", err)
	}
}

// loadDeliveriesPanel loads the dashboard's deliveries panel: the newest
// DashboardDeliveryLimit deliveries, and how many deliveries have been abandoned. A
// failure to count is logged and shows as none; a failure to list is returned.
func (s *Server) loadDeliveriesPanel(ctx context.Context) (deliveriesPanelData, error) {
	var data deliveriesPanelData
	if n, err := s.webhookStore.CountAbandoned(ctx); err != nil {
		log.Printf("admin: count abandoned deliveries: %v", err)
	} else {
		data.AbandonedCount = n
	}
	deliveries, err := s.webhookStore.ListRecent(ctx, DashboardDeliveryLimit)
	if err != nil {
		return data, err
	}
	data.Deliveries = toDeliveryViews(deliveries, time.Now(), panelRetryTarget, "")
	return data, nil
}

// invoicesData is the template context for GET /admin/invoices.
type invoicesData struct {
	Invoices     []invoiceView
	StatusFilter string
	Page         int
	PrevURL      string // empty on the first page
	NextURL      string // empty on the last page
}

// InvoicesPageSize is how many invoices one page of GET /admin/invoices shows.
const InvoicesPageSize = 50

func invoicesPageURL(status string, page int) string {
	return pageURL("/admin/invoices", status, page)
}

// pageURL is the URL of one page of a list at path, filtered by status.
func pageURL(path, status string, page int) string {
	q := pageQuery(status, page)
	if len(q) == 0 {
		return path
	}
	return path + "?" + q.Encode()
}

// pageQuery is the query string naming one page of a list filtered by status. The
// first page and "no filter" are left out.
func pageQuery(status string, page int) url.Values {
	q := url.Values{}
	if status != "" {
		q.Set("status", status)
	}
	if page > 1 {
		q.Set("page", strconv.Itoa(page))
	}
	return q
}

// parsePage reads a ?page= value; anything that is not a page number is page 1.
func parsePage(raw string) int {
	page, err := strconv.Atoi(raw)
	if err != nil || page < 1 {
		return 1
	}
	return page
}

// handleInvoices serves GET /admin/invoices: the full invoice list, optionally
// filtered by ?status=. An unrecognized status value simply matches zero rows
// (invoice.Store.List passes it straight through to the WHERE clause) rather than
// being rejected with a 400 — a stray/misspelled query param degrading to an empty
// (but still 200) list is friendlier for this internal ops tool.
func (s *Server) handleInvoices(w http.ResponseWriter, r *http.Request) {
	status := r.URL.Query().Get("status")
	page := parsePage(r.URL.Query().Get("page"))

	// One row more than a page, to learn whether there is a next page.
	invoices, err := s.invoiceStore.ListPage(r.Context(), status, InvoicesPageSize+1, (page-1)*InvoicesPageSize)
	if err != nil {
		http.Error(w, "failed to load invoices", http.StatusInternalServerError)
		log.Printf("admin: list invoices (status=%q): %v", status, err)
		return
	}

	data := invoicesData{StatusFilter: status, Page: page}
	if len(invoices) > InvoicesPageSize {
		invoices = invoices[:InvoicesPageSize]
		data.NextURL = invoicesPageURL(status, page+1)
	}
	if page > 1 {
		data.PrevURL = invoicesPageURL(status, page-1)
	}
	data.Invoices = toInvoiceViews(invoices)
	if err := s.invoicesTmpl.Execute(w, data); err != nil {
		log.Printf("admin: render invoices list: %v", err)
	}
}

// WebhooksPageSize is how many deliveries one page of GET /admin/webhooks shows: the
// same as InvoicesPageSize, a display choice rather than a policy.
const WebhooksPageSize = 50

// webhooksData is the template context for GET /admin/webhooks, and for its
// "webhook-list" block on its own (the retry route's response on that page).
type webhooksData struct {
	Deliveries   []deliveryView
	StatusFilter string
	Page         int
	PrevURL      string // empty on the first page
	NextURL      string // empty on the last page
	DeliveryOn   bool   // a callback URL is configured
	RetryWindow  string // e.g. "24 hours"
	Flash        string
	FlashIsError bool
}

// handleWebhooks serves GET /admin/webhooks: every webhook delivery, newest first, a
// page at a time, optionally filtered by ?status= (pending, failed, delivered, or
// abandoned: the ones the worker has given up on). Like GET /admin/invoices, an
// unrecognised status matches nothing rather than being rejected. Every failed row,
// and every pending row past its retry window, has a Retry button.
func (s *Server) handleWebhooks(w http.ResponseWriter, r *http.Request) {
	data, err := s.loadWebhookList(r.Context(), r.URL.Query().Get("status"), parsePage(r.URL.Query().Get("page")))
	if err != nil {
		http.Error(w, "failed to load webhook deliveries", http.StatusInternalServerError)
		log.Printf("admin: list webhook deliveries: %v", err)
		return
	}
	if err := s.webhooksTmpl.Execute(w, data); err != nil {
		log.Printf("admin: render webhook deliveries: %v", err)
	}
}

// loadWebhookList loads one page of the webhook list.
func (s *Server) loadWebhookList(ctx context.Context, status string, page int) (webhooksData, error) {
	// One row more than a page, to learn whether there is a next page.
	deliveries, err := s.webhookStore.ListPage(ctx, status, WebhooksPageSize+1, (page-1)*WebhooksPageSize)
	if err != nil {
		return webhooksData{}, fmt.Errorf("status %q, page %d: %w", status, page, err)
	}

	data := webhooksData{
		StatusFilter: status,
		Page:         page,
		DeliveryOn:   s.callbackURL != "",
		RetryWindow:  fmt.Sprintf("%g hours", webhook.DefaultRetryMaxAge.Hours()),
	}
	if len(deliveries) > WebhooksPageSize {
		deliveries = deliveries[:WebhooksPageSize]
		data.NextURL = pageURL("/admin/webhooks", status, page+1)
	}
	if page > 1 {
		data.PrevURL = pageURL("/admin/webhooks", status, page-1)
	}
	// A Retry button on this page re-renders this page's list, so its URL says
	// which page that is.
	q := pageQuery(status, page)
	q.Set("view", "list")
	data.Deliveries = toDeliveryViews(deliveries, time.Now(), listRetryTarget, q.Encode())
	return data, nil
}

// deliveriesPanelData is the template context for the standalone "deliveries" block,
// both as this route's direct HTMX-swap response and as embedded ({{template
// "deliveries" .}}) content inside dashboardData above.
type deliveriesPanelData struct {
	Deliveries     []deliveryView
	AbandonedCount int
	Flash          string
	FlashIsError   bool
}

// handleWebhookRetry serves POST /admin/webhooks/{id}/retry: re-sends a specific
// webhook delivery (fetch it, re-Send via webhook.Attempt, which updates its record),
// then re-renders, with a flash message describing the retry's outcome, the part of
// the page the button was on, as an HTMX-swappable fragment: the dashboard's
// deliveries panel (hx-target="#webhook-deliveries"), or, when the request carries
// ?view=list (with the list's status and page), that page of the webhook list
// (hx-target="#webhook-list").
func (s *Server) handleWebhookRetry(w http.ResponseWriter, r *http.Request) {
	idStr := r.PathValue("id")
	id, err := uuid.Parse(idStr)
	if err != nil {
		http.Error(w, "invalid delivery id", http.StatusBadRequest)
		return
	}

	delivery, err := s.webhookStore.GetByID(r.Context(), id)
	if err != nil {
		if errors.Is(err, webhook.ErrNotFound) {
			http.Error(w, "webhook delivery not found", http.StatusNotFound)
			return
		}
		http.Error(w, "failed to load webhook delivery", http.StatusInternalServerError)
		log.Printf("admin: retry: load delivery %s: %v", id, err)
		return
	}

	// I2 security-boundaries fix (task brief part 2): only pending/failed rows
	// are retryable. A delivery already marked delivered has already
	// succeeded — re-sending it is never the right response to a POST on this
	// route, and doing so silently (with no status check at all, as this
	// route used to) is exactly the finding this closes. 409 Conflict (not a
	// silent no-op retry) so the operator/HTMX caller gets an explicit signal
	// that this row is not in a retryable state, without ever reaching
	// s.sender.
	if delivery.Status != webhook.StatusFailed && delivery.Status != webhook.StatusPending {
		http.Error(w, fmt.Sprintf("webhook delivery %s is not retryable (status: %s)", delivery.ID, delivery.Status), http.StatusConflict)
		return
	}

	flash, flashIsError := s.retryAndDescribe(r.Context(), delivery)

	q := r.URL.Query()
	if q.Get("view") == "list" {
		data, err := s.loadWebhookList(r.Context(), q.Get("status"), parsePage(q.Get("page")))
		if err != nil {
			http.Error(w, "failed to reload webhook deliveries", http.StatusInternalServerError)
			log.Printf("admin: retry: reload webhook list: %v", err)
			return
		}
		data.Flash, data.FlashIsError = flash, flashIsError
		if err := s.webhooksTmpl.ExecuteTemplate(w, "webhook-list", data); err != nil {
			log.Printf("admin: render webhook list: %v", err)
		}
		return
	}

	data, err := s.loadDeliveriesPanel(r.Context())
	if err != nil {
		http.Error(w, "failed to reload webhook deliveries", http.StatusInternalServerError)
		log.Printf("admin: retry: reload deliveries: %v", err)
		return
	}
	data.Flash, data.FlashIsError = flash, flashIsError
	if err := s.deliveriesTmpl.ExecuteTemplate(w, "deliveries", data); err != nil {
		log.Printf("admin: render deliveries panel: %v", err)
	}
}

// retryAndDescribe performs one retry attempt via webhook.Attempt and returns a
// human-readable flash message describing the outcome (and whether it should render
// as an error banner).
//
// I2 security-boundaries fix (task brief part 2): the attempt goes to s.callbackURL
// (the CURRENTLY configured webhook callback URL — see Server.callbackURL's doc
// comment), not the URL frozen in the row at creation time, which is left as it was.
// With no callback URL configured nothing is sent.
func (s *Server) retryAndDescribe(ctx context.Context, delivery *webhook.Delivery) (flash string, flashIsError bool) {
	err := webhook.Attempt(ctx, s.webhookStore, s.sender, delivery, s.callbackURL)
	if errors.Is(err, webhook.ErrNoCallbackURL) {
		return fmt.Sprintf("Nothing was sent for delivery %s: webhook delivery is off because no callback URL is configured (TARIPAY_WEBHOOK_CALLBACK_URL).", delivery.ID), true
	}
	if err != nil {
		cid := logAndCorrelate(fmt.Sprintf("retry: attempt bookkeeping for delivery %s", delivery.ID), err)
		return fmt.Sprintf("Retry attempted for delivery %s, but recording the result failed — see server logs (correlation_id: %s)", delivery.ID, cid), true
	}

	updated, err := s.webhookStore.GetByID(ctx, delivery.ID)
	if err != nil {
		log.Printf("admin: retry: reload delivery %s after attempt: %v", delivery.ID, err)
		return fmt.Sprintf("Retry attempted for delivery %s, but its updated status could not be loaded.", delivery.ID), true
	}

	if updated.Status == webhook.StatusDelivered {
		code := 0
		if updated.ResponseCode != nil {
			code = *updated.ResponseCode
		}
		return fmt.Sprintf("Webhook delivery %s retried successfully (HTTP %d).", delivery.ID, code), false
	}

	errMsg := "unknown error"
	if updated.LastError != nil && *updated.LastError != "" {
		errMsg = *updated.LastError
	}
	return fmt.Sprintf("Webhook delivery %s retry failed: %s", delivery.ID, errMsg), true
}
