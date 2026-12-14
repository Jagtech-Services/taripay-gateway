package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jagtech-Services/taripay-gateway/internal/config"
	"github.com/Jagtech-Services/taripay-gateway/internal/eventwatcher"
	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/webhook"
)

// ootleDaemon is a stand-in tari_ootle_walletd (0.57.0) that the gateway's real
// wallet daemon client (newOotleClient) talks JSON-RPC to over HTTP, so a test
// covers the client's decoding and authentication as well as the gateway. Its
// answers follow go-tari-grpc-lib's golden fixtures
// (ootle/walletd/testdata/golden), which that library's drift check ties to the
// daemon's Rust types. No drift check covers the copies here: compare them with
// those fixtures when the library is upgraded.
//
// Like the daemon, it answers every JSON-RPC call with HTTP 200 (an error too),
// hands a token to any auth.request (authentication "none"), and refuses any
// other call that does not carry its API key or a token it issued (JSON-RPC
// error 401).
type ootleDaemon struct {
	t      *testing.T
	srv    *httptest.Server
	apiKey string // the API key it accepts; "" accepts only tokens it issued

	mu      sync.Mutex
	account map[string]any   // what accounts.get and accounts.get_default answer
	outputs []map[string]any // what stealth_utxos.list answers
	answers map[string]ootleAnswer
	calls   []ootleDaemonCall
	tokens  map[string]bool
}

// ootleAnswer replaces the daemon's answer to one method.
type ootleAnswer struct {
	status  int    // the HTTP status; 0 is 200
	result  any    // the JSON-RPC result
	code    int    // when not 0, a JSON-RPC error with message instead of a result
	message string // the JSON-RPC error's message
	body    string // when set, the whole body, sent as it is
}

// ootleDaemonCall is one request the daemon received.
type ootleDaemonCall struct {
	path          string
	method        string
	authorization string
	params        json.RawMessage
}

func newOotleDaemon(t *testing.T, apiKey string) *ootleDaemon {
	t.Helper()
	d := &ootleDaemon{
		t:       t,
		apiKey:  apiKey,
		account: ootleAccountJSON(t, testOotleAddress),
		answers: map[string]ootleAnswer{},
		tokens:  map[string]bool{},
	}
	d.srv = httptest.NewServer(http.HandlerFunc(d.serve))
	t.Cleanup(d.srv.Close)
	return d
}

func (d *ootleDaemon) set(change func(d *ootleDaemon)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	change(d)
}

// answer makes the daemon answer method with a, until changed.
func (d *ootleDaemon) answer(method string, a ootleAnswer) {
	d.set(func(d *ootleDaemon) { d.answers[method] = a })
}

// callsTo returns the requests for method so far, or every request if method is "".
func (d *ootleDaemon) callsTo(method string) []ootleDaemonCall {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []ootleDaemonCall
	for _, c := range d.calls {
		if method == "" || c.method == method {
			out = append(out, c)
		}
	}
	return out
}

func (d *ootleDaemon) serve(w http.ResponseWriter, r *http.Request) {
	var req struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Method  string          `json:"method"`
		Params  json.RawMessage `json:"params"`
	}
	if r.Method != http.MethodPost || json.NewDecoder(r.Body).Decode(&req) != nil || req.JSONRPC != "2.0" {
		d.t.Errorf("the wallet daemon got %s %s, not a JSON-RPC 2.0 request", r.Method, r.URL.Path)
		http.Error(w, "not a JSON-RPC request", http.StatusBadRequest)
		return
	}
	d.mu.Lock()
	authorization := r.Header.Get("Authorization")
	d.calls = append(d.calls, ootleDaemonCall{path: r.URL.Path, method: req.Method, authorization: authorization, params: req.Params})
	a, replaced := d.answers[req.Method]
	if !replaced {
		a = d.defaultAnswer(req.Method, authorization)
	}
	d.mu.Unlock()

	status := a.status
	if status == 0 {
		status = http.StatusOK
	}
	if a.body != "" {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(a.body))
		return
	}
	resp := map[string]any{"jsonrpc": "2.0", "id": req.ID}
	if a.code != 0 {
		resp["error"] = map[string]any{"code": a.code, "message": a.message, "data": nil}
	} else {
		resp["result"] = a.result
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(resp)
}

// defaultAnswer is the daemon's own answer; d.mu is held.
func (d *ootleDaemon) defaultAnswer(method, authorization string) ootleAnswer {
	if method == "auth.request" {
		return ootleAnswer{result: map[string]any{"token": d.mint()}}
	}
	bearer, ok := strings.CutPrefix(authorization, "Bearer ")
	keyed := d.apiKey != "" && bearer == d.apiKey
	if !ok || !d.tokens[bearer] && !keyed {
		return ootleAnswer{code: 401, message: "Unauthorized"}
	}
	switch method {
	case "accounts.get", "accounts.get_default":
		return ootleAnswer{result: d.account}
	case "stealth_utxos.list":
		utxos := d.outputs
		if utxos == nil {
			utxos = []map[string]any{}
		}
		return ootleAnswer{result: map[string]any{"utxos": utxos}}
	}
	return ootleAnswer{code: -32601, message: "Method not found"}
}

// mint issues a token shaped like the daemon's (a JWT whose claims hold the
// permissions and exp, as in the golden auth.request answer), valid for five
// minutes, the daemon's default; d.mu is held.
func (d *ootleDaemon) mint() string {
	enc := base64.RawURLEncoding.EncodeToString
	claims, err := json.Marshal(map[string]any{"permissions": []any{}, "exp": time.Now().Add(5 * time.Minute).Unix(), "delegated": false, "delegation_id": nil})
	if err != nil {
		d.t.Fatalf("token claims: %v", err)
	}
	token := enc([]byte(`{"typ":"JWT","alg":"HS256"}`)) + "." + enc(claims) + "." + enc(fmt.Appendf(nil, "signature-%d", len(d.tokens)))
	d.tokens[token] = true
	return token
}

// ootleAccountJSON is the daemon's accounts.get answer for the account whose
// address is addr, in the golden fixture's shape.
func ootleAccountJSON(t testing.TB, addr string) map[string]any {
	t.Helper()
	a, err := ootle.ParseAddress(addr)
	if err != nil {
		t.Fatalf("ParseAddress(%q): %v", addr, err)
	}
	ownerKey := a.AccountKey()
	return map[string]any{
		"account": map[string]any{
			"name":                  "merchant",
			"component_address":     a.AccountComponentAddress().String(),
			"view_only_key_id":      map[string]any{"Derived": map[string]any{"key_branch": "view_only_key", "index": 0}},
			"owner_key_id":          map[string]any{"Derived": map[string]any{"key_branch": "account", "index": 0}},
			"owner_public_key":      hex.EncodeToString(ownerKey[:]),
			"birthday_epoch":        1234,
			"is_confirmed_on_chain": true,
			"is_default":            true,
		},
		"address": addr,
	}
}

// ootleOutputJSON is one output of the daemon's stealth_utxos.list answer, in the
// golden fixture's shape: an Unspent, on-chain native Tari output worth value µT
// that only a key can spend, whose memo carries paymentID as its destination tag
// (no memo when paymentID is ""). Tests change its members to suit.
func ootleOutputJSON(id string, value string, paymentID string) map[string]any {
	var memo any
	if paymentID != "" {
		// The tag's length, the tag, then the message (none), as in the golden
		// answer's first output.
		memo = map[string]any{"DestinationTagAndBytes": hex.EncodeToString(append([]byte{byte(len(paymentID))}, paymentID...))}
	}
	return map[string]any{
		"address": map[string]any{
			"resource_address": ootle.NativeTariResourceAddress,
			"id":               id,
		},
		"value":          value,
		"status":         "Unspent",
		"memo":           memo,
		"sender_address": nil,
		"auth":           map[string]any{"Key": "26c6ca8d553ebf5633cad2f5becd608acb99bfade1005254aa59bc4fc372985a"},
		"is_burnt":       false,
		"is_frozen":      false,
		"is_on_chain":    true,
	}
}

// ootleOutputID is an output id for label: 64 lower-case hex digits, as the daemon
// writes them.
func ootleOutputID(label string) string {
	sum := sha256.Sum256([]byte(label))
	return hex.EncodeToString(sum[:])
}

// ootleWireRig is the gateway's Ootle wallet and poller built from a configuration
// pointing at an ootleDaemon, with the real client, a fresh database and a watcher
// that records webhooks. It runs no poll loop: tests poll when they choose. Its
// constructor captures the log.
type ootleWireRig struct {
	daemon   *ootleDaemon
	cfg      *config.Config
	store    *invoice.Store
	pool     *pgxpool.Pool
	webhooks *webhook.Store
	watcher  *eventwatcher.Watcher
	wallet   *ootleWallet
	poller   *eventwatcher.OotlePoller
	logs     *syncBuffer
}

func newOotleWireRig(t *testing.T, apiKey string) *ootleWireRig {
	t.Helper()
	store, pool := newTestStore(t)
	daemon := newOotleDaemon(t, apiKey)
	cfg := &config.Config{
		Network:              testOotleNetwork,
		OotleWalletdURL:      daemon.srv.URL,
		OotleWalletdAPIKey:   apiKey,
		OotleResourceAddress: ootle.NativeTariResourceAddress,
	}
	client, err := newOotleClient(cfg)
	if err != nil {
		t.Fatalf("newOotleClient() error = %v", err)
	}
	wallet, err := newOotleWalletFromConfig(cfg, client, store)
	if err != nil {
		t.Fatalf("newOotleWalletFromConfig() error = %v", err)
	}
	webhooks := webhook.NewStore(pool)
	watcher := eventwatcher.NewWatcher(store, webhooks, &fakeWebhookSender{}, "https://merchant.example/webhook", nil)
	store.WithOotleResource(cfg.OotleResourceAddress)
	store.WithChainResolver(invoice.ChainOotle, wallet.invoiceAddress)
	logs := captureGatewayLog(t)
	return &ootleWireRig{
		daemon:   daemon,
		cfg:      cfg,
		store:    store,
		pool:     pool,
		webhooks: webhooks,
		watcher:  watcher,
		wallet:   wallet,
		poller:   wallet.newPoller(watcher, 0),
		logs:     logs,
	}
}

// invoice issues an Ootle invoice, its address from the daemon's account.
func (r *ootleWireRig) invoice(t *testing.T, orderRef string, amount uint64) *invoice.Invoice {
	t.Helper()
	inv, _, err := r.store.CreateOrGetOn(context.Background(), invoice.ChainOotle, orderRef, amount, time.Hour)
	if err != nil {
		t.Fatalf("create Ootle invoice: %v", err)
	}
	return inv
}

func (r *ootleWireRig) pays(outputs ...map[string]any) {
	r.daemon.set(func(d *ootleDaemon) { d.outputs = outputs })
}

func (r *ootleWireRig) mustPoll(t *testing.T) {
	t.Helper()
	if _, err := r.poller.Poll(context.Background()); err != nil {
		t.Fatalf("Poll() error = %v", err)
	}
}

func (r *ootleWireRig) get(t *testing.T, id uuid.UUID) *invoice.Invoice {
	t.Helper()
	inv, err := r.store.GetByID(context.Background(), id)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	return inv
}

// ledgerRow is one invoice_transactions row.
type ledgerRow struct {
	txID, status, walletStatus string
	amount                     int64
}

func (r *ootleWireRig) ledger(t *testing.T, id uuid.UUID) []ledgerRow {
	t.Helper()
	rows, err := r.pool.Query(context.Background(), `SELECT tx_id, status, wallet_status, amount_utari FROM invoice_transactions WHERE invoice_id = $1 ORDER BY tx_id`, id)
	if err != nil {
		t.Fatalf("read the ledger: %v", err)
	}
	defer rows.Close()
	var out []ledgerRow
	for rows.Next() {
		var row ledgerRow
		if err := rows.Scan(&row.txID, &row.status, &row.walletStatus, &row.amount); err != nil {
			t.Fatalf("read the ledger: %v", err)
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read the ledger: %v", err)
	}
	return out
}

// events returns the webhook events queued so far, sorted.
func (r *ootleWireRig) events(t *testing.T) []string {
	t.Helper()
	deliveries, err := r.webhooks.ListRecent(context.Background(), 100)
	if err != nil {
		t.Fatalf("ListRecent() error = %v", err)
	}
	var events []string
	for _, d := range deliveries {
		var p webhook.Payload
		if err := json.Unmarshal(d.Payload, &p); err != nil {
			t.Fatalf("webhook payload: %v", err)
		}
		events = append(events, p.Event)
	}
	sort.Strings(events)
	return events
}

// wantUnpaid fails t unless inv is still pending with nothing received, nothing in
// its ledger and no webhook queued.
func (r *ootleWireRig) wantUnpaid(t *testing.T, inv *invoice.Invoice) {
	t.Helper()
	if got := r.get(t, inv.ID); got.Status != invoice.StatusPending || got.AmountReceivedUTari != 0 {
		t.Errorf("invoice is %s with %d µT received, want pending with nothing", got.Status, got.AmountReceivedUTari)
	}
	if rows := r.ledger(t, inv.ID); len(rows) != 0 {
		t.Errorf("ledger rows = %+v, want none", rows)
	}
	if events := r.events(t); len(events) != 0 {
		t.Errorf("webhook events = %v, want none", events)
	}
}

// captureGatewayLog sends the standard logger to a buffer until t ends.
func captureGatewayLog(t *testing.T) *syncBuffer {
	t.Helper()
	buf := &syncBuffer{}
	prev := log.Writer()
	log.SetOutput(buf)
	t.Cleanup(func() { log.SetOutput(prev) })
	return buf
}
