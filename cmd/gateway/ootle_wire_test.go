package main

// These tests drive the gateway's real wallet daemon client (newOotleClient)
// against an ootleDaemon over HTTP, so they cover what reaches the gateway from
// the wire: what the client decodes, refuses and sends.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/jsonrpc"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/walletd"

	"github.com/Jagtech-Services/taripay-gateway/internal/config"
	"github.com/Jagtech-Services/taripay-gateway/internal/eventwatcher"
	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/webhook"
)

// The client posts to the configured address with /json_rpc appended, whatever
// path the address has and with or without a trailing slash, and sends the API
// key as a bearer token.
func TestNewOotleClient_Endpoint(t *testing.T) {
	for _, tc := range []struct {
		name, suffix, wantPath string
	}{
		{"host only", "", "/json_rpc"},
		{"trailing slash", "/", "/json_rpc"},
		{"path", "/walletd", "/walletd/json_rpc"},
		{"path and trailing slash", "/walletd/", "/walletd/json_rpc"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			daemon := newOotleDaemon(t, "tw_key")
			client, err := newOotleClient(&config.Config{OotleWalletdURL: daemon.srv.URL + tc.suffix, OotleWalletdAPIKey: "tw_key"})
			if err != nil {
				t.Fatalf("newOotleClient() error = %v", err)
			}
			if _, err := client.GetDefaultAccount(context.Background()); err != nil {
				t.Fatalf("GetDefaultAccount() error = %v", err)
			}
			calls := daemon.callsTo("")
			if len(calls) != 1 {
				t.Fatalf("the daemon got %d request(s), want 1: %+v", len(calls), calls)
			}
			if c := calls[0]; c.path != tc.wantPath || c.method != "accounts.get_default" || c.authorization != "Bearer tw_key" {
				t.Errorf("request = %s to %s with Authorization %q, want accounts.get_default to %s with the API key as a bearer token", c.method, c.path, c.authorization, tc.wantPath)
			}
		})
	}
}

// Rows written before upstream had a Burnt status keep Unspent and set is_burnt.
// Such an output is not counted: the client keeps the flag, where the gateway's
// old client dropped it.
func TestOotlePoll_LegacyBurntFlagNeverPays(t *testing.T) {
	rig := newOotleWireRig(t, "tw_key")
	inv := rig.invoice(t, "order-burnt-flag", 1000)
	burnt := ootleOutputJSON(ootleOutputID("burnt-flag"), "1000", inv.PaymentID)
	burnt["is_burnt"] = true
	rig.pays(burnt)

	rig.mustPoll(t)
	if got := rig.get(t, inv.ID); got.Status != invoice.StatusPending || got.AmountReceivedUTari != 0 {
		t.Errorf("invoice is %s with %d µT received, want pending with nothing", got.Status, got.AmountReceivedUTari)
	}
	if rows := rig.ledger(t, inv.ID); len(rows) != 1 || rows[0].status != invoice.StatusRejected || !strings.Contains(rows[0].walletStatus, "NOT COUNTED: it is burnt") {
		t.Errorf("ledger rows = %+v, want one rejected row saying it is burnt", rows)
	}
	if events := rig.events(t); len(events) != 0 {
		t.Errorf("webhook events = %v, want none", events)
	}
	if logs := rig.logs.String(); !strings.Contains(logs, "PAYMENT NOT COUNTED") || !strings.Contains(logs, "it is burnt") {
		t.Errorf("log does not report the burnt output:\n%s", logs)
	}
}

// The daemon answers every JSON-RPC call with HTTP 200, so a result that comes
// with a status outside 2xx was written by something else (a proxy, a cache): it
// is not trusted, even when it would pay an invoice. The poll fails and nothing
// changes. (A result with another 2xx status is read like the daemon's own: see
// TestOotleWallet_ListTrustsOnly2xx.)
func TestOotlePoll_ResultWithAnErrorStatusIsNotTrusted(t *testing.T) {
	for _, status := range []int{
		http.StatusFound,
		http.StatusBadRequest,
		http.StatusNotFound,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
	} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			rig := newOotleWireRig(t, "tw_key")
			inv := rig.invoice(t, fmt.Sprintf("order-%d", status), 1000)
			rig.daemon.answer("stealth_utxos.list", ootleAnswer{
				status: status,
				result: map[string]any{"utxos": []any{ootleOutputJSON(ootleOutputID(fmt.Sprint(status)), "1000", inv.PaymentID)}},
			})

			if _, err := rig.poller.Poll(context.Background()); err == nil {
				t.Fatal("Poll() error = nil, want the list refused")
			}
			rig.wantUnpaid(t, inv)
		})
	}
}

// The outputs the gateway's wallet lists (pollOutputs, through the real client)
// are trusted with any 2xx status and refused with any other, as
// docs/DEPLOYMENT.md says: go-tari-grpc-lib reads a 2xx status as a success, and
// a result with another status as an *jsonrpc.HTTPError. The daemon itself
// answers with 200; a proxy may answer with another 2xx status, such as 203. The
// refusal does not name the daemon's URL, which can carry a password.
// Needs no database.
func TestOotleWallet_ListTrustsOnly2xx(t *testing.T) {
	for _, tc := range []struct {
		status  int
		trusted bool
	}{
		{http.StatusOK, true},
		{http.StatusCreated, true},
		{http.StatusAccepted, true},
		{http.StatusNonAuthoritativeInfo, true},
		{http.StatusPartialContent, true},
		{http.StatusMultipleChoices, false},
		{http.StatusFound, false},
		{http.StatusBadRequest, false},
		{http.StatusNotFound, false},
		{http.StatusInternalServerError, false},
		{http.StatusBadGateway, false},
		{http.StatusServiceUnavailable, false},
	} {
		t.Run(fmt.Sprint(tc.status), func(t *testing.T) {
			daemon := newOotleDaemon(t, "tw_key")
			daemon.answer("stealth_utxos.list", ootleAnswer{
				status: tc.status,
				result: map[string]any{"utxos": []any{ootleOutputJSON(ootleOutputID("status"), "1000", "6f1c2a4e-9b7d-4c3a-8e2f-1a2b3c4d5e6f")}},
			})
			client, err := newOotleClient(&config.Config{OotleWalletdURL: daemon.srv.URL, OotleWalletdAPIKey: "tw_key"})
			if err != nil {
				t.Fatalf("newOotleClient() error = %v", err)
			}
			wallet := newOotleWallet(client, testOotleNetwork, "", testNativeTari)

			outs, err := wallet.pollOutputs(context.Background(), func(*walletd.UTXO) bool { return true })
			if tc.trusted {
				if err != nil || len(outs) != 1 {
					t.Fatalf("pollOutputs() = %d output(s), error %v; want the one output", len(outs), err)
				}
				return
			}
			var httpErr *jsonrpc.HTTPError
			if !errors.As(err, &httpErr) || httpErr.StatusCode != tc.status || !strings.Contains(err.Error(), "not trusted") {
				t.Fatalf("pollOutputs() error = %v, want an *jsonrpc.HTTPError for HTTP %d saying the result is not trusted", err, tc.status)
			}
			if host := strings.TrimPrefix(daemon.srv.URL, "http://"); strings.Contains(err.Error(), daemon.srv.URL) || strings.Contains(err.Error(), host) {
				t.Errorf("pollOutputs() error = %q, want no URL in it (the daemon is at %s)", err, daemon.srv.URL)
			}
			if len(outs) != 0 {
				t.Errorf("pollOutputs() = %d output(s) with the error, want none", len(outs))
			}
		})
	}
}

// An output missing a member the gateway decides on is not read as false or
// empty: one such output fails the whole list, the error names the member, and
// nothing is recorded. (A missing is_frozen read as false would count a frozen
// output.)
func TestOotlePoll_OutputMissingAMemberFailsThePoll(t *testing.T) {
	for _, member := range []string{"is_frozen", "is_burnt", "is_on_chain", "status", "auth"} {
		t.Run(member, func(t *testing.T) {
			rig := newOotleWireRig(t, "tw_key")
			inv := rig.invoice(t, "order-missing-"+member, 1000)
			partial := ootleOutputJSON(ootleOutputID("missing-"+member), "1000", inv.PaymentID)
			delete(partial, member)
			rig.pays(ootleOutputJSON(ootleOutputID("complete"), "1000", ""), partial)

			_, err := rig.poller.Poll(context.Background())
			if err == nil || !strings.Contains(err.Error(), member) {
				t.Fatalf("Poll() error = %v, want one naming %q", err, member)
			}
			rig.wantUnpaid(t, inv)
		})
	}
}

// walletd fills the destination tag of a payment whose memo carries the payer's
// address (attach_sender_address) from that memo: such a payment pays the invoice
// its tag names, like any other. The tag is the payer's choice either way (see
// the README's counting rules), so this pins a decision, not a fix.
func TestOotlePoll_SenderAddressMemoPays(t *testing.T) {
	rig := newOotleWireRig(t, "tw_key")
	inv := rig.invoice(t, "order-sender-address", 1000)
	payer, err := ootle.ParseAddress(testOtherOotleAddress)
	if err != nil {
		t.Fatalf("ParseAddress: %v", err)
	}
	memo, err := ootle.NewSenderAddressMemo(payer.AccountKey(), payer.ViewKey(), []byte(inv.PaymentID))
	if err != nil {
		t.Fatalf("NewSenderAddressMemo: %v", err)
	}
	memoJSON, err := json.Marshal(memo)
	if err != nil {
		t.Fatalf("marshal the memo: %v", err)
	}
	paid := ootleOutputJSON(ootleOutputID("sender-address"), "1000", "")
	paid["memo"] = json.RawMessage(memoJSON)
	paid["sender_address"] = testOtherOotleAddress
	rig.pays(paid)

	rig.mustPoll(t)
	if got := rig.get(t, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Errorf("invoice is %s with %d µT received, want confirmed with 1000", got.Status, got.AmountReceivedUTari)
	}
	if events := rig.events(t); strings.Join(events, ",") != eventwatcher.EventPaymentConfirmed {
		t.Errorf("webhook events = %v, want one %s", events, eventwatcher.EventPaymentConfirmed)
	}
}

// The ledger counts an output once per (invoice, tx_id), and an Ootle output's
// tx_id is its id as text. The gateway's old client stored the id as the daemon
// wrote it; the library's client prints it back from 32 bytes. If the two
// differed (in case, say), every output an older build counted would count again
// after the upgrade, and the merchant would be paid twice. This pre-records a
// payment as an older build did, with the golden answer's id text, and polls the
// same output through the real client: nothing changes.
func TestOotlePoll_TxIDContinuesFromTheOldClient(t *testing.T) {
	rig := newOotleWireRig(t, "tw_key")
	inv := rig.invoice(t, "order-counted-before", 1000)
	// The id of the first output in go-tari-grpc-lib's golden stealth_utxos.list
	// answer, as the daemon writes it.
	const goldenID = "f7a4e07c2d70b435819517067ba090f93f12d133928bcdd3ee6d744cedc01138"

	ctx := context.Background()
	tx, err := rig.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := rig.store.GetByPaymentIDForUpdateTx(ctx, tx, inv.PaymentID); err != nil {
		t.Fatalf("lock the invoice: %v", err)
	}
	if _, _, err := rig.store.RecordTransactionTx(ctx, tx, inv.ID, goldenID, 1000, invoice.StatusConfirmed, "ootle output Unspent, on chain: true", time.Time{}); err != nil {
		t.Fatalf("pre-record the payment: %v", err)
	}
	now := time.Now()
	if err := rig.store.UpdateStatusTx(ctx, tx, inv.ID, invoice.StatusConfirmed, &now); err != nil {
		t.Fatalf("confirm the invoice: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	rig.pays(ootleOutputJSON(goldenID, "1000", inv.PaymentID))
	rig.mustPoll(t)
	// A restarted gateway (a fresh poller, nothing cached) reads it again.
	if _, err := rig.wallet.newPoller(rig.watcher, 0).Poll(ctx); err != nil {
		t.Fatalf("Poll() after a restart: %v", err)
	}

	if rows := rig.ledger(t, inv.ID); len(rows) != 1 || rows[0].txID != goldenID || rows[0].amount != 1000 || rows[0].status != invoice.StatusConfirmed {
		t.Errorf("ledger rows = %+v, want only the pre-recorded one", rows)
	}
	if got := rig.get(t, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Errorf("invoice is %s with %d µT received, want confirmed with 1000", got.Status, got.AmountReceivedUTari)
	}
	if events := rig.events(t); len(events) != 0 {
		t.Errorf("webhook events = %v, want none: the payment was counted before", events)
	}
}

// An Ootle amount is a 128-bit integer; the ledger holds 64 bits. An output worth
// more is never read as some other value: it is reported for manual review and
// skipped, and the poll completes, so the rest of the list is still counted.
func TestOotlePoll_ValueBeyondUint64IsNeverRecorded(t *testing.T) {
	rig := newOotleWireRig(t, "tw_key")
	huge := rig.invoice(t, "order-huge", 1000)
	other := rig.invoice(t, "order-ordinary", 1000)
	rig.pays(
		ootleOutputJSON(ootleOutputID("huge"), "18446744073709551616", huge.PaymentID), // 2^64
		ootleOutputJSON(ootleOutputID("ordinary"), "1000", other.PaymentID),
	)

	rig.mustPoll(t)
	if got := rig.get(t, huge.ID); got.Status != invoice.StatusPending || got.AmountReceivedUTari != 0 {
		t.Errorf("invoice paid 2^64 µT is %s with %d µT received, want pending with nothing", got.Status, got.AmountReceivedUTari)
	}
	if rows := rig.ledger(t, huge.ID); len(rows) != 0 {
		t.Errorf("ledger rows = %+v, want none", rows)
	}
	if logs := rig.logs.String(); !strings.Contains(logs, "18446744073709551616") || !strings.Contains(logs, "NEEDS MANUAL REVIEW") {
		t.Errorf("log does not report the output for review:\n%s", logs)
	}
	if got := rig.get(t, other.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Errorf("the other invoice is %s with %d µT received, want confirmed with 1000", got.Status, got.AmountReceivedUTari)
	}
}

// In anonymous mode (no API key, against a daemon with authentication "none") a
// token is asked for once per permission set and reused until shortly before it
// expires. Every auth.request opens a session in the daemon's refresh store, which
// holds 1024 and evicts the one closest to expiry, so asking before every call
// would end other users' sessions, the operator's browser login included.
func TestOotleWallet_AnonymousModeReusesTokens(t *testing.T) {
	t.Run("polls", func(t *testing.T) {
		rig := newOotleWireRig(t, "")
		for range 3 {
			rig.mustPoll(t)
		}
		if n := len(rig.daemon.callsTo("stealth_utxos.list")); n != 3 {
			t.Fatalf("3 polls listed outputs %d time(s)", n)
		}
		// One token to read the account, one to list outputs.
		requests := rig.daemon.callsTo("auth.request")
		if len(requests) != 2 {
			t.Errorf("3 polls asked for %d token(s), want 2", len(requests))
		}
		for _, c := range requests {
			if c.authorization != "" {
				t.Errorf("auth.request carried Authorization %q, want none", c.authorization)
			}
		}
	})

	// startOotle's probe (AnonymousAuthAccepted) asks for a third permission
	// set, so a running gateway asks three times, however often it polls.
	t.Run("startOotle", func(t *testing.T) {
		store, pool := newTestStore(t)
		daemon := newOotleDaemon(t, "")
		cfg := &config.Config{Network: testOotleNetwork, OotleWalletdURL: daemon.srv.URL, OotleResourceAddress: ootle.NativeTariResourceAddress}
		client, err := newOotleClient(cfg)
		if err != nil {
			t.Fatalf("newOotleClient() error = %v", err)
		}
		captureGatewayLog(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer func() {
			cancel()
			time.Sleep(50 * time.Millisecond) // let the poll loop stop before the database closes
		}()
		watcher := eventwatcher.NewWatcher(store, webhook.NewStore(pool), nil, "", nil)
		if _, err := startOotle(ctx, client, cfg, 10*time.Millisecond, 0, store, watcher); err != nil {
			t.Fatalf("startOotle() error = %v", err)
		}
		waitFor(t, "five polls", func() bool { return len(daemon.callsTo("stealth_utxos.list")) >= 5 })
		if n := len(daemon.callsTo("auth.request")); n != 3 {
			t.Errorf("a gateway that polled 5 times asked for %d token(s), want 3", n)
		}
	})
}

// The startup probe asks the daemon for a token with no credentials. Only the
// daemon's own refusal (HTTP 200 carrying JSON-RPC error 500 or 401) means
// authentication is on. Any other answer, such as -32602 from a daemon whose
// request format has drifted, or a proxy's 502, is reported as unchecked rather
// than read as "authentication on", which would keep quiet about a daemon that
// lets anyone spend its funds.
func TestStartOotle_UnclearAuthProbeIsReported(t *testing.T) {
	const (
		unchecked = "gateway: WARNING: could not check whether the Ootle wallet daemon asks for credentials"
		insecure  = "gateway: INSECURE: the Ootle wallet daemon gave the gateway a token without any credentials"
	)
	store, pool := newTestStore(t)
	for _, tc := range []struct {
		name               string
		answer             ootleAnswer
		unchecked, warning bool
	}{
		{"invalid params", ootleAnswer{code: -32602, message: "Invalid params"}, true, false},
		{"no such method", ootleAnswer{code: -32601, message: "Method not found"}, true, false},
		{"a proxy's 502", ootleAnswer{status: http.StatusBadGateway, code: 500, message: "upstream unavailable"}, true, false},
		{"refused (WebAuthn)", ootleAnswer{code: 500, message: "No webauthn finish login request present in request!"}, false, false},
		{"refused (401)", ootleAnswer{code: 401, message: "Unauthorized"}, false, false},
		{"none mode", ootleAnswer{}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			daemon := newOotleDaemon(t, "tw_key")
			if tc.answer != (ootleAnswer{}) {
				daemon.answer("auth.request", tc.answer)
			}
			cfg := &config.Config{Network: testOotleNetwork, OotleWalletdURL: daemon.srv.URL, OotleWalletdAPIKey: "tw_key", OotleResourceAddress: ootle.NativeTariResourceAddress}
			client, err := newOotleClient(cfg)
			if err != nil {
				t.Fatalf("newOotleClient() error = %v", err)
			}
			logs := captureGatewayLog(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer func() {
				cancel()
				time.Sleep(50 * time.Millisecond) // let the poll loop stop
			}()
			watcher := eventwatcher.NewWatcher(store, webhook.NewStore(pool), nil, "", nil)
			if _, err := startOotle(ctx, client, cfg, time.Hour, 0, store, watcher); err != nil {
				t.Fatalf("startOotle() error = %v, want the gateway to start", err)
			}
			probes := daemon.callsTo("auth.request")
			if len(probes) != 1 || probes[0].authorization != "" {
				t.Errorf("probes = %+v, want one, without credentials (the API key is not sent)", probes)
			}
			got := logs.String()
			if strings.Contains(got, unchecked) != tc.unchecked || strings.Contains(got, insecure) != tc.warning {
				t.Errorf("log:\n%s\nwant unchecked reported: %v, INSECURE: %v", got, tc.unchecked, tc.warning)
			}
		})
	}
}

// Nothing the gateway logs or returns about the wallet daemon carries the
// daemon URL's password, the API key or a token the daemon issued, whatever the
// daemon answers: an HTTP error whose body echoes the request, a body that is
// not JSON-RPC, a JSON-RPC error whose message echoes the key, or a token under
// an error status.
func TestOotle_LogsNeverCarryTheURLOrKey(t *testing.T) {
	const (
		password = "secretpw"
		apiKey   = "tw_secret"
	)
	store, pool := newTestStore(t)
	// Each answer may echo what its request carried: the URL's password (sent as
	// basic auth when a call has no bearer token), and the API key except on
	// auth.request, which is sent without it.
	for _, tc := range []struct {
		name   string
		answer func(d *ootleDaemon, echo string) ootleAnswer
	}{
		{"421 echoing the request", func(_ *ootleDaemon, echo string) ootleAnswer {
			return ootleAnswer{status: http.StatusMisdirectedRequest, body: "misdirected request: " + echo}
		}},
		{"not JSON-RPC", func(_ *ootleDaemon, echo string) ootleAnswer {
			return ootleAnswer{body: "<html>" + echo + "</html>"}
		}},
		{"error echoing the request", func(_ *ootleDaemon, echo string) ootleAnswer {
			return ootleAnswer{code: -32603, message: "internal error: refused " + echo}
		}},
		{"token under a 502", func(d *ootleDaemon, _ string) ootleAnswer {
			d.mu.Lock()
			defer d.mu.Unlock()
			return ootleAnswer{status: http.StatusBadGateway, result: map[string]any{"token": d.mint()}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			daemon := newOotleDaemon(t, apiKey)
			daemon.answer("auth.request", tc.answer(daemon, "user:"+password))
			for _, method := range []string{"accounts.get", "accounts.get_default", "stealth_utxos.list"} {
				daemon.answer(method, tc.answer(daemon, "Authorization: Bearer "+apiKey+", user:"+password))
			}
			cfg := &config.Config{
				Network:              testOotleNetwork,
				OotleWalletdURL:      strings.Replace(daemon.srv.URL, "http://", "http://user:"+password+"@", 1),
				OotleWalletdAPIKey:   apiKey,
				OotleResourceAddress: ootle.NativeTariResourceAddress,
			}
			client, err := newOotleClient(cfg)
			if err != nil {
				t.Fatalf("newOotleClient() error = %v", err)
			}
			logs := captureGatewayLog(t)

			// The gateway's startup and first poll, which log what fails...
			ctx, cancel := context.WithCancel(context.Background())
			watcher := eventwatcher.NewWatcher(store, webhook.NewStore(pool), nil, "", nil)
			_, startErr := startOotle(ctx, client, cfg, time.Hour, 0, store, watcher)
			waitFor(t, "a failed poll", func() bool { return strings.Contains(logs.String(), "gateway: ootle poll loop:") })
			cancel()
			time.Sleep(50 * time.Millisecond) // let the poll loop stop

			// ...and what reaches a caller: an invoice's address, a poll.
			wallet, err := newOotleWalletFromConfig(cfg, client, store)
			if err != nil {
				t.Fatalf("newOotleWalletFromConfig() error = %v", err)
			}
			_, addressErr := wallet.invoiceAddress("pid")
			_, pollErr := wallet.newPoller(watcher, 0).Poll(context.Background())
			if addressErr == nil || pollErr == nil {
				t.Fatalf("invoiceAddress() error = %v, Poll() error = %v; want both to fail", addressErr, pollErr)
			}

			everything := fmt.Sprintf("%s\n%v\n%v\n%v", logs.String(), startErr, addressErr, pollErr)
			secrets := []string{password, apiKey}
			daemon.set(func(d *ootleDaemon) {
				for token := range d.tokens {
					secrets = append(secrets, token)
				}
			})
			for _, secret := range secrets {
				if strings.Contains(everything, secret) {
					t.Errorf("%q leaked:\n%s", secret, everything)
				}
			}
		})
	}
}
