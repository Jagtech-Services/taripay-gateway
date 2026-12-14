package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/walletd"
	"github.com/google/uuid"

	"github.com/Jagtech-Services/taripay-gateway/internal/config"
	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
)

// testOotleAddress is the address literal from tari-ootle
// crates/ootle_address/src/macros.rs.
const testOotleAddress = "otl_loc_1nsy5c5mfn7jgmg5nm3s3m4vr829tgpeehmymkme6k5wszde6wc7zcfwtyyxwn62tqefqyfyjangalt4zrygzwyf8c6c2jtfqyd8dk0gtwcv5x"

// testOtherOotleAddress is another localnet account's address: the account and
// view keys of the SenderAddress memo in go-tari-grpc-lib's golden
// stealth_utxos.list answer (f6f89e31… and 06f832c3…).
const testOtherOotleAddress = "otl_loc_17mufuvtwdwjlqhjj2rwaffwna5uae5pce7qje34p2jmwcz236f0sd7pjcd8eeytpr4lqk0htsk3e740g7gre3t3s4h47cwz7swvrw3sspgcl4"

// testOotleNetwork is the network testOotleAddress belongs to (its otl_loc_
// prefix), which these tests configure the wallet for.
const testOotleNetwork = "localnet"

// testNativeTari is the native Tari resource, which the tests configure Ootle
// invoices to be paid in.
var testNativeTari = mustOotleResource(ootle.NativeTariResourceAddress)

func mustOotleResource(s string) ootle.ResourceAddress {
	r, err := ootle.ParseResourceAddress(s)
	if err != nil {
		panic(err)
	}
	return r
}

// testOotleAccount is the account whose address is addr as the wallet daemon
// answers accounts.get: its component is the one addr's account key derives, and
// its owner public key is that key, as walletd.Client checks of every answer.
func testOotleAccount(t testing.TB, addr string) walletd.AccountGetResponse {
	t.Helper()
	a, err := ootle.ParseAddress(addr)
	if err != nil {
		t.Fatalf("test address %q: %v", addr, err)
	}
	name := "merchant"
	return walletd.AccountGetResponse{
		Account: walletd.Account{
			Name:               &name,
			ComponentAddress:   a.AccountComponentAddress(),
			OwnerPublicKey:     walletd.PublicKey(a.AccountKey()),
			IsConfirmedOnChain: true,
			IsDefault:          true,
		},
		Address: a,
	}
}

// componentOf is the component of the account whose address is addr, as text.
func componentOf(t testing.TB, addr string) string {
	t.Helper()
	return testOotleAccount(t, addr).Account.ComponentAddress.String()
}

// fakeOotleClient is a wallet daemon that serves account, or fails with
// accountErr, and lists outputs.
type fakeOotleClient struct {
	account      walletd.AccountGetResponse
	accountErr   error
	accountCalls int
	// asked records each account asked for: zero for the default account.
	asked   []walletd.ComponentAddressOrName
	outputs []walletd.UTXO
	// listReq is the last list request, nil before any.
	listReq *walletd.StealthUTXOsListRequest
}

var _ ootleWalletClient = (*fakeOotleClient)(nil)

func (f *fakeOotleClient) GetAccount(_ context.Context, nameOrAddress walletd.ComponentAddressOrName) (walletd.AccountGetResponse, error) {
	f.asked = append(f.asked, nameOrAddress)
	return f.answerAccount()
}

func (f *fakeOotleClient) GetDefaultAccount(context.Context) (walletd.AccountGetResponse, error) {
	f.asked = append(f.asked, walletd.ComponentAddressOrName{})
	return f.answerAccount()
}

func (f *fakeOotleClient) answerAccount() (walletd.AccountGetResponse, error) {
	f.accountCalls++
	if f.accountErr != nil {
		return walletd.AccountGetResponse{}, f.accountErr
	}
	return f.account, nil
}

func (f *fakeOotleClient) ListStealthUTXOs(_ context.Context, req walletd.StealthUTXOsListRequest, keep func(*walletd.UTXO) bool) ([]walletd.UTXO, error) {
	f.listReq = &req
	var kept []walletd.UTXO
	for _, o := range f.outputs {
		u := o
		if keep == nil || keep(&u) {
			kept = append(kept, u)
		}
	}
	return kept, nil
}

// listedAccount is the account the last list asked for, "" if none was asked.
func (f *fakeOotleClient) listedAccount() string {
	if f.listReq == nil || f.listReq.AccountAddress == nil {
		return ""
	}
	return f.listReq.AccountAddress.String()
}

func TestOotleWallet_InvoiceAddressCarriesThePaymentID(t *testing.T) {
	client := &fakeOotleClient{account: testOotleAccount(t, testOotleAddress)}
	w := newOotleWallet(client, testOotleNetwork, "merchant", testNativeTari)

	const paymentID = "0d8f7a0e-6f0b-4c53-9d0e-2f1f5f7f1a11"
	addr, err := w.invoiceAddress(paymentID)
	if err != nil {
		t.Fatalf("invoiceAddress() error = %v", err)
	}
	parsed, err := ootle.ParseAddress(addr)
	if err != nil {
		t.Fatalf("invoice address %q does not parse: %v", addr, err)
	}
	if string(parsed.DestinationTag()) != paymentID {
		t.Errorf("destination tag = %q, want the payment ID", parsed.DestinationTag())
	}
	base, _ := ootle.ParseAddress(testOotleAddress)
	untagged, _ := ootle.ParseAddress(addr)
	if !strings.HasPrefix(addr, "otl_loc_1") || untagged.Network() != base.Network() {
		t.Errorf("invoice address %q is not on the account's network", addr)
	}

	// A second invoice reuses the account looked up for the first.
	other, err := w.invoiceAddress("another-payment-id")
	if err != nil || other == addr {
		t.Errorf("second invoiceAddress() = %q, %v; want a different address", other, err)
	}
	if client.accountCalls != 1 {
		t.Errorf("GetAccount calls = %d, want 1 (cached)", client.accountCalls)
	}
	// The configured name is looked up as a name.
	if len(client.asked) != 1 || client.asked[0] != walletd.AccountByName("merchant") {
		t.Errorf("accounts asked for: %+v, want the one named merchant", client.asked)
	}

	if _, err := w.listOutputs(context.Background(), nil); err != nil {
		t.Fatalf("listOutputs() error = %v", err)
	}
	// Every status: the poller must see Spent and Invalid outputs too.
	if req := client.listReq; req == nil || req.ResourceAddress.String() != ootle.NativeTariResourceAddress || client.listedAccount() != componentOf(t, testOotleAddress) || req.FilterByStatus != nil {
		t.Errorf("listOutputs asked for %+v, want resource %s, account %s, every status", req, ootle.NativeTariResourceAddress, componentOf(t, testOotleAddress))
	}
}

func TestOotleWallet_RetriesTheAccountLookupAfterAFailure(t *testing.T) {
	client := &fakeOotleClient{accountErr: errors.New("connection refused")}
	w := newOotleWallet(client, testOotleNetwork, "", testNativeTari)
	if _, err := w.invoiceAddress("pid"); err == nil {
		t.Fatal("invoiceAddress() succeeded with the wallet daemon down")
	}
	if _, err := w.listOutputs(context.Background(), nil); err == nil {
		t.Fatal("listOutputs() succeeded with the wallet daemon down")
	}

	client.accountErr = nil
	client.account = testOotleAccount(t, testOotleAddress)
	if _, err := w.invoiceAddress("pid"); err != nil {
		t.Errorf("invoiceAddress() after the daemon came back: %v", err)
	}
	// No name configured: the daemon's default account, every time.
	for _, asked := range client.asked {
		if !asked.IsZero() {
			t.Errorf("asked for account %+v, want the default account", asked)
		}
	}

	// An account without an address is refused rather than handed to a customer
	// (walletd.Client refuses such an answer itself, and an address that is not a
	// valid Ootle address; another client may not), and not kept.
	noAddress := testOotleAccount(t, testOotleAddress)
	noAddress.Address = ootle.Address{}
	badClient := &fakeOotleClient{account: noAddress}
	bad := newOotleWallet(badClient, testOotleNetwork, "", testNativeTari)
	for range 2 {
		if _, err := bad.invoiceAddress("pid"); err == nil || !strings.Contains(err.Error(), "without an address") {
			t.Errorf("account without an address: error = %v", err)
		}
	}
	if badClient.accountCalls != 2 {
		t.Errorf("GetAccount calls = %d, want 2: a refused account must not be kept", badClient.accountCalls)
	}
}

// An account whose component is not the one its address pays (a daemon or a proxy
// mixing up two answers) is refused: polls would list one account's outputs while
// invoices were paid to the other, and no payment would ever be seen.
func TestOotleWallet_RefusesAnAccountWhoseAddressPaysAnotherComponent(t *testing.T) {
	mixed := testOotleAccount(t, testOotleAddress)
	mixed.Account.ComponentAddress = testOotleAccount(t, testOtherOotleAddress).Account.ComponentAddress
	client := &fakeOotleClient{account: mixed}
	w := newOotleWallet(client, testOotleNetwork, "", testNativeTari)
	for range 2 {
		_, err := w.invoiceAddress("pid")
		if err == nil || !strings.Contains(err.Error(), "pays account "+componentOf(t, testOotleAddress)) {
			t.Errorf("invoiceAddress() error = %v, want the mix-up named", err)
		}
	}
	if _, err := w.pollOutputs(context.Background(), nil); err == nil {
		t.Error("pollOutputs() error = nil")
	}
	if client.listReq != nil {
		t.Errorf("outputs were listed for %+v", client.listReq)
	}
	// Two from invoiceAddress (the second proves the refused account was not
	// kept) and one from the poll's check, which stops there.
	if client.accountCalls != 3 {
		t.Errorf("GetAccount calls = %d, want 3: a refused account must not be kept", client.accountCalls)
	}
}

// TestOotleWallet_RefusesAnAccountOnAnotherNetwork: a wallet daemon whose account
// address belongs to another network than the configured one never has an address
// handed out, the error names both networks, and the refused account is not kept,
// so the check runs again on every call rather than only at startup.
func TestOotleWallet_RefusesAnAccountOnAnotherNetwork(t *testing.T) {
	client := &fakeOotleClient{account: testOotleAccount(t, testOotleAddress)}
	w := newOotleWallet(client, "mainnet", "", testNativeTari)

	addr, err := w.invoiceAddress("pid")
	if !errors.Is(err, config.ErrWrongNetwork) {
		t.Fatalf("invoiceAddress() = %q, %v; want an error wrapping ErrWrongNetwork", addr, err)
	}
	for _, want := range []string{testOotleNetwork, "mainnet", "TARIPAY_NETWORK"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
	if _, err := w.listOutputs(context.Background(), nil); !errors.Is(err, config.ErrWrongNetwork) {
		t.Errorf("listOutputs() error = %v, want ErrWrongNetwork", err)
	}
	if _, err := w.account(context.Background()); !errors.Is(err, config.ErrWrongNetwork) {
		t.Errorf("account() error = %v, want ErrWrongNetwork", err)
	}
	if client.accountCalls != 3 {
		t.Errorf("GetAccount calls = %d, want 3: a refused account must not be cached", client.accountCalls)
	}
	if client.listReq != nil {
		t.Errorf("listOutputs reached the wallet daemon for account %q on the wrong network", client.listedAccount())
	}

	// A wallet built without a network refuses every account.
	none := newOotleWallet(&fakeOotleClient{account: testOotleAccount(t, testOotleAddress)}, "", "", testNativeTari)
	if _, err := none.invoiceAddress("pid"); !errors.Is(err, config.ErrWrongNetwork) {
		t.Errorf("no configured network: error = %v, want ErrWrongNetwork", err)
	}
}

// The gateway restarts against a daemon that now serves another account (the
// configured account name changed, or the daemon was recreated) while Ootle
// invoices issued for the old account are open. Payments to them go to an account
// it would not poll, so the new account is refused, with a message that names the
// invoices and says what to do, until the daemon serves the old account again or
// those invoices are closed.
func TestOotleWallet_RefusesAnAccountOpenInvoicesWereNotIssuedFor(t *testing.T) {
	ctx := context.Background()
	before := newOotleWallet(&fakeOotleClient{account: testOotleAccount(t, testOotleAddress)}, testOotleNetwork, "", testNativeTari)
	issued, err := before.invoiceAddress("0d8f7a0e-6f0b-4c53-9d0e-2f1f5f7f1a11")
	if err != nil {
		t.Fatalf("invoiceAddress() error = %v", err)
	}
	stray := &invoice.Invoice{ID: uuid.New(), Chain: invoice.ChainOotle, Address: issued}
	open := []*invoice.Invoice{
		stray,
		{ID: uuid.New(), Chain: invoice.ChainL1, Address: "a layer-1 address"},
	}
	var listErr error
	listOpen := func(context.Context) ([]*invoice.Invoice, error) { return open, listErr }

	client := &fakeOotleClient{account: testOotleAccount(t, testOtherOotleAddress)}
	after := newOotleWallet(client, testOotleNetwork, "", testNativeTari).withOpenInvoices(listOpen)
	_, err = after.account(ctx)
	if !errors.Is(err, errOotleAccountChanged) {
		t.Fatalf("account() error = %v, want errOotleAccountChanged", err)
	}
	for _, want := range []string{stray.ID.String(), componentOf(t, testOtherOotleAddress), testOtherOotleAddress, issued, "TARIPAY_OOTLE_ACCOUNT", "held open"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
	if _, err := after.pollOutputs(ctx, nil); !errors.Is(err, errOotleAccountChanged) {
		t.Errorf("pollOutputs() error = %v, want errOotleAccountChanged", err)
	}
	if _, err := after.invoiceAddress("pid"); !errors.Is(err, errOotleAccountChanged) {
		t.Errorf("invoiceAddress() error = %v, want errOotleAccountChanged", err)
	}
	if client.listReq != nil {
		t.Errorf("outputs of account %q were listed", client.listedAccount())
	}
	if client.accountCalls != 3 {
		t.Errorf("GetAccount calls = %d, want 3: a refused account must not be kept", client.accountCalls)
	}

	// An open invoice whose address cannot be read is not shown to be this
	// account's either.
	stray.Address = "not-an-address"
	if _, err := newOotleWallet(&fakeOotleClient{account: testOotleAccount(t, testOotleAddress)}, testOotleNetwork, "", testNativeTari).withOpenInvoices(listOpen).account(ctx); !errors.Is(err, errOotleAccountChanged) {
		t.Errorf("unreadable invoice address: error = %v, want errOotleAccountChanged", err)
	}
	stray.Address = issued

	// The open invoices cannot be read: no account is accepted.
	listErr = errors.New("database down")
	if _, err := newOotleWallet(&fakeOotleClient{account: testOotleAccount(t, testOotleAddress)}, testOotleNetwork, "", testNativeTari).withOpenInvoices(listOpen).account(ctx); err == nil {
		t.Error("account() with the open invoices unreadable: error = nil")
	}
	listErr = nil

	// The daemon serves the account the invoices were issued for.
	same := newOotleWallet(&fakeOotleClient{account: testOotleAccount(t, testOotleAddress)}, testOotleNetwork, "", testNativeTari).withOpenInvoices(listOpen)
	if _, err := same.account(ctx); err != nil {
		t.Errorf("account() for the invoices' own account: error = %v", err)
	}
}

// TestPostInvoice_OotleWalletOnWrongNetworkIs502: an invoice on a wallet on the
// wrong network is not created; the store sees 502 and the log names both networks.
func TestPostInvoice_OotleWalletOnWrongNetworkIs502(t *testing.T) {
	wallet := newOotleWallet(&fakeOotleClient{account: testOotleAccount(t, testOotleAddress)}, "mainnet", "", testNativeTari)
	srv := setupTestServerWithStore(t, nil, func(s *invoice.Store) {
		s.WithChainResolver(invoice.ChainOotle, wallet.invoiceAddress)
	})
	logBuf := captureLog(t)

	resp, err := postInvoice(srv.URL, []byte(`{"order_ref":"order-wrong-network","amount_utari":1000,"chain":"ootle"}`))
	if err != nil {
		t.Fatalf("POST /invoice: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Errorf("status = %d, want 502", resp.StatusCode)
	}
	if strings.Contains(string(body), "otl_") {
		t.Errorf("response %s carries an Ootle address", body)
	}
	for _, want := range []string{"wrong Tari network", testOotleNetwork, "mainnet"} {
		if !strings.Contains(logBuf.String(), want) {
			t.Errorf("log %q does not mention %q", logBuf.String(), want)
		}
	}
	verifyNoRowForOrderRef(t, "order-wrong-network")
}

func TestPostInvoice_Ootle(t *testing.T) {
	wallet := newOotleWallet(&fakeOotleClient{account: testOotleAccount(t, testOotleAddress)}, testOotleNetwork, "", testNativeTari)
	srv := setupTestServerWithStore(t, nil, func(s *invoice.Store) {
		s.WithChainResolver(invoice.ChainOotle, wallet.invoiceAddress)
	})

	post := func(body string) (int, invoiceResponse) {
		t.Helper()
		resp, err := postInvoice(srv.URL, []byte(body))
		if err != nil {
			t.Fatalf("POST /invoice: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		var out invoiceResponse
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out
	}

	status, inv := post(`{"order_ref":"order-ootle","amount_utari":2500000,"chain":"ootle"}`)
	if status != http.StatusCreated {
		t.Fatalf("create ootle invoice: status = %d, want 201", status)
	}
	if inv.Chain != invoice.ChainOotle {
		t.Errorf("chain = %q, want ootle", inv.Chain)
	}
	parsed, err := ootle.ParseAddress(inv.Address)
	if err != nil {
		t.Fatalf("invoice address %q is not an Ootle address: %v", inv.Address, err)
	}
	if string(parsed.DestinationTag()) != inv.PaymentID {
		t.Errorf("address tag = %q, want payment_id %q", parsed.DestinationTag(), inv.PaymentID)
	}

	// The same request again returns the same invoice.
	if status, again := post(`{"order_ref":"order-ootle","amount_utari":2500000,"chain":"ootle"}`); status != http.StatusOK || again.ID != inv.ID {
		t.Errorf("retry: status = %d, id = %s; want 200 and %s", status, again.ID, inv.ID)
	}
	// The same order on the other chain is refused while the invoice is open.
	if status, _ := post(`{"order_ref":"order-ootle","amount_utari":2500000}`); status != http.StatusConflict {
		t.Errorf("same order on l1: status = %d, want 409", status)
	}

	// Omitting chain still means layer 1.
	status, l1 := post(`{"order_ref":"order-l1","amount_utari":1000}`)
	if status != http.StatusCreated || l1.Chain != invoice.ChainL1 || !strings.HasPrefix(l1.Address, "fake-address-for-") {
		t.Errorf("default chain: status = %d, chain = %q, address = %q", status, l1.Chain, l1.Address)
	}
	if status, _ := post(`{"order_ref":"order-x","amount_utari":1000,"chain":"bitcoin"}`); status != http.StatusBadRequest {
		t.Errorf("unknown chain: status = %d, want 400", status)
	}
}

func TestPostInvoice_OotleNotEnabled(t *testing.T) {
	srv := setupTestServer(t, nil)
	resp, err := postInvoice(srv.URL, []byte(`{"order_ref":"order-ootle","amount_utari":1000,"chain":"ootle"}`))
	if err != nil {
		t.Fatalf("POST /invoice: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status = %d, want 400 when Ootle is not configured", resp.StatusCode)
	}
}

// The account check before each poll fails when the wallet daemon does not answer.
// When the daemon starts serving another account under the configured name while
// the gateway runs, the new account is checked against the open Ootle invoices as
// at startup (account): refused while one was issued for the old account, so
// payments to it are not missed, and taken on, with new invoices addressed to it,
// once none is.
func TestOotleWallet_Check(t *testing.T) {
	client := &fakeOotleClient{account: testOotleAccount(t, testOotleAddress)}
	var open []*invoice.Invoice
	w := newOotleWallet(client, testOotleNetwork, "merchant", testNativeTari).
		withOpenInvoices(func(context.Context) ([]*invoice.Invoice, error) { return open, nil })
	ctx := context.Background()

	if err := w.check(ctx); err != nil {
		t.Fatalf("check() before first use error = %v, want nil", err)
	}
	issued, err := w.invoiceAddress("payment-1")
	if err != nil {
		t.Fatalf("invoiceAddress() error = %v", err)
	}
	open = []*invoice.Invoice{{ID: uuid.New(), Chain: invoice.ChainOotle, Address: issued}}
	if err := w.check(ctx); err != nil {
		t.Fatalf("check() error = %v, want nil", err)
	}

	client.accountErr = errors.New("connection refused")
	if err := w.check(ctx); err == nil {
		t.Error("check() error = nil with the wallet daemon down")
	}
	client.accountErr = nil

	// Another account, with an invoice for the old one open: refused, and no
	// address is handed out for either account.
	logBuf := captureLog(t)
	client.account = testOotleAccount(t, testOtherOotleAddress)
	if err := w.check(ctx); !errors.Is(err, errOotleAccountChanged) {
		t.Errorf("check() after the wallet daemon's account changed: error = %v, want errOotleAccountChanged", err)
	}
	if !strings.Contains(logBuf.String(), componentOf(t, testOtherOotleAddress)) {
		t.Errorf("the account change is not logged:\n%s", logBuf.String())
	}
	if _, err := w.invoiceAddress("payment-2"); !errors.Is(err, errOotleAccountChanged) {
		t.Errorf("invoiceAddress() after the account changed: error = %v, want errOotleAccountChanged", err)
	}
	if err := w.check(ctx); !errors.Is(err, errOotleAccountChanged) {
		t.Errorf("second check() after the account changed: error = %v, want errOotleAccountChanged", err)
	}

	// The invoice is closed: the new account is taken on.
	open = nil
	if err := w.check(ctx); err != nil {
		t.Fatalf("check() once no invoice for the old account is open: error = %v, want nil", err)
	}
	addr, err := w.invoiceAddress("payment-3")
	if err != nil {
		t.Fatalf("invoiceAddress() on the new account: error = %v", err)
	}
	parsed, _ := ootle.ParseAddress(addr)
	other, _ := ootle.ParseAddress(testOtherOotleAddress)
	if !parsed.SameAccount(other) {
		t.Errorf("invoice address %q is not the new account's", addr)
	}
	if _, err := w.listOutputs(ctx, nil); err != nil || client.listedAccount() != componentOf(t, testOtherOotleAddress) {
		t.Errorf("listOutputs() = %v, listed account %q; want %s", err, client.listedAccount(), componentOf(t, testOtherOotleAddress))
	}

	// An invoice issued for the old account after all (created while the switch was
	// being checked) is caught by the next check.
	open = []*invoice.Invoice{{ID: uuid.New(), Chain: invoice.ChainOotle, Address: issued}}
	if err := w.check(ctx); !errors.Is(err, errOotleAccountChanged) {
		t.Errorf("check() with an invoice for the old account open again: error = %v, want errOotleAccountChanged", err)
	}
}

// testOldOotleResource is an Ootle resource other than the one the tests configure.
const testOldOotleResource = "resource_abababababababababababababababababababababababababababababababab"

// The gateway restarts configured with another Ootle resource while Ootle invoices
// issued for the old one are open. Polls list outputs in the configured resource
// only, so payments to those invoices would never be seen: the account is refused,
// with a message that names the invoices and the setting, until they are closed or
// the setting is put back. An Ootle invoice from before resources were recorded is
// taken to be paid in the configured one.
func TestOotleWallet_RefusesAResourceOpenInvoicesWereNotIssuedFor(t *testing.T) {
	ctx := context.Background()
	account := testOotleAccount(t, testOotleAddress)
	issued, err := newOotleWallet(&fakeOotleClient{account: account}, testOotleNetwork, "", mustOotleResource(testOldOotleResource)).invoiceAddress("0d8f7a0e-6f0b-4c53-9d0e-2f1f5f7f1a11")
	if err != nil {
		t.Fatalf("invoiceAddress() error = %v", err)
	}
	stray := &invoice.Invoice{ID: uuid.New(), Chain: invoice.ChainOotle, Address: issued, OotleResource: testOldOotleResource}
	listOpen := func(context.Context) ([]*invoice.Invoice, error) { return []*invoice.Invoice{stray}, nil }

	client := &fakeOotleClient{account: account}
	after := newOotleWallet(client, testOotleNetwork, "", testNativeTari).withOpenInvoices(listOpen)
	_, err = after.account(ctx)
	if !errors.Is(err, errOotleResourceChanged) {
		t.Fatalf("account() error = %v, want errOotleResourceChanged", err)
	}
	for _, want := range []string{stray.ID.String(), testOldOotleResource, ootle.NativeTariResourceAddress, "TARIPAY_OOTLE_RESOURCE_ADDRESS", "held open"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
	if _, err := after.pollOutputs(ctx, nil); !errors.Is(err, errOotleResourceChanged) {
		t.Errorf("pollOutputs() error = %v, want errOotleResourceChanged", err)
	}
	if _, err := after.invoiceAddress("pid"); !errors.Is(err, errOotleResourceChanged) {
		t.Errorf("invoiceAddress() error = %v, want errOotleResourceChanged", err)
	}
	if client.listReq != nil {
		t.Errorf("outputs in resource %s were listed", client.listReq.ResourceAddress)
	}

	// The same resource, recorded in another spelling the daemon accepts (by a
	// release that kept the setting as it was written; config.Load now rewrites it
	// into the daemon's form): not another resource.
	bare := strings.TrimPrefix(ootle.NativeTariResourceAddress, "resource_")
	for _, resource := range []string{ootle.NativeTariResourceAddress, "", bare, strings.ToUpper(bare), "resource_" + strings.ToUpper(bare)} {
		stray.OotleResource = resource
		if _, err := newOotleWallet(&fakeOotleClient{account: account}, testOotleNetwork, "", testNativeTari).withOpenInvoices(listOpen).account(ctx); err != nil {
			t.Errorf("open invoice in resource %q: account() error = %v, want nil", resource, err)
		}
	}
}

// Ootle invoices nothing can check (Ootle switched off, the daemon serving another
// account, the resource changed) are held, and the gateway tells the operator what
// to do. Nothing can see their payments meanwhile, so a cancel always succeeds,
// even for a customer who has already paid, and the store would then bill the order
// again. The messages must name restoring the setting as the remedy, never offer
// cancelling as a routine alternative, and say what cancelling costs and what to
// check first.
func TestOotleHeldInvoiceMessages_RestoreTheSettingRatherThanCancel(t *testing.T) {
	ctx := context.Background()
	account := testOotleAccount(t, testOotleAddress)
	issued, err := newOotleWallet(&fakeOotleClient{account: account}, testOotleNetwork, "", mustOotleResource(testOldOotleResource)).invoiceAddress("0d8f7a0e-6f0b-4c53-9d0e-2f1f5f7f1a11")
	if err != nil {
		t.Fatalf("invoiceAddress() error = %v", err)
	}
	inv := &invoice.Invoice{ID: uuid.New(), Chain: invoice.ChainOotle, Address: issued, OotleResource: testOldOotleResource}
	listOpen := func(context.Context) ([]*invoice.Invoice, error) { return []*invoice.Invoice{inv}, nil }

	_, resourceErr := newOotleWallet(&fakeOotleClient{account: account}, testOotleNetwork, "", testNativeTari).withOpenInvoices(listOpen).account(ctx)
	if !errors.Is(resourceErr, errOotleResourceChanged) {
		t.Fatalf("resource changed: account() error = %v, want errOotleResourceChanged", resourceErr)
	}
	other := testOotleAccount(t, testOtherOotleAddress)
	_, accountErr := newOotleWallet(&fakeOotleClient{account: other}, testOotleNetwork, "", mustOotleResource(testOldOotleResource)).withOpenInvoices(listOpen).account(ctx)
	if !errors.Is(accountErr, errOotleAccountChanged) {
		t.Fatalf("account changed: account() error = %v, want errOotleAccountChanged", accountErr)
	}

	for _, tc := range []struct {
		name    string
		msg     string
		restore []string // the remedy: restoring what changed
	}{
		{"Ootle off", ootleOffError([]*invoice.Invoice{inv}).Error(), []string{"until TARIPAY_OOTLE_WALLETD_URL is set again"}},
		{"account changed", accountErr.Error(), []string{"until the daemon serves that account again", "TARIPAY_OOTLE_ACCOUNT"}},
		{"resource changed", resourceErr.Error(), []string{"until TARIPAY_OOTLE_RESOURCE_ADDRESS is set back to " + testOldOotleResource, "never close by themselves"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, offered := range []string{"or they are cancelled", "or those invoices are cancelled", "possible while no payment has been seen", "or cancel the invoices"} {
				if strings.Contains(tc.msg, offered) {
					t.Errorf("message offers cancelling as a way out (%q):\n%s", offered, tc.msg)
				}
			}
			for _, want := range append(tc.restore,
				inv.ID.String(),
				"held open, not expired",
				"Do not cancel them to clear this",
				"bill the order again",
				"payment.late",
				"carrying the invoice's payment ID",
			) {
				if !strings.Contains(tc.msg, want) {
					t.Errorf("message does not say %q:\n%s", want, tc.msg)
				}
			}
		})
	}
}

// A daemon that starts serving another account under the configured name while the
// gateway runs is logged as a WARNING: new Ootle invoices are then addressed to an
// account the merchant may not control.
func TestOotleWallet_AccountChangeIsAWarning(t *testing.T) {
	logBuf := captureLog(t)
	client := &fakeOotleClient{account: testOotleAccount(t, testOotleAddress)}
	w := newOotleWallet(client, testOotleNetwork, "", testNativeTari)
	ctx := context.Background()
	if _, err := w.account(ctx); err != nil {
		t.Fatalf("account() error = %v", err)
	}
	client.account = testOotleAccount(t, testOtherOotleAddress)
	if err := w.check(ctx); err != nil {
		t.Fatalf("check() error = %v", err)
	}
	if logs := logBuf.String(); !strings.Contains(logs, "gateway: WARNING: the Ootle wallet daemon now serves account "+componentOf(t, testOtherOotleAddress)) {
		t.Errorf("the account change was not logged as a WARNING:\n%s", logs)
	}
}

// The daemon answers every account lookup with a fresh value, whose name and key
// IDs are pointers: compared with ==, every poll would log the account as changed.
// Only what decides where payments go (the component, the address and the owner
// key) is compared.
func TestOotleWallet_AccountComparedByAccountNotPointers(t *testing.T) {
	logBuf := captureLog(t)
	client := &fakeOotleClient{account: testOotleAccount(t, testOotleAddress)}
	w := newOotleWallet(client, testOotleNetwork, "merchant", testNativeTari)
	ctx := context.Background()
	if _, err := w.account(ctx); err != nil {
		t.Fatalf("account() error = %v", err)
	}
	for i := range 3 {
		again := testOotleAccount(t, testOotleAddress) // new pointers, same account
		keyID := walletd.KeyID{}
		again.Account.OwnerKeyID = &keyID
		again.Account.IsDefault = i%2 == 0
		client.account = again
		if err := w.check(ctx); err != nil {
			t.Fatalf("check() error = %v", err)
		}
	}
	if logs := logBuf.String(); strings.Contains(logs, "now serves account") {
		t.Errorf("the same account was logged as a change:\n%s", logs)
	}
}
