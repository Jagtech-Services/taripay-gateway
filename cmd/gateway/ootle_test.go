package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/Jagtech-Services/taripay-gateway/internal/config"
	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/ootle"
)

// testOotleAddress is the address literal from tari-ootle
// crates/ootle_address/src/macros.rs.
const testOotleAddress = "otl_loc_1nsy5c5mfn7jgmg5nm3s3m4vr829tgpeehmymkme6k5wszde6wc7zcfwtyyxwn62tqefqyfyjangalt4zrygzwyf8c6c2jtfqyd8dk0gtwcv5x"

// testOtherOotleAddress is another localnet account's address (account key bytes
// 0x01-0x20, view key bytes 0x21-0x40).
const testOtherOotleAddress = "otl_loc_1qypqxpq9qcrsszg2pvxq6rs0zqg3yyc5z5tpwxqergd3c8g7ruszzg3rysjjvfeg9y4zktpd9chnqvfjxv6r2d3h8qun5weu85lr7sqhqhtcx"

// testOotleNetwork is the network testOotleAddress belongs to (its otl_loc_
// prefix), which these tests configure the wallet for.
const testOotleNetwork = "localnet"

type fakeOotleClient struct {
	account      ootle.Account
	accountErr   error
	accountCalls int
	outputs      []ootle.Output
	listResource string
	listAccount  string
}

func (f *fakeOotleClient) GetAccount(_ context.Context, _ string) (ootle.Account, error) {
	f.accountCalls++
	if f.accountErr != nil {
		return ootle.Account{}, f.accountErr
	}
	return f.account, nil
}

func (f *fakeOotleClient) ListOutputs(_ context.Context, resourceAddress, accountComponentAddress string, _ func(ootle.Output) bool) ([]ootle.Output, error) {
	f.listResource, f.listAccount = resourceAddress, accountComponentAddress
	return f.outputs, nil
}

func TestOotleWallet_InvoiceAddressCarriesThePaymentID(t *testing.T) {
	client := &fakeOotleClient{account: ootle.Account{ComponentAddress: "component_ab", Address: testOotleAddress}}
	w := newOotleWallet(client, testOotleNetwork, "merchant", ootle.NativeTariResourceAddress)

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

	if _, err := w.listOutputs(context.Background(), nil); err != nil {
		t.Fatalf("listOutputs() error = %v", err)
	}
	if client.listResource != ootle.NativeTariResourceAddress || client.listAccount != "component_ab" {
		t.Errorf("listOutputs asked for resource %q account %q", client.listResource, client.listAccount)
	}
}

func TestOotleWallet_RetriesTheAccountLookupAfterAFailure(t *testing.T) {
	client := &fakeOotleClient{accountErr: errors.New("connection refused")}
	w := newOotleWallet(client, testOotleNetwork, "", ootle.NativeTariResourceAddress)
	if _, err := w.invoiceAddress("pid"); err == nil {
		t.Fatal("invoiceAddress() succeeded with the wallet daemon down")
	}
	if _, err := w.listOutputs(context.Background(), nil); err == nil {
		t.Fatal("listOutputs() succeeded with the wallet daemon down")
	}

	client.accountErr = nil
	client.account = ootle.Account{ComponentAddress: "component_ab", Address: testOotleAddress}
	if _, err := w.invoiceAddress("pid"); err != nil {
		t.Errorf("invoiceAddress() after the daemon came back: %v", err)
	}

	// An address the wallet daemon returns that is not a valid Ootle address is
	// refused rather than handed to a customer.
	bad := newOotleWallet(&fakeOotleClient{account: ootle.Account{ComponentAddress: "component_ab", Address: "not-an-address"}}, testOotleNetwork, "", "")
	if _, err := bad.invoiceAddress("pid"); !errors.Is(err, ootle.ErrInvalidAddress) {
		t.Errorf("invalid account address: error = %v, want ErrInvalidAddress", err)
	}
}

// TestOotleWallet_RefusesAnAccountOnAnotherNetwork: a wallet daemon whose account
// address belongs to another network than the configured one never has an address
// handed out, the error names both networks, and the refused account is not kept,
// so the check runs again on every call rather than only at startup.
func TestOotleWallet_RefusesAnAccountOnAnotherNetwork(t *testing.T) {
	client := &fakeOotleClient{account: ootle.Account{ComponentAddress: "component_ab", Address: testOotleAddress}}
	w := newOotleWallet(client, "mainnet", "", ootle.NativeTariResourceAddress)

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
	if client.listAccount != "" {
		t.Errorf("listOutputs reached the wallet daemon for account %q on the wrong network", client.listAccount)
	}

	// A wallet built without a network refuses every account.
	none := newOotleWallet(&fakeOotleClient{account: ootle.Account{ComponentAddress: "component_ab", Address: testOotleAddress}}, "", "", "")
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
	before := newOotleWallet(&fakeOotleClient{account: ootle.Account{ComponentAddress: "component_ab", Address: testOotleAddress}}, testOotleNetwork, "", ootle.NativeTariResourceAddress)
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

	client := &fakeOotleClient{account: ootle.Account{ComponentAddress: "component_yy", Address: testOtherOotleAddress}}
	after := newOotleWallet(client, testOotleNetwork, "", ootle.NativeTariResourceAddress).withOpenInvoices(listOpen)
	_, err = after.account(ctx)
	if !errors.Is(err, errOotleAccountChanged) {
		t.Fatalf("account() error = %v, want errOotleAccountChanged", err)
	}
	for _, want := range []string{stray.ID.String(), "component_yy", issued, "TARIPAY_OOTLE_ACCOUNT", "held open"} {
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
	if client.listAccount != "" {
		t.Errorf("outputs of account %q were listed", client.listAccount)
	}
	if client.accountCalls != 3 {
		t.Errorf("GetAccount calls = %d, want 3: a refused account must not be kept", client.accountCalls)
	}

	// An open invoice whose address cannot be read is not shown to be this
	// account's either.
	stray.Address = "not-an-address"
	if _, err := newOotleWallet(&fakeOotleClient{account: ootle.Account{ComponentAddress: "component_ab", Address: testOotleAddress}}, testOotleNetwork, "", "").withOpenInvoices(listOpen).account(ctx); !errors.Is(err, errOotleAccountChanged) {
		t.Errorf("unreadable invoice address: error = %v, want errOotleAccountChanged", err)
	}
	stray.Address = issued

	// The open invoices cannot be read: no account is accepted.
	listErr = errors.New("database down")
	if _, err := newOotleWallet(&fakeOotleClient{account: ootle.Account{ComponentAddress: "component_ab", Address: testOotleAddress}}, testOotleNetwork, "", "").withOpenInvoices(listOpen).account(ctx); err == nil {
		t.Error("account() with the open invoices unreadable: error = nil")
	}
	listErr = nil

	// The daemon serves the account the invoices were issued for.
	same := newOotleWallet(&fakeOotleClient{account: ootle.Account{ComponentAddress: "component_ab", Address: testOotleAddress}}, testOotleNetwork, "", "").withOpenInvoices(listOpen)
	if _, err := same.account(ctx); err != nil {
		t.Errorf("account() for the invoices' own account: error = %v", err)
	}
}

// TestPostInvoice_OotleWalletOnWrongNetworkIs502: an invoice on a wallet on the
// wrong network is not created; the store sees 502 and the log names both networks.
func TestPostInvoice_OotleWalletOnWrongNetworkIs502(t *testing.T) {
	wallet := newOotleWallet(&fakeOotleClient{account: ootle.Account{ComponentAddress: "component_ab", Address: testOotleAddress}}, "mainnet", "", ootle.NativeTariResourceAddress)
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
	wallet := newOotleWallet(&fakeOotleClient{account: ootle.Account{ComponentAddress: "component_ab", Address: testOotleAddress}}, testOotleNetwork, "", ootle.NativeTariResourceAddress)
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
	client := &fakeOotleClient{account: ootle.Account{ComponentAddress: "component_ab", Address: testOotleAddress}}
	var open []*invoice.Invoice
	w := newOotleWallet(client, testOotleNetwork, "merchant", ootle.NativeTariResourceAddress).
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
	client.account = ootle.Account{ComponentAddress: "component_cd", Address: testOtherOotleAddress}
	if err := w.check(ctx); !errors.Is(err, errOotleAccountChanged) {
		t.Errorf("check() after the wallet daemon's account changed: error = %v, want errOotleAccountChanged", err)
	}
	if !strings.Contains(logBuf.String(), "component_cd") {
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
	if _, err := w.listOutputs(ctx, nil); err != nil || client.listAccount != "component_cd" {
		t.Errorf("listOutputs() = %v, listed account %q; want component_cd", err, client.listAccount)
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
	account := ootle.Account{ComponentAddress: "component_ab", Address: testOotleAddress}
	issued, err := newOotleWallet(&fakeOotleClient{account: account}, testOotleNetwork, "", testOldOotleResource).invoiceAddress("0d8f7a0e-6f0b-4c53-9d0e-2f1f5f7f1a11")
	if err != nil {
		t.Fatalf("invoiceAddress() error = %v", err)
	}
	stray := &invoice.Invoice{ID: uuid.New(), Chain: invoice.ChainOotle, Address: issued, OotleResource: testOldOotleResource}
	listOpen := func(context.Context) ([]*invoice.Invoice, error) { return []*invoice.Invoice{stray}, nil }

	client := &fakeOotleClient{account: account}
	after := newOotleWallet(client, testOotleNetwork, "", ootle.NativeTariResourceAddress).withOpenInvoices(listOpen)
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
	if client.listResource != "" {
		t.Errorf("outputs in resource %q were listed", client.listResource)
	}

	// The same resource, recorded in another spelling the daemon accepts (by a
	// release that kept the setting as it was written; config.Load now rewrites it
	// into the daemon's form): not another resource.
	bare := strings.TrimPrefix(ootle.NativeTariResourceAddress, "resource_")
	for _, resource := range []string{ootle.NativeTariResourceAddress, "", bare, strings.ToUpper(bare), "resource_" + strings.ToUpper(bare)} {
		stray.OotleResource = resource
		if _, err := newOotleWallet(&fakeOotleClient{account: account}, testOotleNetwork, "", ootle.NativeTariResourceAddress).withOpenInvoices(listOpen).account(ctx); err != nil {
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
	account := ootle.Account{ComponentAddress: "component_ab", Address: testOotleAddress}
	issued, err := newOotleWallet(&fakeOotleClient{account: account}, testOotleNetwork, "", testOldOotleResource).invoiceAddress("0d8f7a0e-6f0b-4c53-9d0e-2f1f5f7f1a11")
	if err != nil {
		t.Fatalf("invoiceAddress() error = %v", err)
	}
	inv := &invoice.Invoice{ID: uuid.New(), Chain: invoice.ChainOotle, Address: issued, OotleResource: testOldOotleResource}
	listOpen := func(context.Context) ([]*invoice.Invoice, error) { return []*invoice.Invoice{inv}, nil }

	_, resourceErr := newOotleWallet(&fakeOotleClient{account: account}, testOotleNetwork, "", ootle.NativeTariResourceAddress).withOpenInvoices(listOpen).account(ctx)
	if !errors.Is(resourceErr, errOotleResourceChanged) {
		t.Fatalf("resource changed: account() error = %v, want errOotleResourceChanged", resourceErr)
	}
	other := ootle.Account{ComponentAddress: "component_yy", Address: testOtherOotleAddress}
	_, accountErr := newOotleWallet(&fakeOotleClient{account: other}, testOotleNetwork, "", testOldOotleResource).withOpenInvoices(listOpen).account(ctx)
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
	client := &fakeOotleClient{account: ootle.Account{ComponentAddress: "component_ab", Address: testOotleAddress}}
	w := newOotleWallet(client, testOotleNetwork, "", ootle.NativeTariResourceAddress)
	ctx := context.Background()
	if _, err := w.account(ctx); err != nil {
		t.Fatalf("account() error = %v", err)
	}
	client.account = ootle.Account{ComponentAddress: "component_yy", Address: testOtherOotleAddress}
	if err := w.check(ctx); err != nil {
		t.Fatalf("check() error = %v", err)
	}
	if logs := logBuf.String(); !strings.Contains(logs, "gateway: WARNING: the Ootle wallet daemon now serves account component_yy") {
		t.Errorf("the account change was not logged as a WARNING:\n%s", logs)
	}
}
