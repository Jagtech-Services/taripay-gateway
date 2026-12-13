package main

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/walletd"

	"github.com/Jagtech-Services/taripay-gateway/internal/config"
	"github.com/Jagtech-Services/taripay-gateway/internal/eventwatcher"
	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/webhook"
)

// testSpendKey is the one-time spend key of the output in go-tari-grpc-lib's golden
// stealth_utxos.list answer: what an output only its key holder can spend carries.
var testSpendKey = [32]byte{
	0x26, 0xc6, 0xca, 0x8d, 0x55, 0x3e, 0xbf, 0x56, 0x33, 0xca, 0xd2, 0xf5, 0xbe, 0xcd, 0x60, 0x8a,
	0xcb, 0x99, 0xbf, 0xad, 0xe1, 0x00, 0x52, 0x54, 0xaa, 0x59, 0xbc, 0x4f, 0xc3, 0x72, 0x98, 0x5a,
}

// testOotleOutput is a payment to an invoice as the wallet daemon lists it: an
// output in resource, Unspent and on chain, that only the merchant's key can
// spend, carrying paymentID as its destination tag. The output a test calls label
// has the ID sha256(label).
func testOotleOutput(t testing.TB, label string, value uint64, paymentID string, resource ootle.ResourceAddress) walletd.UTXO {
	t.Helper()
	memo, err := ootle.NewDestinationTagMemo([]byte(paymentID), nil)
	if err != nil {
		t.Fatalf("memo for %q: %v", paymentID, err)
	}
	return walletd.UTXO{
		Address:   walletd.UTXOAddress{ResourceAddress: resource, ID: walletd.UTXOID(sha256.Sum256([]byte(label)))},
		Value:     ootle.AmountFromUint64(value),
		Status:    walletd.OutputUnspent,
		Memo:      &memo,
		Auth:      ootle.SpendAuthorization{Kind: ootle.SpendAuthKey, SpendKey: testSpendKey},
		IsOnChain: true,
	}
}

// The wallet and poller startOotle builds from the configuration
// (newOotleWalletFromConfig, newPoller): the daemon is asked for the configured
// account by name, a poll lists the configured resource in that account's
// component, in every status, only an output in that resource pays the invoice,
// and the watcher gets the list lag given.
func TestNewOotleWalletFromConfig_PollsTheConfiguredAccountAndResource(t *testing.T) {
	store, pool := newTestStore(t)
	watcher := eventwatcher.NewWatcher(store, webhook.NewStore(pool), nil, "", nil)
	ctx := context.Background()
	client := &fakeOotleClient{account: testOotleAccount(t, testOotleAddress)}
	cfg := &config.Config{Network: testOotleNetwork, OotleAccount: "payments", OotleResourceAddress: testOldOotleResource}

	wallet, err := newOotleWalletFromConfig(cfg, client, store)
	if err != nil {
		t.Fatalf("newOotleWalletFromConfig() error = %v", err)
	}
	store.WithChainResolver(invoice.ChainOotle, wallet.invoiceAddress).WithOotleResource(cfg.OotleResourceAddress)
	inv, _, err := store.CreateOrGetOn(ctx, invoice.ChainOotle, "order-from-config", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	paid := testOotleOutput(t, "out-configured", 1000, inv.PaymentID, mustOotleResource(cfg.OotleResourceAddress))
	other := testOotleOutput(t, "out-other-resource", 1000, inv.PaymentID, testNativeTari)
	client.outputs = []walletd.UTXO{other, paid}

	const listLag = 90 * time.Second
	poller := wallet.newPoller(watcher, listLag)
	if got := watcher.OotleListLag(); got != listLag {
		t.Errorf("Ootle list lag = %s, want %s", got, listLag)
	}
	if _, err := poller.Poll(ctx); err != nil {
		t.Fatalf("Poll() error = %v", err)
	}

	if len(client.asked) == 0 {
		t.Error("the daemon was never asked for the account")
	}
	for _, asked := range client.asked {
		if asked != walletd.AccountByName(cfg.OotleAccount) {
			t.Errorf("the daemon was asked for account %+v, want the one named %q", asked, cfg.OotleAccount)
		}
	}
	if req := client.listReq; req == nil || req.ResourceAddress.String() != cfg.OotleResourceAddress || client.listedAccount() != componentOf(t, testOotleAddress) || req.FilterByStatus != nil {
		t.Errorf("outputs listed for %+v, want resource %s of %s in every status", req, cfg.OotleResourceAddress, componentOf(t, testOotleAddress))
	}
	got, err := store.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Errorf("invoice: status %q, received %d; want %q, 1000 (the output in another resource does not count)", got.Status, got.AmountReceivedUTari, invoice.StatusConfirmed)
	}
}

// An account setting that is a component address names that component, as the
// daemon reads a bare string; an empty one means the daemon's default account.
func TestNewOotleWallet_AccountSetting(t *testing.T) {
	component := componentOf(t, testOotleAddress)
	for _, tc := range []struct {
		setting string
		want    walletd.ComponentAddressOrName
	}{
		{"", walletd.ComponentAddressOrName{}},
		{"payments", walletd.AccountByName("payments")},
		{component, walletd.AccountByAddress(testOotleAccount(t, testOotleAddress).Account.ComponentAddress)},
	} {
		client := &fakeOotleClient{account: testOotleAccount(t, testOotleAddress)}
		w := newOotleWallet(client, testOotleNetwork, tc.setting, testNativeTari)
		if _, err := w.account(context.Background()); err != nil {
			t.Fatalf("setting %q: account() error = %v", tc.setting, err)
		}
		if len(client.asked) != 1 || client.asked[0] != tc.want {
			t.Errorf("setting %q: asked for %+v, want %+v", tc.setting, client.asked, tc.want)
		}
	}
}
