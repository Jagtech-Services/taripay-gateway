package main

import (
	"context"
	"testing"
	"time"

	"github.com/Jagtech-Services/taripay-gateway/internal/config"
	"github.com/Jagtech-Services/taripay-gateway/internal/eventwatcher"
	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/ootle"
	"github.com/Jagtech-Services/taripay-gateway/internal/webhook"
)

// namingOotleClient is a fakeOotleClient that records the account name every
// GetAccount call asks for, and applies keep to what it lists as the real client
// does.
type namingOotleClient struct {
	fakeOotleClient
	names []string
}

func (c *namingOotleClient) GetAccount(ctx context.Context, name string) (ootle.Account, error) {
	c.names = append(c.names, name)
	return c.fakeOotleClient.GetAccount(ctx, name)
}

func (c *namingOotleClient) ListOutputs(ctx context.Context, resourceAddress, accountComponentAddress string, keep func(ootle.Output) bool) ([]ootle.Output, error) {
	listed, err := c.fakeOotleClient.ListOutputs(ctx, resourceAddress, accountComponentAddress, nil)
	if err != nil {
		return nil, err
	}
	var kept []ootle.Output
	for _, o := range listed {
		if keep == nil || keep(o) {
			kept = append(kept, o)
		}
	}
	return kept, nil
}

// The wallet and poller startOotle builds from the configuration
// (newOotleWalletFromConfig, newPoller): the daemon is asked for the configured
// account by name, a poll lists the configured resource in that account's
// component, only an output in that resource pays the invoice, and the watcher
// gets the list lag given.
func TestNewOotleWalletFromConfig_PollsTheConfiguredAccountAndResource(t *testing.T) {
	store, pool := newTestStore(t)
	watcher := eventwatcher.NewWatcher(store, webhook.NewStore(pool), nil, "", nil)
	ctx := context.Background()
	client := &namingOotleClient{fakeOotleClient: fakeOotleClient{account: ootle.Account{ComponentAddress: "component_ab", Address: testOotleAddress}}}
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
	paid := ootle.Output{ID: "out-configured", Value: 1000, Status: ootle.OutputStatusUnspent, OnChain: true, DestinationTag: []byte(inv.PaymentID), Auth: ootle.SpendAuthKey, Resource: cfg.OotleResourceAddress}
	other := paid
	other.ID, other.Resource = "out-other-resource", ootle.NativeTariResourceAddress
	client.outputs = []ootle.Output{other, paid}

	const listLag = 90 * time.Second
	poller := wallet.newPoller(watcher, listLag)
	if got := watcher.OotleListLag(); got != listLag {
		t.Errorf("Ootle list lag = %s, want %s", got, listLag)
	}
	if _, err := poller.Poll(ctx); err != nil {
		t.Fatalf("Poll() error = %v", err)
	}

	if len(client.names) == 0 {
		t.Error("the daemon was never asked for the account")
	}
	for _, name := range client.names {
		if name != cfg.OotleAccount {
			t.Errorf("the daemon was asked for account %q, want %q", name, cfg.OotleAccount)
		}
	}
	if client.listResource != cfg.OotleResourceAddress || client.listAccount != "component_ab" {
		t.Errorf("outputs listed in resource %q of %q, want %q of component_ab", client.listResource, client.listAccount, cfg.OotleResourceAddress)
	}
	got, err := store.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Errorf("invoice: status %q, received %d; want %q, 1000 (the output in another resource does not count)", got.Status, got.AmountReceivedUTari, invoice.StatusConfirmed)
	}
}
