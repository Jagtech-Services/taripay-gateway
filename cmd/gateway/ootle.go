package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/Jagtech-Services/taripay-gateway/internal/config"
	"github.com/Jagtech-Services/taripay-gateway/internal/ootle"
)

// ootleCallTimeout bounds one request to the Ootle wallet daemon made while
// creating an invoice. Listing outputs during a poll gets twice as long.
const ootleCallTimeout = 30 * time.Second

// ootleWalletClient is the part of ootle.Client the gateway uses.
type ootleWalletClient interface {
	GetAccount(ctx context.Context, name string) (ootle.Account, error)
	ListOutputs(ctx context.Context, resourceAddress, accountComponentAddress string) ([]ootle.Output, error)
}

// ootleWallet binds the Ootle wallet daemon client to the configured account and
// resource. The account (its address and component) is looked up from the wallet
// on first use and then kept, so the gateway starts even if the wallet daemon is
// not up yet and never needs the merchant's address written into its config.
type ootleWallet struct {
	client ootleWalletClient
	// network is the configured Tari network (config.Config.Network); the
	// account's address must belong to it.
	network         string
	accountName     string
	resourceAddress string

	mu      sync.Mutex
	cached  *ootle.Account
	address ootle.Address
}

// newOotleWallet binds client to the account and resource. network is the Tari
// network the account must be on; an empty network matches no account, so a wallet
// built without one never hands out an address.
func newOotleWallet(client ootleWalletClient, network, accountName, resourceAddress string) *ootleWallet {
	return &ootleWallet{client: client, network: network, accountName: accountName, resourceAddress: resourceAddress}
}

// account returns the receiving account, asking the wallet daemon if it has not
// answered successfully before. An account whose address is on another network
// than the configured one is refused (an error wrapping config.ErrWrongNetwork)
// and not kept, so every later call asks again and fails the same way until the
// wallet daemon is fixed.
func (o *ootleWallet) account(ctx context.Context) (ootle.Account, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.cached != nil {
		return *o.cached, nil
	}
	acct, err := o.client.GetAccount(ctx, o.accountName)
	if err != nil {
		return ootle.Account{}, err
	}
	address, err := ootle.ParseAddress(acct.Address)
	if err != nil {
		return ootle.Account{}, fmt.Errorf("ootle: wallet daemon returned account address %q: %w", acct.Address, err)
	}
	if err := config.CheckNetwork("Ootle wallet daemon's account", address.Network(), o.network); err != nil {
		return ootle.Account{}, fmt.Errorf("ootle: %w", err)
	}
	o.cached, o.address = &acct, address
	return acct, nil
}

// check is the health probe for the Ootle wallet daemon: it must answer, and the
// account it serves under the configured name must still be the one invoices were
// issued for. A different account there means payments to existing invoices go to
// a wallet this gateway is no longer watching.
func (o *ootleWallet) check(ctx context.Context) error {
	acct, err := o.client.GetAccount(ctx, o.accountName)
	if err != nil {
		return err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.cached != nil && o.cached.ComponentAddress != acct.ComponentAddress {
		return fmt.Errorf("ootle: wallet daemon now serves account %s, but this gateway started with %s", acct.ComponentAddress, o.cached.ComponentAddress)
	}
	return nil
}

// invoiceAddress is the invoice.ResolveAddressFunc for Ootle invoices: the
// account's address with the invoice's payment ID as its destination tag.
func (o *ootleWallet) invoiceAddress(paymentID string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), ootleCallTimeout)
	defer cancel()
	if _, err := o.account(ctx); err != nil {
		return "", err
	}
	o.mu.Lock()
	base := o.address
	o.mu.Unlock()
	tagged, err := base.WithDestinationTag([]byte(paymentID))
	if err != nil {
		return "", err
	}
	return tagged.String(), nil
}

// listOutputs is the eventwatcher.ListOotleOutputsFunc: everything the account has
// received in the configured resource.
func (o *ootleWallet) listOutputs(ctx context.Context) ([]ootle.Output, error) {
	acct, err := o.account(ctx)
	if err != nil {
		return nil, err
	}
	return o.client.ListOutputs(ctx, o.resourceAddress, acct.ComponentAddress)
}
