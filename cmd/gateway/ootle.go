package main

import (
	"context"
	"fmt"
	"sync"
	"time"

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
	client          ootleWalletClient
	accountName     string
	resourceAddress string

	mu      sync.Mutex
	cached  *ootle.Account
	address ootle.Address
}

func newOotleWallet(client ootleWalletClient, accountName, resourceAddress string) *ootleWallet {
	return &ootleWallet{client: client, accountName: accountName, resourceAddress: resourceAddress}
}

// account returns the receiving account, asking the wallet daemon if it has not
// answered successfully before.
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
	o.cached, o.address = &acct, address
	return acct, nil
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
