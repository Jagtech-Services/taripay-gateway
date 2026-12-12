package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/Jagtech-Services/taripay-gateway/internal/config"
	"github.com/Jagtech-Services/taripay-gateway/internal/eventwatcher"
	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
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

// check runs before every poll (pollOutputs): the wallet daemon must answer, and
// the account it serves under the configured name must still be the one invoices
// were issued for. A different account there means payments to existing invoices
// go to a wallet this gateway is no longer watching, so the poll must not count.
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

// listOutputs returns everything the account has received in the configured
// resource.
func (o *ootleWallet) listOutputs(ctx context.Context) ([]ootle.Output, error) {
	acct, err := o.account(ctx)
	if err != nil {
		return nil, err
	}
	return o.client.ListOutputs(ctx, o.resourceAddress, acct.ComponentAddress)
}

// pollOutputs is the eventwatcher.ListOotleOutputsFunc the poller runs: check, then
// listOutputs. A failed check is a failed list, so the poll does not count as a
// look at the wallet (the expiry sweep holds Ootle invoices, GET /health and
// invoice creation see the poller go stale) and the poller knows the daemon did
// not answer.
func (o *ootleWallet) pollOutputs(ctx context.Context) ([]ootle.Output, error) {
	if err := o.check(ctx); err != nil {
		return nil, fmt.Errorf("ootle wallet daemon check: %w", err)
	}
	return o.listOutputs(ctx)
}

// guardOotleResolver is the invoice.ResolveAddressFunc for Ootle invoices: it hands
// out an address only while health (ootlePollHealth) reports a recent complete
// poll, so no customer is given an address the gateway could not see paid.
func guardOotleResolver(health ootleHealthFunc, resolve invoice.ResolveAddressFunc) invoice.ResolveAddressFunc {
	return func(paymentID string) (string, error) {
		if err := health(context.Background()); err != nil {
			return "", err
		}
		return resolve(paymentID)
	}
}

// startOotle turns Ootle (layer 2) invoices on, against the wallet daemon client
// talks to. It looks the receiving account up once, so the log says which account
// and address payments go to; a daemon whose account is on another network than
// cfg.Network is an error, which stops the gateway. A daemon that is not up yet is
// only logged. It then polls the daemon for payments every pollInterval until ctx
// ends, allowing eventwatcher.DefaultOotleListLag for the daemon to list an output,
// lets store issue Ootle invoices only while polls are completing, and returns the
// check GET /health reports as ootle_connected.
func startOotle(ctx context.Context, client ootleWalletClient, cfg *config.Config, pollInterval time.Duration, store *invoice.Store, watcher *eventwatcher.Watcher) (ootleHealthFunc, error) {
	wallet := newOotleWallet(client, cfg.Network, cfg.OotleAccount, cfg.OotleResourceAddress)
	checkCtx, cancel := context.WithTimeout(ctx, ootleCallTimeout)
	acct, err := wallet.account(checkCtx)
	cancel()
	switch {
	case errors.Is(err, config.ErrWrongNetwork):
		return nil, err
	case err != nil:
		log.Printf("gateway: WARNING: ootle wallet daemon not reachable yet, ootle invoices will fail until it is: %v", err)
	default:
		log.Printf("gateway: ootle invoices enabled: network %s, account %s, address %s, resource %s", cfg.Network, acct.ComponentAddress, acct.Address, cfg.OotleResourceAddress)
	}

	poller := watcher.WithOotleListLag(eventwatcher.DefaultOotleListLag).NewOotlePoller(wallet.pollOutputs)
	go runOotlePollLoop(ctx, poller.Poll, pollInterval)
	health := ootlePollHealth(watcher, pollInterval, time.Now)
	store.WithChainResolver(invoice.ChainOotle, guardOotleResolver(health, wallet.invoiceAddress))
	return health, nil
}
