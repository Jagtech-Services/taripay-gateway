package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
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
	// openInvoices lists the invoices that are still open (invoice.Store's
	// ListNonTerminal); nil skips the check it feeds (see account).
	openInvoices func(ctx context.Context) ([]*invoice.Invoice, error)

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

// withOpenInvoices makes the account lookup check the open Ootle invoices listed by
// list (see account).
func (o *ootleWallet) withOpenInvoices(list func(ctx context.Context) ([]*invoice.Invoice, error)) *ootleWallet {
	o.openInvoices = list
	return o
}

// errOotleAccountChanged is wrapped by the error account returns when open Ootle
// invoices were issued for another account than the one the daemon serves.
var errOotleAccountChanged = errors.New("ootle: the wallet daemon serves a different account from the one open Ootle invoices were issued for")

// account returns the receiving account, asking the wallet daemon if it has not
// answered successfully before. An account whose address is on another network
// than the configured one is refused (an error wrapping config.ErrWrongNetwork)
// and not kept, so every later call asks again and fails the same way until the
// wallet daemon is fixed.
//
// So is an account that open Ootle invoices were not issued for (an error wrapping
// errOotleAccountChanged): TARIPAY_OOTLE_ACCOUNT changed, or the daemon was
// recreated with another default account, while the gateway was down. Payments to
// those invoices go to an account this gateway would not be polling, so polls must
// not count: the invoices are held open rather than expired as unpaid, no Ootle
// invoice is issued, every poll logs this error and GET /health reports Ootle down,
// until the daemon serves that account again or those invoices are cancelled. (A
// change while the gateway runs is caught by check.)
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
	if err := o.checkOpenInvoices(ctx, acct, address); err != nil {
		return ootle.Account{}, err
	}
	o.cached, o.address = &acct, address
	return acct, nil
}

// checkOpenInvoices fails if an open Ootle invoice's address is not an address of
// the account acct (at address). An address that does not parse counts as another
// account's: nothing shows it is this one's.
func (o *ootleWallet) checkOpenInvoices(ctx context.Context, acct ootle.Account, address ootle.Address) error {
	if o.openInvoices == nil {
		return nil
	}
	open, err := o.openInvoices(ctx)
	if err != nil {
		return fmt.Errorf("ootle: list open invoices to check the wallet daemon's account against: %w", err)
	}
	var stray []*invoice.Invoice
	for _, inv := range open {
		if inv.Chain != invoice.ChainOotle {
			continue
		}
		if invAddress, err := ootle.ParseAddress(inv.Address); err != nil || !invAddress.SameAccount(address) {
			stray = append(stray, inv)
		}
	}
	if len(stray) == 0 {
		return nil
	}
	const listed = 5
	ids := make([]string, 0, listed)
	for _, inv := range stray[:min(len(stray), listed)] {
		ids = append(ids, inv.ID.String())
	}
	more := ""
	if len(stray) > listed {
		more = fmt.Sprintf(" and %d more", len(stray)-listed)
	}
	return fmt.Errorf("%w: it serves account %s (address %s), but %d open Ootle invoice(s) were issued for another account (%s%s; invoice %s pays to %s); payments to them would go to an account this gateway does not watch, so they are held open, not expired, and no Ootle invoices are issued until the daemon serves that account again (check TARIPAY_OOTLE_ACCOUNT and the daemon's default account) or those invoices are cancelled",
		errOotleAccountChanged, acct.ComponentAddress, acct.Address, len(stray), strings.Join(ids, ", "), more, stray[0].ID, stray[0].Address)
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
// cfg.Network is an error, which stops the gateway. A daemon that is not up yet, or
// that serves another account than the one open Ootle invoices were issued for, is
// logged, and Ootle invoices are then held open and not issued until it is put
// right (ootleWallet.account); layer-1 invoices carry on. It then polls the daemon
// for payments every pollInterval until ctx ends, allowing listLag for the daemon
// to list an output (main passes eventwatcher.DefaultOotleListLag), lets store
// issue Ootle invoices only while polls are completing, and returns the check GET
// /health reports as ootle_connected.
func startOotle(ctx context.Context, client ootleWalletClient, cfg *config.Config, pollInterval, listLag time.Duration, store *invoice.Store, watcher *eventwatcher.Watcher) (ootleHealthFunc, error) {
	wallet := newOotleWallet(client, cfg.Network, cfg.OotleAccount, cfg.OotleResourceAddress).withOpenInvoices(store.ListNonTerminal)
	checkCtx, cancel := context.WithTimeout(ctx, ootleCallTimeout)
	acct, err := wallet.account(checkCtx)
	cancel()
	switch {
	case errors.Is(err, config.ErrWrongNetwork):
		return nil, err
	case errors.Is(err, errOotleAccountChanged):
		log.Printf("gateway: WARNING: %v", err)
	case err != nil:
		log.Printf("gateway: WARNING: ootle wallet daemon not reachable yet, ootle invoices will fail until it is: %v", err)
	default:
		log.Printf("gateway: ootle invoices enabled: network %s, account %s, address %s, resource %s", cfg.Network, acct.ComponentAddress, acct.Address, cfg.OotleResourceAddress)
	}

	poller := watcher.WithOotleListLag(listLag).NewOotlePoller(wallet.pollOutputs)
	go runOotlePollLoop(ctx, poller.Poll, pollInterval)
	health := ootlePollHealth(watcher, pollInterval, time.Now)
	store.WithChainResolver(invoice.ChainOotle, guardOotleResolver(health, wallet.invoiceAddress))
	return health, nil
}
