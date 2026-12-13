package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"sync/atomic"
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
	ListOutputs(ctx context.Context, resourceAddress, accountComponentAddress string, keep func(ootle.Output) bool) ([]ootle.Output, error)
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

// newOotleClient builds the client for the Ootle wallet daemon at
// cfg.OotleWalletdURL, sending cfg.OotleWalletdAPIKey as its key (with none, the
// client asks the daemon for a token before each call). main builds the gateway's
// client with it, so that a test can build the same client from a configuration
// and point it at a stand-in daemon. ootle.NewClient accepts any URL (config.Load
// has checked it), so the error is always nil.
func newOotleClient(cfg *config.Config) (*ootle.Client, error) {
	return ootle.NewClient(cfg.OotleWalletdURL, cfg.OotleWalletdAPIKey), nil
}

// newOotleWalletFromConfig binds client to the account and resource cfg configures,
// on cfg's network (newOotleWallet), and checks the account against the open
// invoices store lists (withOpenInvoices). startOotle builds the gateway's Ootle
// wallet with it, so that a test can build the same wallet from a configuration.
// newOotleWallet takes the resource as config.Load wrote it (checked, and in the
// form the daemon lists resources in), so the error is always nil.
func newOotleWalletFromConfig(cfg *config.Config, client ootleWalletClient, store *invoice.Store) (*ootleWallet, error) {
	return newOotleWallet(client, cfg.Network, cfg.OotleAccount, cfg.OotleResourceAddress).withOpenInvoices(store.ListNonTerminal), nil
}

// newPoller builds the poller startOotle runs: it records the outputs the wallet
// lists (pollOutputs) against watcher's invoices and counts only those in the
// wallet's resource. It sets watcher's list lag to listLag
// (eventwatcher.Watcher.WithOotleListLag).
func (o *ootleWallet) newPoller(watcher *eventwatcher.Watcher, listLag time.Duration) *eventwatcher.OotlePoller {
	return watcher.WithOotleListLag(listLag).NewOotlePoller(o.pollOutputs).WithResource(o.resourceAddress)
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

// errOotleResourceChanged is wrapped by the error account returns when open Ootle
// invoices were issued in another resource than the configured one.
var errOotleResourceChanged = errors.New("ootle: open Ootle invoices were issued in a different resource from the configured one")

// account returns the receiving account, asking the wallet daemon if it has not
// answered successfully before. An account whose address is on another network
// than the configured one is refused (an error wrapping config.ErrWrongNetwork)
// and not kept, so every later call asks again and fails the same way until the
// wallet daemon is fixed.
//
// So is an account that open Ootle invoices were not issued for (an error wrapping
// errOotleAccountChanged): TARIPAY_OOTLE_ACCOUNT changed, or the daemon was
// recreated with another default account. Payments to those invoices go to an
// account this gateway would not be polling, so polls must not count: the invoices
// are held open rather than expired as unpaid, no Ootle invoice is issued, every
// poll logs this error and GET /health reports Ootle down, until the daemon serves
// that account again or those invoices are closed (the error asks for the former,
// and warns against cancelling them: ootleHeldCancelCaveat). The same holds when open Ootle
// invoices were issued in another resource than the configured one (an error
// wrapping errOotleResourceChanged: TARIPAY_OOTLE_RESOURCE_ADDRESS changed while
// the gateway was down), since polls list the configured resource only. check
// repeats these checks before every poll, so a change while the gateway runs is
// treated the same way.
func (o *ootleWallet) account(ctx context.Context) (ootle.Account, error) {
	acct, _, err := o.lookup(ctx)
	return acct, err
}

// lookup is account, also returning the account's parsed address.
func (o *ootleWallet) lookup(ctx context.Context) (ootle.Account, ootle.Address, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.cached != nil {
		return *o.cached, o.address, nil
	}
	acct, err := o.client.GetAccount(ctx, o.accountName)
	if err != nil {
		return ootle.Account{}, ootle.Address{}, err
	}
	return o.validate(ctx, acct)
}

// validate checks the account acct the daemon serves (see account) and keeps it
// for account and lookup to return; an account it refuses replaces whatever was
// kept, so nothing is kept. o.mu must be held.
func (o *ootleWallet) validate(ctx context.Context, acct ootle.Account) (ootle.Account, ootle.Address, error) {
	o.cached, o.address = nil, ootle.Address{}
	address, err := ootle.ParseAddress(acct.Address)
	if err != nil {
		return ootle.Account{}, ootle.Address{}, fmt.Errorf("ootle: wallet daemon returned account address %q: %w", acct.Address, err)
	}
	if err := config.CheckNetwork("Ootle wallet daemon's account", address.Network(), o.network); err != nil {
		return ootle.Account{}, ootle.Address{}, fmt.Errorf("ootle: %w", err)
	}
	if err := o.checkOpenInvoices(ctx, acct, address); err != nil {
		return ootle.Account{}, ootle.Address{}, err
	}
	o.cached, o.address = &acct, address
	return acct, address, nil
}

// checkOpenInvoices fails if an open Ootle invoice's address is not an address of
// the account acct (at address), wrapping errOotleAccountChanged, or if it was
// issued in another resource than the configured one, wrapping
// errOotleResourceChanged: polls list the configured resource only, so payments to
// it would never be seen. An address that does not parse counts as another
// account's (nothing shows it is this one's); an invoice whose resource was not
// recorded (from before migration 0010) is taken to be in the configured one.
// Resources are compared as resources (ootle.SameResource): an invoice issued
// while the setting spelled the resource another way (without the "resource_"
// prefix, or in upper-case hex, which config.Load now rewrites) is in the same
// one.
func (o *ootleWallet) checkOpenInvoices(ctx context.Context, acct ootle.Account, address ootle.Address) error {
	if o.openInvoices == nil {
		return nil
	}
	open, err := o.openInvoices(ctx)
	if err != nil {
		return fmt.Errorf("ootle: list open invoices to check the wallet daemon's account against: %w", err)
	}
	var stray, otherResource []*invoice.Invoice
	for _, inv := range open {
		if inv.Chain != invoice.ChainOotle {
			continue
		}
		if invAddress, err := ootle.ParseAddress(inv.Address); err != nil || !invAddress.SameAccount(address) {
			stray = append(stray, inv)
		} else if inv.OotleResource != "" && !ootle.SameResource(inv.OotleResource, o.resourceAddress) {
			otherResource = append(otherResource, inv)
		}
	}
	if len(otherResource) > 0 && len(stray) == 0 {
		return fmt.Errorf("%w: Ootle invoices are paid in resource %s (TARIPAY_OOTLE_RESOURCE_ADDRESS), but %d open Ootle invoice(s) were issued in another resource (%s; invoice %s is paid in %s); polls only list the configured resource, so payments to them would never be seen: they are held open, not expired, and no Ootle invoices are issued until TARIPAY_OOTLE_RESOURCE_ADDRESS is set back to %s, when their payments are found and the invoices decided as usual. They never close by themselves while it is not. %s",
			errOotleResourceChanged, o.resourceAddress, len(otherResource), invoiceIDs(otherResource), otherResource[0].ID, otherResource[0].OotleResource, otherResource[0].OotleResource,
			ootleHeldCancelCaveat("in resource "+otherResource[0].OotleResource))
	}
	if len(stray) == 0 {
		return nil
	}
	return fmt.Errorf("%w: it serves account %s (address %s), but %d open Ootle invoice(s) were issued for another account (%s; invoice %s pays to %s); payments to them would go to an account this gateway does not watch, so they are held open, not expired, and no Ootle invoices are issued until the daemon serves that account again (check TARIPAY_OOTLE_ACCOUNT and the daemon's default account), when their payments are found and the invoices decided as usual. %s",
		errOotleAccountChanged, acct.ComponentAddress, acct.Address, len(stray), invoiceIDs(stray), stray[0].ID, stray[0].Address,
		ootleHeldCancelCaveat("of the account the invoice pays to (its address)"))
}

// ootleHeldCancelCaveat ends each message about Ootle invoices nothing can check
// (ootleOffError, and the account and resource refusals above). Cancelling them
// clears the error too, but nothing can see their payments meanwhile, so the cancel
// always succeeds, even for a customer who has already paid; the store, reading a
// cancelled invoice with nothing received, may then bill the order again. So
// restoring the setting is the remedy, and the operator is told what cancelling
// costs and what to check first. where says which outputs to look through.
func ootleHeldCancelCaveat(where string) string {
	return "Do not cancel them to clear this: until they can be checked again a cancel succeeds even if the customer has already paid, the store then sees a cancelled invoice with nothing received and may bill the order again, and the payment is only reported, as payment.late, once the invoices can be checked again. Cancel one (POST /invoice/{id}/cancel) only if the setting cannot be restored, and only after checking the Ootle wallet's outputs " + where + " for one carrying the invoice's payment ID"
}

// invoiceIDs lists the first few invoices' IDs for a log line, and how many more
// there are.
func invoiceIDs(invoices []*invoice.Invoice) string {
	const listed = 5
	ids := make([]string, 0, listed)
	for _, inv := range invoices[:min(len(invoices), listed)] {
		ids = append(ids, inv.ID.String())
	}
	s := strings.Join(ids, ", ")
	if len(invoices) > listed {
		s += fmt.Sprintf(" and %d more", len(invoices)-listed)
	}
	return s
}

// errOotleNotInUse is what the health check ootleOff returns once no Ootle invoice
// is open: GET /health then leaves ootle_connected out, as on a gateway that never
// had Ootle invoices.
var errOotleNotInUse = errors.New("ootle: not configured, and no Ootle invoice is open")

// ootleOff is what the gateway does about Ootle when it is not configured
// (TARIPAY_OOTLE_WALLETD_URL is not set). No Ootle invoice can be issued then, but
// some may still be open from a run that had it on (the setting dropped in a
// redeploy). Nothing checks their payments, so the expiry sweep holds them past
// their deadline rather than expiring them unchecked (a customer who paid on time
// would otherwise be reported late once Ootle is back; eventwatcher's
// heldForWallet). The operator is told: a startup WARNING naming them, and GET
// /health fails (ootle_connected false) until they are closed, which normally means
// Ootle is configured again and their payments are found. The message asks for
// that, and warns against cancelling them instead (ootleHeldCancelCaveat). listOpen
// lists the open invoices (invoice.Store's ListNonTerminal). It returns that health
// check, or nil when no Ootle invoice is open: none can be opened while Ootle is off.
func ootleOff(ctx context.Context, listOpen func(ctx context.Context) ([]*invoice.Invoice, error)) ootleHealthFunc {
	const disabled = "ootle invoices disabled (TARIPAY_OOTLE_WALLETD_URL is not set)"
	open, err := openOotleInvoices(ctx, listOpen)
	switch {
	case err != nil:
		log.Printf("gateway: WARNING: %s, and the open invoices could not be listed to check for Ootle ones (GET /health checks again): %v", disabled, err)
	case len(open) == 0:
		log.Printf("gateway: %s", disabled)
		return nil
	default:
		log.Printf("gateway: WARNING: %v", ootleOffError(open))
	}
	var closed atomic.Bool
	return func(ctx context.Context) error {
		if closed.Load() {
			return errOotleNotInUse
		}
		ctx, cancel := context.WithTimeout(ctx, healthCheckTimeout)
		defer cancel()
		open, err := openOotleInvoices(ctx, listOpen)
		switch {
		case err != nil:
			return &eventwatcher.HealthError{Kind: "off, open invoices unreadable", Err: fmt.Errorf("ootle: %s, and the open invoices could not be listed to check for Ootle ones: %w", disabled, err)}
		case len(open) > 0:
			return &eventwatcher.HealthError{Kind: "off, Ootle invoices open", Err: ootleOffError(open)}
		}
		if closed.CompareAndSwap(false, true) {
			log.Printf("gateway: no Ootle invoice is open any more; with Ootle not configured, GET /health no longer reports it")
		}
		return errOotleNotInUse
	}
}

// openOotleInvoices returns the open Ootle invoices among those listOpen lists.
func openOotleInvoices(ctx context.Context, listOpen func(ctx context.Context) ([]*invoice.Invoice, error)) ([]*invoice.Invoice, error) {
	all, err := listOpen(ctx)
	if err != nil {
		return nil, err
	}
	var open []*invoice.Invoice
	for _, inv := range all {
		if inv.Chain == invoice.ChainOotle {
			open = append(open, inv)
		}
	}
	return open, nil
}

func ootleOffError(open []*invoice.Invoice) error {
	return fmt.Errorf("ootle: %d Ootle invoice(s) are open (%s), but Ootle is not configured (TARIPAY_OOTLE_WALLETD_URL is not set), so nothing checks their payments: they are held open, not expired, until TARIPAY_OOTLE_WALLETD_URL is set again, when their payments are found and dated and the invoices decided as usual. %s",
		len(open), invoiceIDs(open), ootleHeldCancelCaveat("of the account the invoice pays to (its address)"))
}

// check runs before every poll (pollOutputs): the wallet daemon must answer, and
// the account it serves under the configured name must pass the checks account
// makes, against the open Ootle invoices as they are now. So a daemon that starts
// serving another account while the gateway runs is refused, and the poll does not
// count, while an invoice issued for the old account is open, and is taken on (new
// invoices are addressed to it) once none is; and an invoice issued for the old
// account while the switch was being checked is caught by the next poll. A poll
// whose check cannot read the open invoices fails as one whose daemon does not
// answer: Ootle invoices wait longer to be expired, never less.
func (o *ootleWallet) check(ctx context.Context) error {
	acct, err := o.client.GetAccount(ctx, o.accountName)
	if err != nil {
		return err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.cached != nil && *o.cached != acct {
		// A WARNING: nobody should be changing the receiving account under a
		// running gateway, and if somebody did, new Ootle invoices will be
		// addressed to an account the merchant may not control.
		log.Printf("gateway: WARNING: the Ootle wallet daemon now serves account %s (address %s) under the configured name, not %s (address %s): it is used once no open Ootle invoice was issued for another account, and new Ootle invoices are then addressed to it. If you did not change the account, stop the gateway and check the wallet daemon", acct.ComponentAddress, acct.Address, o.cached.ComponentAddress, o.cached.Address)
	}
	_, _, err = o.validate(ctx, acct)
	return err
}

// invoiceAddress is the invoice.ResolveAddressFunc for Ootle invoices: the
// account's address with the invoice's payment ID as its destination tag.
func (o *ootleWallet) invoiceAddress(paymentID string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), ootleCallTimeout)
	defer cancel()
	_, base, err := o.lookup(ctx)
	if err != nil {
		return "", err
	}
	tagged, err := base.WithDestinationTag([]byte(paymentID))
	if err != nil {
		return "", err
	}
	return tagged.String(), nil
}

// listOutputs returns what the account has received in the configured resource,
// the outputs keep accepts (see eventwatcher.ListOotleOutputsFunc).
func (o *ootleWallet) listOutputs(ctx context.Context, keep func(ootle.Output) bool) ([]ootle.Output, error) {
	acct, err := o.account(ctx)
	if err != nil {
		return nil, err
	}
	return o.client.ListOutputs(ctx, o.resourceAddress, acct.ComponentAddress, keep)
}

// pollOutputs is the eventwatcher.ListOotleOutputsFunc the poller runs: check, then
// listOutputs. A failed check is a failed list, so the poll does not count as a
// look at the wallet (the expiry sweep holds Ootle invoices, GET /health and
// invoice creation see the poller go stale) and the poller knows the daemon did
// not answer.
func (o *ootleWallet) pollOutputs(ctx context.Context, keep func(ootle.Output) bool) ([]ootle.Output, error) {
	if err := o.check(ctx); err != nil {
		return nil, fmt.Errorf("ootle wallet daemon check: %w", err)
	}
	return o.listOutputs(ctx, keep)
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

// ootleAuthProber is implemented by ootle.Client: it asks the daemon whether it
// hands out tokens without credentials.
type ootleAuthProber interface {
	AnonymousAuthAccepted(ctx context.Context) (bool, error)
}

// The client main builds is always asked.
var _ ootleAuthProber = (*ootle.Client)(nil)

// warnIfOotleAuthIsOpen logs an INSECURE line when the wallet daemon hands a token
// to a caller with no credentials (authentication "none"): it then gives anyone who
// can reach its JSON-RPC port any permission they ask for, spending the account's
// funds included. That holds whether or not the gateway has an API key, so the
// daemon is asked either way (an API key does not make such a daemon ask for one).
// A daemon that does not answer is logged as unchecked, and Ootle carries on.
func warnIfOotleAuthIsOpen(ctx context.Context, prober ootleAuthProber) {
	open, err := prober.AnonymousAuthAccepted(ctx)
	switch {
	case err != nil:
		log.Printf("gateway: WARNING: could not check whether the Ootle wallet daemon asks for credentials: %v", err)
	case open:
		log.Printf("gateway: INSECURE: the Ootle wallet daemon gave the gateway a token without any credentials: its authentication is \"none\", so anyone who can reach its JSON-RPC port can get any permission they ask for, spending the Ootle account's funds included. Turn on the daemon's authentication and give the gateway a read-only API key (TARIPAY_OOTLE_WALLETD_API_KEY; see docs/DEPLOYMENT.md, \"Give the gateway a read-only API key\")")
	}
}

// startOotle turns Ootle (layer 2) invoices on, against the wallet daemon client
// talks to. It looks the receiving account up once, so the log says which account
// and address payments go to; a daemon whose account is on another network than
// cfg.Network is an error, which stops the gateway. A daemon that is not up yet, or
// that serves another account than the one open Ootle invoices were issued for, is
// logged, and Ootle invoices are then held open and not issued until it is put
// right (ootleWallet.account), as are Ootle invoices issued in another resource
// than cfg.OotleResourceAddress; layer-1 invoices carry on. It records that
// resource on new Ootle invoices (invoice.Store's WithOotleResource), warns if
// the daemon hands out tokens without credentials (warnIfOotleAuthIsOpen), then polls
// the daemon for payments every pollInterval until ctx ends, allowing listLag for the daemon
// to list an output (main passes eventwatcher.DefaultOotleListLag), lets store
// issue Ootle invoices only while polls are completing, and returns the check GET
// /health reports as ootle_connected.
func startOotle(ctx context.Context, client ootleWalletClient, cfg *config.Config, pollInterval, listLag time.Duration, store *invoice.Store, watcher *eventwatcher.Watcher) (ootleHealthFunc, error) {
	wallet, err := newOotleWalletFromConfig(cfg, client, store)
	if err != nil {
		return nil, err
	}
	checkCtx, cancel := context.WithTimeout(ctx, ootleCallTimeout)
	acct, err := wallet.account(checkCtx)
	cancel()
	switch {
	case errors.Is(err, config.ErrWrongNetwork):
		return nil, err
	case errors.Is(err, errOotleAccountChanged), errors.Is(err, errOotleResourceChanged):
		log.Printf("gateway: WARNING: %v", err)
	case err != nil:
		log.Printf("gateway: WARNING: ootle wallet daemon not reachable yet, ootle invoices will fail until it is: %v", err)
	default:
		log.Printf("gateway: ootle invoices enabled: network %s, account %s, address %s, resource %s", cfg.Network, acct.ComponentAddress, acct.Address, cfg.OotleResourceAddress)
	}
	if prober, ok := client.(ootleAuthProber); ok {
		probeCtx, cancel := context.WithTimeout(ctx, ootleCallTimeout)
		warnIfOotleAuthIsOpen(probeCtx, prober)
		cancel()
	}

	store.WithOotleResource(cfg.OotleResourceAddress)
	poller := wallet.newPoller(watcher, listLag)
	go runOotlePollLoop(ctx, poller.Poll, pollInterval)
	health := ootlePollHealth(watcher, pollInterval, time.Now)
	store.WithChainResolver(invoice.ChainOotle, guardOotleResolver(health, wallet.invoiceAddress))
	return health, nil
}
