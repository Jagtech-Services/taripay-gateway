package eventwatcher

import (
	"context"
	"fmt"
	"log"
	"time"
	"unicode/utf8"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/ootle"
)

// ListOotleOutputsFunc returns every output the merchant's Ootle wallet has
// received in the resource invoices are paid in (ootle.Client.ListOutputs bound to
// the configured resource and account).
type ListOotleOutputsFunc func(ctx context.Context) ([]ootle.Output, error)

// OotlePoller finds payments to Ootle invoices. The Ootle wallet daemon has no
// per-payment lookup, so each pass lists the wallet's received outputs and feeds
// every one that carries an invoice's payment ID as its destination tag through
// the same ledger and lifecycle rules as a layer-1 payment (applyChainTransaction):
// part payments, top-ups, overpayments and late payments all behave the same on
// both chains. The output's ID is its ledger transaction ID, so an output is
// counted once however often it is listed.
//
// An OotlePoller is not safe for concurrent use; run one Poll at a time.
type OotlePoller struct {
	watcher *Watcher
	list    ListOotleOutputsFunc
	// applied remembers, per output ID, the state last fed through the ledger, so
	// an unchanged output costs no database work on later passes. It is only a
	// cache: after a restart every output is fed through again, which the ledger
	// makes harmless.
	applied map[string]string
}

// NewOotlePoller builds a poller that records what list returns against w's
// invoices.
func (w *Watcher) NewOotlePoller(list ListOotleOutputsFunc) *OotlePoller {
	return &OotlePoller{watcher: w, list: list, applied: map[string]string{}}
}

// ootleOutputStatus maps a wallet output to the ledger's transaction status.
//
// Ootle finalises a transaction when it commits; there is no confirmation depth
// to wait for, so an output the wallet reports on chain is confirmed. A spent or
// burnt output was necessarily on chain first (the merchant has since moved it),
// so it stays confirmed. "Invalid" is the wallet's word for an output that will
// never be spendable, treated like a rejected layer-1 transaction. Anything else
// is known to the wallet but not yet on chain.
func ootleOutputStatus(o ootle.Output) string {
	switch {
	case o.Status == ootle.OutputStatusInvalid:
		return invoice.StatusRejected
	case o.OnChain, o.Status == ootle.OutputStatusSpent, o.Status == ootle.OutputStatusBurnt:
		return invoice.StatusConfirmed
	default:
		return invoice.StatusSeen
	}
}

// Poll runs one pass. It returns how many outputs it fed through the ledger (new
// outputs and ones whose state changed since the last pass). A failure on one
// output is logged and retried on the next pass; only a failure to list the
// wallet's outputs is returned as an error.
func (p *OotlePoller) Poll(ctx context.Context) (int, error) {
	outputs, err := p.list(ctx)
	if err != nil {
		return 0, fmt.Errorf("eventwatcher: poll ootle: list outputs: %w", err)
	}

	applied := 0
	for _, o := range outputs {
		if ctx.Err() != nil {
			return applied, ctx.Err()
		}
		if len(o.DestinationTag) == 0 || !utf8.Valid(o.DestinationTag) || o.Value == 0 {
			// Not addressed to an invoice (or nothing to record).
			continue
		}
		state := fmt.Sprintf("%s/%t", o.Status, o.OnChain)
		if p.applied[o.ID] == state {
			continue
		}
		paymentID := string(o.DestinationTag)
		walletStatus := fmt.Sprintf("ootle output %s, on chain: %t", o.Status, o.OnChain)
		deliveries, err := p.watcher.applyChainTransaction(ctx, invoice.ChainOotle, paymentID, o.ID, ootleOutputStatus(o), walletStatus, o.Value, time.Time{})
		if err != nil {
			log.Printf("eventwatcher: poll ootle: apply output %s (payment_id=%q): %v (will retry next pass)", o.ID, paymentID, err)
			continue
		}
		p.applied[o.ID] = state
		applied++
		p.watcher.attemptAll(ctx, deliveries)
	}
	return applied, nil
}
