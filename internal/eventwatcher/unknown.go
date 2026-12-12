package eventwatcher

import (
	"fmt"
	"log"
	"strings"
	"sync"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
)

// maxUnknownPaymentIDsRemembered bounds how many payment IDs that match no invoice
// the watcher remembers having logged (unknownPayments). PLACEHOLDER, UNCONFIRMED:
// 10,000 IDs costs at most about 1.5 MB (a 36-byte ID string, its map entry and its
// slot in the eviction ring, roughly 150 bytes each), and is far more than the
// 11 IDs a restored database met on the Esmeralda test rig. Past it the
// longest-remembered ID is forgotten for each new one, so an ID seen again after
// more than this many others is logged again.
const maxUnknownPaymentIDsRemembered = 10_000

// unknownPaymentExamples is how many payment IDs a summary line names.
const unknownPaymentExamples = 5

// unknownPayment is one wallet record (layer 1) or output (Ootle) whose payment ID
// matches no invoice in this database.
type unknownPayment struct {
	paymentID string
	txID      string // the wallet's transaction ID, or the Ootle output's ID
	amount    uint64
}

// unknownPayments keeps the log of payments whose payment ID matches no invoice in
// this database from flooding. That is normal for a payment that is not for an
// invoice, and expected in front of a wallet with history when the database is
// new or restored: every wallet record or Ootle output whose payment ID is not an
// invoice's used to be a line of its own, thousands at every start of the gateway.
//
// Each such payment ID is logged at most once per run of the gateway (within the
// bound maxUnknownPaymentIDsRemembered), and not on a line of its own: a wallet
// pass or Ootle poll collects the ones it meets for the first time (note) and logs
// one line for them when it ends (flush), with their number and the first
// unknownPaymentExamples of them, each with the transaction or output and amount
// it was first seen with. Every one is a payment the wallet holds, which can be
// looked up there by its payment ID.
//
// Collected IDs wait per chain. Passes on the same chain can overlap (the event
// stream, the periodic wallet check and the confirmation loop on layer 1), so a
// line may name IDs another pass met; each ID is still on exactly one line. It is
// safe for concurrent use, and its zero value is ready to use.
type unknownPayments struct {
	mu sync.Mutex
	// logged holds the payment IDs already collected in this run; ring holds them
	// in the order they were added, next is the slot the next one goes in, and the
	// ID it replaces is forgotten.
	logged map[string]struct{}
	ring   []string
	next   int
	// pending holds, per chain, what has been collected since that chain's last
	// flush: the number of IDs and the first few of them.
	pending map[string]*unknownBatch
	// max is the bound; zero means maxUnknownPaymentIDsRemembered (tests set less).
	max int
}

type unknownBatch struct {
	count    int
	examples []unknownPayment
}

// note records a payment on chain whose payment ID matches no invoice. A payment
// ID already collected in this run is ignored.
func (u *unknownPayments) note(chain, paymentID, txID string, amount uint64) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if _, seen := u.logged[paymentID]; seen {
		return
	}
	u.remember(paymentID)
	if u.pending == nil {
		u.pending = map[string]*unknownBatch{}
	}
	b := u.pending[chain]
	if b == nil {
		b = &unknownBatch{}
		u.pending[chain] = b
	}
	b.count++
	if len(b.examples) < unknownPaymentExamples {
		b.examples = append(b.examples, unknownPayment{paymentID: paymentID, txID: txID, amount: amount})
	}
}

// remember adds paymentID to the IDs already collected, forgetting the oldest one
// once the bound is reached. u.mu must be held.
func (u *unknownPayments) remember(paymentID string) {
	limit := u.max
	if limit <= 0 {
		limit = maxUnknownPaymentIDsRemembered
	}
	if u.logged == nil {
		u.logged = map[string]struct{}{}
	}
	if len(u.ring) < limit {
		u.ring = append(u.ring, paymentID)
	} else {
		delete(u.logged, u.ring[u.next])
		u.ring[u.next] = paymentID
		u.next = (u.next + 1) % limit
	}
	u.logged[paymentID] = struct{}{}
}

// flush logs one line for the payment IDs on chain collected since the last flush,
// if there are any.
func (u *unknownPayments) flush(chain string) {
	u.mu.Lock()
	b := u.pending[chain]
	delete(u.pending, chain)
	u.mu.Unlock()
	if b == nil || b.count == 0 {
		return
	}
	idLabel, amountLabel := "tx_id", "amount_utari"
	if chain == invoice.ChainOotle {
		idLabel, amountLabel = "output", "value"
	}
	examples := make([]string, 0, len(b.examples))
	for _, e := range b.examples {
		examples = append(examples, fmt.Sprintf("payment_id=%s (%s=%s, %s=%d)", e.paymentID, idLabel, e.txID, amountLabel, e.amount))
	}
	list := strings.Join(examples, ", ")
	if more := b.count - len(b.examples); more > 0 {
		list += fmt.Sprintf(" and %d more", more)
	}
	log.Printf("eventwatcher: no invoice found for %d payment ID(s) seen on %s for the first time since the gateway started: %s. Normal for payments that are not for an invoice, and expected after a database restore; each payment ID is logged once per run of the gateway, and its payments can be looked up in the wallet by it",
		b.count, chain, list)
}
