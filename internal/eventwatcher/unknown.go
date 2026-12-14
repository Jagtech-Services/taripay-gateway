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

// unknownPaymentsPerLine is how many payment IDs one line of the unknown-payment
// log names; a pass that meets more logs several lines, so every ID is named and
// no line grows without bound. PLACEHOLDER, UNCONFIRMED: 20 IDs, each with its
// transaction or output and amount, keep a line to a few kilobytes (about 2.5 KB
// on layer 1), well under the 16 KB at which Docker's logging splits a line, while
// the first poll after a restore that lost a few hundred invoices still takes only
// a few dozen lines.
const unknownPaymentsPerLine = 20

// maxUnknownPaymentsPerPass bounds how many payment IDs that match no invoice one
// pass on a chain collects to name (unknownPayments.pending). Anyone can tag Ootle
// outputs to the merchant's account with made-up payment IDs of the right form,
// and the first poll after every restart meets them all: unbounded, a poll held
// one entry per ID and then logged a line per 20 of them. Past the bound a pass
// only counts them, and its log ends with a line giving that count. PLACEHOLDER,
// UNCONFIRMED: the same 10,000 as maxUnknownPaymentIDsRemembered (about 1.5 MB, 500
// lines), far more than a restored database is expected to meet.
const maxUnknownPaymentsPerPass = maxUnknownPaymentIDsRemembered

// unknownPayment is one wallet record (layer 1) or output (Ootle) whose payment ID
// matches no invoice in this database.
type unknownPayment struct {
	paymentID string
	txID      string // the wallet's transaction ID, or the Ootle output's ID
	// amount is the payment's amount in decimal, as the wallet reports it: text,
	// because an Ootle output's value is a 128-bit amount (tari-ootle
	// crates/template_lib_types/src/amount/amount.rs:71) and need not fit a uint64.
	amount string
}

// unknownPayments keeps the log of payments whose payment ID matches no invoice in
// this database from flooding, while still naming every one. Only payment IDs of
// the form the gateway issues for invoices (a canonical UUID, isInvoicePaymentID)
// get this far; other payments are skipped before. So each is a payment that looks
// as if it was made to an invoice this database does not have: expected after a
// database restore (payments to invoices created after the backup) or with a
// database other than the one that issued them. Every wallet record or Ootle
// output with such a payment ID used to be a line of its own, thousands at every
// start of a gateway in front of a wallet with that history.
//
// Each such payment ID is logged once per run of the gateway (within the bound
// maxUnknownPaymentIDsRemembered): a wallet pass or Ootle poll collects the ones it
// meets for the first time (note) and logs them when it ends (flush), on lines of
// at most unknownPaymentsPerLine, each ID with the transaction or output and amount
// it was first seen with. Every one is a payment the wallet holds, which can be
// looked up there by its payment ID. A pass that meets more than
// maxUnknownPaymentsPerPass of them names that many and gives the number of the
// others, which are not remembered as logged: a later pass that meets one of them
// names it.
//
// On layer 1 the periodic wallet checks only look up the payment IDs of invoices
// in the database, so only a live wallet event, received while the gateway and its
// database are up, can meet such a payment ID. On Ootle every poll goes through
// all of the wallet's outputs, so the first poll after a restore meets them all.
//
// Collected IDs wait per chain. Passes on the same chain can overlap (the event
// stream, the periodic wallet check and the confirmation loop on layer 1), so a
// line may name IDs another pass met; each ID is still named exactly once. It is
// safe for concurrent use, and its zero value is ready to use.
type unknownPayments struct {
	mu sync.Mutex
	// logged holds the payment IDs already collected in this run; ring holds them
	// in the order they were added, next is the slot the next one goes in, and the
	// ID it replaces is forgotten.
	logged map[string]struct{}
	ring   []string
	next   int
	// pending holds, per chain, the payments collected since that chain's last
	// flush. An ID is added only when it is not already remembered, so it grows
	// with the distinct IDs a pass meets, not with every payment to them, and at
	// most to maxUnknownPaymentsPerPass; unnamed counts, per chain, the IDs met
	// past that bound.
	pending map[string][]unknownPayment
	unnamed map[string]int
	// max is the bound; zero means maxUnknownPaymentIDsRemembered (tests set less).
	max int
	// perPass is the bound on pending; zero means maxUnknownPaymentsPerPass (tests
	// set less).
	perPass int
	// perLine is the number of IDs per line; zero means unknownPaymentsPerLine
	// (tests set less).
	perLine int
}

// note records a payment on chain whose payment ID matches no invoice, with its
// amount in decimal. A payment ID already collected in this run is ignored.
func (u *unknownPayments) note(chain, paymentID, txID, amount string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if _, seen := u.logged[paymentID]; seen {
		return
	}
	perPass := u.perPass
	if perPass <= 0 {
		perPass = maxUnknownPaymentsPerPass
	}
	if len(u.pending[chain]) >= perPass {
		if u.unnamed == nil {
			u.unnamed = map[string]int{}
		}
		u.unnamed[chain]++
		return
	}
	u.remember(paymentID)
	if u.pending == nil {
		u.pending = map[string][]unknownPayment{}
	}
	u.pending[chain] = append(u.pending[chain], unknownPayment{paymentID: paymentID, txID: txID, amount: amount})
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

// flush logs the payment IDs on chain collected since the last flush, if there are
// any: every one of them, on lines of at most unknownPaymentsPerLine. Each line
// carries the total and, when there is more than one line, which of them it names,
// and each is complete on its own, so a search for one payment ID finds a line that
// explains it.
func (u *unknownPayments) flush(chain string) {
	u.mu.Lock()
	batch := u.pending[chain]
	delete(u.pending, chain)
	unnamed := u.unnamed[chain]
	delete(u.unnamed, chain)
	perLine := u.perLine
	u.mu.Unlock()
	if len(batch) == 0 {
		return
	}
	if perLine <= 0 {
		perLine = unknownPaymentsPerLine
	}
	idLabel, amountLabel := "tx_id", "amount_utari"
	if chain == invoice.ChainOotle {
		idLabel, amountLabel = "output", "value"
	}
	total := len(batch)
	for first := 0; first < total; first += perLine {
		last := min(first+perLine, total)
		names := make([]string, 0, last-first)
		for _, e := range batch[first:last] {
			names = append(names, fmt.Sprintf("payment_id=%s (%s=%s, %s=%s)", e.paymentID, idLabel, e.txID, amountLabel, e.amount))
		}
		part := ""
		if total > perLine {
			part = fmt.Sprintf(" (%d-%d of %d)", first+1, last, total)
		}
		log.Printf("eventwatcher: no invoice found for %d payment ID(s) seen on %s for the first time since the gateway started%s: %s. These carry payment IDs of the form this gateway issues for invoices, but no invoice in this database has them: expected after a database restore (payments to invoices created after the backup) or with a database other than the one that issued them. Check each against the store's orders; each payment ID is logged once per run of the gateway, and its payments can be looked up in the wallet by it",
			total, chain, part, strings.Join(names, ", "))
	}
	if unnamed > 0 {
		log.Printf("eventwatcher: WARNING: no invoice found for %d more payment ID(s) seen on %s in the same pass, not named here: one pass names at most %d. So many are unlikely to come from a database restore: someone may be sending the wallet payments tagged with made-up payment IDs (each costs them a fee), which pay no invoice. A later pass names those it meets again",
			unnamed, chain, total)
	}
}
