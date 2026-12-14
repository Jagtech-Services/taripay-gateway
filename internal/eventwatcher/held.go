package eventwatcher

import (
	"sort"
	"sync"
	"time"
)

// heldTx is a transaction applyChainTransaction left for a later wallet check
// (errHeldForWallet), with what that call would have recorded for it.
type heldTx struct {
	txID         string
	txStatus     string // the ledger status: confirmed, seen or rejected
	walletStatus string // the wallet's status text, as recorded beside it
	amount       uint64
	observedAt   time.Time // zero: undated (recorded as first seen when it is recorded)
}

// heldTxs remembers held transactions per payment ID and transaction ID, so the
// expiry sweep and Cancel can record them in the database transaction that closes
// their invoice (closeInvoiceTx). Without it, a payment the gateway had already
// seen would be missing from the invoice when invoice.expired went out, and a
// store reading the expired invoice would see nothing received or seen and bill
// the order again; it would only be recorded by the next closed-invoice look-back.
//
// Entries are noted under the invoice's row lock, replaced when the same
// transaction is held again, and dropped once it is recorded or its invoice
// closes; dropped also, still under the lock, as soon as the transaction is
// refused, so that no close records it in the refusal's place (recordDecidedTx).
// It is only a cache: after a restart the wallet check that releases an
// invoice (a Reconcile pass, or an Ootle poll) holds its late transactions again,
// because the invoice is still held while that check runs, and so notes them
// again before the sweep can expire it. The same holds for the late transactions
// of an invoice the settle grace keeps open: every wallet check during the grace
// holds them again, and so does the check that releases the invoice once the
// grace is over.
type heldTxs struct {
	mu        sync.Mutex
	byPayment map[string]map[string]heldTx
}

// note remembers h as held for paymentID. A dated entry keeps its date if h is
// undated (a live event the wallet's records could not date).
//
// It reports whether this is news: the transaction was not held already, or its
// ledger status, amount or date changed. A wallet check holds the same transaction
// again on every pass while its invoice is held (every two minutes on layer 1,
// every poll on Ootle), so the caller logs it only when note says so. The wallet's
// status text is not compared: it carries the confirmation count, which changes
// with every block.
func (h *heldTxs) note(paymentID string, tx heldTx) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.byPayment == nil {
		h.byPayment = map[string]map[string]heldTx{}
	}
	txs := h.byPayment[paymentID]
	if txs == nil {
		txs = map[string]heldTx{}
		h.byPayment[paymentID] = txs
	}
	prev, held := txs[tx.txID]
	if held && tx.observedAt.IsZero() {
		tx.observedAt = prev.observedAt
	}
	txs[tx.txID] = tx
	return !held || prev.txStatus != tx.txStatus || prev.amount != tx.amount || !prev.observedAt.Equal(tx.observedAt)
}

// forget drops one transaction, once it has been recorded.
func (h *heldTxs) forget(paymentID, txID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	txs := h.byPayment[paymentID]
	delete(txs, txID)
	if len(txs) == 0 {
		delete(h.byPayment, paymentID)
	}
}

// forgetAll drops every transaction held for paymentID, once its invoice has
// closed: nothing holds a transaction for a closed invoice, and a later wallet
// check records any it did not.
func (h *heldTxs) forgetAll(paymentID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.byPayment, paymentID)
}

// list returns the transactions held for paymentID, oldest first, undated ones
// last.
func (h *heldTxs) list(paymentID string) []heldTx {
	h.mu.Lock()
	defer h.mu.Unlock()
	txs := make([]heldTx, 0, len(h.byPayment[paymentID]))
	for _, tx := range h.byPayment[paymentID] {
		txs = append(txs, tx)
	}
	sort.Slice(txs, func(i, j int) bool {
		a, b := txs[i].observedAt, txs[j].observedAt
		switch {
		case a.IsZero() != b.IsZero():
			return b.IsZero()
		case !a.Equal(b):
			return a.Before(b)
		default:
			return txs[i].txID < txs[j].txID
		}
	})
	return txs
}
