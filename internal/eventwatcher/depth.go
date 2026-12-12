package eventwatcher

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
)

// TipHeightFunc returns the height of the layer-1 chain tip as the merchant's
// wallet knows it (the wallet's scanned height).
type TipHeightFunc func(ctx context.Context) (uint64, error)

// errTipUnknown is returned when the wallet reports no chain height yet (it has
// not scanned any blocks).
var errTipUnknown = errors.New("eventwatcher: wallet reports no chain height yet")

// WithConfirmationDepth makes the gateway decide for itself when a layer-1
// payment is confirmed, instead of trusting the wallet's own "confirmed" status
// (whose threshold is a wallet setting the gateway cannot see).
//
// A mined payment counts as confirmed once it has depth confirmations, where the
// block holding the payment is the first: confirmations = tip height - mined
// height + 1. Until then it is recorded as seen, whatever the wallet calls it. A
// payment the wallet still calls unconfirmed is confirmed here as soon as it
// reaches depth, so a depth lower than the wallet's own threshold works too.
//
// tip supplies the chain height. lookup supplies a payment's transactions with
// their mined heights, which the live event stream does not carry; it is used to
// resolve live events (handleEvent). Without this option (tests, simple tools) the
// wallet's status is trusted as-is.
func (w *Watcher) WithConfirmationDepth(depth int, tip TipHeightFunc, lookup GetCompletedByPaymentIDFunc) *Watcher {
	if depth < 1 {
		depth = 1
	}
	w.confirmationDepth = uint64(depth)
	w.tipHeight = tip
	w.lookup = lookup
	return w
}

// depthGated reports whether WithConfirmationDepth is in effect.
func (w *Watcher) depthGated() bool {
	return w.tipHeight != nil
}

// isMinedStatus reports whether a wallet status says the transaction is in a
// block, confirmed or not.
func isMinedStatus(walletStatus string) bool {
	upper := strings.ToUpper(walletStatus)
	return strings.Contains(upper, "MINED") || strings.Contains(upper, "ONE-SIDED")
}

// noteTipKnown records whether a wallet check (Reconcile, ReconcileClosed) found a
// chain height. A wallet that reports none (a new wallet that has not scanned any
// blocks yet, which can take hours) is logged once, when that starts, not on every
// check: every two minutes, every 30 minutes and on every reconnect of the event
// stream until it has a height. Mined payments are held as seen meanwhile, and
// the expiry gate reports the same state (walletcheck.go).
func (w *Watcher) noteTipKnown(known bool) {
	if known {
		w.noTipLogged.Store(false)
		return
	}
	if w.noTipLogged.CompareAndSwap(false, true) {
		log.Printf("eventwatcher: the layer-1 wallet reports no chain height yet; holding mined payments as seen until it does (logged once until the wallet reports a height)")
	}
}

// chainTip returns the wallet's chain height, or 0 when depth gating is off.
func (w *Watcher) chainTip(ctx context.Context) (uint64, error) {
	if !w.depthGated() {
		return 0, nil
	}
	tip, err := w.tipHeight(ctx)
	if err != nil {
		return 0, fmt.Errorf("eventwatcher: wallet chain height: %w", err)
	}
	if tip == 0 {
		return 0, errTipUnknown
	}
	return tip, nil
}

// depthStatus is mapStatus with the confirmation depth applied. It returns the
// status to record in the ledger and the wallet status text to store beside it
// (annotated with the confirmation count while a mined payment is being held).
//
// tip 0 means the chain height is not known right now: a mined payment is then
// held as seen, never confirmed, and is settled by a later pass.
func (w *Watcher) depthStatus(walletStatus string, minedHeight, tip uint64) (txStatus, recorded string) {
	txStatus = mapStatus(walletStatus)
	if !w.depthGated() || txStatus == "" || txStatus == invoice.StatusRejected {
		return txStatus, walletStatus
	}
	if !isMinedStatus(walletStatus) {
		return invoice.StatusSeen, walletStatus
	}
	if minedHeight == 0 || tip < minedHeight {
		return invoice.StatusSeen, fmt.Sprintf("%s (waiting for %d confirmations)", walletStatus, w.confirmationDepth)
	}
	confirmations := tip - minedHeight + 1
	if confirmations >= w.confirmationDepth {
		return invoice.StatusConfirmed, fmt.Sprintf("%s (%d confirmations)", walletStatus, confirmations)
	}
	return invoice.StatusSeen, fmt.Sprintf("%s (%d of %d confirmations)", walletStatus, confirmations, w.confirmationDepth)
}

// handleMappedTransaction is handleTransaction for a layer-1 transaction whose
// ledger status has already been decided. It reports whether the transaction was
// recorded; on an error nothing was (applyChainTransaction rolls back), and the
// next Reconcile or ConfirmDue pass reads the transaction from the wallet again.
// The error is not logged here: a pass (Reconcile, ReconcileClosed, ConfirmDue)
// returns the first one with the number that failed, and the gateway logs that
// through a failure log, so a transaction that cannot be recorded is not a line on
// every pass; a live event logs its own (handleGatedEvent). errHeldForWallet is
// not a failure (applyChainTransaction logs it).
func (w *Watcher) handleMappedTransaction(ctx context.Context, paymentID, txID, txStatus, walletStatus string, amount uint64, observedAt time.Time) error {
	deliveries, err := w.applyChainTransaction(ctx, invoice.ChainL1, paymentID, txID, txStatus, walletStatus, amount, observedAt)
	if err != nil {
		return err
	}
	w.attemptAll(ctx, deliveries)
	return nil
}

// lockedUntil reports whether a payment's outputs cannot be spent yet at tip, and
// from which block they can be. The wallet's lock height (the highest maturity or
// script lock among the outputs) decides when it is given; otherwise the wallet's
// "confirmed but locked" statuses do. tip 0 (unknown) counts as locked whenever a
// lock height is set.
//
// A locked payment is held as seen, never counted, until it unlocks: the merchant
// cannot use those funds, and a payer could lock them for any length of time.
// POLICY CHOICE for the project owner (holding locked payments rather than counting
// them); ordinary payments carry lock height 0 (checked against a live Esmeralda
// wallet, 2026-12-12), so only deliberately locked payments are affected.
func lockedUntil(txn *tari_generated.TransactionInfo, tip uint64) (locked bool, height uint64) {
	if txn.LockHeight > 0 {
		return tip < txn.LockHeight, txn.LockHeight
	}
	switch txn.Status {
	case tari_generated.TransactionStatus_TRANSACTION_STATUS_MINED_CONFIRMED_LOCKED,
		tari_generated.TransactionStatus_TRANSACTION_STATUS_ONE_SIDED_CONFIRMED_LOCKED,
		tari_generated.TransactionStatus_TRANSACTION_STATUS_COINBASE_CONFIRMED_LOCKED:
		return true, 0
	}
	return false, 0
}

// walletTransactionStatus decides the ledger status of one transaction record read
// from the wallet, with the confirmation depth applied against tip. It returns ""
// for a status the gateway does not recognise.
func (w *Watcher) walletTransactionStatus(txn *tari_generated.TransactionInfo, tip uint64) (txStatus, recorded string) {
	walletStatus := transactionInfoStatusText(txn.Status)
	if txn.IsCancelled {
		// NOT VERIFIED against a live wallet: what a cancelled inbound record
		// looks like. A cancelled transaction never counts.
		return invoice.StatusRejected, walletStatus + " (cancelled)"
	}
	if txStatus := mapStatus(walletStatus); txStatus == "" || txStatus == invoice.StatusRejected {
		// A rejected record never unlocks into anything countable (an orphaned
		// coinbase still carries its maturity as a lock height), and a status the
		// gateway does not know is ignored; neither is held as a locked payment.
		return txStatus, walletStatus
	}
	if locked, height := lockedUntil(txn, tip); locked {
		if height > 0 {
			return invoice.StatusSeen, fmt.Sprintf("%s (locked until block %d)", walletStatus, height)
		}
		return invoice.StatusSeen, walletStatus + " (locked)"
	}
	return w.depthStatus(walletStatus, txn.MinedInBlockHeight, tip)
}

// applyWalletTransaction applies one transaction record read from the wallet, with
// the confirmation depth applied against tip. It reports whether the transaction
// was dealt with: recorded, or left for a later wallet check because its invoice
// is waiting for one (errHeldForWallet, which is not an error here). It returns
// false with a nil error for a status the gateway does not recognise (logged), and
// false with an error when the database write failed.
func (w *Watcher) applyWalletTransaction(ctx context.Context, paymentID string, txn *tari_generated.TransactionInfo, tip uint64) (bool, error) {
	txID := strconv.FormatUint(txn.TxId, 10)
	txStatus, recorded := w.walletTransactionStatus(txn, tip)
	if txStatus == "" {
		log.Printf("eventwatcher: unrecognised wallet status %q (payment_id=%q, tx_id=%s) — ignoring", transactionInfoStatusText(txn.Status), paymentID, txID)
		return false, nil
	}
	err := w.handleMappedTransaction(ctx, paymentID, txID, txStatus, recorded, txn.Amount, transactionInfoObservedAt(txn, time.Now()))
	switch {
	case errors.Is(err, errHeldForWallet):
		return true, nil
	case err != nil:
		return false, err
	}
	return true, nil
}

// applyPaymentHistory looks up every transaction the wallet holds for a payment ID
// and applies them (applyWalletTransactions). The error is the lookup's, with a
// nil map, or applyWalletTransactions'; either way a later pass reads the history
// again.
func (w *Watcher) applyPaymentHistory(ctx context.Context, paymentID string, lookup GetCompletedByPaymentIDFunc, tip uint64) (map[string]bool, error) {
	txns, err := lookup(paymentID)
	if err != nil {
		return nil, err
	}
	return w.applyWalletTransactions(ctx, paymentID, txns, tip)
}

// applyWalletTransactions applies the inbound transactions among txns (outbound
// ones are this wallet's own sends), oldest first, and reports the IDs of the ones
// it dealt with (see applyWalletTransaction). The error is the first failure to
// record one; the others are still attempted.
//
// The wallet returns a payment's transactions in no guaranteed order (its
// payment-ID query has no ORDER BY). Applied as returned, a late payment could
// close the invoice before an on-time one in the same history was recorded, and
// the on-time one would then be reported late. Oldest first, every on-time
// payment is in the ledger before a late one is judged.
func (w *Watcher) applyWalletTransactions(ctx context.Context, paymentID string, txns []*tari_generated.TransactionInfo, tip uint64) (map[string]bool, error) {
	inbound := make([]*tari_generated.TransactionInfo, 0, len(txns))
	for _, txn := range txns {
		if txn != nil && transactionInfoIsInbound(txn) {
			inbound = append(inbound, txn)
		}
	}
	now := time.Now()
	sort.SliceStable(inbound, func(i, j int) bool {
		return transactionInfoObservedAt(inbound[i], now).Before(transactionInfoObservedAt(inbound[j], now))
	})

	handled := make(map[string]bool, len(inbound))
	var firstErr error
	for _, txn := range inbound {
		ok, err := w.applyWalletTransaction(ctx, paymentID, txn, tip)
		if err != nil && firstErr == nil {
			firstErr = fmt.Errorf("record tx_id=%d: %w", txn.TxId, err)
		}
		if ok {
			handled[strconv.FormatUint(txn.TxId, 10)] = true
		}
	}
	return handled, firstErr
}

// handleGatedEvent handles a live event while depth gating is on. The event only
// says that something changed: it carries no mined height, so the payment's
// transactions are read back from the wallet and judged by depth.
//
// If the event's transaction could not be recorded from the wallet's records
// (they do not hold it yet, its status there is not one the gateway knows, or
// writing it failed), it is recorded as seen from the event, and ConfirmDue
// settles it later. It is dated by the wallet's record when there is one, and
// otherwise now. A transaction dated now is after the expires_at of an overdue
// invoice, so while expiry waits for the wallet it is not recorded at all on an
// open invoice past its expires_at, whether expiry is holding the invoice or the
// settle grace keeps it open (errHeldForWallet): the next Reconcile pass, which
// runs while the invoice is open and which expiry waits for, records it with the
// wallet's own date. The date is set once, so recording it now could make a
// payment mined before the deadline late for good. If recording fails (the
// database is down), the next Reconcile pass finds it too if its invoice is open,
// or the closed-invoice look-back if it closed recently; a payment ID whose
// invoice the database does not have is not looked up again.
func (w *Watcher) handleGatedEvent(ctx context.Context, paymentID, txID, walletStatus string, amount uint64) {
	txStatus := mapStatus(walletStatus)
	if txStatus == "" || txStatus == invoice.StatusRejected || paymentID == "" || w.lookup == nil {
		w.handleTransaction(ctx, paymentID, txID, walletStatus, amount, time.Time{})
		return
	}

	tip, err := w.chainTip(ctx)
	if err != nil {
		// chainTip's errors already start with "eventwatcher:".
		log.Printf("%v (holding tx_id=%s as seen)", err, txID)
	}
	txns, err := w.lookup(paymentID)
	if err != nil {
		log.Printf("eventwatcher: look up transactions for payment_id %q: %v (falling back to the event for tx_id=%s)", paymentID, err, txID)
	}
	handled, err := w.applyWalletTransactions(ctx, paymentID, txns, tip)
	if err != nil {
		log.Printf("eventwatcher: payment_id %q: %v (falling back to the event for tx_id=%s)", paymentID, err, txID)
	}
	if handled[txID] {
		return
	}
	var observedAt time.Time // now, unless the wallet's history dates it
	for _, txn := range txns {
		if txn != nil && transactionInfoIsInbound(txn) && strconv.FormatUint(txn.TxId, 10) == txID {
			observedAt = transactionInfoObservedAt(txn, time.Now())
		}
	}
	if err := w.handleMappedTransaction(ctx, paymentID, txID, invoice.StatusSeen, walletStatus, amount, observedAt); err != nil && !errors.Is(err, errHeldForWallet) {
		// No retry is queued: the periodic wallet checks take their payment IDs
		// from the database, so they find this transaction only if its invoice is
		// open (Reconcile) or recently closed (ReconcileClosed).
		log.Printf("eventwatcher: apply transaction (payment_id=%q, tx_id=%s, status=%q): %v (not recorded: a later wallet check finds it if its payment ID is an open or recently closed invoice's; a payment ID that matches no invoice is not looked at again)", paymentID, txID, walletStatus, err)
	}
}

// ConfirmDue re-checks every layer-1 payment that has been seen but not yet
// counted as confirmed, and confirms the ones that have reached the confirmation
// depth. It is the periodic half of depth gating: the wallet sends no event when a
// payment merely gets deeper, so something has to look again. It also covers
// payments on closed invoices (late payments, overpayments), which Reconcile does
// not visit. It returns the number of payment IDs examined.
//
// A payment the wallet stops reporting altogether stays "seen" in the ledger and
// is looked up again on every pass; that costs one wallet call per pass and is not
// cleaned up automatically.
//
// A payment that cannot be looked up, or whose transactions cannot be recorded, is
// looked up again on the next pass, and the others are still checked. Like
// Reconcile, the pass then returns one error giving the number that failed and the
// first failure, rather than a log line for each on every pass (every 30 seconds
// in the gateway, while the wallet reports its height but fails the lookups).
func (w *Watcher) ConfirmDue(ctx context.Context, lookup GetCompletedByPaymentIDFunc) (int, error) {
	if !w.depthGated() {
		return 0, nil
	}
	defer w.unknown.flush(invoice.ChainL1)
	paymentIDs, err := w.invoiceStore.ListUnsettledPaymentIDs(ctx, invoice.ChainL1)
	if err != nil {
		return 0, fmt.Errorf("eventwatcher: confirm due: %w", err)
	}
	if len(paymentIDs) == 0 {
		return 0, nil
	}
	tip, err := w.chainTip(ctx)
	if err != nil {
		return 0, err
	}

	examined, failed := 0, 0
	var first error
	for _, paymentID := range paymentIDs {
		if ctx.Err() != nil {
			return examined, ctx.Err()
		}
		examined++
		if _, err := w.applyPaymentHistory(ctx, paymentID, lookup, tip); err != nil {
			failed++
			if first == nil {
				first = fmt.Errorf("payment_id %s: %w", paymentID, err)
			}
		}
	}
	if failed > 0 {
		return examined, fmt.Errorf("eventwatcher: confirm due: %d of %d payment(s) waiting for confirmations could not be checked and are looked up again on the next pass (first: %w)", failed, examined, first)
	}
	return examined, nil
}
