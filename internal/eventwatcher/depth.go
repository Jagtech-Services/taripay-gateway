package eventwatcher

import (
	"context"
	"errors"
	"fmt"
	"log"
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
func (w *Watcher) handleMappedTransaction(ctx context.Context, paymentID, txID, txStatus, walletStatus string, amount uint64, observedAt time.Time) error {
	deliveries, err := w.applyChainTransaction(ctx, invoice.ChainL1, paymentID, txID, txStatus, walletStatus, amount, observedAt)
	if err != nil {
		log.Printf("eventwatcher: apply transaction (payment_id=%q, tx_id=%s, status=%q): %v (will retry on the next wallet check)", paymentID, txID, walletStatus, err)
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
// was recorded: false with a nil error for a status the gateway does not
// recognise (logged), false with an error when the database write failed.
func (w *Watcher) applyWalletTransaction(ctx context.Context, paymentID string, txn *tari_generated.TransactionInfo, tip uint64) (bool, error) {
	txID := strconv.FormatUint(txn.TxId, 10)
	txStatus, recorded := w.walletTransactionStatus(txn, tip)
	if txStatus == "" {
		log.Printf("eventwatcher: unrecognised wallet status %q (payment_id=%q, tx_id=%s) — ignoring", transactionInfoStatusText(txn.Status), paymentID, txID)
		return false, nil
	}
	if err := w.handleMappedTransaction(ctx, paymentID, txID, txStatus, recorded, txn.Amount, transactionInfoObservedAt(txn, time.Now())); err != nil {
		return false, err
	}
	return true, nil
}

// applyPaymentHistory applies every inbound transaction the wallet holds for a
// payment ID and reports the IDs of the transactions it recorded. The error is
// the lookup's, or the first failure to record a transaction (the others are
// still attempted); either way a later pass reads the history again.
func (w *Watcher) applyPaymentHistory(ctx context.Context, paymentID string, lookup GetCompletedByPaymentIDFunc, tip uint64) (map[string]bool, error) {
	txns, err := lookup(paymentID)
	if err != nil {
		return nil, err
	}
	applied := make(map[string]bool, len(txns))
	var firstErr error
	for _, txn := range txns {
		if txn == nil || !transactionInfoIsInbound(txn) {
			// Outbound transactions are this wallet's own sends.
			continue
		}
		ok, err := w.applyWalletTransaction(ctx, paymentID, txn, tip)
		if err != nil && firstErr == nil {
			firstErr = fmt.Errorf("record tx_id=%d: %w", txn.TxId, err)
		}
		if ok {
			applied[strconv.FormatUint(txn.TxId, 10)] = true
		}
	}
	return applied, firstErr
}

// handleGatedEvent handles a live event while depth gating is on. The event only
// says that something changed: it carries no mined height, so the payment's
// transactions are read back from the wallet and judged by depth. If the wallet's
// records do not (yet) include the event's transaction, or it could not be
// recorded from them, it is recorded as seen and ConfirmDue settles it later. If
// even that fails (the database is down), the next Reconcile pass finds it.
func (w *Watcher) handleGatedEvent(ctx context.Context, paymentID, txID, walletStatus string, amount uint64) {
	txStatus := mapStatus(walletStatus)
	if txStatus == "" || txStatus == invoice.StatusRejected || paymentID == "" || w.lookup == nil {
		w.handleTransaction(ctx, paymentID, txID, walletStatus, amount, time.Time{})
		return
	}

	tip, err := w.chainTip(ctx)
	if err != nil {
		log.Printf("eventwatcher: %v (holding tx_id=%s as seen)", err, txID)
	}
	applied, err := w.applyPaymentHistory(ctx, paymentID, w.lookup, tip)
	if err != nil {
		log.Printf("eventwatcher: look up transactions for payment_id %q: %v (holding tx_id=%s as seen)", paymentID, err, txID)
	}
	if !applied[txID] {
		_ = w.handleMappedTransaction(ctx, paymentID, txID, invoice.StatusSeen, walletStatus, amount, time.Time{})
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
func (w *Watcher) ConfirmDue(ctx context.Context, lookup GetCompletedByPaymentIDFunc) (int, error) {
	if !w.depthGated() {
		return 0, nil
	}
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

	examined := 0
	for _, paymentID := range paymentIDs {
		if ctx.Err() != nil {
			return examined, ctx.Err()
		}
		examined++
		if _, err := w.applyPaymentHistory(ctx, paymentID, lookup, tip); err != nil {
			log.Printf("eventwatcher: confirm due: look up transactions for payment_id %q: %v (skipping)", paymentID, err)
		}
	}
	return examined, nil
}
