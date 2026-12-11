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
// ledger status has already been decided.
func (w *Watcher) handleMappedTransaction(ctx context.Context, paymentID, txID, txStatus, walletStatus string, amount uint64, observedAt time.Time) {
	deliveries, err := w.applyChainTransaction(ctx, invoice.ChainL1, paymentID, txID, txStatus, walletStatus, amount, observedAt)
	if err != nil {
		log.Printf("eventwatcher: apply transaction (payment_id=%q, tx_id=%s, status=%q): %v (skipping)", paymentID, txID, walletStatus, err)
		return
	}
	w.attemptAll(ctx, deliveries)
}

// applyWalletTransaction applies one transaction record read from the wallet,
// with the confirmation depth applied against tip.
func (w *Watcher) applyWalletTransaction(ctx context.Context, paymentID string, txn *tari_generated.TransactionInfo, tip uint64) {
	txID := strconv.FormatUint(txn.TxId, 10)
	walletStatus := transactionInfoStatusText(txn.Status)
	txStatus, recorded := w.depthStatus(walletStatus, txn.MinedInBlockHeight, tip)
	if txStatus == "" {
		log.Printf("eventwatcher: unrecognised wallet status %q (payment_id=%q, tx_id=%s) — ignoring", walletStatus, paymentID, txID)
		return
	}
	w.handleMappedTransaction(ctx, paymentID, txID, txStatus, recorded, txn.Amount, transactionInfoObservedAt(txn, time.Now()))
}

// applyPaymentHistory applies every inbound transaction the wallet holds for a
// payment ID and reports the IDs of the transactions it applied.
func (w *Watcher) applyPaymentHistory(ctx context.Context, paymentID string, lookup GetCompletedByPaymentIDFunc, tip uint64) (map[string]bool, error) {
	txns, err := lookup(paymentID)
	if err != nil {
		return nil, err
	}
	applied := make(map[string]bool, len(txns))
	for _, txn := range txns {
		if txn == nil || !transactionInfoIsInbound(txn) {
			// Outbound transactions are this wallet's own sends.
			continue
		}
		w.applyWalletTransaction(ctx, paymentID, txn, tip)
		applied[strconv.FormatUint(txn.TxId, 10)] = true
	}
	return applied, nil
}

// handleGatedEvent handles a live event while depth gating is on. The event only
// says that something changed: it carries no mined height, so the payment's
// transactions are read back from the wallet and judged by depth. If the wallet's
// records do not (yet) include the event's transaction, it is recorded as seen and
// ConfirmDue settles it later.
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
		w.handleMappedTransaction(ctx, paymentID, txID, invoice.StatusSeen, walletStatus, amount, time.Time{})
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
