package eventwatcher

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
)

// Expiry waits for the wallet.
//
// An unpaid invoice is only expired once the gateway has had a complete look at
// the wallet that started after the invoice's deadline. Without that rule, an
// invoice paid on time would be expired whenever the wallet was down, behind or
// unreachable at its deadline, and the payment would later be reported as late,
// leaving the merchant to sort out a paid but cancelled order by hand.
//
// For layer 1, a complete look is a Reconcile pass in which the wallet answered
// for every open invoice and reported itself online with a chain height that is
// still moving. For Ootle it is a poll that listed the wallet's outputs and
// recorded all of them. The gateway also waits a short margin past the deadline,
// so a payment mined (or committed) just before the deadline has time to reach
// the wallet.
//
// After the layer-1 wallet has been unreachable, offline or stuck, and when the
// gateway starts, passes count again only once the wallet has looked healthy for
// a recovery period, which gives a wallet that is catching up on missed blocks
// time to find payments in them.
//
// Nothing else closes a held invoice either: a transaction first seen after its
// deadline (which would otherwise close it as late) is not recorded until the
// invoice has been decided (errHeldForWallet in applyChainTransaction).

// The three defaults below are PROVISIONAL choices for the project owner, not
// settled policy; they only decide how long after its deadline an unpaid invoice
// is expired and how long the gateway waits for a wallet to settle.
const (
	// DefaultWalletCheckMargin is how long after an invoice's deadline a wallet
	// check must start before the invoice can be expired. One minute covers a
	// block being propagated to the wallet's base node and scanned; it is not
	// derived from any upstream setting. PLACEHOLDER.
	DefaultWalletCheckMargin = time.Minute

	// DefaultWalletStaleAfter is how long the layer-1 wallet's scanned height may
	// stand still before the gateway treats the wallet as stuck (for example, it
	// lost its base node) and stops expiring layer-1 invoices. Twenty minutes is
	// ten of mainnet's two-minute target blocks; the chance of no block at all in
	// that time is about 1 in 22,000. On a network that can go much longer
	// without a block (a private test network), invoices are simply held longer.
	// PLACEHOLDER.
	DefaultWalletStaleAfter = 20 * time.Minute

	// DefaultWalletRecoveryDelay is how long the layer-1 wallet must look healthy
	// after an outage (or after the gateway starts) before its checks count for
	// expiry again. On Esmeralda (2026-12-12) a wallet stopped for seven minutes
	// had scanned the blocks it missed within six seconds of starting; two
	// minutes leaves room for longer outages. PLACEHOLDER.
	DefaultWalletRecoveryDelay = 2 * time.Minute
)

// WalletStatus is the layer-1 wallet's own view of its sync state.
type WalletStatus struct {
	// ScannedHeight is the height the wallet has scanned the chain up to.
	ScannedHeight uint64
	// Online reports that the wallet has a working connection to its base node.
	Online bool
}

// WalletStatusFunc reads the layer-1 wallet's sync state (GetState in production).
type WalletStatusFunc func(ctx context.Context) (WalletStatus, error)

// walletView records how current the gateway's view of one chain's wallet is.
type walletView struct {
	mu sync.Mutex
	// watched reports that something checks this chain's wallet, so expiry of
	// its invoices waits for a check. A chain nothing checks (Ootle while it is
	// switched off) expires as before: holding its invoices would only leave
	// them open for ever.
	watched bool
	// checkedAt is the start of the last complete, healthy check.
	checkedAt time.Time

	// Layer 1 only.
	height          uint64
	heightChangedAt time.Time
	healthySince    time.Time // start of the current run of healthy passes
	problemAt       time.Time // start of the latest pass that did not count
	problem         string    // why the last pass did not count; "" when it did
}

// expiryGate holds the settings of the rule above.
type expiryGate struct {
	enabled       bool
	margin        time.Duration
	staleAfter    time.Duration
	recoveryDelay time.Duration
}

// WithExpiryGate makes expiry wait for the wallet (see the comment at the top of
// this file). margin, staleAfter and recoveryDelay are DefaultWalletCheckMargin,
// DefaultWalletStaleAfter and DefaultWalletRecoveryDelay in production; a
// staleAfter of 0 turns the stuck-height check off. status, if not nil, supplies
// the layer-1 wallet's online state and height for the checks; without it the
// height comes from the confirmation-depth tip function and the wallet is assumed
// online.
func (w *Watcher) WithExpiryGate(status WalletStatusFunc, margin, staleAfter, recoveryDelay time.Duration) *Watcher {
	w.gate = expiryGate{enabled: true, margin: margin, staleAfter: staleAfter, recoveryDelay: recoveryDelay}
	w.walletStatus = status
	w.l1View.mu.Lock()
	w.l1View.watched = true
	w.l1View.mu.Unlock()
	return w
}

// view returns the wallet view for chain, or nil for a chain the gateway does
// not know.
func (w *Watcher) view(chain string) *walletView {
	switch chain {
	case invoice.ChainL1:
		return &w.l1View
	case invoice.ChainOotle:
		return &w.ootleView
	default:
		return nil
	}
}

// WalletCheckedAt returns when the last complete, healthy check of chain's
// wallet started, or the zero time if there has been none since the gateway
// started.
func (w *Watcher) WalletCheckedAt(chain string) time.Time {
	v := w.view(chain)
	if v == nil {
		return time.Time{}
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.checkedAt
}

// heldForWallet reports whether an invoice on chain whose deadline has passed
// must stay open because its wallet has not been checked since the deadline.
func (w *Watcher) heldForWallet(chain string, deadline time.Time) bool {
	if !w.gate.enabled {
		return false
	}
	v := w.view(chain)
	if v == nil {
		return false
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if !v.watched {
		return false
	}
	return !v.checkedAt.After(deadline.Add(w.gate.margin))
}

// readWalletStatus reads the layer-1 wallet's sync state for a Reconcile pass.
// known is false when the watcher has no way to ask (tests, simple tools).
func (w *Watcher) readWalletStatus(ctx context.Context) (status WalletStatus, known bool, err error) {
	switch {
	case w.walletStatus != nil:
		status, err = w.walletStatus(ctx)
		return status, true, err
	case w.tipHeight != nil:
		height, err := w.tipHeight(ctx)
		return WalletStatus{ScannedHeight: height, Online: true}, true, err
	default:
		return WalletStatus{Online: true}, false, nil
	}
}

// noteL1Pass records the outcome of one Reconcile pass that started at start.
// problem is "" when the wallet answered every lookup and every result was
// recorded; otherwise it says what went wrong.
func (w *Watcher) noteL1Pass(start time.Time, status WalletStatus, known bool, problem string) {
	v := &w.l1View
	v.mu.Lock()
	defer v.mu.Unlock()

	if problem == "" && known {
		if status.ScannedHeight != v.height || v.heightChangedAt.IsZero() {
			v.height = status.ScannedHeight
			v.heightChangedAt = start
		}
		switch {
		case status.ScannedHeight == 0:
			problem = "the wallet reports no chain height yet"
		case !status.Online:
			problem = "the wallet reports no working connection to its base node"
		case w.gate.staleAfter > 0 && start.Sub(v.heightChangedAt) > w.gate.staleAfter:
			problem = "the wallet's scanned height has not moved since " + v.heightChangedAt.UTC().Format(time.RFC3339) + " (stuck at block " + uitoa(v.height) + ")"
		}
	}

	if problem != "" {
		if start.After(v.problemAt) {
			v.problemAt = start
		}
		if v.problem == "" && w.gate.enabled {
			log.Printf("eventwatcher: layer-1 wallet check incomplete: %s — unpaid layer-1 invoices past their deadline are held open until a complete check", problem)
		}
		v.problem = problem
		v.healthySince = time.Time{}
		return
	}
	if !start.After(v.problemAt) && !v.problemAt.IsZero() {
		// Passes can overlap (the periodic check and a reconnect's catch-up). A
		// healthy pass that started before a failed one says nothing about the
		// wallet after that failure.
		return
	}
	if v.healthySince.IsZero() {
		v.healthySince = start
	}
	if start.Sub(v.healthySince) < w.gate.recoveryDelay {
		if v.problem == "" {
			v.problem = "waiting for the wallet to settle"
		}
		return
	}
	if v.problem != "" && w.gate.enabled && !v.checkedAt.IsZero() {
		log.Printf("eventwatcher: layer-1 wallet checks are complete again; expiry of layer-1 invoices resumes")
	}
	v.problem = ""
	if start.After(v.checkedAt) {
		v.checkedAt = start
	}
}

// noteOotlePoll records a complete Ootle poll that started at start.
func (w *Watcher) noteOotlePoll(start time.Time) {
	v := &w.ootleView
	v.mu.Lock()
	defer v.mu.Unlock()
	if start.After(v.checkedAt) {
		v.checkedAt = start
	}
}

func uitoa(n uint64) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

// heldLogEvery is how often the expiry sweep repeats its "held" line while the
// number of held invoices stays the same.
const heldLogEvery = 10 * time.Minute

// heldLog keeps the expiry sweep's "held" log line from repeating every minute
// during a long wallet outage.
type heldLog struct {
	mu       sync.Mutex
	last     map[string]int
	loggedAt time.Time
}

// logHeld reports invoices the sweep held open for want of a wallet check: when
// the numbers change, and every heldLogEvery while they do not.
func (w *Watcher) logHeld(held map[string]int) {
	w.heldLog.mu.Lock()
	defer w.heldLog.mu.Unlock()
	same := len(held) == len(w.heldLog.last)
	for chain, n := range held {
		if w.heldLog.last[chain] != n {
			same = false
		}
	}
	now := time.Now()
	if same && (len(held) == 0 || now.Sub(w.heldLog.loggedAt) < heldLogEvery) {
		return
	}
	w.heldLog.last = held
	w.heldLog.loggedAt = now
	if len(held) == 0 {
		log.Printf("eventwatcher: expiry: no invoices are held for a wallet check any more")
		return
	}
	for chain, n := range held {
		checked := w.WalletCheckedAt(chain)
		last := "none since the gateway started"
		if !checked.IsZero() {
			last = checked.UTC().Format(time.RFC3339)
		}
		log.Printf("eventwatcher: expiry: holding %d %s invoice(s) open past their deadline until the wallet has been checked again (last complete check: %s)", n, chain, last)
	}
}
