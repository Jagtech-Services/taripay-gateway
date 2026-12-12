package eventwatcher

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
)

// Expiry waits for the wallet.
//
// An unpaid invoice is only expired once the gateway can tell that a payment made
// before its deadline would have been found. Without that rule, an invoice paid on
// time would be expired whenever the wallet was down, behind or unreachable at its
// deadline, and the payment would later be reported as late, leaving the merchant
// to sort out a paid but cancelled order by hand.
//
// For Ootle that is a poll that listed the wallet's outputs and recorded all of
// them, and that started at least the check margin (or the daemon's list lag, if
// longer: see below) after the deadline.
//
// For layer 1 it takes more, because the wallet can answer every call while seeing
// nothing new: its base node may be stuck, or the wallet may still be scanning
// blocks it missed. The wallet's state (GetState) gives only the height it has
// scanned the chain to and whether it has a base-node connection, not the chain's
// tip; its has_done_initial_validation flag has been seen to stay false for over
// fifteen minutes on a healthy wallet, so it cannot be used either. So the
// gateway judges the wallet by how its scanned height moves between Reconcile
// passes, which run every couple of minutes, and an invoice whose deadline is D is
// released once:
//
//  1. a pass that started more than the margin after D read the scanned height,
//  2. a later pass read a greater height: the wallet took in a new block after the
//     first pass started, so it was following the chain then, and
//  3. a pass that started at least the margin after the second one has looked up
//     every open invoice. A wallet or base node that was still taking in a run of
//     blocks when the second pass read its height has had time to finish, so
//     every block made before D has been scanned when the invoice is looked up.
//
// and all three are in one run of healthy passes (online, every lookup answered,
// the height neither going down nor climbing faster than the chain makes blocks)
// that had already lasted the recovery delay when the first of them started.
//
// What the rule buys. A scanned height that does not move proves nothing, however
// long the gateway has watched it, so a stuck wallet holds every deadline after
// its last new block from the first minute, and a restart of the gateway does not
// forget that it is stuck (before, the first height seen after a start counted as
// moving, and a stalled base node went unnoticed for 20 minutes). A height that
// climbs more than walletCatchUpSlack blocks above the chain's target rate between
// two passes, or goes down, is a wallet catching up on blocks it missed (or
// rescanning): those passes do not count, and the recovery delay starts again
// once the height moves at the chain's pace, so a wallet back from a long outage
// is not trusted halfway through its scan.
//
// What it costs. Expiry now waits for the chain as well as for the wallet. With
// two-minute blocks and the gateway's settings (a pass every two minutes, the
// expiry sweep every minute), an unpaid invoice is expired about 6 to 12 minutes
// after its deadline (median 7, mean 8; slow blocks make it longer: 1 in 100
// takes over 15 minutes), where it was 1 to 4 minutes before. After a restart of
// the gateway, and when the wallet is back to normal after an outage, a stall or
// a catch-up, the recovery delay comes first: invoices already past their
// deadline are expired 6 to 13 minutes later (median 7 to 9, depending on whether
// the pass two minutes in starts just after or just before the delay is up).
// These figures come from simulating Poisson blocks against this code. A network
// that makes no blocks (a private test network nobody mines) never releases a
// layer-1 invoice; the log says why, and GET /health fails once no check has
// counted for walletCheckOverdueFactor times the stuck-height limit
// (L1CheckOverdue). A false "catching up" (a burst of blocks on a test network)
// only delays expiry by a few minutes.
//
// What it cannot see. A wallet that catches up slower than about walletCatchUpSlack
// blocks a pass looks like one at the tip, and a base node on a fork that keeps
// making blocks looks healthy: without the chain's real tip neither can be told
// apart. Wallets scan missed blocks far faster than that (a seven-minute gap was
// scanned within six seconds on Esmeralda, 2026-12-12).
//
// Nothing else closes a held invoice either: a transaction first seen after its
// deadline (which would otherwise close it as late) is not recorded until the
// invoice has been decided (errHeldForWallet in applyChainTransaction). If the
// invoice is then expired, the sweep records it in the same database transaction
// (closeInvoiceTx), so the expired invoice shows it from the start.
//
// The Ootle wallet daemon lists an output only after its next periodic scan, so
// for Ootle the margin is at least that scan delay (WithOotleListLag), and after a
// poll the daemon did not answer, or after the gateway starts, polls count only
// once it has answered for that long.

// The defaults below are PROVISIONAL choices for the project owner, not settled
// policy; they only decide how long after its deadline an unpaid invoice is
// expired and how long the gateway waits for a wallet to settle.
const (
	// DefaultWalletCheckMargin is how long after an invoice's deadline a wallet
	// check must start before the invoice can be expired, and, for layer 1, how
	// long after the wallet was seen to take in new blocks a pass must start to
	// confirm that it has finished. One minute covers a block being propagated to
	// the wallet's base node and scanned; it is not derived from any upstream
	// setting. PLACEHOLDER.
	DefaultWalletCheckMargin = time.Minute

	// DefaultWalletStaleAfter is how long the layer-1 wallet's scanned height may
	// stand still before the gateway reports the wallet as stuck (for example, its
	// base node stopped following the chain). Holding invoices does not wait for
	// it: no layer-1 invoice is released without a new block. It decides when the
	// log says "stuck", when the wallet must settle again once it moves, and (twice
	// it) when GET /health fails. Twenty minutes is ten of mainnet's two-minute
	// target blocks; the chance of no block at all in that time is about 1 in
	// 22,000. PLACEHOLDER.
	DefaultWalletStaleAfter = 20 * time.Minute

	// DefaultWalletRecoveryDelay is how long the layer-1 wallet must have looked
	// healthy, with its height moving at the chain's pace, before a pass can start
	// a check that counts: after an outage, a stall, a catch-up, and when the
	// gateway starts. On Esmeralda (2026-12-12) a wallet stopped for seven minutes
	// had scanned the blocks it missed within six seconds of starting; two
	// minutes leaves room for longer outages, and is one Reconcile interval, so a
	// catch-up has to show up in at least one pass's reading. PLACEHOLDER.
	DefaultWalletRecoveryDelay = 2 * time.Minute
)

// When the layer-1 wallet counts as catching up, and when GET /health fails (see
// the comment at the top of this file). PLACEHOLDER values for the project owner.
const (
	// walletBlockTarget is the chain's target block time: two minutes on mainnet
	// and on Esmeralda, the same figure the README's confirmation-depth guidance
	// uses. Between two passes the wallet's height may rise by the number of
	// target blocks in between plus walletCatchUpSlack before it counts as
	// catching up.
	walletBlockTarget = 2 * time.Minute

	// walletCatchUpSlack is that allowance: with passes two minutes apart, more
	// than 11 blocks counts as catching up. On mainnet more than 11 blocks in two
	// minutes has a chance of about 1 in a billion. Esmeralda's blocks are often
	// under a minute apart; a burst five times faster than the target still
	// passes almost always, and one that does not only delays expiry by a few
	// minutes. A wallet scanning missed blocks moves far faster (see the recovery
	// delay).
	walletCatchUpSlack = 10

	// walletCheckOverdueFactor times the stuck-height limit is how long no
	// layer-1 check may count before GET /health fails (L1CheckOverdue): 40
	// minutes with the defaults, counted from the last check that counted (or
	// the gateway's first check). Twice the stuck limit, so that a wallet that
	// will not catch up, a stuck base node or a network that makes no blocks is
	// reported within the hour, while a healthy chain's quiet spells rarely fail
	// the probe. They can, in two ways:
	//
	//   - a single gap of about 36 minutes with no block (a check needs about
	//     four minutes on top of it): about 1 in 66 million per block on
	//     mainnet;
	//   - the stuck rule: once the height has stood still past the stuck limit,
	//     the block that ends the spell does not count (the wallet must settle
	//     for the recovery delay, then take in another block), so a first gap of
	//     over 20 minutes followed by a second long gap, together about 40
	//     minutes, fails the probe too, for example 24 minutes then 18
	//     (TestL1CheckOverdue_AStuckSpellThenALongGapFailsHealth). This is the
	//     more likely way: simulating Poisson blocks against this code, 250
	//     years of mainnet's two-minute blocks failed the probe 7 times (about
	//     once in 35 years, or 1 in 9 million blocks), all of them after a
	//     stuck spell, against 3 single gaps over 36 minutes.
	//
	// On a slow test network the stuck rule makes failures common: with an
	// average of 4, 5 or 6 minutes between blocks the same simulation fails the
	// probe about once a week, five times a week and twice a day. Each failure
	// lasts until the next check counts, normally a few minutes. Counting from
	// the block that ends a stuck spell instead would hide a chain that makes a
	// block only every 25 minutes, whose checks never count
	// (TestL1CheckOverdue_BlocksSlowerThanTheStuckLimitFailHealth).
	walletCheckOverdueFactor = 2
)

// DefaultOotleListLag is how long after an Ootle output commits the merchant's
// tari_ootle_walletd may take to list it (see WithOotleListLag). The daemon only
// finds incoming stealth outputs with a periodic UTXO scan, every 60 seconds
// (DEFAULT_UTXO_SCAN_INTERVAL in tari-ootle
// crates/wallet/sdk_services/src/account_monitor/monitor.rs, which the daemon does
// not let its settings change). stealth_utxos.list only reads what scans have
// stored, and no JSON-RPC method reports scan progress or runs a scan and waits
// for it (checked against tari-ootle's development branch, 2026-12-12), so the
// gateway cannot ask. Two minutes is that interval plus as long again for the scan
// itself, the indexer it reads from, and a daemon restart that falls between two
// polls. On Esmeralda (2026-12-12) a daemon stopped for ten minutes listed a
// payment sent during the outage within four seconds of starting again.
// PROVISIONAL, for the project owner to confirm. PLACEHOLDER.
const DefaultOotleListLag = 2 * time.Minute

// WalletStatus is the layer-1 wallet's own view of its sync state.
type WalletStatus struct {
	// ScannedHeight is the height the wallet has scanned the chain up to.
	ScannedHeight uint64
	// Online reports that the wallet has a working connection to its base node.
	Online bool
}

// WalletStatusFunc reads the layer-1 wallet's sync state (GetState in production).
type WalletStatusFunc func(ctx context.Context) (WalletStatus, error)

// Kinds of layer-1 problem. The log names a problem when one starts and again
// when its kind changes, not every time its text does (a catch-up's block count
// changes on every pass).
const (
	problemIncomplete = "incomplete pass"
	problemNoHeight   = "no height"
	problemOffline    = "offline"
	problemWentDown   = "height went down"
	problemCatchingUp = "catching up"
	problemStuck      = "stuck"
)

// HealthError is a failure L1CheckOverdue or OotlePollHealth reports for GET
// /health. Its text says since when and why, with ages and heights that change on
// every probe; Kind names the reason alone, so a caller that logs repeated failures
// can tell a new reason (log it at once) from the same one grown older (a repeat).
type HealthError struct {
	Kind string
	Err  error
}

func (e *HealthError) Error() string { return e.Err.Error() }
func (e *HealthError) Unwrap() error { return e.Err }

// Kinds of health failure (HealthError.Kind) besides the layer-1 problem kinds
// above.
const (
	healthL1NoCheckYet    = "no check yet"
	healthL1Settling      = "settling after a problem"
	healthL1NoCheck       = "waiting for a complete check"
	healthL1OneMoreCheck  = "waiting for one more check"
	healthL1NoNewBlock    = "waiting for a new block"
	healthOotleNoPollYet  = "no complete poll yet"
	healthOotleStale      = "polls stale"
	healthOotleNotCounted = "polls not counting"
)

// walletView records how current the gateway's view of one chain's wallet is.
type walletView struct {
	mu sync.Mutex
	// checkedAt is the time the wallet has been checked up to: an invoice whose
	// deadline plus the margin (for Ootle, the larger of the margin and the list
	// lag) is before it is no longer held. For Ootle it is the start of the last
	// complete poll that counted (outside the daemon's recovery window); for layer
	// 1 without height checks, the start of the last complete, healthy pass; for
	// layer 1 it is the start of the first pass of the rule at the top of this
	// file.
	checkedAt time.Time

	// Layer 1 only.
	firstPass    time.Time // start of the first pass noted since the gateway started
	lastPass     time.Time // start of the latest pass noted
	readAt       time.Time // start of the latest pass that read the wallet's height
	height       uint64    // the height it read; 0 until one is read
	heightSince  time.Time // start of the first pass that read that height
	healthySince time.Time // start of the current run of healthy passes; zero outside one
	riseFrom     time.Time // a rise waiting to be confirmed: the pass before it...
	riseSeen     time.Time // ...and the pass that saw it; zero when none is waiting
	creditedAt   time.Time // start of the pass that last moved checkedAt
	problem      string    // why the latest pass did not count; "" when it was healthy
	problemKind  string    // its kind (problemIncomplete and so on)
	announced    string    // kind of the problem last logged; "" when none is outstanding

	// Ootle only.
	polled      bool          // an OotlePoller checks this wallet (NewOotlePoller)
	listLag     time.Duration // WithOotleListLag
	completedAt time.Time     // when the last complete poll finished, whether it counted or not
	// uncountedSince is the start of the first complete poll since the last one
	// that counted (the daemon is in its recovery window); zero when the last
	// complete poll counted.
	uncountedSince time.Time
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
// DefaultWalletStaleAfter and DefaultWalletRecoveryDelay in production. A
// staleAfter of 0 turns every layer-1 height check off (for tests and tools with
// no chain to watch): a complete pass on an online wallet then counts on its own,
// once the wallet has looked healthy for recoveryDelay. status, if not nil,
// supplies the layer-1 wallet's online state and height for the checks; without
// it the height comes from the confirmation-depth tip function and the wallet is
// assumed online.
func (w *Watcher) WithExpiryGate(status WalletStatusFunc, margin, staleAfter, recoveryDelay time.Duration) *Watcher {
	w.gate = expiryGate{enabled: true, margin: margin, staleAfter: staleAfter, recoveryDelay: recoveryDelay}
	w.walletStatus = status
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

// WalletCheckedAt returns the time chain's wallet has been checked up to: an
// invoice whose deadline plus the margin is before it is no longer held for a
// wallet check. It is the zero time if no check has counted since the gateway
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
//
// That includes an Ootle invoice when nothing polls the Ootle wallet (Ootle was
// switched off while the invoice was open): nothing can show it unpaid, so it is
// held until Ootle is configured again (or it is closed another way, such as a
// cancel, which gives up on any payment already made). The gateway reports such
// invoices at startup and in GET /health (cmd/gateway's ootleOff).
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
	margin := w.gate.margin
	if v.listLag > margin {
		// Ootle: an output committed before the deadline may take this long
		// to be listed (WithOotleListLag).
		margin = v.listLag
	}
	return !v.checkedAt.After(deadline.Add(margin))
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

// noteL1Pass records the outcome of one Reconcile pass that started at start and
// read the wallet's state as status (known is false when there was nothing to
// read it from). problem is "" when the wallet answered every lookup and every
// result was recorded; otherwise it says what went wrong.
func (w *Watcher) noteL1Pass(start time.Time, status WalletStatus, known bool, problem string) {
	v := &w.l1View
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.firstPass.IsZero() {
		v.firstPass = start
	}

	kind := ""
	switch {
	case problem != "":
		kind = problemIncomplete
	case known && status.ScannedHeight == 0:
		problem, kind = "the wallet reports no chain height yet", problemNoHeight
	case known && !status.Online:
		problem, kind = "the wallet reports no working connection to its base node", problemOffline
	}

	if !start.After(v.lastPass) {
		// Passes can overlap (the periodic check and a reconnect's catch-up).
		// This one started before a pass already noted: its height reading is
		// older than what is known, and a healthy outcome says nothing about the
		// wallet after the later pass started, so it is ignored. A failure still
		// counts, as it may have happened after the later pass started.
		if problem != "" {
			w.l1Problem(v, kind, problem)
		}
		return
	}
	v.lastPass = start

	heights := known && w.gate.staleAfter > 0
	prevAt, prev := v.readAt, v.height
	if known && status.ScannedHeight > 0 {
		if problem == "" && heights {
			problem, kind = w.l1HeightProblem(v, start, status.ScannedHeight)
		}
		if status.ScannedHeight != v.height {
			v.heightSince = start
		}
		v.readAt, v.height = start, status.ScannedHeight
	}
	if problem != "" {
		w.l1Problem(v, kind, problem)
		return
	}

	v.problem, v.problemKind = "", ""
	if v.healthySince.IsZero() {
		v.healthySince = start
	}
	settledAt := v.healthySince.Add(w.gate.recoveryDelay)
	if !heights {
		if !start.Before(settledAt) {
			w.l1Credit(v, start, start)
		}
		return
	}
	// Step 3 of the rule: a rise seen at least the margin before this pass is
	// confirmed, and this pass has looked up every open invoice.
	if !v.riseSeen.IsZero() && !start.Before(v.riseSeen.Add(w.gate.margin)) {
		w.l1Credit(v, start, v.riseFrom)
		v.riseSeen = time.Time{}
	}
	// Steps 1 and 2: the height rose since the previous pass, which was in this
	// run and started after the run had lasted the recovery delay (so it was a
	// healthy pass). While a rise is waiting, a newer one is not recorded: the
	// waiting one is confirmed sooner, and the next rise after it is recorded
	// then.
	if v.riseSeen.IsZero() && status.ScannedHeight > prev && !prevAt.IsZero() && !prevAt.Before(settledAt) {
		v.riseFrom, v.riseSeen = prevAt, start
	}
}

// l1HeightProblem judges a height reading against the one before it (see the
// comment at the top of this file). Called with v.mu held, before the reading is
// recorded.
func (w *Watcher) l1HeightProblem(v *walletView, start time.Time, height uint64) (problem, kind string) {
	prevAt, prev := v.readAt, v.height
	elapsed := start.Sub(prevAt)
	switch {
	case prev == 0:
		// The first height this process reads: nothing to compare it with.
	case height < prev:
		return fmt.Sprintf("the wallet's scanned height went down from block %d to %d (it is rescanning, or the chain reorganised)", prev, height), problemWentDown
	case height-prev > catchUpAllowance(elapsed):
		return fmt.Sprintf("the wallet is catching up: its scanned height rose %d blocks in %s, faster than the chain makes them", height-prev, roundForLog(elapsed)), problemCatchingUp
	case height == prev && start.Sub(v.heightSince) > w.gate.staleAfter:
		return "the wallet's scanned height has stayed at block " + uitoa(prev) + " since at least " + v.heightSince.UTC().Format(time.RFC3339) + " (stuck)", problemStuck
	}
	return "", ""
}

// roundForLog rounds a duration to seconds, or to milliseconds below a second
// (overlapping passes can start a moment apart).
func roundForLog(d time.Duration) time.Duration {
	if d < time.Second {
		return d.Round(time.Millisecond)
	}
	return d.Round(time.Second)
}

// catchUpAllowance is how many blocks the wallet's height may rise by over
// elapsed before it counts as catching up.
func catchUpAllowance(elapsed time.Duration) uint64 {
	if elapsed < 0 {
		elapsed = 0
	}
	return uint64(elapsed/walletBlockTarget) + walletCatchUpSlack
}

// l1Problem records a pass that does not count: the run of healthy passes ends,
// and a rise waiting to be confirmed is dropped. It logs the problem when it
// starts and when its kind changes. Called with v.mu held.
func (w *Watcher) l1Problem(v *walletView, kind, problem string) {
	v.problem, v.problemKind = problem, kind
	v.healthySince = time.Time{}
	v.riseSeen = time.Time{}
	if !w.gate.enabled {
		return
	}
	switch v.announced {
	case kind:
		return
	case "":
		log.Printf("eventwatcher: layer-1 wallet check incomplete: %s — unpaid layer-1 invoices past their deadline are held open until the wallet has been checked again", problem)
	default:
		log.Printf("eventwatcher: layer-1 wallet check still incomplete, now because %s", problem)
	}
	v.announced = kind
}

// l1Credit moves the time layer 1 has been checked up to forward to upTo, as of
// the pass that started at start. Called with v.mu held.
func (w *Watcher) l1Credit(v *walletView, start, upTo time.Time) {
	if !upTo.After(v.checkedAt) {
		return
	}
	v.checkedAt, v.creditedAt = upTo, start
	if v.announced != "" && w.gate.enabled {
		log.Printf("eventwatcher: layer-1 wallet checks are complete again; expiry of layer-1 invoices resumes")
	}
	v.announced = ""
}

// l1Waiting says what the layer-1 view is waiting for before its checks count
// again, for the log and GET /health, and what kind of wait that is
// (HealthError.Kind). Called with v.mu held.
func (w *Watcher) l1Waiting(v *walletView) (waiting, kind string) {
	switch {
	case v.problem != "":
		return v.problem, v.problemKind
	case v.lastPass.IsZero():
		return "no wallet check has run yet", healthL1NoCheckYet
	case !v.healthySince.IsZero() && v.lastPass.Before(v.healthySince.Add(w.gate.recoveryDelay)):
		return fmt.Sprintf("the wallet has looked healthy since %s; its checks count once it has for %s", v.healthySince.UTC().Format(time.RFC3339), w.gate.recoveryDelay), healthL1Settling
	case v.readAt.IsZero() || w.gate.staleAfter <= 0:
		return "waiting for a complete wallet check", healthL1NoCheck
	case !v.riseSeen.IsZero():
		return fmt.Sprintf("the wallet took in a new block (it is at block %d); waiting for one more check", v.height), healthL1OneMoreCheck
	default:
		return fmt.Sprintf("waiting for the wallet to take in a new block (it has been at block %d since %s)", v.height, v.heightSince.UTC().Format(time.RFC3339)), healthL1NoNewBlock
	}
}

// L1CheckOverdue reports, for GET /health, whether no layer-1 wallet check has
// counted for expiry for longer than walletCheckOverdueFactor times the
// stuck-height limit, counting from the gateway's first check if none has. While
// that is so, layer-1 invoices past their deadline are held open and new layer-1
// payments may be going unseen, and the error (a *HealthError whose Kind is the
// reason the checks are not counting) says since when and why. It is nil
// before the first check, and always when the expiry gate or its height checks
// are off.
func (w *Watcher) L1CheckOverdue(now time.Time) error {
	if !w.gate.enabled || w.gate.staleAfter <= 0 {
		return nil
	}
	v := &w.l1View
	v.mu.Lock()
	defer v.mu.Unlock()
	since := v.creditedAt
	if since.IsZero() {
		since = v.firstPass
	}
	if since.IsZero() || now.Sub(since) <= walletCheckOverdueFactor*w.gate.staleAfter {
		return nil
	}
	checked := "none since the gateway started"
	if !v.checkedAt.IsZero() {
		checked = "the last counted up to " + v.checkedAt.UTC().Format(time.RFC3339)
	}
	waiting, kind := w.l1Waiting(v)
	return &HealthError{Kind: kind, Err: fmt.Errorf("no layer-1 wallet check has counted for expiry since %s (%s ago; %s): %s", since.UTC().Format(time.RFC3339), now.Sub(since).Round(time.Second), checked, waiting)}
}

// WithOotleListLag tells the watcher how long the Ootle wallet daemon may take to
// list an output after it commits: DefaultOotleListLag in production; zero (the
// default) assumes it lists every output at once. Ootle polls then date a new
// output that much before the start of the last poll that did not list it; expiry
// of an Ootle invoice waits until a poll that started at least that long (and at
// least the expiry gate's margin) after the deadline has completed; and after a
// poll in which the daemon did not answer, or after the gateway starts, polls
// count only once it has answered for that long, so a restarted daemon can finish
// scanning for what it missed (see OotlePoller.Poll).
func (w *Watcher) WithOotleListLag(lag time.Duration) *Watcher {
	w.ootleView.mu.Lock()
	w.ootleView.listLag = lag
	w.ootleView.mu.Unlock()
	return w
}

// OotleListLag returns the list lag set with WithOotleListLag.
func (w *Watcher) OotleListLag() time.Duration {
	w.ootleView.mu.Lock()
	defer w.ootleView.mu.Unlock()
	return w.ootleView.listLag
}

// OotlePollHealth reports whether the Ootle poller can be trusted at now, for GET
// /health and for issuing Ootle invoices. A complete poll must have finished within
// staleAfter: it is measured from when the poll finished, not when it started, so
// polls slower than the poll interval do not make a working poller look stale.
// And if complete polls have stopped counting because the daemon keeps failing
// before it has answered for the list lag (WithOotleListLag), they must not have
// been doing so for longer than staleAfter plus the list lag: overdue Ootle
// invoices are held open all that time, which must not look healthy. A failure is
// a *HealthError, whose Kind says which of these it is.
func (w *Watcher) OotlePollHealth(now time.Time, staleAfter time.Duration) error {
	v := &w.ootleView
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.completedAt.IsZero() {
		return &HealthError{Kind: healthOotleNoPollYet, Err: errors.New("ootle: no complete poll of the Ootle wallet daemon yet")}
	}
	if age := now.Sub(v.completedAt); age > staleAfter {
		return &HealthError{Kind: healthOotleStale, Err: fmt.Errorf("ootle: no complete poll of the Ootle wallet daemon since %s (%s ago)", v.completedAt.UTC().Format(time.RFC3339), age.Round(time.Second))}
	}
	if !v.uncountedSince.IsZero() {
		if age := now.Sub(v.uncountedSince); age > staleAfter+v.listLag {
			return &HealthError{Kind: healthOotleNotCounted, Err: fmt.Errorf("ootle: Ootle polls have not counted since %s (%s ago): the wallet daemon keeps failing before it has answered for %s in a row, so Ootle invoices past their deadline are held open", v.uncountedSince.UTC().Format(time.RFC3339), age.Round(time.Second), v.listLag)}
		}
	}
	return nil
}

// noteOotlePoll records a complete Ootle poll that ran from start to end. counts
// is false while the daemon is in its recovery window: the poll shows the daemon is
// answering, but not yet that it has found everything.
func (w *Watcher) noteOotlePoll(start, end time.Time, counts bool) {
	v := &w.ootleView
	v.mu.Lock()
	defer v.mu.Unlock()
	if end.After(v.completedAt) {
		v.completedAt = end
	}
	if !counts {
		if v.uncountedSince.IsZero() {
			v.uncountedSince = start
		}
		return
	}
	v.uncountedSince = time.Time{}
	if start.After(v.checkedAt) {
		v.checkedAt = start
	}
}

// waitingFor says what chain's wallet view is waiting for, for the expiry sweep's
// "held" line.
func (w *Watcher) waitingFor(chain string) string {
	if chain == invoice.ChainOotle {
		v := &w.ootleView
		v.mu.Lock()
		defer v.mu.Unlock()
		return w.ootleWaiting(v)
	}
	v := &w.l1View
	v.mu.Lock()
	defer v.mu.Unlock()
	waiting, _ := w.l1Waiting(v)
	return waiting
}

// ootleWaiting says what the Ootle view is waiting for before a held invoice can
// be released: the Ootle counterpart of l1Waiting. Called with v.mu held.
func (w *Watcher) ootleWaiting(v *walletView) string {
	switch {
	case !v.polled:
		return "Ootle is not configured on this gateway (TARIPAY_OOTLE_WALLETD_URL is not set), so nothing checks the Ootle wallet: set it again (cancelling the invoices instead gives up on any payment their customers have already made; see the startup WARNING)"
	case !v.uncountedSince.IsZero():
		return fmt.Sprintf("Ootle polls complete but have not counted since %s: the wallet daemon has only just answered again, and its polls count once it has answered for %s", v.uncountedSince.UTC().Format(time.RFC3339), v.listLag)
	case v.completedAt.IsZero():
		return "no complete poll of the Ootle wallet daemon yet"
	default:
		return fmt.Sprintf("waiting for a complete poll that started at least %s after the deadline (the last complete poll finished at %s)", max(w.gate.margin, v.listLag), v.completedAt.UTC().Format(time.RFC3339))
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
// the numbers change, and every heldLogEvery while they do not. Each line says
// what the chain's wallet view is waiting for.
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
		log.Printf("eventwatcher: expiry: holding %d %s invoice(s) open past their deadline until the wallet has been checked again (checked up to: %s; now: %s)", n, chain, last, w.waitingFor(chain))
	}
}
