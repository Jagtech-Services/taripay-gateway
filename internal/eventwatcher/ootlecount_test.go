package eventwatcher

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/walletd"
	"github.com/google/uuid"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/webhook"
)

// mustLedgerRow is ledgerRowOf for inv, failing the test if the ledger has no row
// for txID.
func mustLedgerRow(t *testing.T, store *invoice.Store, inv *invoice.Invoice, txID string) *invoice.LedgerRow {
	t.Helper()
	row := ledgerRowOf(t, store, inv.ID, txID)
	if row == nil {
		t.Fatalf("no ledger row for %s, want one", txID)
	}
	return row
}

// TestDecideOotle is the counting rule, row by row: an output is decided when it
// is first seen, a confirmed row is never taken back, and a rejected one is never
// promoted.
func TestDecideOotle(t *testing.T) {
	inv := &invoice.Invoice{ID: uuid.MustParse("6f1c2a4e-9b7d-4c3a-8e2f-1a2b3c4d5e6f"), OrderRef: "order-1"}
	resource := ootle.NativeTariResourceAddress
	output := func(status walletd.OutputStatus, onChain bool, edit ...func(*walletd.UTXO)) walletd.UTXO {
		o := out("utxo-1", 1000, inv.PaymentID, status, onChain)
		for _, e := range edit {
			e(&o)
		}
		return o
	}
	script := func(o *walletd.UTXO) { o.Auth = testAuth(ootle.SpendAuthScript) }
	frozen := func(o *walletd.UTXO) { o.IsFrozen = true }
	var (
		clean     = output(walletd.OutputUnspent, true)
		locked    = output(walletd.OutputLockedForSpend, true)
		pending   = output(walletd.OutputLockedUnconfirmed, false)
		pendingOn = output(walletd.OutputLockedUnconfirmed, true)
		offChain  = output(walletd.OutputUnspent, false)
		invalid   = output(walletd.OutputInvalid, true)
		burnt     = output(walletd.OutputBurnt, true)
		spent     = output(walletd.OutputSpent, true)
		spentPlus = output(walletd.OutputSpent, true, script)
		frozenOut = output(walletd.OutputUnspent, true, frozen)
		scriptOut = output(walletd.OutputUnspent, true, script)
		unknown   = output("SomethingNew", true)
		empty     = output("", true)
		unknownSc = output("SomethingNew", true, script)
	)
	row := func(status, walletStatus string) *invoice.LedgerRow {
		return &invoice.LedgerRow{Status: status, WalletStatus: walletStatus}
	}
	var (
		seenRow         = row(invoice.StatusSeen, "ootle output LockedUnconfirmed, on chain: false")
		countedHeld     = row(invoice.StatusConfirmed, "ootle output Unspent, on chain: true")
		countedLocked   = row(invoice.StatusConfirmed, "ootle output LockedForSpend, on chain: true")
		countedSpent    = row(invoice.StatusConfirmed, "ootle output Spent, on chain: true")
		countedRefused  = row(invoice.StatusConfirmed, "ootle output Unspent, on chain: true, NOT COUNTED: it is frozen: nobody can spend it until the resource's issuer unfreezes it")
		rejectedInvalid = row(invoice.StatusRejected, "ootle output Invalid, on chain: true, NOT COUNTED: the wallet marked it Invalid")
		unknownRow      = row("refunded", "")
	)
	const (
		none          = ""
		notCounted    = "PAYMENT NOT COUNTED: invoice "
		firstSpent    = "before the gateway saw it Unspent on chain"
		countedBefore = "PAYMENT COUNTED BEFORE THIS CHECK: invoice "
		sticky        = "that the gateway refused when it first saw it"
		notYet        = "OOTLE OUTPUT NOT COUNTED YET: invoice "
		unknownLedger = "which this release does not know; it is left as it is"
	)
	skip := "skip"
	for _, tc := range []struct {
		name   string
		o      walletd.UTXO
		row    *invoice.LedgerRow
		want   string // the ledger status recorded, or skip
		report string // a substring of the report, or none
	}{
		{"first seen clean on chain", clean, nil, invoice.StatusConfirmed, none},
		{"first seen LockedForSpend on chain", locked, nil, invoice.StatusConfirmed, none},
		{"first seen LockedUnconfirmed", pending, nil, invoice.StatusSeen, none},
		{"first seen LockedUnconfirmed on chain", pendingOn, nil, invoice.StatusSeen, none},
		{"first seen off chain", offChain, nil, invoice.StatusSeen, none},
		{"first seen Invalid", invalid, nil, invoice.StatusRejected, notCounted},
		{"first seen burnt", burnt, nil, invoice.StatusRejected, notCounted},
		{"first seen Spent", spent, nil, invoice.StatusRejected, firstSpent},
		{"first seen Spent with another problem", spentPlus, nil, invoice.StatusRejected, notCounted},
		{"first seen frozen", frozenOut, nil, invoice.StatusRejected, notCounted},
		{"first seen payer-spendable", scriptOut, nil, invoice.StatusRejected, notCounted},
		{"first seen with an unknown status", unknown, nil, invoice.StatusSeen, notYet},
		{"first seen with no status", empty, nil, invoice.StatusSeen, notYet},
		{"first seen with an unknown status and another problem", unknownSc, nil, invoice.StatusRejected, notCounted},

		{"seen, then clean on chain", clean, seenRow, invoice.StatusConfirmed, none},
		{"seen, then still pending", pending, seenRow, invoice.StatusSeen, none},
		{"seen, then LockedUnconfirmed on chain", pendingOn, seenRow, invoice.StatusSeen, none},
		{"seen, then Invalid", invalid, seenRow, invoice.StatusRejected, notCounted},
		{"seen, then Spent", spent, seenRow, invoice.StatusRejected, firstSpent},
		{"seen, then an unknown status", unknown, seenRow, invoice.StatusSeen, notYet},

		{"counted, still clean", clean, countedHeld, invoice.StatusConfirmed, none},
		{"counted, then moved by the merchant", spent, countedHeld, skip, none},
		{"counted LockedForSpend, then moved", spent, countedLocked, skip, none},
		{"counted while Spent by an older release", spent, countedSpent, skip, countedBefore},
		{"counted with a problem by an older release, then moved", spent, countedRefused, skip, countedBefore},
		{"counted, then frozen", frozenOut, countedHeld, skip, countedBefore},
		{"counted, then Invalid", invalid, countedHeld, skip, countedBefore},
		{"counted, then burnt", burnt, countedHeld, skip, countedBefore},
		{"counted, then Spent with another problem", spentPlus, countedHeld, skip, countedBefore},
		{"counted, then an unknown status", unknown, countedHeld, skip, countedBefore},

		{"rejected, now clean", clean, rejectedInvalid, skip, sticky},
		{"rejected, now an unknown status", unknown, rejectedInvalid, skip, sticky},
		{"rejected, now Spent", spent, rejectedInvalid, invoice.StatusRejected, notCounted},
		{"rejected, still Invalid", invalid, rejectedInvalid, invoice.StatusRejected, notCounted},

		{"unknown ledger status", clean, unknownRow, skip, unknownLedger},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := sightOotle(tc.o, resource)
			d, report := decideOotle(s, inv, tc.row)
			got := d.txStatus
			if d.skip {
				got = skip
				if d.txStatus != "" || d.walletStatus != "" {
					t.Errorf("a skip also names %+v", d)
				}
			} else if d.walletStatus != s.walletStatus() {
				t.Errorf("wallet status recorded = %q, want %q", d.walletStatus, s.walletStatus())
			}
			if got != tc.want {
				t.Errorf("decision = %s, want %s (sighting %+v, row %+v)", got, tc.want, s, tc.row)
			}
			switch {
			case tc.report == none && report != "":
				t.Errorf("report = %q, want none", report)
			case tc.report != none && !strings.Contains(report, tc.report):
				t.Errorf("report = %q, want it to contain %q", report, tc.report)
			}
			if tc.report != firstSpent && strings.Contains(report, firstSpent) {
				t.Errorf("report = %q, want no first-seen-Spent text", report)
			}
			if report != "" && !strings.Contains(report, "NEEDS MANUAL REVIEW") {
				t.Errorf("report %q does not ask for review", report)
			}
		})
	}
}

// sightOotle marks an output whose only problem is its status: Spent, or a status
// this release does not know. Spent, Invalid and Burnt are statuses it knows.
func TestSightOotle(t *testing.T) {
	for _, tc := range []struct {
		status                 walletd.OutputStatus
		auth                   ootle.SpendAuthKind
		spentOnly, unknownOnly bool
	}{
		{walletd.OutputUnspent, ootle.SpendAuthKey, false, false},
		{walletd.OutputLockedForSpend, ootle.SpendAuthKey, false, false},
		{walletd.OutputLockedUnconfirmed, ootle.SpendAuthKey, false, false},
		{walletd.OutputSpent, ootle.SpendAuthKey, true, false},
		{walletd.OutputInvalid, ootle.SpendAuthKey, false, false},
		{walletd.OutputBurnt, ootle.SpendAuthKey, false, false},
		{"SomethingNew", ootle.SpendAuthKey, false, true},
		{"", ootle.SpendAuthKey, false, true},
		{"unspent", ootle.SpendAuthKey, false, true},
		{walletd.OutputSpent, ootle.SpendAuthScript, false, false},
		{"SomethingNew", ootle.SpendAuthScript, false, false},
	} {
		o := out("utxo-1", 1000, "", tc.status, true)
		o.Auth = testAuth(tc.auth)
		s := sightOotle(o, ootle.NativeTariResourceAddress)
		if s.spentOnly != tc.spentOnly || s.unknownOnly != tc.unknownOnly {
			t.Errorf("status %q, auth %s: spentOnly = %t, unknownOnly = %t; want %t, %t", tc.status, tc.auth, s.spentOnly, s.unknownOnly, tc.spentOnly, tc.unknownOnly)
		}
		// The status is checked before the spend authorization, and named.
		wantProblem := map[walletd.OutputStatus]string{
			walletd.OutputSpent:   "it is Spent: ",
			walletd.OutputInvalid: "the wallet marked it Invalid: ",
			walletd.OutputBurnt:   "it is burnt: ",
			"SomethingNew":        `its status "SomethingNew" is not one`,
			"":                    `its status "" is not one`,
			"unspent":             `its status "unspent" is not one`,
		}[tc.status]
		if wantProblem == "" && tc.auth != ootle.SpendAuthKey {
			wantProblem = "its spend authorization is "
		}
		if !strings.HasPrefix(s.problem, wantProblem) || (wantProblem == "") != (s.problem == "") {
			t.Errorf("status %q, auth %s: problem = %q, want it to start %q", tc.status, tc.auth, s.problem, wantProblem)
		}
	}
}

// The wallet's status text the rule reads back: only a row confirmed while the
// wallet held the output as the account's own, with no problem, is one the
// merchant can have moved since.
func TestCountedWhileHeld(t *testing.T) {
	for ws, want := range map[string]bool{
		"ootle output Unspent, on chain: true":           true,
		"ootle output LockedForSpend, on chain: true":    true,
		"ootle output LockedUnconfirmed, on chain: true": true,
		"ootle output Spent, on chain: true":             false,
		"ootle output Burnt, on chain: true":             false,
		"ootle output Unspent, on chain: true, NOT COUNTED: it is frozen: nobody can spend it until the resource's issuer unfreezes it": false,
		"ootle output UnspentX, on chain: true": false,
		"":                                      false,
	} {
		if got := countedWhileHeld(ws); got != want {
			t.Errorf("countedWhileHeld(%q) = %t, want %t", ws, got, want)
		}
	}
}

// B1: a payer pays with a key they hold. The wallet stores the output as Invalid;
// once the payer spends it back, it lists it as Spent. Neither must pay: not the
// first invoice, whose output is seen Invalid and then Spent, then again by a
// restarted gateway; nor the second, whose output the payer spends back before
// the gateway's first look, so that it is first seen Spent.
func TestOotlePoll_PayerKeyOutputSpentBackNeverPays(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	logs := captureLog(t)
	first := ootleInvoice(t, store, "order-payer-key-1", 1000)
	second := ootleInvoice(t, store, "order-payer-key-2", 1000)
	wallet := &walletOutputs{outputs: []walletd.UTXO{
		out("utxo-payer-1", 1000, first.PaymentID, walletd.OutputInvalid, true),
		out("utxo-payer-2", 1000, second.PaymentID, walletd.OutputSpent, true),
	}}
	p := w.NewOotlePoller(wallet.list).WithResource(ootle.NativeTariResourceAddress)

	mustPoll(t, p, 2)
	wallet.outputs[0].Status = walletd.OutputSpent
	mustPoll(t, p, 1)
	mustPoll(t, w.NewOotlePoller(wallet.list).WithResource(ootle.NativeTariResourceAddress), 2)

	for _, inv := range []*invoice.Invoice{first, second} {
		if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusPending || got.AmountReceivedUTari != 0 {
			t.Errorf("invoice %s: Status = %q, received = %d; want pending, 0", inv.OrderRef, got.Status, got.AmountReceivedUTari)
		}
	}
	for label, inv := range map[string]*invoice.Invoice{"utxo-payer-1": first, "utxo-payer-2": second} {
		if row := mustLedgerRow(t, store, inv, txID(label)); row.Status != invoice.StatusRejected || !strings.HasPrefix(row.WalletStatus, "ootle output Spent, on chain: true, NOT COUNTED: it is Spent: ") {
			t.Errorf("%s: ledger row %+v, want rejected as Spent", label, row)
		}
	}
	text := logs.String()
	if !strings.Contains(text, "PAYMENT NOT COUNTED: invoice "+first.ID.String()) {
		t.Errorf("the Invalid output was not reported:\n%s", text)
	}
	if !strings.Contains(text, "PAYMENT NOT COUNTED: invoice "+second.ID.String()) || !strings.Contains(text, "before the gateway saw it Unspent on chain") {
		t.Errorf("the output first seen Spent was not reported as such:\n%s", text)
	}
	wantWebhooks()
}

// D1: a burnt output never pays.
func TestOotlePoll_BurntOutputNeverPays(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	logs := captureLog(t)
	inv := ootleInvoice(t, store, "order-burnt", 1000)
	wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-burnt", 1000, inv.PaymentID, walletd.OutputBurnt, true)}}
	mustPoll(t, w.NewOotlePoller(wallet.list), 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusPending || got.AmountReceivedUTari != 0 {
		t.Errorf("Status = %q, received = %d; want pending, 0", got.Status, got.AmountReceivedUTari)
	}
	if !strings.Contains(logs.String(), "PAYMENT NOT COUNTED: invoice "+inv.ID.String()) || !strings.Contains(logs.String(), "because it is burnt") {
		t.Errorf("the burnt output was not reported:\n%s", logs.String())
	}
	if row := mustLedgerRow(t, store, inv, txID("utxo-burnt")); row.Status != invoice.StatusRejected || !strings.Contains(row.WalletStatus, "NOT COUNTED: it is burnt") {
		t.Errorf("ledger row %+v, want rejected as burnt", row)
	}
	wantWebhooks()
}

// An output in a status this release does not know (a newer wallet daemon's, or
// none) neither pays nor is refused: it is recorded as seen, with the reason in
// its wallet status, and counted once the wallet lists it in a status the gateway
// knows. Refused, it would stay refused for good, and its invoice expire unpaid.
func TestOotlePoll_UnknownStatusIsNotCountedUntilKnown(t *testing.T) {
	for _, status := range []walletd.OutputStatus{"SomethingNew", ""} {
		t.Run("status "+string(status), func(t *testing.T) {
			store, w, wantWebhooks := ootleStores(t)
			logs := captureLog(t)
			inv := ootleInvoice(t, store, "order-unknown-status", 1000)
			wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-new", 1000, inv.PaymentID, status, true)}}
			p := w.NewOotlePoller(wallet.list)

			mustPoll(t, p, 1)
			mustPoll(t, p, 0)
			if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusSeen || got.AmountReceivedUTari != 0 {
				t.Errorf("unknown status: Status = %q, received = %d; want seen, 0", got.Status, got.AmountReceivedUTari)
			}
			if row := mustLedgerRow(t, store, inv, txID("utxo-new")); row.Status != invoice.StatusSeen || !strings.Contains(row.WalletStatus, "NOT COUNTED: its status") {
				t.Errorf("ledger row %+v, want seen with the reason", row)
			}
			if n := strings.Count(logs.String(), "OOTLE OUTPUT NOT COUNTED YET: invoice "+inv.ID.String()); n != 1 {
				t.Errorf("reported %d time(s), want once:\n%s", n, logs.String())
			}

			wallet.outputs[0].Status = walletd.OutputUnspent
			mustPoll(t, p, 1)
			if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
				t.Errorf("then Unspent: Status = %q, received = %d; want confirmed, 1000", got.Status, got.AmountReceivedUTari)
			}
			wantWebhooks(EventPaymentSeen, EventPaymentConfirmed)
		})
	}
	t.Run("then refused", func(t *testing.T) {
		store, w, _ := ootleStores(t)
		inv := ootleInvoice(t, store, "order-unknown-then-spent", 1000)
		wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-new", 1000, inv.PaymentID, "SomethingNew", true)}}
		p := w.NewOotlePoller(wallet.list)
		mustPoll(t, p, 1)
		wallet.outputs[0].Status = walletd.OutputSpent
		mustPoll(t, p, 1)
		if row := mustLedgerRow(t, store, inv, txID("utxo-new")); row.Status != invoice.StatusRejected {
			t.Errorf("ledger row %+v, want rejected", row)
		}
		if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusPending || got.AmountReceivedUTari != 0 {
			t.Errorf("Status = %q, received = %d; want pending, 0", got.Status, got.AmountReceivedUTari)
		}
	})
}

// A guard: the merchant moving a payment the gateway counted is not a payment
// taken back, and logs nothing, now or after a restart.
func TestOotlePoll_MerchantMovingACountedPaymentIsSilent(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	logs := captureLog(t)
	inv := ootleInvoice(t, store, "order-moved", 1000)
	wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-moved", 1000, inv.PaymentID, walletd.OutputUnspent, true)}}
	p := w.NewOotlePoller(wallet.list)
	mustPoll(t, p, 1)
	wallet.outputs[0].Status = walletd.OutputSpent
	mustPoll(t, p, 1)
	mustPoll(t, w.NewOotlePoller(wallet.list), 1)

	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Errorf("Status = %q, received = %d; want confirmed, 1000", got.Status, got.AmountReceivedUTari)
	}
	if row := mustLedgerRow(t, store, inv, txID("utxo-moved")); row.Status != invoice.StatusConfirmed || row.WalletStatus != "ootle output Unspent, on chain: true" {
		t.Errorf("ledger row %+v, want confirmed as it was counted", row)
	}
	for _, wrong := range []string{"PAYMENT COUNTED BEFORE", "NOT COUNTED", "NEEDS MANUAL REVIEW"} {
		if strings.Contains(logs.String(), wrong) {
			t.Errorf("the log says %q:\n%s", wrong, logs.String())
		}
	}
	wantWebhooks(EventPaymentConfirmed)
}

// A row an older release confirmed while the output was Spent (B1 or D1) stays
// counted, and is reported once per run for review.
func TestOotlePoll_OutputCountedWhileSpentIsReported(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	ctx := context.Background()
	inv := ootleInvoice(t, store, "order-counted-spent", 1000)
	// What a release before this rule recorded for an output first seen Spent.
	if _, err := w.applyChainTransaction(ctx, invoice.ChainOotle, inv.PaymentID, txID("utxo-old"), invoice.StatusConfirmed, "ootle output Spent, on chain: true", 1000, time.Time{}); err != nil {
		t.Fatalf("record as an older release did: %v", err)
	}
	wantWebhooks(EventPaymentConfirmed)
	logs := captureLog(t)
	wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-old", 1000, inv.PaymentID, walletd.OutputSpent, true)}}
	p := w.NewOotlePoller(wallet.list)
	mustPoll(t, p, 1)
	mustPoll(t, p, 0)

	if n := strings.Count(logs.String(), "PAYMENT COUNTED BEFORE THIS CHECK: invoice "+inv.ID.String()); n != 1 {
		t.Errorf("reported %d time(s), want once:\n%s", n, logs.String())
	}
	if row := mustLedgerRow(t, store, inv, txID("utxo-old")); row.Status != invoice.StatusConfirmed {
		t.Errorf("ledger row %+v, want still confirmed", row)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Errorf("Status = %q, received = %d; want confirmed, 1000", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventPaymentConfirmed)
}

// The poller feeds an output through the ledger again when it is frozen or
// unfrozen, whatever its status. The problem CreditProblem names first does not
// change when an output listed Spent, Invalid or in a status this release does not
// know is frozen, but decideOotle's decision can: a counted payment listed Spent
// is the merchant's to move, one listed Spent and frozen is reported.
func TestOotlePoller_FreezingAnOutputIsAChange(t *testing.T) {
	p := NewWatcher(nil, nil, nil, "", nil).NewOotlePoller(nil).WithResource(ootle.NativeTariResourceAddress)
	const tag = "6f1c2a4e-9b7d-4c3a-8e2f-1a2b3c4d5e6f"
	for _, status := range []walletd.OutputStatus{walletd.OutputUnspent, walletd.OutputSpent, walletd.OutputInvalid, "SomethingNew"} {
		o := out("utxo-"+string(status), 1000, tag, status, true)
		remember := func() {
			p.applied[o.Address.ID.String()] = outputState(o, sightOotle(o, p.resource).problem)
		}
		remember()
		if p.wanted(&o) {
			t.Errorf("%s, as it was fed through: wanted again", status)
		}
		o.IsFrozen = true
		if !p.wanted(&o) {
			t.Errorf("%s, then frozen: not wanted, want it fed through again", status)
		}
		remember()
		o.IsFrozen = false
		if !p.wanted(&o) {
			t.Errorf("%s, frozen, then unfrozen: not wanted, want it fed through again", status)
		}
	}
}

// A counted payment the wallet lists Spent and then frozen (a wallet daemon with
// indexer_trust "trust" can mark a frozen output Spent first, and set its frozen
// flag after) is reported once the wallet lists it frozen, in the same run of the
// gateway, and stays counted. Listed Spent alone, it is the merchant's to move,
// and nothing is logged.
func TestOotlePoll_CountedPaymentFrozenAfterSpentIsReported(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	logs := captureLog(t)
	inv := ootleInvoice(t, store, "order-spent-then-frozen", 1000)
	wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-spent-frozen", 1000, inv.PaymentID, walletd.OutputUnspent, true)}}
	p := w.NewOotlePoller(wallet.list)
	mustPoll(t, p, 1)
	wallet.outputs[0].Status = walletd.OutputSpent
	mustPoll(t, p, 1)
	if strings.Contains(logs.String(), "NEEDS MANUAL REVIEW") {
		t.Errorf("listed Spent: the log says NEEDS MANUAL REVIEW, want nothing logged:\n%s", logs.String())
	}

	wallet.outputs[0].IsFrozen = true
	mustPoll(t, p, 1)
	mustPoll(t, p, 0)

	if n := strings.Count(logs.String(), "PAYMENT COUNTED BEFORE THIS CHECK: invoice "+inv.ID.String()); n != 1 {
		t.Errorf("reported %d time(s), want once:\n%s", n, logs.String())
	}
	if row := mustLedgerRow(t, store, inv, txID("utxo-spent-frozen")); row.Status != invoice.StatusConfirmed || row.WalletStatus != "ootle output Unspent, on chain: true" {
		t.Errorf("ledger row %+v, want confirmed as it was counted", row)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Errorf("Status = %q, received = %d; want confirmed, 1000", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventPaymentConfirmed)
}

// heldOotleSetup is an overdue Ootle invoice that expiry holds for a wallet check,
// and a poller whose polls do not count until answeredFor (right after a restart),
// so that an output first seen now is held back poll after poll.
func heldOotleSetup(t *testing.T, orderRef string) (*invoice.Store, *Watcher, *invoice.Invoice, *walletOutputs, *OotlePoller, func(...string)) {
	t.Helper()
	store, w, wantWebhooks := ootleStores(t)
	ctx := context.Background()
	w.WithExpiryGate(nil, DefaultWalletCheckMargin, 0, 0).WithOotleListLag(DefaultOotleListLag)
	inv := ootleInvoice(t, store, orderRef, 1000)
	backdateCreatedAt(t, store, inv, time.Hour)
	setExpiresAt(t, store, inv, time.Now().Add(-5*time.Minute))
	if err := store.SetLastCountedOotlePoll(ctx, time.Now().Add(-30*time.Second)); err != nil {
		t.Fatalf("SetLastCountedOotlePoll() error = %v", err)
	}
	wallet := &walletOutputs{}
	return store, w, inv, wallet, w.NewOotlePoller(wallet.list), wantWebhooks
}

// restartedOotle is the gateway of heldOotleSetup after a restart: a fresh watcher
// and poller, with nothing held in memory, and the stores kept.
func restartedOotle(store *invoice.Store, list ListOotleOutputsFunc) (*Watcher, *OotlePoller) {
	w := NewWatcher(store, webhook.NewStore(store.Pool()), &spySender{}, testCallbackURL, nil).
		WithExpiryGate(nil, DefaultWalletCheckMargin, 0, 0).
		WithOotleListLag(DefaultOotleListLag)
	return w, w.NewOotlePoller(list)
}

// heldRefusals are the refusals the held-output tests make: an output the wallet
// marks Invalid, and a frozen one. Either can look clean later: an Invalid output
// the wallet validates again, a frozen one once it is unfrozen.
var heldRefusals = []struct {
	name string
	edit func(o *walletd.UTXO)
}{
	{"invalid", func(o *walletd.UTXO) { o.Status = walletd.OutputInvalid }},
	{"frozen", func(o *walletd.UTXO) { o.IsFrozen = true }},
}

// An output first seen refused while its invoice held it is recorded as rejected
// at once, not held: the invoice stays open and held, and nothing is queued. It is
// not counted when it turns clean before the invoice is decided, the expiry records
// nothing more, and no payment.late goes out.
func TestOotlePoll_HeldRefusedOutputStaysRefused(t *testing.T) {
	for _, tc := range heldRefusals {
		t.Run(tc.name, func(t *testing.T) {
			store, w, inv, wallet, p, wantWebhooks := heldOotleSetup(t, "order-held-refused-"+tc.name)
			o := out("utxo-late", 1000, inv.PaymentID, walletd.OutputUnspent, true)
			tc.edit(&o)
			wallet.outputs = []walletd.UTXO{o}
			logs := captureLog(t)
			mustPoll(t, p, 1)
			if row := mustLedgerRow(t, store, inv, txID("utxo-late")); row.Status != invoice.StatusRejected {
				t.Fatalf("ledger row %+v, want rejected at once", row)
			}
			if len(p.heldBack) != 0 {
				t.Errorf("heldBack = %v, want empty: a refusal is not held", p.heldBack)
			}
			if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusPending || got.AmountReceivedUTari != 0 {
				t.Errorf("after the refusal: Status = %q, received = %d; want pending (held), 0", got.Status, got.AmountReceivedUTari)
			}
			if !strings.Contains(logs.String(), "PAYMENT NOT COUNTED: invoice "+inv.ID.String()) {
				t.Errorf("the refusal was not reported when it was made:\n%s", logs.String())
			}
			wantWebhooks()

			// The output now looks clean: the refusal stands, and the poll that
			// sees it says so.
			wallet.outputs[0] = out("utxo-late", 1000, inv.PaymentID, walletd.OutputUnspent, true)
			mustPoll(t, p, 1)
			if !strings.Contains(logs.String(), "that the gateway refused when it first saw it") {
				t.Errorf("the refusal was not reported once the output looked clean:\n%s", logs.String())
			}
			answeredFor(p, DefaultOotleListLag)
			mustPoll(t, p, 0) // counts, and releases the invoice
			mustExpire(t, w, 1)

			if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 0 {
				t.Errorf("Status = %q, received = %d; want expired, 0", got.Status, got.AmountReceivedUTari)
			}
			if row := mustLedgerRow(t, store, inv, txID("utxo-late")); row.Status != invoice.StatusRejected {
				t.Errorf("ledger row %+v, want rejected", row)
			}
			mustPoll(t, p, 0)
			wantWebhooks(EventInvoiceExpired)
		})
	}
}

// A refusal made while its invoice held the output survives a restart of the
// gateway before the invoice is decided: the restarted gateway (nothing held in
// memory) finds it in the ledger and keeps it although the output now looks
// clean, the expiry counts nothing, and no payment.late goes out. The same for an
// output first held back as seen and refused by a later poll: nothing is held
// for it once it is refused.
func TestOotlePoll_HeldRefusalSurvivesARestart(t *testing.T) {
	for _, tc := range heldRefusals {
		for _, heldFirst := range []bool{false, true} {
			name, ref := tc.name, "order-held-refusal-restart-"+tc.name
			if heldFirst {
				name, ref = name+", held as seen first", ref+"-held-first"
			}
			t.Run(name, func(t *testing.T) {
				store, w, inv, wallet, p, wantWebhooks := heldOotleSetup(t, ref)
				o := out("utxo-late", 1000, inv.PaymentID, walletd.OutputUnspent, true)
				if heldFirst {
					o = out("utxo-late", 1000, inv.PaymentID, walletd.OutputLockedUnconfirmed, false)
					wallet.outputs = []walletd.UTXO{o}
					mustPoll(t, p, 0)
					if got := p.heldBack[txID("utxo-late")].decision.txStatus; got != invoice.StatusSeen {
						t.Fatalf("held back as %q, want seen", got)
					}
				}
				tc.edit(&o)
				wallet.outputs = []walletd.UTXO{o}
				mustPoll(t, p, 1)
				if len(p.heldBack) != 0 || len(w.held.list(inv.PaymentID)) != 0 {
					t.Errorf("heldBack = %v, held = %v; want nothing held once the output is refused", p.heldBack, w.held.list(inv.PaymentID))
				}

				w2, p2 := restartedOotle(store, wallet.list)
				wallet.outputs[0] = out("utxo-late", 1000, inv.PaymentID, walletd.OutputUnspent, true)
				logs := captureLog(t)
				mustPoll(t, p2, 1)
				answeredFor(p2, DefaultOotleListLag)
				mustPoll(t, p2, 0) // counts, and releases the invoice
				mustExpire(t, w2, 1)

				if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 0 {
					t.Errorf("Status = %q, received = %d; want expired, 0", got.Status, got.AmountReceivedUTari)
				}
				if row := mustLedgerRow(t, store, inv, txID("utxo-late")); row.Status != invoice.StatusRejected {
					t.Errorf("ledger row %+v, want rejected", row)
				}
				if !strings.Contains(logs.String(), "that the gateway refused when it first saw it") {
					t.Errorf("the restarted gateway did not report the refusal:\n%s", logs.String())
				}
				wantWebhooks(EventInvoiceExpired)
			})
		}
	}
}

// An output first seen clean while its invoice held it, that the merchant moves
// before the invoice is decided, is still counted: it was decided when first seen.
func TestOotlePoll_HeldCountedOutputMovedStaysCounted(t *testing.T) {
	store, w, inv, wallet, p, wantWebhooks := heldOotleSetup(t, "order-held-moved")
	wallet.outputs = []walletd.UTXO{out("utxo-late", 1000, inv.PaymentID, walletd.OutputUnspent, true)}
	mustPoll(t, p, 0)
	wallet.outputs[0].Status = walletd.OutputSpent
	mustPoll(t, p, 0)
	answeredFor(p, DefaultOotleListLag)
	mustPoll(t, p, 0)
	mustExpire(t, w, 1)

	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 1000 {
		t.Errorf("Status = %q, received = %d; want expired, 1000", got.Status, got.AmountReceivedUTari)
	}
	if row := mustLedgerRow(t, store, inv, txID("utxo-late")); row.Status != invoice.StatusConfirmed || row.WalletStatus != "ootle output Unspent, on chain: true" {
		t.Errorf("ledger row %+v, want confirmed as first seen", row)
	}
	wantWebhooks(EventInvoiceExpired, EventPaymentLate)
}

// The same output moved before the invoice is decided, with a restart of the
// gateway after the move: what was decided for it was never recorded, so the
// restarted gateway first sees it Spent and refuses it, the invoice expires unpaid,
// and no payment.late goes out (docs/DEPLOYMENT.md, "Ootle outputs first seen
// Spent").
func TestOotlePoll_HeldCountedOutputMovedBeforeARestartIsRefused(t *testing.T) {
	store, _, inv, wallet, p, wantWebhooks := heldOotleSetup(t, "order-held-moved-restart")
	wallet.outputs = []walletd.UTXO{out("utxo-late", 1000, inv.PaymentID, walletd.OutputUnspent, true)}
	mustPoll(t, p, 0)
	if got := p.heldBack[txID("utxo-late")].decision.txStatus; got != invoice.StatusConfirmed {
		t.Fatalf("held back as %q, want confirmed", got)
	}
	wallet.outputs[0].Status = walletd.OutputSpent

	w2, p2 := restartedOotle(store, wallet.list)
	logs := captureLog(t)
	mustPoll(t, p2, 1)
	if row := mustLedgerRow(t, store, inv, txID("utxo-late")); row.Status != invoice.StatusRejected {
		t.Fatalf("ledger row %+v, want rejected as first seen Spent", row)
	}
	if !strings.Contains(logs.String(), "before the gateway saw it Unspent on chain") {
		t.Errorf("the refusal was not reported as first seen Spent:\n%s", logs.String())
	}
	answeredFor(p2, DefaultOotleListLag)
	mustPoll(t, p2, 0) // counts, and releases the invoice
	mustExpire(t, w2, 1)

	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 0 {
		t.Errorf("Status = %q, received = %d; want expired, 0", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventInvoiceExpired)
}

// A late output refused while the settle grace keeps its invoice open is recorded
// as rejected at once, although the grace holds any other late output, and the
// grace still holds the invoice open for its on-time payment. The refusal stands
// when an on-time payment then confirms the invoice in the poll that sees the late
// output clean, and the late output is not counted as an overpayment.
func TestOotlePoll_HeldRefusalSurvivesAnotherPaymentClosingTheInvoice(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	w.WithSettleGrace(time.Hour)
	inv := ootleInvoice(t, store, "order-held-refusal-closed", 1000)
	// Seen in time, not committed yet (synthetic: see
	// TestOotlePoll_PartPaymentThenTopUp).
	wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-on-time", 1000, inv.PaymentID, walletd.OutputLockedUnconfirmed, false)}}
	p := w.NewOotlePoller(wallet.list)
	mustPoll(t, p, 1)
	makeOverdue(t, store, inv)

	// A late output, Invalid: refused and recorded while the grace lasts.
	wallet.outputs = append(wallet.outputs, out("utxo-late", 500, inv.PaymentID, walletd.OutputInvalid, true))
	mustPoll(t, p, 1)
	if row := mustLedgerRow(t, store, inv, txID("utxo-late")); row.Status != invoice.StatusRejected {
		t.Fatalf("late output's ledger row %+v, want rejected at once", row)
	}
	if len(p.heldBack) != 0 {
		t.Errorf("heldBack = %v, want empty: a refusal is not held", p.heldBack)
	}
	mustExpire(t, w, 0) // the grace still holds the invoice open
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusSeen || got.AmountReceivedUTari != 0 {
		t.Errorf("after the refusal: Status = %q, received = %d; want seen, 0", got.Status, got.AmountReceivedUTari)
	}

	// The on-time output commits and confirms the invoice; the late one now
	// looks clean.
	wallet.outputs[0].Status, wallet.outputs[0].IsOnChain = walletd.OutputUnspent, true
	wallet.outputs[1] = out("utxo-late", 500, inv.PaymentID, walletd.OutputUnspent, true)
	mustPoll(t, p, 2)

	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Errorf("Status = %q, received = %d; want confirmed, 1000", got.Status, got.AmountReceivedUTari)
	}
	if row := mustLedgerRow(t, store, inv, txID("utxo-late")); row.Status != invoice.StatusRejected {
		t.Errorf("late output's ledger row %+v, want rejected", row)
	}
	if len(p.heldBack) != 0 {
		t.Errorf("heldBack = %v, want empty", p.heldBack)
	}
	wantWebhooks(EventPaymentSeen, EventPaymentConfirmed)
}

// graceOotleSetup is an Ootle invoice past its expires_at that the settle grace
// keeps open for a payment seen on time and not committed yet (synthetic: see
// TestOotlePoll_PartPaymentThenTopUp), with no expiry gate, so that an output
// first seen now is held back until the grace ends.
func graceOotleSetup(t *testing.T, orderRef string) (*invoice.Store, *Watcher, *invoice.Invoice, *walletOutputs, *OotlePoller, func(...string)) {
	t.Helper()
	store, w, wantWebhooks := ootleStores(t)
	w.WithSettleGrace(time.Hour)
	inv := ootleInvoice(t, store, orderRef, 1000)
	wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-on-time", 1000, inv.PaymentID, walletd.OutputLockedUnconfirmed, false)}}
	p := w.NewOotlePoller(wallet.list)
	mustPoll(t, p, 1)
	makeOverdue(t, store, inv)
	return store, w, inv, wallet, p, wantWebhooks
}

// heldClosings are the ways an invoice holding a late output back can be closed
// by something that runs beside the poller: the expiry sweep, once the settle
// grace ends or once a wallet check has been made, and a cancel. Each closes the
// invoice with what is held for it (closeInvoiceTx).
var heldClosings = []struct {
	name   string
	ref    string
	setup  func(t *testing.T, orderRef string) (*invoice.Store, *Watcher, *invoice.Invoice, *walletOutputs, *OotlePoller, func(...string))
	close  func(ctx context.Context, w *Watcher, inv *invoice.Invoice) error
	status string
	events []string // the webhooks queued in all, as the invoice was set up and closed
}{
	{
		name:  "settle grace, then the sweep",
		ref:   "grace-expired",
		setup: graceOotleSetup,
		close: func(ctx context.Context, w *Watcher, _ *invoice.Invoice) error {
			w.WithSettleGrace(0) // the grace ends now
			_, err := w.ExpireDue(ctx)
			return err
		},
		status: invoice.StatusExpired,
		events: []string{EventPaymentSeen, EventInvoiceExpired},
	},
	{
		name:  "held for a wallet check, then the sweep",
		ref:   "held-expired",
		setup: heldOotleSetup,
		close: func(ctx context.Context, w *Watcher, _ *invoice.Invoice) error {
			now := time.Now()
			w.noteOotlePoll(now, now, true) // the wallet check is made
			_, err := w.ExpireDue(ctx)
			return err
		},
		status: invoice.StatusExpired,
		events: []string{EventInvoiceExpired},
	},
	{
		name:  "held for a wallet check, then a cancel",
		ref:   "held-cancelled",
		setup: heldOotleSetup,
		close: func(ctx context.Context, w *Watcher, inv *invoice.Invoice) error {
			_, err := w.Cancel(ctx, inv.ID)
			return err
		},
		status: invoice.StatusCancelled,
		events: []string{EventInvoiceCancelled},
	},
}

// A late output held back as seen, then refused (it is frozen), is recorded as
// rejected at once. The invoice can be closed the moment that refusal commits and
// releases the invoice's row lock: the close must not record what was held for the
// output over the refusal. A "seen" row in its place would have the output counted
// on the closed invoice, and reported as payment.late, once it looks clean.
func TestOotlePoll_HeldOutputRefusedAsItsInvoiceClosesStaysRefused(t *testing.T) {
	for _, tc := range heldClosings {
		t.Run(tc.name, func(t *testing.T) {
			store, w, inv, wallet, p, wantWebhooks := tc.setup(t, "order-refused-as-closed-"+tc.ref)
			ctx := context.Background()
			wallet.outputs = append(wallet.outputs, out("utxo-late", 1000, inv.PaymentID, walletd.OutputLockedUnconfirmed, false))
			late := len(wallet.outputs) - 1
			mustPoll(t, p, 0)
			if held := w.held.list(inv.PaymentID); len(held) != 1 || held[0].txStatus != invoice.StatusSeen {
				t.Fatalf("held = %+v, want the late output held as seen", held)
			}

			closed := false
			w.afterCommit = func() {
				w.afterCommit = nil
				closed = true
				if err := tc.close(ctx, w, inv); err != nil {
					t.Errorf("closing the invoice right after the refusal committed: %v", err)
				}
			}
			wallet.outputs[late].IsFrozen = true
			mustPoll(t, p, 1)
			if !closed {
				t.Fatal("the refusal was not committed by recordDecidedTx")
			}
			if row := mustLedgerRow(t, store, inv, txID("utxo-late")); row.Status != invoice.StatusRejected {
				t.Errorf("ledger row %+v once the invoice closed, want rejected: the close recorded the held output over its refusal", row)
			}
			if held := w.held.list(inv.PaymentID); len(held) != 0 {
				t.Errorf("held = %+v, want nothing once the invoice closed", held)
			}

			// The output now looks clean: the refusal stands.
			wallet.outputs[late] = out("utxo-late", 1000, inv.PaymentID, walletd.OutputUnspent, true)
			mustPoll(t, p, 1)
			if got := mustInvoice(t, store, inv.ID); got.Status != tc.status || got.AmountReceivedUTari != 0 {
				t.Errorf("Status = %q, received = %d; want %s, 0", got.Status, got.AmountReceivedUTari, tc.status)
			}
			if row := mustLedgerRow(t, store, inv, txID("utxo-late")); row.Status != invoice.StatusRejected {
				t.Errorf("ledger row %+v, want rejected", row)
			}
			wantWebhooks(tc.events...)
		})
	}
}

// A late output held back as seen, then refused, whose refusal cannot be recorded:
// the insert fails, or the commit does. The poll fails and leaves the output to be
// fed through again. The invoice can be closed before the next poll: the close must
// not record what was held for the output in the refusal's place, and the next poll
// must decide the output from the refusal, not from what was held before, although
// it now looks clean.
func TestOotlePoll_HeldOutputWhoseRefusalFailsStaysRefused(t *testing.T) {
	failures := []struct {
		name string
		fail func(t *testing.T, store *invoice.Store)
		err  string
	}{
		{"the insert fails", failNextLedgerInsert, "test: transient ledger failure"},
		{"the commit fails", failNextLedgerCommit, "test: commit failed"},
	}
	for _, f := range failures {
		for _, tc := range heldClosings {
			t.Run(f.name+", "+tc.name, func(t *testing.T) {
				store, w, inv, wallet, p, wantWebhooks := tc.setup(t, "order-refusal-failed-"+tc.ref)
				ctx := context.Background()
				wallet.outputs = append(wallet.outputs, out("utxo-late", 1000, inv.PaymentID, walletd.OutputLockedUnconfirmed, false))
				late := len(wallet.outputs) - 1
				mustPoll(t, p, 0)

				f.fail(t, store)
				wallet.outputs[late].IsFrozen = true
				if _, err := p.Poll(ctx); err == nil || !strings.Contains(err.Error(), f.err) {
					t.Fatalf("Poll() error = %v, want the refusal's failure (%q)", err, f.err)
				}
				if row := ledgerRowOf(t, store, inv.ID, txID("utxo-late")); row != nil {
					t.Fatalf("ledger row %+v, want none: the refusal was not recorded", row)
				}
				if _, done := p.applied[txID("utxo-late")]; done {
					t.Error("the output is marked done although its refusal was not recorded")
				}
				if held := w.held.list(inv.PaymentID); len(held) != 0 {
					t.Errorf("held = %+v, want nothing: the refusal supersedes it", held)
				}
				if err := tc.close(ctx, w, inv); err != nil {
					t.Fatalf("closing the invoice: %v", err)
				}
				if row := ledgerRowOf(t, store, inv.ID, txID("utxo-late")); row != nil {
					t.Errorf("ledger row %+v once the invoice closed, want none: the close recorded what was held in the refusal's place", row)
				}

				// The output now looks clean: the next poll records the refusal.
				wallet.outputs[late] = out("utxo-late", 1000, inv.PaymentID, walletd.OutputUnspent, true)
				mustPoll(t, p, 1)
				if got := mustInvoice(t, store, inv.ID); got.Status != tc.status || got.AmountReceivedUTari != 0 {
					t.Errorf("Status = %q, received = %d; want %s, 0", got.Status, got.AmountReceivedUTari, tc.status)
				}
				if row := mustLedgerRow(t, store, inv, txID("utxo-late")); row.Status != invoice.StatusRejected || !strings.Contains(row.WalletStatus, "NOT COUNTED") {
					t.Errorf("ledger row %+v, want rejected as the failed poll decided", row)
				}
				wantWebhooks(tc.events...)
			})
		}
	}
}

// The same when the poll that refuses the output is the one that closes its
// invoice: the wallet check has been made, so recording the refusal expires the
// invoice, and the commit fails. The sweep then expires the invoice without what
// was held for the output, and the next poll records the refusal on the expired
// invoice although the output now looks clean.
func TestOotlePoll_HeldOutputRefusedAsItExpiresItsInvoiceStaysRefused(t *testing.T) {
	store, w, inv, wallet, p, wantWebhooks := heldOotleSetup(t, "order-refusal-expires-failed")
	ctx := context.Background()
	wallet.outputs = []walletd.UTXO{out("utxo-late", 1000, inv.PaymentID, walletd.OutputLockedUnconfirmed, false)}
	mustPoll(t, p, 0)

	now := time.Now()
	w.noteOotlePoll(now, now, true) // the wallet check is made
	failNextLedgerCommit(t, store)
	wallet.outputs[0].IsFrozen = true
	if _, err := p.Poll(ctx); err == nil || !strings.Contains(err.Error(), "test: commit failed") {
		t.Fatalf("Poll() error = %v, want the refusal's commit to fail", err)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusPending {
		t.Fatalf("Status = %q after the failed poll, want pending: its expiry was not committed", got.Status)
	}
	mustExpire(t, w, 1)
	if row := ledgerRowOf(t, store, inv.ID, txID("utxo-late")); row != nil {
		t.Errorf("ledger row %+v once the invoice expired, want none: the sweep recorded what was held in the refusal's place", row)
	}

	wallet.outputs[0] = out("utxo-late", 1000, inv.PaymentID, walletd.OutputUnspent, true)
	mustPoll(t, p, 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 0 {
		t.Errorf("Status = %q, received = %d; want expired, 0", got.Status, got.AmountReceivedUTari)
	}
	if row := mustLedgerRow(t, store, inv, txID("utxo-late")); row.Status != invoice.StatusRejected {
		t.Errorf("ledger row %+v, want rejected as the failed poll decided", row)
	}
	wantWebhooks(EventInvoiceExpired)
}
