package eventwatcher

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/ootle"
)

// ootleSighting is what one poll knows of a listed output, as decideOotle needs it.
type ootleSighting struct {
	// id is the output's ID, its ledger transaction ID; value is its value in the
	// resource's smallest unit, as decimal text.
	id, value string
	// status is the wallet's status for the output, and onChain its is_on_chain
	// flag.
	status  string
	onChain bool
	// problem says why the output must not be counted (creditProblem), "" if it
	// may be.
	problem string
	// spentOnly reports that the output's only problem is that the wallet lists it
	// Spent: listed Unspent, it would be counted.
	spentOnly bool
	// unknownOnly reports that the output's only problem is a status this release
	// does not know: listed Unspent, it would be counted.
	unknownOnly bool
}

// sightOotle describes o for decideOotle. resource is the resource invoices are
// paid in ("" skips that check).
func sightOotle(o ootle.Output, resource string) ootleSighting {
	s := ootleSighting{
		id:      o.ID,
		value:   strconv.FormatUint(o.Value, 10),
		status:  o.Status,
		onChain: o.OnChain,
		problem: creditProblem(o, resource),
	}
	if s.problem != "" {
		asUnspent := o
		asUnspent.Status = ootle.OutputStatusUnspent
		clean := creditProblem(asUnspent, resource) == ""
		s.spentOnly = clean && o.Status == ootle.OutputStatusSpent
		s.unknownOnly = clean && !listedOutputStatus(o.Status)
	}
	return s
}

// walletStatus is the wallet's status text recorded beside the output's ledger
// row: its status and on-chain flag, and why it is not counted, if it is not. The
// format is the one recorded since 87013e3; countedWhileHeld reads it back.
func (s ootleSighting) walletStatus() string {
	text := fmt.Sprintf("ootle output %s, on chain: %t", s.status, s.onChain)
	if s.problem != "" {
		text += ", NOT COUNTED: " + s.problem
	}
	return text
}

// creditProblem says why o must not be counted as a payment to the merchant, or ""
// if it may be: it is burnt, the wallet marked it Invalid, it is Spent, its status
// is not one the wallet gives an output it holds as the account's own, or it fails
// one of o.CreditProblem's checks (spend authorization, frozen, resource). The
// checks run in that order and the first failing one is reported, in the words of
// go-tari-grpc-lib's walletd.UTXO.CreditProblem, which the gateway uses once it
// reads the wallet through that library.
//
// Burnt here is the status only: this client does not decode the is_burnt flag.
func creditProblem(o ootle.Output, resource string) string {
	switch o.Status {
	case ootle.OutputStatusBurnt:
		return "it is burnt: the resource's issuer destroyed its value"
	case ootle.OutputStatusInvalid:
		return "the wallet marked it Invalid: its spend key is not this account's stealth address (the payer may hold it), or a view-only account cannot rule out its conditions"
	case ootle.OutputStatusSpent:
		return "it is Spent: the list cannot show that this wallet spent it, as the wallet also marks Spent an output it held as Invalid once its real key holder spends it; count it only if you counted it while it was Unspent"
	}
	if !knownOutputStatus(o.Status) {
		return fmt.Sprintf("its status %q is not one this package knows to be the account's own", o.Status)
	}
	return o.CreditProblem(resource)
}

// knownOutputStatus reports whether status is one the wallet gives an output it
// holds as the account's own: Unspent, LockedForSpend or LockedUnconfirmed.
func knownOutputStatus(status string) bool {
	switch status {
	case ootle.OutputStatusUnspent, ootle.OutputStatusLockedForSpend, ootle.OutputStatusLockedUnconfirmed:
		return true
	}
	return false
}

// listedOutputStatus reports whether status is one of the six the wallet daemon
// lists an output in (OutputStatus in tari-ootle
// crates/wallet/sdk/src/models/confidential_output.rs): the three of an output it
// holds as the account's own (knownOutputStatus), Spent, Invalid and Burnt.
func listedOutputStatus(status string) bool {
	switch status {
	case ootle.OutputStatusSpent, ootle.OutputStatusInvalid, ootle.OutputStatusBurnt:
		return true
	}
	return knownOutputStatus(status)
}

// countedWhileHeld reports whether walletStatus, the wallet's status text recorded
// beside a confirmed ledger row, shows that the row was confirmed while the wallet
// held the output as the account's own with no problem: the merchant can then have
// moved it since. It only chooses between staying silent and a NEEDS MANUAL REVIEW
// line; the row stays confirmed either way.
func countedWhileHeld(walletStatus string) bool {
	held := strings.HasPrefix(walletStatus, "ootle output "+ootle.OutputStatusUnspent+", ") ||
		strings.HasPrefix(walletStatus, "ootle output "+ootle.OutputStatusLockedForSpend+", ") ||
		strings.HasPrefix(walletStatus, "ootle output "+ootle.OutputStatusLockedUnconfirmed+", ")
	return held && !strings.Contains(walletStatus, ", NOT COUNTED: ")
}

// decideOotle decides what the ledger records for a listed output, s, that carries
// the payment ID of inv, an Ootle invoice locked by the caller; row is the output's
// ledger row, nil if the ledger has none. It also returns the line to log once the
// decision stands ("" for none).
//
// An output is decided when the gateway first sees it, and that decision is never
// reversed:
//
//   - With no row, or a seen one, an output with no problem is recorded confirmed
//     once it is on chain and Unspent or LockedForSpend, and seen until then. One
//     with a problem is recorded rejected and does not pay the invoice. An output
//     whose only problem is a status this release does not know is recorded seen,
//     with the reason in its wallet status, so it neither pays the invoice nor is
//     refused before the wallet lists it in a status the gateway knows.
//   - A confirmed row stays confirmed: the ledger never takes a payment back. An
//     output counted while the wallet held it as the account's own that the wallet
//     now lists Spent, and nothing else, is the merchant having moved it: nothing
//     is logged. Any other problem is reported as PAYMENT COUNTED BEFORE THIS
//     CHECK.
//   - A rejected row stays rejected, even if the output now passes every check: a
//     payer can make an output look clean after it was refused (after a freeze and
//     an unfreeze, a wallet that verifies what its indexer reports can list as
//     Unspent again an output it held as Invalid, whose spend key is the payer's).
//     A new problem refreshes the row's wallet status.
//   - A row with a status this release does not know is left as it is.
//
// The rule is stricter than the wallet's list alone: an output first seen Spent is
// refused, because the list cannot show who spent it, and the wallet also lists as
// Spent a payer-key output it held as Invalid once the payer spends it back.
func decideOotle(s ootleSighting, inv *invoice.Invoice, row *invoice.LedgerRow) (ledgerDecision, string) {
	walletStatus := s.walletStatus()
	output := fmt.Sprintf("invoice %s (order_ref=%q) has an output %s (value %s, status %s)", inv.ID, inv.OrderRef, s.id, s.value, s.status)
	status := ""
	if row != nil {
		status = row.Status
	}
	switch status {
	case "", invoice.StatusSeen:
		switch {
		case s.unknownOnly:
			return ledgerDecision{txStatus: invoice.StatusSeen, walletStatus: walletStatus},
				fmt.Sprintf("eventwatcher: poll ootle: OOTLE OUTPUT NOT COUNTED YET: %s carrying its payment ID whose status this release does not know. It is recorded as seen, which does not pay the invoice; it is counted once the wallet lists it Unspent or LockedForSpend on chain, and refused if it lists it Spent, Invalid or burnt. If the status stays, the wallet daemon may be newer than this release — NEEDS MANUAL REVIEW", output)
		case s.spentOnly:
			return ledgerDecision{txStatus: invoice.StatusRejected, walletStatus: walletStatus},
				fmt.Sprintf("eventwatcher: poll ootle: PAYMENT NOT COUNTED: %s carrying its payment ID that the wallet lists as Spent, with no other problem, before the gateway saw it Unspent on chain. The list cannot show who spent it: the merchant's own wallet (a transfer out of the receiving account while the gateway was not watching, or a payment made after the backup a database was restored from), or the payer, taking back an output the wallet held as Invalid. It is recorded as rejected and does not pay the invoice. Do not ship against it until you know — NEEDS MANUAL REVIEW: look for the spend in the wallet's own transaction history; if the merchant's wallet spent it, the customer paid, so settle with them outside the gateway (docs/DEPLOYMENT.md, \"Ootle outputs first seen Spent\")", output)
		case s.problem != "":
			return ledgerDecision{txStatus: invoice.StatusRejected, walletStatus: walletStatus},
				fmt.Sprintf("eventwatcher: poll ootle: PAYMENT NOT COUNTED: %s carrying its payment ID that is not counted as a payment, because %s. It is recorded as rejected and does not pay the invoice. Do not ship against it — NEEDS MANUAL REVIEW: settle with the customer outside the gateway", output, s.problem)
		case s.onChain && (s.status == ootle.OutputStatusUnspent || s.status == ootle.OutputStatusLockedForSpend):
			return ledgerDecision{txStatus: invoice.StatusConfirmed, walletStatus: walletStatus}, ""
		default:
			return ledgerDecision{txStatus: invoice.StatusSeen, walletStatus: walletStatus}, ""
		}
	case invoice.StatusConfirmed:
		switch {
		case s.problem == "":
			return ledgerDecision{txStatus: invoice.StatusConfirmed, walletStatus: walletStatus}, ""
		case s.spentOnly && countedWhileHeld(row.WalletStatus):
			// The merchant moved a payment the gateway counted.
			return ledgerDecision{skip: true}, ""
		default:
			return ledgerDecision{skip: true},
				fmt.Sprintf("eventwatcher: poll ootle: PAYMENT COUNTED BEFORE THIS CHECK: %s carrying its payment ID that this release would not count as a payment, because %s. The gateway already counted it as confirmed, and it stays counted (its ledger row reads: %s): it is part of the invoice's amount received, and paid it if that covered the amount. If the order was shipped against it, the merchant may not be able to keep these funds — NEEDS MANUAL REVIEW: check the order, and settle with the customer outside the gateway", output, s.problem, row.WalletStatus)
		}
	case invoice.StatusRejected:
		if s.problem != "" && !s.unknownOnly {
			return ledgerDecision{txStatus: invoice.StatusRejected, walletStatus: walletStatus},
				fmt.Sprintf("eventwatcher: poll ootle: PAYMENT NOT COUNTED: %s carrying its payment ID that is not counted as a payment, because %s. It is recorded as rejected and does not pay the invoice. Do not ship against it — NEEDS MANUAL REVIEW: settle with the customer outside the gateway", output, s.problem)
		}
		now := "now passes every check"
		if s.unknownOnly {
			now = "is now listed with a status this release does not know"
		}
		return ledgerDecision{skip: true},
			fmt.Sprintf("eventwatcher: poll ootle: PAYMENT NOT COUNTED: %s carrying its payment ID that the gateway refused when it first saw it (its ledger row reads: %s) and that %s. It stays rejected and does not pay the invoice: a refusal is never reversed, as a payer can make an output look clean after it was refused. Do not ship against it — NEEDS MANUAL REVIEW: settle with the customer outside the gateway", output, row.WalletStatus, now)
	default:
		return ledgerDecision{skip: true},
			fmt.Sprintf("eventwatcher: poll ootle: %s carrying its payment ID whose ledger row has status %q, which this release does not know; it is left as it is — NEEDS MANUAL REVIEW", output, status)
	}
}
