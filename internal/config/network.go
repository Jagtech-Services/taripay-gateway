package config

import (
	"errors"
	"fmt"
	"strings"

	"github.com/Jagtech-Services/go-tari-lib/v3/address"
)

// DefaultNetwork is the Tari network the gateway's wallets must be on when
// TARIPAY_NETWORK, the -network flag and network in a config file are all unset.
//
// PROVISIONAL DEFAULT, not yet confirmed by the project owner (Alex): mainnet was
// picked because it is the only network whose coins have value, so a gateway that
// is not told otherwise refuses a wallet on a test network instead of letting its
// worthless coins confirm real orders. A test deployment has to say which test
// network it uses.
const DefaultNetwork = "mainnet"

// Networks lists the network names the network setting accepts. They are the key
// strings of tari_common's Network type (tari-project/tari
// common/src/configuration/network.rs), as go-tari-lib's address.Network.String
// returns them for layer-1 addresses, and the same names go-tari-grpc-lib's
// ootle.Networks gives the Ootle address prefixes (tari-ootle
// crates/ootle_address/src/hrp.rs).
var Networks = []string{"mainnet", "esmeralda", "nextnet", "stagenet", "igor", "localnet"}

// ErrWrongNetwork is returned (wrapped) when a wallet's address belongs to a
// network other than the configured one.
var ErrWrongNetwork = errors.New("wallet is on the wrong Tari network")

// validNetwork reports whether name is one of Networks.
func validNetwork(name string) bool {
	for _, n := range Networks {
		if n == name {
			return true
		}
	}
	return false
}

// L1AddressNetwork returns the name of the network a base58 layer-1 Tari address
// belongs to, using go-tari-lib's address package to decode it.
func L1AddressNetwork(base58 string) (string, error) {
	addr, err := address.FromBase58(base58)
	if err != nil {
		return "", fmt.Errorf("not a valid Tari address: %w", err)
	}
	return addr.Network().String(), nil
}

// CheckNetwork returns an error wrapping ErrWrongNetwork, naming both networks,
// when got (the network wallet's address belongs to) is not want (the configured
// network).
func CheckNetwork(wallet, got, want string) error {
	if got == want {
		return nil
	}
	return fmt.Errorf("%w: the %s is on %s but this gateway is configured for %s (%s, -network or network in the config file); refusing to hand out its addresses",
		ErrWrongNetwork, wallet, got, want, envNetwork)
}

// CheckL1Address returns an error unless base58 is a layer-1 Tari address on the
// network want. An address that does not decode is refused too: an invoice must
// never carry an address whose network nobody checked.
func CheckL1Address(base58, want string) error {
	got, err := L1AddressNetwork(base58)
	if err != nil {
		return fmt.Errorf("layer-1 wallet returned address %q: %w", base58, err)
	}
	return CheckNetwork("layer-1 wallet", got, want)
}

// networkList is Networks for error messages: "mainnet, esmeralda, ...".
func networkList() string { return strings.Join(Networks, ", ") }
