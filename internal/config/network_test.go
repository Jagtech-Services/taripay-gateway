package config

import (
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-lib/v3/address"
)

// Public keys for test addresses: the Ristretto255 generator and its double, from
// RFC 9496 appendix A.1. They are valid points, not anyone's wallet.
const (
	testViewKeyHex  = "e2f2ae0a6abc4e71a884a961c500515f58e30b6aa582dd8db6a65945e08d2d76"
	testSpendKeyHex = "6a493210f7499cd17fecb510ae0cea23a110e8d5b901f8acadd3095c73a3b919"
)

// testL1Address builds a one-sided base58 layer-1 address on network carrying
// paymentID, the shape the wallet's GetPaymentIdAddress returns for an invoice.
func testL1Address(t *testing.T, network address.Network, paymentID string) string {
	t.Helper()
	key := func(h string) address.CompressedPublicKey {
		raw, err := hex.DecodeString(h)
		if err != nil {
			t.Fatalf("decode test key: %v", err)
		}
		k, err := address.PublicKeyFromCanonicalBytes(raw)
		if err != nil {
			t.Fatalf("test key: %v", err)
		}
		return k
	}
	addr, err := address.NewDual(key(testViewKeyHex), key(testSpendKeyHex), network, address.FeaturesOneSidedOnly(), []byte(paymentID))
	if err != nil {
		t.Fatalf("build test address: %v", err)
	}
	return addr.Base58()
}

// TestNetworks_MatchTheAddressLibraries pins the accepted names to the ones the
// layer-1 address library actually reports, so a check can never compare names
// spelled differently on each side.
func TestNetworks_MatchTheAddressLibraries(t *testing.T) {
	l1 := map[string]bool{}
	for _, n := range []address.Network{address.MainNet, address.StageNet, address.NextNet, address.LocalNet, address.Igor, address.Esmeralda} {
		l1[n.String()] = true
	}
	if len(Networks) != len(l1) {
		t.Fatalf("Networks = %v, go-tari-lib knows %v", Networks, l1)
	}
	for _, n := range Networks {
		if !l1[n] {
			t.Errorf("network %q is not a name go-tari-lib's address package reports", n)
		}
	}
}

func TestL1AddressNetwork(t *testing.T) {
	for _, n := range []address.Network{address.MainNet, address.Esmeralda, address.NextNet, address.StageNet, address.Igor, address.LocalNet} {
		got, err := L1AddressNetwork(testL1Address(t, n, "0d8f7a0e-6f0b-4c53-9d0e-2f1f5f7f1a11"))
		if err != nil {
			t.Errorf("%s: L1AddressNetwork() error = %v", n, err)
			continue
		}
		if got != n.String() {
			t.Errorf("L1AddressNetwork() = %q, want %q", got, n.String())
		}
	}
	if _, err := L1AddressNetwork("not-a-tari-address"); err == nil {
		t.Error("L1AddressNetwork(garbage) error = nil, want an error")
	}
}

func TestCheckL1Address(t *testing.T) {
	const paymentID = "0d8f7a0e-6f0b-4c53-9d0e-2f1f5f7f1a11"

	if err := CheckL1Address(testL1Address(t, address.MainNet, paymentID), "mainnet"); err != nil {
		t.Errorf("mainnet address on a mainnet gateway: error = %v", err)
	}

	err := CheckL1Address(testL1Address(t, address.Esmeralda, paymentID), "mainnet")
	if !errors.Is(err, ErrWrongNetwork) {
		t.Fatalf("esmeralda address on a mainnet gateway: error = %v, want ErrWrongNetwork", err)
	}
	for _, want := range []string{"esmeralda", "mainnet", envNetwork} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}

	// An address that cannot be decoded is refused, but is not a network mismatch.
	err = CheckL1Address("fake-address", "mainnet")
	if err == nil || errors.Is(err, ErrWrongNetwork) {
		t.Errorf("undecodable address: error = %v, want a non-network error", err)
	}

	// No configured network matches nothing.
	if err := CheckL1Address(testL1Address(t, address.MainNet, paymentID), ""); !errors.Is(err, ErrWrongNetwork) {
		t.Errorf("empty configured network: error = %v, want ErrWrongNetwork", err)
	}
}

func TestLoad_Network(t *testing.T) {
	t.Setenv(envPostgresDSN, "postgres://example/db")

	cfg, err := Load(Flags{})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Network != DefaultNetwork || DefaultNetwork != "mainnet" {
		t.Errorf("default Network = %q (DefaultNetwork %q), want mainnet", cfg.Network, DefaultNetwork)
	}

	path := writeTempConfig(t, "network = \"nextnet\"\n")
	cfg, err = Load(Flags{ConfigFile: path})
	if err != nil || cfg.Network != "nextnet" {
		t.Errorf("file: Network = %q, error = %v; want nextnet", cfg.Network, err)
	}

	t.Setenv(envNetwork, "Esmeralda")
	cfg, err = Load(Flags{ConfigFile: path})
	if err != nil || cfg.Network != "esmeralda" {
		t.Errorf("env: Network = %q, error = %v; want esmeralda (env beats file, case ignored)", cfg.Network, err)
	}

	cfg, err = Load(Flags{ConfigFile: path, Network: "localnet"})
	if err != nil || cfg.Network != "localnet" {
		t.Errorf("flag: Network = %q, error = %v; want localnet (flag beats env)", cfg.Network, err)
	}

	for _, bad := range []string{"testnet", "main", "esme", "otl_esm_"} {
		if _, err := Load(Flags{Network: bad}); err == nil || !strings.Contains(err.Error(), "mainnet, esmeralda") {
			t.Errorf("network %q: error = %v, want an error listing the valid names", bad, err)
		}
	}
}

// The network setting also checks the Ootle wallet daemon's account, by the
// network its address belongs to (ootle.Address.Network). So every name the
// setting accepts must be a network go-tari-grpc-lib's ootle package knows, under
// the same name, and every network that package knows must be accepted.
func TestNetworks_MatchTheOotleLibrary(t *testing.T) {
	for _, name := range Networks {
		n, err := ootle.ParseNetwork(name)
		if err != nil || n.String() != name {
			t.Errorf("ootle.ParseNetwork(%q) = %v, %v; want the network named %q", name, n, err, name)
		}
	}
	for _, n := range ootle.Networks() {
		if !slices.Contains(Networks, n.String()) {
			t.Errorf("Ootle network %q (address prefix %s) is not accepted by the network setting", n, n.HRP())
		}
	}
}
